-- |
-- Scope abstraction for resource management
module Fx.Scope
  ( -- * Scope
    Scope (..),
    acquire,
    releasing,
    registerRelease,
    scoping,

    -- * Cleanup exit decision (unit-tested; see 'withCleanupPhase')
    decideClaimedExit,
    -- * Drained exception classification (unit-tested; see 'drainPending')
    stashDrained,
  )
where

import Fx.Fx
import Fx.Prelude

-- |
-- Instructions of how to acquire and release a resource of type `env` which may fail with `err`.
newtype Scope err env = Scope (Fx () err (env, Fx () err ()))

instance Functor (Scope err) where
  fmap f (Scope m) = Scope $ do
    (env, release) <- m
    return (f env, release)

instance Applicative (Scope err) where
  pure env = Scope (pure (env, pure ()))
  -- Composition is sequential with LIFO release, which is exactly
  -- what the 'Monad' instance expresses, so reuse it instead of
  -- duplicating the rollback logic.
  (<*>) = ap

instance Monad (Scope err) where
  return = pure
  Scope (Fx m1) >>= f =
    Scope $ Fx $ ReaderT $ \(FxEnv runIO unmask crash live ()) -> ExceptT $ do
      r1 <- runExceptT (runReaderT m1 (FxEnv runIO unmask crash live ()))
      case r1 of
        Left e -> pure (Left e)
        -- Teardown dispatch is pinned so it does not depend on the ambient mask.
        Right (env, Fx rel1) -> uninterruptibleMask_ $ do
          -- A rollback release is runtime cleanup, whatever policy the
          -- acquisition was dispatched with. Pin both the leaf policy and
          -- the restore field so a pending kill cannot skip it.
          let runRel1 =
                withCleanupPhase unmask live $
                  void (runExceptT (runReaderT rel1 (FxEnv uninterruptibleMask_ uninterruptibleMask_ crash live ())))
          r2 <- (do
            Scope (Fx m2) <- evaluate (f env)
            runExceptT (runReaderT m2 (FxEnv runIO unmask crash live ()))
            ) `onException` runRel1
          case r2 of
            Left e2 -> runRel1 >> pure (Left e2)
            Right (env2, Fx rel2) -> pure (Right (env2, andReleases (Fx rel2) (Fx rel1)))

-- |
-- Run two releases, attempting the second even if the first fails.
-- The first error wins. Thrown exceptions follow 'finally' semantics:
-- the second still runs, and a throw from the second replaces the first.
andReleases :: Fx () err () -> Fx () err () -> Fx () err ()
andReleases (Fx later) (Fx earlier) =
  Fx $ ReaderT $ \(FxEnv _ _ crash live ()) -> ExceptT $
    uninterruptibleMask_ $ do
      -- Releases are runtime cleanup: pin both the leaf policy and the
      -- restore field at every release dispatch site.
      let releaseEnv = FxEnv uninterruptibleMask_ uninterruptibleMask_ crash live ()
      firstResult <-
        runExceptT (runReaderT later releaseEnv)
          `onException` void (runExceptT (runReaderT earlier releaseEnv))
      case firstResult of
        Left firstError -> do
          _ <- runExceptT (runReaderT earlier releaseEnv)
          pure (Left firstError)
        Right () ->
          runExceptT (runReaderT earlier releaseEnv)

instance Bifunctor Scope where
  bimap lf rf (Scope m) = Scope (bimap lf (bimap rf (first lf)) m)
  second = fmap

instance MonadError err (Scope err) where
  throwError err = Scope (throwError err)
  catchError (Scope m) handler =
    Scope $
      catchError m $ \err ->
        let Scope m2 = handler err
         in m2

instance MonadIO (Scope SomeException) where
  liftIO io = Scope (liftIO io >>= \env -> return (env, pure ()))

-- |
-- Create a scope from an acquiring effect.
--
-- To add a release action, use 'registerRelease'.
--
-- Example:
--
-- > fileInWriteMode :: FilePath -> Scope IOError Handle
-- > fileInWriteMode path = do
-- >   handle <- acquire (openFile path WriteMode)
-- >   registerRelease (hClose handle)
-- >   return handle
acquire :: Fx () err env -> Scope err env
acquire acquireFx = Scope do
  env <- acquireFx
  return (env, pure ())

-- |
-- Add a release action to an existing resource provider.
--
-- Example:
--
-- > fileInWriteMode :: FilePath -> Scope IOError Handle
-- > fileInWriteMode path =
-- >   releasing hClose (acquire (openFile path WriteMode))
releasing :: Fx env err () -> Scope err env -> Scope err env
releasing release (Scope m) = Scope $ do
  (env, existingRelease) <- m
  return (env, andReleases existingRelease (closeEnv env release))

-- |
-- Schedule an action to be run after the scope is exited.
registerRelease :: Fx () err () -> Scope err ()
registerRelease release =
  Scope $ pure ((), release)

-- |
-- Execute Fx in the scope of a provided environment.
scoping :: Scope err env -> Fx env err res -> Fx env' err res
scoping (Scope (Fx acquire)) (Fx fx) =
  Fx $
    ReaderT $
      \(FxEnv _ unmask crash live _) -> ExceptT $ uninterruptibleMask_ $ do
        -- Release cleanup is runtime cleanup: pin both the user-IO policy
        -- and the restore function to 'uninterruptibleMask_', so a pending
        -- kill cannot fire inside a release or between its steps. The
        -- enclosing 'uninterruptibleMask_' keeps the composition between
        -- phases async-safe; 'mask_' cannot lower it.
        let cleanupFxEnv = FxEnv uninterruptibleMask_ uninterruptibleMask_ crash live ()
        acquisition <- runExceptT (runReaderT acquire cleanupFxEnv)
        case acquisition of
          Left err -> return (Left err)
          -- Everything from acquisition on stays inside 'uninterruptibleMask_'
          -- so a cancel cannot skip cleanup between acquisition, the body and
          -- the release.
          Right (env, (Fx release)) -> do
            let runRelease = runExceptT (runReaderT release cleanupFxEnv)
            resOrErr <- runExceptT (runReaderT fx (FxEnv unmask unmask crash live env)) `onException` withCleanupPhase unmask live runRelease
            releasing <- withCleanupPhase unmask live runRelease
            return (resOrErr <* releasing)

-- | Decide how a claimed cleanup exits. A stashed foreign exception wins
-- over the honoured kill, since it was queued first; the honoured kill
-- wins over a quiet exit or the action's own failure, so a deferred cancel
-- is never lost. An unhonoured action failure propagates unchanged.
decideClaimedExit :: Bool -> Maybe SomeException -> Either SomeException a -> Either SomeException a
decideClaimedExit honoured deferred result = case result of
  Left e
    | honoured -> maybe (Left (toException ThreadKilled)) Left deferred
    | otherwise -> Left e
  Right _ -> maybe (Left (toException ThreadKilled)) Left deferred

-- Run an action while the current thread is in its cleanup phase.
--
-- If an abandon claim was already committed for this thread, the kill is
-- absorbed before the action, so the action runs to completion. The kill is
-- rethrown after the action, so cancellation still ends the thread. The
-- nesting depth is tracked, so an inner cleanup does not re-arm the thread
-- while an outer release is still running.
withCleanupPhase :: forall a. (forall b. IO b -> IO b) -> TVar RunState -> IO a -> IO a
withCleanupPhase unmask runState action = do
  tid <- myThreadId
  claimed <- atomically (enterCleanup runState tid)
  -- A cancel deferred while this thread was in cleanup is honoured when the
  -- outermost cleanup exits, so no deferred cancel is ever lost. The honour
  -- is recorded instead of thrown from the 'finally': throwing there would
  -- discard a stashed foreign exception. The exit decision prefers the
  -- deferred kill, then the honoured kill, then the action's own outcome.
  honouredRef <- newIORef False
  let runAction = action `finally` (do
        honoured <- atomically (exitCleanup runState tid)
        writeIORef honouredRef honoured)
  if claimed
    then do
      deferred <- absorbClaimDeferring unmask runState Nothing
      result <- try runAction :: IO (Either SomeException a)
      honoured <- readIORef honouredRef
      either throwIO return (decideClaimedExit honoured deferred result)
    else do
      result <- try runAction :: IO (Either SomeException a)
      honoured <- readIORef honouredRef
      if honoured
        then throwIO ThreadKilled
        else either throwIO return result

-- |
-- Absorb the claimed kill, deferring other asynchronous exceptions.
--
-- Another asynchronous exception can already be queued around the claimed
-- kill. Catching one and running the release immediately would leave the
-- others pending, so one could fire inside the release. Keep waiting until
-- the claimed kill is delivered, then drain the rest, then let the caller
-- run the release and rethrow the first deferred exception afterwards.
absorbClaimDeferring :: (forall a. IO a -> IO a) -> TVar RunState -> Maybe SomeException -> IO (Maybe SomeException)
absorbClaimDeferring unmask runState deferred = do
  outcome <- try (absorbClaim unmask runState) :: IO (Either SomeException ())
  case outcome of
    Right () -> drainPending unmask deferred
    Left exc -> absorbClaimDeferring unmask runState (deferred <|> Just exc)

-- |
-- Stash a drained exception for rethrow after the release: a queued
-- 'ThreadKilled' was already accounted for, so it is skipped, while any
-- other exception is kept, first one wins. Total over all exception
-- types: a custom async is just as foreign as a sync throw.
stashDrained :: Maybe SomeException -> SomeException -> Maybe SomeException
stashDrained deferred exc
  | Just ThreadKilled <- fromException exc = deferred
  | otherwise = deferred <|> Just exc

-- |
-- Deliver and defer asynchronous exceptions that are already queued behind
-- the claimed kill.
--
-- 'allowInterrupt' lets the next pending asynchronous exception in and
-- returns immediately when there is none.
drainPending :: (forall a. IO a -> IO a) -> Maybe SomeException -> IO (Maybe SomeException)
drainPending unmask deferred = do
  outcome <- try (unmask allowInterrupt) :: IO (Either SomeException ())
  case outcome of
    Right () -> pure deferred
    Left exc -> drainPending unmask (stashDrained deferred exc)

closeEnv :: env -> Fx env err res -> Fx env' err res
closeEnv env (Fx fx) =
  Fx $
    ReaderT $
      \(FxEnv runIO unmask crash live _) ->
        ExceptT $
          runExceptT (runReaderT fx (FxEnv runIO unmask crash live env))

instance RunsFx () err (Scope err) where
  runFx fx = Scope (fmap (\env -> (env, pure ())) fx)
