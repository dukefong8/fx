-- |
-- Scope abstraction for resource management
module Fx.Scope
  ( -- * Scope
    Scope (..),
    acquire,
    releasing,
    registerRelease,
    interruptibleRelease,
    scoping,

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
    Scope $ Fx $ ReaderT $ \(FxEnv runIO escape crash live ()) -> ExceptT $
      -- Mask before running m1, so a kill that arrives as m1 returns cannot
      -- land between the acquired release and the rollback handler. The
      -- acquire leaves run at MaskedInterruptible through their runIO
      -- policy; a blocking acquire is still interruptible.
      mask $ \restore -> do
        r1 <- restore (runExceptT (runReaderT m1 (FxEnv runIO escape crash live ())))
        case r1 of
          Left e -> pure (Left e)
          -- Teardown dispatch uses the release chain: the chain cannot be
          -- interrupted, and a release leaf can opt into cancellation.
          Right (env, Fx rel1) -> withReleaseChain $ \unmasked -> do
            -- A rollback release is runtime cleanup. It uses the same chain
            -- policy as a normal release: the chain cannot be skipped, and
            -- 'interruptibleRelease' can swap in the escape.
            let runRel1 =
                  withCleanupPhase live $
                    void (runExceptT (runReaderT rel1 (FxEnv uninterruptibleMask_ unmasked crash live ())))
            r2 <- (do
              Scope (Fx m2) <- evaluate (f env)
              restore (runExceptT (runReaderT m2 (FxEnv runIO escape crash live ())))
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
  Fx $ ReaderT $ \fxEnv -> ExceptT $
    uninterruptibleMask_ $ do
      -- The chain cannot be interrupted. The leaf policy and its escape come
      -- from the release dispatcher, so 'interruptibleRelease' can opt one
      -- release into cancellation.
      firstResult <-
        runExceptT (runReaderT later fxEnv)
          `onException` void (runExceptT (runReaderT earlier fxEnv))
      case firstResult of
        Left firstError -> do
          _ <- runExceptT (runReaderT earlier fxEnv)
          pure (Left firstError)
        Right () ->
          runExceptT (runReaderT earlier fxEnv)

-- |
-- Dispatch a release chain.
--
-- The chain cannot be interrupted, so a failure in one release still runs
-- the earlier releases. The escape restores the state ambient before the
-- chain. A chain dispatched from a cancellable body or an opted-in release
-- captures MaskedInterruptible; one inside an enclosing default release
-- keeps MaskedUninterruptible. 'interruptibleRelease' applies it to one
-- release action.
withReleaseChain :: ((forall a. IO a -> IO a) -> IO b) -> IO b
withReleaseChain action = mask_ (uninterruptibleMask action)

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
-- Run this release at the release chain's escape state instead of
-- uninterruptibly.
--
-- The escape is applied to the whole action, so a nested 'scoping' inside
-- it is interruptible too. The escape is MaskedInterruptible when the
-- release is dispatched from a cancellable body or an opted-in release; an
-- enclosing default release keeps it uninterruptible. The release chain
-- still cannot be interrupted: if this release is cancelled at an
-- interruptible operation, the earlier releases still run. The cancelled
-- release is left partially executed, so opt in only when a partial release
-- is safe. Outside a release this has no effect, because the two masking
-- policies are the same there.
interruptibleRelease :: Fx env err res -> Fx env err res
interruptibleRelease (Fx m) =
  Fx $ ReaderT $ \(FxEnv _ escape crash live env) ->
    ExceptT $ escape (runExceptT (runReaderT m (FxEnv escape escape crash live env)))

-- |
-- Execute Fx in the scope of a provided environment.
scoping :: Scope err env -> Fx env err res -> Fx env' err res
scoping (Scope (Fx acquire)) (Fx fx) =
  Fx $
    ReaderT $
      \(FxEnv _ _ crash live _) -> ExceptT $
        mask $ \restore -> do
          -- Acquisition runs at MaskedInterruptible. Async exceptions are
          -- deferred between non-blocking steps, but a blocking acquire is
          -- still cancellable. The body action runs under 'restore', so a
          -- nested 'scoping' starts at the caller's masking state instead of
          -- inheriting the release chain's uninterruptible mask. The release
          -- chain cannot be interrupted, so a kill cannot skip cleanup
          -- between acquisition, body and release; a release leaf can opt
          -- into cancellation with 'interruptibleRelease'.
          let acquireFxEnv = FxEnv mask_ mask_ crash live ()
          acquisition <- runExceptT (runReaderT acquire acquireFxEnv)
          case acquisition of
            Left err -> return (Left err)
            Right (env, (Fx release)) -> withReleaseChain $ \unmasked -> do
              let releaseFxEnv = FxEnv uninterruptibleMask_ unmasked crash live ()
                  runRelease = withCleanupPhase live (runExceptT (runReaderT release releaseFxEnv))
              resOrErr <- restore (runExceptT (runReaderT fx (FxEnv restore restore crash live env))) `onException` runRelease
              releasing <- runRelease
              return (resOrErr <* releasing)

-- |
-- Run an action while the current thread is in its cleanup phase.
--
-- On the first cleanup entry the thread's direct child futures are canceled
-- and joined before the release runs, so the release cannot close a resource
-- a child still uses. The depth is bookkeeping for fork-during-teardown: a
-- release that forks gets its child inlined instead of refused. A kill sent
-- while a default release runs is delivered after the release completes.
-- 'interruptibleRelease' opts a release into delivery at its next
-- interruptible operation.
withCleanupPhase :: forall a. TVar RunState -> IO a -> IO a
withCleanupPhase runState action = do
  tid <- myThreadId
  first <- atomically (enterCleanup runState tid)
  -- Cancel and join direct child futures before the first release runs, so
  -- the release cannot close a resource that a child still uses.
  (when first (cancelChildrenAndJoin runState tid) >> action)
    `finally` atomically (exitCleanup runState tid)

closeEnv :: env -> Fx env err res -> Fx env' err res
closeEnv env (Fx fx) =
  Fx $
    ReaderT $
      \(FxEnv runIO unmask crash live _) ->
        ExceptT $
          runExceptT (runReaderT fx (FxEnv runIO unmask crash live env))

instance RunsFx () err (Scope err) where
  runFx fx = Scope do
    res <- fx
    pure (res, pure ())
