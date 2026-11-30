-- |
-- Scope abstraction for resource management
module Fx.Scope
  ( -- * Scope
    Scope (..),
    acquire,
    releasing,
    registerRelease,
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
    Scope $ Fx $ ReaderT $ \(FxEnv runIO unmask crash live ()) -> ExceptT $
      -- Mask before running m1, so a kill that arrives as m1 returns cannot
      -- land between the acquired release and the rollback handler. The
      -- acquire leaves run at MaskedInterruptible through their runIO
      -- policy; a blocking acquire is still interruptible.
      mask $ \restore -> do
        r1 <- restore (runExceptT (runReaderT m1 (FxEnv runIO unmask crash live ())))
        case r1 of
          Left e -> pure (Left e)
          -- Teardown dispatch is pinned so it does not depend on the ambient mask.
          Right (env, Fx rel1) -> uninterruptibleMask_ $ do
            -- A rollback release is runtime cleanup, whatever policy the
            -- acquisition was dispatched with. Force it uninterruptible.
            let runRel1 =
                  withCleanupPhase unmask live $
                    void (runExceptT (runReaderT rel1 (FxEnv uninterruptibleMask_ uninterruptibleMask_ crash live ())))
            r2 <- (do
              Scope (Fx m2) <- evaluate (f env)
              restore (runExceptT (runReaderT m2 (FxEnv runIO unmask crash live ())))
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
      \(FxEnv _ _ crash live _) -> ExceptT $
        mask $ \restore -> do
          -- Acquisition runs at MaskedInterruptible. Async exceptions are
          -- deferred between non-blocking steps, but a blocking acquire is
          -- still cancellable. The body runs under 'restore' and the release
          -- is pinned to 'uninterruptibleMask_'. The right branch is wrapped
          -- in 'uninterruptibleMask_' so a kill cannot skip cleanup between
          -- acquisition, body and release.
          let acquireFxEnv = FxEnv mask_ mask_ crash live ()
              releaseFxEnv = FxEnv uninterruptibleMask_ uninterruptibleMask_ crash live ()
          acquisition <- runExceptT (runReaderT acquire acquireFxEnv)
          case acquisition of
            Left err -> return (Left err)
            Right (env, (Fx release)) -> uninterruptibleMask_ $ do
              let runRelease = withCleanupPhase restore live (runExceptT (runReaderT release releaseFxEnv))
              resOrErr <- runExceptT (runReaderT fx (FxEnv restore restore crash live env)) `onException` runRelease
              releasing <- runRelease
              return (resOrErr <* releasing)

-- |
-- Run an action while the current thread is in its cleanup phase.
--
-- On the first cleanup entry the thread's direct child futures are canceled
-- and joined before the release runs, so the release cannot close a resource
-- a child still uses. The depth is bookkeeping for fork-during-teardown: a
-- release that forks gets its child inlined instead of refused. No kill is
-- absorbed here; cleanup is uninterruptible, so a kill sent while the release
-- runs is delivered after the release completes.
withCleanupPhase :: forall a. (forall b. IO b -> IO b) -> TVar RunState -> IO a -> IO a
withCleanupPhase _unmask runState action = do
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
