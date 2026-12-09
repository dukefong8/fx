-- |
-- Scope abstraction for resource management, polymorphic over @m@.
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
newtype Scope m err env = Scope (Fx m () err (env, Fx m () err ()))

instance (Monad m) => Functor (Scope m err) where
  fmap f (Scope m) = Scope $ do
    (env, release) <- m
    return (f env, release)

instance (MonadFork m, MonadMask m, MonadSTM m, MonadEvaluate m) => Applicative (Scope m err) where
  pure env = Scope (pure (env, pure ()))
  (<*>) = ap

instance (MonadFork m, MonadMask m, MonadSTM m, MonadEvaluate m) => Monad (Scope m err) where
  return = pure
  Scope (Fx m1) >>= f =
    Scope $ Fx $ ReaderT $ \(FxEnv runIO escape crash live ()) -> ExceptT $
      mask $ \restore -> do
        r1 <- restore (runExceptT (runReaderT m1 (FxEnv runIO escape crash live ())))
        case r1 of
          Left e -> pure (Left e)
          Right (env, Fx rel1) -> withReleaseChain $ \unmasked -> do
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
andReleases :: (MonadMask m) => Fx m () err () -> Fx m () err () -> Fx m () err ()
andReleases (Fx later) (Fx earlier) =
  Fx $ ReaderT $ \fxEnv -> ExceptT $
    uninterruptibleMask_ $ do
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
withReleaseChain :: (MonadMask m) => ((forall a. m a -> m a) -> m b) -> m b
withReleaseChain action = mask_ (uninterruptibleMask action)

instance (Monad m) => Bifunctor (Scope m) where
  bimap lf rf (Scope m) = Scope (bimap lf (bimap rf (first lf)) m)
  second = fmap

instance (MonadFork m, MonadMask m, MonadSTM m, MonadEvaluate m) => MonadError err (Scope m err) where
  throwError err = Scope (throwError err)
  catchError (Scope m) handler =
    Scope $
      catchError m $ \err ->
        let Scope m2 = handler err
         in m2

instance (MonadFork m, MonadMask m, MonadSTM m, MonadEvaluate m, MonadIO m) => MonadIO (Scope m SomeException) where
  liftIO io = Scope (liftIO io >>= \env -> return (env, pure ()))

-- |
-- Create a scope from an acquiring effect.
acquire :: (Monad m) => Fx m () err env -> Scope m err env
acquire acquireFx = Scope do
  env <- acquireFx
  return (env, pure ())

-- |
-- Add a release action to an existing resource provider.
releasing :: (MonadMask m) => Fx m env err () -> Scope m err env -> Scope m err env
releasing release (Scope m) = Scope $ do
  (env, existingRelease) <- m
  return (env, andReleases existingRelease (closeEnv env release))

-- |
-- Schedule an action to be run after the scope is exited.
registerRelease :: (Monad m) => Fx m () err () -> Scope m err ()
registerRelease release =
  Scope $ pure ((), release)

-- |
-- Run this release at the release chain's escape state instead of
-- uninterruptibly.
interruptibleRelease :: Fx m env err res -> Fx m env err res
interruptibleRelease (Fx m) =
  Fx $ ReaderT $ \(FxEnv _ escape crash live env) ->
    ExceptT $ escape (runExceptT (runReaderT m (FxEnv escape escape crash live env)))

-- |
-- Execute Fx in the scope of a provided environment.
scoping ::
  (MonadFork m, MonadMask m, MonadSTM m) =>
  Scope m err env ->
  Fx m env err res ->
  Fx m env' err res
scoping (Scope (Fx acquire)) (Fx fx) =
  Fx $
    ReaderT $
      \(FxEnv _ _ crash live _) -> ExceptT $
        mask $ \restore -> do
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
withCleanupPhase ::
  forall m a.
  (MonadFork m, MonadSTM m, MonadMask m) =>
  StrictTVar m (RunState m) ->
  m a ->
  m a
withCleanupPhase runState action = do
  tid <- myThreadId
  first <- atomically (enterCleanup runState tid)
  (when first (cancelChildrenAndJoin runState tid) >> action)
    `finally` atomically (exitCleanup runState tid)

closeEnv :: env -> Fx m env err res -> Fx m env' err res
closeEnv env (Fx fx) =
  Fx $
    ReaderT $
      \(FxEnv runIO unmask crash live _) ->
        ExceptT $
          runExceptT (runReaderT fx (FxEnv runIO unmask crash live env))

instance (Monad m) => RunsFx m () err (Scope m err) where
  runFx fx = Scope do
    res <- fx
    pure (res, pure ())
