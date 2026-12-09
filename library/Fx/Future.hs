-- |
-- Future abstraction for concurrent computations, polymorphic over @m@.
module Fx.Future
  ( Future,
    async,
    await,
    cancel,
  )
where

import Fx.Fx
import Fx.Prelude
import qualified Fx.Strings as Strings

-- |
-- Handle to a result of an action which may still be being executed on another thread.
data Future m err res
  = Future
      (Maybe (ThreadId m))
      (Compose (STM m) (Either (FutureError err)) res)

-- |
-- Why a future has no result.
data FutureError err
  = FutureFailed err
  | FutureCancelled SomeAsyncException
  | FutureCrashed SomeException

instance Functor FutureError where
  fmap f (FutureFailed err) = FutureFailed (f err)
  fmap _ (FutureCancelled asyncExc) = FutureCancelled asyncExc
  fmap _ (FutureCrashed exc) = FutureCrashed exc

futureErrorOf :: SomeException -> FutureError err
futureErrorOf exc = case fromException exc of
  Just (asyncExc :: SomeAsyncException) -> FutureCancelled asyncExc
  Nothing -> FutureCrashed exc

instance (Functor (STM m)) => Functor (Future m err) where
  fmap f (Future tid result) = Future tid (fmap f result)

instance (MonadSTM m) => Applicative (Future m err) where
  pure a = Future Nothing (pure a)
  Future tid1 resultF <*> Future tid2 resultA =
    Future (tid1 <|> tid2) (resultF <*> resultA)

instance (MonadSTM m) => Alternative (Future m err) where
  empty = Future Nothing (Compose retry)
  Future tid1 (Compose stm1) <|> Future tid2 (Compose stm2) =
    Future (tid1 <|> tid2) (Compose (orElse stm1 stm2))

instance (Functor (STM m)) => Bifunctor (Future m) where
  bimap lf rf = mapImpl (\(Compose m) -> Compose (fmap (bimap (fmap lf) rf) m))

mapImpl ::
  ( Compose (STM m) (Either (FutureError err1)) res1 ->
    Compose (STM m) (Either (FutureError err2)) res2
  ) ->
  Future m err1 res1 ->
  Future m err2 res2
mapImpl fn (Future tid m) = Future tid (fn m)

-- |
-- Spawn a thread and start running an effect on it.
async ::
  (MonadFork m, MonadMask m, MonadSTM m, MonadMVar m, MonadTest m) =>
  Fx m env err res ->
  Fx m env err' (Future m err res)
async (Fx m) =
  Fx $ ReaderT $ \(FxEnv runIO unmask crash runState env) -> lift $ do
    futureVar <- newEmptyTMVarIO
    childReady <- newEmptyMVar

    let postAsync self exc = case fromException exc of
          Just (asyncExc :: SomeAsyncException) -> crash callStack [self] (AsyncFxExceptionReason asyncExc)
          Nothing -> crash callStack [self] (BugFxExceptionReason (Strings.unexpectedException exc))
        handler = \case
          ThreadKilled -> do
            self <- myThreadId
            ownership <- unregisterOwnershipTreeIO runState self
            case ownership of
              Just False -> postAsync self (toException ThreadKilled)
              _ -> pure ()
            atomically (void (tryPutTMVar futureVar (Left (futureErrorOf (toException ThreadKilled)))))
          exc -> throwIO exc
        -- Run the body inline when teardown has started but this thread is
        -- in a cleanup phase (a release fanning out). The inline body runs
        -- under an uninterruptible mask, so the release completes and
        -- nothing outlives the run. This is also used after the registry
        -- has closed: a release already in flight may legitimately fork
        -- after a normal run return, and refusing it would abort the rest
        -- of that release and leak what follows the fork.
        runInline self = do
          let inlineCrash stack tids dls = crash stack (self : tids) dls
              postInline exc = case fromException exc of
                Just (asyncExc :: SomeAsyncException) ->
                  inlineCrash callStack [] (AsyncFxExceptionReason asyncExc)
                Nothing ->
                  inlineCrash callStack [] (BugFxExceptionReason (Strings.unexpectedException exc))
              handleInline exc
                | Just ThreadKilled <- fromException exc = postInline exc
                | Just (asyncExc :: SomeAsyncException) <- fromException exc =
                    inlineCrash callStack [] (AsyncFxExceptionReason asyncExc)
                | Just errorCall <- fromException exc =
                    inlineCrash callStack [] (ErrorCallFxExceptionReason errorCall)
                | otherwise =
                    inlineCrash callStack [] (BugFxExceptionReason (Strings.unexpectedException exc))
          join $
            catch
              ( do
                  res <- runExceptT (runReaderT m (FxEnv uninterruptibleMask_ uninterruptibleMask_ inlineCrash runState env))
                  return $ do
                    atomically (putTMVar futureVar (first FutureFailed res))
              )
              ( \exc -> return $ do
                  handleInline exc
                  atomically (putTMVar futureVar (Left (futureErrorOf exc)))
              )
          pure (Future Nothing (Compose (readTMVar futureVar)))
    uninterruptibleMask_ do
      self <- myThreadId
      intent <- atomically (registerIntent runState)
      case intent of
        RunClosed -> do
          depth <- atomically (cleanupDepthOf runState self)
          if depth > 0
            then runInline self
            else throwIO (ErrorCall "fx: run closed")
        RunClosing -> do
          depth <- atomically (cleanupDepthOf runState self)
          if depth > 0
            then runInline self
            else throwIO ThreadKilled
        Starting -> do
          tid <- (forkIOWithUnmask $ \unmaskChild -> handle handler do
            takeMVar childReady
            unmaskChild do
              tid <- myThreadId
              labelThread tid "fx-child"
              -- Mark the child racy so schedule exploration can reverse it
              -- against its parent. No-op under 'IO'.
              exploreRaces

              let childCrash stack tids dls = crash stack (tid : tids) dls
                  removeSelf = unregisterTreeIO runState tid
                  fillCrashed =
                    atomically $
                      void $
                        tryPutTMVar
                          futureVar
                          (Left (FutureCrashed (toException (ErrorCall "fx: child exited without a result"))))

                  postAsync exc = case fromException exc of
                    Just (asyncExc :: SomeAsyncException) ->
                      childCrash callStack [] (AsyncFxExceptionReason asyncExc)
                    Nothing ->
                      childCrash callStack [] (BugFxExceptionReason (Strings.unexpectedException exc))
                  handlePhase phase exc
                    | Just ThreadKilled <- fromException exc = case phase of
                        Just False -> postAsync exc
                        _ -> pure ()
                    | Just (asyncExc :: SomeAsyncException) <- fromException exc =
                        childCrash callStack [] (AsyncFxExceptionReason asyncExc)
                    | Just errorCall <- fromException exc =
                        childCrash callStack [] (ErrorCallFxExceptionReason errorCall)
                    | otherwise =
                        childCrash callStack [] (BugFxExceptionReason (Strings.unexpectedException exc))

              -- The future is filled on every exit path. Without the
              -- final 'fillCrashed', an exception escaping this block
              -- (including one raised while handling another) would leave
              -- 'await' blocked forever, turning a failure into a hang.
              let body =
                    join $
                      catch
                        ( do
                            res <- runExceptT (runReaderT m (FxEnv unmaskChild unmaskChild childCrash runState env))
                            return $
                              uninterruptibleMask_ do
                                removeSelf
                                atomically (putTMVar futureVar (first FutureFailed res))
                        )
                        -- Perform cleanup and fill the future inside the
                        -- handler while async exceptions are masked. If the
                        -- handler merely returned an action for 'join' to
                        -- run after the catch restored the ambient mask, a
                        -- second queued async could kill the child first,
                        -- leaving a stale registry entry (abandonment wedges)
                        -- or a crash payload for a cancelled future.
                        ( \exc -> do
                            uninterruptibleMask_ do
                              phase <- unregisterOwnershipTreeIO runState tid
                              handlePhase phase exc
                              atomically (putTMVar futureVar (Left (futureErrorOf exc)))
                            pure (pure ())
                        )
              body `onException` fillCrashed
            ) `onException` atomically (abortIntent runState)
          atomically (registerThread runState (Just self) tid)
          putMVar childReady ()
          pure (Future (Just tid) (Compose (readTMVar futureVar)))

-- |
-- Block until the future completes either with a result or an error.
--
-- Awaiting the current thread's own future is a guaranteed deadlock: the
-- future can only complete after the thread that holds it returns. Rather
-- than hang, this is reported as a fatal defect, so a self-join surfaces
-- as a failure instead of a stuck run.
await ::
  (MonadSTM m, MonadCatch m, MonadThread m) =>
  Future m err res ->
  Fx m env err res
await (Future mTid m) =
  Fx $ ReaderT $ \(FxEnv runIO _ crash _ _) ->
    ExceptT $ do
      self <- myThreadId
      case mTid of
        Just tid | tid == self -> do
          -- A self-await is a defect in the caller's program, not in this
          -- library: report it as an 'ErrorCall', never as a library bug.
          let err = ErrorCall (Strings.awaitOwnFuture)
          crash callStack [] (ErrorCallFxExceptionReason err)
          throwIO err
        _ -> do
          futureStatus <-
            catch (runIO (atomically (getCompose m))) $ \exc ->
              case fromException exc of
                Just (asyncExc :: SomeAsyncException) -> throwIO asyncExc
                Nothing -> do
                  crash callStack [] (BugFxExceptionReason (Strings.failedWaitingForResult exc))
                  throwIO (ErrorCall "Thread crashed with uncaught exception waiting for result.")
          case futureStatus of
            Right res -> return (Right res)
            Left (FutureFailed err) -> return (Left err)
            Left (FutureCancelled asyncExc) -> throwIO asyncExc
            Left (FutureCrashed exc) -> do
              crash callStack [] (BugFxExceptionReason (Strings.failedWaitingForResult exc))
              throwIO (ErrorCall "Thread crashed with uncaught exception waiting for result.")

-- |
-- Cancel a future.
cancel ::
  (MonadFork m, MonadSTM m, MonadMask m) =>
  Future m err res ->
  Fx m env err' ()
cancel (Future Nothing _) = return ()
cancel (Future (Just tid) _) =
  Fx $ ReaderT $ \(FxEnv _ _ _ runState _) -> ExceptT $ mask_ $ do
    atomically (markOurs runState tid)
    forkDeliver "fx-cancel-deliver" runState tid
    pure (Right ())
