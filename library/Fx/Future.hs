-- |
-- Future abstraction for concurrent computations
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
import GHC.Stack (callStack)

-- |
-- Handle to a result of an action which may still be being executed on another thread.
data Future err res
  = Future
      (Maybe ThreadId)
      (Compose STM (Either (FutureError err)) res)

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

instance Functor (Future err) where
  fmap f (Future tid result) = Future tid (fmap f result)

instance Applicative (Future err) where
  pure a = Future Nothing (pure a)
  Future tid1 resultF <*> Future tid2 resultA =
    Future (tid1 <|> tid2) (resultF <*> resultA)

instance Alternative (Future err) where
  empty = Future Nothing empty
  Future tid1 result1 <|> Future tid2 result2 =
    -- When one completes, cancel the other
    Future (tid1 <|> tid2) (result1 <|> result2)

instance Bifunctor Future where
  bimap lf rf = mapImpl (mapCompose (fmap (bimap (fmap lf) rf)))

mapImpl ::
  ( Compose STM (Either (FutureError err1)) res1 ->
    Compose STM (Either (FutureError err2)) res2
  ) ->
  Future err1 res1 ->
  Future err2 res2
mapImpl fn (Future tid m) = Future tid (fn m)

-- |
-- Spawn a thread and start running an effect on it,
-- returning the associated future.
--
-- Fatal errors on the spawned thread are guaranteed to get propagated to the top.
-- By fatal errors we mean calls to `error`, `fail` and uncaught exceptions.
--
-- Normal errors (the explicit @err@ parameter) will only propagate
-- if you use `await` at some point.
--
-- A future canceled through 'cancel' or by its parent rethrows the
-- cancellation async from 'await'. A synchronous crash is reported through
-- 'await' as a waiting failure with the original exception. The child's fatal
-- remains the run's report.
--
-- A child future is owned by the parent that forked it. When the parent
-- enters its first scope cleanup, it cancels and joins its direct children
-- before that release runs, so the release cannot close a resource a child
-- still uses. A parent without a scope cancels its children after its body
-- returns without joining. A normal run return cancels every live child
-- without joining. Await the future if you need its result, or if its
-- release must finish before the parent returns.
async :: Fx env err res -> Fx env err' (Future err res)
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
            -- The inner path already classified the kills it observed, so an
            -- entry still present here means the kill landed outside that
            -- scope. A runtime-owned kill is the sweep's or a cancel's:
            -- silent. A foreign kill is posted as an async fatal. A missing
            -- entry is a kill racing the success-path unregister; the child
            -- was already completing, so there is nothing left to report.
            case ownership of
              Just False -> postAsync self (toException ThreadKilled)
              _ -> pure ()
            atomically (void (tryPutTMVar futureVar (Left (futureErrorOf (toException ThreadKilled)))))
          exc -> throwIO exc
    -- Announce, fork and register under one uninterruptible mask. The sweep
    -- waits on in-flight intents before snapshotting, so a kill between the
    -- announcement and the registration must not skip `abortIntent`: a leaked
    -- intent keeps `starting` non-zero and every abandon of the run waits
    -- forever.
    uninterruptibleMask_ do
      self <- myThreadId
      intent <- atomically (registerIntent runState)
      case intent of
        -- The run is over: forking now is a bug in the forker. Fail loudly
        -- so the leak is found instead of silently detaching into a dead
        -- registry.
        RunClosed -> throwIO (ErrorCall "fx: run closed")
        -- Teardown has started: fail into it instead of forking a child no
        -- sweep would ever see. A cleanup-phase fork (a release fanning
        -- out) runs inline instead: refusing would abort the release with
        -- a kill to self, while forking would leave a child for the next
        -- sweep pass to kill before the release can await it. Inline, the
        -- release runs to completion and nothing outlives the run. This is
        -- sequential, so a fan-out that depends on true concurrency (e.g. a
        -- race with a timeout) can stall instead of completing; keep
        -- teardown-time fan-outs to parallel joins.
        RunClosing -> do
          depth <- atomically (cleanupDepthOf runState self)
          if depth > 0
            then do
              -- Kept in sync with the child finalize below: death
              -- classification is identical, with no registry entry to
              -- remove or consult — any kill observed here is foreign, so
              -- it is posted as an async fatal.
              -- This runs inside a release: do not unmask. A pending
              -- runtime-owned kill would otherwise fire here and abort the
              -- rest of the release.
              do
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
            else throwIO ThreadKilled
        Starting -> do
          tid <- (forkIOWithUnmask $ \unmaskChild -> handle handler do
            takeMVar childReady
            -- Reset the inherited uninterruptible mask after the ready gate, so
            -- a kill can reach the child: post-registration, so no new race with
            -- the sweep, and startup stays kill-safe. A plain mask would not
            -- override the outer uninterruptible state, and restoring the
            -- ambient would inherit the forker's masking: the with-unmask fork
            -- runs the child fully unmasked instead.
            unmaskChild do
              tid <- myThreadId
              labelThread tid "fx-child"

              let childCrash stack tids dls = crash stack (tid : tids) dls
                  removeSelf = unregisterTreeIO runState tid

                  -- Death classification is atomic remove-and-report, so the verdict
                  -- never observes a claim committed after the check. A claimed
                  -- kill belongs to the sweep or a deferred cancel and ends the
                  -- future silent. An unclaimed kill is foreign and is posted as
                  -- an async fatal, like any other async. Any other asynchronous
                  -- exception is posted as a fatal failure here, so an awaiter
                  -- sees it instead of an uncaught exception leaving the future
                  -- unfilled.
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

              -- Unregistered on the way out of either outcome. The child waits on
              -- `childReady` until the parent has registered it, so unregister
              -- always finds the entry and cleanup cannot precede registration.
              join $
                catch
                  ( do
                      res <- runExceptT (runReaderT m (FxEnv unmaskChild unmaskChild childCrash runState env))
                      return $
                        -- Keep the completed result and the registry removal in
                        -- one uninterruptible step. A kill between them would
                        -- otherwise turn a completed body into an empty future.
                        uninterruptibleMask_ do
                          removeSelf
                          atomically (putTMVar futureVar (first FutureFailed res))
                  )
                  ( \exc -> return $ do
                      phase <- unregisterOwnershipTreeIO runState tid
                      handlePhase phase exc
                      atomically (putTMVar futureVar (Left (futureErrorOf exc)))
                  )
            ) `onException` atomically (abortIntent runState)
          -- Record the fork, resolving the announced intent, before releasing
          -- `childReady` so the child never runs ahead of registration. The
          -- sweep waits on in-flight intents before snapshotting, so a fork
          -- racing teardown is either recorded (hence killed) or refused.
          atomically (registerThread runState (Just self) tid)
          putMVar childReady ()
          pure (Future (Just tid) (Compose (readTMVar futureVar)))

-- |
-- Block until the future completes either with a result or an error.
--
-- A future canceled through 'cancel' or by its parent rethrows the
-- cancellation async here. A future that crashed synchronously reports the
-- waiting failure with the original exception. The child's fatal remains the
-- run's report.
await :: Future err res -> Fx env err res
await (Future _ m) =
  Fx $ ReaderT $ \(FxEnv runIO _ crash _ _) ->
    ExceptT $ do
      futureStatus <-
        catch (runIO (atomically (getCompose m))) $ \exc ->
          case fromException exc of
            Just (asyncExc :: SomeAsyncException) -> throwIO asyncExc
            Nothing -> do
              crash callStack [] (BugFxExceptionReason (Strings.failedWaitingForResult exc))
              fail "Thread crashed with uncaught exception waiting for result."
      case futureStatus of
        Right res -> return (Right res)
        Left (FutureFailed err) -> return (Left err)
        Left (FutureCancelled asyncExc) -> throwIO asyncExc
        Left (FutureCrashed exc) -> do
          crash callStack [] (BugFxExceptionReason (Strings.failedWaitingForResult exc))
          fail "Thread crashed with uncaught exception waiting for result."

-- |
-- Cancel a future. The kill is marked runtime-owned and handed to a private
-- deliverer, so the call returns without waiting for a target parked in an
-- uninterruptible acquire or an interruptible body. A target in a default
-- release is killed only after the release completes, because cleanup is
-- uninterruptible. A release wrapped in 'Fx.Scope.interruptibleRelease' is
-- killed at its next interruptible operation when the surrounding release
-- context is cancellable. The ownership mark is what keeps the resulting
-- 'ThreadKilled' from being classified as a foreign failure. Awaiting the
-- canceled future rethrows the cancellation async from 'await'.
cancel :: Future err res -> Fx env err' ()
cancel (Future Nothing _) = return ()
cancel (Future (Just tid) _) =
  Fx $ ReaderT $ \(FxEnv _ _ _ runState _) -> ExceptT $ mask_ $ do
    atomically (markOurs runState tid)
    forkDeliver "fx-cancel-deliver" runState tid
    pure (Right ())
