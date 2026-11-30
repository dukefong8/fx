-- |
-- Core Fx operations and execution
module Fx.Fx
  ( Fx (..),
    FxEnv (..),
    FxException (..),
    FxExceptionReason (..),
    ThreadPhase (..),
    ClaimState (..),
    RunState (..),
    Starting (..),
    CancelAction (..),
    SweepStep (..),
    initialThreadPhase,
    registerIntent,
    abortIntent,
    registerThread,
    unregister,
    unregisterWithPhase,
    takeSweepOwnership,
    enterCleanup,
    exitCleanup,
    claimStateOf,
    cleanupDepthOf,
    claimForSweep,
    snapshotRunState,
    waitForChange,
    deliverClaim,
    forkDeliver,
    claimForCancel,
    unclaimClaim,
    absorbClaim,
    recheckAbsorb,

    -- * Execution
    runFxInIO,
    RunsFx (..),

    -- ** Environment handling
    mapEnv,

    -- ** Error handling
    throwErr,
    handleErr,
    mapErr,
    liftErr,
    exposeErr,
    absorbErr,

    -- ** IO execution
    runTotalIO,
    runPartialIO,
    runExceptionalIO,
  )
where

import Fx.Prelude
import qualified Data.Map.Strict as Map
import qualified Fx.Strings as Strings
import GHC.Stack (CallStack, HasCallStack, callStack, prettyCallStack)

-- * Helper types and instances

-- |
-- Abandonment claim state for a thread of the current run.
data ClaimState
  = Unclaimed
  | -- | The sweep claimed the thread and is sending a kill.
    Claimed
  | -- | The claimed kill was delivered.
    Delivered
  deriving stock (Eq, Show)

-- |
-- Lifecycle phase of a thread of the current run.
--
-- Cleanup nesting depth and abandonment claim state are tracked separately
-- so recording kill delivery never clobbers the active cleanup depth.
-- A deferred cancel request waits for the outermost cleanup to exit.
data ThreadPhase = ThreadPhase
  { cleanupDepth :: !Int,
    claimState :: !ClaimState,
    cancelPending :: !Bool
  }
  deriving stock (Eq, Show)

initialThreadPhase :: ThreadPhase
initialThreadPhase = ThreadPhase 0 Unclaimed False

-- |
-- Registry of the current run: live threads with their lifecycle phase,
-- in-flight forks not yet recorded, whether teardown has started, and
-- whether the run is over. A closed registry rejects every new fork loudly.
data RunState = RunState
  { live :: !(Map.Map ThreadId ThreadPhase),
    starting :: !Int,
    closing :: !Bool,
    closed :: !Bool
  }
  deriving stock (Eq, Show)

-- |
-- Answer of a fork intent: proceed with the fork or fail into teardown.
data Starting
  = Starting
  | RunClosing
  | RunClosed
  deriving stock (Eq, Show)

-- |
-- Answer of a cancel request: kill now, honour at cleanup exit, hands off
-- to the sweep, or the target is already gone.
data CancelAction
  = CancelNow
  | CancelDeferred
  | CancelHandled
  | CancelGone
  deriving stock (Eq, Show)

-- |
-- Answer of a sweep scan: victims claimed, threads to wait for, or nothing left.
data SweepStep
  = SweepPass [ThreadId]
  | SweepIdle
  | SweepEmpty
  deriving stock (Eq, Show)

-- |
-- Runtime and application environment.
data FxEnv env
  = FxEnv
      -- | Masking policy for user IO in the current context.
      (forall a. IO a -> IO a)
      -- | Restore the ambient masking state, used to absorb a claimed kill.
      (forall a. IO a -> IO a)
      -- | Crash.
      (CallStack -> [ThreadId] -> FxExceptionReason -> IO ())
      -- | Threads forked by the current run with their lifecycle phase.
      -- 'abandonRun' claims a thread when its cleanup depth is zero before
      -- sending a kill, and records delivery afterward.
      (TVar RunState)
      -- | User environment.
      env

-- |
-- Fatal failure of an `Fx` application.
data FxException = FxException [ThreadId] FxExceptionReason CallStack

-- |
-- Reason of a fatal failure of an `Fx` application.
data FxExceptionReason
  = UncaughtExceptionFxExceptionReason SomeException
  | AsyncFxExceptionReason SomeAsyncException
  | ErrorCallFxExceptionReason ErrorCall
  | BugFxExceptionReason String

instance Show FxException where
  show (FxException tids reason stack) =
    Strings.fatalErrorAtThreadPath tids (show reason) ++ "\n\nCallStack (from origin of error):\n" ++ prettyCallStack stack

instance Exception FxException

instance Show FxExceptionReason where
  show = \case
    UncaughtExceptionFxExceptionReason exc -> Strings.uncaughtException exc
    AsyncFxExceptionReason asyncExc -> Strings.asyncException asyncExc
    ErrorCallFxExceptionReason errorCall -> show errorCall
    BugFxExceptionReason details -> Strings.bug details

-- * Fx type and instances

-- |
-- Effectful computation with explicit errors in the context of provided environment.
--
-- Think of it as a combination of `ReaderT` and `ExceptT` over `IO`, with some extra features for concurrency and error handling.
newtype Fx env err res = Fx (ReaderT (FxEnv env) (ExceptT err IO) res)

deriving instance Functor (Fx env err)

deriving instance Applicative (Fx env err)

deriving instance (Monoid err) => Alternative (Fx env err)

deriving instance Monad (Fx env err)

deriving instance (Monoid err) => MonadPlus (Fx env err)

instance MonadFail (Fx env err) where
  fail msg = Fx $
    ReaderT $
      \(FxEnv _ _ crash _ _) -> liftIO $ do
        crash callStack [] (ErrorCallFxExceptionReason (ErrorCall msg))
        fail "Crashed"

instance MonadIO (Fx env SomeException) where
  liftIO io = Fx $ ReaderT $ \(FxEnv runIO _ _ _ _) -> ExceptT $
    catch (Right <$> runIO io) $ \e ->
      case fromException e of
        Just (asyncExc :: SomeAsyncException) -> throwIO asyncExc
        Nothing -> pure (Left e)

instance MonadError err (Fx env err) where
  throwError err = Fx (lift (throwE err))
  catchError fx handler = Fx $ ReaderT $ \fxEnv -> ExceptT $ do
    a <- runExceptT (let Fx m = fx in runReaderT m fxEnv)
    case a of
      Right res -> return (Right res)
      Left err -> case handler err of
        Fx m -> runExceptT (runReaderT m fxEnv)

instance Bifunctor (Fx env) where
  bimap lf rf = mapTransformers (mapReaderT (mapExceptT (fmap (bimap lf rf))))

mapTransformers ::
  ( ReaderT (FxEnv env1) (ExceptT err1 IO) res1 ->
    ReaderT (FxEnv env2) (ExceptT err2 IO) res2
  ) ->
  Fx env1 err1 res1 ->
  Fx env2 err2 res2
mapTransformers fn (Fx m) = Fx (fn m)

-- * Async exception policy
--
-- Every phase of a run answers asynchronous exceptions the same way.
-- Cancellation is never lost and never reported as a typed error. In the
-- body, a kill reaches user IO, and the worker either owns the sweep or
-- leaves it to the waiter, then posts the kill as a fatal
-- 'AsyncFxExceptionReason' so the waiter wakes. The sweep claims each
-- thread while it is still in its body, kills oldest first, and repeats
-- while it claimed something, so no thread outlives its run. A thread
-- that enters cleanup first is never killed. Instead it absorbs the
-- claimed kill, drains the exceptions queued behind it, and runs its
-- release to completion. The first deferred exception, or 'ThreadKilled'
-- when there was none, is rethrown after the release, so cancellation
-- still ends the thread. Nesting depth keeps an inner cleanup from
-- re-arming the thread while an outer release is still running. The
-- waiter abandons the run on any outside kill and rethrows asynchronous
-- kills unchanged. Lifting operations ('runTotalIO', 'runExceptionalIO',
-- 'liftErr') and 'await' rethrow asynchronous exceptions rather than
-- mapping them into typed errors. Each kill blocks until delivered, so a
-- thread parked in an uninterruptible mask or a @safe@ foreign call
-- delays abandonment until it can be interrupted.
--
-- * IO Execution

-------------------------

-- |
-- Execute an effect with no environment and all errors handled.
--
-- Conventionally, this is what should be placed in the @main@ function.
runFxInIO :: (HasCallStack) => Fx () Void res -> IO res
runFxInIO (Fx m) = uninterruptibleMask $ \unmask -> do
  fatalErrChan <- newTQueueIO
  resVar <- newEmptyTMVarIO
  runState <- newTVarIO (RunState Map.empty 0 False False)
  workerReady <- newEmptyMVar

  workerTid <- forkIOWithUnmask $ \unmaskChild -> do
    takeMVar workerReady
    -- Reset the inherited uninterruptible mask after the ready gate, so a
    -- kill can reach the worker's body: post-registration, so no new race
    -- with the sweep, and startup stays kill-safe. A plain mask would not
    -- override the outer uninterruptible state, and restoring the ambient
    -- would inherit the caller's masking: the with-unmask fork runs the
    -- worker fully unmasked instead, independent of the caller.
    unmaskChild do
      tid <- myThreadId
      labelThread tid "fx-worker"
      let crash stack tids reason = atomically (writeTQueue fatalErrChan (FxException (tid : tids) reason stack))
          fxEnv = FxEnv unmaskChild unmaskChild crash runState ()
      -- Unregister on every death path via one top-level finally, so a
      -- corpse entry can never hang the abandon barrier.
      finally
        ( do
            finalize <-
              catch
                ( do
                    resOrVoid <- runExceptT (runReaderT m fxEnv)
                    return $ case resOrVoid of
                      Right res -> atomically (putTMVar resVar res)
                      Left a ->
                        catch
                          ( do
                              _ <- evaluate a
                              crash callStack [] (BugFxExceptionReason "Unexpected void")
                          )
                          (\errorCall -> crash callStack [] (ErrorCallFxExceptionReason errorCall))
                )
                ( \exc -> return $
                    case fromException exc of
                      -- An asynchronous exception that reached the worker, e.g. a
                      -- kill during unmasked user IO. If the registry entry is
                      -- still unclaimed, this worker drops itself and owns the
                      -- sweep, so children of the run do not outlive it. If the
                      -- sweep already claimed it, the waiter is abandoning the run
                      -- and sweeps the remaining threads itself. The post (not a
                      -- rethrow) is what wakes the waiter, so this stays a `crash`.
                      Just (asyncExc :: SomeAsyncException) -> do
                        owned <- atomically (takeSweepOwnership runState tid)
                        -- Post before sweeping, so a sweep defect cannot hide the failure.
                        crash callStack [] (AsyncFxExceptionReason asyncExc)
                        when owned (abandonRun runState)
                      Nothing -> case fromException exc of
                        -- Catch calls to `error`.
                        Just (errorCall :: ErrorCall) -> crash callStack [] (ErrorCallFxExceptionReason errorCall)
                        -- Anything else is a defect we could miss.
                        Nothing -> crash callStack [] (BugFxExceptionReason (Strings.unexpectedException exc))
                )

            -- The finalize step is a short, non-blocking critical section:
            -- a kill delivered after the body but before the result or fatal
            -- is recorded would leave the waiter with neither.
            uninterruptibleMask_ finalize
        )
        (atomically (unregister runState tid))

  -- Registered by this thread under the entry mask before releasing the
  -- worker, so the worker cannot enter cleanup before registration and the
  -- sweep cannot miss it between fork and its first instruction.
  atomically (modifyTVar' runState \rs -> rs {live = Map.insert workerTid initialThreadPhase (live rs)})
  putMVar workerReady ()

  -- Wait for fatal error or result. A fatal is swept before it is thrown,
  -- so sync worker death and child-posted fatals leave no orphans. The
  -- throw itself stays outside the waiter catch, so sweeping never masks
  -- the failure it reports.
  outcome <-
    catch
      ( unmask $
          atomically $
            asum
              [ do
                  fatalErr <- readTQueue fatalErrChan
                  return $ Left fatalErr,
                do
                  res <- readTMVar resVar
                  return $ Right res
              ]
      )
      ( \(exc :: SomeException) -> do
          -- The waiter was abandoned from outside or failed unexpectedly.
          -- Kill the worker's threads before leaving so none outlive the run.
          abandonRun runState
          atomically (modifyTVar' runState \rs -> rs {closed = True})
          case fromException exc of
            Just (_ :: SomeAsyncException) ->
              throwIO exc
            Nothing ->
              throwIO (FxException [] (BugFxExceptionReason (Strings.failedWaitingForFinalResult exc)) callStack)
      )
  -- The run is over: no new fork may be recorded into this registry. Mark
  -- it closed so a leaked post-run fork fails loudly instead of silently
  -- detaching into a dead registry.
  atomically (modifyTVar' runState \rs -> rs {closed = True})
  case outcome of
    Left fatalErr -> do
      abandonRun runState
      throwIO fatalErr
    Right res -> pure res

-- |
-- Terminate the threads of an abandoned run.
--
-- A thread is killed only if the sweep can claim it while it is in its body.
-- The claim is committed in STM before the kill is sent, so a thread that
-- enters cleanup first is never killed. A thread that loses the claim to the
-- sweep waits for delivery and absorbs the kill before its release runs, so
-- no kill can land inside the release.
--
-- Each pass claims every thread that is idle at that instant and kills them
-- oldest-first as a promptness heuristic, not a sequence guarantee: a fork
-- racing teardown is either recorded (hence killed by a later pass) or
-- refused (when closing), so the barrier holds regardless of kill order.
-- When a pass claims nothing but the registry is non-empty, the loop
-- waits for the registry to change instead of terminating, which catches
-- a thread that leaves cleanup after the pass's snapshot. The closing
-- flag set by the idle pass is committed first: the wait runs in its own
-- transaction, since a retry would roll the flag back. The loop only ends
-- on a quiescent registry, so abandoning is also the join: every thread
-- unregisters on death, and the run does not return until all of them have.
--
-- Each victim is delivered by its own private thread, so a target that
-- cannot accept a kill delays only its own reaping; the join still waits for
-- it, but the other victims are reaped and their releases run.
--
-- A @safe@ foreign call is not interruptible while it runs, so a thread
-- blocked in one delays abandonment until the call returns. Use an
-- interruptible foreign call for operations that must be cancellable.
abandonRun :: TVar RunState -> IO ()
abandonRun runState = uninterruptibleMask_ do
  self <- myThreadId
  let loop = do
        -- The snapshot is taken in the same transaction as the claim, so
        -- no registry change can slip between them unobserved: any change
        -- the sweep has not yet acted on wakes the wait below.
        (step, snap) <- atomically $ do
          step <- claimForSweep runState self
          snap <- snapshotRunState runState
          pure (step, snap)
        case step of
          SweepPass victims -> mapM_ (forkDeliver "fx-sweep-deliver" runState) victims >> loop
          SweepIdle -> atomically (waitForChange runState snap) >> loop
          SweepEmpty -> pure ()
  loop

-- |
-- Announce a fork before forking, so a concurrent sweep waits for the
-- child to be recorded instead of snapshotting past it. 'Starting' means
-- the fork may proceed, 'RunClosing' means teardown has started and the
-- forker must fail into it instead of forking, and 'RunClosed' means the
-- run is over and forking is a bug in the forker.
registerIntent :: TVar RunState -> STM Starting
registerIntent runState = do
  rs <- readTVar runState
  if closed rs
    then pure RunClosed
    else if closing rs
      then pure RunClosing
      else do
        writeTVar runState rs {starting = starting rs + 1}
        pure Starting

-- |
-- Withdraw a fork intent announced with 'registerIntent' when the fork
-- itself throws, so a sweep never waits on a child that will never arrive.
abortIntent :: TVar RunState -> STM ()
abortIntent runState = modifyTVar' runState \rs -> rs {starting = starting rs - 1}

-- |
-- Record a forked thread, resolving the intent announced with
-- 'registerIntent'. Never rejects: a rejected parked child would be
-- unkillable, so the check lives before the fork instead.
registerThread :: TVar RunState -> ThreadId -> STM ()
registerThread runState tid =
  modifyTVar' runState \rs -> rs {starting = starting rs - 1, live = Map.insert tid initialThreadPhase (live rs)}

-- |
-- Remove a thread from the registry.
unregister :: TVar RunState -> ThreadId -> STM ()
unregister runState tid = modifyTVar' runState \rs -> rs {live = Map.delete tid (live rs)}

-- |
-- Atomically remove a thread and report its claim state, so death
-- classification never observes a claim committed after the check.
unregisterWithPhase :: TVar RunState -> ThreadId -> STM (Maybe ClaimState)
unregisterWithPhase runState tid = do
  rs <- readTVar runState
  case Map.lookup tid (live rs) of
    Nothing -> pure Nothing
    Just phase -> do
      writeTVar runState rs {live = Map.delete tid (live rs)}
      pure (Just (claimState phase))

-- |
-- Remove the sweep owner from the registry when it is still unclaimed, so
-- the owner never ends up as its own victim.
takeSweepOwnership :: TVar RunState -> ThreadId -> STM Bool
takeSweepOwnership runState tid = do
  rs <- readTVar runState
  case Map.lookup tid (live rs) of
    Just (ThreadPhase 0 Unclaimed _) -> do
      writeTVar runState rs {live = Map.delete tid (live rs)}
      pure True
    _ -> pure False

-- |
-- Enter the cleanup phase for the current thread.
--
-- Returns 'True' when an abandon claim was already committed for this
-- thread at cleanup entry. The caller must then absorb the kill before
-- running its release.
enterCleanup :: TVar RunState -> ThreadId -> STM Bool
enterCleanup runState tid = do
  rs <- readTVar runState
  case Map.lookup tid (live rs) of
    Just (ThreadPhase depth claim pending) -> do
      writeTVar runState rs {live = Map.insert tid (ThreadPhase (depth + 1) claim pending) (live rs)}
      pure (depth == 0 && claim == Claimed)
    Nothing -> pure False

-- |
-- Leave one level of the cleanup phase.
--
-- Returns 'True' when a cancel was deferred while this thread was in
-- cleanup and the outermost cleanup just exited. The caller must then
-- raise the kill itself, so a deferred cancel is never lost.
exitCleanup :: TVar RunState -> ThreadId -> STM Bool
exitCleanup runState tid = do
  rs <- readTVar runState
  case Map.lookup tid (live rs) of
    Just (ThreadPhase depth claim pending) -> do
      let depth' = max 0 (depth - 1)
          honoured = depth' == 0 && pending
          phase' = ThreadPhase depth' (if honoured then Delivered else claim) False
      writeTVar runState rs {live = Map.insert tid phase' (live rs)}
      pure honoured
    Nothing -> pure False

-- |
-- Report the claim state of a thread without removing it.
claimStateOf :: TVar RunState -> ThreadId -> STM (Maybe ClaimState)
claimStateOf runState tid = do
  rs <- readTVar runState
  pure (claimState <$> Map.lookup tid (live rs))

-- |
-- Cleanup nesting depth of a thread, or zero when the thread is not
-- registered. Read-only: never alters the registry.
cleanupDepthOf :: TVar RunState -> ThreadId -> STM Int
cleanupDepthOf runState tid = do
  rs <- readTVar runState
  pure (maybe 0 cleanupDepth (Map.lookup tid (live rs)))

-- |
-- Claim the sweep's victims: every thread still in its body, oldest first.
-- The caller is never its own victim. Waits for in-flight forks to be
-- recorded before snapshotting, so a racing fork is always either recorded
-- (hence killed) or refused (when closing). Sets 'closing' without ever
-- gating on it, so teardown stays observable.
claimForSweep :: TVar RunState -> ThreadId -> STM SweepStep
claimForSweep runState self = do
  rs <- readTVar runState
  when (starting rs /= 0) retry
  let victims = [tid | (tid, ThreadPhase 0 Unclaimed _) <- Map.toAscList (live rs), tid /= self]
  if null victims
    then
      if Map.null (Map.delete self (live rs))
        then pure SweepEmpty
        else do
          -- Teardown has started even when this pass claims nothing: a fork
          -- racing the sweep from here on fails into teardown instead of
          -- being born for the next pass to reap.
          writeTVar runState rs {closing = True}
          pure SweepIdle
    else do
      writeTVar runState rs {live = foldl' (\m tid -> Map.adjust (\p -> p {claimState = Claimed}) tid m) (live rs) victims, closing = True}
      pure (SweepPass victims)

-- |
-- Snapshot the registry for change-waiting: live phases and in-flight fork
-- count. Read-only: never alters the registry.
snapshotRunState :: TVar RunState -> STM (Map.Map ThreadId ThreadPhase, Int)
snapshotRunState runState = do
  rs <- readTVar runState
  pure (live rs, starting rs)

-- |
-- Block until the registry differs from a snapshot: a thread unregistered,
-- a phase changed, or a fork resolved. Read-only: never alters the registry.
waitForChange :: TVar RunState -> (Map.Map ThreadId ThreadPhase, Int) -> STM ()
waitForChange runState (liveSnap, startingSnap) = do
  rs <- readTVar runState
  unless (live rs /= liveSnap || starting rs /= startingSnap) retry

-- |
-- Deliver a claimed kill and record the delivery in one uninterruptible
-- step. The record is updated, never inserted, and marked even when the
-- send fails, so a claim always reaches 'Delivered'. A kill to the
-- deliverer itself is rethrown, never swallowed as a send failure.
deliverClaim :: TVar RunState -> ThreadId -> IO ()
deliverClaim runState tid = uninterruptibleMask_ do
  killThread tid `catch` \exc -> case fromException exc of
    Just (_ :: SomeAsyncException) -> throwIO exc
    Nothing -> pure ()
  atomically (modifyTVar' runState \rs -> rs {live = Map.adjust (\p -> p {claimState = Delivered}) tid (live rs)})

-- |
-- Route a cancel through the claim protocol. Never blocks and never
-- double-kills: only a body-phase claim kills now, an in-cleanup target
-- defers to cleanup exit, and an already-claimed target is left to the
-- sweep that claimed it.
claimForCancel :: TVar RunState -> ThreadId -> STM CancelAction
claimForCancel runState tid = do
  rs <- readTVar runState
  case Map.lookup tid (live rs) of
    Nothing -> pure CancelGone
    Just (ThreadPhase depth claim _) -> case claim of
      Claimed -> pure CancelHandled
      Delivered -> pure CancelHandled
      Unclaimed
        | depth == 0 -> do
            writeTVar runState rs {live = Map.insert tid (ThreadPhase 0 Claimed False) (live rs)}
            pure CancelNow
        | otherwise -> do
            writeTVar runState rs {live = Map.insert tid (ThreadPhase depth Unclaimed True) (live rs)}
            pure CancelDeferred

-- |
-- Withdraw a claim when its deliverer could not be started, so the thread
-- stays claimable instead of wedging as 'Claimed' forever. Never reopens a
-- delivered claim.
unclaimClaim :: TVar RunState -> ThreadId -> STM ()
unclaimClaim runState tid =
  modifyTVar' runState \rs ->
    rs {live = Map.adjust (\p -> if claimState p == Claimed then p {claimState = Unclaimed} else p) tid (live rs)}

-- |
-- Start a private deliverer for a claimed thread, so one target that cannot
-- accept a kill delays only its own reaping. If the fork itself fails, the
-- claim is reopened for a later sweep or cancel.
forkDeliver :: String -> TVar RunState -> ThreadId -> IO ()
forkDeliver label runState tid =
  void
    ( forkIO do
        helper <- myThreadId
        labelThread helper label
        deliverClaim runState tid
    )
    `onException` atomically (unclaimClaim runState tid)

-- |
-- Wait for the claimed kill and swallow it, so the following release runs
-- without an asynchronous exception pending.
--
-- The wait runs unmasked: the kill is delivered by the sweep's 'killThread',
-- which blocks until delivery, and the sweep then records 'Delivered'.
-- A swallowed 'ThreadKilled' is rechecked against the registry: only the
-- claimed kill may stand in for it, a foreign kill is rethrown so the
-- release never runs under a mistaken absorb. A rolled-back claim
-- ('Unclaimed') cannot stand in for a delivered one: the target waits for
-- 'Delivered', so a cancel must hand delivery to a private deliverer that
-- marks it even if the canceler dies.
absorbClaim :: (forall a. IO a -> IO a) -> TVar RunState -> IO ()
absorbClaim unmask runState = do
  tid <- myThreadId
  catch
    ( unmask $
        atomically do
          rs <- readTVar runState
          case Map.lookup tid (live rs) of
            Just (ThreadPhase _ Delivered _) -> pure ()
            Nothing -> pure ()
            _ -> retry
    )
    (recheckAbsorb runState tid)

-- |
-- Recheck a swallowed 'ThreadKilled' against the registry. Only a kill
-- already recorded as delivered may stand in for the swallowed one; a
-- foreign kill, or any non-'ThreadKilled' exception, is rethrown unchanged.
-- The match is total: a custom async is just as foreign as a sync throw,
-- and swallowing the deliverer's own kill would strand the run.
recheckAbsorb :: TVar RunState -> ThreadId -> SomeException -> IO ()
recheckAbsorb runState tid exc
  | Just ThreadKilled <- fromException exc = do
      delivered <- atomically (claimStateOf runState tid)
      case delivered of
        Just Delivered -> pure ()
        _ -> throwIO exc
  | otherwise = throwIO exc

-- |
-- Turn a non-failing IO action into an effect.
--
-- Asynchronous exceptions are rethrown rather than turned into a fatal
-- failure, so cancellation stays effective.
--
-- __Warning:__
-- It is your responsibility to ensure that it does not throw synchronous exceptions!
runTotalIO :: (env -> IO res) -> Fx env err res
runTotalIO io = Fx $
  ReaderT $
    \(FxEnv runIO _ crash _ env) ->
      lift $
        catch
          (runIO (io env))
          ( \(exc :: SomeException) -> do
              case fromException exc of
                Just (asyncExc :: SomeAsyncException) -> throwIO asyncExc
                Nothing -> do
                  crash callStack [] (UncaughtExceptionFxExceptionReason exc)
                  fail "Unhandled exception in runTotalIO. Got propagated to top."
          )

-- |
-- Run IO which produces either an error or result.
--
-- __Warning:__
-- It is your responsibility to ensure that it does not throw exceptions!
runPartialIO :: (env -> IO (Either err res)) -> Fx env err res
runPartialIO io = runTotalIO io >>= either throwErr return

-- |
-- Run IO which only throws a specific type of exception.
--
-- Asynchronous exceptions are rethrown rather than turned into a fatal
-- failure, so cancellation stays effective.
--
-- __Warning:__
-- It is your responsibility to ensure that it doesn't throw any other exceptions!
runExceptionalIO :: (Exception exc) => (env -> IO res) -> Fx env exc res
runExceptionalIO io =
  Fx $
    ReaderT $
      \(FxEnv runIO _ crash _ env) -> ExceptT $
        catch (fmap Right (runIO (io env))) $
          \exc -> case fromException exc of
            Just (asyncExc :: SomeAsyncException) -> throwIO asyncExc
            Nothing -> case fromException exc of
              Just exc' -> return (Left exc')
              Nothing -> do
                crash callStack [] (UncaughtExceptionFxExceptionReason exc)
                fail "Unhandled exception in runExceptionalIO. Got propagated to top."

-- |
-- Run IO and map a synchronous exception into a typed error.
--
-- Asynchronous exceptions are rethrown rather than turned into a fatal
-- failure, so cancellation stays effective.
liftErr :: forall err res env. (SomeException -> err) -> IO res -> Fx env err res
liftErr f = mapErr f . liftIO

-- |
-- Map the environment.
-- Please notice that the expected function is contravariant.
mapEnv :: (b -> a) -> Fx a err res -> Fx b err res
mapEnv fn (Fx m) =
  Fx $
    ReaderT $
      \(FxEnv runIO unmask crash live env) ->
        runReaderT m (FxEnv runIO unmask crash live (fn env))

-- * Classes

-------------------------

-- ** Fx Running

-------------------------

-- |
-- Support for running of `Fx`.
--
-- Apart from other things this is your interface to turn `Fx` into `IO`.
class RunsFx env err m | m -> env, m -> err where
  runFx :: Fx env err res -> m res

-- |
-- Executes an effect with no environment and all errors handled.
instance RunsFx () Void IO where
  runFx = runFxInIO

instance RunsFx () err (ExceptT err IO) where
  runFx fx = ExceptT (runFx (exposeErr fx))

instance RunsFx env err (ReaderT env (ExceptT err IO)) where
  runFx fx = ReaderT (\env -> ExceptT (runFx (mapEnv (const env) (exposeErr fx))))

instance RunsFx env err (Fx env err) where
  runFx = id

-- ** Error Handling

-------------------------

-- |
-- Interrupt the current computation raising an error.
--
-- Same as `throwError` of `MonadError`.
throwErr :: err -> Fx env err res
throwErr = Fx . lift . throwE

-- |
-- Handle error in another failing action.
-- Sort of like a bind operation over the error type parameter.
--
-- Similar to `handleError` of `MonadError` but allows changing the error type.
handleErr :: (a -> Fx env b res) -> Fx env a res -> Fx env b res
handleErr handler = mapTransformers $ \m -> ReaderT $ \unmask -> ExceptT $ do
  a <- runExceptT (runReaderT m unmask)
  case a of
    Right res -> return (Right res)
    Left err -> case handler err of
      Fx m -> runExceptT (runReaderT m unmask)

-- |
-- Map the error.
mapErr :: (a -> b) -> Fx env a res -> Fx env b res
mapErr mapper = handleErr (throwErr . mapper)

-- |
-- Expose the error in result,
-- producing an action, which is compatible with any error type.
--
-- Almost the same as `tryError` of `MonadError`, but allows changing the error type.
exposeErr :: Fx env a res -> Fx env b (Either a res)
exposeErr = absorbErr Left . fmap Right

-- |
-- Map from error to result, leaving the error be anything.
absorbErr :: (a -> res) -> Fx env a res -> Fx env b res
absorbErr fn = handleErr (pure . fn)
