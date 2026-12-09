-- |
-- Core Fx operations and execution, polymorphic over @m@ which can be
-- either 'IO' or @IOSim s@.
module Fx.Fx
  ( Fx (..),
    FxEnv (..),
    FxException (..),
    FxExceptionReason (..),
    RunState,
    ThreadPhase,
    Starting (..),
    registerIntent,
    abortIntent,
    registerThread,
    unregisterTreeIO,
    unregisterOwnershipTreeIO,
    cancelChildrenAndJoin,
    takeSweepOwnership,
    enterCleanup,
    exitCleanup,
    cleanupDepthOf,
    forkDeliver,
    markOurs,

    -- * Execution
    runFxIO,
    runFxM,
    RunsFx (..),

    -- ** Environment handling
    mapEnv,

    -- ** Error handling
    throwErr,
    handleErr,
    mapErr,
    liftExc,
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
import qualified Data.Set as Set
import qualified Fx.Strings as Strings

-- * Helper types and instances

-- |
-- Lifecycle phase of a thread of the current run.
data ThreadPhase m = ThreadPhase
  { owned :: !Bool,
    cleanupDepth :: !Int,
    parent :: !(Maybe (ThreadId m)),
    children :: !(Set.Set (ThreadId m))
  }

deriving instance (Eq (ThreadId m)) => Eq (ThreadPhase m)

deriving instance (Show (ThreadId m)) => Show (ThreadPhase m)

initialThreadPhase :: ThreadPhase m
initialThreadPhase = ThreadPhase False 0 Nothing Set.empty

-- |
-- Registry of the current run: live threads with their lifecycle phase,
-- in-flight forks not yet recorded, whether teardown has started, and
-- whether the run is over. A closed registry rejects every new fork loudly.
data RunState m = RunState
  { live :: !(Map.Map (ThreadId m) (ThreadPhase m)),
    starting :: !Int,
    closing :: !Bool,
    closed :: !Bool
  }

deriving instance (Eq (ThreadId m), Eq (ThreadPhase m)) => Eq (RunState m)

deriving instance (Show (ThreadId m), Show (ThreadPhase m)) => Show (RunState m)

-- |
-- Answer of a fork intent: proceed with the fork or fail into teardown.
data Starting
  = Starting
  | RunClosing
  | RunClosed
  deriving stock (Eq, Show)

-- |
-- Runtime and user environment.
data FxEnv m env
  = FxEnv
      -- | Masking policy for user IO and `Fx.Future.await` in the current context.
      (forall a. m a -> m a)
      -- | Restore the masking state ambient before the current context's
      -- mask. In a release this is the escape from the uninterruptible
      -- chain; 'Fx.Scope.interruptibleRelease' swaps it in.
      (forall a. m a -> m a)
      -- | Crash.
      (CallStack -> [ThreadId m] -> FxExceptionReason -> m ())
      -- | Threads forked by the current run and their lifecycle state.
      (StrictTVar m (RunState m))
      -- | User environment.
      env

-- |
-- Fatal failure of an `Fx` application. Thread ids are stored rendered as
-- 'String' so one exception type serves both 'IO' and @IOSim s@.
data FxException = FxException [String] FxExceptionReason CallStack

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
-- Effectful computation with explicit errors in the context of provided environment,
-- polymorphic over @m@ which can be either 'IO' or @IOSim s@.
--
-- Think of it as a combination of `ReaderT` and `ExceptT` over @m@, with some extra features for concurrency and error handling.
newtype Fx m env err res = Fx (ReaderT (FxEnv m env) (ExceptT err m) res)

deriving instance (Functor m) => Functor (Fx m env err)

deriving instance (Monad m) => Applicative (Fx m env err)

deriving instance (Monad m, Monoid err) => Alternative (Fx m env err)

deriving instance (Monad m) => Monad (Fx m env err)

deriving instance (Monad m, Monoid err) => MonadPlus (Fx m env err)

instance (MonadThrow m) => MonadFail (Fx m env err) where
  fail msg = Fx $
    ReaderT $
      \(FxEnv _ _ crash _ _) -> ExceptT $ do
        crash callStack [] (ErrorCallFxExceptionReason (ErrorCall msg))
        throwIO (ErrorCall msg)

instance (MonadIO m, MonadCatch m, MonadThrow m) => MonadIO (Fx m env SomeException) where
  liftIO io = Fx $ ReaderT $ \(FxEnv runIO _ _ _ _) -> ExceptT $
    catch (Right <$> runIO (liftIO io)) $ \e ->
      case fromException e of
        Just (asyncExc :: SomeAsyncException) -> throwIO asyncExc
        Nothing -> pure (Left e)

instance (Monad m) => MonadError err (Fx m env err) where
  throwError err = Fx (lift (throwE err))
  catchError fx handler = Fx $ ReaderT $ \fxEnv -> ExceptT $ do
    a <- runExceptT (let Fx m = fx in runReaderT m fxEnv)
    case a of
      Right res -> return (Right res)
      Left err -> case handler err of
        Fx m -> runExceptT (runReaderT m fxEnv)

instance (Functor m) => Bifunctor (Fx m env) where
  bimap lf rf = mapTransformers (mapReaderT (mapExceptT (fmap (bimap lf rf))))

mapTransformers ::
  ( ReaderT (FxEnv m1 env1) (ExceptT err1 m1) res1 ->
    ReaderT (FxEnv m2 env2) (ExceptT err2 m2) res2
  ) ->
  Fx m1 env1 err1 res1 ->
  Fx m2 env2 err2 res2
mapTransformers fn (Fx m) = Fx (fn m)

-- * Async exception policy
--
-- The full contract, including masking per phase, classification of owned
-- versus foreign kills, cancellation and abandonment protocols, and the
-- progress guarantees, is specified in
-- @notes/async-exception-contract.md@. The invariants the code below
-- enforces:
--
-- 1. Only a runtime-owned 'ThreadKilled' is swallowed. Every other
--    exception is rethrown or posted as a fatal.
-- 2. A kill cannot interrupt a default release; 'interruptibleRelease'
--    opts one release into cancellation, and earlier releases still run.
-- 3. Abandonment sweeps and joins every live thread before rethrowing.
--
-- * IO Execution

-------------------------

-- |
-- Execute an effect with no environment and all errors handled, in any
-- @m@ that satisfies the io-classes constraints. This runs under 'IO'
-- and under @IOSim s@ alike.
runFxM ::
  ( HasCallStack,
    MonadFork m,
    MonadMask m,
    MonadEvaluate m,
    MonadSTM m,
    MonadMVar m,
    MonadTest m
  ) =>
  Fx m () Void res ->
  m res
runFxM (Fx m) = uninterruptibleMask $ \unmask -> do
  fatalErrChan <- newTQueueIO
  resVar <- newEmptyTMVarIO
  runState <- newTVarIO (RunState Map.empty 0 False False)
  workerReady <- newEmptyMVar

  workerTid <- forkIOWithUnmask $ \unmaskChild -> do
    takeMVar workerReady
    tid <- myThreadId
    -- Unregister on every death path from the very start. The worker is
    -- forked with the parent's uninterruptible mask and parked at the ready
    -- gate; a pending kill is delivered at the first unmask below. Without
    -- this outer 'finally', such a kill would kill the worker before its
    -- body's cleanup and leave a registry entry that the abandonment sweep
    -- waits on forever.
    finally
      ( unmaskChild do
          labelThread tid "fx-worker"
          -- Mark the worker as racy for schedule exploration. Under 'IO'
          -- this is a no-op; under 'IOSim' it lets the POR reverse this
          -- thread against the children it forks.
          exploreRaces
          let crash stack tids reason =
                atomically (writeTQueue fatalErrChan (FxException (fmap show tids) reason stack))
              fxEnv = FxEnv unmaskChild unmaskChild crash runState ()
          mask $ \restore -> do
            finalize <-
              restore $ catch
                ( do
                    resOrVoid <- runExceptT (runReaderT m fxEnv)
                    return $ case resOrVoid of
                      Right res -> atomically (putTMVar resVar res)
                      Left a ->
                        -- A Void value cannot be forced without a defect:
                        -- 'error', a sync exception, or divergence. Classify
                        -- every synchronous failure as a fatal here so the
                        -- waiter is always woken. An async exception is
                        -- rethrown to the outer handler, which reports it.
                        catch
                          ( do
                              _ <- evaluate a
                              crash callStack [] (BugFxExceptionReason "Unexpected void")
                          )
                          ( \exc -> case fromException exc of
                              Just (asyncExc :: SomeAsyncException) -> throwIO asyncExc
                              Nothing -> case fromException exc of
                                Just (errorCall :: ErrorCall) -> crash callStack [] (ErrorCallFxExceptionReason errorCall)
                                Nothing -> crash callStack [] (BugFxExceptionReason (Strings.unexpectedException exc))
                          )
                )
                -- The handler performs its effects immediately. If it
                -- returned an action to be run after the catch restores the
                -- ambient mask, a second queued async exception could kill
                -- the worker before it posted the fatal, and the waiter
                -- would block forever with no writer. The handler runs with
                -- async exceptions masked, so these effects complete.
                ( \exc -> do
                    case fromException exc of
                      Just (asyncExc :: SomeAsyncException) -> do
                        owned <- atomically (takeSweepOwnership runState tid)
                        crash callStack [] (AsyncFxExceptionReason asyncExc)
                        when owned (abandonRun runState)
                      Nothing -> case fromException exc of
                        Just (errorCall :: ErrorCall) -> crash callStack [] (ErrorCallFxExceptionReason errorCall)
                        Nothing -> crash callStack [] (BugFxExceptionReason (Strings.unexpectedException exc))
                    pure (pure ())
                )
            uninterruptibleMask_ finalize
      )
      (unregisterTreeIO runState tid)

  atomically (modifyTVar runState \rs -> rs {live = Map.insert workerTid initialThreadPhase (live rs)})
  putMVar workerReady ()

  outcome <-
    catch
      ( unmask $
          atomically $
            (readTQueue fatalErrChan >>= \fatalErr -> return (Left fatalErr))
              `orElse` (readTMVar resVar >>= \res -> return (Right res))
      )
      ( \(exc :: SomeException) -> do
          abandonRun runState
          atomically (modifyTVar runState \rs -> rs {closed = True})
          case fromException exc of
            Just (_ :: SomeAsyncException) ->
              throwIO exc
            Nothing ->
              throwIO (FxException [] (BugFxExceptionReason (Strings.failedWaitingForFinalResult exc)) callStack)
      )
  case outcome of
    Left fatalErr -> do
      abandonRun runState
      atomically (modifyTVar runState \rs -> rs {closed = True})
      throwIO fatalErr
    Right res -> do
      cancelChildren runState
      atomically (modifyTVar runState \rs -> rs {closed = True})
      pure res

-- |
-- Execute an effect with no environment and all errors handled in 'IO'.
--
-- Conventionally, this is what should be placed in the @main@ function.
runFxIO :: (HasCallStack) => Fx IO () Void res -> IO res
runFxIO = runFxM

-- |
-- Terminate the threads of an abandoned run.
abandonRun ::
  (MonadFork m, MonadSTM m, MonadMask m) =>
  StrictTVar m (RunState m) ->
  m ()
abandonRun runState = uninterruptibleMask_ do
  self <- myThreadId
  let loop = do
        (targets, snap) <- atomically do
          targets <- claimForSweep runState self
          snap <- snapshotRunState runState
          pure (targets, snap)
        case targets of
          Nothing -> pure ()
          Just victims -> do
            for_ victims (forkDeliver "fx-sweep-deliver" runState)
            atomically (waitForChange runState snap)
            loop
  loop

-- |
-- Mark and cancel every live thread without joining it.
cancelChildren ::
  (MonadFork m, MonadSTM m, MonadMask m) =>
  StrictTVar m (RunState m) ->
  m ()
cancelChildren runState = uninterruptibleMask_ do
  self <- myThreadId
  targets <- atomically (claimForSweep runState self)
  case targets of
    Nothing -> pure ()
    Just victims -> for_ victims (forkDeliver "fx-cancel-child" runState)

-- |
-- Announce a fork before forking, so a concurrent sweep waits for the
-- child to be recorded instead of snapshotting past it.
registerIntent :: (MonadSTM m) => StrictTVar m (RunState m) -> STM m Starting
registerIntent runState = do
  rs <- readTVar runState
  if closed rs
    then pure RunClosed
    else
      if closing rs
        then pure RunClosing
        else do
          writeTVar runState rs {starting = starting rs + 1}
          pure Starting

-- |
-- Withdraw a fork intent announced with 'registerIntent' when the fork
-- itself throws.
abortIntent :: (MonadSTM m) => StrictTVar m (RunState m) -> STM m ()
abortIntent runState = modifyTVar runState \rs -> rs {starting = starting rs - 1}

-- |
-- Record a forked thread with the thread that forked it.
registerThread :: (MonadSTM m, MonadThread m) => StrictTVar m (RunState m) -> Maybe (ThreadId m) -> ThreadId m -> STM m ()
registerThread runState parent tid =
  modifyTVar runState \rs ->
    let liveWithChild = Map.insert tid (ThreadPhase False 0 parent Set.empty) (live rs)
        liveWithParent = case parent of
          Just pid -> Map.adjust (\p -> p {children = Set.insert tid (children p)}) pid liveWithChild
          Nothing -> liveWithChild
     in rs
          { starting = starting rs - 1,
            live = liveWithParent
          }

-- |
-- Direct children of a registered thread from the parent's index.
childrenOf :: (Ord (ThreadId m)) => ThreadId m -> RunState m -> Set.Set (ThreadId m)
childrenOf tid rs =
  maybe Set.empty children (Map.lookup tid (live rs))

-- |
-- Remove a thread from its parent's child index, if the parent is still live.
detachChild :: (Ord (ThreadId m)) => ThreadId m -> RunState m -> RunState m
detachChild tid rs =
  case Map.lookup tid (live rs) of
    Just phase -> case parent phase of
      Just pid -> rs {live = Map.adjust (\p -> p {children = Set.delete tid (children p)}) pid (live rs)}
      Nothing -> rs
    Nothing -> rs

-- |
-- Mark a list of threads runtime-owned in the registry.
markChildrenOwned :: (Ord (ThreadId m)) => [ThreadId m] -> Map.Map (ThreadId m) (ThreadPhase m) -> Map.Map (ThreadId m) (ThreadPhase m)
markChildrenOwned kids initial =
  foldl' (\m child -> Map.adjust (\p -> p {owned = True}) child m) initial kids

-- |
-- Remove a thread and mark its direct children runtime-owned.
unregisterTree :: (MonadSTM m, Ord (ThreadId m)) => StrictTVar m (RunState m) -> ThreadId m -> STM m [ThreadId m]
unregisterTree runState tid = do
  rs <- readTVar runState
  let detached = detachChild tid rs
      kids = Set.toList (childrenOf tid detached)
      unowned = [child | child <- kids, maybe False (not . owned) (Map.lookup child (live detached))]
  writeTVar runState detached {live = markChildrenOwned unowned (Map.delete tid (live detached))}
  pure unowned

-- |
-- Remove a thread, report its ownership, and mark its direct children
-- runtime-owned.
unregisterOwnershipTree :: (MonadSTM m, Ord (ThreadId m)) => StrictTVar m (RunState m) -> ThreadId m -> STM m (Maybe Bool, [ThreadId m])
unregisterOwnershipTree runState tid = do
  rs <- readTVar runState
  case Map.lookup tid (live rs) of
    Nothing -> pure (Nothing, [])
    Just phase -> do
      let detached = detachChild tid rs
          kids = Set.toList (childrenOf tid detached)
          unowned = [child | child <- kids, maybe False (not . owned) (Map.lookup child (live detached))]
      writeTVar runState detached {live = markChildrenOwned unowned (Map.delete tid (live detached))}
      pure (Just (owned phase), unowned)

-- |
-- Remove a thread and cancel its direct children without joining them.
unregisterTreeIO ::
  (MonadFork m, MonadSTM m, MonadMask m) =>
  StrictTVar m (RunState m) ->
  ThreadId m ->
  m ()
unregisterTreeIO runState tid = uninterruptibleMask_ do
  kids <- atomically (unregisterTree runState tid)
  for_ kids (forkDeliver "fx-parent-cancel" runState)

-- |
-- Remove a thread, report ownership, and cancel its direct children without
-- joining them.
unregisterOwnershipTreeIO ::
  (MonadFork m, MonadSTM m, MonadMask m) =>
  StrictTVar m (RunState m) ->
  ThreadId m ->
  m (Maybe Bool)
unregisterOwnershipTreeIO runState tid = uninterruptibleMask_ do
  (ownership, kids) <- atomically (unregisterOwnershipTree runState tid)
  for_ kids (forkDeliver "fx-parent-cancel" runState)
  pure ownership

-- |
-- Cancel and join a thread's direct children.
cancelChildrenAndJoin ::
  (MonadFork m, MonadSTM m, MonadMask m) =>
  StrictTVar m (RunState m) ->
  ThreadId m ->
  m ()
cancelChildrenAndJoin runState tid = uninterruptibleMask_ do
  victims <- atomically do
    rs <- readTVar runState
    let kids = Set.toList (childrenOf tid rs)
        unowned = [child | child <- kids, maybe False (not . owned) (Map.lookup child (live rs))]
        live' = markChildrenOwned unowned (live rs)
    writeTVar runState rs {live = live'}
    pure unowned
  for_ victims (forkDeliver "fx-parent-cancel" runState)
  atomically $ do
    rs <- readTVar runState
    unless (Set.null (childrenOf tid rs)) retry

-- |
-- Remove the sweeper from the registry when no runtime kill owns it and it
-- is not inside cleanup.
takeSweepOwnership :: (MonadSTM m, Ord (ThreadId m)) => StrictTVar m (RunState m) -> ThreadId m -> STM m Bool
takeSweepOwnership runState tid = do
  rs <- readTVar runState
  case Map.lookup tid (live rs) of
    Just phase | not (owned phase) && cleanupDepth phase == 0 -> do
      writeTVar runState rs {live = Map.delete tid (live rs)}
      pure True
    _ -> pure False

-- |
-- Enter the cleanup phase for the current thread.
enterCleanup :: (MonadSTM m, Ord (ThreadId m)) => StrictTVar m (RunState m) -> ThreadId m -> STM m Bool
enterCleanup runState tid = do
  rs <- readTVar runState
  case Map.lookup tid (live rs) of
    Nothing -> pure False
    Just phase -> do
      writeTVar runState rs {live = Map.insert tid phase {cleanupDepth = cleanupDepth phase + 1} (live rs)}
      pure (cleanupDepth phase == 0)

-- |
-- Leave one level of the cleanup phase.
exitCleanup :: (MonadSTM m, Ord (ThreadId m)) => StrictTVar m (RunState m) -> ThreadId m -> STM m ()
exitCleanup runState tid =
  modifyTVar runState \rs ->
    rs {live = Map.adjust (\p -> p {cleanupDepth = max 0 (cleanupDepth p - 1)}) tid (live rs)}

-- |
-- Cleanup nesting depth of a thread, or zero when the thread is not
-- registered.
cleanupDepthOf :: (MonadSTM m, Ord (ThreadId m)) => StrictTVar m (RunState m) -> ThreadId m -> STM m Int
cleanupDepthOf runState tid = do
  rs <- readTVar runState
  pure (maybe 0 cleanupDepth (Map.lookup tid (live rs)))

-- |
-- Mark every live thread except the sweeper as runtime-owned and return
-- them for delivery.
claimForSweep :: (MonadSTM m, Ord (ThreadId m)) => StrictTVar m (RunState m) -> ThreadId m -> STM m (Maybe [ThreadId m])
claimForSweep runState self = do
  rs <- readTVar runState
  when (starting rs /= 0) retry
  let others = Map.delete self (live rs)
      victims = [tid | (tid, phase) <- Map.toAscList others, not (owned phase)]
  if Map.null others
    then pure Nothing
    else do
      writeTVar runState rs {live = foldl' (\m tid -> Map.adjust (\p -> p {owned = True}) tid m) (live rs) victims, closing = True}
      pure (Just victims)

-- |
-- Snapshot the registry for change-waiting.
snapshotRunState :: (MonadSTM m) => StrictTVar m (RunState m) -> STM m (Map.Map (ThreadId m) (ThreadPhase m), Int)
snapshotRunState runState = do
  rs <- readTVar runState
  pure (live rs, starting rs)

-- |
-- Block until the registry differs from a snapshot.
waitForChange :: (MonadSTM m, Eq (ThreadId m), Eq (ThreadPhase m)) => StrictTVar m (RunState m) -> (Map.Map (ThreadId m) (ThreadPhase m), Int) -> STM m ()
waitForChange runState (liveSnap, startingSnap) = do
  rs <- readTVar runState
  unless (live rs /= liveSnap || starting rs /= startingSnap) retry

-- |
-- Send a runtime-owned kill.
--
-- A synchronous failure from 'killThread' is rethrown: it is a defect in
-- the caller's expectations, not something this layer can handle. An
-- asynchronous exception aimed at the deliverer itself is rethrown too, so
-- the deliverer's own cancellation is not swallowed.
deliverClaim :: (MonadFork m, MonadCatch m) => ThreadId m -> m ()
deliverClaim tid =
  catch (killThread tid) $ \exc -> case fromException exc of
    Just (_ :: SomeAsyncException) -> throwIO exc
    Nothing -> throwIO exc

-- |
-- Start a private deliverer for a target.
--
-- The deliverer runs unmasked. 'forkIO' would inherit the caller's masking
-- state, and this helper is forked from cleanup paths that hold an
-- uninterruptible mask; an unmasked deliverer stays cancellable and its
-- 'killThread' stays at an interruptible point. If the deliverer dies
-- before sending the kill, the ownership mark is withdrawn so a later
-- sweep retries the target instead of waiting on a deliverer that no
-- longer exists.
forkDeliver ::
  (MonadFork m, MonadSTM m, MonadCatch m) =>
  String ->
  StrictTVar m (RunState m) ->
  ThreadId m ->
  m ()
forkDeliver label runState tid =
  void
    ( forkIOWithUnmask $ \unmask ->
        unmask do
          helper <- myThreadId
          labelThread helper label
          deliverClaim tid
            `onException` atomically (clearOwned runState tid)
    )
    `onException` atomically (clearOwned runState tid)

-- |
-- Withdraw an ownership mark when its deliverer could not be started.
clearOwned :: (MonadSTM m, Ord (ThreadId m)) => StrictTVar m (RunState m) -> ThreadId m -> STM m ()
clearOwned runState tid =
  modifyTVar runState \rs ->
    rs {live = Map.adjust (\p -> p {owned = False}) tid (live rs)}

-- |
-- Mark a thread as the target of an intentional runtime kill.
markOurs :: (MonadSTM m, Ord (ThreadId m)) => StrictTVar m (RunState m) -> ThreadId m -> STM m ()
markOurs runState tid =
  modifyTVar runState \rs -> rs {live = Map.adjust (\p -> p {owned = True}) tid (live rs)}

-- |
-- Turn a non-failing @m@ action into an effect.
runTotalIO ::
  (MonadCatch m) =>
  (env -> m res) ->
  Fx m env err res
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
                  throwIO (ErrorCall "Unhandled exception in runTotalIO. Got propagated to top.")
          )

-- |
-- Run @m@ which produces either an error or result.
runPartialIO ::
  (MonadCatch m) =>
  (env -> m (Either err res)) ->
  Fx m env err res
runPartialIO io = runTotalIO io >>= either throwErr return

-- |
-- Run @m@ which only throws a specific type of exception.
runExceptionalIO ::
  (Exception exc, MonadCatch m) =>
  (env -> m res) ->
  Fx m env exc res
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
                throwIO (ErrorCall "Unhandled exception in runExceptionalIO. Got propagated to top.")

-- |
-- Run @m@ and map a synchronous exception into a typed error.
liftExc :: forall err res env. (SomeException -> err) -> IO res -> Fx IO env err res
liftExc f = mapErr f . liftIO

-- |
-- Map the environment.
mapEnv :: (b -> a) -> Fx m a err res -> Fx m b err res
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
class RunsFx m env err n | n -> m env err where
  runFx :: Fx m env err res -> n res

-- |
-- Executes an effect with no environment and all errors handled.
instance RunsFx IO () Void IO where
  runFx = runFxIO

instance (MonadFork m, MonadMask m, MonadEvaluate m, MonadSTM m, MonadMVar m, MonadTest m) => RunsFx m () err (ExceptT err m) where
  runFx fx = ExceptT (runFxM (exposeErr fx))

instance (MonadFork m, MonadMask m, MonadEvaluate m, MonadSTM m, MonadMVar m, MonadTest m) => RunsFx m env err (ReaderT env (ExceptT err m)) where
  runFx fx = ReaderT (\env -> ExceptT (runFxM (mapEnv (const env) (exposeErr fx))))

instance RunsFx m env err (Fx m env err) where
  runFx = id

-- ** Error Handling

-------------------------

-- |
-- Interrupt the current computation raising an error.
throwErr :: (Monad m) => err -> Fx m env err res
throwErr err = Fx (lift (throwE err))

-- |
-- Handle error in another failing action.
handleErr :: (Monad m) => (a -> Fx m env b res) -> Fx m env a res -> Fx m env b res
handleErr handler = mapTransformers $ \m -> ReaderT $ \unmask -> ExceptT $ do
  a <- runExceptT (runReaderT m unmask)
  case a of
    Right res -> return (Right res)
    Left err -> case handler err of
      Fx m -> runExceptT (runReaderT m unmask)

-- |
-- Map the error.
mapErr :: (Monad m) => (a -> b) -> Fx m env a res -> Fx m env b res
mapErr mapper = handleErr (throwErr . mapper)

-- |
-- Expose the error in result.
exposeErr :: (Monad m) => Fx m env a res -> Fx m env b (Either a res)
exposeErr = absorbErr Left . fmap Right

-- |
-- Map from error to result, leaving the error be anything.
absorbErr :: (Monad m) => (a -> res) -> Fx m env a res -> Fx m env b res
absorbErr fn = handleErr (pure . fn)
