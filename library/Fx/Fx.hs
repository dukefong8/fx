-- |
-- Core Fx operations and execution
module Fx.Fx
  ( Fx (..),
    FxEnv (..),
    FxException (..),
    FxExceptionReason (..),
    ThreadPhase (..),
    RunState (..),
    Starting (..),
    initialThreadPhase,
    registerIntent,
    abortIntent,
    registerThread,
    unregisterTree,
    unregisterOwnershipTree,
    unregisterTreeIO,
    unregisterOwnershipTreeIO,
    cancelChildrenAndJoin,
    takeSweepOwnership,
    enterCleanup,
    exitCleanup,
    cleanupDepthOf,
    claimForSweep,
    snapshotRunState,
    waitForChange,
    forkDeliver,
    markOurs,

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
import qualified Data.Set as Set
import qualified Fx.Strings as Strings
import GHC.Stack (CallStack, HasCallStack, callStack, prettyCallStack)

-- * Helper types and instances

-- |
-- Lifecycle phase of a thread of the current run.
--
-- 'owned' marks a kill that the runtime itself sent (sweep or cancel), so a
-- 'ThreadKilled' can be told apart from a foreign one. 'cleanupDepth' is
-- only consulted to decide whether a fork from inside a release runs inline
-- during teardown. 'parent' records the forking thread, and 'children'
-- indexes the threads it forked, so a parent's cleanup can cancel and join
-- them without scanning the whole registry.
data ThreadPhase = ThreadPhase
  { owned :: !Bool,
    cleanupDepth :: !Int,
    parent :: !(Maybe ThreadId),
    children :: !(Set.Set ThreadId)
  }
  deriving stock (Eq, Show)

initialThreadPhase :: ThreadPhase
initialThreadPhase = ThreadPhase False 0 Nothing Set.empty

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
-- Runtime and application environment.
data FxEnv env
  = FxEnv
      -- | Masking policy for user IO and `Fx.Future.await` in the current context.
      (forall a. IO a -> IO a)
      -- | Restore the masking state ambient before the current context's
      -- mask. In a release this is the escape from the uninterruptible
      -- chain; 'Fx.Scope.interruptibleRelease' swaps it in.
      (forall a. IO a -> IO a)
      -- | Crash.
      (CallStack -> [ThreadId] -> FxExceptionReason -> IO ())
      -- | Threads forked by the current run and their lifecycle state.
      -- 'abandonRun' marks unowned threads, sends each a kill, and joins the
      -- registry. The parent index lives in 'ThreadPhase'.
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
-- Cancellation is never lost and is never reported as a typed error. The
-- acquire runs at MaskedInterruptible and the body is unmasked. A kill
-- reaches user IO and unwinds to the nearest scope, which runs its
-- registered release. Releases are runtime cleanup and run under
-- 'uninterruptibleMask_', so a pending kill cannot land inside a default
-- release. A release wrapped in 'Fx.Scope.interruptibleRelease' applies the
-- ambient restore to the whole action, including a nested 'scoping', and can
-- be cancelled at an interruptible operation; it is then partial, and the
-- earlier releases still run. An enclosing default release keeps it
-- uninterruptible. The run keeps a registry of live threads. Abandonment marks every live thread as runtime-owned,
-- sends each marked kill from a private deliverer, and joins on registry
-- quiescence. Marking before delivery is what lets a thread tell a runtime
-- kill from a foreign one: a foreign 'ThreadKilled' or any other async is
-- posted as a fatal failure, never swallowed as cancellation. Cleanup depth
-- is kept only to decide that a fork from a release during teardown runs
-- inline. The waiter abandons the run on an outside kill and rethrows
-- asynchronous kills unchanged. Lifting operations ('runTotalIO',
-- 'runExceptionalIO', 'liftErr') and 'await' rethrow asynchronous
-- exceptions rather than mapping them into typed errors.
--
-- A registered release always runs. An acquire that allocates before it
-- returns its release must register its own rollback before its first
-- interruptible point, or the resource can leak if that acquire is killed.
-- The runtime has no release action to run until the acquire returns.
--
-- A parent's first scope cleanup cancels and joins its direct children
-- before the release runs, so the release cannot close a resource a child
-- still uses. A normal run return marks and cancels every live child, then
-- returns without joining its release. A parent without a scope cancels its
-- children after its body returns, without joining. A default release
-- already in progress finishes after the parent returns; an
-- 'Fx.Scope.interruptibleRelease' can be cut short. Abandonment and failure
-- join instead.
--
-- A @safe@ foreign call is not interruptible while it runs, so a thread
-- blocked in one delays its own deliverer and the join.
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
        ( mask $ \restore -> do
            finalize <-
              restore $ catch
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

            -- The outer mask is installed before the body and the body runs
            -- under 'restore', so user IO stays interruptible. The finalize
            -- then runs under the mask, closing the window between the body
            -- returning and the result or fatal being recorded.
            uninterruptibleMask_ finalize
        )
        (unregisterTreeIO runState tid)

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
  -- it closed after the final cancellation pass, so a leaked post-run fork
  -- fails loudly instead of silently detaching into a dead registry.
  case outcome of
    Left fatalErr -> do
      abandonRun runState
      atomically (modifyTVar' runState \rs -> rs {closed = True})
      throwIO fatalErr
    Right res -> do
      -- A normal return still owns every live future. Mark and cancel them
      -- so no child outlives the run. Do not join them: a release that is
      -- already running is allowed to finish after the run returns, which
      -- is the cancellation contract the racer test pins.
      cancelChildren runState
      atomically (modifyTVar' runState \rs -> rs {closed = True})
      pure res

-- |
-- Terminate the threads of an abandoned run.
--
-- Cleanup is uninterruptible, so no phase needs protecting: every live
-- thread other than the sweeper is marked runtime-owned and gets a private
-- deliverer, and the loop ends only once the registry holds nothing else.
-- Abandoning is therefore also the join. A target that cannot accept its
-- kill delays only its own deliverer; the other victims are still reaped and
-- run their releases. Marking ownership before delivery is what lets a
-- thread's death handler tell this kill from a foreign one.
abandonRun :: TVar RunState -> IO ()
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
-- Mark and cancel every live thread without joining it. The normal success
-- path uses this so an unawaited future cannot outlive the run, while a
-- release already in progress can finish after the run returns.
cancelChildren :: TVar RunState -> IO ()
cancelChildren runState = uninterruptibleMask_ do
  self <- myThreadId
  targets <- atomically (claimForSweep runState self)
  case targets of
    Nothing -> pure ()
    Just victims -> for_ victims (forkDeliver "fx-cancel-child" runState)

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
-- Record a forked thread with the thread that forked it, resolving the
-- intent announced with 'registerIntent'. Never rejects: a rejected parked
-- child would be unkillable, so the check lives before the fork instead.
registerThread :: TVar RunState -> Maybe ThreadId -> ThreadId -> STM ()
registerThread runState parent tid =
  modifyTVar' runState \rs ->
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
childrenOf :: ThreadId -> RunState -> Set.Set ThreadId
childrenOf tid rs =
  maybe Set.empty children (Map.lookup tid (live rs))

-- |
-- Remove a thread from its parent's child index, if the parent is still live.
detachChild :: ThreadId -> RunState -> RunState
detachChild tid rs =
  case Map.lookup tid (live rs) of
    Just phase -> case parent phase of
      Just pid -> rs {live = Map.adjust (\p -> p {children = Set.delete tid (children p)}) pid (live rs)}
      Nothing -> rs
    Nothing -> rs

-- |
-- Mark a list of threads runtime-owned in the registry.
markChildrenOwned :: [ThreadId] -> Map.Map ThreadId ThreadPhase -> Map.Map ThreadId ThreadPhase
markChildrenOwned children initial =
  foldl' (\m child -> Map.adjust (\p -> p {owned = True}) child m) initial children

-- |
-- Remove a thread and mark its direct children runtime-owned. The caller
-- delivers the returned kills. The parent exits without joining them.
unregisterTree :: TVar RunState -> ThreadId -> STM [ThreadId]
unregisterTree runState tid = do
  rs <- readTVar runState
  let detached = detachChild tid rs
      children = Set.toList (childrenOf tid detached)
      unowned = [child | child <- children, maybe False (not . owned) (Map.lookup child (live detached))]
  writeTVar runState detached {live = markChildrenOwned unowned (Map.delete tid (live detached))}
  pure unowned

-- |
-- Remove a thread, report its ownership, and mark its direct children
-- runtime-owned, so a parent's death can tell a runtime kill from a foreign
-- one and cancel the children in the same step.
unregisterOwnershipTree :: TVar RunState -> ThreadId -> STM (Maybe Bool, [ThreadId])
unregisterOwnershipTree runState tid = do
  rs <- readTVar runState
  case Map.lookup tid (live rs) of
    Nothing -> pure (Nothing, [])
    Just phase -> do
      let detached = detachChild tid rs
          children = Set.toList (childrenOf tid detached)
          unowned = [child | child <- children, maybe False (not . owned) (Map.lookup child (live detached))]
      writeTVar runState detached {live = markChildrenOwned unowned (Map.delete tid (live detached))}
      pure (Just (owned phase), unowned)

-- |
-- Remove a thread and cancel its direct children without joining them.
unregisterTreeIO :: TVar RunState -> ThreadId -> IO ()
unregisterTreeIO runState tid = uninterruptibleMask_ do
  children <- atomically (unregisterTree runState tid)
  for_ children (forkDeliver "fx-parent-cancel" runState)

-- |
-- Remove a thread, report ownership, and cancel its direct children without
-- joining them.
unregisterOwnershipTreeIO :: TVar RunState -> ThreadId -> IO (Maybe Bool)
unregisterOwnershipTreeIO runState tid = uninterruptibleMask_ do
  (ownership, children) <- atomically (unregisterOwnershipTree runState tid)
  for_ children (forkDeliver "fx-parent-cancel" runState)
  pure ownership

-- |
-- Cancel and join a thread's direct children. A parent's first scope cleanup
-- calls this before running its release, so the release cannot close a
-- resource while a child future still uses it.
cancelChildrenAndJoin :: TVar RunState -> ThreadId -> IO ()
cancelChildrenAndJoin runState tid = uninterruptibleMask_ do
  victims <- atomically do
    rs <- readTVar runState
    let children = Set.toList (childrenOf tid rs)
        unowned = [child | child <- children, maybe False (not . owned) (Map.lookup child (live rs))]
        live' = markChildrenOwned unowned (live rs)
    writeTVar runState rs {live = live'}
    pure unowned
  for_ victims (forkDeliver "fx-parent-cancel" runState)
  atomically $ do
    rs <- readTVar runState
    unless (Set.null (childrenOf tid rs)) retry

-- |
-- Remove the sweeper from the registry when no runtime kill owns it and it
-- is not inside cleanup, so the sweeper never ends up as its own victim and
-- only one actor runs the sweep.
takeSweepOwnership :: TVar RunState -> ThreadId -> STM Bool
takeSweepOwnership runState tid = do
  rs <- readTVar runState
  case Map.lookup tid (live rs) of
    Just phase | not (owned phase) && cleanupDepth phase == 0 -> do
      writeTVar runState rs {live = Map.delete tid (live rs)}
      pure True
    _ -> pure False

-- |
-- Enter the cleanup phase for the current thread. Only used to decide
-- whether a fork attempted by a release during teardown runs inline.
enterCleanup :: TVar RunState -> ThreadId -> STM Bool
enterCleanup runState tid = do
  rs <- readTVar runState
  case Map.lookup tid (live rs) of
    Nothing -> pure False
    Just phase -> do
      writeTVar runState rs {live = Map.insert tid phase {cleanupDepth = cleanupDepth phase + 1} (live rs)}
      pure (cleanupDepth phase == 0)

-- |
-- Leave one level of the cleanup phase.
exitCleanup :: TVar RunState -> ThreadId -> STM ()
exitCleanup runState tid =
  modifyTVar' runState \rs ->
    rs {live = Map.adjust (\p -> p {cleanupDepth = max 0 (cleanupDepth p - 1)}) tid (live rs)}

-- |
-- Cleanup nesting depth of a thread, or zero when the thread is not
-- registered. Read-only: never alters the registry.
cleanupDepthOf :: TVar RunState -> ThreadId -> STM Int
cleanupDepthOf runState tid = do
  rs <- readTVar runState
  pure (maybe 0 cleanupDepth (Map.lookup tid (live rs)))

-- |
-- Mark every live thread except the sweeper as runtime-owned and return
-- them for delivery. 'Nothing' means nothing but the sweeper is registered.
-- Wait for in-flight forks to be recorded first, so a racing fork is either
-- recorded (hence killed) or refused (when closing).
claimForSweep :: TVar RunState -> ThreadId -> STM (Maybe [ThreadId])
claimForSweep runState self = do
  rs <- readTVar runState
  when (starting rs /= 0) retry
  let others = Map.delete self (live rs)
      victims = [tid | (tid, phase) <- Map.toAscList others, not (owned phase)]
  if Map.null others
    then pure Nothing
    else do
      -- Mark only the unowned victims. Marking an already-owned victim
      -- again would fork a second deliverer for it on every registry change,
      -- and a target stuck in an uninterruptible section would accumulate
      -- deliverers without bound.
      writeTVar runState rs {live = foldl' (\m tid -> Map.adjust (\p -> p {owned = True}) tid m) (live rs) victims, closing = True}
      pure (Just victims)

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
-- Send a runtime-owned kill. A kill to the deliverer itself is rethrown,
-- never swallowed as a send failure.
deliverClaim :: ThreadId -> IO ()
deliverClaim tid =
  killThread tid `catch` \exc -> case fromException exc of
    Just (_ :: SomeAsyncException) -> throwIO exc
    Nothing -> pure ()

-- |
-- Start a private deliverer for a target, so one target that cannot accept
-- a kill delays only its own reaping.
forkDeliver :: String -> TVar RunState -> ThreadId -> IO ()
forkDeliver label runState tid =
  void
    ( forkIO do
        helper <- myThreadId
        labelThread helper label
        deliverClaim tid
    )
    `onException` atomically (clearOwned runState tid)

-- |
-- Withdraw an ownership mark when its deliverer could not be started, so a
-- later sweep pass or cancel can retry the target.
clearOwned :: TVar RunState -> ThreadId -> STM ()
clearOwned runState tid =
  modifyTVar' runState \rs ->
    rs {live = Map.adjust (\p -> p {owned = False}) tid (live rs)}

-- |
-- Mark a thread as the target of an intentional runtime kill before the
-- deliverer sends it, so its death handler treats the kill as cancellation
-- rather than a foreign failure.
markOurs :: TVar RunState -> ThreadId -> STM ()
markOurs runState tid =
  modifyTVar' runState \rs -> rs {live = Map.adjust (\p -> p {owned = True}) tid (live rs)}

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
