-- |
-- Interruptible-mask properties, verified against deterministic mocks of a
-- disk and a network in the style of the distributed-consensus test harness.
--
-- Disk mock: an in-memory persistence store keyed by node and index,
-- mirroring the `*Test` persistence functions in
-- `raft-consensus/tests/Test/Distributed/Consensus/Raft.hs`.
--
-- Network mock: per-node mailboxes plus a topology-constraint map, mirroring
-- the `NetworkFabric` used by that harness: `send` drops a message when the
-- partition map forbids the link, and `receive` blocks on the mailbox
-- 'TQueue'. A blocked receive is a genuine interruption point under a mask.
--
-- Two device operations cover the article's foreign-call model:
--
-- * gated disk I/O and mailbox receive are interruption points: under a
--   mask they still raise a pending async exception, and a gated write has
--   no effect if interrupted (atomic).
--
-- * a "safe FFI" sync runs its wait under 'uninterruptibleMask_', so a
--   queued exception is deferred until the call returns; its effect is kept.
--
-- All timing is fixed simulated delays, so observations are identical on
-- every run.
module Prop.Masks
  ( maskTests,
  )
where

import Control.Monad.IOSim (IOSim, runSimOrThrow, runSimTrace, traceResult)
import qualified Data.IntMap.Strict as IntMap
import qualified Data.List as List
import qualified Data.Map.Strict as Map
import qualified Data.Set as Set
import Control.Exception (throw)
import Fx.Fx (Fx, FxException, runFxM, runTotalIO, throwErr)
import Fx.Scope (scoping)
import Fx.Conc ()
import qualified Fx.Future as Future
import qualified Fx.Scope as Scope
import Fx.Prelude
import Test.QuickCheck (Property, counterexample, property)
import Test.Tasty (TestTree, testGroup)
import Test.Tasty.QuickCheck (testProperty)

-- ** Disk mock, after the in-memory persistence in the consensus harness

data Disk s = Disk
  { diskStore :: IntMap.IntMap (StrictTVar (IOSim s) (Map.Map Int String)),
    diskGate :: StrictMVar (IOSim s) (),
    diskLog :: StrictTVar (IOSim s) [String]
  }

-- | Write entries for one node after a gated wait. The write happens only
-- after the wait returns, so an interrupted write leaves the store intact.
diskWrite :: Disk s -> Int -> [(Int, String)] -> Fx (IOSim s) env err ()
diskWrite disk node entries = do
  logEvent (diskLog disk) ("disk:write:start")
  waitGate disk
  runTotalIO $ \_ ->
    case IntMap.lookup node (diskStore disk) of
      Nothing -> pure ()
      Just store -> atomically (modifyTVar store (Map.union (Map.fromList entries)))
  logEvent (diskLog disk) ("disk:write:end")

-- | Read entries from one node after a gated wait.
diskRead :: Disk s -> Int -> Fx (IOSim s) env err (Map.Map Int String)
diskRead disk node = do
  logEvent (diskLog disk) ("disk:read:start")
  waitGate disk
  result <- runTotalIO $ \_ ->
    case IntMap.lookup node (diskStore disk) of
      Nothing -> pure Map.empty
      Just store -> readTVarIO store
  logEvent (diskLog disk) ("disk:read:end")
  pure result

-- | A "safe FFI" sync: not an interruption point.
diskSafeSync :: Disk s -> Fx (IOSim s) env err ()
diskSafeSync disk = do
  logEvent (diskLog disk) ("disk:sync:start")
  runTotalIO (\_ -> uninterruptibleMask_ (readMVar (diskGate disk)))
  logEvent (diskLog disk) ("disk:sync:end")

waitGate :: Disk s -> Fx (IOSim s) env err ()
waitGate disk = runTotalIO (\_ -> readMVar (diskGate disk))

-- ** Network mock, after the consensus harness NetworkFabric

data Fabric s = Fabric
  { inboxes :: IntMap.IntMap (StrictTQueue (IOSim s) String),
    blocked :: StrictTVar (IOSim s) (Map.Map Int (Set.Set Int)),
    netGate :: StrictMVar (IOSim s) (),
    netLog :: StrictTVar (IOSim s) [String]
  }

-- | Send through the mailbox unless the partition map forbids the link.
netSend :: Fabric s -> Int -> Int -> String -> Fx (IOSim s) env err ()
netSend fabric from to message = runTotalIO $ \_ ->
  case IntMap.lookup to (inboxes fabric) of
    Nothing -> pure ()
    Just box -> atomically $ do
      constraints <- readTVar (blocked fabric)
      unless (Set.member to (Map.findWithDefault Set.empty from constraints)) $
        writeTQueue box message

-- | A blocking receive. The mailbox wait is an interruption point.
netRecv :: Fabric s -> Int -> Fx (IOSim s) env err String
netRecv fabric node = do
  logEvent (netLog fabric) ("net:recv:start")
  message <- runTotalIO $ \_ ->
    case IntMap.lookup node (inboxes fabric) of
      Nothing -> pure "<no-mailbox>"
      Just box -> atomically (readTQueue box)
  logEvent (netLog fabric) ("net:recv:end")
  pure message

-- | Gated close, used to test 'Scope.interruptibleRelease'.
netClose :: Fabric s -> Int -> Fx (IOSim s) env err ()
netClose fabric _ = do
  logEvent (netLog fabric) ("net:close:start")
  runTotalIO (\_ -> readMVar (netGate fabric))
  logEvent (netLog fabric) ("net:close:end")

-- ** Scheduling helpers

-- | Wait until the log contains a marker, then kill the run's waiter.
--
-- Killing the waiter abandons the run, so the runtime sweeps the worker and
-- delivers a runtime-owned cancel while it is inside the release. That is
-- exactly the masking situation the article analyses. A marker keeps the
-- kill at a fixed, deterministic point instead of a guessed delay.
killWhileRunning :: StrictTVar (IOSim s) [String] -> String -> Int -> IOSim s a -> IOSim s Bool
killWhileRunning logs marker grace action = do
  done <- newEmptyMVar
  runner <- forkIO (void action `finally` putMVar done ())
  awaitLog logs marker
  threadDelay grace
  killThread runner
  isJust <$> timeout 4000000 (takeMVar done)

awaitLog :: StrictTVar (IOSim s) [String] -> String -> IOSim s ()
awaitLog logs marker =
  atomically $ do
    events <- readTVar logs
    unless (marker `elem` events) retry

logEvent :: StrictTVar (IOSim s) [String] -> String -> Fx (IOSim s) env err ()
logEvent var label =
  runTotalIO $ \_ -> atomically (modifyTVar var (++ [label]))

runScenario ::
  (forall s. StrictTVar (IOSim s) [String] -> IOSim s Bool) ->
  (Bool, [String])
runScenario scenario = runSimOrThrow $ do
  logs <- newTVarIO []
  outcome <- timeout 5000000 (scenario logs)
  events <- readTVarIO logs
  pure (maybe False id outcome, events)

newDisk :: StrictTVar (IOSim s) [String] -> Int -> IOSim s (Disk s)
newDisk logs openAfter = do
  stores <- traverse (\_ -> newTVarIO Map.empty) [0 .. 1 :: Int]
  gate <- newEmptyMVar
  _ <- forkIO (threadDelay openAfter >> putMVar gate ())
  pure (Disk (IntMap.fromList (zip [0 ..] stores)) gate logs)

newFabric :: StrictTVar (IOSim s) [String] -> Int -> IOSim s (Fabric s)
newFabric logs openAfter = do
  boxes <- traverse (\_ -> newTQueueIO) [0 .. 1 :: Int]
  constraints <- newTVarIO Map.empty
  gate <- newEmptyMVar
  _ <- forkIO (threadDelay openAfter >> putMVar gate ())
  pure (Fabric (IntMap.fromList (zip [0 ..] boxes)) constraints gate logs)

maskTests :: TestTree
maskTests =
  testGroup
    "interruptible mask properties over simulated disk/network"
    [ testProperty "A blocked masked acquire is cancellable and has no effect" propAcquireCancellable,
      testProperty "A default release completes despite a pending kill" propDefaultReleaseCompletes,
      testProperty "An interruptible release is cut short at its gate" propInterruptibleReleaseCut,
      testProperty "A safe-FFI-like call defers cancellation and keeps its effect" propSafeCallDeferred,
      testProperty "A blocking mailbox receive is an interruption point under a mask" propBodyInterruption,
      testProperty "Gated disk writes are atomic under interruption" propDiskWriteAtomic,
      testProperty "An abandoned run leaves no threads behind (strict trace)" propStrictNoLeak,
      testProperty "Two queued kills cannot wedge the runner" propDoubleKillNoWedge,
      testProperty "A kill in the worker startup prelude cannot wedge abandonment" propPreludeKillNoWedge,
      testProperty "A release that forks after the run closes completes" propClosedReleaseFanout,
      testProperty "A non-ErrorCall synchronous defect in a Void error is fatal" propVoidNonError
    ]

-- | Scenario 1: a prior node is registered, then a second acquire blocks on
-- a gated disk read. Killing the waiter sweeps the worker while it is parked
-- in the acquire, which must cancel the acquire with no effect while the
-- first release still runs.
propAcquireCancellable :: Property
propAcquireCancellable =
  counterexample (show events) $
    property (ended && "first:end" `elem` events && "disk:read:start" `elem` events && "disk:read:end" `notElem` events && "body" `notElem` events)
  where
    (ended, events) = runScenario scenario
    scenario logs = do
      disk <- newDisk logs 1000000
      let scope = do
            _ <- Scope.acquire (pure ())
            _ <- Scope.registerRelease (logEvent logs "first:end")
            _ <- Scope.acquire (void (diskRead disk 0))
            pure ()
          body = logEvent logs "body"
      ended' <- killWhileRunning logs "disk:read:start" 100000 (runFxM (scoping scope body))
      pure ended'

-- | Scenario 2: the body returns immediately and the default release does a
-- gated disk write and a safe sync. The kill arrives during the release and
-- must be deferred until cleanup finishes.
propDefaultReleaseCompletes :: Property
propDefaultReleaseCompletes =
  counterexample (show events) $
    property (ended && "disk:write:end" `elem` events && "disk:sync:end" `elem` events)
  where
    (ended, events) = runScenario scenario
    scenario logs = do
      disk <- newDisk logs 300000
      let scope = do
            _ <- Scope.acquire (pure ())
            _ <- Scope.registerRelease (diskWrite disk 0 [(1, "v")] >> diskSafeSync disk)
            pure ()
      ended' <- killWhileRunning logs "disk:write:start" 100000 (runFxM (scoping scope (pure ())))
      pure ended'

-- | Scenario 3: an 'interruptibleRelease' blocks on the network close gate.
-- The runtime-owned kill stops it there (partial release), the earlier
-- release still runs, and the run terminates.
propInterruptibleReleaseCut :: Property
propInterruptibleReleaseCut =
  counterexample (show events) $
    property
      ( ended
          && "disk:write:end" `elem` events
          && "release2:end" `elem` events
          && "net:close:start" `elem` events
          && "net:close:end" `notElem` events
      )
  where
    (ended, events) = runScenario scenario
    scenario logs = do
      disk <- newDisk logs 0
      fabric <- newFabric logs 1000000
      let scope = do
            _ <- Scope.acquire (pure ())
            _ <- Scope.registerRelease (diskWrite disk 0 [(1, "v")])
            _ <- Scope.registerRelease (logEvent logs "release2:end")
            _ <- Scope.registerRelease (Scope.interruptibleRelease (netClose fabric 0))
            pure ()
      ended' <- killWhileRunning logs "net:close:start" 100000 (runFxM (scoping scope (pure ())))
      pure ended'

-- | Scenario 4: the release performs a safe-FFI-like sync whose wait is not
-- an interruption point. The kill is deferred and the sync completes.
propSafeCallDeferred :: Property
propSafeCallDeferred =
  counterexample (show events) $
    property (ended && "disk:sync:start" `elem` events && "disk:sync:end" `elem` events)
  where
    (ended, events) = runScenario scenario
    scenario logs = do
      disk <- newDisk logs 300000
      let scope = do
            _ <- Scope.acquire (pure ())
            _ <- Scope.registerRelease (diskSafeSync disk)
            pure ()
      ended' <- killWhileRunning logs "disk:sync:start" 100000 (runFxM (scoping scope (pure ())))
      pure ended'

-- | Scenario 5: the body blocks on a mailbox receive under the scope's
-- mask. The receive is an interruption point, so the kill aborts the body
-- and the release still runs.
propBodyInterruption :: Property
propBodyInterruption =
  counterexample (show events) $
    property
      ( ended
          && "net:recv:start" `elem` events
          && "net:recv:end" `notElem` events
          && "disk:write:end" `elem` events
      )
  where
    (ended, events) = runScenario scenario
    scenario logs = do
      disk <- newDisk logs 0
      fabric <- newFabric logs 0
      let scope = do
            _ <- Scope.acquire (pure ())
            _ <- Scope.registerRelease (diskWrite disk 0 [(1, "v")])
            pure ()
          body = void (netRecv fabric 0)
      ended' <- killWhileRunning logs "net:recv:start" 100000 (runFxM (scoping scope body))
      pure ended'

-- | Scenario 6: a gated disk write interrupted at its gate must not apply
-- any entry, which is the atomicity property of an interruption point.
propDiskWriteAtomic :: Property
propDiskWriteAtomic =
  counterexample (show (ended, events, stored)) $
    property (ended && "disk:write:start" `elem` events && "disk:write:end" `notElem` events && Map.null stored)
  where
    (ended, events, stored) = runSimOrThrow simulate

    simulate = do
      logs <- newTVarIO []
      disk <- newDisk logs 1000000
      ended' <- killWhileRunning logs "disk:write:start" 100000 (runFxM (diskWrite disk 0 [(1, "v")]))
      events <- readTVarIO logs
      store <- case IntMap.lookup 0 (diskStore disk) of
        Nothing -> pure Map.empty
        Just var -> readTVarIO var
      pure (ended', events, store)

-- | Two async exceptions queued on the worker while it is masked must not
-- wedge the run. The first is delivered into the worker's handler, and the
-- second can land when that handler restores the ambient mask; the handler
-- therefore performs its crash and sweep before it returns, so the waiter
-- always gets a fatal.
propDoubleKillNoWedge :: Property
propDoubleKillNoWedge =
  counterexample (show outcome) $
    property (maybe False (const True) outcome)
  where
    outcome = runSimOrThrow doubleKillScenario

doubleKillScenario :: forall s. IOSim s (Maybe (Either FxException ()))
doubleKillScenario = do
  tidVar <- newEmptyMVar
  gate <- newEmptyMVar
  resVar <- newEmptyMVar
  let body :: Fx (IOSim s) () Void ()
      body =
        runTotalIO $ \_ -> do
          tid <- myThreadId
          putMVar tidVar tid
          uninterruptibleMask_ (takeMVar gate)
  _ <- forkIO (tryFx (runFxM body) >>= putMVar resVar)
  workerTid <- takeMVar tidVar
  _ <- forkIO (throwTo workerTid UserInterrupt)
  _ <- forkIO (throwTo workerTid ThreadKilled)
  threadDelay 100000
  putMVar gate ()
  timeout 3000000 (takeMVar resVar)

tryFx :: forall s a. IOSim s a -> IOSim s (Either FxException a)
tryFx action = try action

tryAny :: forall s a. IOSim s a -> IOSim s (Either SomeException a)
tryAny action = try action

-- | A strict trace fails if any thread is still running when the main
-- thread returns. An abandoned run must therefore leave no deliverer,
-- worker, or child behind.
propStrictNoLeak :: Property
propStrictNoLeak =
  case traceResult True (runSimTrace scenario) of
    Left failure -> counterexample (show failure) (property False)
    Right () -> property True
  where
    scenario = do
      logs <- newTVarIO []
      disk <- newDisk logs 300000
      let scope = do
            _ <- Scope.acquire (pure ())
            _ <- Scope.registerRelease (diskWrite disk 0 [(1, "v")])
            pure ()
      void (killWhileRunning logs "disk:write:start" 100000 (runFxM (scoping scope (pure ()))))
      pure ()

-- | A kill can be delivered in the worker's startup prelude, at the first
-- unmask after the ready gate. The worker must unregister on that path, or
-- the abandonment sweep waits on a dead entry forever.
propPreludeKillNoWedge :: Property
propPreludeKillNoWedge =
  counterexample (show outcomes) $
    property (List.all isJust outcomes)
  where
    outcomes = map tryDelay [0, 1, 2, 5, 10, 20, 50]

    tryDelay delay =
      runSimOrThrow $ do
        resVar <- newEmptyMVar
        runner <-
          forkIO $
            -- Mask around the whole probe so the kill cannot land between
            -- the catch and the put. The delivery point under test is
            -- inside runFxM, at its waiter unmask.
            mask_ $ do
              r <- tryAny (runFxM (runTotalIO (\_ -> threadDelay 1000000) :: Fx (IOSim s) () Void ()))
              putMVar resVar r
        threadDelay delay
        killThread runner
        timeout 3000000 (takeMVar resVar)

-- | A release already in flight when the run returns may legitimately fork
-- (a fan-out). The registry is closed at that point, but the forking thread
-- is in cleanup, so the fork must run inline and the release must finish
-- instead of being aborted with "fx: run closed".
propClosedReleaseFanout :: Property
propClosedReleaseFanout =
  counterexample (show events) $
    property ("release:after-fork" `elem` events && "release:after-second" `elem` events)
  where
    events = runSimOrThrow $ do
      logs <- newTVarIO []
      gate <- newEmptyMVar
      let scope = do
            _ <- Scope.acquire (pure ())
            _ <- Scope.registerRelease $ do
              logEvent logs "release:start"
              runTotalIO (\_ -> readMVar gate)
              void $
                bindM2
                  (\_ _ -> pure ())
                  (runTotalIO (\_ -> pure ()))
                  (runTotalIO (\_ -> pure ()))
              logEvent logs "release:after-fork"
              void $
                bindM2
                  (\_ _ -> pure ())
                  (runTotalIO (\_ -> pure ()))
                  (runTotalIO (\_ -> pure ()))
              logEvent logs "release:after-second"
            pure ()
          body = do
            _ <- Future.async (scoping scope (pure ()))
            runTotalIO (\_ -> awaitLog logs "release:start")
      _ <- runFxM body
      putMVar gate ()
      threadDelay 500000
      readTVarIO logs

-- | A synchronous non-'ErrorCall' defect thrown while forcing the typed
-- 'Void' error must still be posted as a fatal. It must not escape the
-- worker's finalize and leave the waiter with no writer.
propVoidNonError :: Property
propVoidNonError =
  counterexample (show outcome) $
    property (isJust outcome)
  where
    outcome = runSimOrThrow $ do
      timeout 3000000 $
        tryFx (runFxM (throwErr (unsafeCoerce (throw Boom) :: Void) :: Fx (IOSim s) () Void ()))

data Boom = Boom
  deriving stock (Show)

instance Exception Boom
