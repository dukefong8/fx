{-# LANGUAGE ScopedTypeVariables #-}

-- Fx-level probes. Each mode prints machine-readable lines so the same
-- command can be compared across the current tree and prototypes.
module Main where

import Prelude
import Control.Concurrent
import Control.Concurrent.STM
import Control.Exception
import Control.Monad (replicateM, void, when)
import Data.IORef
import Data.List (sort)
import Data.Maybe (isJust, isNothing)
import Data.Void (Void)
import Fx ()
import Fx.Fx (Fx, FxException (..), FxExceptionReason (..), runFxIO, runTotalIO)
import Fx.Future (Future, async, await, cancel)
import Fx.Scope (Scope, acquire, registerRelease, scoping)
import GHC.Clock (getMonotonicTimeNSec)
import System.Environment (getArgs)
import System.IO (hFlush, hPutStrLn, stderr)
import System.Timeout (timeout)

data ProbeAsync = ProbeAsync String
  deriving (Show)

instance Exception ProbeAsync where
  toException = asyncExceptionToException
  fromException = asyncExceptionFromException

scopeWithRelease :: IORef Bool -> Scope IO Void ()
scopeWithRelease releasedRef = do
  _ <- acquire (pure () :: Fx IO () Void ())
  _ <- registerRelease (runTotalIO (\_ -> writeIORef releasedRef True) :: Fx IO () Void ())
  pure ()

say :: String -> IO ()
say msg = hPutStrLn stderr msg >> hFlush stderr

pollUntil :: Int -> IO Bool -> IO Bool
pollUntil micros check
  | micros <= 0 = check
  | otherwise = do
      ok <- check
      if ok then pure True else threadDelay 10000 >> pollUntil (micros - 10000) check

describeResult :: Either FxException () -> String
describeResult = \case
  Right () -> "Right ()"
  Left (FxException _ reason _) -> "Left " <> take 70 (show reason)

main :: IO ()
main = do
  args <- getArgs
  case args of
    ["abandon-leaf"] -> do
      started <- newEmptyMVar
      gate <- newEmptyMVar
      releasedRef <- newIORef False
      runDone <- newEmptyMVar
      let body :: Fx IO () Void ()
          body = scoping (scopeWithRelease releasedRef) $ runTotalIO $ \_ -> do
            putMVar started ()
            takeMVar gate
      runner <- forkIO ((try (runFxIO body) :: IO (Either SomeException ())) >>= putMVar runDone)
      takeMVar started
      killThread runner
      released <- pollUntil 2000000 (readIORef releasedRef)
      finished <- timeout 2000000 (takeMVar runDone)
      putStrLn ("abandon-leaf release-within-2s: " <> show released)
      putStrLn ("abandon-leaf run-returned-within-2s: " <> show (isJust finished))
      when (released && isNothing finished) (putStrLn "abandon-leaf: inconsistent")
      putMVar gate ()
      late <- pollUntil 1000000 (readIORef releasedRef)
      putStrLn ("abandon-leaf late release after gate: " <> show late)

    ["foreign-leaf"] -> do
      started <- newEmptyMVar
      gate <- newEmptyMVar
      tidVar <- newEmptyMVar
      runDone <- newEmptyMVar
      let body :: Fx IO () Void ()
          body = runTotalIO $ \_ -> do
            tid <- myThreadId
            putMVar tidVar tid
            putMVar started ()
            takeMVar gate
      _ <- forkIO ((try (runFxIO body) :: IO (Either SomeException ())) >>= putMVar runDone)
      takeMVar started
      tid <- takeMVar tidVar
      _ <- forkIO (throwTo tid (ProbeAsync "foreign"))
      finished <- timeout 2000000 (takeMVar runDone)
      putStrLn ("foreign-leaf run-failed-within-2s: " <> show (isJust finished))
      case finished of
        Nothing -> putStrLn "foreign-leaf result: <stuck>"
        Just (Left exc) ->
          case fromException exc of
            Just (FxException _ (AsyncFxExceptionReason _) _) -> putStrLn "foreign-leaf result: async fatal"
            _ -> putStrLn ("foreign-leaf result: " <> take 60 (show exc))
        Just (Right ()) -> putStrLn "foreign-leaf result: Right ()"
      putMVar gate ()

    ["kill-vs-cancel"] -> do
      -- Same intentional stop, once as a plain killThread and once as
      -- cancel. Intent: both ends the child as cancellation, neither is a
      -- run-level fatal.
      let child :: MVar ThreadId -> MVar () -> Fx IO () SomeException Int
          child tidVar entered = do
            runTotalIO $ \_ -> do
              tid <- myThreadId
              putMVar tidVar tid
              putMVar entered ()
            runTotalIO (\_ -> threadDelay 5000000)
            pure 1
          driver :: (Future IO SomeException Int -> MVar ThreadId -> Fx IO () Void ()) -> IO ()
          driver stop = do
            tidVar <- newEmptyMVar
            entered <- newEmptyMVar
            let body :: Fx IO () Void ()
                body = do
                  fut <- async (child tidVar entered)
                  runTotalIO (\_ -> takeMVar entered)
                  stop fut tidVar
                  runTotalIO (\_ -> threadDelay 500000)
            res <- try (runFxIO body) :: IO (Either FxException ())
            putStrLn ("kill-vs-cancel " <> "result: " <> describeResult res)
      putStrLn "kill-vs-cancel plain-killThread:"
      driver
        ( \_ tidVar -> runTotalIO $ \_ -> do
            tid <- takeMVar tidVar
            void (forkIO (killThread tid `catch` \(_ :: SomeException) -> pure ()))
        )
      putStrLn "kill-vs-cancel cancel:"
      driver (\fut _ -> cancel fut)

    ["fanout"] -> do
      started <- newEmptyMVar
      gate <- newEmptyMVar
      finishedRef <- newIORef False
      runDone <- newEmptyMVar
      let step label io = runTotalIO (\_ -> putStrLn ("release stage: " <> label) >> io)
          scope :: Scope IO Void ()
          scope = do
            _ <- acquire (pure () :: Fx IO () Void ())
            _ <- registerRelease
              ( do
                  step "start" (putMVar started ())
                  step "before-gate" (pure ())
                  step "gate" (takeMVar gate)
                  step "after-gate" (pure ())
                  fut <- async (pure () :: Fx IO () Void ())
                  await fut
                  step "after-fanout" (pure ())
                  runTotalIO (\_ -> writeIORef finishedRef True)
              )
            pure ()
          body :: Fx IO () Void ()
          body = scoping scope (pure ())
      runner <- forkIO ((try (runFxIO body) :: IO (Either SomeException ())) >>= putMVar runDone)
      takeMVar started
      killThread runner
      threadDelay 100000
      putMVar gate ()
      res <- timeout 3000000 (takeMVar runDone)
      finished <- pollUntil 2000000 (readIORef finishedRef)
      putStrLn ("fanout run-returned: " <> show (isJust res))
      putStrLn ("fanout release-finished: " <> show finished)

    ["acquire-window"] -> do
      -- Acquire allocates, signals, then burns a long pure (allocating)
      -- window before returning the resource. Under MaskedInterruptible the
      -- kill is deferred through the window, the acquire returns, and the
      -- release runs.
      allocatedRef <- newIORef False
      releasedRef <- newIORef False
      started <- newEmptyMVar
      runDone <- newEmptyMVar
      let spin :: Int -> IO ()
          spin 0 = pure ()
          spin k = do
            _ <- evaluate (show (k :: Int))
            spin (k - 1)
          scope :: Scope IO Void ()
          scope = do
            _ <- acquire (runTotalIO $ \_ -> do
              writeIORef allocatedRef True
              putMVar started ()
              spin 300000
              pure ())
            _ <- registerRelease (runTotalIO (\_ -> writeIORef releasedRef True) :: Fx IO () Void ())
            pure ()
          body :: Fx IO () Void ()
          body = scoping scope (runTotalIO (\_ -> threadDelay 3000000))
      t0 <- getMonotonicTimeNSec
      runner <- forkIO ((try (runFxIO body) :: IO (Either SomeException ())) >>= putMVar runDone)
      takeMVar started
      killThread runner
      finished <- timeout 2000000 (takeMVar runDone)
      t1 <- getMonotonicTimeNSec
      allocated <- readIORef allocatedRef
      released <- pollUntil 2000000 (readIORef releasedRef)
      putStrLn ("acquire-window allocated-before-kill: " <> show allocated)
      putStrLn ("acquire-window run-returned-within-2s: " <> show (isJust finished))
      putStrLn ("acquire-window release-ran: " <> show released)
      putStrLn ("acquire-window elapsed-ms: " <> show (fromIntegral (t1 - t0) / 1e6 :: Double))

    ["cancel-block"] -> do
      -- Cancel a future whose body is parked in an uninterruptible section.
      -- Intent: cancel returns without waiting for the target, and the
      -- target still runs its release when it accepts the kill.
      gate <- newEmptyMVar
      entered <- newEmptyMVar
      cancelReturned <- newEmptyMVar
      releasedRef <- newIORef False
      runDone <- newEmptyMVar
      let childScope :: Scope IO Void ()
          childScope = scopeWithRelease releasedRef
          child :: Fx IO () Void ()
          child = scoping childScope $ runTotalIO $ \_ -> do
            putMVar entered ()
            uninterruptibleMask_ (takeMVar gate)
          body :: Fx IO () Void ()
          body = do
            fut <- async child
            runTotalIO (\_ -> readMVar entered)
            runTotalIO (\_ -> say "cancel-block: body entered")
            cancel fut
            runTotalIO (\_ -> say "cancel-block: cancel returned")
            runTotalIO (\_ -> putMVar cancelReturned ())
            runTotalIO (\_ -> threadDelay 2000000)
      _ <- forkIO ((try (runFxIO body) :: IO (Either SomeException ())) >>= putMVar runDone)
      takeMVar entered
      cancelled <- timeout 2000000 (takeMVar cancelReturned)
      putStrLn ("cancel-block cancel-returned-within-2s: " <> show (isJust cancelled))
      putMVar gate ()
      released <- pollUntil 2000000 (readIORef releasedRef)
      putStrLn ("cancel-block release-ran-after-gate: " <> show released)
      _ <- timeout 3000000 (takeMVar runDone)
      pure ()

    ["chain-acquire"] -> do
      -- Two chained acquisitions. The first registers a release; the second
      -- signals and blocks on a gate. Intent: a kill during the second
      -- acquire runs the first release promptly and is rethrown, not
      -- swallowed.
      entered <- newEmptyMVar
      gate <- newEmptyMVar
      firstReleased <- newIORef False
      runDone <- newEmptyMVar
      let first :: Scope IO Void ()
          first = do
            _ <- acquire (pure () :: Fx IO () Void ())
            _ <- registerRelease (runTotalIO (\_ -> writeIORef firstReleased True) :: Fx IO () Void ())
            pure ()
          second :: Scope IO Void ()
          second = do
            _ <- acquire (runTotalIO (\_ -> do
              putMVar entered ()
              takeMVar gate) :: Fx IO () Void ())
            pure ()
          chained :: Scope IO Void ()
          chained = do
            first
            second
          body :: Fx IO () Void ()
          body = scoping chained (pure ())
      runner <- forkIO ((try (runFxIO body) :: IO (Either SomeException ())) >>= putMVar runDone)
      takeMVar entered
      killThread runner
      released <- pollUntil 2000000 (readIORef firstReleased)
      finished <- timeout 2000000 (takeMVar runDone)
      putStrLn ("chain-acquire release-within-2s: " <> show released)
      case finished of
        Nothing -> putStrLn "chain-acquire run-returned: False"
        Just (Left exc) ->
          case (fromException exc :: Maybe SomeAsyncException) of
            Just _ -> putStrLn "chain-acquire run-returned: True; async rethrown"
            Nothing -> putStrLn ("chain-acquire run-returned: True; non-async: " <> take 50 (show exc))
        Just (Right ()) -> putStrLn "chain-acquire run-returned: True; Right () (async swallowed)"
      putMVar gate ()

    ["perf-abandon", nText] -> do
      let n = read nText :: Int
      started <- newTVarIO (0 :: Int)
      released <- newTVarIO (0 :: Int)
      gate <- newEmptyMVar
      runDone <- newEmptyMVar
      let scope :: Scope IO Void ()
          scope = do
            _ <- acquire (pure () :: Fx IO () Void ())
            _ <- registerRelease
              ( (runTotalIO $ \_ -> atomically (modifyTVar' released (+ 1))) :: Fx IO () Void ()
              )
            pure ()
          child :: Fx IO () Void ()
          child = scoping scope $ runTotalIO $ \_ -> do
            atomically (modifyTVar' started (+ 1))
            takeMVar gate
          body :: Fx IO () Void ()
          body = do
            _ <- mapM (const (async child)) [1 .. n]
            runTotalIO $ \_ -> atomically $ do
              count <- readTVar started
              check (count == n)
            runTotalIO $ \_ -> threadDelay 10000000
      runner <- forkIO ((try (runFxIO body) :: IO (Either SomeException ())) >>= putMVar runDone)
      atomically $ do
        count <- readTVar started
        check (count == n)
      t0 <- getMonotonicTimeNSec
      killThread runner
      done <- timeout 30000000 (takeMVar runDone)
      t1 <- getMonotonicTimeNSec
      releases <- readTVarIO released
      putStrLn $
        "perf-abandon n=" <> show n
          <> " run-returned=" <> show (isJust done)
          <> " releases=" <> show releases
          <> " elapsedMs=" <> show (fromIntegral (t1 - t0) / 1e6 :: Double)
      putMVar gate ()

    ["perf-acquire", nText] -> do
      let n = read nText :: Int
          one = do
            entered <- newEmptyMVar
            gate <- newEmptyMVar
            runDone <- newEmptyMVar
            let first :: Scope IO Void ()
                first = do
                  _ <- acquire (pure () :: Fx IO () Void ())
                  pure ()
                second :: Scope IO Void ()
                second = do
                  _ <- acquire
                    ( (runTotalIO $ \_ -> do
                         putMVar entered ()
                         takeMVar gate
                         pure ()
                      ) :: Fx IO () Void ()
                    )
                  pure ()
                body :: Fx IO () Void ()
                body = scoping (first >> second) (pure ())
            runner <- forkIO ((try (runFxIO body) :: IO (Either SomeException ())) >>= putMVar runDone)
            takeMVar entered
            t0 <- getMonotonicTimeNSec
            killThread runner
            _ <- timeout 2000000 (takeMVar runDone)
            t1 <- getMonotonicTimeNSec
            pure (fromIntegral (t1 - t0) / 1e6 :: Double)
      times <- replicateM n one
      let sorted = sort times
          median = sorted !! (length sorted `div` 2)
          worst = last sorted
      putStrLn $
        "perf-acquire n=" <> show n
          <> " medianMs=" <> show median
          <> " maxMs=" <> show worst

    _ -> putStrLn "usage: probe abandon-leaf | foreign-leaf | kill-vs-cancel | fanout | acquire-window | cancel-block | chain-acquire | perf-abandon N | perf-acquire N"
