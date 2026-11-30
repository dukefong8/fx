module Main where

import Control.Monad (forever)
import Control.Monad.Parallel (bindM2)
import qualified Data.Map.Strict as Map
import Fx
import qualified Fx.Fx as Internal
import Fx.Future (Future, async, await, cancel)
import Fx.Prelude (runExceptT, runReaderT)
import Fx.Scope (decideClaimedExit, stashDrained)
import qualified Fx.Scope as InternalScope
import Test.Hspec
import Prelude hiding (choose, IOError)

main :: IO ()
main = hspec do
  it "Error call on main thread" do
    res <- try $ runFx $ error "A"
    case res of
      Left (FxException _ (ErrorCallFxExceptionReason _) _) -> return ()
      Left exc -> expectationFailure (show exc)
      _ -> expectationFailure "Right"

  it "Fail" do
    testException
      (fail "A")
      ( \case
          FxException _ (ErrorCallFxExceptionReason _) _ -> True
          _ -> False
      )

  it "Racing completes with first result" do
    -- Test that racing returns the first result
    let slowAction = do
          -- Wrap in exception handler to catch ThreadKilled
          runTotalIO $ \_ ->
            catch
              (threadDelay 1000000)
              ( \case
                  ThreadKilled -> return ()
                  exc -> throwIO exc
              )
          return (1 :: Int)

    let fastAction = do
          return (2 :: Int)

    -- Race them using concurrently
    result <- runFx $ concurrently $ \lift ->
      lift slowAction <|> lift fastAction

    -- The fast action should win
    result `shouldBe` 2

  it "Racing kills the losing thread" do
    -- Test that the losing thread is actually killed. The fast action waits
    -- for the slow action to start, so the race is decided only after the
    -- loser is parked in its delay: no sleep is needed to hit the kill, and
    -- the killed flag is polled with a bound instead of guessed with a
    -- fixed delay.
    completedRef <- newIORef False
    killedRef <- newIORef False
    startedVar <- newEmptyMVar

    let slowAction = do
          runTotalIO $ \_ -> do
            putMVar startedVar ()
            catch
              (threadDelay 5000000 >> writeIORef completedRef True)
              ( \case
                  ThreadKilled -> writeIORef killedRef True
                  _ -> pure ()
              )
          return (1 :: Int)

    let fastAction = do
          runTotalIO $ \_ -> takeMVar startedVar
          return (2 :: Int)

    -- Race them using concurrently
    result <- runFx $ concurrently $ \lift ->
      lift slowAction <|> lift fastAction

    -- The fast action should win
    result `shouldBe` 2

    -- The slow action should NOT have completed normally
    completed <- readIORef completedRef
    completed `shouldBe` False

    -- The slow action should have been killed
    killed <- pollUntil 2000000 (readIORef killedRef)
    killed `shouldBe` True

  it "Scope releases on body typed error" do
    releasedRef <- newIORef False
    let scope :: Scope String ()
        scope = do
          _ <- acquire (pure () :: Fx () String ())
          _ <- registerRelease (runTotalIO (\_ -> writeIORef releasedRef True) :: Fx () String ())
          pure ()
        body :: Fx () String ()
        body = throwErr "boom"
    res <- runFx (exposeErr (scoping scope body) :: Fx () Void (Either String ()))
    res `shouldBe` Left "boom"
    released <- readIORef releasedRef
    released `shouldBe` True

  it "Scope releases on body exception" do
    releasedRef <- newIORef False
    let scope :: Scope Void ()
        scope = do
          _ <- acquire (pure () :: Fx () Void ())
          _ <- registerRelease (runTotalIO (\_ -> writeIORef releasedRef True) :: Fx () Void ())
          pure ()
        body :: Fx () Void ()
        body = runTotalIO (\_ -> error "boom")
    res <- try (runFx (scoping scope body)) :: IO (Either FxException ())
    case res of
      Left _ -> return ()
      Right _ -> expectationFailure "No exception"
    released <- readIORef releasedRef
    released `shouldBe` True

  it "Scope releases exactly once on body kill" do
    countRef <- newIORef (0 :: Int)
    let scope :: Scope Void ()
        scope = do
          _ <- acquire (pure () :: Fx () Void ())
          _ <- registerRelease (runTotalIO (\_ -> modifyIORef' countRef (+ 1)) :: Fx () Void ())
          pure ()
        body :: Fx () Void ()
        body = runTotalIO $ \_ -> do
          self <- myThreadId
          _ <- forkIO (threadDelay 50000 >> killThread self)
          threadDelay 5000000
    res <- try (runFx (scoping scope body)) :: IO (Either FxException ())
    case res of
      Left _ -> return ()
      Right _ -> expectationFailure "No exception"
    threadDelay 100000
    n <- readIORef countRef
    n `shouldBe` 1

  it "Chained Scopes release the earlier resource on later Left" do
    releasedRef <- newIORef False
    let first :: Scope String Int
        first = do
          a <- acquire (pure 1 :: Fx () String Int)
          _ <- registerRelease (runTotalIO (\_ -> writeIORef releasedRef True) :: Fx () String ())
          pure a
        failing :: Scope String Int
        failing = acquire (throwErr "boom" :: Fx () String Int)
        chained :: Scope String (Int, Int)
        chained = do
          a <- first
          b <- failing
          pure (a, b)
    res <- runFx (exposeErr (scoping chained (pure ())) :: Fx () Void (Either String ()))
    res `shouldBe` Left "boom"
    released <- readIORef releasedRef
    released `shouldBe` True

  it "Chained Scopes release the earlier resource on later throw" do
    releasedRef <- newIORef False
    let first :: Scope Void Int
        first = do
          a <- acquire (pure 1 :: Fx () Void Int)
          _ <- registerRelease (runTotalIO (\_ -> writeIORef releasedRef True) :: Fx () Void ())
          pure a
        throwing :: Scope Void Int
        throwing = acquire (runTotalIO (\_ -> error "boom") :: Fx () Void Int)
        chained :: Scope Void (Int, Int)
        chained = do
          a <- first
          b <- throwing
          pure (a, b)
    res <- try (runFx (scoping chained (pure ()) :: Fx () Void ())) :: IO (Either FxException ())
    case res of
      Left _ -> return ()
      Right _ -> expectationFailure "No exception"
    released <- readIORef releasedRef
    released `shouldBe` True

  it "Applicative Scopes release the earlier resource on partial failure" do
    releasedRef <- newIORef False
    let first :: Scope String Int
        first = do
          a <- acquire (pure 1 :: Fx () String Int)
          _ <- registerRelease (runTotalIO (\_ -> writeIORef releasedRef True) :: Fx () String ())
          pure a
        failing :: Scope String Int
        failing = acquire (throwErr "boom" :: Fx () String Int)
        chained :: Scope String (Int, Int)
        chained = (,) <$> first <*> failing
    res <- runFx (exposeErr (scoping chained (pure ())) :: Fx () Void (Either String ()))
    res `shouldBe` Left "boom"
    released <- readIORef releasedRef
    released `shouldBe` True

  it "All releases run when the first fails, keeping the first error" do
    ranARef <- newIORef False
    ranBRef <- newIORef False
    let scope :: Scope String ()
        scope = do
          _ <- acquire (pure () :: Fx () String ())
          _ <- registerRelease (do
            runTotalIO (\_ -> writeIORef ranARef True) :: Fx () String ()
            throwErr "errA")
          _ <- registerRelease (do
            runTotalIO (\_ -> writeIORef ranBRef True) :: Fx () String ()
            throwErr "errB")
          pure ()
    res <- runFx (exposeErr (scoping scope (pure ())) :: Fx () Void (Either String ()))
    res `shouldBe` Left "errB"
    ranA <- readIORef ranARef
    ranB <- readIORef ranBRef
    ranA `shouldBe` True
    ranB `shouldBe` True

  it "All releases run when the first throws" do
    ranRef <- newIORef False
    let scope :: Scope Void ()
        scope = do
          _ <- acquire (pure () :: Fx () Void ())
          _ <- registerRelease (runTotalIO (\_ -> writeIORef ranRef True) :: Fx () Void ())
          _ <- registerRelease (runTotalIO (\_ -> error "boom") :: Fx () Void ())
          pure ()
    res <- try (runFx (scoping scope (pure ()) :: Fx () Void ())) :: IO (Either FxException ())
    case res of
      Left _ -> return ()
      Right _ -> expectationFailure "No exception"
    ran <- readIORef ranRef
    ran `shouldBe` True

  it "liftIO does not swallow an async kill" do
    let action :: Fx () SomeException ()
        action = liftIO $ do
          self <- myThreadId
          _ <- forkIO (threadDelay 50000 >> killThread self)
          threadDelay 5000000
    res <- try (runFx (absorbErr (const ()) action)) :: IO (Either FxException ())
    case res of
      Left (FxException _ (AsyncFxExceptionReason _) _) -> return ()
      Left exc -> expectationFailure ("Wrong reason: " ++ show exc)
      Right _ -> expectationFailure "Kill was swallowed as a value"

  it "runExceptionalIO with SomeException rethrows an async kill" do
    let action :: Fx () SomeException ()
        action = runExceptionalIO $ \() -> do
          self <- myThreadId
          _ <- forkIO (threadDelay 50000 >> killThread self)
          threadDelay 5000000
    res <- try (runFx (absorbErr (const ()) action)) :: IO (Either FxException ())
    case res of
      Left (FxException _ (AsyncFxExceptionReason _) _) -> return ()
      Left exc -> expectationFailure ("Wrong reason: " ++ show exc)
      Right _ -> expectationFailure "Kill was swallowed as a value"

  it "Abandoned run cleans up and leaves no running threads" do
    releasedRef <- newIORef False
    ticksRef <- newIORef (0 :: Int)
    startedVar <- newEmptyMVar
    let scope :: Scope Void ()
        scope = do
          _ <- acquire (pure () :: Fx () Void ())
          _ <- registerRelease (runTotalIO (\_ -> writeIORef releasedRef True) :: Fx () Void ())
          pure ()
        spinningChild =
          runTotalIO $ \_ -> forever (threadDelay 10000 >> modifyIORef' ticksRef (+ 1))
        blockingBody = do
          runTotalIO $ \_ -> putMVar startedVar ()
          runTotalIO (\_ -> threadDelay 10000000)
        body :: Fx () Void ()
        body = void $ bindM2 (\_ _ -> pure ()) spinningChild blockingBody
    runner <- forkIO (void (runFx (scoping scope body)))
    takeMVar startedVar
    killThread runner
    -- Cleanup runs on the abandoned run.
    releaseSeen <- pollUntil 2000000 (readIORef releasedRef)
    releaseSeen `shouldBe` True
    -- No thread keeps working after the run was abandoned.
    firstSample <- readIORef ticksRef
    threadDelay 300000
    secondSample <- readIORef ticksRef
    firstSample `shouldBe` secondSample

  it "Abandoned run lets an in-flight release finish" do
    startedRef <- newIORef False
    finishedRef <- newIORef False
    let scope :: Scope Void ()
        scope = do
          _ <- acquire (pure () :: Fx () Void ())
          _ <- registerRelease ((runTotalIO $ \_ -> do
            writeIORef startedRef True
            threadDelay 300000
            writeIORef finishedRef True) :: Fx () Void ())
          pure ()
        body :: Fx () Void ()
        body = pure ()
    runner <- forkIO (void (runFx (scoping scope body)))
    started <- pollUntil 2000000 (readIORef startedRef)
    started `shouldBe` True
    killThread runner
    finished <- pollUntil 2000000 (readIORef finishedRef)
    finished `shouldBe` True

  it "Abandoned run lets an acquisition-rollback release finish" do
    startedRef <- newIORef False
    finishedRef <- newIORef False
    let first :: Scope String Int
        first = do
          a <- acquire (pure 1 :: Fx () String Int)
          _ <- registerRelease ((runTotalIO $ \_ -> do
            writeIORef startedRef True
            threadDelay 300000
            writeIORef finishedRef True) :: Fx () String ())
          pure a
        failing :: Scope String Int
        failing = acquire (throwErr "boom" :: Fx () String Int)
        chained :: Scope String (Int, Int)
        chained = do
          a <- first
          b <- failing
          pure (a, b)
        body :: Fx (Int, Int) String ()
        body = pure ()
    runner <- forkIO (void (runFx (exposeErr (scoping chained body) :: Fx () Void (Either String ()))))
    started <- pollUntil 2000000 (readIORef startedRef)
    started `shouldBe` True
    killThread runner
    finished <- pollUntil 2000000 (readIORef finishedRef)
    finished `shouldBe` True

  it "Abandoned run absorbs a kill pending at cleanup entry" do
    startedVar <- newEmptyMVar
    gateVar <- newEmptyMVar
    releasedRef <- newIORef False
    let scope :: Scope Void ()
        scope = do
          _ <- acquire (pure () :: Fx () Void ())
          _ <- registerRelease (runTotalIO (\_ -> writeIORef releasedRef True) :: Fx () Void ())
          pure ()
        body :: Fx () Void ()
        body =
          runTotalIO $ \_ ->
            uninterruptibleMask_ do
              putMVar startedVar ()
              takeMVar gateVar
    runner <- forkIO (void (runFx (scoping scope body)))
    takeMVar startedVar
    killThread runner
    -- Let the sweep claim the worker and send the kill while it is masked,
    -- so the kill is pending when the release starts.
    threadDelay 50000
    putMVar gateVar ()
    released <- pollUntil 2000000 (readIORef releasedRef)
    released `shouldBe` True

  it "Abandoned run absorbs a queued async exception ahead of the claimed kill" do
    startedVar <- newEmptyMVar
    helperGo <- newEmptyMVar
    gateVar <- newEmptyMVar
    finishedRef <- newIORef False
    workerTidRef <- newIORef Nothing
    let scope :: Scope Void ()
        scope = do
          _ <- acquire (pure () :: Fx () Void ())
          _ <- registerRelease ((runTotalIO $ \_ -> do
            threadDelay 100000
            writeIORef finishedRef True) :: Fx () Void ())
          pure ()
        body :: Fx () Void ()
        body = do
          runTotalIO $ \_ -> do
            tid <- myThreadId
            writeIORef workerTidRef (Just tid)
            putMVar startedVar ()
          -- Hold the body explicitly masked, so both queued exceptions stay
          -- pending until cleanup. (The worker no longer inherits an
          -- uninterruptible mask, so the mask is pinned here instead of
          -- being assumed from 'scoping'.)
          runTotalIO (\_ -> uninterruptibleMask_ (takeMVar gateVar))
    runner <- forkIO (void (runFx (scoping scope body)))
    takeMVar startedVar
    Just workerTid <- readIORef workerTidRef
    -- 'throwTo' blocks until delivery, so queue the first exception from a
    -- helper thread and let it park while the worker is masked.
    _ <- forkIO $ do
      putMVar helperGo ()
      throwTo workerTid (ReviewAsyncException "queued-ahead")
    takeMVar helperGo
    threadDelay 200000
    killThread runner
    -- Let the sweep claim the worker and queue its kill behind the first
    -- asynchronous exception.
    threadDelay 50000
    putMVar gateVar ()
    finished <- pollUntil 2000000 (readIORef finishedRef)
    finished `shouldBe` True

  it "Abandoned run absorbs a foreign ThreadKilled ahead of the claimed kill" do
    startedVar <- newEmptyMVar
    helperGo <- newEmptyMVar
    gateVar <- newEmptyMVar
    finishedRef <- newIORef False
    workerTidRef <- newIORef Nothing
    let scope :: Scope Void ()
        scope = do
          _ <- acquire (pure () :: Fx () Void ())
          _ <- registerRelease ((runTotalIO $ \_ -> do
            threadDelay 100000
            writeIORef finishedRef True) :: Fx () Void ())
          pure ()
        body :: Fx () Void ()
        body = do
          runTotalIO $ \_ -> do
            tid <- myThreadId
            writeIORef workerTidRef (Just tid)
            putMVar startedVar ()
          -- Hold the body explicitly masked, so both queued kills stay
          -- pending until cleanup.
          runTotalIO (\_ -> uninterruptibleMask_ (takeMVar gateVar))
    runner <- forkIO (void (runFx (scoping scope body)))
    takeMVar startedVar
    Just workerTid <- readIORef workerTidRef
    -- 'throwTo' blocks until delivery, so queue a foreign 'ThreadKilled'
    -- from a helper thread and let it park while the worker is masked.
    _ <- forkIO $ do
      putMVar helperGo ()
      throwTo workerTid ThreadKilled
    takeMVar helperGo
    threadDelay 200000
    killThread runner
    -- Let the sweep claim the worker and queue its kill behind the foreign one.
    threadDelay 50000
    putMVar gateVar ()
    finished <- pollUntil 2000000 (readIORef finishedRef)
    finished `shouldBe` True

  it "An async exception during a release leaves the release running" do
    startedRef <- newIORef False
    finishedRef <- newIORef False
    workerTidRef <- newIORef Nothing
    spinCountRef <- newIORef (20000000 :: Int)
    helperGo <- newEmptyMVar
    let spin :: Int -> Integer
        spin n = go n 0
          where
            go 0 acc = acc
            go k acc = go (k - 1) ((acc * 31 + fromIntegral (k `mod` 7)) `mod` 1000003)
        scope :: Scope Void ()
        scope = do
          _ <- acquire (pure () :: Fx () Void ())
          _ <- registerRelease ((runTotalIO $ \_ -> do
            tid <- myThreadId
            writeIORef workerTidRef (Just tid)
            writeIORef startedRef True
            n <- readIORef spinCountRef
            spin n `seq` pure ()
            writeIORef finishedRef True) :: Fx () Void ())
          pure ()
        body :: Fx () Void ()
        body = pure ()
    void (forkIO (void (runFx (scoping scope body))))
    started <- pollUntil 2000000 (readIORef startedRef)
    started `shouldBe` True
    Just workerTid <- readIORef workerTidRef
    _ <- forkIO $ do
      putMVar helperGo ()
      throwTo workerTid (ReviewAsyncException "during-release")
    takeMVar helperGo
    finished <- pollUntil 2000000 (readIORef finishedRef)
    finished `shouldBe` True

  it "Abandoned run keeps a nested release protected" do
    tailStartedVar <- newEmptyMVar
    tailGateVar <- newEmptyMVar
    finishedRef <- newIORef False
    let inner :: Scope Void ()
        inner = do
          _ <- acquire (pure () :: Fx () Void ())
          _ <- registerRelease (pure () :: Fx () Void ())
          pure ()
        outer :: Scope Void ()
        outer = do
          _ <- acquire (pure () :: Fx () Void ())
          _ <- registerRelease
            ( (scoping inner (pure ()))
                >> ( runTotalIO $ \_ -> do
                       putMVar tailStartedVar ()
                       takeMVar tailGateVar
                       writeIORef finishedRef True
                   )
            )
          pure ()
        body :: Fx () Void ()
        body = pure ()
    runner <- forkIO (void (runFx (scoping outer body)))
    takeMVar tailStartedVar
    killThread runner
    threadDelay 50000
    putMVar tailGateVar ()
    finished <- pollUntil 2000000 (readIORef finishedRef)
    finished `shouldBe` True

  it "Custom async on the waiter abandons the run and rethrows" do
    ticksRef <- newIORef (0 :: Int)
    startedVar <- newEmptyMVar
    resVar <- newEmptyMVar
    let body :: Fx () Void ()
        body = do
          runTotalIO (\_ -> putMVar startedVar ())
          runTotalIO $ \_ -> forever (threadDelay 10000 >> modifyIORef' ticksRef (+ 1))
    runner <- forkIO (try @ReviewAsyncException (runFx body) >>= putMVar resVar)
    takeMVar startedVar
    throwTo runner (ReviewAsyncException "cancel")
    res <- takeMVar resVar
    case res of
      Left (ReviewAsyncException "cancel") -> return ()
      Right () -> expectationFailure "Expected ReviewAsyncException"
      Left exc -> expectationFailure ("Unexpected exception: " ++ show exc)
    firstSample <- readIORef ticksRef
    threadDelay 150000
    secondSample <- readIORef ticksRef
    secondSample `shouldBe` firstSample

  it "Custom async in a future child surfaces with the async reason" do
    -- A non-ThreadKilled asynchronous exception must still fill the future,
    -- or an awaiter would see an STM-blocked bug instead of the child failure.
    let action :: Fx () SomeException ()
        action = do
          tid <- liftIO myThreadId
          _ <- liftIO $ forkIO (threadDelay 50000 >> throwTo tid (ReviewAsyncException "probe"))
          liftIO (threadDelay 5000000)
    res <- try $ runFx $ do
      _ <- bindM2 (\_ _ -> pure ()) (absorbErr (const ()) action) (runTotalIO (\_ -> threadDelay 300000))
      pure ()
    case res :: Either FxException () of
      Left (FxException _ (AsyncFxExceptionReason _) _) -> return ()
      Left exc -> expectationFailure ("Wrong reason: " ++ show exc)
      Right _ -> expectationFailure "No exception"

  it "await rethrows an async kill instead of reporting a bug" do
    -- A kill delivered while blocked in await is cancellation, not a defect.
    tidVar <- newEmptyMVar
    resVar <- newEmptyMVar
    let spin :: Fx () Void ()
        spin = runTotalIO $ \_ -> threadDelay 5000000
        body :: Fx () Void ()
        body = do
          runTotalIO $ \_ -> myThreadId >>= putMVar tidVar
          void $ concurrently $ \lift -> lift spin <|> lift spin
    _ <- forkIO $ (try (runFx body) :: IO (Either FxException ())) >>= putMVar resVar
    tid <- takeMVar tidVar
    threadDelay 100000
    throwTo tid ThreadKilled
    res <- takeMVar resVar
    case res of
      Left (FxException _ (AsyncFxExceptionReason _) _) -> return ()
      Left exc -> expectationFailure ("Wrong reason: " ++ show exc)
      Right () -> expectationFailure "Async was swallowed"

  it "README Quick Start example runs" do
    user <- runFx $
      handleErr (\_ -> pure (User "fallback")) $
        scoping env $ do
          u <- fetchUser 42
          liftErr IOError $ print u
          pure u
    user `shouldBe` User "User 42"

  it "liftErr rethrows an async kill instead of mapping it" do
    let action :: Fx () String ()
        action = liftErr show $ do
          self <- myThreadId
          _ <- forkIO (threadDelay 50000 >> killThread self)
          threadDelay 5000000
    res <- try (runFx (absorbErr (const ()) action)) :: IO (Either FxException ())
    case res of
      Left (FxException _ (AsyncFxExceptionReason _) _) -> return ()
      Left exc -> expectationFailure ("Wrong reason: " ++ show exc)
      Right _ -> expectationFailure "Kill was swallowed as a value"

  it "liftErr maps a non-matching sync throw into a catchable Left" do
    caught <- runFx $ handleErr (\(_ :: String) -> pure "caught") $
      liftErr show (ioError (userError "boom")) >> pure "after"
    caught `shouldBe` "caught"

  it "liftErr carries the mapped exception as Left" do
    res <- try (runFx (exposeErr (liftErr show (ioError (userError "boom"))))) :: IO (Either FxException (Either String ()))
    case res of
      Right (Left msg) -> msg `shouldBe` "user error (boom)"
      Right (Right _) -> expectationFailure "Throw was swallowed as a value"
      Left exc -> expectationFailure ("Unexpected failure: " ++ show exc)


  it "worker-level async sweeps children and runs their releases" do
    -- A dead worker must not leave its children running: they get killed,
    -- their futures end up empty, and their scope releases run.
    tidVar <- newEmptyMVar
    ticksRef <- newIORef (0 :: Int)
    childReleasedRef <- newIORef False
    let childScope :: Scope Void ()
        childScope = do
          _ <- acquire (pure () :: Fx () Void ())
          _ <- registerRelease (runTotalIO (\_ -> writeIORef childReleasedRef True) :: Fx () Void ())
          pure ()
        spin :: Fx () Void ()
        spin = scoping childScope $ runTotalIO $ \_ -> forever (threadDelay 10000 >> modifyIORef' ticksRef (+ 1))
        body :: Fx () Void ()
        body = do
          runTotalIO $ \_ -> myThreadId >>= putMVar tidVar
          void $ bindM2 (\_ _ -> pure ()) spin (pure ())
    resVar <- newEmptyMVar
    _ <- forkIO $ (try (runFx body) :: IO (Either FxException ())) >>= putMVar resVar
    tid <- takeMVar tidVar
    threadDelay 150000
    beforeKill <- readIORef ticksRef
    beforeKill `shouldNotBe` 0
    throwTo tid (ReviewAsyncException "worker-kill")
    res <- takeMVar resVar
    case res of
      Left (FxException _ (AsyncFxExceptionReason _) _) -> return ()
      Left exc -> expectationFailure ("Wrong exception: " ++ show exc)
      Right () -> expectationFailure "Async was swallowed"
    t1 <- readIORef ticksRef
    threadDelay 300000
    t2 <- readIORef ticksRef
    t2 `shouldBe` t1
    released <- pollUntil 2000000 (readIORef childReleasedRef)
    released `shouldBe` True

  it "sync worker death sweeps children and runs their releases" do
    -- A dead worker must not leave its children running even when it dies
    -- of a sync exception: the waiter sweeps before throwing the fatal.
    ticksRef <- newIORef (0 :: Int)
    childReleasedRef <- newIORef False
    let childScope :: Scope Void ()
        childScope = do
          _ <- acquire (pure () :: Fx () Void ())
          _ <- registerRelease (runTotalIO (\_ -> writeIORef childReleasedRef True) :: Fx () Void ())
          pure ()
        spin :: Fx () Void ()
        spin = scoping childScope $ runTotalIO $ \_ -> forever (threadDelay 10000 >> modifyIORef' ticksRef (+ 1))
        body :: Fx () Void ()
        body = void $ bindM2 (\_ _ -> pure ()) spin (runTotalIO (\_ -> threadDelay 100000) >> fail "boom")
    resVar <- newEmptyMVar
    _ <- forkIO $ (try (runFx body) :: IO (Either FxException ())) >>= putMVar resVar
    res <- takeMVar resVar
    case res of
      Left (FxException _ (ErrorCallFxExceptionReason _) _) -> return ()
      Left exc -> expectationFailure ("Wrong exception: " ++ show exc)
      Right () -> expectationFailure "error was swallowed"
    t1 <- readIORef ticksRef
    threadDelay 300000
    t2 <- readIORef ticksRef
    t2 `shouldBe` t1
    released <- pollUntil 2000000 (readIORef childReleasedRef)
    released `shouldBe` True

  it "child-posted fatal sweeps siblings and runs their releases" do
    -- A fatal posted by one child must take down a spinning sibling too,
    -- with its release, even though the worker itself never dies first.
    ticksRef <- newIORef (0 :: Int)
    siblingReleasedRef <- newIORef False
    let siblingScope :: Scope Void ()
        siblingScope = do
          _ <- acquire (pure () :: Fx () Void ())
          _ <- registerRelease (runTotalIO (\_ -> writeIORef siblingReleasedRef True) :: Fx () Void ())
          pure ()
        sibling :: Fx () Void ()
        sibling = scoping siblingScope $ runTotalIO $ \_ -> forever (threadDelay 10000 >> modifyIORef' ticksRef (+ 1))
        fatalChild :: Fx () Void ()
        fatalChild = runTotalIO (\_ -> threadDelay 100000 >> error "boom")
        body :: Fx () Void ()
        body = void $ bindM2 (\_ _ -> pure ()) sibling (void $ bindM2 (\_ _ -> pure ()) fatalChild (runTotalIO (\_ -> threadDelay 5000000)))
    resVar <- newEmptyMVar
    _ <- forkIO $ (try (runFx body) :: IO (Either FxException ())) >>= putMVar resVar
    res <- takeMVar resVar
    case res of
      Left (FxException _ (UncaughtExceptionFxExceptionReason _) _) -> return ()
      Left exc -> expectationFailure ("Wrong exception: " ++ show exc)
      Right () -> expectationFailure "fatal was swallowed"
    t1 <- readIORef ticksRef
    threadDelay 300000
    t2 <- readIORef ticksRef
    t2 `shouldBe` t1
    released <- pollUntil 2000000 (readIORef siblingReleasedRef)
    released `shouldBe` True

  it "cancelled loser lets its in-flight release finish" do
    -- The racer cancels the loser while it runs its release. The cancel
    -- defers to cleanup exit instead of blocking on delivery, so the run
    -- ends before the release completes, and the release still runs to
    -- completion afterwards. On the pre-claim code the canceller blocks on
    -- delivery until the backstop opens the gate, which the late flag records.
    finishedRef <- newIORef False
    backstopRef <- newIORef False
    gateVar <- newEmptyMVar
    _ <- forkIO (threadDelay 5000000 >> do
      f <- readIORef finishedRef
      if f then pure () else writeIORef backstopRef True >> putMVar gateVar ())
    let loserScope :: Scope Void ()
        loserScope = do
          _ <- acquire (pure () :: Fx () Void ())
          _ <- registerRelease ((runTotalIO $ \_ -> do
            takeMVar gateVar
            writeIORef finishedRef True) :: Fx () Void ())
          pure ()
        loser :: Fx () Void ()
        loser = scoping loserScope (pure ())
        winner :: Fx () Void ()
        winner = runTotalIO (\_ -> threadDelay 200000)
        body :: Fx () Void ()
        body = concurrently $ \lift -> lift winner <|> lift loser
    resVar <- newEmptyMVar
    _ <- forkIO $ (try (runFx body) :: IO (Either FxException ())) >>= putMVar resVar
    res <- takeMVar resVar
    case res of
      Left exc -> expectationFailure ("run failed: " ++ show exc)
      Right () -> return ()
    late <- readIORef backstopRef
    late `shouldBe` False
    putMVar gateVar ()
    finished <- pollUntil 2000000 (readIORef finishedRef)
    finished `shouldBe` True

  it "a kill to a canceler is delivered while its target is uncancellable" do
    -- cancel held uninterruptibleMask_ across the claim and the kill, so a
    -- kill to the canceler was deferred until the target accepted the kill.
    -- The target here is parked in uninterruptibleMask_ (takeMVar gate); the
    -- test's kill to the worker must still be delivered. The cancel returns
    -- (a private deliverer owns the kill), and opening the gate still runs the
    -- child's release, so cleanup is not traded away for promptness.
    gateVar <- newEmptyMVar
    enteredVar <- newEmptyMVar
    cancelSoonVar <- newEmptyMVar
    startCancelVar <- newEmptyMVar
    workerTidVar <- newEmptyMVar
    cancelReturnedRef <- newIORef False
    releasedRef <- newIORef False
    resVar <- newEmptyMVar
    let childScope :: InternalScope.Scope Void ()
        childScope = do
          _ <- InternalScope.acquire (pure () :: Internal.Fx () Void ())
          _ <- InternalScope.registerRelease ((Internal.runTotalIO $ \_ -> writeIORef releasedRef True) :: Internal.Fx () Void ())
          pure ()
        child :: Internal.Fx () Void ()
        child =
          InternalScope.scoping childScope (Internal.runTotalIO $ \_ -> do
            putMVar enteredVar ()
            uninterruptibleMask_ (takeMVar gateVar))
        body :: Internal.Fx () Void ()
        body = do
          Internal.runTotalIO $ \_ -> myThreadId >>= putMVar workerTidVar
          fut <- async child
          Internal.runTotalIO $ \_ -> putMVar cancelSoonVar ()
          Internal.runTotalIO $ \_ -> takeMVar startCancelVar
          cancel fut
          Internal.runTotalIO $ \_ -> writeIORef cancelReturnedRef True
    _ <- forkIO ((try (Internal.runFxInIO body) :: IO (Either SomeException ())) >>= putMVar resVar)
    workerTid <- takeMVar workerTidVar
    takeMVar enteredVar
    takeMVar cancelSoonVar
    putMVar startCancelVar ()
    -- The worker's cancel is the next action; let it reach the delivery.
    threadDelay 100000
    killed <- timeout 2000000 (killThread workerTid)
    killed `shouldBe` Just ()
    returned <- readIORef cancelReturnedRef
    returned `shouldBe` True
    -- The target is still parked; the deliverer owns the kill. Opening the
    -- gate delivers it and runs the child's release.
    putMVar gateVar ()
    released <- pollUntil 2000000 (readIORef releasedRef)
    released `shouldBe` True
    r <- timeout 5000000 (takeMVar resVar)
    case r of
      Just (Left (_ :: SomeException)) -> pure ()
      Just (Right ()) -> pure ()
      Nothing -> expectationFailure "run did not return"

  it "foreign ThreadKilled to a child surfaces as async" do
    -- A ThreadKilled that no sweep or cancel claimed is not teardown: the
    -- run fails with the async reason instead of the crashed-future bug.
    childTidVar <- newEmptyMVar
    let child :: Fx () SomeException ()
        child = do
          runTotalIO (\_ -> myThreadId >>= putMVar childTidVar)
          runTotalIO (\_ -> threadDelay 5000000)
        body :: Fx () Void ()
        body = void $ bindM2 (\_ _ -> pure ()) (absorbErr (const ()) child) (runTotalIO (\_ -> threadDelay 300000))
    resVar <- newEmptyMVar
    _ <- forkIO $ (try (runFx body) :: IO (Either FxException ())) >>= putMVar resVar
    childTid <- takeMVar childTidVar
    threadDelay 100000
    throwTo childTid ThreadKilled
    res <- takeMVar resVar
    case res of
      Left (FxException _ (AsyncFxExceptionReason _) _) -> return ()
      Left exc -> expectationFailure ("Wrong reason: " ++ show exc)
      Right () -> expectationFailure "foreign kill was swallowed"

  it "pure loop child does not block abandonment" do
    -- A child running pure Fx with no lifts stays killable: the reset mask
    -- lets the sweep deliver its kill, so the abandoned run ends within the
    -- bound. On the pre-reset code the sweep's kill never lands and the run
    -- hangs, which the timeout reports. The loop must allocate: GHC only
    -- polls async exceptions at allocation points, so a truly
    -- allocation-free loop (e.g. 'forever (pure ())') stays unkillable even
    -- with the reset, and no killable test could be written for it.
    resVar <- newEmptyMVar
    let loop :: Fx () Void ()
        loop = go (0 :: Integer)
          where go !n = go (n + 1)
        body :: Fx () Void ()
        body = void $ bindM2 (\_ _ -> pure ()) loop (runTotalIO (\_ -> threadDelay 10000000))
    runner <- forkIO ((try (runFx body) :: IO (Either SomeException ())) >>= putMVar resVar)
    threadDelay 100000
    killThread runner
    res <- timeout 5000000 (takeMVar resVar)
    case res of
      Just (Left (_ :: SomeException)) -> return ()
      Just (Right _) -> expectationFailure "run returned instead of throwing"
      Nothing -> expectationFailure "run did not end: pure loop blocked abandonment"

  it "fork during teardown does not outlive the run" do
    -- A survivor that leaves cleanup after the sweep's final pass tries to
    -- fork: with the closing flag the fork fails into teardown and no child
    -- is born, so ticks quiesce. (A fork attempted from inside cleanup
    -- instead runs inline; see the fan-out test below.)
    -- Without the flag the children tick detached.
    -- (In-flight forks need no ticks test: the childReady gate parks them
    -- until registration, so a missed snapshot only parks them and they die
    -- silently instead of ticking either way.)
    ticksRef <- newIORef (0 :: Int)
    startedRef <- newIORef False
    releasedRef <- newIORef False
    gateVar <- newEmptyMVar
    let survivorScope :: Scope Void ()
        survivorScope = do
          _ <- acquire (pure () :: Fx () Void ())
          _ <- registerRelease ((runTotalIO $ \_ -> do
            writeIORef startedRef True
            takeMVar gateVar
            writeIORef releasedRef True) :: Fx () Void ())
          pure ()
        tickKid :: Fx () Void ()
        tickKid = runTotalIO $ \_ -> forever (threadDelay 10000 >> modifyIORef' ticksRef (+ 1))
        spawnAll :: [Fx () Void ()] -> Fx () Void ()
        spawnAll [] = pure ()
        spawnAll (kid : kids) = void $ bindM2 (\_ _ -> pure ()) kid (spawnAll kids)
        survivor :: Fx () Void ()
        survivor = scoping survivorScope (pure ()) >> spawnAll (replicate 16 tickKid)
        body :: Fx () Void ()
        body = void $ bindM2 (\_ _ -> pure ()) survivor (runTotalIO (\_ -> threadDelay 10000000))
    resVar <- newEmptyMVar
    runner <- forkIO ((try (runFx body) :: IO (Either SomeException ())) >>= putMVar resVar)
    started <- pollUntil 2000000 (readIORef startedRef)
    started `shouldBe` True
    killThread runner
    -- Let the sweep finish while the survivor is still gated, so the fork
    -- loop provably runs after teardown rather than during it.
    threadDelay 300000
    putMVar gateVar ()
    t1 <- readIORef ticksRef
    threadDelay 300000
    t2 <- readIORef ticksRef
    t2 `shouldBe` t1
    released <- pollUntil 2000000 (readIORef releasedRef)
    released `shouldBe` True

  it "abandon joins releases" do
    -- Abandoning does not return until an in-flight release has run to
    -- completion: finished is already true the moment the abandoned run
    -- throws, with no polling. Before the joining loop the waiter returned
    -- while the release was still gated.
    startedRef <- newIORef False
    finishedRef <- newIORef False
    gateVar <- newEmptyMVar
    let scope :: Scope Void ()
        scope = do
          _ <- acquire (pure () :: Fx () Void ())
          _ <- registerRelease ((runTotalIO $ \_ -> do
            writeIORef startedRef True
            takeMVar gateVar
            writeIORef finishedRef True) :: Fx () Void ())
          pure ()
        body :: Fx () Void ()
        body = scoping scope (pure ())
    resVar <- newEmptyMVar
    runner <- forkIO ((try (runFx body) :: IO (Either SomeException ())) >>= putMVar resVar)
    started <- pollUntil 2000000 (readIORef startedRef)
    started `shouldBe` True
    killThread runner
    _ <- forkIO (threadDelay 500000 >> putMVar gateVar ())
    res <- takeMVar resVar
    case res of
      Left (_ :: SomeException) -> return ()
      Right _ -> expectationFailure "run returned instead of throwing"
    finished <- readIORef finishedRef
    finished `shouldBe` True

  it "abandon reaps other victims while one is uncancellable" do
    -- The sweep used to claim all victims and then deliver kills one by one.
    -- A victim parked in uninterruptibleMask_ blocked every later victim's
    -- kill, so their releases never ran. Each victim now gets a private
    -- deliverer; the uncancellable one delays only its own reaping.
    secondGate <- newEmptyMVar
    secondEntered <- newEmptyMVar
    firstReleasedRef <- newIORef False
    secondReleasedRef <- newIORef False
    resVar <- newEmptyMVar
    let firstScope :: Scope Void ()
        firstScope = do
          _ <- acquire (pure () :: Fx () Void ())
          _ <- registerRelease ((runTotalIO $ \_ -> writeIORef firstReleasedRef True) :: Fx () Void ())
          pure ()
        secondScope :: Scope Void ()
        secondScope = do
          _ <- acquire (pure () :: Fx () Void ())
          _ <- registerRelease ((runTotalIO $ \_ -> writeIORef secondReleasedRef True) :: Fx () Void ())
          pure ()
        -- bindM2 runs its right arm on the worker, which is the oldest
        -- victim. Put the uncancellable one there so the sweep reaches the
        -- cancellable child second, and the worker's gate blocks the old
        -- sequential delivery before the child is ever killed.
        first :: Fx () Void ()
        first = scoping firstScope (runTotalIO $ \_ -> threadDelay 10000000)
        second :: Fx () Void ()
        second =
          scoping secondScope (runTotalIO $ \_ -> do
            putMVar secondEntered ()
            uninterruptibleMask_ (takeMVar secondGate))
        body :: Fx () Void ()
        body = void $ bindM2 (\_ _ -> pure ()) first second
    runner <- forkIO ((try (runFx body) :: IO (Either SomeException ())) >>= putMVar resVar)
    takeMVar secondEntered
    -- Let the sweep claim both in one pass: the worker is older than the child.
    threadDelay 100000
    killThread runner
    firstReleased <- pollUntil 2000000 (readIORef firstReleasedRef)
    firstReleased `shouldBe` True
    secondReleasedBefore <- readIORef secondReleasedRef
    secondReleasedBefore `shouldBe` False
    putMVar secondGate ()
    secondReleased <- pollUntil 2000000 (readIORef secondReleasedRef)
    secondReleased `shouldBe` True
    res <- timeout 5000000 (takeMVar resVar)
    case res of
      Just (Left (_ :: SomeException)) -> pure ()
      Just (Right ()) -> expectationFailure "run returned instead of throwing"
      Nothing -> expectationFailure "run did not return"

  it "a release that fans out during teardown still completes" do
    -- A release that runs concurrent work while the run is being abandoned
    -- used to die: the fan-out fork hit the closing flag and the refusal
    -- threw ThreadKilled into the release, skipping everything after it.
    -- A cleanup-phase fork now runs inline instead, so the release runs to
    -- completion and nothing outlives the run.
    startedVar <- newEmptyMVar
    gateVar <- newEmptyMVar
    finishedRef <- newIORef False
    let scope :: Scope Void ()
        scope = do
          _ <- acquire (pure () :: Fx () Void ())
          _ <- registerRelease (do
            runTotalIO $ \_ -> do
              putMVar startedVar ()
              takeMVar gateVar
            void $ bindM2 (\_ _ -> pure ()) (pure ()) (pure ())
            runTotalIO $ \_ -> writeIORef finishedRef True)
          pure ()
        body :: Fx () Void ()
        body = scoping scope (pure ())
    resVar <- newEmptyMVar
    runner <- forkIO ((try (runFx body) :: IO (Either SomeException ())) >>= putMVar resVar)
    takeMVar startedVar
    killThread runner
    -- Let the sweep run its first pass (which sets closing) while the
    -- release is still gated, so the fan-out provably runs during teardown.
    threadDelay 100000
    putMVar gateVar ()
    res <- timeout 5000000 (takeMVar resVar)
    case res of
      Nothing -> expectationFailure "run hung: release never completed"
      Just (Left (_ :: SomeException)) -> return ()
      Just (Right _) -> expectationFailure "run returned instead of throwing"
    finished <- pollUntil 2000000 (readIORef finishedRef)
    finished `shouldBe` True

  it "runFx entered under an outer mask still kills pure looping children" do
    -- Worker and child masks reset to fully unmasked after the ready gate,
    -- independent of the caller's masking state. A pure allocating loop is
    -- therefore killable on allocation safe-points even when the run itself
    -- was entered masked. (Truly allocation-free loops remain unkillable by
    -- GHC design; the loop below allocates.)
    resVar <- newEmptyMVar
    let loop :: Fx () Void ()
        loop = let go !n = go (n + (1 :: Integer)) in go 0
        body :: Fx () Void ()
        body = void $ bindM2 (\_ _ -> pure ()) loop (runTotalIO (\_ -> threadDelay 10000000))
        runMasked = mask_ ((try (runFx body) :: IO (Either SomeException ())) >>= putMVar resVar)
    runner <- forkIO runMasked
    threadDelay 100000
    killThread runner
    res <- timeout 5000000 (takeMVar resVar)
    case res of
      Nothing -> expectationFailure "run hung: masked entry left the child unkillable"
      Just (Left (_ :: SomeException)) -> return ()
      Just (Right _) -> expectationFailure "run returned instead of throwing"

  it "A thread that leaves cleanup during the sweep is killed and releases its outer resource" do
    -- The sweep re-scans while new threads become claimable, so a child that
    -- exits cleanup mid-sweep is caught in a later pass and its outer release
    -- runs before the abandoned run returns.
    outerReleasedRef <- newIORef False
    ticksRef <- newIORef (0 :: Int)
    inCleanupVar <- newEmptyMVar
    releaseGate <- newEmptyMVar
    workerTidVar <- newEmptyMVar
    resVar <- newEmptyMVar
    let outerScope :: Scope Void ()
        outerScope = do
          _ <- acquire (pure () :: Fx () Void ())
          _ <- registerRelease (runTotalIO (\_ -> writeIORef outerReleasedRef True) :: Fx () Void ())
          pure ()
        innerScope :: Scope Void ()
        innerScope = do
          _ <- acquire (pure () :: Fx () Void ())
          _ <- registerRelease
            ( runTotalIO
                ( \_ -> do
                    putMVar inCleanupVar ()
                    takeMVar releaseGate
                ) ::
                Fx () Void ()
            )
          pure ()
        -- Holds the sweep open so the child can leave cleanup mid-sweep.
        sibling :: Fx () Void ()
        sibling = runTotalIO $ \_ -> uninterruptibleMask_ (threadDelay 500000)
        child :: Fx () Void ()
        child =
          scoping outerScope $ do
            scoping innerScope (pure ())
            runTotalIO $ \_ -> forever (threadDelay 10000 >> modifyIORef' ticksRef (+ 1))
        body :: Fx () Void ()
        body = do
          runTotalIO $ \_ -> myThreadId >>= putMVar workerTidVar
          void $ concurrently $ \lift -> lift sibling <|> lift child
    _ <- forkIO $ (try (runFx body) :: IO (Either SomeException ())) >>= putMVar resVar
    workerTid <- takeMVar workerTidVar
    takeMVar inCleanupVar
    throwTo workerTid (ReviewAsyncException "sweep")
    -- The snapshot is taken before the sibling's blocked kill returns.
    threadDelay 100000
    putMVar releaseGate ()
    res <- takeMVar resVar
    case res of
      Left _ -> return ()
      Right _ -> expectationFailure "run survived"
    -- The child left cleanup mid-sweep, was caught by a later pass, and its
    -- outer release ran instead of leaking.
    released <- pollUntil 2000000 (readIORef outerReleasedRef)
    released `shouldBe` True
    t1 <- readIORef ticksRef
    threadDelay 300000
    t2 <- readIORef ticksRef
    t2 `shouldBe` t1

  it "stress: a kill during a fork does not wedge the run" do
    -- `starting` is the abandon barrier. A kill that lands between announcing
    -- an intent and recording the child used to leave it non-zero, so every
    -- later abandon of the run waited forever. The worker forks continuously
    -- and is killed as soon as it publishes its thread id.
    let workerBody tidVar = do
          runTotalIO $ \_ -> myThreadId >>= putMVar tidVar
          forever $ void $ bindM2 (\_ _ -> pure ()) (pure ()) (pure ())
        go 0 = pure ()
        go n = do
          tidVar <- newEmptyMVar
          resVar <- newEmptyMVar
          _ <- forkIO $ (try (runFx (workerBody tidVar)) :: IO (Either SomeException ())) >>= putMVar resVar
          tid <- takeMVar tidVar
          killThread tid
          r <- timeout 1000000 (takeMVar resVar)
          case r of
            Nothing -> expectationFailure ("trial " ++ show n ++ " hung")
            Just _ -> go (n - 1)
    go (2000 :: Int)

  it "stress: a kill during a cancel does not wedge the run" do
    -- `cancel` commits the claim before it delivers the kill. A kill between
    -- those steps used to leave the target claimed but never killed, and the
    -- sweep waited on it forever. The fast racer completes at 10ms, so the
    -- killer sweeps delays around that point to hit the cancel window. This
    -- is a bounded stress probe, not a deterministic schedule.
    let loser = runTotalIO (\_ -> let go !n = go (n + 1) in go (0 :: Integer))
        winner = runTotalIO (\_ -> threadDelay 10000)
        body tidVar = do
          runTotalIO $ \_ -> myThreadId >>= putMVar tidVar
          void $ concurrently $ \lift -> lift winner <|> lift loser
        trial d = do
          tidVar <- newEmptyMVar
          resVar <- newEmptyMVar
          _ <- forkIO $ (try (runFx (body tidVar)) :: IO (Either SomeException ())) >>= putMVar resVar
          tid <- takeMVar tidVar
          _ <- forkIO (threadDelay d >> killThread tid)
          r <- timeout 1000000 (takeMVar resVar)
          case r of
            Nothing -> expectationFailure ("hung at delay " ++ show d)
            Just _ -> pure ()
    mapM_ trial [10000 .. 10600]

  -- Unit tests for the RunState protocol. These run against test-local
  -- copies of the Fx.* modules (see the test suite's hs-source-dirs), so
  -- they use fabricated registries and never touch a live run. No public
  -- API change is needed to pin the transitions.
  it "unit: fork intent announces and resolves" do
    runState <- newTVarIO (Internal.RunState Map.empty 0 False False)
    intent <- atomically (Internal.registerIntent runState)
    intent `shouldBe` Internal.Starting
    s1 <- Internal.starting <$> readTVarIO runState
    s1 `shouldBe` 1
    tid <- myThreadId
    atomically (Internal.registerThread runState tid)
    s2 <- Internal.starting <$> readTVarIO runState
    s2 `shouldBe` 0

  it "unit: claimed cleanup exit prefers deferred over honoured kill" do
    let deferred :: Maybe SomeException
        deferred = Just (toException UserInterrupt)
        boom :: SomeException
        boom = toException (ErrorCall "boom")
        checkThreadKilled r = case r of
          Left exc -> case fromException exc of
            Just ThreadKilled -> pure ()
            _ -> expectationFailure ("expected ThreadKilled, got " ++ show exc)
          Right _ -> expectationFailure "expected ThreadKilled"
        checkDeferred r = case r of
          Left exc -> case fromException exc of
            Just UserInterrupt -> pure ()
            _ -> expectationFailure ("expected the deferred kill, got " ++ show exc)
          Right _ -> expectationFailure "expected the deferred kill"
        checkBoom r = case r of
          Left exc -> case fromException exc of
            Just (ErrorCall msg) -> msg `shouldBe` "boom"
            _ -> expectationFailure ("expected the action error, got " ++ show exc)
          Right _ -> expectationFailure "expected the action error"
    -- Honoured: deferred wins, else the kill, regardless of the outcome.
    checkDeferred (decideClaimedExit True deferred (Right ()))
    checkDeferred (decideClaimedExit True deferred (Left boom))
    checkThreadKilled (decideClaimedExit True Nothing (Right ()))
    checkThreadKilled (decideClaimedExit True Nothing (Left boom))
    -- Unhonoured: the action outcome stands, except a quiet exit still ends
    -- the claimed thread.
    checkBoom (decideClaimedExit False Nothing (Left boom))
    checkBoom (decideClaimedExit False deferred (Left boom))
    checkDeferred (decideClaimedExit False deferred (Right ()))
    checkThreadKilled (decideClaimedExit False Nothing (Right ()))

  it "unit: sweep sets closing on every non-empty pass" do
    self <- myThreadId
    -- Idle pass: everyone in cleanup, nothing to claim. Closing is still
    -- set, so a body-phase fork from here on fails into teardown instead
    -- of being born for the next pass to reap.
    idleState <- newTVarIO (Internal.RunState Map.empty 0 False False)
    helper <- forkIO (pure ())
    atomically $ do
      _ <- Internal.registerIntent idleState
      Internal.registerThread idleState self
      void (Internal.enterCleanup idleState self)
      _ <- Internal.registerIntent idleState
      Internal.registerThread idleState helper
      void (Internal.enterCleanup idleState helper)
    step <- atomically (Internal.claimForSweep idleState self)
    step `shouldBe` Internal.SweepIdle
    Internal.closing <$> readTVarIO idleState `shouldReturn` True
    -- Empty registry: nothing to do, flag untouched.
    emptyState <- newTVarIO (Internal.RunState Map.empty 0 False False)
    step2 <- atomically (Internal.claimForSweep emptyState self)
    step2 `shouldBe` Internal.SweepEmpty
    Internal.closing <$> readTVarIO emptyState `shouldReturn` False

  it "unit: sweep waits for in-flight forks before snapshotting" do
    self <- myThreadId
    runState <- newTVarIO (Internal.RunState Map.empty 0 False False)
    intent <- atomically (Internal.registerIntent runState)
    intent `shouldBe` Internal.Starting
    -- The intent is never resolved, so the sweep keeps retrying instead of
    -- snapshotting past it.
    r <- timeout 100000 (atomically (Internal.claimForSweep runState self))
    r `shouldBe` Nothing

  it "unit: sweep claims oldest-first, never itself" do
    self <- myThreadId
    runState <- newTVarIO (Internal.RunState Map.empty 0 False False)
    older <- forkIO (pure ())
    newer <- forkIO (pure ())
    atomically $ do
      _ <- Internal.registerIntent runState
      _ <- Internal.registerIntent runState
      Internal.registerThread runState older
      Internal.registerThread runState newer
    step <- atomically (Internal.claimForSweep runState self)
    step `shouldBe` Internal.SweepPass [older, newer]

  it "unit: idle sweep waits until the registry changes" do
    self <- myThreadId
    runState <- newTVarIO (Internal.RunState Map.empty 0 False False)
    atomically $ do
      _ <- Internal.registerIntent runState
      Internal.registerThread runState self
    snap <- atomically (Internal.snapshotRunState runState)
    -- Nothing changed, so the wait keeps blocking.
    r <- timeout 100000 (atomically (Internal.waitForChange runState snap))
    r `shouldBe` Nothing
    -- A phase change wakes it: entering cleanup alters the live map.
    _ <- forkIO (threadDelay 50000 >> atomically (void (Internal.enterCleanup runState self)))
    r2 <- timeout 1000000 (atomically (Internal.waitForChange runState snap))
    r2 `shouldBe` Just ()

  it "unit: absorb recheck only accepts the claimed kill" do
    self <- myThreadId
    runState <- newTVarIO (Internal.RunState Map.empty 0 False False)
    helper <- forkIO (forever (threadDelay 1000000))
    helper2 <- forkIO (forever (threadDelay 1000000))
    atomically $ do
      void (Internal.registerIntent runState)
      Internal.registerThread runState helper
      void (Internal.claimForCancel runState helper)
      void (Internal.registerIntent runState)
      Internal.registerThread runState helper2
      void (Internal.claimForCancel runState helper2)
    let foreignKill = toException ThreadKilled
        customAsync = toException UserInterrupt
    -- Claimed but never delivered: the foreign kill is rethrown.
    r1 <- try (Internal.recheckAbsorb runState helper foreignKill) :: IO (Either SomeException ())
    case r1 of
      Left exc -> case fromException exc of
        Just ThreadKilled -> pure ()
        _ -> expectationFailure ("expected the foreign kill back, got " ++ show exc)
      Right _ -> expectationFailure "expected rethrow of unclaimed kill"
    -- Delivered: the claimed kill stands in for the swallowed one.
    Internal.deliverClaim runState helper
    r2 <- try (Internal.recheckAbsorb runState helper foreignKill) :: IO (Either SomeException ())
    case r2 of
      Right _ -> pure ()
      Left exc -> expectationFailure ("expected absorb, got " ++ show exc)
    -- A custom async is never mistaken for the claimed kill.
    r3 <- try (Internal.recheckAbsorb runState self customAsync) :: IO (Either SomeException ())
    case r3 of
      Left exc -> case fromException exc of
        Just UserInterrupt -> pure ()
        _ -> expectationFailure ("expected the custom async, got " ++ show exc)
      Right _ -> expectationFailure "expected rethrow of custom async"
    killThread helper2

  it "unit: drained kills are skipped, other exceptions stashed first-wins" do
    let customA = toException UserInterrupt
        customB = toException (ErrorCall "second")
        checkSkipped r = case r of
          Nothing -> pure ()
          Just exc -> expectationFailure ("expected skip, got " ++ show exc)
        checkUserInterrupt r = case r of
          Just exc -> case fromException exc of
            Just UserInterrupt -> pure ()
            _ -> expectationFailure ("expected UserInterrupt, got " ++ show exc)
          Nothing -> expectationFailure "expected a stashed exception"
        checkSecond r = case r of
          Just exc -> case fromException exc of
            Just (ErrorCall msg) -> msg `shouldBe` "second"
            _ -> expectationFailure ("expected ErrorCall, got " ++ show exc)
          Nothing -> expectationFailure "expected a stashed exception"
    -- A queued ThreadKilled was already accounted for: skipped.
    checkSkipped (stashDrained Nothing (toException ThreadKilled))
    -- Skipping never drops an existing stash.
    checkUserInterrupt (stashDrained (Just customA) (toException ThreadKilled))
    -- Anything else is kept, first one wins.
    checkUserInterrupt (stashDrained Nothing customA)
    checkUserInterrupt (stashDrained (Just customA) customB)
    checkSecond (stashDrained Nothing customB)

  it "unit: deliverClaim marks delivery exactly once, never inserts" do
    runState <- newTVarIO (Internal.RunState Map.empty 0 False False)
    helper <- forkIO (forever (threadDelay 1000000))
    atomically $ do
      void (Internal.registerIntent runState)
      Internal.registerThread runState helper
    action <- atomically (Internal.claimForCancel runState helper)
    action `shouldBe` Internal.CancelNow
    Internal.deliverClaim runState helper
    st1 <- atomically (Internal.claimStateOf runState helper)
    st1 `shouldBe` Just Internal.Delivered
    -- Unknown target: kill is a no-op and nothing is recorded.
    dead <- forkIO (pure ())
    threadDelay 100000
    Internal.deliverClaim runState dead
    st2 <- atomically (Internal.claimStateOf runState dead)
    st2 `shouldBe` Nothing
    -- Re-delivery is idempotent.
    Internal.deliverClaim runState helper
    st3 <- atomically (Internal.claimStateOf runState helper)
    st3 `shouldBe` Just Internal.Delivered

  it "unit: registerIntent refuses during teardown and after close" do
    openState <- newTVarIO (Internal.RunState Map.empty 0 False False)
    intent <- atomically (Internal.registerIntent openState)
    intent `shouldBe` Internal.Starting
    closingState <- newTVarIO (Internal.RunState Map.empty 0 True False)
    intent2 <- atomically (Internal.registerIntent closingState)
    intent2 `shouldBe` Internal.RunClosing
    closedState <- newTVarIO (Internal.RunState Map.empty 0 False True)
    intent3 <- atomically (Internal.registerIntent closedState)
    intent3 `shouldBe` Internal.RunClosed

  it "unit: cancel routes through the claim protocol" do
    self <- myThreadId
    runState <- newTVarIO (Internal.RunState Map.empty 0 False False)
    helper <- forkIO (forever (threadDelay 1000000))
    deferred <- forkIO (forever (threadDelay 1000000))
    atomically $ do
      void (Internal.registerIntent runState)
      Internal.registerThread runState helper
      void (Internal.registerIntent runState)
      Internal.registerThread runState self
      void (Internal.registerIntent runState)
      Internal.registerThread runState deferred
    -- Body-phase target: kill now.
    a1 <- atomically (Internal.claimForCancel runState helper)
    a1 `shouldBe` Internal.CancelNow
    -- Already claimed: hands off to the sweep that claimed it.
    a2 <- atomically (Internal.claimForCancel runState helper)
    a2 `shouldBe` Internal.CancelHandled
    -- In-cleanup target: defer to the outermost cleanup exit.
    void (atomically (Internal.enterCleanup runState deferred))
    a3 <- atomically (Internal.claimForCancel runState deferred)
    a3 `shouldBe` Internal.CancelDeferred
    killThread helper
    killThread deferred
    -- Missing target: gone.
    gone <- forkIO (pure ())
    threadDelay 100000
    a4 <- atomically (Internal.claimForCancel runState gone)
    a4 `shouldBe` Internal.CancelGone

  it "unit: unclaimClaim reopens a claim the deliverer never took" do
    runState <- newTVarIO (Internal.RunState Map.empty 0 False False)
    helper <- forkIO (forever (threadDelay 1000000))
    atomically $ do
      void (Internal.registerIntent runState)
      Internal.registerThread runState helper
    a <- atomically (Internal.claimForCancel runState helper)
    a `shouldBe` Internal.CancelNow
    atomically (Internal.unclaimClaim runState helper)
    st <- atomically (Internal.claimStateOf runState helper)
    st `shouldBe` Just Internal.Unclaimed
    -- A delivered claim is never reopened.
    Internal.deliverClaim runState helper
    atomically (Internal.unclaimClaim runState helper)
    st2 <- atomically (Internal.claimStateOf runState helper)
    st2 `shouldBe` Just Internal.Delivered

  it "unit: absorb waits for Delivered, so a rolled-back claim hangs" do
    -- The mask+rollback alternative unclaims a target when the canceler is
    -- killed. If the target already absorbed the claimed kill, its absorb
    -- waits for Delivered; Unclaimed never satisfies it, so the release
    -- hangs. The private deliverer's mark is what makes the guarantee hold.
    self <- myThreadId
    runState <- newTVarIO (Internal.RunState Map.empty 0 False False)
    atomically $ do
      void (Internal.registerIntent runState)
      Internal.registerThread runState self
    claimed <- atomically (Internal.claimForCancel runState self)
    claimed `shouldBe` Internal.CancelNow
    atomically (Internal.unclaimClaim runState self)
    -- absorbClaim alone can catch the delivered kill before the deliverer
    -- records Delivered; the production path retries via
    -- absorbClaimDeferring, so the test retries too.
    let absorbLoop = do
          outcome <- try (Internal.absorbClaim id runState) :: IO (Either SomeException ())
          case outcome of
            Right () -> pure ()
            Left exc -> case fromException exc of
              -- Only the claimed-kill race (absorb caught the kill before
              -- the deliverer marked Delivered) retries. The timeout's own
              -- exception must propagate, or the loop never ends.
              Just ThreadKilled -> absorbLoop
              _ -> throwIO exc
    rolledBack <- timeout 100000 absorbLoop
    rolledBack `shouldBe` Nothing
    -- Delivered, as the private deliverer records it, satisfies the wait.
    Internal.forkDeliver "test-deliver" runState self
    delivered <- timeout 1000000 absorbLoop
    delivered `shouldBe` Just ()

  it "unit: cleanup enter and exit track depth and deferral" do
    self <- myThreadId
    runState <- newTVarIO (Internal.RunState Map.empty 0 False False)
    atomically $ do
      void (Internal.registerIntent runState)
      Internal.registerThread runState self
    -- Unclaimed entry: no absorb needed.
    c1 <- atomically (Internal.enterCleanup runState self)
    c1 `shouldBe` False
    -- Outermost exit with nothing pending: no honour.
    h1 <- atomically (Internal.exitCleanup runState self)
    h1 `shouldBe` False
    -- In-cleanup cancel defers to the outermost exit and marks delivery.
    atomically $ do
      void (Internal.enterCleanup runState self)
      void (Internal.claimForCancel runState self)
    h2 <- atomically (Internal.exitCleanup runState self)
    h2 `shouldBe` True
    st <- atomically (Internal.claimStateOf runState self)
    st `shouldBe` Just Internal.Delivered

  -- Async refusal paths, driven through a fabricated environment so the
  -- registry is fully controlled and no real run is involved.
  it "unit: async on a closed run fails loudly" do
    runState <- newTVarIO (Internal.RunState Map.empty 0 False True)
    let env = Internal.FxEnv id id (\_ _ _ -> pure ()) runState ()
        prog = let Internal.Fx m = async (pure () :: Internal.Fx () Void ()) in m
    res <- try (runExceptT (runReaderT prog env)) :: IO (Either SomeException (Either Void (Future Void ())))
    case res of
      Left exc -> case fromException exc of
        Just (ErrorCall msg) -> msg `shouldBe` "fx: run closed"
        _ -> expectationFailure ("expected ErrorCall, got " ++ show exc)
      Right _ -> expectationFailure "expected a loud failure, got a future"

  it "unit: async during teardown throws for bodies, inlines for cleanup" do
    runState <- newTVarIO (Internal.RunState Map.empty 0 True False)
    self <- myThreadId
    let env = Internal.FxEnv id id (\_ _ _ -> pure ()) runState ()
        runAsync :: Internal.Fx () Void (Future Void res) -> IO (Either SomeException (Either Void (Future Void res)))
        runAsync act = try (runExceptT (runReaderT (let Internal.Fx m = act in m) env))
    -- Body-phase fork: fail into teardown.
    r1 <- runAsync (async (pure () :: Internal.Fx () Void ())) :: IO (Either SomeException (Either Void (Future Void ())))
    case r1 of
      Left exc -> case fromException exc of
        Just ThreadKilled -> pure ()
        _ -> expectationFailure ("expected ThreadKilled, got " ++ show exc)
      Right _ -> expectationFailure "expected refusal, got a future"
    -- Cleanup-phase fork: runs inline and completes.
    atomically $ do
      void (Internal.registerIntent runState)
      Internal.registerThread runState self
      void (Internal.enterCleanup runState self)
    r2 <- runAsync (async (pure 42 :: Internal.Fx () Void Int)) :: IO (Either SomeException (Either Void (Future Void Int)))
    case r2 of
      Left exc -> expectationFailure ("inline threw: " ++ show exc)
      Right (Left _) -> expectationFailure "inline failed with a typed error"
      Right (Right fut) -> do
        r3 <- runExceptT (runReaderT (let Internal.Fx m = await fut in m) env) :: IO (Either Void Int)
        r3 `shouldBe` Right (42 :: Int)

data ReviewAsyncException = ReviewAsyncException String
  deriving stock (Show, Typeable)

instance Exception ReviewAsyncException where
  toException = asyncExceptionToException
  fromException = asyncExceptionFromException

-- the README example

data Connection = Connection

data User = User String
  deriving stock (Eq, Show)

data Env = Env {dbConn :: Connection, apiKey :: String}

data Err = ApiError String | DbError SomeException | IOError SomeException
  deriving stock Show

connectDb :: String -> Fx () Err Connection
connectDb _ = pure Connection

closeDb :: Fx Connection Err ()
closeDb = pure ()

readApiKey :: FilePath -> Fx () Err String
readApiKey _ = pure "key"

queryUser :: Connection -> Int -> IO User
queryUser _ n = pure (User ("User " ++ show n))

env :: Scope Err Env
env = do
  conn <-
    releasing closeDb $
      acquire (connectDb "postgres://localhost/mydb")
  key <-
    acquire (readApiKey "config.txt")
  pure $ Env conn key

fetchUser :: Int -> Fx Env Err User
fetchUser userId =
  mapErr DbError $
    runExceptionalIO $ \dbEnv ->
      queryUser (dbConn dbEnv) userId

pollUntil :: Int -> IO Bool -> IO Bool
pollUntil micros check
  | micros <= 0 = check
  | otherwise = do
      ok <- check
      if ok
        then return True
        else threadDelay 10000 >> pollUntil (micros - 10000) check

testException :: Fx () Void a -> (FxException -> Bool) -> IO ()
testException fx validateExc = do
  res <- try @FxException $ runFx $ fx
  case res of
    Left exc ->
      if validateExc exc
        then return ()
        else expectationFailure (show exc)
    Right _ -> expectationFailure "No exception"
