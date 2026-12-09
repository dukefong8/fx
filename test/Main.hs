module Main where

import qualified Control.Concurrent.Async as A
import Control.Exception (AsyncException (..), SomeAsyncException, finally)
import Control.Monad (forever)
import qualified Control.Monad.Class.MonadTimer as Timer
import Control.Monad.IO.Class (liftIO)
import Control.Monad.IOSim (IOSim, runSimOrThrow)
import Control.Monad.Parallel (bindM2)
import Fx
import qualified Fx.Conc as InternalConc
import qualified Fx.Fx as Internal
import Fx.Future (Future, async, await, cancel)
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
    let scope :: Scope IO String ()
        scope = do
          _ <- acquire (pure () :: Fx IO () String ())
          _ <- registerRelease (runTotalIO (\_ -> writeIORef releasedRef True) :: Fx IO () String ())
          pure ()
        body :: Fx IO () String ()
        body = throwErr "boom"
    res <- runFx (exposeErr (scoping scope body) :: Fx IO () Void (Either String ()))
    res `shouldBe` Left "boom"
    released <- readIORef releasedRef
    released `shouldBe` True

  it "Scope releases on body exception" do
    releasedRef <- newIORef False
    let scope :: Scope IO Void ()
        scope = do
          _ <- acquire (pure () :: Fx IO () Void ())
          _ <- registerRelease (runTotalIO (\_ -> writeIORef releasedRef True) :: Fx IO () Void ())
          pure ()
        body :: Fx IO () Void ()
        body = runTotalIO (\_ -> error "boom")
    res <- try (runFx (scoping scope body)) :: IO (Either FxException ())
    case res of
      Left _ -> return ()
      Right _ -> expectationFailure "No exception"
    released <- readIORef releasedRef
    released `shouldBe` True

  it "Scope releases exactly once on body kill" do
    countRef <- newIORef (0 :: Int)
    let scope :: Scope IO Void ()
        scope = do
          _ <- acquire (pure () :: Fx IO () Void ())
          _ <- registerRelease (runTotalIO (\_ -> modifyIORef' countRef (+ 1)) :: Fx IO () Void ())
          pure ()
        body :: Fx IO () Void ()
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
    let first :: Scope IO String Int
        first = do
          a <- acquire (pure 1 :: Fx IO () String Int)
          _ <- registerRelease (runTotalIO (\_ -> writeIORef releasedRef True) :: Fx IO () String ())
          pure a
        failing :: Scope IO String Int
        failing = acquire (throwErr "boom" :: Fx IO () String Int)
        chained :: Scope IO String (Int, Int)
        chained = do
          a <- first
          b <- failing
          pure (a, b)
    res <- runFx (exposeErr (scoping chained (pure ())) :: Fx IO () Void (Either String ()))
    res `shouldBe` Left "boom"
    released <- readIORef releasedRef
    released `shouldBe` True

  it "Chained Scopes release the earlier resource on later throw" do
    releasedRef <- newIORef False
    let first :: Scope IO Void Int
        first = do
          a <- acquire (pure 1 :: Fx IO () Void Int)
          _ <- registerRelease (runTotalIO (\_ -> writeIORef releasedRef True) :: Fx IO () Void ())
          pure a
        throwing :: Scope IO Void Int
        throwing = acquire (runTotalIO (\_ -> error "boom") :: Fx IO () Void Int)
        chained :: Scope IO Void (Int, Int)
        chained = do
          a <- first
          b <- throwing
          pure (a, b)
    res <- try (runFx (scoping chained (pure ()) :: Fx IO () Void ())) :: IO (Either FxException ())
    case res of
      Left _ -> return ()
      Right _ -> expectationFailure "No exception"
    released <- readIORef releasedRef
    released `shouldBe` True

  it "Applicative Scopes release the earlier resource on partial failure" do
    releasedRef <- newIORef False
    let first :: Scope IO String Int
        first = do
          a <- acquire (pure 1 :: Fx IO () String Int)
          _ <- registerRelease (runTotalIO (\_ -> writeIORef releasedRef True) :: Fx IO () String ())
          pure a
        failing :: Scope IO String Int
        failing = acquire (throwErr "boom" :: Fx IO () String Int)
        chained :: Scope IO String (Int, Int)
        chained = (,) <$> first <*> failing
    res <- runFx (exposeErr (scoping chained (pure ())) :: Fx IO () Void (Either String ()))
    res `shouldBe` Left "boom"
    released <- readIORef releasedRef
    released `shouldBe` True

  it "All releases run when the first fails, keeping the first error" do
    ranARef <- newIORef False
    ranBRef <- newIORef False
    let scope :: Scope IO String ()
        scope = do
          _ <- acquire (pure () :: Fx IO () String ())
          _ <- registerRelease (do
            runTotalIO (\_ -> writeIORef ranARef True) :: Fx IO () String ()
            throwErr "errA")
          _ <- registerRelease (do
            runTotalIO (\_ -> writeIORef ranBRef True) :: Fx IO () String ()
            throwErr "errB")
          pure ()
    res <- runFx (exposeErr (scoping scope (pure ())) :: Fx IO () Void (Either String ()))
    res `shouldBe` Left "errB"
    ranA <- readIORef ranARef
    ranB <- readIORef ranBRef
    ranA `shouldBe` True
    ranB `shouldBe` True

  it "All releases run when the first throws" do
    ranRef <- newIORef False
    let scope :: Scope IO Void ()
        scope = do
          _ <- acquire (pure () :: Fx IO () Void ())
          _ <- registerRelease (runTotalIO (\_ -> writeIORef ranRef True) :: Fx IO () Void ())
          _ <- registerRelease (runTotalIO (\_ -> error "boom") :: Fx IO () Void ())
          pure ()
    res <- try (runFx (scoping scope (pure ()) :: Fx IO () Void ())) :: IO (Either FxException ())
    case res of
      Left _ -> return ()
      Right _ -> expectationFailure "No exception"
    ran <- readIORef ranRef
    ran `shouldBe` True

  it "liftIO does not swallow an async kill" do
    let action :: Fx IO () SomeException ()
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
    let action :: Fx IO () SomeException ()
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
    let scope :: Scope IO Void ()
        scope = do
          _ <- acquire (pure () :: Fx IO () Void ())
          _ <- registerRelease (runTotalIO (\_ -> writeIORef releasedRef True) :: Fx IO () Void ())
          pure ()
        spinningChild =
          runTotalIO $ \_ -> forever (threadDelay 10000 >> modifyIORef' ticksRef (+ 1))
        blockingBody = do
          runTotalIO $ \_ -> putMVar startedVar ()
          runTotalIO (\_ -> threadDelay 10000000)
        body :: Fx IO () Void ()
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

  it "Unawaited child future is canceled when the run returns" do
    ticksRef <- newIORef (0 :: Int)
    releasedRef <- newIORef False
    let scope :: InternalScope.Scope IO Void ()
        scope = do
          _ <- InternalScope.acquire (pure () :: Internal.Fx IO () Void ())
          _ <- InternalScope.registerRelease
            ( (Internal.runTotalIO $ \_ -> writeIORef releasedRef True) :: Internal.Fx IO () Void ()
            )
          pure ()
        child :: Internal.Fx IO () Void ()
        child =
          InternalScope.scoping scope $
            Internal.runTotalIO $ \_ -> forever (threadDelay 10000 >> modifyIORef' ticksRef (+ 1))
        body :: Internal.Fx IO () Void ()
        body = do
          _ <- async child
          Internal.runTotalIO $ \_ -> threadDelay 100000
    Internal.runFxIO body
    released <- pollUntil 2000000 (readIORef releasedRef)
    released `shouldBe` True
    firstSample <- readIORef ticksRef
    threadDelay 300000
    secondSample <- readIORef ticksRef
    secondSample `shouldBe` firstSample

  it "An unawaited child release may finish after the run returns" do
    releaseStartedVar <- newEmptyMVar
    gateVar <- newEmptyMVar
    finishedRef <- newIORef False
    resVar <- newEmptyMVar
    let scope :: InternalScope.Scope IO Void ()
        scope = do
          _ <- InternalScope.acquire (pure () :: Internal.Fx IO () Void ())
          _ <- InternalScope.registerRelease
            ( (Internal.runTotalIO $ \_ -> do
                 putMVar releaseStartedVar ()
                 takeMVar gateVar
                 writeIORef finishedRef True
              ) :: Internal.Fx IO () Void ()
            )
          pure ()
        child :: Internal.Fx IO () Void ()
        child = InternalScope.scoping scope (pure ())
        body :: Internal.Fx IO () Void ()
        body = do
          _ <- async child
          Internal.runTotalIO $ \_ -> takeMVar releaseStartedVar
    _ <- forkIO (try @SomeException (Internal.runFxIO body) >>= putMVar resVar)
    res <- timeout 2000000 (takeMVar resVar)
    case res of
      Just (Right ()) -> pure ()
      Just (Left exc) -> expectationFailure ("run failed: " ++ show exc)
      Nothing -> expectationFailure "run did not end"
    putMVar gateVar ()
    finished <- pollUntil 2000000 (readIORef finishedRef)
    finished `shouldBe` True

  it "A parent future cancels its child future when it finishes" do
    ticksRef <- newIORef (0 :: Int)
    releasedRef <- newIORef False
    grandchildStartedVar <- newEmptyMVar
    parentDoneVar <- newEmptyMVar
    sampleGateVar <- newEmptyMVar
    resVar <- newEmptyMVar
    let grandchildScope :: InternalScope.Scope IO Void ()
        grandchildScope = do
          _ <- InternalScope.acquire (pure () :: Internal.Fx IO () Void ())
          _ <- InternalScope.registerRelease
            ( (Internal.runTotalIO $ \_ -> writeIORef releasedRef True) :: Internal.Fx IO () Void ()
            )
          pure ()
        grandchild :: Internal.Fx IO () Void ()
        grandchild =
          InternalScope.scoping grandchildScope $
            Internal.runTotalIO $ \_ ->
              putMVar grandchildStartedVar () >>
                forever (threadDelay 10000 >> modifyIORef' ticksRef (+ 1))
        parent :: Internal.Fx IO () Void ()
        parent = do
          _ <- async grandchild
          Internal.runTotalIO $ \_ -> takeMVar grandchildStartedVar
        body :: Internal.Fx IO () Void ()
        body = do
          fut <- async parent
          await fut
          Internal.runTotalIO $ \_ -> putMVar parentDoneVar ()
          Internal.runTotalIO $ \_ -> takeMVar sampleGateVar
    _ <- forkIO (try @SomeException (Internal.runFxIO body) >>= putMVar resVar)
    takeMVar parentDoneVar
    released <- pollUntil 2000000 (readIORef releasedRef)
    released `shouldBe` True
    firstSample <- readIORef ticksRef
    threadDelay 200000
    secondSample <- readIORef ticksRef
    secondSample `shouldBe` firstSample
    putMVar sampleGateVar ()
    res <- timeout 2000000 (takeMVar resVar)
    case res of
      Just (Right ()) -> pure ()
      Just (Left exc) -> expectationFailure ("run failed: " ++ show exc)
      Nothing -> expectationFailure "run did not end"

  it "A parent's scope release sees its child futures canceled" do
    childStartedVar <- newEmptyMVar
    childStoppedRef <- newIORef False
    releaseSawStoppedRef <- newIORef False
    resVar <- newEmptyMVar
    let childScope :: InternalScope.Scope IO Void ()
        childScope = do
          _ <- InternalScope.acquire (pure () :: Internal.Fx IO () Void ())
          _ <- InternalScope.registerRelease
            ( (Internal.runTotalIO $ \_ -> writeIORef childStoppedRef True) :: Internal.Fx IO () Void ()
            )
          pure ()
        parentScope :: InternalScope.Scope IO Void ()
        parentScope = do
          _ <- InternalScope.acquire (pure () :: Internal.Fx IO () Void ())
          _ <- InternalScope.registerRelease
            ( (Internal.runTotalIO $ \_ -> readIORef childStoppedRef >>= writeIORef releaseSawStoppedRef) :: Internal.Fx IO () Void ()
            )
          pure ()
        child :: Internal.Fx IO () Void ()
        child =
          InternalScope.scoping childScope $
            Internal.runTotalIO $ \_ -> do
              putMVar childStartedVar ()
              threadDelay 10000000
        parent :: Internal.Fx IO () Void ()
        parent =
          InternalScope.scoping parentScope $ do
            _ <- async child
            Internal.runTotalIO $ \_ -> takeMVar childStartedVar
    _ <- forkIO (try @SomeException (Internal.runFxIO parent) >>= putMVar resVar)
    res <- timeout 5000000 (takeMVar resVar)
    case res of
      Just (Right ()) -> pure ()
      Just (Left exc) -> expectationFailure ("run failed: " ++ show exc)
      Nothing -> expectationFailure "run did not end"
    sawStopped <- readIORef releaseSawStoppedRef
    sawStopped `shouldBe` True

  it "An unawaited child's release chain runs in LIFO order after the run returns" do
    releaseStartedVar <- newEmptyMVar
    gateVar <- newEmptyMVar
    orderRef <- newIORef ([] :: [String])
    resVar <- newEmptyMVar
    let innerScope :: InternalScope.Scope IO Void ()
        innerScope = do
          _ <- InternalScope.acquire (pure () :: Internal.Fx IO () Void ())
          _ <- InternalScope.registerRelease
            ( (Internal.runTotalIO $ \_ -> do
                 modifyIORef' orderRef (++ ["inner-start"])
                 putMVar releaseStartedVar ()
                 takeMVar gateVar
                 modifyIORef' orderRef (++ ["inner-end"])
              ) :: Internal.Fx IO () Void ()
            )
          pure ()
        outerScope :: InternalScope.Scope IO Void ()
        outerScope = do
          _ <- InternalScope.acquire (pure () :: Internal.Fx IO () Void ())
          _ <- InternalScope.registerRelease
            ( (Internal.runTotalIO $ \_ -> modifyIORef' orderRef (++ ["outer"])) :: Internal.Fx IO () Void ()
            )
          pure ()
        child :: Internal.Fx IO () Void ()
        child = InternalScope.scoping (outerScope >> innerScope) (pure ())
        body :: Internal.Fx IO () Void ()
        body = do
          _ <- async child
          Internal.runTotalIO $ \_ -> takeMVar releaseStartedVar
    _ <- forkIO (try @SomeException (Internal.runFxIO body) >>= putMVar resVar)
    res <- timeout 2000000 (takeMVar resVar)
    case res of
      Just (Right ()) -> pure ()
      Just (Left exc) -> expectationFailure ("run failed: " ++ show exc)
      Nothing -> expectationFailure "run did not end before the release gate"
    earlyOrder <- readIORef orderRef
    earlyOrder `shouldBe` ["inner-start"]
    putMVar gateVar ()
    finished <- pollUntil 2000000 ((== ["inner-start", "inner-end", "outer"]) <$> readIORef orderRef)
    finished `shouldBe` True

  it "A parent future without a scope cancels its child's release chain without joining" do
    releaseStartedVar <- newEmptyMVar
    gateVar <- newEmptyMVar
    parentReturnedVar <- newEmptyMVar
    orderRef <- newIORef ([] :: [String])
    resVar <- newEmptyMVar
    let innerScope :: InternalScope.Scope IO Void ()
        innerScope = do
          _ <- InternalScope.acquire (pure () :: Internal.Fx IO () Void ())
          _ <- InternalScope.registerRelease
            ( (Internal.runTotalIO $ \_ -> do
                 modifyIORef' orderRef (++ ["inner-start"])
                 putMVar releaseStartedVar ()
                 takeMVar gateVar
                 modifyIORef' orderRef (++ ["inner-end"])
              ) :: Internal.Fx IO () Void ()
            )
          pure ()
        outerScope :: InternalScope.Scope IO Void ()
        outerScope = do
          _ <- InternalScope.acquire (pure () :: Internal.Fx IO () Void ())
          _ <- InternalScope.registerRelease
            ( (Internal.runTotalIO $ \_ -> modifyIORef' orderRef (++ ["outer"])) :: Internal.Fx IO () Void ()
            )
          pure ()
        grandchild :: Internal.Fx IO () Void ()
        grandchild = InternalScope.scoping (outerScope >> innerScope) (pure ())
        parent :: Internal.Fx IO () Void ()
        parent = do
          _ <- async grandchild
          Internal.runTotalIO $ \_ -> takeMVar releaseStartedVar
        body :: Internal.Fx IO () Void ()
        body = do
          fut <- async parent
          await fut
          Internal.runTotalIO $ \_ -> putMVar parentReturnedVar ()
    _ <- forkIO (try @SomeException (Internal.runFxIO body) >>= putMVar resVar)
    takeMVar parentReturnedVar
    earlyOrder <- readIORef orderRef
    earlyOrder `shouldBe` ["inner-start"]
    putMVar gateVar ()
    finished <- pollUntil 2000000 ((== ["inner-start", "inner-end", "outer"]) <$> readIORef orderRef)
    finished `shouldBe` True
    res <- timeout 2000000 (takeMVar resVar)
    case res of
      Just (Right ()) -> pure ()
      Just (Left exc) -> expectationFailure ("run failed: " ++ show exc)
      Nothing -> expectationFailure "run did not end"

  it "Awaiting a child future waits for its release chain" do
    releaseStartedVar <- newEmptyMVar
    gateVar <- newEmptyMVar
    awaitReturnedVar <- newEmptyMVar
    orderRef <- newIORef ([] :: [String])
    resVar <- newEmptyMVar
    let innerScope :: InternalScope.Scope IO Void ()
        innerScope = do
          _ <- InternalScope.acquire (pure () :: Internal.Fx IO () Void ())
          _ <- InternalScope.registerRelease
            ( (Internal.runTotalIO $ \_ -> do
                 modifyIORef' orderRef (++ ["inner-start"])
                 putMVar releaseStartedVar ()
                 takeMVar gateVar
                 modifyIORef' orderRef (++ ["inner-end"])
              ) :: Internal.Fx IO () Void ()
            )
          pure ()
        outerScope :: InternalScope.Scope IO Void ()
        outerScope = do
          _ <- InternalScope.acquire (pure () :: Internal.Fx IO () Void ())
          _ <- InternalScope.registerRelease
            ( (Internal.runTotalIO $ \_ -> modifyIORef' orderRef (++ ["outer"])) :: Internal.Fx IO () Void ()
            )
          pure ()
        child :: Internal.Fx IO () Void ()
        child = InternalScope.scoping (outerScope >> innerScope) (pure ())
        body :: Internal.Fx IO () Void ()
        body = do
          fut <- async child
          await fut
          Internal.runTotalIO $ \_ -> putMVar awaitReturnedVar ()
    _ <- forkIO (try @SomeException (Internal.runFxIO body) >>= putMVar resVar)
    takeMVar releaseStartedVar
    blocked <- timeout 50000 (readMVar awaitReturnedVar)
    blocked `shouldBe` Nothing
    putMVar gateVar ()
    finished <- pollUntil 2000000 ((== ["inner-start", "inner-end", "outer"]) <$> readIORef orderRef)
    finished `shouldBe` True
    returned <- timeout 2000000 (readMVar awaitReturnedVar)
    returned `shouldBe` Just ()
    res <- timeout 2000000 (takeMVar resVar)
    case res of
      Just (Right ()) -> pure ()
      Just (Left exc) -> expectationFailure ("run failed: " ++ show exc)
      Nothing -> expectationFailure "run did not end"

  it "A canceled child's interruptible release chain continues with the earlier release" do
    releaseStartedVar <- newEmptyMVar
    gateVar <- newEmptyMVar
    orderRef <- newIORef ([] :: [String])
    resVar <- newEmptyMVar
    let scope :: InternalScope.Scope IO Void ()
        scope = do
          _ <- InternalScope.acquire (pure () :: Internal.Fx IO () Void ())
          _ <- InternalScope.registerRelease
            ( (Internal.runTotalIO $ \_ -> modifyIORef' orderRef (++ ["outer"])) :: Internal.Fx IO () Void ()
            )
          _ <- InternalScope.registerRelease
            ( InternalScope.interruptibleRelease
                ( (Internal.runTotalIO $ \_ -> do
                     modifyIORef' orderRef (++ ["inner-start"])
                     putMVar releaseStartedVar ()
                     takeMVar gateVar
                     modifyIORef' orderRef (++ ["inner-end"])
                  ) :: Internal.Fx IO () Void ()
                )
            )
          pure ()
        child :: Internal.Fx IO () Void ()
        child = InternalScope.scoping scope (pure ())
        body :: Internal.Fx IO () Void ()
        body = do
          _ <- async child
          Internal.runTotalIO $ \_ -> takeMVar releaseStartedVar
    _ <- forkIO (try @SomeException (Internal.runFxIO body) >>= putMVar resVar)
    res <- timeout 2000000 (takeMVar resVar)
    case res of
      Just (Right ()) -> pure ()
      Just (Left exc) -> expectationFailure ("run failed: " ++ show exc)
      Nothing -> expectationFailure "run did not end"
    finished <- pollUntil 2000000 ((elem "outer") <$> readIORef orderRef)
    putMVar gateVar ()
    finished `shouldBe` True
    finalOrder <- readIORef orderRef
    finalOrder `shouldBe` ["inner-start", "outer"]

  it "A canceled future's interruptible release does not cancel its earlier release" do
    innerStartedVar <- newEmptyMVar
    innerGateVar <- newEmptyMVar
    outerReleasedRef <- newIORef False
    innerFinishedRef <- newIORef False
    resVar <- newEmptyMVar
    let scope :: InternalScope.Scope IO Void ()
        scope = do
          _ <- InternalScope.acquire (pure () :: Internal.Fx IO () Void ())
          _ <- InternalScope.registerRelease
            ( (Internal.runTotalIO $ \_ -> writeIORef outerReleasedRef True) :: Internal.Fx IO () Void ()
            )
          _ <- InternalScope.registerRelease
            ( InternalScope.interruptibleRelease
                ( (Internal.runTotalIO $ \_ -> do
                     putMVar innerStartedVar ()
                     takeMVar innerGateVar
                     writeIORef innerFinishedRef True
                  ) :: Internal.Fx IO () Void ()
                )
            )
          pure ()
        child :: Internal.Fx IO () Void ()
        child = InternalScope.scoping scope (pure ())
        body :: Internal.Fx IO () Void ()
        body = do
          fut <- async child
          Internal.runTotalIO $ \_ -> takeMVar innerStartedVar
          cancel fut
          await fut
    _ <- forkIO (try @SomeException (Internal.runFxIO body) >>= putMVar resVar)
    res <- timeout 2000000 (takeMVar resVar)
    case res of
      Nothing -> expectationFailure "run did not end"
      Just (Left exc) ->
        case fromException exc :: Maybe Internal.FxException of
          Just (Internal.FxException _ (Internal.AsyncFxExceptionReason _) _) -> pure ()
          Just other -> expectationFailure ("unexpected failure: " ++ show other)
          Nothing -> expectationFailure ("not an FxException: " ++ show exc)
      Just (Right ()) -> expectationFailure "awaiting a canceled future returned normally"
    outerReleased <- readIORef outerReleasedRef
    outerReleased `shouldBe` True
    innerFinished <- readIORef innerFinishedRef
    innerFinished `shouldBe` False

  it "A default release awaiting a canceled future is partial" do
    childStartedVar <- newEmptyMVar
    childGateVar <- newEmptyMVar
    childReleasedRef <- newIORef False
    earlierReleasedRef <- newIORef False
    afterAwaitRef <- newIORef False
    futRef <- newIORef (Nothing :: Maybe (Future IO Void ()))
    resVar <- newEmptyMVar
    let childScope :: InternalScope.Scope IO Void ()
        childScope = do
          _ <- InternalScope.acquire (pure () :: Internal.Fx IO () Void ())
          _ <- InternalScope.registerRelease
            ( (Internal.runTotalIO $ \_ -> writeIORef childReleasedRef True) :: Internal.Fx IO () Void ()
            )
          pure ()
        child :: Internal.Fx IO () Void ()
        child =
          InternalScope.scoping childScope $ do
            Internal.runTotalIO $ \_ -> putMVar childStartedVar ()
            Internal.runTotalIO $ \_ -> takeMVar childGateVar
        scope :: InternalScope.Scope IO Void ()
        scope = do
          _ <- InternalScope.acquire (pure () :: Internal.Fx IO () Void ())
          _ <- InternalScope.registerRelease
            ( (Internal.runTotalIO $ \_ -> writeIORef earlierReleasedRef True) :: Internal.Fx IO () Void ()
            )
          _ <- InternalScope.registerRelease
            ( do
                mfut <- Internal.runTotalIO $ \_ -> readIORef futRef
                case mfut of
                  Nothing -> pure ()
                  Just fut -> do
                    await fut
                    Internal.runTotalIO $ \_ -> writeIORef afterAwaitRef True
            )
          pure ()
        body :: Internal.Fx IO () Void ()
        body = do
          fut <- async child
          Internal.runTotalIO $ \_ -> writeIORef futRef (Just fut)
          Internal.runTotalIO $ \_ -> takeMVar childStartedVar
          cancel fut
    _ <- forkIO (try @SomeException (Internal.runFxIO (InternalScope.scoping scope body)) >>= putMVar resVar)
    res <- timeout 2000000 (takeMVar resVar)
    case res of
      Nothing -> expectationFailure "run did not end"
      Just (Left exc) ->
        case fromException exc :: Maybe Internal.FxException of
          Just (Internal.FxException _ (Internal.AsyncFxExceptionReason _) _) -> pure ()
          Just other -> expectationFailure ("unexpected failure: " ++ show other)
          Nothing -> expectationFailure ("not an FxException: " ++ show exc)
      Just (Right ()) -> expectationFailure "the cancellation was swallowed"
    childReleased <- readIORef childReleasedRef
    childReleased `shouldBe` True
    earlierReleased <- readIORef earlierReleasedRef
    earlierReleased `shouldBe` True
    afterAwait <- readIORef afterAwaitRef
    afterAwait `shouldBe` False

  it "A default release awaiting a crashed future is partial" do
    childReleasedRef <- newIORef False
    earlierReleasedRef <- newIORef False
    afterAwaitRef <- newIORef False
    futRef <- newIORef (Nothing :: Maybe (Future IO Void ()))
    resVar <- newEmptyMVar
    let childScope :: InternalScope.Scope IO Void ()
        childScope = do
          _ <- InternalScope.acquire (pure () :: Internal.Fx IO () Void ())
          _ <- InternalScope.registerRelease
            ( (Internal.runTotalIO $ \_ -> writeIORef childReleasedRef True) :: Internal.Fx IO () Void ()
            )
          pure ()
        child :: Internal.Fx IO () Void ()
        child = InternalScope.scoping childScope (error "boom" :: Internal.Fx IO () Void ())
        scope :: InternalScope.Scope IO Void ()
        scope = do
          _ <- InternalScope.acquire (pure () :: Internal.Fx IO () Void ())
          _ <- InternalScope.registerRelease
            ( (Internal.runTotalIO $ \_ -> writeIORef earlierReleasedRef True) :: Internal.Fx IO () Void ()
            )
          _ <- InternalScope.registerRelease
            ( do
                mfut <- Internal.runTotalIO $ \_ -> readIORef futRef
                case mfut of
                  Nothing -> pure ()
                  Just fut -> do
                    await fut
                    Internal.runTotalIO $ \_ -> writeIORef afterAwaitRef True
            )
          pure ()
        body :: Internal.Fx IO () Void ()
        body = do
          fut <- async child
          Internal.runTotalIO $ \_ -> writeIORef futRef (Just fut)
          await fut
    _ <- forkIO (try @SomeException (Internal.runFxIO (InternalScope.scoping scope body)) >>= putMVar resVar)
    res <- timeout 2000000 (takeMVar resVar)
    case res of
      Nothing -> expectationFailure "run did not end"
      Just (Left exc) ->
        case fromException exc :: Maybe Internal.FxException of
          Just (Internal.FxException _ (Internal.ErrorCallFxExceptionReason _) _) -> pure ()
          Just other -> expectationFailure ("unexpected failure: " ++ show other)
          Nothing -> expectationFailure ("not an FxException: " ++ show exc)
      Just (Right ()) -> expectationFailure "the crash was swallowed"
    childReleased <- readIORef childReleasedRef
    childReleased `shouldBe` True
    earlierReleased <- readIORef earlierReleasedRef
    earlierReleased `shouldBe` True
    afterAwait <- readIORef afterAwaitRef
    afterAwait `shouldBe` False

  it "Abandoned run lets an in-flight release finish" do
    startedRef <- newIORef False
    finishedRef <- newIORef False
    let scope :: Scope IO Void ()
        scope = do
          _ <- acquire (pure () :: Fx IO () Void ())
          _ <- registerRelease ((runTotalIO $ \_ -> do
            writeIORef startedRef True
            threadDelay 300000
            writeIORef finishedRef True) :: Fx IO () Void ())
          pure ()
        body :: Fx IO () Void ()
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
    let first :: Scope IO String Int
        first = do
          a <- acquire (pure 1 :: Fx IO () String Int)
          _ <- registerRelease ((runTotalIO $ \_ -> do
            writeIORef startedRef True
            threadDelay 300000
            writeIORef finishedRef True) :: Fx IO () String ())
          pure a
        failing :: Scope IO String Int
        failing = acquire (throwErr "boom" :: Fx IO () String Int)
        chained :: Scope IO String (Int, Int)
        chained = do
          a <- first
          b <- failing
          pure (a, b)
        body :: Fx IO (Int, Int) String ()
        body = pure ()
    runner <- forkIO (void (runFx (exposeErr (scoping chained body) :: Fx IO () Void (Either String ()))))
    started <- pollUntil 2000000 (readIORef startedRef)
    started `shouldBe` True
    killThread runner
    finished <- pollUntil 2000000 (readIORef finishedRef)
    finished `shouldBe` True

  it "Abandoned run absorbs a kill pending at cleanup entry" do
    startedVar <- newEmptyMVar
    gateVar <- newEmptyMVar
    releasedRef <- newIORef False
    let scope :: Scope IO Void ()
        scope = do
          _ <- acquire (pure () :: Fx IO () Void ())
          _ <- registerRelease (runTotalIO (\_ -> writeIORef releasedRef True) :: Fx IO () Void ())
          pure ()
        body :: Fx IO () Void ()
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
    let scope :: Scope IO Void ()
        scope = do
          _ <- acquire (pure () :: Fx IO () Void ())
          _ <- registerRelease ((runTotalIO $ \_ -> do
            threadDelay 100000
            writeIORef finishedRef True) :: Fx IO () Void ())
          pure ()
        body :: Fx IO () Void ()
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
      throwTo workerTid UserInterrupt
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
    let scope :: Scope IO Void ()
        scope = do
          _ <- acquire (pure () :: Fx IO () Void ())
          _ <- registerRelease ((runTotalIO $ \_ -> do
            threadDelay 100000
            writeIORef finishedRef True) :: Fx IO () Void ())
          pure ()
        body :: Fx IO () Void ()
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
        scope :: Scope IO Void ()
        scope = do
          _ <- acquire (pure () :: Fx IO () Void ())
          _ <- registerRelease ((runTotalIO $ \_ -> do
            tid <- myThreadId
            writeIORef workerTidRef (Just tid)
            writeIORef startedRef True
            n <- readIORef spinCountRef
            spin n `seq` pure ()
            writeIORef finishedRef True) :: Fx IO () Void ())
          pure ()
        body :: Fx IO () Void ()
        body = pure ()
    void (forkIO (void (runFx (scoping scope body))))
    started <- pollUntil 2000000 (readIORef startedRef)
    started `shouldBe` True
    Just workerTid <- readIORef workerTidRef
    _ <- forkIO $ do
      putMVar helperGo ()
      throwTo workerTid UserInterrupt
    takeMVar helperGo
    finished <- pollUntil 2000000 (readIORef finishedRef)
    finished `shouldBe` True

  it "Abandoned run keeps a nested release protected" do
    tailStartedVar <- newEmptyMVar
    tailGateVar <- newEmptyMVar
    finishedRef <- newIORef False
    let inner :: Scope IO Void ()
        inner = do
          _ <- acquire (pure () :: Fx IO () Void ())
          _ <- registerRelease (pure () :: Fx IO () Void ())
          pure ()
        outer :: Scope IO Void ()
        outer = do
          _ <- acquire (pure () :: Fx IO () Void ())
          _ <- registerRelease
            ( (scoping inner (pure ()))
                >> ( runTotalIO $ \_ -> do
                       putMVar tailStartedVar ()
                       takeMVar tailGateVar
                       writeIORef finishedRef True
                   )
            )
          pure ()
        body :: Fx IO () Void ()
        body = pure ()
    runner <- forkIO (void (runFx (scoping outer body)))
    takeMVar tailStartedVar
    killThread runner
    threadDelay 50000
    putMVar tailGateVar ()
    finished <- pollUntil 2000000 (readIORef finishedRef)
    finished `shouldBe` True

  it "A user interrupt on the waiter abandons the run and rethrows" do
    ticksRef <- newIORef (0 :: Int)
    startedVar <- newEmptyMVar
    resVar <- newEmptyMVar
    let body :: Fx IO () Void ()
        body = do
          runTotalIO (\_ -> putMVar startedVar ())
          runTotalIO $ \_ -> forever (threadDelay 10000 >> modifyIORef' ticksRef (+ 1))
    runner <- forkIO (try @SomeAsyncException (runFx body) >>= putMVar resVar)
    takeMVar startedVar
    throwTo runner UserInterrupt
    res <- takeMVar resVar
    case res of
      Left _ -> return ()
      Right () -> expectationFailure "Expected SomeAsyncException"
    firstSample <- readIORef ticksRef
    threadDelay 150000
    secondSample <- readIORef ticksRef
    secondSample `shouldBe` firstSample

  it "Three chained acquires release the first and skip the third on async" do
    secondEnteredVar <- newEmptyMVar
    gateVar <- newEmptyMVar
    firstReleasedRef <- newIORef False
    thirdRanRef <- newIORef False
    bodyRanRef <- newIORef False
    resVar <- newEmptyMVar
    let firstScope :: Scope IO Void ()
        firstScope = do
          _ <- acquire (pure () :: Fx IO () Void ())
          _ <- registerRelease ((runTotalIO $ \_ -> writeIORef firstReleasedRef True) :: Fx IO () Void ())
          pure ()
        secondScope :: Scope IO Void ()
        secondScope = do
          _ <- acquire
            ( (runTotalIO $ \_ -> do
                 putMVar secondEnteredVar ()
                 takeMVar gateVar
                 pure ()
              ) :: Fx IO () Void ()
            )
          pure ()
        thirdScope :: Scope IO Void ()
        thirdScope = do
          _ <- acquire
            ( (runTotalIO $ \_ -> writeIORef thirdRanRef True) :: Fx IO () Void ()
            )
          pure ()
        body :: Fx IO () Void ()
        body =
          scoping (firstScope >> secondScope >> thirdScope) $
            runTotalIO $ \_ -> writeIORef bodyRanRef True
    runner <- forkIO (try @SomeAsyncException (runFx body) >>= putMVar resVar)
    takeMVar secondEnteredVar
    throwTo runner UserInterrupt
    res <- timeout 2000000 (takeMVar resVar)
    case res of
      Nothing -> expectationFailure "blocked second acquire was not killed promptly"
      Just (Right ()) -> expectationFailure "async was swallowed"
      Just (Left _) -> pure ()
    released <- pollUntil 2000000 (readIORef firstReleasedRef)
    released `shouldBe` True
    thirdRan <- readIORef thirdRanRef
    thirdRan `shouldBe` False
    bodyRan <- readIORef bodyRanRef
    bodyRan `shouldBe` False

  it "A non-blocking acquire is masked and releases on a kill" do
    allocatedRef <- newIORef False
    releasedRef <- newIORef False
    startedVar <- newEmptyMVar
    resVar <- newEmptyMVar
    let spin :: Int -> IO ()
        spin 0 = pure ()
        spin k = do
          _ <- evaluate (show (k :: Int))
          spin (k - 1)
        scope :: Scope IO Void ()
        scope = do
          _ <- acquire
            ( (runTotalIO $ \_ -> do
                 writeIORef allocatedRef True
                 putMVar startedVar ()
                 spin 300000
                 pure ()
              ) :: Fx IO () Void ()
            )
          _ <- registerRelease ((runTotalIO $ \_ -> writeIORef releasedRef True) :: Fx IO () Void ())
          pure ()
        body :: Fx IO () Void ()
        body = scoping scope (runTotalIO $ \_ -> threadDelay 3000000)
    runner <- forkIO (try @SomeException (runFx body) >>= putMVar resVar)
    takeMVar startedVar
    killThread runner
    res <- timeout 2000000 (takeMVar resVar)
    case res of
      Nothing -> expectationFailure "run did not end"
      Just _ -> pure ()
    allocated <- readIORef allocatedRef
    allocated `shouldBe` True
    released <- pollUntil 2000000 (readIORef releasedRef)
    released `shouldBe` True

  it "Chained acquires release every earlier resource in LIFO order" do
    orderRef <- newIORef ([] :: [String])
    thirdEnteredVar <- newEmptyMVar
    gateVar <- newEmptyMVar
    bodyRanRef <- newIORef False
    resVar <- newEmptyMVar
    let firstScope :: Scope IO Void ()
        firstScope = do
          _ <- acquire (pure () :: Fx IO () Void ())
          _ <- registerRelease
            ( (runTotalIO $ \_ -> modifyIORef' orderRef (++ ["1"])) :: Fx IO () Void ()
            )
          pure ()
        secondScope :: Scope IO Void ()
        secondScope = do
          _ <- acquire (pure () :: Fx IO () Void ())
          _ <- registerRelease
            ( (runTotalIO $ \_ -> modifyIORef' orderRef (++ ["2"])) :: Fx IO () Void ()
            )
          pure ()
        thirdScope :: Scope IO Void ()
        thirdScope = do
          _ <- acquire
            ( (runTotalIO $ \_ -> do
                 putMVar thirdEnteredVar ()
                 takeMVar gateVar
                 pure ()
              ) :: Fx IO () Void ()
            )
          pure ()
        body :: Fx IO () Void ()
        body =
          scoping (firstScope >> secondScope >> thirdScope) $
            runTotalIO $ \_ -> writeIORef bodyRanRef True
    runner <- forkIO (try @SomeAsyncException (runFx body) >>= putMVar resVar)
    takeMVar thirdEnteredVar
    throwTo runner UserInterrupt
    orderReady <- pollUntil 2000000 ((== 2) . length <$> readIORef orderRef)
    orderReady `shouldBe` True
    order <- readIORef orderRef
    order `shouldBe` ["2", "1"]
    bodyRan <- readIORef bodyRanRef
    bodyRan `shouldBe` False
    res <- timeout 2000000 (takeMVar resVar)
    case res of
      Just (Left _) -> pure ()
      Just (Right ()) -> expectationFailure "async was swallowed"
      Nothing -> expectationFailure "run did not end"

  it "Async during chained releases is rethrown and runs every release" do
    workerTidVar <- newEmptyMVar
    releaseStartedVar <- newEmptyMVar
    gateVar <- newEmptyMVar
    firstReleasedRef <- newIORef False
    secondReleasedRef <- newIORef False
    resVar <- newEmptyMVar
    let firstScope :: Scope IO Void ()
        firstScope = do
          _ <- acquire (pure () :: Fx IO () Void ())
          _ <- registerRelease ((runTotalIO $ \_ -> writeIORef firstReleasedRef True) :: Fx IO () Void ())
          pure ()
        secondScope :: Scope IO Void ()
        secondScope = do
          _ <- acquire (pure () :: Fx IO () Void ())
          _ <- registerRelease
            ( (runTotalIO $ \_ -> do
                 putMVar releaseStartedVar ()
                 takeMVar gateVar
                 writeIORef secondReleasedRef True
              ) :: Fx IO () Void ()
            )
          pure ()
        body :: Fx IO () Void ()
        body = do
          runTotalIO $ \_ -> myThreadId >>= putMVar workerTidVar
          scoping (firstScope >> secondScope) (pure ())
    _ <- forkIO (try @SomeException (runFx body) >>= putMVar resVar)
    workerTid <- takeMVar workerTidVar
    takeMVar releaseStartedVar
    _ <- forkIO (throwTo workerTid UserInterrupt)
    threadDelay 50000
    putMVar gateVar ()
    res <- timeout 2000000 (takeMVar resVar)
    case res of
      Nothing -> expectationFailure "run did not end"
      Just (Right ()) -> expectationFailure "async was swallowed"
      Just (Left exc) ->
        case fromException exc :: Maybe SomeAsyncException of
          Just _ -> pure ()
          Nothing ->
            case fromException exc :: Maybe FxException of
              Just (FxException _ (AsyncFxExceptionReason _) _) -> pure ()
              _ -> expectationFailure ("Unexpected exception: " ++ show exc)
    firstReleased <- readIORef firstReleasedRef
    firstReleased `shouldBe` True
    secondReleased <- readIORef secondReleasedRef
    secondReleased `shouldBe` True

  it "An interruptible release is cancelled while the chain continues" do
    workerTidVar <- newEmptyMVar
    middleStartedVar <- newEmptyMVar
    gateVar <- newEmptyMVar
    orderRef <- newIORef ([] :: [String])
    resVar <- newEmptyMVar
    let outerScope :: Scope IO Void ()
        outerScope = do
          _ <- acquire (pure () :: Fx IO () Void ())
          _ <- registerRelease
            ( (runTotalIO $ \_ -> modifyIORef' orderRef (++ ["outer"])) :: Fx IO () Void ()
            )
          pure ()
        middleScope :: Scope IO Void ()
        middleScope = do
          _ <- acquire (pure () :: Fx IO () Void ())
          _ <- registerRelease
            ( interruptibleRelease
                ( (runTotalIO $ \_ -> do
                     modifyIORef' orderRef (++ ["middle-start"])
                     putMVar middleStartedVar ()
                     takeMVar gateVar
                     modifyIORef' orderRef (++ ["middle-end"])
                  ) :: Fx IO () Void ()
                )
            )
          pure ()
        innerScope :: Scope IO Void ()
        innerScope = do
          _ <- acquire (pure () :: Fx IO () Void ())
          _ <- registerRelease
            ( (runTotalIO $ \_ -> modifyIORef' orderRef (++ ["inner"])) :: Fx IO () Void ()
            )
          pure ()
        body :: Fx IO () Void ()
        body = do
          runTotalIO $ \_ -> myThreadId >>= putMVar workerTidVar
          scoping (outerScope >> middleScope >> innerScope) (pure ())
    _ <- forkIO (try @SomeException (runFx body) >>= putMVar resVar)
    workerTid <- takeMVar workerTidVar
    takeMVar middleStartedVar
    throwTo workerTid UserInterrupt
    orderReady <- pollUntil 2000000 ((== 3) . length <$> readIORef orderRef)
    orderReady `shouldBe` True
    order <- readIORef orderRef
    order `shouldBe` ["inner", "middle-start", "outer"]
    -- Opening the gate cannot resume an aborted release.
    putMVar gateVar ()
    threadDelay 100000
    stillOrder <- readIORef orderRef
    stillOrder `shouldBe` ["inner", "middle-start", "outer"]
    res <- timeout 2000000 (takeMVar resVar)
    case res of
      Nothing -> expectationFailure "run did not end"
      Just (Right ()) -> expectationFailure "async was swallowed"
      Just (Left exc) ->
        case fromException exc :: Maybe SomeAsyncException of
          Just _ -> pure ()
          Nothing ->
            case fromException exc :: Maybe FxException of
              Just (FxException _ (AsyncFxExceptionReason _) _) -> pure ()
              _ -> expectationFailure ("Unexpected exception: " ++ show exc)

  it "An interruptible composite release stops at the kill but the chain continues" do
    startedVar <- newEmptyMVar
    gateVar <- newEmptyMVar
    afterGateRef <- newIORef False
    outerReleasedRef <- newIORef False
    resVar <- newEmptyMVar
    let scope :: Scope IO SomeException ()
        scope = do
          _ <- acquire (pure () :: Fx IO () SomeException ())
          _ <- registerRelease
            ( (runTotalIO $ \_ -> writeIORef outerReleasedRef True) :: Fx IO () SomeException ()
            )
          _ <- registerRelease
            ( interruptibleRelease
                ( (do
                     liftIO $ putMVar startedVar ()
                     liftIO $ takeMVar gateVar
                     liftIO $ writeIORef afterGateRef True
                  ) :: Fx IO () SomeException ()
                )
            )
          pure ()
        body :: Fx IO () SomeException ()
        body = scoping scope (pure ())
    runner <- forkIO (try @SomeException (runFx (absorbErr (const ()) body)) >>= putMVar resVar)
    takeMVar startedVar
    killThread runner
    outerReleased <- pollUntil 2000000 (readIORef outerReleasedRef)
    outerReleased `shouldBe` True
    afterGate <- readIORef afterGateRef
    afterGate `shouldBe` False
    -- Opening the gate cannot resume the rest of the aborted composite.
    putMVar gateVar ()
    threadDelay 100000
    afterGateLate <- readIORef afterGateRef
    afterGateLate `shouldBe` False
    res <- timeout 2000000 (takeMVar resVar)
    case res of
      Nothing -> expectationFailure "run did not end"
      Just (Left exc) ->
        case fromException exc :: Maybe SomeAsyncException of
          Just _ -> pure ()
          Nothing -> expectationFailure ("expected an async exception, got " ++ show exc)
      Just (Right ()) -> expectationFailure "abandonment was swallowed"

  it "An interruptible release crosses a nested scope body" do
    workerTidVar <- newEmptyMVar
    startedVar <- newEmptyMVar
    gateVar <- newEmptyMVar
    afterGateRef <- newIORef False
    innerReleasedRef <- newIORef False
    outerReleasedRef <- newIORef False
    resVar <- newEmptyMVar
    let innerScope :: Scope IO Void ()
        innerScope = do
          _ <- acquire (pure () :: Fx IO () Void ())
          _ <- registerRelease
            ( (runTotalIO $ \_ -> writeIORef innerReleasedRef True) :: Fx IO () Void ()
            )
          pure ()
        outerScope :: Scope IO Void ()
        outerScope = do
          _ <- acquire (pure () :: Fx IO () Void ())
          _ <- registerRelease
            ( (runTotalIO $ \_ -> writeIORef outerReleasedRef True) :: Fx IO () Void ()
            )
          _ <- registerRelease
            ( interruptibleRelease
                ( scoping innerScope
                    ( (runTotalIO $ \_ -> do
                         putMVar startedVar ()
                         takeMVar gateVar
                         writeIORef afterGateRef True
                      ) :: Fx IO () Void ()
                    )
                )
            )
          pure ()
        body :: Fx IO () Void ()
        body = do
          runTotalIO $ \_ -> myThreadId >>= putMVar workerTidVar
          scoping outerScope (pure ())
    _ <- forkIO (try @SomeException (runFx body) >>= putMVar resVar)
    workerTid <- takeMVar workerTidVar
    takeMVar startedVar
    killThread workerTid
    outerReleased <- pollUntil 2000000 (readIORef outerReleasedRef)
    outerReleased `shouldBe` True
    innerReleased <- pollUntil 2000000 (readIORef innerReleasedRef)
    innerReleased `shouldBe` True
    afterGate <- readIORef afterGateRef
    afterGate `shouldBe` False
    putMVar gateVar ()
    threadDelay 100000
    afterGateLate <- readIORef afterGateRef
    afterGateLate `shouldBe` False
    res <- timeout 2000000 (takeMVar resVar)
    case res of
      Nothing -> expectationFailure "run did not end"
      Just (Left _) -> pure ()
      Just (Right ()) -> expectationFailure "the kill was swallowed"

  it "A nested scope's interruptible release is cancelled" do
    workerTidVar <- newEmptyMVar
    nestedStartedVar <- newEmptyMVar
    gateVar <- newEmptyMVar
    orderRef <- newIORef ([] :: [String])
    resVar <- newEmptyMVar
    let nestedScope :: Scope IO Void ()
        nestedScope = do
          _ <- acquire (pure () :: Fx IO () Void ())
          _ <- registerRelease
            ( interruptibleRelease
                ( (runTotalIO $ \_ -> do
                     putMVar nestedStartedVar ()
                     modifyIORef' orderRef (++ ["nested-start"])
                     takeMVar gateVar
                     modifyIORef' orderRef (++ ["nested-end"])
                  ) :: Fx IO () Void ()
                )
            )
          pure ()
        outerScope :: Scope IO Void ()
        outerScope = do
          _ <- acquire (pure () :: Fx IO () Void ())
          _ <- registerRelease
            ( (runTotalIO $ \_ -> modifyIORef' orderRef (++ ["outer"])) :: Fx IO () Void ()
            )
          pure ()
        body :: Fx IO () Void ()
        body = do
          runTotalIO $ \_ -> myThreadId >>= putMVar workerTidVar
          scoping outerScope (scoping nestedScope (pure ()))
    _ <- forkIO (try @SomeException (runFx body) >>= putMVar resVar)
    workerTid <- takeMVar workerTidVar
    takeMVar nestedStartedVar
    killThread workerTid
    outerReady <- pollUntil 2000000 ((elem "outer") <$> readIORef orderRef)
    outerReady `shouldBe` True
    order <- readIORef orderRef
    order `shouldBe` ["nested-start", "outer"]
    putMVar gateVar ()
    threadDelay 100000
    stillOrder <- readIORef orderRef
    stillOrder `shouldBe` ["nested-start", "outer"]
    res <- timeout 2000000 (takeMVar resVar)
    case res of
      Nothing -> expectationFailure "run did not end"
      Just (Left _) -> pure ()
      Just (Right ()) -> expectationFailure "the kill was swallowed"

  it "An interruptible release crosses a nested scope acquire" do
    workerTidVar <- newEmptyMVar
    acquireStartedVar <- newEmptyMVar
    gateVar <- newEmptyMVar
    acquiredRef <- newIORef False
    bodyRanRef <- newIORef False
    outerReleasedRef <- newIORef False
    resVar <- newEmptyMVar
    let innerScope :: Scope IO Void ()
        innerScope = do
          _ <- acquire
            ( (runTotalIO $ \_ -> do
                 putMVar acquireStartedVar ()
                 takeMVar gateVar
                 writeIORef acquiredRef True
              ) :: Fx IO () Void ()
            )
          pure ()
        outerScope :: Scope IO Void ()
        outerScope = do
          _ <- acquire (pure () :: Fx IO () Void ())
          _ <- registerRelease
            ( (runTotalIO $ \_ -> writeIORef outerReleasedRef True) :: Fx IO () Void ()
            )
          _ <- registerRelease
            ( interruptibleRelease
                ( scoping innerScope
                    ( (runTotalIO $ \_ -> writeIORef bodyRanRef True) :: Fx IO () Void () )
                )
            )
          pure ()
        body :: Fx IO () Void ()
        body = do
          runTotalIO $ \_ -> myThreadId >>= putMVar workerTidVar
          scoping outerScope (pure ())
    _ <- forkIO (try @SomeException (runFx body) >>= putMVar resVar)
    workerTid <- takeMVar workerTidVar
    takeMVar acquireStartedVar
    killThread workerTid
    outerReleased <- pollUntil 2000000 (readIORef outerReleasedRef)
    outerReleased `shouldBe` True
    acquired <- readIORef acquiredRef
    acquired `shouldBe` False
    bodyRan <- readIORef bodyRanRef
    bodyRan `shouldBe` False
    putMVar gateVar ()
    threadDelay 100000
    acquiredLate <- readIORef acquiredRef
    acquiredLate `shouldBe` False
    res <- timeout 2000000 (takeMVar resVar)
    case res of
      Nothing -> expectationFailure "run did not end"
      Just (Left _) -> pure ()
      Just (Right ()) -> expectationFailure "the kill was swallowed"

  it "Conc race cancels a blocked acquire and runs its releases" do
    loserSecondEnteredVar <- newEmptyMVar
    loserGateVar <- newEmptyMVar
    firstReleasedRef <- newIORef False
    thirdRanRef <- newIORef False
    loserBodyRanRef <- newIORef False
    let firstScope :: Scope IO Void ()
        firstScope = do
          _ <- acquire (pure () :: Fx IO () Void ())
          _ <- registerRelease ((runTotalIO $ \_ -> writeIORef firstReleasedRef True) :: Fx IO () Void ())
          pure ()
        secondScope :: Scope IO Void ()
        secondScope = do
          _ <- acquire
            ( (runTotalIO $ \_ -> do
                 putMVar loserSecondEnteredVar ()
                 takeMVar loserGateVar
                 pure ()
              ) :: Fx IO () Void ()
            )
          pure ()
        thirdScope :: Scope IO Void ()
        thirdScope = do
          _ <- acquire
            ( (runTotalIO $ \_ -> writeIORef thirdRanRef True) :: Fx IO () Void ()
            )
          pure ()
        loser :: Fx IO () Void ()
        loser =
          scoping (firstScope >> secondScope >> thirdScope) $
            runTotalIO $ \_ -> writeIORef loserBodyRanRef True
        winner :: Fx IO () Void ()
        winner = runTotalIO $ \_ -> takeMVar loserSecondEnteredVar
        body :: Fx IO () Void ()
        body = void $ concurrently $ \lift -> lift winner <|> lift loser
    res <- timeout 2000000 (try @SomeException (runFx body))
    case res of
      Just (Right ()) -> pure ()
      Just (Left exc) -> expectationFailure ("race failed: " ++ show exc)
      Nothing -> expectationFailure "race hung"
    released <- pollUntil 2000000 (readIORef firstReleasedRef)
    released `shouldBe` True
    thirdRan <- readIORef thirdRanRef
    thirdRan `shouldBe` False
    loserBodyRan <- readIORef loserBodyRanRef
    loserBodyRan `shouldBe` False

  it "Conc applicative runs every release when an async lands in one" do
    workerTidVar <- newEmptyMVar
    releaseAStartedVar <- newEmptyMVar
    releaseBStartedVar <- newEmptyMVar
    gateAVar <- newEmptyMVar
    gateBVar <- newEmptyMVar
    releasedARef <- newIORef False
    releasedBRef <- newIORef False
    resVar <- newEmptyMVar
    let scopeA :: Scope IO Void ()
        scopeA = do
          _ <- acquire (pure () :: Fx IO () Void ())
          _ <- registerRelease
            ( (runTotalIO $ \_ -> do
                 putMVar releaseAStartedVar ()
                 takeMVar gateAVar
                 writeIORef releasedARef True
              ) :: Fx IO () Void ()
            )
          pure ()
        scopeB :: Scope IO Void ()
        scopeB = do
          _ <- acquire (pure () :: Fx IO () Void ())
          _ <- registerRelease
            ( (runTotalIO $ \_ -> do
                 putMVar releaseBStartedVar ()
                 takeMVar gateBVar
                 writeIORef releasedBRef True
              ) :: Fx IO () Void ()
            )
          pure ()
        body :: Fx IO () Void ()
        body = do
          runTotalIO $ \_ -> myThreadId >>= putMVar workerTidVar
          void $ concurrently $ \lift ->
            (,) <$> lift (scoping scopeA (pure ()))
              <*> lift (scoping scopeB (runTotalIO $ \_ -> readMVar releaseAStartedVar))
    _ <- forkIO (try @SomeException (runFx body) >>= putMVar resVar)
    workerTid <- takeMVar workerTidVar
    -- The worker's scope release now joins its child future before it runs.
    -- Wait for the child release, send the async while the join is waiting,
    -- then open the child gate so the worker can reach its own release.
    readMVar releaseAStartedVar
    _ <- forkIO (throwTo workerTid UserInterrupt)
    threadDelay 50000
    putMVar gateAVar ()
    takeMVar releaseBStartedVar
    putMVar gateBVar ()
    res <- timeout 2000000 (takeMVar resVar)
    case res of
      Nothing -> expectationFailure "run did not end"
      Just (Right ()) -> expectationFailure "async was swallowed"
      Just (Left exc) ->
        case fromException exc :: Maybe SomeAsyncException of
          Just _ -> pure ()
          Nothing ->
            case fromException exc :: Maybe FxException of
              Just (FxException _ (AsyncFxExceptionReason _) _) -> pure ()
              _ -> expectationFailure ("Unexpected exception: " ++ show exc)
    releasedA <- pollUntil 2000000 (readIORef releasedARef)
    releasedA `shouldBe` True
    releasedB <- pollUntil 2000000 (readIORef releasedBRef)
    releasedB `shouldBe` True

  it "Conc applicative cancels the first branch when the second fails" do
    ticksRef <- newIORef (0 :: Int)
    releasedRef <- newIORef False
    handlerStartedVar <- newEmptyMVar
    handlerGateVar <- newEmptyMVar
    resVar <- newEmptyMVar
    let scope :: Scope IO String ()
        scope = do
          _ <- acquire (pure () :: Fx IO () String ())
          _ <- registerRelease
            ( (runTotalIO $ \_ -> writeIORef releasedRef True) :: Fx IO () String ()
            )
          pure ()
        first :: Fx IO () String ()
        first =
          scoping scope $
            runTotalIO $ \_ -> forever (threadDelay 10000 >> modifyIORef' ticksRef (+ 1))
        second :: Fx IO () String ()
        second = runTotalIO (\_ -> threadDelay 100000) >> throwErr "boom"
        body :: Fx IO () Void ()
        body =
          handleErr
            ( \_ -> do
                runTotalIO $ \_ -> putMVar handlerStartedVar ()
                runTotalIO $ \_ -> takeMVar handlerGateVar
            )
            $ void $
              concurrently $ \lift ->
                (,) <$> lift first <*> lift second
    _ <- forkIO (try @SomeException (runFx body) >>= putMVar resVar)
    takeMVar handlerStartedVar
    released <- pollUntil 2000000 (readIORef releasedRef)
    released `shouldBe` True
    firstSample <- readIORef ticksRef
    threadDelay 200000
    secondSample <- readIORef ticksRef
    secondSample `shouldBe` firstSample
    putMVar handlerGateVar ()
    res <- timeout 2000000 (takeMVar resVar)
    case res of
      Just (Right ()) -> pure ()
      Just (Left exc) -> expectationFailure ("run failed: " ++ show exc)
      Nothing -> expectationFailure "run did not end"

  it "Conc empty is the Alternative identity" do
    r1 <- runFx $ concurrently $ \lift -> lift (pure 1 :: Fx IO () Void Int) <|> empty
    r1 `shouldBe` (1 :: Int)
    r2 <- runFx $ concurrently $ \lift -> empty <|> lift (pure 2 :: Fx IO () Void Int)
    r2 `shouldBe` (2 :: Int)

  it "Conc race returns the first typed error when both fail" do
    res <-
      runFx $
        exposeErr $
          concurrently $ \lift ->
            lift (throwErr "a" :: Fx IO () String ())
              <|> lift (runTotalIO (\_ -> threadDelay 50000) >> throwErr "b")
    res `shouldBe` Left "a"

  it "A non-ThreadKilled async in a future child surfaces with the async reason" do
    -- A non-ThreadKilled asynchronous exception must still fill the future,
    -- or an awaiter would see an STM-blocked bug instead of the child failure.
    let action :: Fx IO () SomeException ()
        action = do
          tid <- liftIO myThreadId
          _ <- liftIO $ forkIO (threadDelay 50000 >> throwTo tid UserInterrupt)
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
    let spin :: Fx IO () Void ()
        spin = runTotalIO $ \_ -> threadDelay 5000000
        body :: Fx IO () Void ()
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

  it "await on a pure future returns its value" do
    r <- Internal.runFxIO (await (pure 42 :: Future IO Void Int))
    r `shouldBe` (42 :: Int)

  it "await on an empty future blocks" do
    res <- timeout 100000 (Internal.runFxIO (await (empty :: Future IO Void ())))
    res `shouldBe` Nothing

  it "Cancelling a completed or pure future is a no-op" do
    let body :: Internal.Fx IO () Void Int
        body = do
          fut <- async (pure 42 :: Internal.Fx IO () Void Int)
          Internal.runTotalIO $ \_ -> threadDelay 100000
          cancel fut
          cancel fut
          cancel (pure () :: Future IO Void ())
          await fut
    r <- Internal.runFxIO body
    r `shouldBe` (42 :: Int)

  it "README Quick Start example runs" do
    user <- runFx $
      handleErr (\_ -> pure (User "fallback")) $
        scoping env $ do
          u <- fetchUser 42
          liftExc IOError $ print u
          pure u
    user `shouldBe` User "User 42"

  it "liftExc rethrows an async kill instead of mapping it" do
    let action :: Fx IO () String ()
        action = liftExc show $ do
          self <- myThreadId
          _ <- forkIO (threadDelay 50000 >> killThread self)
          threadDelay 5000000
    res <- try (runFx (absorbErr (const ()) action)) :: IO (Either FxException ())
    case res of
      Left (FxException _ (AsyncFxExceptionReason _) _) -> return ()
      Left exc -> expectationFailure ("Wrong reason: " ++ show exc)
      Right _ -> expectationFailure "Kill was swallowed as a value"

  it "liftExc maps a non-matching sync throw into a catchable Left" do
    caught <- runFx $ handleErr (\(_ :: String) -> pure "caught") $
      liftExc show (ioError (userError "boom")) >> pure "after"
    caught `shouldBe` "caught"

  it "liftExc carries the mapped exception as Left" do
    res <- try (runFx (exposeErr (liftExc show (ioError (userError "boom"))))) :: IO (Either FxException (Either String ()))
    case res of
      Right (Left msg) -> msg `shouldBe` "user error (boom)"
      Right (Right _) -> expectationFailure "Throw was swallowed as a value"
      Left exc -> expectationFailure ("Unexpected failure: " ++ show exc)


  it "runPartialIO maps Left and Right" do
    leftRes <- runFx (exposeErr (runPartialIO (\_ -> pure (Left "boom")) :: Fx IO () String ()))
    leftRes `shouldBe` Left "boom"
    rightRes <- runFx (runPartialIO (\_ -> pure (Right 42)) :: Fx IO () Void Int)
    rightRes `shouldBe` (42 :: Int)

  it "liftIO maps a sync exception into the typed error" do
    caught <-
      runFx $
        handleErr (\(_ :: SomeException) -> pure "caught") $
          (liftIO (ioError (userError "boom")) :: Fx IO () SomeException String)
    caught `shouldBe` "caught"

  it "runTotalIO crashes on a sync exception" do
    res <- try @FxException $ runFx $
      (runTotalIO (\_ -> ioError (userError "boom")) :: Fx IO () Void ())
    case res of
      Left (FxException _ (UncaughtExceptionFxExceptionReason _) _) -> pure ()
      Left (FxException _ (ErrorCallFxExceptionReason _) _) -> pure ()
      Left exc -> expectationFailure ("Wrong reason: " ++ show exc)
      Right _ -> expectationFailure "sync exception was swallowed"

  it "runExceptionalIO crashes on an unmatched sync exception" do
    res <- try @FxException $ runFx $
      absorbErr (const ()) $
        (runExceptionalIO @PlainException (\_ -> ioError (userError "boom")) :: Fx IO () PlainException ())
    case res of
      Left (FxException _ (UncaughtExceptionFxExceptionReason _) _) -> pure ()
      Left (FxException _ (ErrorCallFxExceptionReason _) _) -> pure ()
      Left exc -> expectationFailure ("Wrong reason: " ++ show exc)
      Right _ -> expectationFailure "unmatched sync exception was swallowed"

  it "worker-level async sweeps children and runs their releases" do
    -- A dead worker must not leave its children running: they get killed,
    -- their futures end up empty, and their scope releases run.
    tidVar <- newEmptyMVar
    ticksRef <- newIORef (0 :: Int)
    childReleasedRef <- newIORef False
    let childScope :: Scope IO Void ()
        childScope = do
          _ <- acquire (pure () :: Fx IO () Void ())
          _ <- registerRelease (runTotalIO (\_ -> writeIORef childReleasedRef True) :: Fx IO () Void ())
          pure ()
        spin :: Fx IO () Void ()
        spin = scoping childScope $ runTotalIO $ \_ -> forever (threadDelay 10000 >> modifyIORef' ticksRef (+ 1))
        body :: Fx IO () Void ()
        body = do
          runTotalIO $ \_ -> myThreadId >>= putMVar tidVar
          void $ bindM2 (\_ _ -> pure ()) spin (pure ())
    resVar <- newEmptyMVar
    _ <- forkIO $ (try (runFx body) :: IO (Either FxException ())) >>= putMVar resVar
    tid <- takeMVar tidVar
    threadDelay 150000
    beforeKill <- readIORef ticksRef
    beforeKill `shouldNotBe` 0
    throwTo tid UserInterrupt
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
    let childScope :: Scope IO Void ()
        childScope = do
          _ <- acquire (pure () :: Fx IO () Void ())
          _ <- registerRelease (runTotalIO (\_ -> writeIORef childReleasedRef True) :: Fx IO () Void ())
          pure ()
        spin :: Fx IO () Void ()
        spin = scoping childScope $ runTotalIO $ \_ -> forever (threadDelay 10000 >> modifyIORef' ticksRef (+ 1))
        body :: Fx IO () Void ()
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
    let siblingScope :: Scope IO Void ()
        siblingScope = do
          _ <- acquire (pure () :: Fx IO () Void ())
          _ <- registerRelease (runTotalIO (\_ -> writeIORef siblingReleasedRef True) :: Fx IO () Void ())
          pure ()
        sibling :: Fx IO () Void ()
        sibling = scoping siblingScope $ runTotalIO $ \_ -> forever (threadDelay 10000 >> modifyIORef' ticksRef (+ 1))
        fatalChild :: Fx IO () Void ()
        fatalChild = runTotalIO (\_ -> threadDelay 100000 >> error "boom")
        body :: Fx IO () Void ()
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
    let loserScope :: Scope IO Void ()
        loserScope = do
          _ <- acquire (pure () :: Fx IO () Void ())
          _ <- registerRelease ((runTotalIO $ \_ -> do
            takeMVar gateVar
            writeIORef finishedRef True) :: Fx IO () Void ())
          pure ()
        loser :: Fx IO () Void ()
        loser = scoping loserScope (pure ())
        winner :: Fx IO () Void ()
        winner = runTotalIO (\_ -> threadDelay 200000)
        body :: Fx IO () Void ()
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

  it "Cancel honors an in-flight release" do
    releaseStartedVar <- newEmptyMVar
    gateVar <- newEmptyMVar
    finishedRef <- newIORef False
    resVar <- newEmptyMVar
    let scope :: InternalScope.Scope IO Void ()
        scope = do
          _ <- InternalScope.acquire (pure () :: Internal.Fx IO () Void ())
          _ <- InternalScope.registerRelease
            ( (Internal.runTotalIO $ \_ -> do
                 putMVar releaseStartedVar ()
                 takeMVar gateVar
                 writeIORef finishedRef True
              ) :: Internal.Fx IO () Void ()
            )
          pure ()
        child :: Internal.Fx IO () Void ()
        child = InternalScope.scoping scope (pure ())
        body :: Internal.Fx IO () Void ()
        body = do
          fut <- async child
          Internal.runTotalIO $ \_ -> takeMVar releaseStartedVar
          cancel fut
          Internal.runTotalIO $ \_ -> putMVar gateVar ()
          Internal.runTotalIO $ \_ ->
            pollUntil 2000000 (readIORef finishedRef) >>= \ok ->
              if ok then pure () else fail "release did not finish"
    _ <- forkIO (try @SomeException (Internal.runFxIO body) >>= putMVar resVar)
    res <- timeout 2000000 (takeMVar resVar)
    case res of
      Just (Right ()) -> pure ()
      Just (Left exc) -> expectationFailure ("run failed: " ++ show exc)
      Nothing -> expectationFailure "run did not end"
    finished <- readIORef finishedRef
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
    let childScope :: InternalScope.Scope IO Void ()
        childScope = do
          _ <- InternalScope.acquire (pure () :: Internal.Fx IO () Void ())
          _ <- InternalScope.registerRelease ((Internal.runTotalIO $ \_ -> writeIORef releasedRef True) :: Internal.Fx IO () Void ())
          pure ()
        child :: Internal.Fx IO () Void ()
        child =
          InternalScope.scoping childScope (Internal.runTotalIO $ \_ -> do
            putMVar enteredVar ()
            uninterruptibleMask_ (takeMVar gateVar))
        body :: Internal.Fx IO () Void ()
        body = do
          Internal.runTotalIO $ \_ -> myThreadId >>= putMVar workerTidVar
          fut <- async child
          Internal.runTotalIO $ \_ -> putMVar cancelSoonVar ()
          Internal.runTotalIO $ \_ -> takeMVar startCancelVar
          cancel fut
          Internal.runTotalIO $ \_ -> writeIORef cancelReturnedRef True
    _ <- forkIO ((try (Internal.runFxIO body) :: IO (Either SomeException ())) >>= putMVar resVar)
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
    let child :: Fx IO () SomeException ()
        child = do
          runTotalIO (\_ -> myThreadId >>= putMVar childTidVar)
          runTotalIO (\_ -> threadDelay 5000000)
        body :: Fx IO () Void ()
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

  it "An unmarked custom exception thrown with throwTo is treated as sync" do
    resVar <- newEmptyMVar
    let body :: Fx IO () Void ()
        body = runTotalIO $ \_ -> threadDelay 5000000
    runner <- forkIO (try @SomeException (runFx body) >>= putMVar resVar)
    threadDelay 100000
    throwTo runner PlainException
    res <- timeout 2000000 (takeMVar resVar)
    case res of
      Nothing -> expectationFailure "run did not end"
      Just (Right ()) -> expectationFailure "run returned instead of throwing"
      Just (Left exc) ->
        case fromException exc :: Maybe FxException of
          Just (FxException _ (AsyncFxExceptionReason _) _) ->
            expectationFailure "unmarked exception was classified as async"
          Just (FxException _ (BugFxExceptionReason _) _) -> pure ()
          Just (FxException _ (UncaughtExceptionFxExceptionReason _) _) -> pure ()
          _ -> expectationFailure ("Unexpected exception: " ++ show exc)

  it "pure loop child does not block abandonment" do
    -- A child running pure Fx with no lifts stays killable: the reset mask
    -- lets the sweep deliver its kill, so the abandoned run ends within the
    -- bound. On the pre-reset code the sweep's kill never lands and the run
    -- hangs, which the timeout reports. The loop must allocate: GHC only
    -- polls async exceptions at allocation points, so a truly
    -- allocation-free loop (e.g. 'forever (pure ())') stays unkillable even
    -- with the reset, and no killable test could be written for it.
    resVar <- newEmptyMVar
    let loop :: Fx IO () Void ()
        loop = go (0 :: Integer)
          where go !n = go (n + 1)
        body :: Fx IO () Void ()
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
    let survivorScope :: Scope IO Void ()
        survivorScope = do
          _ <- acquire (pure () :: Fx IO () Void ())
          _ <- registerRelease ((runTotalIO $ \_ -> do
            writeIORef startedRef True
            takeMVar gateVar
            writeIORef releasedRef True) :: Fx IO () Void ())
          pure ()
        tickKid :: Fx IO () Void ()
        tickKid = runTotalIO $ \_ -> forever (threadDelay 10000 >> modifyIORef' ticksRef (+ 1))
        spawnAll :: [Fx IO () Void ()] -> Fx IO () Void ()
        spawnAll [] = pure ()
        spawnAll (kid : kids) = void $ bindM2 (\_ _ -> pure ()) kid (spawnAll kids)
        survivor :: Fx IO () Void ()
        survivor = scoping survivorScope (pure ()) >> spawnAll (replicate 16 tickKid)
        body :: Fx IO () Void ()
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
    let scope :: Scope IO Void ()
        scope = do
          _ <- acquire (pure () :: Fx IO () Void ())
          _ <- registerRelease ((runTotalIO $ \_ -> do
            writeIORef startedRef True
            takeMVar gateVar
            writeIORef finishedRef True) :: Fx IO () Void ())
          pure ()
        body :: Fx IO () Void ()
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

  it "Fork-storm abandonment runs every started child release" do
    startedVar <- newTVarIO (0 :: Int)
    releasedVar <- newTVarIO (0 :: Int)
    gateVar <- newEmptyMVar
    resVar <- newEmptyMVar
    let n = 200 :: Int
        scope :: InternalScope.Scope IO Void ()
        scope = do
          _ <- InternalScope.acquire (pure () :: Internal.Fx IO () Void ())
          _ <- InternalScope.registerRelease
            ( (Internal.runTotalIO $ \_ -> atomically (modifyTVar' releasedVar (+ 1))) :: Internal.Fx IO () Void ()
            )
          pure ()
        child :: Internal.Fx IO () Void ()
        child =
          InternalScope.scoping scope $
            Internal.runTotalIO $ \_ -> do
              atomically (modifyTVar' startedVar (+ 1))
              takeMVar gateVar
        body :: Internal.Fx IO () Void ()
        body = do
          mapM_ (const (async child)) [1 .. n]
          Internal.runTotalIO $ \_ -> threadDelay 10000000
    runner <- forkIO (try @SomeException (Internal.runFxIO body) >>= putMVar resVar)
    atomically $ do
      count <- readTVar startedVar
      check (count >= 10)
    killThread runner
    res <- timeout 5000000 (takeMVar resVar)
    started <- readTVarIO startedVar
    released <- readTVarIO releasedVar
    case res of
      Nothing -> expectationFailure "run did not end"
      Just _ -> pure ()
    -- Every child that entered its body must have its release run. A child
    -- killed between registering its release and incrementing `started`
    -- still runs its release, so `released` may exceed `started`.
    released >= started `shouldBe` True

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
    let firstScope :: Scope IO Void ()
        firstScope = do
          _ <- acquire (pure () :: Fx IO () Void ())
          _ <- registerRelease ((runTotalIO $ \_ -> writeIORef firstReleasedRef True) :: Fx IO () Void ())
          pure ()
        secondScope :: Scope IO Void ()
        secondScope = do
          _ <- acquire (pure () :: Fx IO () Void ())
          _ <- registerRelease ((runTotalIO $ \_ -> writeIORef secondReleasedRef True) :: Fx IO () Void ())
          pure ()
        -- bindM2 runs its right arm on the worker, which is the oldest
        -- victim. Put the uncancellable one there so the sweep reaches the
        -- cancellable child second, and the worker's gate blocks the old
        -- sequential delivery before the child is ever killed.
        first :: Fx IO () Void ()
        first = scoping firstScope (runTotalIO $ \_ -> threadDelay 10000000)
        second :: Fx IO () Void ()
        second =
          scoping secondScope (runTotalIO $ \_ -> do
            putMVar secondEntered ()
            uninterruptibleMask_ (takeMVar secondGate))
        body :: Fx IO () Void ()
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
    let scope :: Scope IO Void ()
        scope = do
          _ <- acquire (pure () :: Fx IO () Void ())
          _ <- registerRelease (do
            runTotalIO $ \_ -> do
              putMVar startedVar ()
              takeMVar gateVar
            void $ bindM2 (\_ _ -> pure ()) (pure ()) (pure ())
            runTotalIO $ \_ -> writeIORef finishedRef True)
          pure ()
        body :: Fx IO () Void ()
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
    let loop :: Fx IO () Void ()
        loop = let go !n = go (n + (1 :: Integer)) in go 0
        body :: Fx IO () Void ()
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
    let outerScope :: Scope IO Void ()
        outerScope = do
          _ <- acquire (pure () :: Fx IO () Void ())
          _ <- registerRelease (runTotalIO (\_ -> writeIORef outerReleasedRef True) :: Fx IO () Void ())
          pure ()
        innerScope :: Scope IO Void ()
        innerScope = do
          _ <- acquire (pure () :: Fx IO () Void ())
          _ <- registerRelease
            ( runTotalIO
                ( \_ -> do
                    putMVar inCleanupVar ()
                    takeMVar releaseGate
                ) ::
                Fx IO () Void ()
            )
          pure ()
        -- Holds the sweep open so the child can leave cleanup mid-sweep.
        sibling :: Fx IO () Void ()
        sibling = runTotalIO $ \_ -> uninterruptibleMask_ (threadDelay 500000)
        child :: Fx IO () Void ()
        child =
          scoping outerScope $ do
            scoping innerScope (pure ())
            runTotalIO $ \_ -> forever (threadDelay 10000 >> modifyIORef' ticksRef (+ 1))
        body :: Fx IO () Void ()
        body = do
          runTotalIO $ \_ -> myThreadId >>= putMVar workerTidVar
          void $ concurrently $ \lift -> lift sibling <|> lift child
    _ <- forkIO $ (try (runFx body) :: IO (Either SomeException ())) >>= putMVar resVar
    workerTid <- takeMVar workerTidVar
    takeMVar inCleanupVar
    throwTo workerTid UserInterrupt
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

  it "Fx concurrently matches async concurrently on sibling cleanup" do
    asyncCleanedRef <- newIORef False
    fxCleanedRef <- newIORef False
    _ <- try @SomeException $
      A.concurrently
        (threadDelay 5000000 `finally` writeIORef asyncCleanedRef True)
        (threadDelay 100000 >> error "boom")
    asyncCleaned <- readIORef asyncCleanedRef
    asyncCleaned `shouldBe` True
    let scope :: Scope IO Void ()
        scope = do
          _ <- acquire (pure () :: Fx IO () Void ())
          _ <- registerRelease
            ( (runTotalIO $ \_ -> writeIORef fxCleanedRef True) :: Fx IO () Void ()
            )
          pure ()
        child :: Fx IO () Void ()
        child = scoping scope (runTotalIO (\_ -> threadDelay 5000000))
        boom :: Fx IO () Void ()
        boom = runTotalIO (\_ -> threadDelay 100000 >> error "boom")
        body :: Fx IO () Void ()
        body = void $ concurrently $ \lift -> (,) <$> lift child <*> lift boom
    _ <- try @FxException (runFx body)
    fxCleaned <- pollUntil 2000000 (readIORef fxCleanedRef)
    fxCleaned `shouldBe` True

  it "Fx await after cancel matches async wait after cancel" do
    asyncCleanedRef <- newIORef False
    fxCleanedRef <- newIORef False
    a <- A.async (threadDelay 5000000 `finally` writeIORef asyncCleanedRef True)
    threadDelay 100000
    A.cancel a
    asyncRes <- A.waitCatch a
    case asyncRes of
      Left _ -> pure ()
      Right () -> expectationFailure "async wait after cancel returned normally"
    asyncCleaned <- readIORef asyncCleanedRef
    asyncCleaned `shouldBe` True
    let scope :: InternalScope.Scope IO Void ()
        scope = do
          _ <- InternalScope.acquire (pure () :: Internal.Fx IO () Void ())
          _ <- InternalScope.registerRelease
            ( (Internal.runTotalIO $ \_ -> writeIORef fxCleanedRef True) :: Internal.Fx IO () Void ()
            )
          pure ()
        child :: Internal.Fx IO () Void ()
        child = InternalScope.scoping scope (Internal.runTotalIO (\_ -> threadDelay 5000000))
        body :: Internal.Fx IO () Void ()
        body = do
          fut <- async child
          Internal.runTotalIO $ \_ -> threadDelay 100000
          cancel fut
          await fut
    fxRes <- try @Internal.FxException (Internal.runFxIO body)
    case fxRes of
      Left (Internal.FxException _ (Internal.AsyncFxExceptionReason _) _) -> pure ()
      Left exc -> expectationFailure ("Unexpected failure: " ++ show exc)
      Right () -> expectationFailure "Fx await after cancel returned normally"
    fxCleaned <- readIORef fxCleanedRef
    fxCleaned `shouldBe` True

  it "Fx race matches async race on loser cleanup" do
    asyncCleanedRef <- newIORef False
    fxCleanedRef <- newIORef False
    asyncRes <-
      A.race
        ((threadDelay 5000000 `finally` writeIORef asyncCleanedRef True) >> pure ("slow" :: String))
        (threadDelay 100000 >> pure ("winner" :: String))
    asyncRes `shouldBe` Right "winner"
    asyncCleaned <- pollUntil 2000000 (readIORef asyncCleanedRef)
    asyncCleaned `shouldBe` True
    let scope :: Scope IO Void ()
        scope = do
          _ <- acquire (pure () :: Fx IO () Void ())
          _ <- registerRelease
            ( (runTotalIO $ \_ -> writeIORef fxCleanedRef True) :: Fx IO () Void ()
            )
          pure ()
        slow :: Fx IO () Void String
        slow = scoping scope (runTotalIO (\_ -> threadDelay 5000000 >> pure "slow"))
        fast :: Fx IO () Void String
        fast = runTotalIO (\_ -> threadDelay 100000 >> pure "winner")
        body :: Fx IO () Void String
        body = concurrently $ \lift -> lift slow <|> lift fast
    fxRes <- runFx body
    fxRes `shouldBe` "winner"
    fxCleaned <- pollUntil 2000000 (readIORef fxCleanedRef)
    fxCleaned `shouldBe` True

  it "Fx runs under IOSim for pure values" do
    let simRes :: Int
        simRes = runSimOrThrow (Internal.runFxM (pure 42 :: Internal.Fx (IOSim s) () Void Int))
    simRes `shouldBe` 42

  it "Fx concurrently races under IOSim" do
    let body :: Internal.Fx (IOSim s) () Void String
        body = InternalConc.concurrently $ \lift -> lift slow <|> lift fast
          where
            slow :: Internal.Fx (IOSim s) () Void String
            slow = Internal.runTotalIO (\_ -> Timer.threadDelay 1000000 >> pure "slow")
            fast :: Internal.Fx (IOSim s) () Void String
            fast = pure "winner"
        simRes :: String
        simRes = runSimOrThrow (Internal.runFxM body)
    simRes `shouldBe` "winner"

  it "Fx scoping releases under IOSim" do
    let simRes :: Either String Int
        simRes = runSimOrThrow (Internal.runFxM (Internal.exposeErr (InternalScope.scoping scope body) :: Internal.Fx (IOSim s) () Void (Either String Int)))
          where
            scope :: InternalScope.Scope (IOSim s) String Int
            scope = do
              a <- InternalScope.acquire (pure 1 :: Internal.Fx (IOSim s) () String Int)
              _ <- InternalScope.registerRelease (pure () :: Internal.Fx (IOSim s) () String ())
              pure a
            body :: Internal.Fx (IOSim s) Int String Int
            body = Internal.throwErr "boom"
    simRes `shouldBe` Left "boom"

  -- RunState protocol is pinned through observable behavior, not the
  -- registry internals: normal forks complete ("await on a pure future
  -- returns its value", "README Quick Start"), body-phase forks during
  -- teardown are refused ("fork during teardown does not outlive the
  -- run"), and cleanup-phase forks run inline ("a release that fans out
  -- during teardown still completes"). A closed registry has no public
  -- handle, so there is no behavior to pin for forking after close.

data PlainException = PlainException
  deriving stock (Show, Typeable)

instance Exception PlainException

-- the README example

data Connection = Connection

data User = User String
  deriving stock (Eq, Show)

data Env = Env {dbConn :: Connection, apiKey :: String}

data Err = ApiError String | DbError SomeException | IOError SomeException
  deriving stock Show

connectDb :: String -> Fx IO () Err Connection
connectDb _ = pure Connection

closeDb :: Fx IO Connection Err ()
closeDb = pure ()

readApiKey :: FilePath -> Fx IO () Err String
readApiKey _ = pure "key"

queryUser :: Connection -> Int -> IO User
queryUser _ n = pure (User ("User " ++ show n))

env :: Scope IO Err Env
env = do
  conn <-
    releasing closeDb $
      acquire (connectDb "postgres://localhost/mydb")
  key <-
    acquire (readApiKey "config.txt")
  pure $ Env conn key

fetchUser :: Int -> Fx IO Env Err User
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

testException :: Fx IO () Void a -> (FxException -> Bool) -> IO ()
testException fx validateExc = do
  res <- try @FxException $ runFx $ fx
  case res of
    Left exc ->
      if validateExc exc
        then return ()
        else expectationFailure (show exc)
    Right _ -> expectationFailure "No exception"
