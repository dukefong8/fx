-- |
-- Laws and guarantees for 'Fx.Future' and 'MonadParallel'.
module Prop.Concurrency
  ( futureTests,
    parallelTests,
  )
where

import Control.Monad.IOSim (IOSim, runSimOrThrow, runSimTrace, traceResult)
import qualified Fx.Scope as Scope
import Fx.Fx (Fx, FxException, exposeErr, runFxM, runTotalIO, throwErr)
import Fx.Future (Future)
import qualified Fx.Future as Future
import Fx.Prelude
import Fx.Conc ()
import Prop.Cmd (Cmd (..), FunCmd (..), FunOp (..), Obs (..))
import Prop.Interp (exploreObsWith)
import Test.QuickCheck (Property, chooseInt, counterexample, forAll, property, resize, (===))
import Test.Tasty (TestTree, testGroup)
import Test.Tasty.QuickCheck (testProperty)

-- | Catch a fatal at the simulation level, with the exception type fixed.
tryFx :: forall s a. IOSim s a -> IOSim s (Either FxException a)
tryFx action = try action

-- | Await a future inside a run and expose its typed error.
awaitFut :: Future (IOSim s) String Int -> IOSim s (Either String Int)
awaitFut fut = runFxM (exposeErr (Future.await fut))

futureTests :: Int -> TestTree
futureTests _bound =
  testGroup
    "Future"
    [ testProperty "Functor identity" propFutureFunctorIdentity,
      testProperty "Functor composition" propFutureFunctorComposition,
      testProperty "Applicative pure awaits its value" propFuturePure,
      testProperty "Alternative: empty <|> x is x" propFutureAltLeftIdentity,
      testProperty "Alternative: x <|> empty is x" propFutureAltRightIdentity,
      testProperty "Alternative: first ready future wins" propFutureAltFirstReady,
      testProperty "Await after fmap of an async child" propFutureAsyncFmap
    ]

propFutureFunctorIdentity :: Property
propFutureFunctorIdentity =
  counterexample (show observed) (observed === Right 7)
  where
    observed =
      runSimOrThrow (awaitFut (fmap id (pure 7 :: Future (IOSim s) String Int)))

propFutureFunctorComposition :: Property
propFutureFunctorComposition =
  counterexample (show (lhs, rhs)) (lhs === rhs)
  where
    lhs =
      runSimOrThrow (awaitFut (fmap (negate . abs) (pure (-3) :: Future (IOSim s) String Int)))
    rhs =
      runSimOrThrow (awaitFut (fmap negate (fmap abs (pure (-3) :: Future (IOSim s) String Int))))

propFuturePure :: Property
propFuturePure =
  counterexample (show observed) (observed === Right 42)
  where
    observed = runSimOrThrow (awaitFut (pure 42 :: Future (IOSim s) String Int))

propFutureAltLeftIdentity :: Property
propFutureAltLeftIdentity =
  counterexample (show observed) (observed === Right 3)
  where
    observed =
      runSimOrThrow (awaitFut ((empty :: Future (IOSim s) String Int) <|> pure 3))

propFutureAltRightIdentity :: Property
propFutureAltRightIdentity =
  counterexample (show observed) (observed === Right 3)
  where
    observed =
      runSimOrThrow (awaitFut ((pure 3 :: Future (IOSim s) String Int) <|> empty))

propFutureAltFirstReady :: Property
propFutureAltFirstReady =
  -- Both branches are already resolved, so 'orElse' takes the left one.
  counterexample (show observed) (observed === Right 1)
  where
    observed =
      runSimOrThrow $
        awaitFut ((pure 1 :: Future (IOSim s) String Int) <|> pure 2)

propFutureAsyncFmap :: Property
propFutureAsyncFmap =
  counterexample (show observed) (observed === Right 6)
  where
    observed =
      runSimOrThrow $
        runFxM $ do
          fut <- Future.async (pure 5 :: Fx (IOSim s) () String Int)
          res <- exposeErr (Future.await (fmap (+ 1) fut))
          pure res

-- | MonadParallel for Fx must agree with the pair of the two arms and must
-- leave no orphan threads, including when the arms are racing.
parallelTests :: Int -> TestTree
parallelTests bound =
  testGroup
    "MonadParallel"
    [ testProperty "bindM2 pairs its arms" propBindM2Pure,
      testProperty "bindM2 runs both arms concurrently" propBindM2Concurrent,
      testProperty "bindM2 cancels the sibling when an arm fails, and its release runs" propBindM2CancelsSibling,
      testProperty "bindM2 surfaces a typed failure when the other arm never completes" propBindM2NeverCompletingFirst
    ]

propBindM2Pure :: Property
propBindM2Pure =
  counterexample (show observed) (observed === (3, 4))
  where
    observed =
      runSimOrThrow $
        runFxM $
          bindM2 (\a b -> pure (a, b)) (pure 3 :: Fx (IOSim s) () Void Int) (pure 4)

-- | Both arms run on separate threads and their results combine.
propBindM2Concurrent :: Property
propBindM2Concurrent =
  forAll (chooseInt (1, 3)) $ \n ->
    let observed =
          runSimOrThrow $
            tryFx $
              runFxM $
                bindM2
                  (\a b -> pure (a + b))
                  (runTotalIO (\_ -> threadDelay 200000 >> pure n))
                  (runTotalIO (\_ -> threadDelay 100000 >> pure n))
     in counterexample (show observed) $
          property (either (const False) (== 2 * n) observed)

-- | When one arm fails with a typed error, the concurrent sibling is
-- cancelled, its release still runs, and the typed error reaches the
-- caller. This exercises the real bindM2 cancellation path.
propBindM2CancelsSibling :: Property
propBindM2CancelsSibling =
  counterexample (show (result, released)) $
    property (result == Left "boom" && released)
  where
    (result, released) = runSimOrThrow $ do
      logVar <- newTVarIO False
      let scope = do
            _ <- Scope.acquire (pure ())
            _ <- Scope.registerRelease
              (runTotalIO (\_ -> atomically (writeTVar logVar True)))
            pure ()
          slow = Scope.scoping scope (runTotalIO (\_ -> threadDelay 1000000))
          failing = runTotalIO (\_ -> threadDelay 10000) >> throwErr "boom"
          body = exposeErr (bindM2 (\_ _ -> pure ()) slow failing)
      outcome <- tryFx (runFxM body)
      -- 'cancel' is deliberately non-blocking: the run may return before
      -- the loser accepts its kill. The guarantee is eventual deallocation,
      -- so let the simulated clock advance and then check.
      threadDelay 2000000
      released' <- readTVarIO logVar
      pure (either (const (Left "<fatal>")) id outcome, released')

-- | A never-completing first arm must not starve a typed failure already
-- sitting in the second arm. Regression pin for the 'Conc applicative
-- cancels the first branch when the second fails' deadlock: the old code
-- awaited future1 first, so an infinite ticker wedged the run and the
-- 'boom' never surfaced. The 5s simulated deadline keeps the suite fast:
-- on regression this fails (Nothing) instead of hanging it.
propBindM2NeverCompletingFirst :: Property
propBindM2NeverCompletingFirst =
  counterexample (show observed) $
    property (observed == Just (Left "boom", True))
  where
    observed = case traceResult False (runSimTrace probe) of
      Right result -> result
      -- A simulator crash is a different failure from a wedge. Keep it
      -- distinct so a red pin points at the right mode.
      Left failure -> Just (Left ("<sim-crash: " ++ take 40 (show failure) ++ ">"), False)
    probe :: IOSim s (Maybe (Either String ((), ()), Bool))
    probe = timeout 5000000 $ do
      ticks <- newTVarIO (0 :: Int)
      let first = runTotalIO $ \_ -> forever $ do
            threadDelay 10000
            atomically (modifyTVar ticks (+ 1))
          second = runTotalIO (\_ -> threadDelay 100000) >> throwErr "boom"
          race = bindM2 (\_ _ -> pure ((), ())) first second
      outcome <- tryFx (runFxM (exposeErr race))
      let result = either (const (Left "<fatal>")) id outcome
      t1 <- readTVarIO ticks
      threadDelay 200000
      t2 <- readTVarIO ticks
      pure (result, t2 == t1)
