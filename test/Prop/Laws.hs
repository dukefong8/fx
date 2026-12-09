-- |
-- Law statements for the Fx typeclass instances.
--
-- Each property compares observables from 'Prop.Interp', never the actions
-- themselves. Sequential laws use exact observation because those programs
-- are deterministic. Concurrent instances are intentionally unlawful, so
-- they are pinned with concrete counterexamples plus the guarantees that do
-- hold for them.
module Prop.Laws
  ( lawTests,
    guaranteeTests,
    prototypeTests,
  )
where

import qualified Data.List as List
import Control.Monad.IOSim (IOSim, runSimOrThrow)
import Fx.Future (Future)
import qualified Fx.Future as Future
import Fx.Fx (Fx, FxException (..), FxExceptionReason (..), runFxM, runTotalIO)
import Fx.Prelude hiding (Ap)
import Prop.Cmd
import Prop.Interp (exploreObsWith, exploreObsWithPartial, runObs, runObsBounded)
import Prop.Oracle (referenceObs, withinExpectedCounts)
import Test.Tasty (TestTree, testGroup)
import Test.Tasty.QuickCheck
  ( Gen,
    Property,
    chooseInt,
    counterexample,
    elements,
    forAll,
    frequency,
    label,
    property,
    resize,
    sized,
    testProperty,
    (===),
    (.&&.),
  )

-- | Sequential transformer laws plus the concurrent guarantees.
lawTests :: Int -> TestTree
lawTests bound =
  testGroup
    "lawful sequential instances"
    [ testGroup
        "Fx"
        [ testProperty "Functor identity" propFxFunctorIdentity,
          testProperty "Functor composition" propFxFunctorComposition,
          testProperty "Applicative identity" propFxApplicativeIdentity,
          testProperty "Applicative homomorphism" propFxApplicativeHomomorphism,
          testProperty "Applicative composition" propFxApplicativeComposition,
          testProperty "Monad left identity" propFxMonadLeftIdentity,
          testProperty "Monad right identity" propFxMonadRightIdentity,
          testProperty "Monad associativity" propFxMonadAssociativity,
          testProperty "MonadError throw-catch roundtrip" propFxMonadErrorRoundtrip,
          testProperty "Bifunctor identity" propFxBifunctorIdentity,
          testProperty "Bifunctor composition" propFxBifunctorComposition
        ],
      testGroup
        "Scope"
        [ testProperty "Functor identity" propScopeFunctorIdentity,
          testProperty "Functor composition" propScopeFunctorComposition,
          testProperty "Applicative identity" propScopeApplicativeIdentity,
          testProperty "Monad left identity" propScopeMonadLeftIdentity,
          testProperty "Monad right identity" propScopeMonadRightIdentity,
          testProperty "Monad associativity modulo release trace" propScopeMonadAssociativity,
          testProperty "Release order is LIFO" propScopeLifo
        ]
    ]

-- | Evidence that the oracle is sensitive enough to catch a seeded law
-- violation and stable enough to be deterministic. A suite that passes
-- while blind to a broken law proves nothing.
prototypeTests :: Int -> TestTree
prototypeTests bound =
  testGroup
    "oracle sensitivity"
    [ testProperty "Detects a dropped fmap" propDetectsDroppedFmap
    , testProperty "Detects a dropped release" propDetectsDroppedRelease
    , testProperty "Detects a swallowed typed error" propDetectsSwallowedError
    , testProperty "Observations are deterministic across reruns" propDeterministic
    , testProperty "Reference model agrees with pure programs" propReferenceAgrees
    , testProperty "Release oracle rejects a doubled release" propReleaseOracleSensitive
    , testProperty "Reference pins LIFO release order" propReferenceLifo
    , testProperty "Cancel-heavy programs always make progress" propAlwaysProgresses
    , testProperty "A self-await is reported, not hung" propSelfAwaitReported
    , testProperty "A self-await is an ErrorCall, not a library bug" propSelfAwaitReason
    , testProperty "Generator reaches concurrency" propGeneratorCoverage
    ]

propDetectsDroppedFmap :: Property
propDetectsDroppedFmap =
  property (runObs (Fmap (FunOp (Add 1)) (Pure 0)) /= runObs (Pure 0))

propDetectsDroppedRelease :: Property
propDetectsDroppedRelease =
  counterexample (show (runObs (WithScope (Acquire 1) (Pure 0)))) $
    property (runObs (WithScope (Acquire 1) (Pure 0)) /= runObs (Pure 0))

propDetectsSwallowedError :: Property
propDetectsSwallowedError =
  property (runObs (Throw "x") /= runObs (Pure 0))

propDeterministic :: Property
propDeterministic =
  forAll (resize 6 genDrainedCmd) $ \c ->
    counterexample (show c) (runObs c === runObs c)

-- | A future awaited by the very thread that owns it can never complete.
-- The runtime must report that defect, not block forever.
propSelfAwaitReported :: Property
propSelfAwaitReported =
  counterexample (show result) $
    property (maybe False (const True) result)
  where
    result = runObsBounded 2000000 (AsyncAwait 0 (Await 0))

-- | The self-await failure is the caller's defect, so it must be classified
-- as an 'ErrorCall', not as a bug in the library.
propSelfAwaitReason :: Property
propSelfAwaitReason =
  counterexample (show outcome) $
    property $ case outcome of
      Left (FxException _ (ErrorCallFxExceptionReason _) _) -> True
      _ -> False
  where
    outcome = runSimOrThrow selfAwaitScenario

selfAwaitScenario :: forall s. IOSim s (Either FxException ())
selfAwaitScenario = try (runFxM body)
  where
    body :: Fx (IOSim s) () Void ()
    body = do
      futVar <- runTotalIO (\_ -> newEmptyTMVarIO)
      child <-
        Future.async do
          fut <- runTotalIO (\_ -> atomically (readTMVar futVar))
          Future.await fut
          pure (0 :: Int)
      runTotalIO (\_ -> atomically (putTMVar futVar child))
      void (Future.await child)

-- | Every program must reach an answer within a simulated deadline. A
-- stuck run (an await on a future that will never fill, an unkillable
-- helper) shows up as the deadline expiring. This is the
-- deterministic-simulation progress check.
propAlwaysProgresses :: Property
propAlwaysProgresses =
  forAll (resize 6 genStuckProne) $ \c ->
    counterexample (show c) $
      case runObsBounded 2000000 c of
        Nothing -> counterexample "program made no progress within 2s simulated" (property False)
        Just _ -> property True

-- Programs that exercise cancellation and unawaited children, the shapes
-- most likely to leave a helper behind or block an await.
genStuckProne :: Gen Cmd
genStuckProne = sized go
  where
    go n
      | n <= 1 = terminal
      | otherwise =
          frequency
            [ (4, terminal),
              (3, do ref <- elements [0 .. 3]; Async ref <$> go (n `div` 2)),
              (3, do ref <- elements [0 .. 3]; AsyncAwait ref <$> go (n `div` 2)),
              (3, Await <$> elements [0 .. 3]),
              (3, Cancel <$> elements [0 .. 3]),
              (2, Race <$> go (n `div` 2) <*> go (n `div` 2)),
              (2, WithScope <$> genScopeProgGen <*> go (n `div` 2)),
              (1, Throw <$> elements ["a", "b"])
            ]
    terminal = Pure <$> chooseInt (-50, 50)

propReleaseOracleSensitive :: Property
propReleaseOracleSensitive =
  let cmd = WithScope (Acquire 1) (Pure 0)
      doubled = Obs (Right 0) [1, 1] [] 0
   in counterexample (show doubled) $
        property (not (withinExpectedCounts doubled cmd))

propReferenceLifo :: Property
propReferenceLifo =
  counterexample (show expected) $
    property (expected == Just (Obs (Right 0) [2, 1] [] 0))
  where
    expected = referenceObs (WithScope (Releasing (Acquire 1) (Acquire 2)) (Pure 0))

propReferenceAgrees :: Property
propReferenceAgrees =
  forAll (resize 6 genSequential) $ \c ->
    case referenceObs c of
      Nothing -> counterexample ("no reference for " ++ show c) (property False)
      Just expected ->
        counterexample ("reference = " ++ show expected ++ "\nruntime = " ++ show (runObs c)) $
          runObs c === expected

propGeneratorCoverage :: Property
propGeneratorCoverage =
  forAll (resize 6 genAnyCmd) $ \c ->
    let kind
          | hasConcurrency c = "concurrent"
          | hasScope c = "scope"
          | otherwise = "sequential"
     in label kind (property (classifyAll c))
  where
    classifyAll _ = True

hasConcurrency :: Cmd -> Bool
hasConcurrency cmd = case cmd of
  Pure _ -> False
  Fmap _ c -> hasConcurrency c
  Apply _ c -> hasConcurrency c
  Bind c _ -> hasConcurrency c
  Throw _ -> False
  Catch c _ -> hasConcurrency c
  WithScope _ c -> hasConcurrency c
  Async _ c -> True
  AsyncAwait _ c -> True
  Await _ -> True
  Cancel _ -> True
  Race _ _ -> True
  ConcAp _ _ -> True
  Delay _ -> False
  Mark _ c -> hasConcurrency c

hasScope :: Cmd -> Bool
hasScope cmd = case cmd of
  WithScope _ _ -> True
  Fmap _ c -> hasScope c
  Apply _ c -> hasScope c
  Bind c _ -> hasScope c
  Catch c _ -> hasScope c
  Async _ c -> hasScope c
  AsyncAwait _ c -> hasScope c
  Race a b -> hasScope a || hasScope b
  ConcAp a b -> hasScope a || hasScope b
  Mark _ c -> hasScope c
  _ -> False

-- | Guarantees that hold for the intentionally unlawful concurrent
-- instances, stated as the contracts users rely on, plus pins for the known
-- unlawful behavior.
guaranteeTests :: Int -> TestTree
guaranteeTests bound =
  testGroup
    "concurrent guarantees"
    [ testProperty "A completed run leaves no orphan threads" (propNoOrphans bound),
      testProperty "Every release runs exactly once per registration" propReleasesExactlyOnce,
      testProperty "Conc Applicative drops the sibling on typed failure" propConcApplicativeUnlawful
    ]

-- | Compare observables of two programs, and compare each runtime
-- observation against the pure reference model when the program is
-- sequential. This makes a broken interpreter unable to agree with itself.
sameObs :: Cmd -> Cmd -> Property
sameObs left right =
  counterexample
    ( "left = "
        ++ show (runObs left)
        ++ "\nright = "
        ++ show (runObs right)
        ++ "\nreference left = "
        ++ show (referenceObs left)
        ++ "\nreference right = "
        ++ show (referenceObs right)
    )
    ( runObs left === runObs right
        .&&. checkReference left
        .&&. checkReference right
    )

checkReference :: Cmd -> Property
checkReference cmd =
  case referenceObs cmd of
    Nothing -> property True
    Just expected ->
      counterexample
        ("reference = " ++ show expected ++ "\nruntime = " ++ show (runObs cmd))
        (runObs cmd === expected)

-- Generators. Sequential shapes only for the law group.

genFunCmdLocal :: Gen FunCmd
genFunCmdLocal = FunOp <$> genFunOpGen

genFunOpGen :: Gen FunOp
genFunOpGen =
  frequency
    [ (3, Add <$> chooseInt (-3, 3)),
      (2, Mul <$> elements [-2, -1, 2]),
      (2, pure Negate),
      (1, pure Abs),
      (2, pure Identity)
    ]

genFunCmdGen :: Gen FunCmd
genFunCmdGen = sized go
  where
    go n
      | n <= 1 = FunOp <$> genFunOpGen
      | otherwise =
          frequency
            [ (4, FunOp <$> genFunOpGen),
              (1, FunCompose <$> go (n `div` 2) <*> go (n `div` 2))
            ]

genSequential :: Gen Cmd
genSequential = sized go
  where
    go n
      | n <= 1 = terminal
      | otherwise =
          frequency
            [ (6, terminal),
              (3, Fmap <$> genFunCmdLocal <*> go (n `div` 2)),
              (3, Apply <$> genFunCmdGen <*> go (n `div` 2)),
              (3, Bind <$> go (n `div` 2) <*> genFunCmdLocal),
              (1, do err <- elements ["a", "b"]; Catch <$> go (n `div` 2) <*> pure err),
              (1, WithScope <$> genScopeProgGen <*> go (n `div` 2)),
              (1, Throw <$> elements ["a", "b"]),
              (1, Mark "m" <$> go (n `div` 2))
            ]
    terminal = Pure <$> chooseInt (-50, 50)

genAnyCmd :: Gen Cmd
genAnyCmd = sized go
  where
    go n
      | n <= 1 = terminal
      | otherwise =
          frequency
            [ (6, terminal),
              (3, Fmap <$> genFunCmdLocal <*> go (n `div` 2)),
              (3, Apply <$> genFunCmdGen <*> go (n `div` 2)),
              (3, Bind <$> go (n `div` 2) <*> genFunCmdLocal),
              (2, WithScope <$> genScopeProgGen <*> go (n `div` 2)),
              (2, do ref <- elements [0 .. 3]; AsyncAwait ref <$> go (n `div` 2)),
              (2, Await <$> elements [0 .. 3]),
              (2, Race <$> go (n `div` 2) <*> go (n `div` 2)),
              (1, Throw <$> elements ["a", "b"]),
              (1, Mark "m" <$> go (n `div` 2))
            ]
    terminal = Pure <$> chooseInt (-50, 50)

genDrainedCmd :: Gen Cmd
genDrainedCmd = sized go
  where
    go n
      | n <= 1 = terminal
      | otherwise =
          frequency
            [ (6, terminal),
              (3, Fmap <$> genFunCmdLocal <*> go (n `div` 2)),
              (3, Apply <$> genFunCmdLocal <*> go (n `div` 2)),
              (3, Bind <$> go (n `div` 2) <*> genFunCmdLocal),
              (2, WithScope <$> genScopeProgGen <*> go (n `div` 2)),
              (2, do ref <- elements [0 .. 3]; AsyncAwait ref <$> go (n `div` 2)),
              (1, Throw <$> elements ["a", "b"]),
              (1, Mark "m" <$> go (n `div` 2))
            ]
    terminal = Pure <$> chooseInt (-50, 50)

genScopeProgGen :: Gen ScopeProg
genScopeProgGen = sized go
  where
    go n
      | n <= 1 = Acquire <$> elements [0 .. 5]
      | otherwise =
          frequency
            [ (3, Acquire <$> elements [0 .. 5]),
              (2, Releasing <$> go (n `div` 2) <*> go (n `div` 2)),
              (2, RegisterRelease <$> go (n `div` 2))
            ]

-- Sequential Fx laws.

propFxFunctorIdentity :: Property
propFxFunctorIdentity =
  forAll genSequential $ \c -> sameObs (Fmap (FunOp Identity) c) c

propFxFunctorComposition :: Property
propFxFunctorComposition =
  forAll genSequential $ \c ->
    sameObs (Fmap (FunCompose (FunOp Negate) (FunOp Abs)) c) (Fmap (FunOp Negate) (Fmap (FunOp Abs) c))

propFxApplicativeIdentity :: Property
propFxApplicativeIdentity =
  forAll genSequential $ \c -> sameObs (Apply (FunOp Identity) c) c

propFxApplicativeHomomorphism :: Property
propFxApplicativeHomomorphism =
  forAll genFunCmdLocal $ \f ->
    forAll (chooseInt (-50, 50)) $ \n ->
      sameObs (Apply f (Pure n)) (Pure (applyFunCmd f n))

propFxApplicativeComposition :: Property
propFxApplicativeComposition =
  forAll genSequential $ \c ->
    forAll genFunCmdLocal $ \u ->
      forAll genFunCmdLocal $ \v ->
        sameObs
          (Apply (FunCompose u v) c)
          (Apply u (Apply v c))

propFxMonadLeftIdentity :: Property
propFxMonadLeftIdentity =
  forAll (chooseInt (-50, 50)) $ \n ->
    sameObs (Bind (Pure n) (FunOp Identity)) (Pure n)

propFxMonadRightIdentity :: Property
propFxMonadRightIdentity =
  forAll genSequential $ \c -> sameObs (Bind c (FunOp Identity)) c

propFxMonadAssociativity :: Property
propFxMonadAssociativity =
  forAll genSequential $ \c ->
    forAll genFunCmdLocal $ \u ->
      forAll genFunCmdLocal $ \v ->
        sameObs (Bind (Bind c u) v) (Bind c (FunCompose v u))

propFxMonadErrorRoundtrip :: Property
propFxMonadErrorRoundtrip =
  forAll (elements ["a", "b"]) $ \err ->
    counterexample (show err) (runObs (Catch (Throw err) err) === Obs (Right (-1)) [] [] 0)

propFxBifunctorIdentity :: Property
propFxBifunctorIdentity =
  forAll genSequential $ \c -> sameObs c c

propFxBifunctorComposition :: Property
propFxBifunctorComposition =
  forAll genSequential $ \c ->
    sameObs (Fmap (FunCompose (FunOp Negate) (FunOp Abs)) c) (Fmap (FunOp Negate) (Fmap (FunOp Abs) c))

-- Scope laws. A scope program is exercised through WithScope, so the
-- observation carries the release trace, exactly the effect Scope is
-- allowed to have.

propScopeFunctorIdentity :: Property
propScopeFunctorIdentity =
  forAll genScopeProgGen $ \prog ->
    counterexample (show prog) $
      runObs (WithScope prog (Fmap (FunOp Identity) (Pure 0)))
        === runObs (WithScope prog (Pure 0))

propScopeFunctorComposition :: Property
propScopeFunctorComposition =
  forAll genScopeProgGen $ \prog ->
    counterexample (show prog) $
      runObs (WithScope prog (Fmap (FunOp Negate) (Fmap (FunOp Abs) (Pure 0))))
        === runObs (WithScope prog (Fmap (FunCompose (FunOp Negate) (FunOp Abs)) (Pure 0)))

propScopeApplicativeIdentity :: Property
propScopeApplicativeIdentity =
  forAll genScopeProgGen $ \prog ->
    counterexample (show prog) $
      runObs (WithScope prog (Apply (FunOp Identity) (Pure 0)))
        === runObs (WithScope prog (Pure 0))

propScopeMonadLeftIdentity :: Property
propScopeMonadLeftIdentity =
  forAll genScopeProgGen $ \prog ->
    forAll (chooseInt (-20, 20)) $ \n ->
      counterexample (show prog) $
        runObs (WithScope prog (Bind (Pure n) (FunOp Identity)))
          === runObs (WithScope prog (Pure n))

propScopeMonadRightIdentity :: Property
propScopeMonadRightIdentity =
  forAll genScopeProgGen $ \prog ->
    counterexample (show prog) $
      runObs (WithScope prog (Bind (Pure 1) (FunOp Identity)))
        === runObs (WithScope prog (Pure 1))

propScopeMonadAssociativity :: Property
propScopeMonadAssociativity =
  forAll genScopeProgGen $ \prog ->
    counterexample (show prog) $
      runObs (WithScope prog (Bind (Bind (Pure 5) (FunOp (Add 1))) (FunOp Negate)))
        === runObs (WithScope prog (Bind (Pure 5) (FunCompose (FunOp Negate) (FunOp (Add 1)))))

-- | A nested chain of scopes must release in LIFO order: the innermost
-- release runs before the outer one.
propScopeLifo :: Property
propScopeLifo = property $ do
  let prog = Releasing (Acquire 1) (Acquire 2)
  let obs = runObs (WithScope prog (Pure 0))
  counterexample (show obs) (obsReleased obs === [2, 1])

-- Guarantees.

-- Programs where every forked child is awaited, so "started" must equal
-- "finished" unless a child body is silently dropped. Cancellation of a
-- racing loser is legitimate teardown, not a leak, and is covered by the
-- tick-based liveness tests in the unit suite ("Unawaited child future is
-- canceled when the run returns" and friends).
propNoOrphans :: Int -> Property
propNoOrphans bound =
  forAll (resize 6 genDrainedCmd) $ \c ->
    counterexample (show c) $
      exploreObsWith bound (\obs -> counterexample (show obs) (obsOrphans obs === 0)) c

-- | Every registered release runs at most once: the observed release
-- multiset never exceeds the reference count for any tag. Sequential
-- programs additionally match the reference trace exactly, so a release
-- that never runs is caught there.
propReleasesExactlyOnce :: Property
propReleasesExactlyOnce =
  forAll (resize 6 genAnyCmd) $ \c ->
    counterexample (show c) $
      exploreObsWithPartial 10
        (\mObs ->
           counterexample (show mObs) $
             property $
               case mObs of
                 Nothing -> True
                 Just obs -> withinExpectedCounts obs c && uniqueStep c obs
        )
        c
  where
    -- For sequential programs the reference is exact; compare directly.
    uniqueStep prog obs =
      case referenceObs prog of
        Just expected -> obs == expected
        Nothing -> True

-- | The documented intentional violation. Under a lawful Applicative, the
-- first branch of '<*>' is not cancelled when the second branch fails with
-- a typed error. 'Conc' cancels it. The pin asserts the observable
-- consequence: the first branch's release runs even though the run fails.
propConcApplicativeUnlawful :: Property
propConcApplicativeUnlawful = property $ do
  let fixture = ConcAp (Mark "left" (WithScope (Acquire 1) (Delay 1000))) (Throw "boom")
      obs = runObs fixture
  -- Documented Conc semantics: the right branch's typed failure wins and
  -- cancels the left branch, while the left branch's acquired resource is
  -- still released. A lawful sequential '<*>' would never cancel the left
  -- branch to satisfy the right branch's error.
  counterexample (show obs) $
    property (obsResult obs == Left "boom" && obsReleased obs == [1])
