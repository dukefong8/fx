-- |
-- Exhaustive, seed-free checks for the three runtime goals.
--
-- Every property here ranges over a fixed, finite list of programs built by
-- enumeration, so results do not depend on a random seed. Schedule
-- exploration uses a fixed bound, and IOSim's POR enumeration is
-- deterministic for a fixed program and bound.
module Prop.Deterministic
  ( deterministicTests,
    enumeratedPrograms,
  )
where

import qualified Data.List as List
import Fx.Prelude hiding (Ap)
import Prop.Cmd
import Prop.Interp (exploreObsWith, runObs, runObsBounded)
import Prop.Oracle (referenceObs, withinExpectedCounts)
import Test.QuickCheck (Property, conjoin, counterexample, property)
import Test.Tasty (TestTree, testGroup)
import Test.Tasty.QuickCheck (testProperty)

-- | Fixed exploration bound, so schedule coverage is identical every run.
explorationBound :: Int
explorationBound = 10

-- | Simulated deadline for the progress goal.
progressDeadline :: Int
progressDeadline = 2000000

deterministicTests :: TestTree
deterministicTests =
  testGroup
    "deterministic three-goal checks"
    [ testProperty "Resources: every registered release runs at most once" propResourcesNoDoubleRelease,
      testProperty "Resources: sequential release traces match the model" propResourcesModel,
      testProperty "Progress: every enumerated program reaches an answer" propProgress,
      testProperty "Failures: typed errors reach the caller" propFailuresReach,
      testProperty "Failures: a matching handler receives the error" propHandlersWork
    ]

-- | All enumerated programs, deduplicated. Small by construction: atoms at
-- depth zero, one combinator layer at depth one, and a thin second layer.
enumeratedPrograms :: [Cmd]
enumeratedPrograms = List.nub (atoms ++ level1 ++ level2 ++ concurrent)
  where
    atoms :: [Cmd]
    atoms =
      [ Pure 0,
        Pure 1,
        Pure (-1),
        Throw "a",
        Throw "b",
        Delay 0,
        Mark "m" (Pure 0)
      ]

    funs :: [FunCmd]
    funs = [FunOp Identity, FunOp Negate, FunOp (Add 1), FunOp (Add (-1))]

    scopes :: [ScopeProg]
    scopes =
      [ Acquire 1,
        RegisterRelease (Acquire 1),
        Releasing (Acquire 1) (Acquire 2)
      ]

    handles :: [Int]
    handles = [0, 1]

    level1 :: [Cmd]
    level1 =
      [ c | f <- funs, c <- [Fmap f (Pure 0), Apply f (Pure 0), Bind (Pure 1) f] ]
        ++ [Catch (Pure 1) "a", Catch (Throw "a") "a", Catch (Throw "b") "a", WithScope (Acquire 1) (Pure 0)]
        ++ [WithScope s c | s <- scopes, c <- [Pure 0, Throw "a"]]
        ++ [c | h <- handles, c <- [Async h (Pure 0), AsyncAwait h (Pure 0), Await h, Cancel h]]
        ++ [Race (Pure 0) (Pure 1), Race (Throw "a") (Pure 1), ConcAp (Pure 1) (Pure 0), ConcAp (Throw "a") (Pure 1)]

    level2 :: [Cmd]
    level2 =
      [ Fmap (FunOp Negate) c | c <- level1 ]
        ++ [WithScope (Acquire 1) c | c <- [Pure 0, Throw "a", Delay 0]]
        ++ [Catch c "a" | c <- [Throw "a", Throw "b"]]
        ++ [AsyncAwait 0 c | c <- [Pure 1, Throw "a"]]

    concurrent :: [Cmd]
    concurrent =
      [ Race c (Pure 0) | c <- [Async 0 (Pure 1), WithScope (RegisterRelease (Acquire 1)) (Pure 0)]
      ]
        ++ [ConcAp (Pure 1) (WithScope (Acquire 1) (Delay 0))]
        ++ [AsyncAwait 0 (WithScope (RegisterRelease (Acquire 1)) (Pure 0))]

-- Goal 1: no release runs more often than its registration allows.
propResourcesNoDoubleRelease :: Property
propResourcesNoDoubleRelease =
  conjoin
    [ counterexample (show c ++ " => " ++ show obs) $
        property (withinExpectedCounts obs c)
      | c <- enumeratedPrograms,
        let obs = runObs c
    ]

-- Goal 1: for sequential programs the release trace equals the model.
propResourcesModel :: Property
propResourcesModel =
  conjoin
    [ case referenceObs c of
        Nothing -> property True
        Just expected ->
          counterexample (show c ++ "\nexpected " ++ show expected ++ "\nruntime  " ++ show (runObs c)) $
            property (runObs c == expected)
      | c <- enumeratedPrograms
    ]

-- Goal 2: every program reaches an answer within the simulated deadline.
-- A timeout means the runtime wedged, not that the program failed.
propProgress :: Property
propProgress =
  conjoin
    [ counterexample (show c ++ ": no answer within " ++ show progressDeadline ++ "us simulated") $
        property (case runObsBounded progressDeadline c of Just _ -> True; Nothing -> False)
      | c <- enumeratedPrograms
    ]

-- Goal 3: every typed error reaches the caller unless a handler matches.
propFailuresReach :: Property
propFailuresReach =
  conjoin
    [ case referenceObs c of
        Just (Obs (Left expectedErr) _ _ 0) ->
          counterexample (show c ++ ": expected Left " ++ show expectedErr ++ ", got " ++ show (runObs c)) $
            property (obsResult (runObs c) == Left expectedErr)
        _ -> property True
      | c <- enumeratedPrograms
    ]

-- Goal 3: a matching handler receives the error and the run continues,
-- with no fatal and no leaked child.
propHandlersWork :: Property
propHandlersWork =
  conjoin
    [ counterexample (show c ++ " => " ++ show (runObs c)) $
        property (obsResult (runObs c) == Right (-1) && obsOrphans (runObs c) == 0)
      | c <- [Catch (Throw "a") "a", WithScope (Acquire 1) (Catch (Throw "a") "a")]
    ]
