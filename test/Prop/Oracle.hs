-- |
-- Reference model for the sequential slice of the 'Cmd' language.
--
-- The model is pure: it computes the expected 'Obs' without running
-- anything. Sequential laws compare the runtime observation against this
-- model, so a broken interpreter (one that silently agrees with itself)
-- cannot pass the suite. Commands with concurrency are left to the weaker
-- guarantees in 'Prop.Laws'.
module Prop.Oracle
  ( referenceObs,
    expectedReleaseCounts,
    withinExpectedCounts,
  )
where

import qualified Data.List as List
import Fx.Prelude hiding (Ap)
import Prop.Cmd

-- | Expected observation of a sequential program, or 'Nothing' when the
-- program contains concurrency and therefore has no single reference
-- behavior.
referenceObs :: Cmd -> Maybe Obs
referenceObs = go
  where
    go cmd = case cmd of
      Pure n -> Just (Obs (Right n) [] [] 0)
      Fmap f c -> fmap (mapResult (applyFunCmd f)) (go c)
      Apply f c -> fmap (mapResult (applyFunCmd f)) (go c)
      Bind c f -> fmap (mapResult (applyFunCmd f)) (go c)
      Throw err -> Just (Obs (Left err) [] [] 0)
      Catch c handler ->
        case go c of
          Just (Obs (Left err) released marks 0)
            | err == handler -> Just (Obs (Right (-1)) released marks 0)
          other -> other
      Delay _ -> Just (Obs (Right 0) [] [] 0)
      Mark label c -> fmap (\obs -> obs {obsMarks = label : obsMarks obs}) (go c)
      WithScope prog body ->
        fmap
          (\obs -> obs {obsReleased = obsReleased obs ++ scopeReleases prog})
          (go body)
      Async _ _ -> Nothing
      AsyncAwait _ _ -> Nothing
      Await _ -> Nothing
      Cancel _ -> Nothing
      Race _ _ -> Nothing
      ConcAp _ _ -> Nothing

    mapResult f obs =
      obs {obsResult = fmap f (obsResult obs)}

-- | Release tags produced by a scope program, in the order the runtime
-- emits them. Nested scopes release inner before outer, and a registered
-- release runs before the inner chain it wraps.
scopeReleases :: ScopeProg -> [Int]
scopeReleases prog = case prog of
  Acquire tag -> [tag]
  Releasing inner release -> scopeReleases release ++ scopeReleases inner
  RegisterRelease inner -> primaryTag inner : scopeReleases inner

primaryTag :: ScopeProg -> Int
primaryTag prog = case prog of
  Acquire tag -> tag
  Releasing inner _ -> primaryTag inner
  RegisterRelease inner -> primaryTag inner

-- | Upper bound on how many times each tag may be released across every
-- branch of a program, including branches a race may cancel. Each acquire
-- and each registered release contributes one occurrence.
expectedReleaseCounts :: Cmd -> [(Int, Int)]
expectedReleaseCounts cmd =
  [ (tag, List.length (List.filter (== tag) tags))
    | tag <- List.nub tags
  ]
  where
    tags = allReleaseTags cmd

allReleaseTags :: Cmd -> [Int]
allReleaseTags cmd = case cmd of
  Pure _ -> []
  Fmap _ c -> allReleaseTags c
  Apply _ c -> allReleaseTags c
  Bind c _ -> allReleaseTags c
  Throw _ -> []
  Catch c _ -> allReleaseTags c
  WithScope prog c -> scopeTags prog ++ allReleaseTags c
  Async _ c -> allReleaseTags c
  AsyncAwait _ c -> allReleaseTags c
  Await _ -> []
  Cancel _ -> []
  Race a b -> allReleaseTags a ++ allReleaseTags b
  ConcAp a b -> allReleaseTags a ++ allReleaseTags b
  Delay _ -> []
  Mark _ c -> allReleaseTags c
  where
    scopeTags prog = case prog of
      Acquire tag -> [tag]
      Releasing inner release -> scopeTags inner ++ scopeTags release
      RegisterRelease inner -> primaryTag inner : scopeTags inner

-- | True when every observed tag occurs no more often than the reference
-- says a registered release for that tag can. This is exactly-once per
-- registered release, allowing a cancelled branch to release fewer times.
withinExpectedCounts :: Obs -> Cmd -> Bool
withinExpectedCounts obs cmd =
  List.all checkTag (expectedReleaseCounts cmd)
  where
    observed = obsReleased obs
    checkTag (tag, allowed) =
      List.length (List.filter (== tag) observed) <= allowed
