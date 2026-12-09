-- |
-- Closed command AST for Fx law properties, plus generators.
--
-- Every program the suite runs is built from this AST so that shrinking
-- and the reference model have a single source of truth. The AST covers the
-- transformers Fx is built on (Functor, Applicative, Monad, MonadError),
-- scope structure (Acquire, Releasing, RegisterRelease), and concurrency
-- (Async, Await, Cancel, Race, ConcAp).
module Prop.Cmd
  ( Cmd (..),
    FunOp (..),
    FunCmd (..),
    ScopeProg (..),
    Obs (..),
    applyFunCmd,
    showFunOp,
  )
where

import Prelude (Either, Eq, Int, Show, String, abs, div, filter, negate, otherwise, pure, show, (+), (*), (++), (<), (<=), (<$>), (<*>), (.))

import Test.QuickCheck (Arbitrary (..), Gen, chooseInt, elements, frequency, sized)

-- | Primitive pure functions. Closed so a generated command has a
-- printable name and a deterministic effect.
data FunOp
  = Add Int
  | Mul Int
  | Negate
  | Abs
  | Identity
  deriving stock (Eq, Show)

showFunOp :: FunOp -> String
showFunOp op = case op of
  Add n -> "add " ++ show n
  Mul n -> "mul " ++ show n
  Negate -> "negate"
  Abs -> "abs"
  Identity -> "id"

-- | A program that evaluates to a pure function, with composition closed
-- over it so the Functor composition law is expressible.
data FunCmd
  = FunOp FunOp
  | FunCompose FunCmd FunCmd
  deriving stock (Eq, Show)

applyFunCmd :: FunCmd -> Int -> Int
applyFunCmd (FunOp op) = runOp op
  where
    runOp = \case
      Add n -> (+ n)
      Mul n -> (* n)
      Negate -> negate
      Abs -> abs
      Identity -> \x -> x
applyFunCmd (FunCompose u v) = applyFunCmd u . applyFunCmd v

-- | Scope construction steps. Each 'Acquire' carries the tag recorded in
-- the release log, so the oracle can compare ordered release traces.
data ScopeProg
  = Acquire Int
  | Releasing ScopeProg ScopeProg
  | RegisterRelease ScopeProg
  deriving stock (Eq, Show)

-- | A whole Fx program.
--
-- 'Mark' records a side effect into the run's mark log, so branches that
-- ran are visible even when their result is discarded.
data Cmd
  = Pure Int
  | Fmap FunCmd Cmd
  | Apply FunCmd Cmd
  | Bind Cmd FunCmd
  | Throw String
  | Catch Cmd String
  | WithScope ScopeProg Cmd
  | Async Int Cmd
  | AsyncAwait Int Cmd
  | Await Int
  | Cancel Int
  | Race Cmd Cmd
  | ConcAp Cmd Cmd
  | Delay Int
  | Mark String Cmd
  deriving stock (Eq, Show)

-- | Observable outcome of one run. The oracle compares exactly this.
data Obs = Obs
  { obsResult :: Either String Int,
    obsReleased :: [Int],
    obsMarks :: [String],
    obsOrphans :: Int
  }
  deriving stock (Eq, Show)

-- Generators.

genFunOpGen :: Gen FunOp
genFunOpGen =
  frequency
    [ (3, Add <$> chooseInt (-3, 3)),
      (2, Mul <$> elements [-2, -1, 2]),
      (2, pure Negate),
      (1, pure Abs),
      (2, pure Identity)
    ]

genFunCmd :: Gen FunCmd
genFunCmd = sized go
  where
    go n
      | n <= 1 = FunOp <$> genFunOpGen
      | otherwise =
          frequency
            [ (4, FunOp <$> genFunOpGen),
              (1, FunCompose <$> go (n `div` 2) <*> go (n `div` 2))
            ]

genScopeProg :: Gen ScopeProg
genScopeProg = sized go
  where
    go n
      | n <= 1 = Acquire <$> elements [0 .. 5]
      | otherwise =
          frequency
            [ (3, Acquire <$> elements [0 .. 5]),
              (2, Releasing <$> go (n `div` 2) <*> go (n `div` 2)),
              (2, RegisterRelease <$> go (n `div` 2))
            ]

-- | Sequential-only generator: no concurrency, so the observation is
-- deterministic. This is what the transformer laws use.
genSequentialCmd :: Gen Cmd
genSequentialCmd = sized go
  where
    go n
      | n <= 1 = terminal
      | otherwise =
          frequency
            [ (6, terminal),
              (3, Fmap <$> genFunCmd <*> go (n `div` 2)),
              (3, Apply <$> genFunCmd <*> go (n `div` 2)),
              (3, Bind <$> go (n `div` 2) <*> genFunCmd),
              (1, do err <- elements ["a", "b"]; Catch <$> go (n `div` 2) <*> pure err),
              (1, WithScope <$> genScopeProg <*> go (n `div` 2)),
              (1, Throw <$> elements ["a", "b"]),
              (1, Mark "m" <$> go (n `div` 2))
            ]
    terminal = Pure <$> chooseInt (-50, 50)

-- | Full generator including concurrency.
genAnyCmd :: Gen Cmd
genAnyCmd = sized go
  where
    go n
      | n <= 1 = terminal
      | otherwise =
          frequency
            [ (6, terminal),
              (3, Fmap <$> genFunCmd <*> go (n `div` 2)),
              (3, Apply <$> genFunCmd <*> go (n `div` 2)),
              (3, Bind <$> go (n `div` 2) <*> genFunCmd),
              (2, WithScope <$> genScopeProg <*> go (n `div` 2)),
              (2, do ref <- elements [0 .. 3]; AsyncAwait ref <$> go (n `div` 2)),
              (2, Await <$> elements [0 .. 3]),
              (2, Race <$> go (n `div` 2) <*> go (n `div` 2)),
              (1, ConcAp <$> go (n `div` 2) <*> go (n `div` 2)),
              (1, do err <- elements ["a", "b"]; Catch <$> go (n `div` 2) <*> pure err),
              (1, Throw <$> elements ["a", "b"]),
              (1, Mark "m" <$> go (n `div` 2)),
              (1, Delay <$> elements [0, 1000])
            ]
    terminal = Pure <$> chooseInt (-50, 50)

instance Arbitrary Cmd where
  arbitrary = genAnyCmd
  shrink = shrinkCmd

shrinkCmd :: Cmd -> [Cmd]
shrinkCmd cmd = case cmd of
  Pure _ -> []
  Fmap _ c -> c : shrinkCmd c
  Apply _ c -> c : shrinkCmd c
  Bind c _ -> c : shrinkCmd c
  Throw _ -> [Pure 0]
  Catch c _ -> c : shrinkCmd c
  WithScope prog c -> c : shrinkCmd c ++ [WithScope prog' c | prog' <- shrinkScopeProg prog]
  Async _ c -> c : shrinkCmd c
  AsyncAwait _ c -> c : shrinkCmd c
  Await _ -> []
  Cancel _ -> [Pure 0]
  Race a b -> a : b : shrinkCmd a ++ shrinkCmd b
  ConcAp a b -> a : b : shrinkCmd a ++ shrinkCmd b
  Delay _ -> [Pure 0]
  Mark _ c -> c : shrinkCmd c

shrinkFunCmd :: FunCmd -> [FunCmd]
shrinkFunCmd cmd = case cmd of
  FunOp _ -> []
  FunCompose u v -> u : v : shrinkFunCmd u ++ shrinkFunCmd v

shrinkScopeProg :: ScopeProg -> [ScopeProg]
shrinkScopeProg prog = case prog of
  Acquire n -> Acquire <$> filter (< n) [0 .. n]
  Releasing inner release -> inner : release : shrinkScopeProg inner ++ shrinkScopeProg release
  RegisterRelease inner -> inner : shrinkScopeProg inner
