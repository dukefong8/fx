-- |
-- Tasty option for the schedule-exploration bound.
module Prop.Options
  ( ScheduleBound (..),
    QcMaxSuccess (..),
  )
where

import Prelude (Either (..), Eq, Int, Maybe (..), Show, pure, (>=))
import Test.Tasty.Options (IsOption (..))
import Text.Read (readEither)

-- | Upper bound on the number of schedules with race reversals that the
-- concurrent guarantee properties explore. Zero means the default schedule
-- only.
newtype ScheduleBound = ScheduleBound Int
  deriving stock (Eq, Show)

-- | Compatibility with the shared CI workflow, which passes
-- @--qc-max-success@ to every suite because the hspec suite understands it.
-- tasty does not, so this option accepts the same spelling and feeds the
-- QuickCheck test count.
newtype QcMaxSuccess = QcMaxSuccess Int
  deriving stock (Eq, Show)

instance IsOption QcMaxSuccess where
  defaultValue = QcMaxSuccess 100
  parseValue text = case readEither text of
    Right n | n >= 0 -> Just (QcMaxSuccess n)
    _ -> Nothing
  optionName = pure "qc-max-success"
  optionHelp = pure "Number of QuickCheck cases (compatibility alias for the CI workflow)"

instance IsOption ScheduleBound where
  defaultValue = ScheduleBound 10
  parseValue text = case readEither text of
    -- A negative bound makes io-sim reject the exploration options at run
    -- time, so treat it as a parse error instead of passing it through.
    Right n | n >= 0 -> Just (ScheduleBound n)
    _ -> Nothing
  optionName = pure "schedule-bound"
  optionHelp = pure "Upper bound on explored schedules for concurrent law properties (0 = default only)"
