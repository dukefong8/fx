module Main (main) where

import Data.Proxy (Proxy (..))
import Prelude (IO, ($), Int)
import Prop.Deterministic (deterministicTests)
import Prop.Concurrency (futureTests, parallelTests)
import Prop.Laws (guaranteeTests, lawTests, prototypeTests)
import Prop.Masks (maskTests)
import Prop.Options (QcMaxSuccess (..), ScheduleBound (..))
import Test.QuickCheck.Random (mkQCGen)
import Test.Tasty (TestTree, askOption, defaultMainWithIngredients, defaultIngredients, includingOptions, localOption, testGroup)
import Test.Tasty.Options (OptionDescription (Option))
import Test.Tasty.QuickCheck (QuickCheckReplay (..), QuickCheckTests (..))

main :: IO ()
main =
  defaultMainWithIngredients
    ( includingOptions
        [Option (Proxy @ScheduleBound), Option (Proxy @QcMaxSuccess)]
        : defaultIngredients
    )
    (askOption (\sb -> askOption (tests sb)))
  where
    tests :: ScheduleBound -> QcMaxSuccess -> TestTree
    tests (ScheduleBound bound) (QcMaxSuccess cases) =
      -- A fixed seed makes every QuickCheck property replayable. The
      -- pointer and size are part of the replay state; both are pinned so
      -- two runs generate identical cases.
      localOption (QuickCheckReplay (mkQCGen 20261208, 0)) $
        localOption (QuickCheckTests cases) $
        testGroup
          "fx-laws"
          [ deterministicTests,
            prototypeTests bound,
            lawTests bound,
            guaranteeTests bound,
            maskTests,
            futureTests bound,
            parallelTests bound
          ]
