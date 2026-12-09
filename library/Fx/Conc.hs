-- |
-- Concurrent computations with Alternative and Applicative composition,
-- polymorphic over @m@.
module Fx.Conc
  ( -- * Conc
    Conc (..),
    concurrently,
  )
where

import qualified Fx.Future as Future
import Fx.Fx (Fx, RunsFx (..))
import Fx.Prelude

-- |
-- Wrapper over `Fx`, whose instances compose by running computations on separate threads.
newtype Conc m env err res = Conc (Fx m env err res)

deriving instance (Functor m) => Functor (Conc m env err)

deriving instance (Functor m) => Bifunctor (Conc m env)

instance (MonadFork m, MonadMask m, MonadSTM m, MonadMVar m, MonadTest m) => Applicative (Conc m env err) where
  pure = Conc . pure
  -- Both arms are forked, and a typed failure in either arm cancels the
  -- other before it is rethrown.
  (<*>) (Conc m1) (Conc m2) = Conc do
    future1 <- Future.async m1
    future2 <- Future.async m2
    let cancelBoth = Future.cancel future1 >> Future.cancel future2
    -- Race settlement: awaiting future1 first would starve a typed failure
    -- already sitting in future2 when future1 never settles. Await
    -- whichever settles first; a typed failure cancels the sibling and is
    -- rethrown without waiting for it. A first success still awaits the
    -- remainder, which is correct: the combination needs both values.
    firstSettled <-
      Future.await ((Left <$> future1) <|> (Right <$> future2))
        `catchError` \err -> cancelBoth >> throwError err
    case firstSettled of
      Left res1 -> do
        res2 <- Future.await future2 `catchError` \err -> cancelBoth >> throwError err
        return (res1 res2)
      Right res2 -> do
        res1 <- Future.await future1 `catchError` \err -> cancelBoth >> throwError err
        return (res1 res2)

instance (MonadFork m, MonadMask m, MonadSTM m, MonadMVar m, MonadTest m) => Alternative (Conc m env err) where
  empty = Conc do
    Future.await empty
  (<|>) (Conc m1) (Conc m2) = Conc do
    future1 <- Future.async m1
    future2 <- Future.async m2
    -- A typed failure from the winner must still cancel the loser. Awaiting
    -- throws the typed error through ExceptT, so the cancels cannot be
    -- placed only on the success path.
    let cancelBoth = Future.cancel future1 >> Future.cancel future2
    result <- Future.await (future1 <|> future2) `catchError` \err -> cancelBoth >> throwError err
    cancelBoth
    return result

-- |
-- Execute concurrent effects in either one or a combination of the following ways:
concurrently ::
  (MonadFork m, MonadMask m, MonadSTM m, MonadMVar m, MonadTest m) =>
  (forall f. (Alternative f) => (forall x. Fx m env err x -> f x) -> f res) ->
  Fx m env err res
concurrently build =
  case build Conc of
    Conc fx -> fx

instance RunsFx m env err (Conc m env err) where
  runFx = Conc

-- | Concurrency via the 'Conc' applicative: both arms run on separate
-- threads and the result is their combination.
instance (MonadFork m, MonadMask m, MonadSTM m, MonadMVar m, MonadTest m) => MonadParallel (Fx m env err) where
  bindM2 f l r =
    join $
      concurrently $ \lift ->
        liftA2 f (lift l) (lift r)
