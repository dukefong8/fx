-- | Fx prelude: 'Prelude' plus the @io-classes@ surface the engine
-- programs against, so modules enable @NoImplicitPrelude@ and take
-- everything from here unqualified.
--
-- The io-classes modules replace their @base@ counterparts: exceptions and
-- bracketing come from 'Control.Monad.Class.MonadThrow' (never
-- @Control.Exception@), threads from 'Control.Monad.Class.MonadFork',
-- async from 'Control.Monad.Class.MonadAsync', MVars from the strict
-- 'Control.Concurrent.Class.MonadMVar.Strict', TVars from the strict
-- 'Control.Concurrent.Class.MonadSTM.Strict', and time/delay from
-- 'Control.Monad.Class.MonadTime' and 'Control.Monad.Class.MonadTimer'.
-- One vocabulary runs under @IO@ and under @IOSim@ alike.
--
-- Conflict policy: names the io-classes modules share with 'Prelude' are
-- hidden here, in the 'Prelude' import — the io-classes imports re-export
-- their full surface. The @async@, @stm@, @exceptions@ and @time@ packages
-- are then not imported anywhere else: their types arrive through these
-- re-exports ('SomeException', 'Exception', 'AsyncCancelled',
-- 'NominalDiffTime', 'UTCTime', strict @TVar@/@MVar@), so a module cannot
-- reach the base API behind the port's back.
module Fx.Prelude
  ( module Exports,
  )
where

import Control.Applicative as Exports
import Control.Arrow as Exports hiding (first, second)
import Control.Category as Exports
import Control.Monad as Exports hiding (fail, forM, forM_, mapM, mapM_, msum, sequence, sequence_)
import Control.Monad.Error.Class as Exports (MonadError (..), catchError, throwError)
import Control.Monad.Fail as Exports
import Control.Monad.Fix as Exports hiding (fix)
import Control.Monad.IO.Class as Exports
import Control.Monad.Parallel as Exports (MonadParallel (bindM2))
import Control.Monad.ST as Exports
import Control.Monad.Trans.Class as Exports
import Control.Monad.Trans.Cont as Exports hiding (callCC, shift)
import Control.Monad.Trans.Except as Exports (Except, ExceptT (ExceptT), catchE, except, mapExcept, mapExceptT, runExcept, runExceptT, throwE, withExcept, withExceptT)
import Control.Monad.Trans.Maybe as Exports
import Control.Monad.Trans.Reader as Exports (Reader, ReaderT (ReaderT), mapReader, mapReaderT, runReader, runReaderT, withReader, withReaderT)
import Control.Monad.Trans.State.Strict as Exports (State, StateT (StateT), evalState, evalStateT, execState, execStateT, mapState, mapStateT, runState, runStateT, withState, withStateT)
import Control.Monad.Trans.Writer.Strict as Exports (Writer, WriterT (..), execWriter, execWriterT, mapWriter, mapWriterT, runWriter)
import Data.Bifunctor as Exports
import Data.Bits as Exports
import Data.Bool as Exports
import Data.Char as Exports
import Data.Coerce as Exports
import Data.Complex as Exports
import Data.Data as Exports
import Data.Dynamic as Exports
import Data.Either as Exports
import Data.Fixed as Exports
import Data.Foldable as Exports
import Data.Function as Exports hiding (id, (.))
import Data.Functor as Exports hiding (unzip)
import Data.Functor.Compose as Exports
import Data.Functor.Contravariant as Exports
import Data.Int as Exports
import Data.IORef as Exports
import Data.Ix as Exports
import Data.List as Exports hiding (all, and, any, concat, concatMap, elem, find, foldl, foldl', foldl1, foldr, foldr1, isSubsequenceOf, mapAccumL, mapAccumR, maximum, maximumBy, minimum, minimumBy, notElem, or, product, sortOn, sum, uncons)
import Data.List.NonEmpty as Exports (NonEmpty (..))
import Data.Maybe as Exports
import Data.Monoid as Exports hiding (Alt)
import Data.Ord as Exports
import Data.Proxy as Exports
import Data.Ratio as Exports
import Data.STRef as Exports
import Data.String as Exports
import Data.Text as Exports (Text)
import Data.Traversable as Exports
import Data.Tuple as Exports
import Data.Unique as Exports
import Data.Version as Exports
import Data.Void as Exports
import Data.Word as Exports
import Debug.Trace as Exports
import Foreign.ForeignPtr as Exports
import Foreign.Ptr as Exports
import Foreign.StablePtr as Exports
import Foreign.Storable as Exports
import GHC.Exts as Exports (groupWith, inline, lazy, sortWith)
import GHC.Generics as Exports (Generic)
import GHC.IO.Exception as Exports
import GHC.Stack as Exports (CallStack, HasCallStack, callStack, prettyCallStack)
import Numeric as Exports
import Prelude as Exports hiding (Read, all, and, any, concat, concatMap, elem, fail, foldl, foldl1, foldr, foldr1, id, mapM, mapM_, maximum, minimum, notElem, or, product, sequence, sequence_, sum, (.))
import System.Environment as Exports
import System.Exit as Exports
import System.IO as Exports (Handle, hClose)
import System.IO.Error as Exports
import System.IO.Unsafe as Exports
import System.Mem as Exports
import System.Mem.StableName as Exports
import Text.Printf as Exports (hPrintf, printf)
import Text.Read as Exports (Read (..), readEither, readMaybe)
import Unsafe.Coerce as Exports

import Control.Concurrent.Class.MonadMVar.Strict as Exports
import Control.Concurrent.Class.MonadSTM.Strict as Exports
import Control.Exception as Exports (ErrorCall (..))
import Control.Monad.Class.MonadAsync as Exports hiding (async, await, cancel, concurrently)
import Control.Monad.Class.MonadFork as Exports
import Control.Monad.Class.MonadTest as Exports (MonadTest (..))
import Control.Monad.Class.MonadThrow as Exports
import Control.Monad.Class.MonadTime as Exports
import Control.Monad.Class.MonadTimer as Exports
