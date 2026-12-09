-- |
-- Interpreter from the closed 'Cmd' AST into @Fx (IOSim s)@, plus the
-- observable capture used by every law.
--
-- Execution has one owner: this module. The interpreter always ends up in a
-- fixed error type ('String') and a fixed result type ('Int'), exposed to
-- 'Fx.Fx.exposeErr' before the run, so the oracle compares 'Obs' values
-- without type plumbing.
module Prop.Interp
  ( runObs,
    runObsBounded,
    obsM,
    exploreObsWith,
    exploreObsWithPartial,
  )
where

import Control.Monad.IOSim
  ( ExplorationOptions (explorationScheduleBound),
    Failure (..),
    IOSim,
    exploreSimTrace,
    runSimOrThrow,
    runSimTrace,
    traceResult,
  )
import qualified Data.IntMap.Strict as IntMap
import qualified Data.List as List
import qualified Fx.Conc as Conc
import Fx.Fx (Fx, exposeErr, runFxM, runTotalIO, throwErr)
import Fx.Future (Future)
import qualified Fx.Future as Future
import Fx.Prelude hiding (Ap)
import qualified Fx.Scope as Scope
import Prop.Cmd
import Test.Tasty.QuickCheck (Property, counterexample, property)

-- | Run a command and return its observable outcome.
--
-- The program runs to completion, then every live thread is reaped by the
-- runtime. Any child whose body never finished shows up in 'obsOrphans'
-- through the live-children counter.
runObs :: Cmd -> Obs
runObs cmd = runSimOrThrow (obsM cmd)

-- | Run a command under a simulated deadline.
--
-- 'Nothing' means the program made no progress within the bound, which is a
-- stuck program. A run that terminates by throwing a fatal counts as
-- progress, so the probe measures liveness only, not success.
runObsBounded :: Int -> Cmd -> Maybe Obs
runObsBounded micros cmd =
  case traceResult False (runSimTrace (timeout micros (obsM cmd))) of
    Right (Just obs) -> Just obs
    Right Nothing -> Nothing
    -- A deadlock is the simulator's way of saying the deadline could not
    -- even be delivered, e.g. because the run is stuck in an
    -- uninterruptible region. That is a stuck run, not progress.
    Left FailureDeadlock {} -> Nothing
    Left (FailureException _) -> Just (Obs (Left "fatal") [] [] 0)

-- | The observation action, exposed so schedule exploration can run it.
obsM :: Cmd -> IOSim s Obs
obsM cmd = do
  handles <- newTVarIO (IntMap.empty :: IntMap.IntMap (Future (IOSim s) String Int))
  releaseLog <- newTVarIO []
  markLog <- newTVarIO []
  liveChildren <- newTVarIO (0 :: Int)
  result <- runFxM (exposeErr (interp handles releaseLog markLog liveChildren cmd))
  threadDelay 0
  released <- readTVarIO releaseLog
  marks <- readTVarIO markLog
  orphans <- readTVarIO liveChildren
  pure (Obs result released (List.sort marks) orphans)

-- | Like 'exploreObsWith', but a run that terminates with a fatal is
-- reported to the predicate as 'Nothing'. A self-await is one such
-- program: it now fails fast, and callers that only assert resource
-- behavior can treat it as terminal rather than as a harness failure.
exploreObsWithPartial :: Int -> (Maybe Obs -> Property) -> Cmd -> Property
exploreObsWithPartial bound check cmd =
  exploreSimTrace
    (\o -> o {explorationScheduleBound = bound})
    (obsM cmd)
    ( \_ trace -> case traceResult False trace of
        Right obs -> check (Just obs)
        Left _failure -> check Nothing
    )

-- | Check a predicate over every explored schedule of a command, up to a
-- bound on the number of distinct schedules. A schedule that fails to
-- produce a result fails the property with its failure text.
exploreObsWith :: Int -> (Obs -> Property) -> Cmd -> Property
exploreObsWith bound check cmd =
  exploreSimTrace
    (\o -> o {explorationScheduleBound = bound})
    (obsM cmd)
    ( \_ trace -> case traceResult False trace of
        Right obs -> check obs
        Left failure ->
          counterexample ("simulation failed: " ++ show failure) (property False)
    )

interp ::
  StrictTVar (IOSim s) (IntMap.IntMap (Future (IOSim s) String Int)) ->
  StrictTVar (IOSim s) [Int] ->
  StrictTVar (IOSim s) [String] ->
  StrictTVar (IOSim s) Int ->
  Cmd ->
  Fx (IOSim s) env String Int
interp handles releaseLog markLog liveChildren cmd = case cmd of
  Pure n -> pure n
  Fmap f c -> fmap (applyFunCmd f) (interp handles releaseLog markLog liveChildren c)
  Apply f c -> fmap (applyFunCmd f) (interp handles releaseLog markLog liveChildren c)
  Bind c f -> fmap (applyFunCmd f) (interp handles releaseLog markLog liveChildren c)
  Throw err -> throwErr err
  Catch c handler -> do
    res <- exposeErr (interp handles releaseLog markLog liveChildren c)
    case res of
      Right n -> pure n
      Left err ->
        if err == handler
          then pure (-1)
          else throwErr err
  Delay micros -> runTotalIO (\_ -> threadDelay micros) >> pure 0
  Mark label c -> do
    runTotalIO $ \_ -> atomically (modifyTVar markLog (++ [label]))
    interp handles releaseLog markLog liveChildren c
  WithScope prog body ->
    Scope.scoping (scopeOf prog releaseLog) (interp handles releaseLog markLog liveChildren body)
  Async ref body -> do
    fut <- Future.async (interpChild handles releaseLog markLog liveChildren body)
    runTotalIO $ \_ -> atomically (modifyTVar handles (IntMap.insert ref fut))
    pure 0
  AsyncAwait ref body -> do
    fut <- Future.async (interpChild handles releaseLog markLog liveChildren body)
    runTotalIO $ \_ -> atomically (modifyTVar handles (IntMap.insert ref fut))
    res <- exposeErr (Future.await fut)
    case res of
      Right n -> pure n
      Left err -> throwErr ("future:" ++ err)
  Await ref -> do
    mfut <- runTotalIO (\_ -> IntMap.lookup ref <$> readTVarIO handles)
    case mfut of
      Nothing -> throwErr "no-handle"
      Just fut -> do
        res <- exposeErr (Future.await fut)
        case res of
          Right n -> pure n
          Left err -> throwErr ("future:" ++ err)
  Cancel ref -> do
    mfut <- runTotalIO (\_ -> IntMap.lookup ref <$> readTVarIO handles)
    case mfut of
      Nothing -> pure 0
      Just fut -> Future.cancel fut >> pure 0
  Race left right ->
    Conc.concurrently $ \lift ->
      lift (interp handles releaseLog markLog liveChildren left)
        <|> lift (interp handles releaseLog markLog liveChildren right)
  ConcAp cf ca ->
    case Conc.Conc (const <$> interp handles releaseLog markLog liveChildren cf)
      <*> Conc.Conc (interp handles releaseLog markLog liveChildren ca) of
      Conc.Conc m -> m

-- | Interpret a child body, counting it as started and finished. A typed
-- error still counts as finished: the child body ran to its conclusion.
interpChild ::
  StrictTVar (IOSim s) (IntMap.IntMap (Future (IOSim s) String Int)) ->
  StrictTVar (IOSim s) [Int] ->
  StrictTVar (IOSim s) [String] ->
  StrictTVar (IOSim s) Int ->
  Cmd ->
  Fx (IOSim s) env String Int
interpChild handles releaseLog markLog liveChildren body = do
  runTotalIO (\_ -> atomically (modifyTVar liveChildren (+ 1)))
  res <- exposeErr (interp handles releaseLog markLog liveChildren body)
  runTotalIO (\_ -> atomically (modifyTVar liveChildren (subtract 1)))
  case res of
    Right n -> pure n
    Left err -> throwErr err

-- | Primary resource tag of a scope program, used when a registered
-- release logs the resource it was registered for.
primaryTag :: ScopeProg -> Int
primaryTag prog = case prog of
  Acquire tag -> tag
  Releasing inner _ -> primaryTag inner
  RegisterRelease inner -> primaryTag inner

-- | Translate a scope program into a real 'Scope', recording every release
-- tag into the log.
--
-- LIFO order falls out of the 'Scope' monad: each later-registered release
-- runs first, so 'Releasing inner release' logs the release program's tags
-- before the inner program's, and 'RegisterRelease' logs the primary tag
-- before the inner chain.
scopeOf ::
  forall s.
  ScopeProg ->
  StrictTVar (IOSim s) [Int] ->
  Scope.Scope (IOSim s) String Int
scopeOf prog releaseLog = case prog of
  Acquire tag ->
    Scope.releasing (logRelease tag) (Scope.acquire (pure tag))
  Releasing inner release ->
    scopeOf inner releaseLog >> scopeOf release releaseLog
  RegisterRelease inner -> do
    _ <- scopeOf inner releaseLog
    _ <- Scope.registerRelease (logRelease (primaryTag inner))
    pure 0
  where
    logRelease :: Int -> Fx (IOSim s) env String ()
    logRelease tag =
      runTotalIO $ \_ -> atomically (modifyTVar releaseLog (++ [tag])) >> pure ()
