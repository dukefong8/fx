module Fx.Strings where

import Fx.Prelude

failedWaitingForFinalResult :: SomeException -> String
failedWaitingForFinalResult exc =
  showString "Failed waiting for final result: " (show exc)

awaitOwnFuture :: String
awaitOwnFuture =
  "Await of the current thread's own future. The future can only complete after this thread returns, so this is a guaranteed deadlock."

failedWaitingForResult :: SomeException -> String
failedWaitingForResult exc =
  showString "Failed waiting for result: " (show exc)

unexpectedException :: SomeException -> String
unexpectedException exc =
  showString "Unexpected exception: " (show exc)

uncaughtException :: SomeException -> String
uncaughtException exc =
  showString "Uncaught exception: " (show exc)

asyncException :: SomeAsyncException -> String
asyncException exc =
  showString "Asynchronous exception: " (show exc)

fatalErrorAtThreadPath :: [String] -> String -> String
fatalErrorAtThreadPath =
  let showTids = intercalate "/"
   in \tids reason ->
        showString ("Fatal error at thread path /") $
          showString (showTids tids) $
            showString ". " $
              reason

bug :: String -> String
bug details =
  showString "Bug in the \"fx\" library. Please report it to maintainers. " details
