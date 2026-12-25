// Shows the Touch ID prompt. Prints "confirmed", or why it wasn't
import LocalAuthentication

let context = LAContext()
// Hides the button for using a password instead
context.localizedFallbackTitle = ""

let answered = DispatchSemaphore(value: 0)
context.evaluatePolicy(
    .deviceOwnerAuthenticationWithBiometrics,
    localizedReason: CommandLine.arguments[1]
) { success, error in
    print(success ? "confirmed" : error?.localizedDescription ?? "unknown error")
    answered.signal()
}
answered.wait()
