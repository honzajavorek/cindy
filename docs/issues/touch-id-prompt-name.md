# Touch ID prompt says `swift-frontend` instead of `cindy`

**Severity:** low, cosmetic

With `--force`, the prompt says "swift-frontend is trying to sort all files in…". macOS shows the name of the program which asks, and `src/cindy/touchid.py` runs `touchid.swift` as a script using `swift`.

## Proposed fix

Compile the script with `swiftc` to a program called `cindy` in a temporary directory, and run that. Not tried yet: check that the prompt really shows the new name, and how much longer `--force` takes.
