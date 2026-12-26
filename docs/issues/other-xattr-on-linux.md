# Another `xattr` on Linux stops Cindy

**Severity:** low, not seen

Cindy expects macOS's `xattr`. If a different program of that name is on the path (e.g. from `python3-xattr`) and there are undated files, Cindy stops with an error and moves nothing.

## Proposed fix

Only run it on macOS, keeping the tests with a fake `xattr` working on both systems.
