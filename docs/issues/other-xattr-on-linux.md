# Another `xattr` on Linux stops Cindy

**Severity:** low, not seen

Cindy expects macOS's `xattr` at `/usr/bin/xattr`. If a different program is there (e.g. on Linux, `python3-xattr` installs one) and there are undated files, Cindy stops with an error and moves nothing.

## Proposed fix

Only run it on macOS, keeping the tests with a fake `xattr` working on both systems.
