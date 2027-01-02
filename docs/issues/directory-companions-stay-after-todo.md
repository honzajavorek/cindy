# Companions of directories may stay after todo

**Severity:** low

`cindy todo` ignores `._x` companions, also those of directories, e.g. `._trip` next to `trip`. It doesn't move them to the Trash together with the emptied directory. On APFS, such a companion likely stays after `trip` goes to the Trash (unverified, as is what macOS does on exFAT). The next run then reports it as `hidden` and moves nothing. No data is lost.

## Proposed fix

Check what macOS does on both file systems. If the companion stays, ask `is_companion()` in `trash_emptied()` in `src/cindy/__main__.py` before trashing the directory, as it says no once its owner is gone, and move the companion to the Trash too.
