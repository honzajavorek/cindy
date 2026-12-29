# Merging looks inside packages

**Severity:** medium

macOS shows some directories as a single file, e.g. `Photos Library.photoslibrary`. `cindy merge` doesn't know about them. If a package of the same name is in both directories, it merges them file by file, as any other subdirectory. No file is lost, but the result is a mix of two packages, which the app may refuse to open. The same goes for Git repositories. A package which is only in the first directory moves as it is, that's fine.

## Proposed fix

In `compare()` in `src/cindy/folders.py`, recognize packages and report them as a problem if they're in both directories and differ.
