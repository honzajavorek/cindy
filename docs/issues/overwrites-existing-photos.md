# Moving a photo silently overwrites one with the same name

**Severity:** high, loses photos

`_main()` in `src/cindy/__main__.py` moves files with `path.rename(path_new)`. On macOS and Linux that replaces an existing file without any warning.

Reproduced on macOS:

1. Sort a folder with `IMG_1.jpg` taken on 2024-05-01 at 10:00. It ends up in `2024-05-01/IMG_1.jpg`.
2. Put another `IMG_1.jpg` in the folder, taken the same day at 18:00, and run Cindy again.
3. Only the 18:00 photo is left. The first one is gone.

The second run also crashes, but on the `2024-05-01` directory (see [directories-treated-as-photos.md](directories-treated-as-photos.md)). Whether the photo is overwritten before the crash depends on the order in which the folder is listed.

## Proposed fix

Check all the target paths before moving anything, and refuse to run if any of them exists. Cover it with a test.
