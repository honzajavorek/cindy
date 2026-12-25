# Files without a photo date are sorted by modification time

**Severity:** medium, sorts files to wrong dates

`TAGS` in `src/cindy/__main__.py` ends with `ModifyDate` and `FileModifyDate`. `FileModifyDate` comes from the file system, so every file has one, and `get_date()` practically never reports a missing date.

Consequences:

- A photo without EXIF data (a screenshot, an image from a chat app) goes to the day it was copied or edited, not the day it was taken. The only sign is `using FileModifyDate` in the output.
- Files that aren't photos are sorted too. Reproduced with `readme.txt`, `notes.xyz` and an `.AAE` sidecar, which can end up in a different directory than its photo.

`EXCLUDE` covers only `.DS_Store`.

## Proposed fix

Decide whether the fallback is wanted. If not, drop `FileModifyDate` (and possibly `ModifyDate`) and report the files without a date. If it is, print a clear warning for each such file. Either way, choose files by type instead of excluding known names.
