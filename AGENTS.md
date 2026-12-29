# Cindy

Command line tool that sorts photos and videos to directories by the date they were taken, and merges directories. See `README.md` for what it does and how to run the checks. All of them must pass, including 100% branch coverage.

## Rules

- Support only macOS. Rely on what it has, e.g. the Trash, `xattr` and Touch ID, and don't add fallbacks for other systems.
- Never lose a photo: work out all moves first, then move. If there's any problem, move nothing.
- Keep merging all or nothing. Make every change through `Transaction` in `transaction.py`, which can undo it, and leave the Trash for the very last step. Don't make backup copies, they'd take space and lose metadata.
- Never delete anything for good. Whatever Cindy gets rid of goes to the macOS Trash (`trash.py`), so that it can be put back. No `unlink`, `rmdir`, `rmtree` and the like in `src`, not even as a fallback when the Trash fails: stop and say so.
- Never overwrite anything. Move files only through `move_safely()` in `folders.py`, which refuses if there's something in the way. If the user wants the target replaced, move the target to the Trash first, then move the file.
- `dates.py`, `merge.py`, `places.py` and `plan.py` are pure: no files, no processes, no printing. Only `exiftool.py`, `folders.py`, `quarantine.py`, `touchid.py`, `transaction.py`, `trash.py` and `__main__.py` do I/O.
- Keep it fast on large folders. Starting exiftool is the slow part, so never run it once per file. The same goes for `xattr`.
- Test the pure functions with plain data, and whole runs with real exiftool on `tmp_path`. Don't mock exiftool. Tests must never use the real Trash.
- This repo is public. Never copy personal data into tests, fixtures, docs or commit messages: real file names, titles, video IDs, metadata values or paths from the author's folders (e.g. `BORDEL*`). Make up examples of the same shape instead, and check what you're about to push.
- Known problems go to `docs/issues/`, one file each. Delete the file when it's fixed.
