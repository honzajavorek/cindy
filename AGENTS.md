# Cindy

Command line tool that sorts photos and videos to directories by the date they were taken. See `README.md` for what it does and how to run the checks. All of them must pass, including 100% branch coverage.

## Rules

- Never lose a photo: work out all moves first, then move. If there's any problem, move nothing.
- `dates.py`, `places.py` and `plan.py` are pure: no files, no processes, no printing. Only `exiftool.py`, `quarantine.py`, `touchid.py` and `__main__.py` do I/O.
- Keep it fast on large folders. Starting exiftool is the slow part, so never run it once per file. The same goes for `xattr`.
- Test the pure functions with plain data, and whole runs with real exiftool on `tmp_path`. Don't mock exiftool.
- This repo is public. Never copy personal data into tests, fixtures, docs or commit messages: real file names, titles, video IDs, metadata values or paths from the author's folders (e.g. `BORDEL*`). Make up examples of the same shape instead, and check what you're about to push.
- Known problems go to `docs/issues/`, one file each. Delete the file when it's fixed.
