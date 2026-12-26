# Sort chats, memes and recordings into their own directories

**Status:** ready, not started

Design: `docs/superpowers/specs/2026-12-26-undated-files-design.md`.

Goal: 58 of the 101 files in `BORDELLEFTOVERS` get sorted, with no noticeable slowdown. The author's own dated photos and videos go where they go today.

Each task starts with failing tests, updates the README where behavior changes, and ends with a commit and an independent review.

## 1. Screenshots and recordings by name
**Implementer:** cheap

- [ ] `plan.py`: also recognize screenshot names from macOS (`Screenshot 2026-06-22 at 14.51.12`), Mull and Townscaper.
- [ ] Videos named `Screen Recording 2026-11-23 at 14.52.29` go to `recordings/`, dated or not.
- [ ] Tests: every name above, plus similar names which must not match, e.g. `Screenshot of my cat.jpg`.

## 2. Memes by name
**Implementer:** cheap

- [ ] Undated videos go to `memes/` if they're named `Video by …`, or end with `[De1wBLjy3yu]` or `[1439573054439059]`.
- [ ] Tests: a dated video with such a name still goes to its date, and an image with such a name isn't a meme.

## 3. Chats by the date in the name
**Implementer:** sonnet (nested directories, and never overwriting anything)

- [ ] Undated Telegram, Signal and WhatsApp names go to `chats/2026-07-31/`. An impossible date is a problem, so nothing moves.
- [ ] `__main__.py`: create nested directories, and check both levels for conflicts before the first move.
- [ ] Tests: `chats` is a file, isn't writable, or already has a file of the same name. Nothing moves in any of these cases.

## 4. Chats by the app which saved the file
**Implementer:** sonnet (parsing output of a system tool, differences between macOS and Linux)

- [ ] New `quarantine.py` runs `xattr` once per large batch of files, never once per file. A missing attribute is normal, any other error stops Cindy.
- [ ] `plan.py` gets app names as plain data. Undated files from Signal or Telegram go to `chats/` by the date modified, which `exiftool.py` starts reading.
- [ ] Without `xattr` (Linux in CI), chats are recognized only by name. `AGENTS.md` lists the new module among those which do I/O.
- [ ] Tests: real `xattr` on macOS, parsing with plain data everywhere, 100% branch coverage on both systems.

## 5. Check on real files and finish
- [ ] Dry run on `BORDELLEFTOVERS`, moving nothing: expect 42 chats, 9 memes, 5 recordings, 2 screenshots, 43 staying.
- [ ] Dry run on `BORDEL`, before and after: only the files the design names may change their target. Compare the time, too.
- [ ] All checks, final review, rebase, push to `main`. Don't sort the real folders, that's up to the author.

## Not included
- Memes among images, vertical videos, a directory for the rest.
