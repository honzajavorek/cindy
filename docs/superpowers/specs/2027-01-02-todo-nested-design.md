# Separate nested directories with todo

`cindy todo SALAD COLLECTION` checks files in all subdirectories of SALAD, not
only at its top level. It answers which of them are already in the collection,
and keeps the structure of the salad. There's no option for it, because the
result for a flat salad is the same. This extends
[the original design](2026-12-30-todo-design.md) and replaces its rules about
the top level and exclusions in SALAD.

```
SALAD/trip/a.jpg      (in collection)   SALAD/done/trip/a.jpg
SALAD/trip/b.jpg      (missing)       → SALAD/todo/trip/b.jpg
SALAD/trip/raw/c.jpg  (missing)         SALAD/todo/trip/raw/c.jpg
```

## Approaches

- Chosen: move file by file through Transaction, then trash the emptied
  directories. Every move can be undone, and nothing unexpected is carried along.
- Move a whole directory if all its files have the same result. Fewer renames,
  but two ways of moving, and it would take along files which appeared meanwhile.
- A `-r` option. Rejected by the user, it'd make no difference for flat salads.

## Behavior

- Match each file separately, by the same rules as before.
- Skip `done` and `todo` at the top level of SALAD, they're from earlier runs.
  Directories of these names deeper in the salad are ordinary ones.
- Create `done` and `todo` even if empty, but no empty directories inside them.
- Stop before moving anything if SALAD contains anything unexpected: hidden files
  or directories, links, special files, pull logs, partial downloads, or packages,
  i.e. directories which macOS shows as a single file. List all of them, not just
  the first one. This applies to the top level, too, where they used to be skipped.
- Two exceptions: `.DS_Store` is ignored, as Finder leaves it everywhere, and
  macOS companions (`._x`) move with their files.
- Ask macOS which directories are packages, at most in one process per run.
  Ordinary directories can have a dot in the name, so the name can't decide it.
- COLLECTION is still scanned as before. It skips hidden files, links, special
  files, pull logs and partial downloads.
- A package anywhere stops the run with nothing moved, including COLLECTION itself
  and any directory scanned in it. Nothing inside a package counts as a copy.
- If a salad file is only in iCloud, it matches by name and size, even with a local
  candidate, and is marked `(same by metadata)`. It used to stop the whole run.
  With `--compare-bytes`, download it and compare the bytes. Warn about matching
  by metadata if the salad or the collection has such files.
- "Only in iCloud" means that the content isn't on the disk, which macOS says about
  each file (`SF_DATALESS`). Being in an iCloud folder doesn't matter: files there
  which are downloaded are compared by bytes as any other local files.
- Show paths relative to SALAD.

## Emptied directories

After all moves, move the original directories to the Trash, including those which
were empty before. Trash only the outermost ones, the rest is inside of them.
Right before that, check that only `.DS_Store` is left in them.

Trashing can't be undone by Transaction, so it happens after the moves are final.
If it fails, or something appeared in a directory, the files stay sorted, the
directory stays, and Cindy says so and exits with an error. Running the command
again cleans it up.

`--dry-run` compares, and lists also directories which would go to the Trash.

## Constraints

- All or nothing, never overwrite, no deleting for good, as `AGENTS.md` says.
- Locks and conflicts are found in all subdirectories before the first move.
- Tests use made-up directories and never the real Trash.
- Update the README in the same commit as the behavior.
