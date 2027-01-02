# Nested todo implementation plan

**Status:** Approved, not started

> For agentic workers, use superpowers:subagent-driven-development. Track each checkbox.

**Goal:** `cindy todo` separates files in all subdirectories of the salad and keeps their structure.

**Architecture:** A strict scan of the salad in folders.py returns files, directories
and problems. packages.py asks macOS about packages. `__main__.py` plans all moves,
checks them, moves through Transaction, and then trashes the emptied directories.

**Tech stack:** Python 3.15+, Click, JavaScript for Automation (`osascript`), pytest.

**Spec:** [Design](../specs/2027-01-02-todo-nested-design.md)

## Global constraints

- Follow `AGENTS.md`. No deleting for good in `src`, moves only through Transaction.
- Tests use `tmp_path` and made-up names, never iCloud, Photos or the real Trash.
- 100% branch coverage. `ruff format --check`, `ruff check` and `mypy` pass.

## Review focus

Each has its test in Task 3.

- A rerun adds to `done/trip` and `todo/trip` which are already there.
- `trip/done` deeper in the salad is an ordinary directory, its files are checked.
- A locked subdirectory is found before the first move.
- A file which appears in a directory during the moves isn't trashed with it.
- The Trash refuses one directory: files stay sorted, the others are trashed.

### Task 1. Match salad files which are only in iCloud

**Implementer:** cheap

**Files:** `src/cindy/todo.py`, `src/cindy/__main__.py`, `README.md`,
`tests/test_todo.py`, `tests/test_main_todo.py`

- [ ] In tests/test_todo.py test `candidates()` with a source `a.jpg` of size 10 and
      `offloaded=True`, and local files `x/a.jpg` and `b.jpg` of size 10. Without
      `compare_bytes` the result is `[Match(Path("x/a.jpg"), by_bytes=False)]`,
      with it both files with `by_bytes=True`.
- [ ] In tests/test_main_todo.py use `offload()` on `salad/a.jpg`, with a local file of
      the same name and size but different bytes in the collection. The file goes to
      `done`, the output has the warning and `(same by metadata)`, and neither file is
      opened. With `--compare-bytes` it goes to `todo`, without the warning.
- [ ] Run `uv run pytest tests/test_todo.py tests/test_main_todo.py`, the new ones fail.
- [ ] In `candidates()` treat a pair as offloaded if either file is. In `plan_todo()`
      set `offloaded` of sources by `is_offloaded()`, and show the warning if a file in
      the salad or the collection is offloaded. Say in the README that it applies to
      both directories. Run the tests to green and commit.

### Task 2. Recognize packages

**Implementer:** cheap

**Files:** create `src/cindy/packages.py`, `src/cindy/packages.js`,
`tests/test_packages.py`; modify `AGENTS.md` (add `packages.py` to modules with I/O)

**Produces:** `find_packages(directories: Sequence[Path]) -> set[Path]`, raises
`OSError` if macOS can't tell.

- [ ] Test with real `osascript` on `tmp_path`: of `Trip.app`, `example.com`, `plain`
      and `Výlet.rtfd` only the first and the last are packages. No directories give an
      empty set without starting a process. Replace `packages.COMMAND` with
      `("sh", "-c", "echo broken >&2; exit 1")`, it raises `OSError` with `broken`.
- [ ] Run `uv run pytest tests/test_packages.py`, it fails on the missing module.
- [ ] Implement in the style of `touchid.py`, with
      `COMMAND = ("/usr/bin/osascript", "-l", "JavaScript", str(SCRIPT))`. Send paths as
      a JSON list to stdin, so that their number isn't limited. The script:

```js
ObjC.import("AppKit");

function run() {
  const input = $.NSFileHandle.fileHandleWithStandardInput.readDataToEndOfFile;
  const text = $.NSString.alloc.initWithDataEncoding(input, $.NSUTF8StringEncoding);
  const workspace = $.NSWorkspace.sharedWorkspace;
  const paths = JSON.parse(text.js);
  return JSON.stringify(paths.filter((path) => workspace.isFilePackageAtPath(path)));
}
```

- [ ] Run the tests to green and commit.

### Task 3. Separate nested directories

**Implementer:** standard (rollback, Trash and checks across several modules)

**Files:** `src/cindy/folders.py`, `src/cindy/__main__.py`, `README.md`,
`tests/test_main_todo.py`, and `tests/test_main.py` if it's affected

**Consumes:** `find_packages()` from Task 2, `File.offloaded` of sources from Task 1.

**Produces:**

- In folders.py a frozen dataclass `Salad(files: list[File], directories: list[Path],
  problems: list[Problem])` and `scan_salad(root: Path, outputs: Sequence[Path]) ->
  Salad`. `directories` are all of them at any depth, without root and outputs.
- In `__main__.py` `find_conflicts(moves, base: Path)` and `find_conflict(move,
  base: Path)`. They took the base from `move.source.parent`, which is wrong for nested
  files. `sort` passes `images_dir`, `todo` passes the salad.

- [ ] Test the structure from the spec: `trip/a.jpg` is in the collection, `trip/b.jpg`
      and `trip/raw/c.jpg` aren't, `empty/` is empty and `trip/.DS_Store` exists. The
      salad then contains just `done` and `todo`, `done/trip` only `a.jpg`, `todo/trip`
      only `b.jpg` and `raw/c.jpg`, and `trashed` has `trip` and `empty`. The output
      has `trip/a.jpg`, and `Moved 2 emptied directories to the Trash`.
- [ ] Test that `--dry-run` changes nothing and prints
      `Would move trip to the Trash` and the same for `empty`, but not for `trip/raw`.
- [ ] Rewrite `test_exclusions_and_companions`. For each of a hidden file, hidden
      directory, link, fifo, pull log, partial download and `Trip.app`, at the top level
      and in `trip/`, the exit code is 1, the output has its relative path and
      `Nothing was moved`, and the salad is unchanged. Two problems at once are both
      listed. What's inside a hidden directory or a package isn't listed. The same
      things in the collection are still skipped. `trip/._x` moves with `trip/x`.
- [ ] Test each line of Review focus. For a file which appears, patch
      `transaction.move_safely` to add `trip/new.jpg` after the first move: the exit code
      is 1, `trip/new.jpg` stays, and the output has
      `Files are sorted, but some directories stay, see above`. For the Trash,
      patch `trash.COMMAND` to refuse one name. Running again cleans up both cases,
      and sorts `trip/new.jpg`.
- [ ] Test that a failed second move in a subdirectory moves everything back and
      original directories are still there, not in the Trash.
- [ ] Run `uv run pytest tests/test_main_todo.py`, the new ones fail.
- [ ] Implement `scan_salad()`. Don't follow links or go into hidden directories.
      Recognize outputs among top-level directories by `os.path.samestat()`, because
      the disk may ignore case. Ignore `.DS_Store` files and `is_companion()`, report
      anything else with a `skip_reason()`, and directories starting with a dot.
- [ ] Implement the run in this order: `check_place`, `check_roots`, `scan_salad`,
      `find_packages` (a package is the problem `a package`, and replaces problems and
      files inside it), stop if there are any problems, scan the collection, match,
      `check_outputs`, which also checks `is_locked()` for all `directories`, and
      `check_trash()` if there are any. Then move, and after the transaction ends, for
      each top-level directory check `list_leftovers()` and call `move_to_trash()`. On
      a problem, print it, continue with the next directory and fail in the end.
- [ ] Update the docstring and help of `todo`, and the README section: subdirectories,
      emptied directories, what stops it, and what happens if trashing fails.
- [ ] Run these in parallel: `uv run ruff format --check`, `uv run ruff check`,
      `uv run mypy`, `uv run pytest --cov`. All pass with 100% branches. Commit.

## Review group

- [ ] One `reviewer` for all three tasks, as the third depends on both others. Then
      `final-reviewer` for integration, including the README.
- [ ] Commit the ledger copy, set the status to Complete and push.
