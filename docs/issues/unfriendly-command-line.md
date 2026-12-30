# Common mistakes end with a traceback

**Severity:** low

- **exiftool isn't installed:** `FileNotFoundError: [Errno 2] No such file or directory: 'exiftool'` with a full traceback.
- **The argument is a file:** `NotADirectoryError` with a full traceback. `click.Path` in `main()` in `src/cindy/__main__.py` is missing `file_okay=False`.
- **No argument:** Cindy starts moving files in the current directory right away. That's all visible files, not just photos, so running it by mistake in one of the allowed directories, e.g. in Cindy's own repository, takes it apart. There's no confirmation, only `--dry-run` for those who think of it.

## Proposed fix

Add `file_okay=False`, check for exiftool at the start and raise `click.ClickException` if it's missing.
