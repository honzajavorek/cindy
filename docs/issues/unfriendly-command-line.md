# Common mistakes end with a traceback

**Severity:** low

- **exiftool isn't installed:** `FileNotFoundError: [Errno 2] No such file or directory: 'exiftool'` with a full traceback.
- **The argument is a file:** `NotADirectoryError` with a full traceback. `click.Path` in `main()` in `src/cindy/__main__.py` is missing `file_okay=False`.
- **No argument:** Cindy starts moving files in the current directory right away. There's no dry run or confirmation.
- **README:** says how to install Cindy, but not how to run it, or that it moves files instead of copying them.

## Proposed fix

Add `file_okay=False`, check for exiftool at the start and raise `click.ClickException` if it's missing. Add a `--dry-run` option and a Usage section to the README.
