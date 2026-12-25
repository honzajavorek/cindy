# Date logic is mixed with moving files

**Severity:** low, but it makes the other fixes harder

- `_main()` in `src/cindy/__main__.py` runs exiftool, picks dates, builds target paths, prints and moves files in one loop. The path logic can't be tested without real files and exiftool.
- `exiftool()` runs the process and also parses its output.
- The name `tags` means a list of tag names in some places and a dictionary of values in others. Both `_main()` and `exiftool()` reassign it from one to the other. `exiftool()` has no return type.
- `_main()` takes `tags` as a parameter, but `get_date()` sorts by the global `TAGS`, so passing a tag that isn't in `TAGS` fails.

## Proposed fix

Add a pure function that takes paths with their tags and returns a list of moves, and a pure function that parses exiftool's output. Leave only running exiftool and moving files in the I/O code. This also prepares the ground for [overwrites-existing-photos.md](overwrites-existing-photos.md) and [one-bad-file-stops-the-run.md](one-bad-file-stops-the-run.md).
