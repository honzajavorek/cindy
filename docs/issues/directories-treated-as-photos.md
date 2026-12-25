# Directories are treated as photos

**Severity:** high, breaks every repeated run

`_main()` in `src/cindy/__main__.py` passes everything from `images_dir.iterdir()` to `exiftool`, including directories. When `exiftool` gets a directory, it returns a list with the files inside, and `exiftool()` takes only the first one (`json.loads(...)[0]`).

Reproduced on macOS:

- **Second run in the same folder:** crashes with `OSError: [Errno 22] Invalid argument: 'b/2024-06-01' -> 'b/2024-06-01/2024-06-01'`, because Cindy tries to move its own output directory into itself.
- **A folder with an album:** `album/` with photos from 2023-01-01 and 2024-07-07 is moved as a whole to `2024-07-07/album`, based on whichever photo `exiftool` lists first.
- **An empty directory:** crashes with `JSONDecodeError`, because `exiftool` prints nothing.

## Proposed fix

Only process files (`path.is_file()`), and log the skipped directories. In `exiftool()`, raise if the output doesn't contain exactly one item.
