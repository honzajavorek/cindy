# Some healthy files end up in `damaged`

**Severity:** low, not seen in real folders

`DAMAGE_ERROR` in `src/cindy/plan.py` relies on errors of exiftool, which don't always mean damage. Nothing is lost, the file is just in the wrong directory. Confirmed with exiftool 13.68 on generated samples:

- **`File format error`:** exiftool knows the extension, but can't parse the content. It says that about `.txt` files with ANSI colors, with Ctrl-Z or a zero byte at the end, or in UTF-16 without a byte order mark.
- **`First … of file is binary zeros`:** files which start with zeros and exiftool can't parse them, e.g. raw disk images (`.img`).

## Proposed fix

Wait for a real file. For `.txt`, `File format error` could be ignored and the file moved to `texts`, but then real garbage named `.txt` would go there, too.
