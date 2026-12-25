# Some damage reported by exiftool isn't recognized

**Severity:** low

`DAMAGE_WARNINGS` in `src/cindy/exiftool.py` lists only warnings confirmed on real cut-off files. A file with another damage warning is moved if its date is readable. Nothing is lost, the file just isn't listed as a problem.

- **Confirmed:** a WebP cut inside the metadata after the date gives `Error reading RIFF file (corrupted?)`. None of exiftool's uncut sample files has this warning.
- **Seen only on cut copies of exiftool's tiny samples:** `Error reading value for ExifIFD entry` (CR2, NEF), `Bad SubIFD directory` (DNG), `Possibly corrupt RAF information` (RAF), `Unexpected end of file` (WMV, MIE). Healthy files might have some of these, too.

## Proposed fix

Add `Error reading RIFF file` with a test. Add the others only after seeing them on real damaged files.
