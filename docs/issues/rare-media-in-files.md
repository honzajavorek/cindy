# Rare audio and video formats end up in `files`

**Severity:** low, not seen in real folders

Cindy relies on the type exiftool reports. Some media go to `files/` because of that:

- **Audio:** exiftool 13.68 says `Unknown file type` for CAF, MIDI, AU and AC3, confirmed on generated samples. AMR isn't among the formats it supports.
- **Video:** MXF and RealMedia have an `application/` MIME type in exiftool, so they aren't sorted by date.

## Proposed fix

Wait for a real file. Then add its exact extension or MIME type, not a broad pattern.
