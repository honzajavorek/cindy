# AVCHD videos filmed in summer time may stop the run

**Severity:** low, not reproduced

exiftool's source (`H264.pm`) appends ` DST` to `DateTimeOriginal` of AVCHD camcorder videos (`.mts`), e.g. `2024:05:01 10:20:30+01:00 DST`. `DATETIME_FORMATS` in `src/cindy/dates.py` doesn't accept that, so Cindy would list such a video as a problem and move nothing.

## Proposed fix

Get a real file first. Then drop the ` DST` suffix before parsing and use the day as it is.
