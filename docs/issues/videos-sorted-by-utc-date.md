# Videos taken around midnight are sorted to the wrong day

**Severity:** medium

QuickTime videos (`.mov`, `.mp4`) should store `CreateDate` in UTC. exiftool returns it without a time zone, and `parse_date()` in `src/cindy/__main__.py` takes it as local time.

Reproduced with a generated `.mov` with the creation time `2024-05-01T22:30:00Z`. In Prague that's 00:30 on 2024-05-02, but Cindy sorts it to `2024-05-01`.

## Proposed fix

Check the tags on real videos from the phone first. iPhone videos usually carry `CreationDate`, which includes the time zone. If they do, prefer it over `CreateDate`. exiftool's `-api QuickTimeUTC` converts to the computer's time zone, which is wrong for videos taken while travelling.
