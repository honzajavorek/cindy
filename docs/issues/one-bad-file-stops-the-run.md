# One bad file stops the whole run, sometimes halfway through

**Severity:** medium

The loop in `_main()` in `src/cindy/__main__.py` reads the date, parses it and moves the file, one file at a time. Reproduced with exiftool 13.68:

- **Stops halfway:** a photo with the date `2024:13:45 99:00:00` raises `ValueError` in the middle of the loop. Four of six good photos were already moved, two weren't. Running Cindy again then hits [directories-treated-as-photos.md](directories-treated-as-photos.md).
- **An empty file:** stops the run with `Error reading n/empty.aae, code: 1`. The actual reason, "File is empty", is lost.

The handling of unknown file types doesn't work either:

- `if isinstance(result, UnknownFileTypeError)` prints the error, but the next line is `if`, not `elif`, so the same error is raised anyway.
- In the cases tried (random bytes, short garbage, empty files), `exiftool -json` didn't report "Unknown file type" on stderr, so `UnknownFileTypeError` was never raised.

## Proposed fix

Split the run into two steps: first work out every move, then do them. If any file fails in the first step, list all the failures and move nothing.

Decide what an unknown file type should do: skip with a message, or fail like the rest. Then either fix `UnknownFileTypeError` or remove it. To get the reason for a failure, request exiftool's `Error` tag too.
