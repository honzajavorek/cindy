# Screenshots named with underscores aren't recognized

**Severity:** low, one file seen

`Screenshot_2025-10-21_at_16.27.38.png` in a real folder matches none of the screenshot names, so unless it has the mark in metadata, it goes to `random/`, or among photos if it has a date.

## Proposed fix

Ask the author where such names come from, then add that exact shape.
