# Screenshots go to their own directory

**Status:** approved

## Why

Unsorted folders are mostly screenshots. They have no date taken, so Cindy skips them and they stay in the way. This is the first small step towards sorting files by what's in them. Cindy only needs to work well on the author's Mac.

## What

- An image is a screenshot if its `UserComment` is exactly `Screenshot` (macOS and iPhone write that), or if its name starts like `Screenshot 2026-11-30 at 10-02-59` (browsers write that, without the mark).
- Screenshots move to `screenshots/` next to them and keep their name, even if they have a date.
- Damaged files, conflicts and everything else work as before. Any problem still means nothing is moved.

## Not now

- Screen recordings: they're videos, sorted by date as before.
- Subdirectories: Cindy doesn't look into them.
- Undated photos, PDFs, themes, deleting.

## Approaches

Measured on a real folder with 905 files, 709 of them images:

- **Metadata and names (picked):** the mark finds 402 screenshots, the name 161 more. Exiftool runs anyway, so it costs nothing extra.
- **Apple's Vision through a Swift helper:** at 50% confidence it finds only 257 of the 402 marked screenshots, because it labels what's in the picture, e.g. a kitchen. It flags 7 of the 88 images which are neither marked, named like that, nor taken by a camera. It may be useful later for themes.

## How

`exiftool.py` reads `UserComment`. `plan.py` decides, and stays pure. `Move.date_origin` becomes a general reason, as screenshots don't use a date.
