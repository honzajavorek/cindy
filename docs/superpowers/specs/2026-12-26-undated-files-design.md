# Chats, memes and recordings go to their own directories

**Status:** approved

## Why

The author needs to tidy up folders where phone photos are mixed with everything else. After a run, 101 files of a real folder stayed unsorted, all because they have no date inside. The old Cindy sorted those by the date the file was modified, so memes ended up among photos. Most files without a date aren't the author's own photos and shouldn't be sorted like them.

## What

The first rule that matches wins. "Undated" means there's no date taken inside.

1. **Screenshots** (images) go to `screenshots/`, dated or not. The mark in metadata and the browser name work as now. New are these names:
   - macOS, for files which lost the mark: `Screenshot 2025-08-05 at 17.23.46`. The hour isn't padded: `Screenshot 2025-01-17 at 8.12.35`, `at 0.37.52`
   - Mull on Android: `Screenshot_20250924-113407_Mull`, possibly numbered: `Screenshot_20250924-113407_Mull_1.webp`
   - Townscaper: `Townscaper 2025-04-19 07-15-33`
2. **Screen recordings** (videos), named like `Screen Recording 2025-05-08 at 11.06.17`, go to `recordings/`, dated or not. Until now, dated ones were sorted by date.
3. **Dated** photos and videos go to `2026-05-01/`, as now.
4. **Memes** (undated videos) go to `memes/`. These are videos downloaded by yt-dlp: the name starts with `Video by `, or ends with an ID in brackets, either 11 characters (`[aB3dE6gH9jK]`) or only digits.
5. **Chats** (undated images and videos) go to `chats/2025-09-18/`:
   - by the date in the name: `photo_2025-02-07 09.31.14`, `signal-2025-09-18-071526`, `WhatsApp Image 2025-11-04 at 12.36.48`
   - otherwise, if macOS noted that Signal or Telegram saved the file, by the date it was modified
6. The rest stays where it is.

Names must match exactly, including the shape of dates. In `chats`, where the date comes from the name, an impossible date is a problem, so nothing is moved. Screenshot and recording names don't use their date, so it isn't checked.

On the real folder, 58 of the 101 files get sorted: 42 to `chats`, 9 to `memes`, 5 to `recordings`, 2 to `screenshots`.

## Good to know

- **Photos named `IMG_1234.jpg` without a date** came from Signal, which removes it. macOS keeps the name of the app which saved a file in the `com.apple.quarantine` attribute. 8 of 9 such photos have Signal there. The ninth was downloaded by a browser, so it stays.
- **Dates in `chats` aren't when the photo was taken**, but roughly when it was sent or saved. For Telegram, the date modified matches the one in the name for 30 of 31 files, the date created only for 20.
- **Memes sent through a chat app** end up in `chats`. Downloaded videos which aren't funny end up in `memes`.

## Not now

- Memes among images, see `docs/issues/memes-stay-unsorted.md`.
- Vertical and short videos as memes: it would add 2 files, but family videos sent through a chat app look the same.
- A directory for the rest.
- WhatsApp files under other names. There was no such file to learn from.

## Approaches

- **Names and the app which saved the file (picked):** takes about 0.2 s for a folder of 800 files.
- **Date modified for everything undated**, as in the old Cindy: nothing stays, but memes mix with photos again.
- **Apple's image recognition:** about 1.1 s per image, too slow.

## How

- A new module reads the attribute with a single run of macOS's `xattr` over many files. Exiftool can read it too, but it made a run 4.6 s longer. Where there's no `xattr`, e.g. in CI on Linux, chats are recognized only by name.
- `exiftool.py` also reads `FileModifyDate`.
- `plan.py` decides, and stays pure. It gets the names of the apps as plain data.
- `__main__.py` creates nested directories, and looks for conflicts in both `chats` and the date directory in it.
- `README.md` changes together with the behavior.
