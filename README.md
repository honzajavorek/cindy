# Cindy

## Why

I like photos as JPEG files.
That's why I regularly AirDrop my photos from a phone to my computer, then sort them to albums, then back them up to external drives and else.
The task is easier with a tool which takes a bunch of photos and sorts them to directories by date when they were taken.

## Installation

Cindy runs only on macOS. It needs Python 3.15 or newer and [exiftool](https://exiftool.org/) 12.62 or newer in the path.

```bash
$ brew install exiftool
$ uv tool install git+https://github.com/honzajavorek/cindy.git
```

## Usage

```bash
$ cindy ~/Pictures/foto/unsorted --dry-run
$ cindy ~/Pictures/foto/unsorted
```

Without an argument, Cindy sorts the current directory.
It moves files, it doesn't copy them: `x.jpg` taken on May 1, 2024 ends up as `2024-05-01/x.jpg`.
Screenshots go to `screenshots` instead, also by date, e.g. `screenshots/2025-02-11/`.
Other files go to directories by their kind:

-   `audio`: audio
-   `pdfs`: PDFs
-   `documents`: text documents, spreadsheets and presentations (`.rtf`, `.doc`, `.docx`, `.odt`, `.pages`, `.xls`, `.xlsx`, `.ods`, `.numbers`, `.ppt`, `.pptx`, `.odp`)
-   `texts`: `.txt` and `.md`
-   `damaged`: empty and damaged files of any kind, including photos and videos
-   `random`: photos and videos without the date they were taken, unless they belong elsewhere, see below
-   `files`: everything else, including a few rare formats exiftool doesn't recognize as media, e.g. MIDI

What to expect:

-   Cindy refuses to work outside of `/Users/honza/Code/cindy` and `/tmp`, unless the directory or any of its parents has `foto` in the name, in upper or lower case.
    Use `--force` or `-f` to sort another directory. You'll have to confirm it with Touch ID, which needs a Mac with Apple's command line tools (`xcode-select --install`).
-   `--dry-run` reads the files and does the same checks, then lists every move and changes nothing.
-   Cindy prints the full path of the directory once at the top, then lists files by paths relative to it.
-   Logs and incomplete downloads of `cindy pull`, directories, links and hidden files (except for `._x.jpg` files, where macOS keeps metadata of `x.jpg` on some external drives) stay where they are.
-   If any file can't be read, is locked in Finder, has an unreadable date, or would overwrite another one, Cindy lists the problems and moves nothing.
-   Files are damaged if exiftool says so. It can't recognize all damage, e.g. it doesn't notice a JPEG with the end missing.
-   Screenshots are recognized by the mark macOS and iPhone put in their metadata, or by the name macOS, browsers, Mull and Townscaper give them, e.g. `Screenshot 2025-02-11 at 16-43-08.png`. They're sorted by the date in their metadata. If it's missing, by the date in the name, or else by the date the file was created.
-   Screen recordings, e.g. `Screen Recording 2025-05-08 at 11.06.17.mov`, go to `recordings`, dated or not.
-   Undated videos downloaded by yt-dlp go to `memes`: names starting with `Video by `, or ending with an ID in brackets, e.g. `Clip [aB3dE6gH9jK].mp4` or `Clip [1000000000000001].mp4`.
-   Undated photos and videos from chat apps go to `chats`, by the date in the name, e.g. `chats/2025-09-18/signal-2025-09-18-071526.jpeg`. Recognized are the names of Telegram (`photo_2025-02-07 09.31.14`), Signal (`signal-2025-09-18-071526`) and WhatsApp (`WhatsApp Image 2025-11-04 at 12.36.48`). Files named otherwise, e.g. `IMG_1234.jpg`, go by the date they were modified if macOS noted that Signal or Telegram saved them. Either date is roughly when the file was sent or saved, not when the photo was taken.
-   For undated images which that doesn't decide, Cindy checks which app Apple Photos recorded as saving them. Safari downloads go to `downloads/YYYY-MM-DD/`. WhatsApp, Signal, Telegram and Facebook Messenger images go to `chats/YYYY-MM-DD/`. Cindy also treats undated JPEGs named with just a UUIDv4 (upper or lower case) as chat images when it has no more specific match. Other apps can use these names too. These folders use the file modification date, which can change after saving.
-   Any other photos and videos without a date go to `random/YYYY-MM-DD/`, by the date the file was created. That's often when it was saved or copied, not when the photo was taken.
-   Photos are sorted by the date they were taken. If it's missing, by the date they were digitized.
-   Videos with the date in UTC are sorted by the time zone of your computer.

Cindy never deletes or overwrites anything. If it needs to get rid of a file, it moves it to the Trash.

Sorting and merging are all or nothing. If anything fails, or you press Ctrl+C or close the terminal, Cindy moves everything back.
It only renames files, so this takes no extra space on the disk. Empty directories it has created go to the Trash.
If Cindy can't even do that, e.g. because of a power cut, no file is lost. Run the same command again to finish.
Pulling from Apple Photos is all or nothing for each item instead, see below.

### Finding files already in a collection

```bash
$ cindy todo ~/Pictures/foto/unsorted ~/Pictures/foto/albums --dry-run
$ cindy todo ~/Pictures/foto/unsorted ~/Pictures/foto/albums
$ cindy todo ~/Pictures/foto/unsorted ~/Pictures/foto/albums --compare-bytes
```

Cindy checks each file in the first directory, including all its subdirectories, against the whole collection, even on another disk.
It moves matches into `done` and the rest into `todo` in the first directory, leaving the collection alone.
Both keep the structure of the subdirectories, e.g. `trip/raw/c.jpg` moves to `todo/trip/raw/c.jpg`.
At the very end it says how many files went to each.
It creates both directories if needed and skips their contents on later runs.
Directories called `done` or `todo` deeper inside are ordinary ones.
The same location rules and `--force` apply to the first directory as for sorting.
The two directories must be separate.
Neither of them can be a package either, e.g. a Photos library.
Cindy moves macOS companions with their files and ignores `.DS_Store`.
If the first directory contains anything else unexpected at any depth, i.e. hidden files or directories, links, special files, pull logs, incomplete downloads or packages (directories which macOS shows as a single file, e.g. apps), Cindy lists all of it and moves nothing.
It moves nothing also if something is locked, or would be overwritten.
In the collection, hidden files and directories, links, special files, pull logs and incomplete downloads are skipped, but a package at any depth there stops it, too.

After moving the files, the directories they were in, including those which were empty before, go to the Trash. This needs macOS 15 or newer.
If a directory can't be trashed, or a new file appears in it meanwhile, the files stay sorted, the directory stays, and Cindy says so and ends with an error.
Run the same command again to clean it up.

For local files, Cindy checks the bytes of files of the same size, so it can find renamed copies.
It prefers these matches and shows the path in the collection with `(same by bytes)`.
If either file is only in iCloud, whether it's in the first directory or in the collection, Cindy warns you and uses the name and size without downloading the file.
It ignores case, Unicode normalization, Cindy's numbering and the `(burst)` marker.
The extension and `(edited)` marker still count.
Different files can match this way, so check the ones marked `(same by metadata)`.

Use `--compare-bytes` to require identical bytes for every match.
This can download offloaded files of the same size, including renamed ones.
`--dry-run` does the comparisons, including any requested downloads, and says which directories would go to the Trash, without moving files or creating directories.

### Merging directories

```bash
$ cindy merge ~/Pictures/foto/from-phone ~/Pictures/foto/albums --dry-run
$ cindy merge ~/Pictures/foto/from-phone ~/Pictures/foto/albums
```

Moves everything from the first directory to the second one, including subdirectories and hidden files.
What to expect:

-   Subdirectories which are only in the first directory move as they are. Those in both are merged the same way.
-   If the second directory has a file of the same name and the content is identical byte for byte, it stays, and the one from the first directory goes to the Trash. Dates and tags kept outside of the file, e.g. by Finder, aren't compared, and neither are `._x.jpg` files, where macOS keeps them on some external drives.
-   If the content is different, both files stay. The one from the first directory gets a number, e.g. `x (2).jpg`.
-   Files are only moved and renamed, never copied or changed. That's why both directories must be on the same disk.
-   Files are compared only if they have the same name and are in the same subdirectory.
-   In the end, the first directory goes to the Trash as a whole, with the identical files and `.DS_Store` files in it. This needs macOS 15 or newer.
-   Cindy looks for problems first, e.g. a link in a subdirectory which is in both, a file named as a directory, or something locked in Finder, then lists them and moves nothing.
-   Files which are only in iCloud are downloaded for the comparison, but just those with the same name and size in both directories. Cindy says which. It can take long, that's up to iCloud.
-   `--dry-run` does the same checks, then lists every move, new name and identical file, and changes nothing. It doesn't download files from iCloud, it lists those it can't compare without that.
-   The rules about `foto` and `--force` apply to both directories.

### Pulling from Apple Photos

```bash
$ cindy pull ~/Pictures/foto/unsorted
$ cindy pull ~/Pictures/foto/unsorted --since-days-ago=90 --dry-run
$ cindy pull ~/Pictures/foto/unsorted --compare-bytes
```

Downloads photos and videos taken in the last 30 days, or as many as `--since-days-ago` says, to the directory, then moves them to Recently Deleted on all devices. There Apple keeps them for about 30 days. It needs macOS 27 and Apple's command line tools (`xcode-select --install`).
What to expect:

-   Access to Photos belongs to the app where the terminal runs, e.g. Terminal or Ghostty. Allow it in System Settings > Privacy & Security > Photos.
-   Cindy skips photos and videos marked as favorites (♥) in Apple Photos. If any shot in a burst is a favorite, Cindy skips the whole burst. It checks again before moving items to Recently Deleted.
-   Cindy says how many older items it leaves alone, and when the newest item was taken, so that you can see if the phone hasn't uploaded everything yet. `--dry-run` also says how many items it would pull, their size and dates, and changes nothing.
-   Cindy reads the details only of the items it pulls, and before trashing looks just those up again. That takes seconds, even with a large library, unless `--since-days-ago` reaches far back.
-   Files have the bytes and names Apple Photos has, nothing is converted, except for slow motion, see below. Both their dates are set to when the photo was taken.
-   Edited photos and videos are downloaded in both versions, e.g. `IMG_1234.HEIC` and `IMG_1234 (edited).HEIC`. Live Photos come with their videos. Data which only Apple Photos can use, i.e. the recipe of an edit, is left out.
-   Unedited slow motion videos have no edited version in Apple Photos, although it plays them slowed down. So Cindy downloads the original, e.g. `IMG_1234.MOV`, and has Apple Photos export the slow motion version as `IMG_1234 (edited).MOV`. That's a new encoding in H.264 at 30 frames per second, with the date and location kept. The item is trashed only if both files are there.
-   Each such export differs, so a later run keeps the `(edited)` file which is already there, if it has the date the video was taken. It isn't exported again, unless with `--compare-bytes`, and then the new export goes to the Trash. Its size isn't known beforehand, so `--dry-run` and the check of free space count it as big as the original.
-   A burst is pulled whole: if any of its shots was taken in the last days, all of them are. Their files have ` (burst)` added to their names, e.g. `IMG_1234 (burst).HEIC` or `IMG_1234 (burst) (edited).HEIC`.
-   A burst is also trashed whole, or not at all: only if every shot of it is downloaded. This is because Apple Photos moves the whole burst to Recently Deleted when its cover shot is trashed. With a burst, let iCloud finish syncing on the phone before you pull, otherwise a shot which hasn't arrived yet may be trashed with the others. Cindy doesn't check or wait for that.
-   A file which is already in the directory isn't downloaded again: one with the name, or a numbered one, the exact size Apple Photos reports and the date the photo was taken as the date modified. So an interrupted run, e.g. of a large library, goes on where it stopped. The content isn't compared. With `--compare-bytes`, Cindy downloads everything and compares it byte for byte, which is slower and surer. If two items could be the same file, Cindy downloads them both and compares.
-   Cindy downloads 4 files at once, oldest first, which is about twice as fast for photos, as each waits a moment for iCloud. Videos aren't faster, and more files at once wouldn't help. Slow motion versions are exported one at a time.
-   While downloading, Cindy shows a progress bar with the number of files and items done, their size, and a rough estimate of the time left. The bar moves after each file, so it stands still while only long videos are left. It's left out if the terminal isn't there, e.g. errors are redirected to a file.
-   What happens to each file is written to a log in the directory, e.g. `cindy-pull 2026-05-01 at 14.03.05.log`, together with everything the terminal shows. Each run has its own. `--dry-run` writes none. Sorting leaves the logs where they are, merging moves them like other files.
-   Problems and warnings, including whatever `photos.swift` or macOS print as errors, show up as they happen. Problems are listed again in the end.
-   A file being downloaded is called e.g. `cindy-pull-0f3a….part` until it's complete. Downloaded files, and those already there which count as them, are never left hidden in Finder.
-   Nothing is overwritten. If the name is taken by a different file, the new one gets a number, e.g. `IMG_1234 (2).HEIC`. If a downloaded file turns out to be identical to one already there, Cindy uses that one and moves the new download to the Trash, so running it again adds no copies.
-   Hidden photos, shared albums, audio and items you can't delete stay where they are.
-   Each item is all or nothing: it's trashed only if all its files are downloaded, unchanged in Apple Photos, and still in the directory with the right size.
-   Before trashing, Cindy says how many items it's about to move, then macOS asks for confirmation. Declining it leaves everything in both places.
-   Ctrl+C trashes nothing. Complete files stay, incomplete ones go to the Trash. If Cindy crashes or you close the terminal, the next run cleans them up.
-   The rule about `foto` doesn't apply and there's no `--force`, because pulling only adds files.

Cindy never lets free space drop to 1 GB, neither on the disk with the directory, nor on the one with the Photos library. When there's not enough, it stops downloading and offers to trash what's done. So a large old library is best pulled to an external drive, raising `--since-days-ago` step by step, so that each round ends with trashing. The photos stay in Recently Deleted for about 30 days, which leaves time to compare them with other copies.

To sort a directory called `merge`, `pull`, `sort` or `todo`, use `cindy ./merge` or the corresponding path.

## Development

1.  You'll need [uv](https://docs.astral.sh/uv/) installed.
2.  Clone the repository: `git clone git@github.com:honzajavorek/cindy.git`
3.  Go to the project directory: `cd cindy`
4.  Create the environment and install dependencies: `uv sync`
5.  Turn on the commit hook: `git config core.hooksPath .githooks`

Run the checks with `uv run ruff format`, `uv run ruff check`, `uv run mypy` and `uv run pytest --cov`.
The tests need `exiftool`, too.

## Name

> The woman throws a dish of lentils into the ashes for her to pick up, guaranteeing her permission to attend the festival if she can clean up the lentils in two hours. When the girl accomplished the task in less than an hour with the help of a flock of white doves that came when she sang a certain chant, the stepmother only redoubles the task and throws down even a greater quantity of lentils.

Cindy is short of [Cinderella](https://en.wikipedia.org/wiki/Cinderella).
