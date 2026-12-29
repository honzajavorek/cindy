# Pull photos from Apple Photos

**Status:** approved

## Why

The author gets photos from an iPhone by selecting 200 at a time, sending them by AirDrop, and deleting them on the phone. iCloud Photos already brings them to the Mac. Cindy can download them to a directory and move them to Recently Deleted, without anyone opening the Photos app.

## What

```bash
$ cindy pull ~/Pictures/foto/unsorted
$ cindy pull ~/Pictures/foto/unsorted --since-days-ago=90 --dry-run
```

1. **Choose:** photos and videos taken in the last `--since-days-ago` days, 30 by default. Cindy also says how many older ones it leaves alone, and when the newest one was taken, so that it's visible if the phone hasn't uploaded everything yet.
2. **Download:** oldest first, 4 files at once, straight to the directory, which must exist. See below.
   - Files which are there already are skipped, see below.
   - Files have the bytes Apple Photos has, nothing is converted.
   - Files keep their original names. If the name is taken, the new file gets a number, e.g. `IMG_1234 (2).HEIC`, as when merging. If the file in the way is identical, e.g. after an interrupted run, it's used instead, and the new one goes to the Trash.
   - A burst is a unit: if any of its shots is that recent, all of them are chosen. Their files are named after each shot's own name plus ` (burst)`, e.g. `IMG_1234 (burst).JPG`, or `IMG_1234 (burst) (edited).HEIC`.
   - If the photo was edited, both versions are downloaded, the other one as `IMG_1234 (edited).HEIC`. If it's a Live Photo, so is its video.
   - Unedited slow motion video (media subtype `videoHighFrameRate`, a video and adjustment data, no full-size video) has no edited version to copy. The original is downloaded, and Apple's own rendering of the slow motion, named like an edited version, `IMG_1234 (edited).MOV`. See below.
   - Dates created and modified are set to when the photo was taken.
3. **Trash:** once downloading ends, Cindy says how many items it's about to trash. Then macOS shows its own confirmation, which is the only one: a Touch ID prompt before it would add nothing. The items go to Recently Deleted on all devices, where Apple keeps them for about 30 days.

`--dry-run` stops after the first step, and shows the number of items, their total size and the range of dates.

The rule about `foto` in the path doesn't apply and there's no `--force`, because pulling only adds files.

## Never lose a photo

Pulling can't be all or nothing, as the rest of Cindy is. It's all or nothing for each item instead:

- Each file is downloaded under a temporary name, `cindy-pull-<32 hex digits>.part`, in the same directory. The name doesn't start with a dot: iCloud Drive hides such a file within seconds, and it stays hidden after the rename. A file which gets its name, or one already there which counts as a download, has the hidden flag cleared. Sorting skips temporary names, and the next pull trashes leftovers, also those of earlier versions with a dot. It gets its real name only if its size is what Apple Photos says it should be. The rename never overwrites anything.
- An item is done only when all its files are. Otherwise it stays in Apple Photos, Cindy lists it as a problem, and goes on with the next one. In the end, Cindy exits with an error.
- An item with a kind of file Cindy doesn't know, or without the original, is a problem, too, and so is an adjusted item without the edited version, other than unedited slow motion. Data only Apple Photos can use, i.e. the recipe for an edit, is left out on purpose.
- Before trashing, Cindy looks the downloaded items up again, and checks that all files of the item are in place with the right size, and that the item hasn't changed since it was listed.
- A burst is trashed only if every shot of it which this lookup finds passes. Otherwise the whole burst stays, with one problem line about it.
- The script checks again that all shots of a burst whose cover it's about to trash were asked for, else it trashes nothing. Then it passes to macOS only the cover of the burst.
- A shot which iCloud hasn't brought to the Mac yet can't be seen, so the README tells the user to let syncing finish first when there's a burst. Cindy doesn't wait for it.
- Ctrl+C or a crash means nothing is trashed. Complete files stay, incomplete ones go to the Trash.
- If the user declines the confirmation of macOS, everything stays in both places.

## Files which are there already

Downloading a large library again after an interrupted run took as long as the first time. So a file in the directory counts as the one to download, and isn't downloaded, if it has the planned name or a numbered one, the size Apple Photos reports, and was modified when the item was taken, within 2 s for FAT disks. A rendering has no known size, its rule is under Slow motion. Then it counts towards its item as a downloaded one does, and is checked again before trashing.

- One file stands for one file only. If more files to download could be the same one in the directory, e.g. two items of the same name, size and date, it stands for none of them: they're downloaded and compared.
- A file which was skipped for one isn't used for another, even if the bytes are the same.
- The content isn't compared, which is the price of the speed. `--compare-bytes` downloads everything and compares byte for byte.

## What it shows

A line per file was useless with thousands of items.

- While downloading, a progress bar on stderr: share of bytes, files and items done, skipped ones included, and the time left, estimated from the rate of the downloaded ones so far. It moves after each file, whichever finishes first. It's Cindy's own few lines, not click's, so that messages can be printed above it. Without a terminal there's no bar, only the lines before and after.
- Details of each file go to a log in the directory, `cindy-pull YYYY-MM-DD at HH.MM.SS.log`, numbered if taken, with everything the terminal shows except the bar, and why a run stopped. `--dry-run` writes none. Sorting skips files named like that, merging treats them as any other.
- Problems are shown as they happen, and again in the end. What the script writes to stderr is passed on verbatim as it comes, also when it succeeds. The script writes to a file, which Cindy reads while waiting for its output, so that no pipe can fill up.

## Downloading at once

One file at a time was slow. Photos each waited about a second for iCloud, so downloading 4 at once makes them about twice as fast. Videos get no faster, and 8 or 16 at once add nothing.

- Results come as files finish, so they're matched to files by item ID, resource index, and whether it's a rendering, which has the index of its video. Numbers of files of the same name go by which finishes first.
- Renderings are exported one at a time, as they need the main run loop. Other files go on downloading meanwhile, but no new ones start.
- A file fails after 2 minutes without data. Before its first data, data of any other file counts, as its request may be waiting behind them.
- A failed file is that item's problem, as before. Running out of space stops the run: no more files start, the running ones finish if they fit, then the script says so.

## Slow motion

`PHImageManager.requestExportSession(forVideo:)` with the current version and the highest quality preset gives the slowed down video (H.264, 30 fps), with the date and location kept. The passthrough preset silently gives the highest quality one, so that one is asked for. The answer never comes while the main thread is blocked, so the script runs its run loop.

- The rendering is written to a temporary name like other files, and the export never overwrites.
- Its size isn't known beforehand. The original's size counts as an estimate for the free space before the export, and for `--dry-run`. While exporting, the script stops if free space gets close to 1 GB, and after 2 minutes without progress of the download from iCloud or of the export. Until it hears of its own, progress of the files being downloaded counts, as it may be waiting behind them.
- It's done only if the export completed and isn't empty. Before trashing, its size has to be the same as after the download.
- Exports aren't byte-identical, so a rendering can't be compared with the one of an earlier run. A file with its name, or a numbered one, is used instead if it isn't empty and was modified when the video was taken, within 2 s for FAT disks. Only a complete download gets both the name and the date. It isn't exported again, unless with `--compare-bytes`, and then the new export goes to the Trash.

## Disk space

Cindy never lets free space drop to 1 GB, neither on the disk with the directory, nor on the one with the Photos library, where macOS may keep what it downloads. It checks both before each file, counting with its size and the bytes still to come of the files being downloaded, and regularly while downloading. When there's not enough space, it starts no more files, lets the running ones finish if they fit, and offers to trash the items which are done. That way a large library can be pulled in several rounds.

A large old library is best pulled to an external drive, raising `--since-days-ago` step by step, so that each round ends with trashing. Photos stay in Recently Deleted for about 30 days, which leaves time to compare them with other copies.

## Good to know

Tried on macOS 27.3 with a real library, only reading from it:

- PhotoKit downloads originals which are only in iCloud. Out of 12 photos, all had the expected size, and the 3 checked had the date with the time zone, camera and location inside.
- What PhotoKit gives is what AirDrop sends: 14 photos and 2 videos were identical byte for byte. Two more videos didn't finish within the 15 s the test allowed.
- AirDrop sets both dates of the file to when the photo was taken, too. It also adds extended attributes, i.e. `com.apple.quarantine` and internal ones of Apple Photos (`com.apple.assetsd.*`). Cindy doesn't add them.
- The size and the name of each file are known before downloading. The size needs macOS 27.
- Access to Photos belongs to the app where the terminal runs, e.g. Ghostty or Herdr Core. It's off until the user allows it in System Settings → Privacy & Security → Photos. Cindy has to say so if it's refused.
- Previews (`PHImageManager`) come back empty in a command line program, so Cindy doesn't use them.

Trying the finished command, one photo was moved to Recently Deleted, and an edited photo and a video were downloaded.

Bursts, tried by hand on macOS 27.3: `deleteAssets` on only the cover shot moves the whole burst to Recently Deleted, on another shot just that one. Recover restores the burst as a unit. Passing all 40 shots of a burst, cover included, made the confirmation of macOS say "79 photos: 40 from one burst and 39 others", evidently counting the other shots twice. So only the cover is passed, and `cindy pull` of a whole burst then worked: all 40 shots downloaded and moved to Recently Deleted.

Shots which aren't the cover, hidden ones and picks get no handling of their own.

## Not now

- Hidden photos, shared albums, and items the user isn't allowed to delete. Cindy leaves them alone.
- Skipping favorites.
- Running on its own on a schedule: trashing needs the user anyway.
- Sorting right after pulling. Run `cindy` on the directory.

## Approaches

- **PhotoKit in a Swift script (picked):** the official way, works with originals which are only in iCloud, and can trash them. Cindy already has a Swift script for Touch ID.
- **Image Capture over a cable:** no iCloud needed, but it needs the cable.
- **osxphotos:** reads the database of the Photos app directly, so new versions of macOS break it. Its support for macOS 27 was only experimental when we looked.
- **icloudpd:** imitates the iCloud website, and its users report problems with logging in.

## How

- `photos.swift` talks to Apple Photos and does nothing else: it lists items taken since a date as JSON, looks items up by their IDs, downloads files to paths it's given while watching free space, and trashes items by their IDs.
- `photos.py` runs the script and strictly parses what it prints.
- Reading the files of an item takes about 2 ms, which is minutes for a large library. So the script gets the date, and only counts the older items. It also chooses the shots of a burst, as only it sees the older ones. Before trashing, only the downloaded items and the shots of their bursts are read.
- `pull.py` is pure: says since when to pull, decides which files to download and how to name them, and which items are safe to trash.
- `journal.py` writes to the terminal and the log.
- `__main__.py` adds the command. `trash.py` and `number_path()` are reused.
- Tests replace the script with a fake one, so they never touch the real library. The real script is only type-checked, as `touchid.swift` is. Downloading and trashing are tried by hand.
- `AGENTS.md` gets the exception from all or nothing, `README.md` the new command.
