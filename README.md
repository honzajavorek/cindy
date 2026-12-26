# Cindy

## Why

I like photos as JPEG files.
That's why I regularly AirDrop my photos from a phone to my computer, then sort them to albums, then back them up to external drives and else.
The task is easier with a tool which takes a bunch of photos and sorts them to directories by date when they were taken.

## Installation

Cindy needs Python 3.15 or newer and [exiftool](https://exiftool.org/) 12.62 or newer in the path.

```bash
$ brew install exiftool
$ uv tool install git+https://github.com/honzajavorek/cindy.git
```

## Usage

```bash
$ cindy ~/Pictures/foto/unsorted
```

Without an argument, Cindy sorts the current directory.
It moves files, it doesn't copy them: `x.jpg` taken on May 1, 2024 ends up as `2024-05-01/x.jpg`.
Screenshots go to `screenshots` instead, even if they have a date.
Other files go to directories by their kind:

-   `audio`: audio
-   `pdfs`: PDFs
-   `documents`: text documents, spreadsheets and presentations (`.rtf`, `.doc`, `.docx`, `.odt`, `.pages`, `.xls`, `.xlsx`, `.ods`, `.numbers`, `.ppt`, `.pptx`, `.odp`)
-   `texts`: `.txt` and `.md`
-   `damaged`: empty and damaged files of any kind, including photos and videos
-   `files`: everything else, including a few rare formats exiftool doesn't recognize as media, e.g. MIDI

What to expect:

-   Cindy refuses to work outside of `/Users/honza/Code/cindy` and `/tmp`, unless the directory or any of its parents has `foto` in the name, in upper or lower case.
    Use `--force` or `-f` to sort another directory. You'll have to confirm it with Touch ID, which needs a Mac with Apple's command line tools (`xcode-select --install`).
-   Cindy prints the full path of the directory once at the top, then lists files by paths relative to it.
-   Directories, links, hidden files, and photos or videos without a date (except screenshots, screen recordings, memes and files from chat apps) stay where they are.
-   If any file can't be read, has an unreadable date, or would overwrite another one, Cindy lists the problems and moves nothing.
-   Files are damaged if exiftool says so. It can't recognize all damage, e.g. it doesn't notice a JPEG with the end missing.
-   Screenshots are recognized by the mark macOS and iPhone put in their metadata, or by the name macOS, browsers, Mull and Townscaper give them, e.g. `Screenshot 2025-02-11 at 16-43-08.png`.
-   Screen recordings, e.g. `Screen Recording 2025-05-08 at 11.06.17.mov`, go to `recordings`, dated or not.
-   Undated videos downloaded by yt-dlp go to `memes`: names starting with `Video by `, or ending with an ID in brackets, e.g. `Clip [aB3dE6gH9jK].mp4` or `Clip [1000000000000001].mp4`.
-   Undated photos and videos from chat apps go to `chats`, by the date in the name, e.g. `chats/2025-09-18/signal-2025-09-18-071526.jpeg`. Recognized are the names of Telegram (`photo_2025-02-07 09.31.14`), Signal (`signal-2025-09-18-071526`) and WhatsApp (`WhatsApp Image 2025-11-04 at 12.36.48`). Files named otherwise, e.g. `IMG_1234.jpg`, go by the date they were modified if macOS noted that Signal or Telegram saved them. Where there's no `xattr`, e.g. on Linux, only names count. Either date is roughly when the file was sent or saved, not when the photo was taken.
-   Photos are sorted by the date they were taken. If it's missing, by the date they were digitized.
-   Videos with the date in UTC are sorted by the time zone of your computer.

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
