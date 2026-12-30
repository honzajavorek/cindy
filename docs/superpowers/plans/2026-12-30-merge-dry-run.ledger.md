# Merge dry run progress

- Design and plan f7547c4, by Codex, which stopped on its usage limit before any code. Claude Opus 5.6 took over.
- Task 1 62d82f0. All 618 tests passed with 100% branch coverage, Ruff and mypy passed.
- Final review by Claude Opus 5.6 approved. It ran the command on made-up directories: names, contents, inodes and times stayed the same. The real merge was covered only by tests with the fake Trash.
- Left as is: the preview and the real merge each build their own lines of output.
