# SDD ledger — plan: docs/superpowers/plans/2026-12-26-undated-files.md

Spec: docs/superpowers/specs/2026-12-26-undated-files-design.md
Setup: main fast-forwarded from 6f9f4e4 to detect (4d09601), docs only. Work on main (local mode).

## Pre-flight
| Tasks | Produces / consumes | Finding |
|---|---|---|
| 1 / 2 | both add name rules to plan.py | rule order comes from the spec: screenshots, recordings, dated, memes, chats |
| 1,2 / 3 | 3 adds chats after memes; nested target chats/<day> | a meme name wins over a chat name; consistent |
| 3 / 4 | 4 reuses the chats/<day> target and conflict checks | consistent |
| 1-4 | README.md changes in each | sequential, no conflict |
| 1 | tests match text | names are in the spec, not the brief: implementers read both |
| 2 | tests match text | clean |
| 3 | tests match text | clean |
| 4 | new quarantine.py does I/O, plan.py stays pure | AGENTS.md update is in the task |
| 5 | "dry run" | Ruling: the CLI has no dry run, so call list_files + read_metadata + plan_moves from a scratch script — adding an option is not in the spec — nothing moves either way |
Ruling: an impossible date is a problem only where the date in the name is used (chats, Task 3) — the plan puts it there, screenshots and recordings ignore the date — if wrong, a file with a nonsense date gets moved to screenshots/recordings, still recoverable
Task 1: cheap label was wrong — review rejected 91791ef (Mull suffix _1, one-digit hour in macOS names); redone by implementer
Deferred (tell Honza): Screenshot_2025-10-21_at_15.44.09.png matches no rule, not in spec
Task 1: complete (commits 4d09601..21c16fb, review clean). Minor: --help in __main__.py doesn't mention recordings — add with Task 3
Task 2: cheap label was wrong — review rejected f44757e (test can't catch match→search, --help outdated); fixed by implementer
Task 2: complete (commits 21c16fb..553bf94, review clean)
Task 3: complete (commits 553bf94..44dbd00, review clean)
Task 4: complete (commits 44dbd00..fd2bc5c, review clean after one fix round)
Task 5: dry runs done. LEFTOVERS 42 chats, 9 memes, 5 recordings, 2 screenshots, 43 staying. BORDEL: 61 changed (58 leftovers + 3 dated screen recordings, named by the design). Nothing moved. Added steps <=0.12 s.
Final review: approved (summary in final-review.md). Its notes: spec and memes issue corrected, /usr/bin/xattr, comment on the recording pattern.
Ruling: before the push, real video titles and IDs in tests and examples were replaced by made-up ones and the unpushed commits rewritten (the repo is public) — publishing them can't be undone — if wrong, only test names differ. Commit hashes above predate the rewrite.
Already public before this run: two real video IDs in the spec and plan on origin/main (4d09601). Removing them needs a force push, the author's call.
