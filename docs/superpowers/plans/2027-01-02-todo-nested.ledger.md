# SDD ledger — plan: docs/superpowers/plans/2027-01-02-todo-nested.md

## Pre-flight
| Pair / task | Checked | Found |
|---|---|---|
| 1 + 3 | 1 sets File.offloaded of sources, 3 consumes it; both edit __main__.py, README, test_main_todo.py | consistent, run in order |
| 2 + 3 | 2 produces find_packages(directories) -> set[Path], 3 consumes it | consistent |
| 1 + 2 | no shared file or interface | clean |
| 1 | tests against code it specifies | clean |
| 2 | tests against code it specifies | clean |
| 3 | tests against code it specifies, and against the spec | clean |

Review: one `reviewer` for tasks 1-3 (plan), then `final-reviewer`.

## Progress
- Tasks 1-3 implemented: f9c3360, e66b92c, 7e70e54. Review: changes requested.
- Ruling: fix findings 1 (blocking) and 3 (SALAD itself a package) together; finding 2 (orphan `._trip`) goes to docs/issues — rare, loses nothing — cost if wrong: a rerun stops with `hidden`.
- Ruling: finding 4 (merge check_links into find_conflict) dropped, it would change how `sort` behaves.
- Ruling: keep the link check below done/todo added beyond the brief — without it files could leave the salad.
- Fixes 732ef36 approved by `reviewer`; its can-wait (wording of the issue) fixed in the next commit, left to the final review.
- Final review: changes requested (3). Findings 2 and 3 fixed in e927735.
- Decision (Honza): no more work on packages, there are none in practice. Finding 1: no code change, the spec now says the collection scan looks inside packages.
- Final re-review: approved up to e927735 (round 1 by GPT-6.3 Astra, round 2 by Opus after the Codex usage limit, reset 1:41 PM).
- Dropped [can wait]: test of --compare-bytes with a companion; moving the Move/explanation into a pure function; sharing the traversal of the two scans.
- Reports of the checks at 712759f: ruff, mypy pass, 682 tests, 100% coverage.
