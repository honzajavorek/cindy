# Chat photo sorting

- Confirmed the old planner skips both upper- and lowercase UUIDv4 JPEGs.
- Included all four requested messenger apps. Use the existing modification day fallback for undated photos. The UUID rule can classify unrelated JPEGs as chats.
- Task 1 b2a0b90. Group review by GPT-6.2 Sol approved after c56ded6 tested the printed explanations and a failed creator lookup.
- Codex stopped on its usage limit during the final review. Claude Opus 5.6 took over.
- Final review by Claude Opus 5.6 approved after 17a844f: quarantine decides before the Photos creator, bundle IDs are tested as strict. All 632 tests passed with 100% branch coverage, Ruff and mypy passed.
- Not verified on real exports: the format of the creator attribute. An unexpected value stops the sort and moves nothing.
