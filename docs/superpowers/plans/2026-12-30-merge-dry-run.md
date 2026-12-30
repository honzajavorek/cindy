# Preview a merge
**Status:** In progress

Use the existing Click command and merge planner. One review group covers the change.

## Task 1. Show the plan before any changes
**Implementer:** cheap

- [ ] In tests/test_main_merge.py use run, write, read and the fake Trash to verify
      --dry-run previews a move, nested rename, duplicate and source disposal
      without changes. Check a conflict still fails. Run the new tests and see them fail.
- [ ] In src/cindy/__main__.py add a boolean --dry-run option to merge.
      Keep all checks, label the preview, print planned relative paths and reasons,
      duplicates and source Trash action, then return before all_or_nothing.
      Document the option in README.md in the same commit.
- [ ] Run Ruff format checks, Ruff lint, mypy and pytest --cov with uv.
- [ ] Review the change and verify integration.
