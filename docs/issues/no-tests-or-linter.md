# There are no tests, linter or CI

**Severity:** medium

- The repo has no tests, although the tool moves files that may have no other copy. Two past fixes, for empty dates and for file names starting with a dash, have no regression test.
- `pyproject.toml` has no development dependencies, so neither pytest nor ruff is set up. Ruff currently finds one problem, unsorted imports in `src/cindy/__main__.py`.
- There are no GitHub Actions workflows, so Dependabot's pull requests are merged without any check.

## Proposed fix

Add pytest and ruff to the `dev` dependency group. Start with tests for `get_date()` and `parse_date()`, then add one end-to-end test that sorts a temporary folder. Add a small workflow that runs both on pull requests.
