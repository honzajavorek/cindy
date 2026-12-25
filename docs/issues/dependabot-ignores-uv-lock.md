# Dependabot doesn't update uv.lock

**Severity:** low

The project moved from Poetry to uv in April 2026, but `.github/dependabot.yml` still uses `package-ecosystem: pip`. Dependabot runs daily and since then it has only updated the `uv_build` range in `pyproject.toml`.

`uv.lock` still has click 8.3.2, while 8.5.1 came out in November 2026. Dependabot's log from 2026-12-25 says "No update possible for click", because `click>=8.1.8` already allows it.

The `github-actions` entry has nothing to update, as the repo has no workflows.

## Proposed fix

Change `pip` to `uv`, which Dependabot supports. Remove the `github-actions` entry, or keep it if CI gets added (see [no-tests-or-linter.md](no-tests-or-linter.md)).
