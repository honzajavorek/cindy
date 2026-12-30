# Preview a merge

With `cindy merge SOURCE TARGET --dry-run`, show where entries would move,
including numbered names, which duplicates would stay in SOURCE and that
SOURCE would go to the Trash. Keep the usual permissions, comparisons and
preflight errors. Leave both directories untouched. Ordinary merges stay unchanged.

## Approaches

Report the existing merge plan and return before the transaction. This keeps
both modes in agreement and avoids the risk of temporarily moving files and
rolling back. A count alone would hide the filenames people need to check.
