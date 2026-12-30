# Separate files already in a collection

Run `cindy todo SALAD COLLECTION` to leave only new files to sort in
`SALAD/todo`. Put likely and verified duplicates in `SALAD/done`. Keep both
copies. Scan the top level of SALAD like sort, including its exclusions and
companion handling. Search COLLECTION recursively across disks, skipping
hidden entries, links, special files, pull logs and partial downloads.
Never change the collection. Fetching directory listings is fine.

## Approaches

Name and size alone can mistake different content for a copy. Requiring
matching timestamps misses copies whose dates changed. Comparing every
candidate by bytes can download a large part of an iCloud collection.
Use the chosen hybrid per file. Index by logical size, then compare local
candidates by bytes regardless of name. Only for offloaded candidates,
accept matching size and name, ignoring case, Unicode normalization
differences, Cindy numbering and the burst marker. Keep extensions and
edited markers significant. Prefer a byte match. A local mismatch can
never itself count as a metadata match. Treat each file separately.
With `--compare-bytes`, allow downloads of same-size candidates and
accept only byte matches, even for renamed files.

After inventory and before comparisons, warn when the collection contains
offloaded files and metadata matching is enabled. Show the matching relative
path and label each match `(same by metadata)` or `(same by bytes)`.
Summarize e.g. `Done: 2 files (1 by bytes, 1 by metadata)` and `Todo: 1 file`.
`--dry-run` performs comparisons, including requested downloads, without moves.

Apply the usual location check and `--force` to SALAD. Reject overlap,
unsafe output paths, locks and collisions before moving anything. Reuse
real output directories without reprocessing their contents. Create both
even if empty. Use Transaction for rollback. Stop on scan or read errors.
