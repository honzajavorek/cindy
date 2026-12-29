# Trashing a whole burst by `cindy pull` is untried

**Severity:** medium

Tried by hand on macOS 27.3: `deleteAssets` on only the cover shot of a burst moves the whole burst to Recently Deleted, on another shot just that one, and Recover restores the burst as a unit. So `cindy pull` trashes a burst only if all its shots are downloaded.

Passing all 40 shots, cover included, made the confirmation of macOS say "79 photos: 40 from one burst and 39 others". So `photos.swift` now passes only the cover.

Still to be tried: `cindy pull` of a whole burst, i.e. that all its shots end up in the directory and in Recently Deleted. Delete this file then.
