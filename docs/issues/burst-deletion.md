# Trashing a photo of a burst may trash the others

**Severity:** high

`cindy pull` treats photos of a burst as separate items, each pulled and trashed on its own. It isn't documented, and we haven't tried, whether `deleteAssets` in `trash()` of `src/cindy/photos.swift` on one of them trashes the other photos of the burst, too. If it does, a photo which failed to download might get trashed with the rest. It would stay in Recently Deleted for about 30 days.

## Proposed fix

Try it with a throwaway burst: trash one of its photos and see what's in Recently Deleted. If the others go too, treat the whole burst as one item, so that it's trashed only if all of them are downloaded.
