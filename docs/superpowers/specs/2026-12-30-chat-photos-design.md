# Sorting undated chat photos and downloads

Keep existing screenshot and embedded date rules. For otherwise unsorted
photos, use the app recorded by Apple Photos when identifiable. Mobile Safari
goes to `downloads/YYYY-MM-DD/`. Telegram, WhatsApp, Signal and Facebook Messenger
go to `chats/YYYY-MM-DD/`.
A JPEG whose entire name before the extension is a canonical UUIDv4 in
either case also belongs in chats when no more specific evidence is available.
That filename is a heuristic and can catch unrelated images.

Use the local calendar day in FileModifyDate as for existing chat imports.
For the observed Photos exports it agreed with the date added. It can change
after editing. Preserve existing chat names and quarantine rules. Keep other
unknowns in place. Never change file contents or inspect the Photos library.
