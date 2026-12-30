# Chat photos and downloads

**Status:** In progress

[Design](../specs/2026-12-30-chat-photos-design.md)

## 1. Sort undated photos by source and UUID

**Implementer:** standard (two-pass planning and macOS attributes interact)

- [ ] Extend tests/test_plan.py from the failing UUID examples. Cover Safari overriding UUID, Telegram, unrelated apps, date precedence and malformed dates. Exercise real temporary xattrs with exiftool in tests/test_main.py.
- [ ] In quarantine.py batch read com.apple.assetsd.creatorBundleID alongside quarantine for candidates. Match com.apple.mobilesafari, ph.telegra.Telegraph, net.whatsapp.WhatsApp, org.whispersystems.signal and com.facebook.Messenger exactly. Keep unknown creators from masking quarantine. Test missing attributes and errors. Keep parsing pure.
- [ ] Update plan.py and __main__.py so the preliminary pass still requests app evidence for undated UUID JPEGs. Use MIME image/jpeg and a full UUIDv4 stem, preserve existing rules and explain each move. Update README.md in the behavior commit.
- [ ] Run uv run ruff format --check, uv run ruff check, uv run mypy and uv run pytest --cov. Require 100% branch coverage.

Review group 1 covers task 1 and docs. Final review covers the whole range.
