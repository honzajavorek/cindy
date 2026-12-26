# Memes stay among unsorted files

**Severity:** low, parked because recognizing them is too slow

Memes should go to `memes/`, but they usually have no date. Videos are recognized by their names, images aren't: Cindy leaves them where they are, unless they're from a chat app. Metadata doesn't tell them apart from other undated images.

Tried on macOS 27.3 with an M5, on 228 files from a real folder, checked by eye:

- **Apple's on-device language model** (`FoundationModels`, accepts images since macOS 27), picking one of nine kinds: all 13 files it called a meme were memes, but it missed about half of them. It takes about 1.1 s per image, and running several processes at once doesn't help. It refused one harmless logo as unsafe.
- **Asking the model if the image is funny:** useless, it says yes to family photos and ordinary chats.
- **Apple's Vision:** about 0.1 s per image, but none of its 1303 labels means a meme. Illustrations with text also match floor plans and technical drawings.

## Proposed fix

Try again when the model gets faster. Ask it only about images which would otherwise stay where they are, i.e. those without a date which aren't screenshots or from a chat app. Before chat files were sorted, there were 80 undated images, about 90 seconds. Move only those it calls a meme, and leave the image alone if the model refuses it or isn't available.
