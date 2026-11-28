# Regenerating golden files

**Status:** `tests/golden/expected/` is empty, so the golden test
(`src/golden_test.rs`) prints a SKIP line and passes. It starts
checking as soon as fixture/expected pairs are committed.

## What this proves

The golden files pin the event JSON that downstream consumers read
from the stream. The contract is
[docs/design/event-format.md](../../../docs/design/event-format.md).
Each expected file is the reviewed JSON for one captured firehose
frame. CI runs the decoder on the same frame and diffs the output.
A mismatch is either a regression (the contract broke) or a deliberate
format change (update the expected files on purpose, and the
CHANGELOG with them).

Expected files are generated once, reviewed, and committed. They are
regenerated only when the event format changes.

## Directory layout

```
tests/golden/
├── REGENERATE.md           # this file
├── fixtures/               # curated captured frames
│   ├── 001-post-create.bin
│   ├── 002-post-delete.bin
│   └── …
└── expected/               # reviewed event JSON, one per fixture
    ├── 001-post-create.json
    ├── 002-post-delete.json
    └── …
```

Filenames must match between `fixtures/` and `expected/` (without the
extension). The test pairs them by basename.

## Selection criteria for fixtures

Pick frames (from `tests/fixtures/`, or fresh `capture-fixtures` runs)
that cover:

- The common record types, at minimum: `app.bsky.feed.post` (create,
  update, delete), `app.bsky.feed.like`, `app.bsky.feed.repost`,
  `app.bsky.graph.follow`, `app.bsky.actor.profile`,
  `app.bsky.graph.block`.
- Non-commit events: `#identity`, `#account`, `#handle`, `#tombstone`.
- Edge cases: long facet lists (more than 10 facets), large embeds
  (over 100 KB), unicode-heavy text, null optional fields, a record
  with an unknown `$type`.

Keep each frame small where possible (ideally under 10 KB), unless
size is the edge case under test. Name files `NNN-description.bin` so
test output is readable.

## Procedure

1. Copy the chosen frames into `tests/golden/fixtures/`. Copy rather
   than move frames from `tests/fixtures/`; that corpus is used by
   other tests.

2. For each fixture, produce the decoder's event JSON: decode the
   frame with `decoder::decode_frame(&bytes, "ws://golden-test-relay")`
   and serialise the event with `event.to_json_bytes()`. (A small helper
   that does this for a directory of frames has not been written yet; a
   throwaway test that prints the JSON works in the meantime.) Write it
   to `tests/golden/expected/NNN-name.json`.

3. **Review every expected file against
   [event-format.md](../../../docs/design/event-format.md)** before
   committing: check field names, types, null handling, CID and byte encodings, `path` / `collection` / `rkey`,
   and the decoded record. The expected files are only worth having if
   a human has checked them against the spec instead of trusting the
   decoder that produced them.

4. Canonicalise the JSON so diffs are stable:

   ```bash
   for f in tests/golden/expected/*.json; do
       jq -S . "$f" > "$f.tmp" && mv "$f.tmp" "$f"
   done
   ```

   `jq -S` sorts object keys. The test canonicalises its own output the
   same way before comparing.

5. Commit the fixtures and expected files together.

6. On later regenerations, read the diff carefully. A change to many
   expected files at once should match a deliberate format change in
   the CHANGELOG; if it doesn't, it is a regression.

## What the test checks

For every `tests/golden/fixtures/NNN-name.bin` with a matching
expected file:

1. Read the frame.
2. Call `decoder::decode_frame(&bytes, "ws://golden-test-relay")`.
3. If it decodes to `DecodedFrame::Event { event, .. }`, serialise the
   event with `event.to_json_bytes()`, canonicalise it (sorted keys),
   and compare it to the canonicalised expected file.
4. Any other variant (skipped or control frames) fails with a message
   saying no expected-file shape exists for non-event frames yet. Define
   one before committing such a pair.

The test covers only the decoder → event → JSON path. Publisher
behaviour (trimming, cursor advancement) is covered by
`src/pipeline_test.rs` and `src/pipeline_main_test.rs`.

## When the test runs, skips or fails

- **Skip:** no fixture has a matching expected file. The test prints a
  SKIP line to stderr and passes.
- **Fail:** any pair differs. The test reports the first differing
  top-level field per pair.
- **Pass:** every pair matches.

Committing fixtures without expected files, or the reverse, is safe:
only pairs present on both sides are compared.
