# Canonical JSON and SHA-256

## Exact source bytes

The manifest checksum is lowercase SHA-256 of the exact bytes of its JSONL object. Do not parse and reserialize an input to verify this checksum. Retain the original bytes of both data and manifest in Raw and preserve the data object's newline convention and trailing newline. Producers for v2 emit UTF-8 with no byte-order mark and one LF after each JSON record. The manifest is discovered only after its data object is complete.

## Content identity

Normalize declared timestamp fields to their UTC instant and write them as YYYY-MM-DDTHH:MM:SS.ffffffZ, with exactly six fractional digits. V1 mirrors the existing Python reader, which accepts its timezone-aware ISO-8601 dialect and normalizes to microseconds. V2 accepts offset timestamps with up to six fractional digits, rejects leap seconds and validates the Gregorian calendar. Omitted fields and explicit null have different meanings. Required nullable payload timestamps stay present.

Serialize validated values as compact JSON with Unicode code-point key ordering at every object level, UTF-8, and no trailing newline or BOM. Preserve Unicode code points without normalization. Reject unpaired surrogates. Use short escapes for quote, backslash, backspace, form feed, LF, CR and tab. Other U+0000–U+001F characters use lowercase \u00xx. Write the other Unicode characters literally. Do not escape the forward slash. Render signed integers using base 10 with no decimal point, exponent, leading zero or plus sign. Render null and booleans with the standard lowercase JSON literals. Arrays preserve their source order.

The Bronze payload_json column is the compact canonical JSON of the normalized payload. The Bronze payload_hash column is lowercase SHA-256 of the canonical **content projection**. The v1 projection has these keys:

    entity_id, entity_type, occurred_at, payload, schema_version, source_version

V2 additionally includes:

    dataset_id, operation, record_type, source_system

Event ID, source position, transaction members, snapshot metadata, batch and delivery metadata stay outside the content projection. Identity checks compare this hash together with envelope metadata to detect reuse of an event ID at a different position or with a different transaction. A single entity-version key must never acquire two different content hashes.

The [canonical vectors](canonical-vectors.json) pin canonical UTF-8 text and hashes for v1 and v2. The v1 values are checked against src/shoplake/contracts.py and src/shoplake/hashing.py.
