# Snapshot boundary and strict CDC checkpoint

## Snapshot at H

H is the inclusive source position represented by a complete snapshot. It is nonnegative, dataset-scoped, immutable, and falls at a source transaction boundary. Before activating the snapshot, verify every manifest and byte checksum, reconcile Bronze persistence, and verify all sequences 1 through snapshot_row_count exactly once after deduplication. Sequences are global within the snapshot, not within each batch. Matching retransmissions of a batch may be ignored. Every snapshot batch for the dataset declares the same snapshot_id, H and total count. A snapshot must contain each entity key once, and each snapshot event's source_position is null.

Initialize contiguous_position at H only after the snapshot is complete and verified in Bronze. Initialize applied_checkpoint and published_checkpoint at H as Silver/Gold and the publication complete their own steps. CDC positions must be strictly greater than H. They may land and be persisted before snapshot completion, but cannot be applied before the snapshot. Any source transaction overlapping H is invalid for this dataset.

## Transaction completeness

For a CDC row at p with 1-based transaction_sequence s and transaction_event_count n:

    1 <= s <= n
    start = p - s + 1
    end = start + n - 1
    H < start <= p <= end <= 9223372036854775807

All positions from start through end must have eligible rows belonging to the same transaction_id and event count, with the sequence incrementing by 1 at each position. A transaction ID identifies one such interval in the dataset. Transactions do not interleave or overlap in source position order. Deliveries can split transactions across manifest batches and send parts in any order. A checksum and a range of positions in a manifest say nothing about transaction completeness.

Scope event ID, CDC position, entity version and transaction ID identities by dataset. A duplicate event requires the same content and the same source and transaction or snapshot metadata. A source position occupied by a different event ID is a conflict. A lower source version may arrive later, but applied current state cannot move backward. Retain the history and protect against stale writes.

## Progress

| Position | Meaning |
|---|---|
| producer_cursor | Highest source prefix durably handed off by the producer, using H as its CDC starting boundary |
| max_received_position | Highest valid CDC position received so far, which may be beyond gaps |
| contiguous_position | Highest complete transaction boundary reached by advancing from H through reconciled, eligible Bronze positions with no gaps |
| applied_checkpoint | Highest position whose version-aware Silver and affected Gold groups have been verified |
| published_checkpoint | Position represented by the current immutable report manifest and its set of Gold snapshots |

Compute contiguous progress from the last verified transaction boundary. Stop before the first missing, conflicting, or unresolved transaction. Freeze a window (W_start, W_end] with both ends at transaction boundaries and W_end no greater than contiguous_position. A durable Bronze commit with an unknown response is reconciled first, before the same commit group is retried. Update applied_checkpoint only after Silver, Gold and data quality have succeeded for the frozen window. Promote the publication only after its validated artifacts and Gold snapshot IDs are durable. A retry from an older run cannot move any applied or published checkpoint backward.

A business event received on time may affect a past order cohort, such as a refund a day after purchase. The source gap is a separate transport condition. A gap or incomplete transaction blocks strict progression until eligible rows arrive. Quarantine preserves rejected bytes and audit details. Resolve the missing position using the authoritative valid event from the same source history, or recover a consistent dataset with an approved audited procedure. Do not advance the checkpoint by skipping that position, rewriting already accepted positions, or considering a later correction event sufficient to fill the gap.
