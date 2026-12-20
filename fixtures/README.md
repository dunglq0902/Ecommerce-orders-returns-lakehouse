# Tiny acceptance fixture

Commit identity includes the exact manifest bytes. Fresh checkouts use LF. When replaying an existing dataset, use its original manifests and JSONL files or [restore them from Raw](../docs/shoplake-operations.md). Converting line endings changes the commit identity.

Deliver S01, C102, C101 in that order. Snapshot S01 creates customer C1, product P1, completed order O1, and item L1 for a gross sale of 250,000 ₫. The snapshot boundary is H=100. Positions 101 and 102 are one two-event transaction, split across two manifests. The second event arrives first and cannot move the strict checkpoint. Position 101 closes the gap and the transaction can advance to 102. The refunded return changes the sales cohort of 2026-09-01 for P1 even though the refund occurred the next day. The final net sales of the group are 150,000 ₫.

Run the same fixture with 101 delivered first to test a partial transaction even when positions received so far are contiguous. Re-deliver the identical manifests after the final checkpoint to test idempotency. The expected JSON records each clean-run publication after its eligible window has finished and uses null for max_received_position before any CDC has landed.
