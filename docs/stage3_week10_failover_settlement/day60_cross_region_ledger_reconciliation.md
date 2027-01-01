# Day 60 - Cross-Region Ledger Reconciliation, Checksums, and Drift Detection

## Project overview

This exercise adds a cross-region settlement ledger reconciler. `CrossRegionLedgerReconciler` summarizes effective ledger entries into time buckets, compares source and target region digests, isolates drifted buckets, and produces row-level repair findings.

The goal is to detect missing, extra, stale, or mismatched settlement rows without comparing every interval across every region during normal reconciliation.

## What we added to the code

The reconciler accepts hourly or daily bucket precision. It creates a bucket key from ISO, zone, and a UTC timestamp prefix. Hour precision uses the ISO year-month-day-hour portion, while day precision uses the date portion.

For each effective entry, the reconciler calculates a fingerprint containing ISO, node ID, UTC timestamp, revision, and six-decimal LMP text. It adds the row to a bucket digest and updates three summary values:

- Entry count.
- A 32-bit XOR accumulator from FNV-1a fingerprints.
- A rounded LMP sum using integer micro-units.

The XOR accumulator is order-invariant for the same row fingerprints. The entry count and LMP sum provide additional checks, while the row fingerprint includes revision and LMP.

The reconciliation method indexes source and target entries by ISO, node ID, and UTC timestamp. It computes bucket digests for both regions and compares each bucket by entry count, XOR accumulator, and LMP sum.

Matching buckets are counted as matched. A bucket that differs in any summary is marked drifted and becomes a drilldown target.

The row-level drilldown scans all interval keys only inside drifted buckets. A source-only interval is a missing target finding. A target-only interval is an extra target finding. Matching interval keys are compared by revision, zone, and LMP.

The report includes source and target region names, matched bucket count, drifted bucket count, row findings, and an in-sync flag.

The standalone demo compares East and West effective entries. One matching Houston bucket is counted as matched, while a West LMP difference creates a drifted bucket and an `LMP_MISMATCH` finding.

## Practical note

The digest is a fast drift screen, not a cryptographic checksum. FNV-1a XOR accumulation can collide, and a row fingerprint does not include every ledger field. Two different row sets can theoretically produce the same count, XOR, and LMP sum.

The bucket digest fingerprint currently excludes zone, prior effective LMP, delta, late-correction flag, entry ID, and recorded time. Zone is used in the bucket key, but a zone change can still produce a row-level finding only when interval keys match.

The reconciliation indexes one entry per interval key. If a region supplies duplicate effective entries for the same ISO, node, and timestamp, the last array element replaces the earlier one. A production effective ledger should enforce one current entry per interval.

The row drilldown uses source and target interval keys. A revision mismatch is classified before zone or LMP mismatch, so a row with both revision and LMP differences reports only revision mismatch.

The daily/hourly bucket key uses UTC timestamp slicing. A timestamp with an unexpected format or timezone representation can produce a different bucket key even when the instant is equivalent.

The report is a repair plan, not a repair execution. It identifies findings but does not write back missing rows or update target revisions.

## Interview takeaway

I would use order-invariant bucket digests as a fast reconciliation screen. Counts, XOR fingerprints, and rounded sums can isolate drifted time windows without row-by-row comparison across the full ledger.

I would drill down only into drifted buckets. A source-only row is missing in the target, a target-only row is extra, and matching interval keys should classify revision, zone, and LMP differences explicitly.

For production, I would add cryptographic hashes or a canonical row serialization, include every required audit field, enforce one effective entry per interval, compare timestamps as UTC instants, and use a durable repair workflow with approval and replay. The current digest is suitable for a learning reconciliation gate, not a proof of exact cross-region equality.
