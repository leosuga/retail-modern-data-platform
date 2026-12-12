# ADR-0001: Partitioning and Clustering Strategy in BigQuery Gold Marts

- **Status:** Accepted
- **Date:** 2026-11-17
- **Context:** Omnichannel retail executive dashboards and analytical queries predominantly filter by recent time windows (`order_date` / `snapshot_date`, e.g., last 7, 30, or 90 days) and slice metrics by `store_id` (45+ physical stores + e-commerce) and `product_id` (SKU-level margin and stockout analysis). Without physical layout optimization, BigQuery performs full table scans across years of transactional history, inflating on-demand query costs (`$6.25/TiB` scanned) and slowing BI refreshes.

## Decision

1. **Daily Time-Unit Partitioning:**
   - Partition `fct_sales_omnicanal` on `order_date` (`DAY`) and `fct_inventory_daily` on `snapshot_date` (`DAY`).
   - Enforce `require_partition_filter = true` in production BigQuery datasets so accidental `SELECT *` queries without a date predicate are rejected at compile time.
2. **Multi-Column Clustering:**
   - Cluster both fact tables on `["store_id", "product_id"]` (matching the dominant cardinality and BI filter hierarchy: Regional/Store -> SKU).
3. **Incremental Processing Window (`MERGE`):**
   - Dataform and dbt incremental models process only the rolling lookback window (last 3 days to absorb late-arriving POS transmissions and returns) rather than rebuilding the full table daily.

## Alternatives Considered

- **Unpartitioned Flat Tables / Full Refresh:** Simplest to write, but linear cost growth with data age (`O(N)` per query and per daily build). Rejected due to FinOps impact.
- **Integer-Range Partitioning on `store_id`:** Unsuitable because store count is small (~45 stores) and nearly every operational query slices by time first.

## Consequences

- **Positive:** Time-bounded queries scan only the requested partitions (typically 30 days out of 365–1,095 days, >90% scan reduction on multi-year tables) and leverage block pruning on `store_id` / `product_id`.
- **Negative / Trade-off:** Requires strict discipline in incremental `MERGE` predicates to prevent duplicates and handle late-arriving returns inside the lookback window.
