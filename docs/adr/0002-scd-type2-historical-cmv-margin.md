# ADR-0002: SCD Type 2 for Historical Product Cost (CMV) and Margin Accuracy

- **Status:** Accepted
- **Date:** 2026-11-17
- **Context:** In retail operations, supplier replacement cost (CMV — *Custo da Mercadoria Vendida*) and list prices change throughout the year due to inflation, vendor renegotiations, and seasonal contracts. Overwriting the product table in place (SCD Type 1) silently alters historical gross margin (`net_revenue - cogs`) for past months whenever a cost update arrives, breaking financial audits and Year-over-Year margin bridges (*Price-Volume-Mix*).

## Decision

Implement **Slowly Changing Dimension Type 2 (SCD2)** in `dim_product_scd2` (`int_dim_product_scd2.sqlx` / `dim_product_scd2.sql`):

- Each SKU price/cost version carries a deterministic surrogate key (`product_version_sk`), `effective_from` date, `effective_to` date (NULL for the active version), and `is_current` boolean flag.
- `fct_sales_omnicanal` joins fact line items to `dim_product_scd2` via a point-in-time range predicate:
  `order_date >= effective_from AND order_date <= COALESCE(effective_to, DATE '9999-12-31')`.
- Every unit sold freezes the exact historical `unit_cost` active on the transaction date in the Gold fact table.

## Alternatives Considered

- **SCD Type 1 (Overwrite Current Cost):** Causes historical margin drift; unacceptable for Finance and Executive P&L reconciliation.
- **Daily Full Snapshot of Product Table:** Guarantees point-in-time lookup without range joins, but multiplies storage unnecessarily for unchanged SKUs. SCD2 captures only actual change events.

## Consequences

- **Positive:** 100% reproducible historical gross margin; Finance and Commercial P&L numbers remain stable even after supplier cost revisions.
- **Negative / Trade-off:** Requires non-overlapping validity intervals (`effective_from <= effective_to`). Enforced via automated Data Quality assertions checking for zero temporal overlaps or gaps per `product_id`.
