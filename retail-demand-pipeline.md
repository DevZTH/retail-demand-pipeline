# Retail Demand Pipeline — project specification

English | [Русский](rudocs/retail-demand-pipeline.md) · [Home](README.md) · [Architecture](Architech.md)

This specification describes an explainable daily replenishment recommendation for retail buyers. All inputs are synthetic. The generator takes a random seed and history end date. The default data set has 10 stores, 100 SKUs per store and 56 days of history, plus a deterministic control case.

## Control case

Store 17 orders COFFEE in packs of 12. The three-day forecast is 10, 12 and 9 units, safety stock is 5, on-hand inventory is 8 and inbound stock is 6.

| Step | Calculation | Result |
|---|---|---:|
| Target | 10 + 12 + 9 + 5 | 36 |
| Available | 8 + 6 | 14 |
| Demand | max(0, 36 − 14) | 22 |
| Order | ceil(22 / 12) × 12 | 24 |

Replaying receipts should keep the order at 24. Revising on-hand inventory to 20 should reduce the order to 12, with both calculations available in the history.

## Inputs and assumptions

| Source | Record | Required fields |
|---|---|---|
| Sales | Receipt line | `event_id`, `store_id`, `sku`, `sold_at`, `received_at`, `units` |
| Inventory | Closing stock snapshot | `store_id`, `sku`, `business_date`, `revision`, `on_hand`, `inbound_today` |
| Assortment | Store ordering rules | `store_id`, `sku`, `pack_size`, `safety_stock` |
| Day closure | Completeness confirmation | `store_id`, `business_date`, `expected_unique_events` |

Stores share a time zone, inbound stock arrives before opening, and planning covers three days. A person makes the final purchase decision.

## Intended correctness rules

1. Distinguish confirmed zero sales from missing data. Mark incomplete exports for review.
2. Count repeated events once by `event_id`. Record conflicting quantities and block the affected store.
3. Attribute late receipts to `sold_at` and recalculate dependent forecasts. Select the latest inventory revision available at calculation time.
4. Publish a complete store version together. A failure before publication should leave the previous version available.

## Forecast and evaluation

For each of the next three days, average the four preceding matching weekdays using data available at calculation time. Mark insufficient history for review. Evaluate on the last 14 days with a complete three-day horizon, compare mean absolute error and coverage against the previous-week baseline, and flag stockout days.

## Completion criteria

The repository should demonstrate deterministic data, the control calculation, replay and revision handling, API and CSV publication, and a report covering forecast quality, data volume, hardware, stage timings and peak memory. The [architecture document](Architech.md) describes the current implementation and its known gaps against this specification.
