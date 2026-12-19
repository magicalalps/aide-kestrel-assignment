# Feed contract errata

The feed contract supplied with the assignment pack (`02_Feed_Contracts.md`) is partial and partly wrong. Where the
contract and the data disagree, the pipeline follows the data. Each entry below
gives the evidence and the data-quality check that will fail if the behaviour
changes. Check results: `ops.dq_results`, or `uv run kestrel check`.

## Statements that are wrong

| # | Contract says | Data shows | Evidence | Handling | Check |
|---|---|---|---|---|---|
| 1 | `temp_unit` is "populated by both vendors" | Null on 8.0% of rows, for both vendors | `silver.telemetry_reading.unit_was_inferred`, `unit_basis` | Unit read from the values where they settle it (device-day median > 150 Kelvin, 25-150 Fahrenheit), else from the device's own reported unit, then the vendor's (COLDEYE always F, THERMLOG always C). Spellings such as `cs`, `celsius`, `kelvin` are normalised. | `telemetry_unit_inferred_share`, `telemetry_one_unit_per_vendor` |
| 2 | ERP CDC: "taking the last record per key from the most recent file gives you current state" | 1.6% of records land in a later extract than their commit; 86 outlet keys have two records at the same `__op_ts`; every order delete carries the insert's `__op_ts` | `cdc_late_extract_records`, `order_delete_before_updates` = 2,880 | Order by (`__op_ts`, `__seq`); a delete is terminal whenever it appears | `order_delete_before_updates`, `outlet_updates_after_delete` |
| 3 | Firmware clock offset "believed to be fixed" | Firmware 2.1.4 runs +7h: 29.2% of its readings fall after their partition day; 0% for every other firmware | `silver.telemetry_clock_offset` | Offset detected per firmware from the data and subtracted | `telemetry_firmware_with_clock_offset` |
| 4 | Excursion = "any reading above the band" | As a trip-level rule, 75% of trips fail because one door-open reading out of ~20 counts | `cold_chain/excursion_definition_comparison` | Governed rule is a sustained excursion. The literal rule is published alongside it. | n/a (definition) |
| 5 | POS is from "modern trade and e-commerce partners" | 51% of raw lines are GT and 18% HORECA by till channel | `bronze.pos_transactions.channel` | No filter applied; reported as found | n/a |

## Things the contract does not say

| # | Finding | Evidence | Handling |
|---|---|---|---|
| 6 | POS `event_ts` is UTC (sales fall 00:30-17:30 UTC = 06:00-23:00 IST) | `min/max(event_ts)` | Converted to IST business date |
| 7 | POS schema drift on 2025-10-01: `qty` became `quantity_units`, and `uom`, `loyalty_id` appeared. Before that date there is no unit of measure. | Two Parquet schemas, 2,184 files each | Bronze lands both schemas; staging maps `qty` onto `quantity_units` from the evidence (`ops.column_mapping`); rows without a unit flagged `assumed_EA_missing_uom` |
| 8 | POS duplicates are byte-identical copies of a line key (2.06% of rows) | `pos_conflicting_duplicates` = 0 | Keep first copy; `copies_received` kept for audit |
| 9 | Telemetry duplicates (3.1%), no reading id | Full-row duplicate count | Dedup on all source columns |
| 10 | One telemetry file is truncated (`dt=2025-07-14/part-00000`) but listed in the manifest; 945 rows lost | `ops.manifest_reconciliation` | File quarantined, run continues, loss reported |
| 11 | Gateway GW-017 delivered nothing on 2026-02-11 and 2026-02-12; the partitions exist, so the gap is invisible at feed level | `ops.data_gaps` | Volume vs trailing median per gateway |
| 12 | `uom_conversion.csv` is missing 46 of 1,100 SKUs | `uom_table_missing_skus` | Fall back to `product_master.case_pack`, which matches the table on all 1,054 overlapping SKUs |
| 13 | PARTNER_API `order_value_gross` is 1.088x the other sources; tax and discount are not | `gold.order_source_profile` | Reported value kept; comparable value published separately |
| 14 | WMS scans do not stitch: an order's scans span 3.6 warehouses and 4.7 days on average, and only 12.5% happen at the ERP order's warehouse | `wms_scan_matches_order_warehouse` | Cycle-time KPI marked not fit for decisions |
| 15 | ERP order lifecycle never reaches DELIVERED; two thirds of orders stop before DISPATCHED | `erp_order_dispatch_recorded` | Service level is a dispatch-based proxy |
| 16 | 85% of outlets changed channel in the ERP during the period | `outlet_channel_churn_share` | Point-in-time join; flagged for Sales Ops confirmation |
| 17 | Telemetry carries no trip id and no carrier, and route/warehouse change on almost every reading | ~19 routes per device-day | Trip = device x IST day; no carrier cut |
| 18 | The ERP CDC feeds are not covered by the manifest | `erp_feeds_without_manifest` = 3 | Volume-based gap detection only |
| 19 | The published Finance report cannot be reproduced from the feeds, even replaying the documented legacy behaviour | `gold.finance_weekly_reconciliation.unexplained_vs_feeds` | Reconciliation explains the known effects and isolates the rest |
