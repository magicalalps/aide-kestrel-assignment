# KPI Catalogue

_Generated from `catalogue/kpis.yml` by `uv run kestrel docs`. Edit the YAML, not this file._

## Conventions

- **business date**: The Asia/Kolkata (IST) calendar date of the event. POS timestamps arrive in UTC and are converted; IST has no daylight saving, so the offset is a fixed +05:30.
- **fiscal calendar**: Kestrel's fiscal year runs April to March (FY27 = Apr 2026 - Mar 2027). Quarters Q1 = Apr-Jun.
- **reporting week**: Thursday to Wednesday, labelled by the Wednesday ("report_week_ending"), to match the weeks used in the published Finance weekly report.
- **currency**: INR. "crore" = 1e7.
- **channel**: The outlet's channel as classified in the ERP outlet master at the moment of the sale (point in time). The channel typed at the till is kept as till_channel.
- **lineage**: Every governed fact row carries _source_file and _source_row: the raw Parquet file and the row index inside it.

## Summary

| KPI | Domain | Status | Owner |
|---|---|---|---|
| [Gross sales](#gross_sales) | Sales | governed | Group Finance (Finance MIS); requested by the Group CFO |
| [Net sales](#net_sales) | Sales | governed | Group Finance (Finance MIS) |
| [Units sold (eaches)](#units_sold_eaches) | Sales | provisional | Group Finance (Finance MIS) with Supply Chain Planning |
| [Basket count](#basket_count) | Sales | provisional | Group Finance (Finance MIS) |
| [Variance to published Finance weekly report](#legacy_report_variance) | Sales | governed | Group Finance (Finance MIS); requested by the Group CFO |
| [Chilled trip breach rate](#chilled_trip_breach_rate) | Cold chain | provisional | Supply Chain Operations (Head of Supply Chain Operations) |
| [Excursion reading rate](#excursion_reading_rate) | Cold chain | governed | Supply Chain Operations |
| [Trips with any excursion reading](#trip_any_excursion_rate) | Cold chain | indicative | Supply Chain Operations |
| [Dock-to-dispatch cycle time (median hours)](#dock_to_dispatch_hours) | Warehouse | not_fit | Supply Chain Operations (Warehousing) |
| [Cycle-time stitch coverage](#cycle_stitch_coverage) | Warehouse | governed | Data platform team |
| [On-time dispatch rate](#on_time_dispatch_rate) | Service level | provisional | Supply Chain Operations (Customer Service) |
| [Dispatch recorded rate](#dispatch_recorded_rate) | Service level | governed | Supply Chain Operations (Customer Service) |
| [Order value (as reported)](#order_value_reported) | Orders | governed | Group Finance (Order to Cash) |
| [Order value (comparable across sources)](#order_value_comparable) | Orders | provisional | Group Finance (Order to Cash) |
| [Order count](#order_count) | Orders | governed | Group Finance (Order to Cash) |
| [Outlet channel reclassifications](#outlet_channel_changes) | Master data | governed | Sales Operations (customer master owner) |
| [Data gap days](#data_gap_days) | Data health | governed | Data platform team |

## Sales

### <a id="gross_sales"></a>Gross sales

**ID** `gross_sales` · **Status** Governed · **Owner** Group Finance (Finance MIS); requested by the Group CFO

Value of goods sold through partner points of sale, before line discounts and excluding tax: quantity sold multiplied by unit price, summed over every distinct sale line.

| | |
|---|---|
| Formula | `sum(qty_sold * unit_price)` |
| Grain | Sale line; aggregates to any date, channel, region, category or outlet. |
| Source feeds | `pos_transactions`, `erp_cdc/outlet_master`, `erp_cdc/product_master` |
| Tables | `gold.fct_sales_line`, `gold.agg_sales_daily` |
| Queries | `sql/library/sales/gross_sales_by_channel_quarter.sql`, `sql/library/sales/sales_trend_weekly.sql`, `sql/library/sales/trace_figure_to_source_rows.sql` |

**Filters and exclusions**

- Collector duplicates removed; one row per (txn_id, txn_line_no). About 2.1% of raw rows.
- Dated by IST business date of the sale, not the date the file arrived.
- No returns or cancellations exist in the feed, so none are netted.

**Known limitations**

- Covers POS partner channels only. It is sell-out at partner tills, not Kestrel's invoiced revenue (ERP orders are a separate measure).
- unit_price is documented as "per unit"; for case (CS) lines we take it as the price per case sold. The lost vendor release note would settle this.
- Recent days can restate. Lines arrive up to 3 days late, so the last 3 days of any figure are provisional.
- Channel totals depend on the ERP classification, and 85% of outlets were reclassified in the period. See outlet_channel_changes.


### <a id="net_sales"></a>Net sales

**ID** `net_sales` · **Status** Governed · **Owner** Group Finance (Finance MIS)

Gross sales less line-level discounts, excluding tax.

| | |
|---|---|
| Formula | `sum(qty_sold * unit_price - discount_amount)` |
| Grain | Sale line. |
| Source feeds | `pos_transactions` |
| Tables | `gold.fct_sales_line`, `gold.agg_sales_daily` |
| Queries | `sql/library/sales/gross_sales_by_channel_quarter.sql`, `sql/library/sales/sales_trend_weekly.sql` |

**Filters and exclusions**

- Same as gross_sales.

**Known limitations**

- Basket-level or invoice-level discounts
- if any exist
- are not in the feed.


### <a id="units_sold_eaches"></a>Units sold (eaches)

**ID** `units_sold_eaches` · **Status** Provisional: use with the stated caveat · **Owner** Group Finance (Finance MIS) with Supply Chain Planning

Number of consumer units sold. Lines sold in cases are converted to eaches using the SKU's eaches-per-case.

| | |
|---|---|
| Formula | `sum(qty_sold * eaches_per_uom), where eaches_per_uom = 1 for EA and eaches_per_case for CS` |
| Grain | Sale line. |
| Source feeds | `pos_transactions`, `reference/uom_conversion`, `erp_cdc/product_master` |
| Tables | `gold.fct_sales_line`, `gold.agg_sales_daily` |
| Queries | `sql/library/sales/units_sold_eaches_by_month.sql` |

**Filters and exclusions**

- Same dedup and dating as gross_sales.
- Eaches-per-case comes from uom_conversion. For the 46 SKUs (4.2%) missing from that table it falls back to product_master.case_pack, which agrees with the table on every SKU present in both.

**Known limitations**

- Before the feed's schema change (ingest 2025-10-01) there is no unit-of-measure column. Those lines are assumed to be eaches. After the change about 19% of lines are cases, so pre-October eaches are probably understated. Reliable from October 2025; flagged per row as uom_source.


### <a id="basket_count"></a>Basket count

**ID** `basket_count` · **Status** Provisional: use with the stated caveat · **Owner** Group Finance (Finance MIS)

Number of distinct shopper transactions (basket_id) with at least one sale line in the period.

| | |
|---|---|
| Formula | `count(DISTINCT basket_id)` |
| Grain | Distinct count. Not additive across days or channels; always compute from fct_sales_line. |
| Source feeds | `pos_transactions` |
| Tables | `gold.fct_sales_line` |
| Queries | `sql/library/sales/gross_sales_by_channel_quarter.sql` |

**Filters and exclusions**

- Same as gross_sales.

**Known limitations**

- In the feed a basket_id can appear across several days and outlets, which a real basket cannot. Counts are of distinct ids, not verified shopper visits.


### <a id="legacy_report_variance"></a>Variance to published Finance weekly report

**ID** `legacy_report_variance` · **Status** Governed · **Owner** Group Finance (Finance MIS); requested by the Group CFO

The difference between the gross sales published to the board for a week and channel, and governed gross sales for the same week and channel. It is split into the parts explained by duplicates, by booking on file-arrival date instead of sale date, and by channel classification, plus an unexplained remainder.

| | |
|---|---|
| Formula | `published_gross - governed_gross = duplicate_effect + timing_effect + channel_effect + unexplained_vs_feeds` |
| Grain | Reporting week (Thu-Wed) x channel. |
| Source feeds | `reference/legacy_finance_weekly_report`, `pos_transactions` |
| Tables | `gold.finance_weekly_reconciliation` |
| Queries | `sql/library/sales/finance_report_reconciliation_summary.sql`, `sql/library/sales/finance_report_reconciliation_weekly.sql`, `sql/library/sales/channel_till_vs_erp.sql` |

**Filters and exclusions**

- Week ending 2025-01-01 contains only one day of data and is flagged as partial.
- Days after the last published week (2026-06-25 to 2026-06-30) have no published figure.

**Known limitations**

- The published figures cannot be reproduced from the raw feeds. Our replay of the documented legacy logic (ingest date, no dedup, till channel) differs from the published figure by 35-59% per week on average. The unexplained column is therefore large. The report must have another undocumented input or transformation; we did not invent one to force a match.


## Cold chain

### <a id="chilled_trip_breach_rate"></a>Chilled trip breach rate

**ID** `chilled_trip_breach_rate` · **Status** Provisional: use with the stated caveat · **Owner** Supply Chain Operations (Head of Supply Chain Operations)

Share of chilled reefer trips during which the product was above 8 C for a sustained period: at least two consecutive valid readings above 8.0 C, no more than 120 minutes apart.

| | |
|---|---|
| Formula | `count(trips where sustained_excursion_pairs > 0) / count(trips)` |
| Grain | Trip = one device on one IST service day. |
| Source feeds | `reefer_telemetry` |
| Tables | `gold.fct_reefer_trip` |
| Queries | `sql/library/cold_chain/chilled_trip_breach_rate_by_month.sql`, `sql/library/cold_chain/excursion_definition_comparison.sql`, `sql/library/cold_chain/breached_trips_detail.sql` |

**Filters and exclusions**

- Fahrenheit readings (COLDEYE) are converted to Celsius. When temp_unit is null (8% of rows), the unit is inferred from the vendor.
- The firmware 2.1.4 device clock is corrected (offset detected from the data, currently +7h) before assigning readings to a day.
- Duplicate readings removed; null readings (sensor dropouts) ignored.
- Trips with fewer than 6 valid readings are excluded (they cannot evidence a sustained excursion).
- Chilled = trip median temperature not below -5 C. Today every trip is chilled.

**Known limitations**

- There is no trip id. "Trip" is a device-day proxy, because route and warehouse change on almost every reading. A real trip id from TMS would change the denominator.
- Cannot be cut by carrier. Telemetry has no carrier field, and no master links device or vehicle to carrier_master.
- At ~20 readings a day (one every ~70 min), a short excursion between readings is invisible. "Sustained" means it spanned at least one sampling interval.
- The 8 C upper bound is from the feed contract. Below-band readings (< 2 C) are measured (below_band_readings) but not counted as breaches, which follows the contract; frozen-damage risk for chilled goods is not covered.
- The 2-readings / 120-minute rule is our proposal and needs Supply Chain sign-off. The comparison query shows the alternatives.


### <a id="excursion_reading_rate"></a>Excursion reading rate

**ID** `excursion_reading_rate` · **Status** Governed · **Owner** Supply Chain Operations

Share of valid temperature readings above 8.0 C, after unit normalisation and dedup.

| | |
|---|---|
| Formula | `sum(excursion_readings) / sum(valid_readings)` |
| Grain | Reading; aggregated via trip. |
| Source feeds | `reefer_telemetry` |
| Tables | `gold.fct_reefer_trip` |
| Queries | `sql/library/cold_chain/excursion_definition_comparison.sql`, `sql/library/cold_chain/chilled_trip_breach_rate_by_month.sql` |

**Filters and exclusions**

- Same normalisation as chilled_trip_breach_rate.

**Known limitations**

- This is a sensor-level measure, not a product-exposure measure. Use it for device and vendor health, not for product loss.
- {'The "around a third" figure quoted by Supply Chain is what you get by reading COLDEYE Fahrenheit values as Celsius': '38.3% of readings. Corrected, it is 7.2%.'}


### <a id="trip_any_excursion_rate"></a>Trips with any excursion reading

**ID** `trip_any_excursion_rate` · **Status** Indicative: directional only · **Owner** Supply Chain Operations

Share of trips with at least one valid reading above 8.0 C. This is the feed contract's literal definition, published for comparison.

| | |
|---|---|
| Formula | `count(trips where excursion_readings > 0) / count(trips)` |
| Grain | Trip (device-day). |
| Source feeds | `reefer_telemetry` |
| Tables | `gold.fct_reefer_trip` |
| Queries | `sql/library/cold_chain/excursion_definition_comparison.sql` |

**Filters and exclusions**

- Same normalisation as chilled_trip_breach_rate.

**Known limitations**

- Rises mechanically with sampling frequency. With 20 readings a trip and a 7% reading rate, three quarters of trips "breach". It measures how often a door opens, not whether product was at risk.


## Warehouse

### <a id="dock_to_dispatch_hours"></a>Dock-to-dispatch cycle time (median hours)

**ID** `dock_to_dispatch_hours` · **Status** Not fit for decisions: published to make the gap visible · **Owner** Supply Chain Operations (Warehousing)

For an order at a warehouse, the hours from the first RECEIVE scan to the last DISPATCH scan. Reported as the median over plausible cycles.

| | |
|---|---|
| Formula | `percentile_50(last_dispatch_ist - first_receive_ist) over cycles with both ends present, dispatch after receipt, and length <= 72h` |
| Grain | Order x warehouse. |
| Source feeds | `wms_scan_events`, `reference/warehouse_master` |
| Tables | `gold.fct_order_cycle` |
| Queries | `sql/library/warehouse/dock_to_dispatch_by_warehouse.sql`, `sql/library/warehouse/cycle_stitch_diagnostics.sql` |

**Filters and exclusions**

- Requires both a RECEIVE and a DISPATCH scan for the same order at the same warehouse.
- Excludes cycles where dispatch precedes receipt, and cycles over 72h (configurable). These almost certainly join unrelated handlings that share an order number.
- Timestamps are site-local wall clock, converted through warehouse_master.timezone (all IST today).

**Known limitations**

- Only ~0.01% of order-warehouse scan groups stitch into a plausible cycle (10-21 cycles per warehouse over 18 months). The median is computed on a tiny, possibly biased sample.
- An order's scans are spread over an average of 3.6 warehouses and 4.7 days, and only 12.5% of scans happen at the warehouse the ERP order is assigned to. Either order_number in WMS is not the ERP order, or the feed is badly mis-keyed. That needs a conversation with the WMS owner before this KPI can be fixed.
- About 6.5% of scans are never emitted (handheld buffer loss), so stage sequences have holes.


### <a id="cycle_stitch_coverage"></a>Cycle-time stitch coverage

**ID** `cycle_stitch_coverage` · **Status** Governed · **Owner** Data platform team

Share of order-warehouse scan groups that yield a plausible dock-to-dispatch cycle. This is the health measure that says whether dock_to_dispatch_hours can be trusted.

| | |
|---|---|
| Formula | `count(plausible cycles) / count(order-warehouse groups)` |
| Grain | Order x warehouse. |
| Source feeds | `wms_scan_events` |
| Tables | `gold.fct_order_cycle` |
| Queries | `sql/library/warehouse/cycle_stitch_diagnostics.sql`, `sql/library/warehouse/dock_to_dispatch_by_warehouse.sql` |


## Service level

### <a id="on_time_dispatch_rate"></a>On-time dispatch rate

**ID** `on_time_dispatch_rate` · **Status** Provisional: use with the stated caveat · **Owner** Supply Chain Operations (Customer Service)

Of orders whose ERP record reached DISPATCHED, the share first dispatched on or before the requested delivery date. This is a proxy for service level; true on-time-in-full cannot be measured from the feeds.

| | |
|---|---|
| Formula | `count(dispatched orders where date(first_dispatched_ist) <= requested_delivery_date) / count(dispatched orders)` |
| Grain | Sales order (current state, deleted orders excluded). |
| Source feeds | `erp_cdc/sales_order_header` |
| Tables | `gold.fct_order` |
| Queries | `sql/library/service/on_time_dispatch_by_month.sql` |

**Filters and exclusions**

- Orders hard-deleted in the ERP (0.9%) are excluded.

**Known limitations**

- The ERP never records DELIVERED, a delivery timestamp or delivered quantity, so neither "on time" (to the customer) nor "in full" is observable.
- Only a third of orders ever reach DISPATCHED. The rest stop at CONFIRMED or PICKED. We cannot tell whether they were never dispatched or the ERP was never updated; see dispatch_recorded_rate.


### <a id="dispatch_recorded_rate"></a>Dispatch recorded rate

**ID** `dispatch_recorded_rate` · **Status** Governed · **Owner** Supply Chain Operations (Customer Service)

Share of (non-deleted) orders whose ERP lifecycle reached DISPATCHED.

| | |
|---|---|
| Formula | `count(orders with a DISPATCHED status change) / count(orders)` |
| Grain | Sales order. |
| Source feeds | `erp_cdc/sales_order_header` |
| Tables | `gold.fct_order` |
| Queries | `sql/library/service/on_time_dispatch_by_month.sql` |

**Filters and exclusions**

- Deleted orders excluded.

**Known limitations**

- Measures ERP status completeness as much as operations.


## Orders

### <a id="order_value_reported"></a>Order value (as reported)

**ID** `order_value_reported` · **Status** Governed · **Owner** Group Finance (Order to Cash)

Gross order value of current, non-deleted sales orders exactly as the ERP holds it.

| | |
|---|---|
| Formula | `sum(order_value_gross)` |
| Grain | Sales order, current state. |
| Source feeds | `erp_cdc/sales_order_header` |
| Tables | `gold.fct_order` |
| Queries | `sql/library/orders/order_value_by_source.sql` |

**Filters and exclusions**

- CDC replayed in (__op_ts, __seq) order; hard-deleted orders removed (a delete is terminal, even though its __op_ts is stamped at insert time).

**Known limitations**

- Not comparable across source systems. PARTNER_API values carry an estimated ~8.8% uplift (believed to be freight; open Finance ticket).


### <a id="order_value_comparable"></a>Order value (comparable across sources)

**ID** `order_value_comparable` · **Status** Provisional: use with the stated caveat · **Owner** Group Finance (Order to Cash)

Order value with the estimated PARTNER_API uplift removed, so all three source systems can be compared or summed.

| | |
|---|---|
| Formula | `sum(order_value_gross / estimated_gross_uplift_factor), where the factor = PARTNER_API mean gross / mean gross of the other sources (1.0 for them)` |
| Grain | Sales order, current state. |
| Source feeds | `erp_cdc/sales_order_header` |
| Tables | `gold.fct_order`, `gold.order_source_profile` |
| Queries | `sql/library/orders/order_value_by_source.sql` |

**Filters and exclusions**

- Same as order_value_reported.

**Known limitations**

- The factor is a statistical estimate, re-derived every run, not a per-order correction. Tax and discount do not show the uplift (ratio ~1.00), which supports the freight hypothesis but does not prove it. Close the Finance ticket with invoice data to replace the estimate.


### <a id="order_count"></a>Order count

**ID** `order_count` · **Status** Governed · **Owner** Group Finance (Order to Cash)

Number of current, non-deleted sales orders.

| | |
|---|---|
| Formula | `count(order_number)` |
| Grain | Sales order. |
| Source feeds | `erp_cdc/sales_order_header` |
| Tables | `gold.fct_order` |
| Queries | `sql/library/orders/order_value_by_source.sql` |

**Filters and exclusions**

- Hard-deleted orders excluded.


## Master data

### <a id="outlet_channel_changes"></a>Outlet channel reclassifications

**ID** `outlet_channel_changes` · **Status** Governed · **Owner** Sales Operations (customer master owner)

Each change of an outlet's channel in the ERP outlet master, with the time it took effect.

| | |
|---|---|
| Formula | `count of consecutive outlet versions where channel differs` |
| Grain | Outlet x change. |
| Source feeds | `erp_cdc/outlet_master` |
| Tables | `gold.outlet_channel_change`, `gold.dim_outlet_history` |
| Queries | `sql/library/master_data/outlet_channel_changes.sql`, `sql/library/master_data/outlet_channel_change_summary.sql` |

**Filters and exclusions**

- Versions ordered by commit time then capture sequence, not by extract file.
- Changes committed after an outlet's delete are ignored.

**Known limitations**

- 2,050 of 2,400 outlets (85%) changed channel at least once in 18 months, 4,635 changes in all. That is implausible as real reclassification. Sales Ops must confirm whether ERP updates are overwriting channel, because governed channel sales depend on it.


## Data health

### <a id="data_gap_days"></a>Data gap days

**ID** `data_gap_days` · **Status** Governed · **Owner** Data platform team

Days on which a feed, or a gateway or warehouse within it, delivered no data or less than half its usual volume, or on which a file listed in the ingestion manifest could not be read.

| | |
|---|---|
| Formula | `rows on day < 0.5 x trailing 28-day median (or 0), OR manifest partition status not OK` |
| Grain | Day x feed x scope (feed, gateway, warehouse, file). |
| Source feeds | `all raw feeds`, `_manifest/expected_partitions` |
| Tables | `ops.data_gaps`, `ops.feed_daily_volume`, `ops.manifest_reconciliation`, `ops.dq_results` |
| Queries | `sql/library/data_quality/missing_data_days.sql`, `sql/library/data_quality/manifest_reconciliation.sql`, `sql/library/data_quality/feed_daily_volume.sql`, `sql/library/data_quality/dq_check_results.sql` |

**Known limitations**

- The ERP CDC feeds are not in the manifest, so file-level loss there is detectable only by volume.
- A gateway that is down for 28+ consecutive days becomes its own baseline. Long outages need the manifest or an expected-device register.
