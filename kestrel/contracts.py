"""What each feed is expected to look like, and the rules for when it does not.

The contract is the column list silver reads. Bronze lands whatever arrives;
`kestrel.schema` compares each file with this contract and decides, column by
column, what is safe to pass on:

  * a column whose type differs between files is cast to the contract type
    only where the cast loses nothing (same information); values that would
    change are kept in `_rescued_data` and reported;
  * a column whose name differs from the contract is mapped onto the contract
    column only when its values look like the same information; otherwise it
    is rejected (kept in bronze, not used in silver). Both outcomes are reported;
  * a contract column that never arrives is read as NULL and reported.

Types are Spark SQL type names. Everything here is plain data so it can be
tested without Spark.
"""
from __future__ import annotations

FEEDS: dict[str, dict[str, str]] = {
    "pos_transactions": {
        "txn_id": "string", "txn_line_no": "smallint", "basket_id": "string",
        "outlet_code": "string", "channel": "string", "sku_code": "string",
        "event_ts": "string", "quantity_units": "int", "uom": "string",
        "unit_price": "double", "discount_amount": "double", "tax_amount": "double",
        "payment_mode": "string", "till_id": "smallint", "cashier_id": "string",
        "promo_code": "string", "loyalty_id": "string", "source_file": "string",
    },
    "reefer_telemetry": {
        "device_id": "string", "telemetry_vendor": "string", "firmware_version": "string",
        "vehicle_registration": "string", "route_code": "string", "warehouse_code": "string",
        "gateway_id": "string", "reading_ts": "string", "temp_value": "double",
        "temp_unit": "string", "humidity_pct": "double", "door_open_flag": "tinyint",
        "gps_lat": "double", "gps_lon": "double", "battery_pct": "double",
    },
    "wms_scan_events": {
        "scan_id": "string", "warehouse_code": "string", "event_type": "string",
        "order_number": "string", "sku_code": "string", "batch_id": "string",
        "qty_cases": "smallint", "pallet_id": "string", "dock_door": "tinyint",
        "operator_id": "string", "handheld_device": "string", "event_ts": "string",
    },
    "erp_outlet_master": {
        "outlet_code": "string", "__op": "string", "__op_ts": "string", "__seq": "bigint",
        "outlet_name": "string", "channel": "string", "outlet_format": "string",
        "city": "string", "route_code": "string", "warehouse_code": "string",
        "credit_limit": "double", "credit_terms_days": "bigint", "gst_number": "string",
        "status": "string",
    },
    "erp_product_master": {
        "sku_code": "string", "__op": "string", "__op_ts": "string", "__seq": "bigint",
        "product_name": "string", "category": "string", "brand": "string",
        "case_pack": "bigint", "mrp": "double", "list_price": "double",
        "gst_rate_pct": "double", "shelf_life_days": "bigint", "is_chilled": "bigint",
        "status": "string",
    },
    "erp_sales_order_header": {
        "order_number": "string", "__op": "string", "__op_ts": "string", "__seq": "bigint",
        "outlet_code": "string", "warehouse_code": "string", "route_code": "string",
        "order_date": "string", "requested_delivery_date": "string",
        "order_status": "string", "line_count": "smallint",
        "order_value_gross": "double", "discount_amount": "double",
        "tax_amount": "double", "source_system": "string",
    },
}

# Reference CSVs are read as text and typed in silver. Only the columns silver uses.
REFERENCE: dict[str, list[str]] = {
    "carrier_master": ["carrier_id", "carrier_name", "mode", "sla_hours", "rate_per_km"],
    "fiscal_calendar": ["calendar_date", "fiscal_year", "fiscal_quarter", "fiscal_month_no",
                        "iso_week", "day_of_week", "is_weekend"],
    "legacy_finance_weekly_report": ["week_ending", "channel", "gross_sales_inr", "units_sold",
                                     "basket_count", "prepared_by", "note"],
    "uom_conversion": ["sku_code", "eaches_per_case", "base_uom", "case_uom"],
    "warehouse_master": ["warehouse_code", "warehouse_name", "city", "region_name", "timezone",
                         "chilled_capacity_pallets"],
}

# Contract columns allowed to be absent from some files without it being news.
# POS: `uom` and `loyalty_id` only exist from the 2025-10-01 schema change (KP-3119).
EXPECTED_ABSENT = {"pos_transactions": {"uom", "loyalty_id"}}

# Renames someone has already reviewed. Anything else must earn its mapping
# from the data (see kestrel.schema.judge_rename). Empty on purpose: the POS
# `qty` -> `quantity_units` rename is found from the data, not declared.
DECLARED_ALIASES: dict[str, dict[str, str]] = {}

# Words that mean the same thing in column names.
NAME_SYNONYMS = {
    "qty": "quantity", "quan": "quantity", "units": "unit", "uom": "unit",
    "temp": "temperature", "ts": "timestamp", "time": "timestamp", "datetime": "timestamp",
    "dt": "date", "no": "number", "num": "number", "nbr": "number", "cd": "code",
    "amt": "amount", "val": "value", "pct": "percent", "desc": "description",
    "cust": "customer", "prod": "product", "wh": "warehouse", "txn": "transaction",
    "trans": "transaction",
}

# Unit spellings. POS `uom` is a pack size (EA each, CS case). Telemetry
# `temp_unit` is a temperature scale; there `cs` means Celsius.
POS_UOM_ALIASES = {
    "EA": ["EA", "EACH", "EACHES", "PC", "PCS", "PIECE", "PIECES", "UNIT", "UNITS"],
    "CS": ["CS", "CASE", "CASES", "CTN", "CARTON", "CARTONS"],
}
TEMP_UNIT_ALIASES = {
    "C": ["C", "CS", "°C", "DEGC", "DEG C", "CELSIUS", "CENTIGRADE"],
    "F": ["F", "°F", "DEGF", "DEG F", "FAHRENHEIT"],
    "K": ["K", "KELVIN"],
}


def sql_alias_case(expr: str, aliases: dict[str, list[str]], unknown: str = "UNRECOGNISED") -> str:
    """CASE expression mapping any spelling in `aliases` to its canonical code.
    NULL stays NULL; any other text becomes `unknown`."""
    norm = f"upper(trim({expr}))"
    whens = " ".join(
        f"WHEN {norm} IN ({', '.join(repr(a) for a in spellings)}) THEN '{code}'"
        for code, spellings in aliases.items())
    return f"(CASE WHEN {expr} IS NULL THEN NULL {whens} ELSE '{unknown}' END)"
