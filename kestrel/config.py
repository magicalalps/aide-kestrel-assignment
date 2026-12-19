"""Paths and tunables. Override with environment variables, never by editing code."""
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = Path(os.environ.get("KESTREL_DATA_DIR", ROOT / "data")).resolve()
RAW_DIR = DATA_DIR / "raw"
REF_DIR = DATA_DIR / "reference"
MANIFEST = DATA_DIR / "_manifest" / "expected_partitions.csv"
LAKE_DIR = Path(os.environ.get("KESTREL_LAKE_DIR", ROOT / "lakehouse")).resolve()
STATE_FILE = LAKE_DIR / "_state" / "pipeline_state.json"
SQL_DIR = ROOT / "sql"
CATALOGUE = ROOT / "catalogue" / "kpis.yml"

BUSINESS_TZ = "Asia/Kolkata"
LAYERS = ("bronze", "silver", "gold", "ops")

# Load mode per feed.
#   incremental  fast-changing transaction feeds. Bronze reads only files it has
#                not loaded before; silver MERGEs the new rows; gold replaces only
#                the partitions or keys those rows touch.
#   full         slow-moving master data. Small, and a change can rewrite history
#                (an outlet's channel), so it is re-read and overwritten every run.
# Reference CSVs are always full.
FEED_LOAD_MODE = {
    "pos_transactions": "incremental",
    "reefer_telemetry": "incremental",
    "wms_scan_events": "incremental",
    "erp_sales_order_header": "incremental",
    "erp_outlet_master": "full",
    "erp_product_master": "full",
}
