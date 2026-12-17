"""Paths and tunables. Override with environment variables, never by editing code."""
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = Path(os.environ.get("KESTREL_DATA_DIR", ROOT / "data")).resolve()
RAW_DIR = DATA_DIR / "raw"
REF_DIR = DATA_DIR / "reference"
MANIFEST = DATA_DIR / "_manifest" / "expected_partitions.csv"
LAKE_DIR = Path(os.environ.get("KESTREL_LAKE_DIR", ROOT / "lakehouse")).resolve()
SQL_DIR = ROOT / "sql"
CATALOGUE = ROOT / "catalogue" / "kpis.yml"

BUSINESS_TZ = "Asia/Kolkata"
LAYERS = ("bronze", "silver", "gold", "ops")
