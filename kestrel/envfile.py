"""Load KEY=VALUE pairs from a git-ignored .env at the repo root, without
overriding variables already set. Lets a reviewer drop in ANTHROPIC_API_KEY
without exporting it in every shell."""
import os

from .config import ROOT


def load_env() -> None:
    f = ROOT / ".env"
    if not f.exists():
        return
    for line in f.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        k = k.removeprefix("export ").strip()
        os.environ.setdefault(k, v.strip().strip('"').strip("'"))
