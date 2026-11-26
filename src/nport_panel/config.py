"""Locked configuration constants for the nport-panel pipeline."""

from __future__ import annotations

import os
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[2]
DATA_DIR = ROOT_DIR / "data"
RAW_DIR = DATA_DIR / "raw"
INTERIM_DIR = DATA_DIR / "interim"
PANEL_DIR = DATA_DIR / "panel"
REPORTS_DIR = ROOT_DIR / "reports"

ZIPLIME_NPORT_DIR = RAW_DIR / "ziplime_nport"
ZIPLIME_SECMASTER_DIR = RAW_DIR / "ziplime_secmaster"
SEC_NPORT_DIR = RAW_DIR / "sec_nport"
SEC_NCEN_DIR = RAW_DIR / "sec_ncen"
MANIFEST_PATH = DATA_DIR / "manifest_sha256.json"

SEC_USER_AGENT_ENV = "NPORT_SEC_USER_AGENT"
SEC_MAX_RPS = 4.0


def get_sec_user_agent() -> str:
    """Return SEC Fair-Access User-Agent from ``NPORT_SEC_USER_AGENT``.

    SEC EDGAR requires a descriptive User-Agent header containing an application
    name and contact email (e.g. ``nport-panel/0.1 (researcher@institution.edu)``).
    """
    ua = os.environ.get(SEC_USER_AGENT_ENV, "").strip()
    if not ua:
        raise RuntimeError(
            f"Environment variable {SEC_USER_AGENT_ENV} is not set. "
            "SEC Fair-Access requires a contact User-Agent header, e.g.: "
            'export NPORT_SEC_USER_AGENT="nport-panel/0.1 (your.name@example.edu)"'
        )
    return ua

ZIPLIME_NPORT_REPO = "ZipLime/fund-holdings-nport"
ZIPLIME_NPORT_REV = "6aa8d40e1b061cc4e537d45478f7eb72e2604364"

ZIPLIME_SECMASTER_REPO = "ZipLime/security-master"
ZIPLIME_SECMASTER_REV = "020edda9cc5d37a03982b9e66ee9e6138526128b"

SEC_NPORT_URL_TEMPLATE = (
    "https://www.sec.gov/files/dera/data/form-n-port-data-sets/{quarter}_nport.zip"
)
SEC_NCEN_URL_TEMPLATE = (
    "https://www.sec.gov/files/dera/data/form-n-cen-data-sets/{quarter}_ncen.zip"
)


def make_quarters(start_year: int, start_q: int, end_year: int, end_q: int) -> list[str]:
    """Generate lowercase YYYYqQ strings inclusive of both endpoints."""
    quarters: list[str] = []
    y, q = start_year, start_q
    while (y, q) <= (end_year, end_q):
        quarters.append(f"{y}q{q}")
        q += 1
        if q > 4:
            q = 1
            y += 1
    return quarters


NPORT_QUARTERS = make_quarters(2019, 4, 2026, 1)  # 26 quarters
NCEN_QUARTERS = make_quarters(2018, 3, 2026, 1)   # 31 quarters

# Benchmark funds for Phase 1 & Phase 4 verification
BENCHMARK_FUNDS = {
    "XBI": "S000010018",
    "XLK": "S000006415",
    "Vanguard 500": "S000002839",
    "SPY": "CIK:0000884394",
}

SENTINEL_STRINGS = frozenset({"N/A", "n/a", "NA", "XX", ""})
