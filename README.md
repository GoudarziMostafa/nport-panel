# `nport-panel` — U.S. Passive Equity Fund Flows & Stock-Level Exposure Panel (2020Q1–2025Q4)

A reproducible, clean-room, **Apache-2.0** Python/Polars pipeline producing a quarterly research panel of **U.S. passive equity fund flows, separate share-class returns, and lagged stock-level passive flow exposure** from **100% public SEC data** (no WRDS, CRSP, or Morningstar subscriptions required).

[Open the interactive dashboard](https://goudarzimostafa.github.io/nport-panel/) to explore stock exposure, trace fund contributions to SEC filings, and compare quarterly fund flows.

- **Coverage (`2020Q1`–`2025Q4`, 24 quarters):** `23,803` passive U.S. equity fund-quarters across `1,366` funds (`17,833` with all 3 months of flows by day 90, `5,667` partial 1–2 months, `303` with 0 flow months; AUM growing from **\$5.34T** in `2020Q1` to **\$12.67T** in `2025Q4`), `33,561` separate share-class return rows (`26,620` full 3-month, `5,966` 2-month, `975` 1-month), and `106,673` stock-quarter exposure rows across `6,236` SEC issuers.
- **Verified invariants:** Zero duplicate keys across all 5 tables, zero NaN/Inf, **0/308,551** truncated-future causal replay diffs on the quarter-start vintage, `0` Tier 5 LEI look-ahead rows, `278/278` input files byte-verified against [data/manifest_sha256.json](data/manifest_sha256.json), **17/17** Phase 4 audit checks passing, and **93/93** unit + integration tests passing ([reports/panel_validation.md](reports/panel_validation.md)).
- **Lightweight release outputs (`19.52 MB` / `18.61 MiB` total across 5 Parquet files):** Load `stock_passive_exposure.parquet` (`7.79 MB`) directly in Polars or rebuild everything from SHA-256-verified public inputs.

---

## Quickstart (30 Seconds)

Download `stock_passive_exposure.parquet` from the **[`v0.1.0` GitHub Release](../../releases/tag/v0.1.0)** into `data/panel/` (after downloading all five release assets plus `SHA256SUMS.txt`, verify checksums from the repo root via `(cd data/panel && shasum -a 256 -c SHA256SUMS.txt)`) and inspect the stocks most exposed to passive-fund outflows in `2020Q1`:

```python
import polars as pl

stocks = pl.read_parquet("data/panel/stock_passive_exposure.parquet")

# Most negatively exposed stocks in 2020Q1 with >= 90% day-90 flow coverage
print(
    stocks.filter(
        (pl.col("quarter") == "2020Q1") & (pl.col("flow_coverage_value_share") >= 0.90)
    )
    .sort("passive_flow_to_matched_holdings_ratio")
    .select(
        "issuer_cik",
        "passive_holdings_lag_usd",
        "passive_flow_usd",
        "passive_flow_to_matched_holdings_ratio",
        "n_passive_funds_with_flows",
        "max_flow_filed_date",
    )
    .head(10)
)
```

![nport-panel AUM growth and negative-redemption sign audit](docs/figures/nport_panel_overview.svg)

---

## Why This Pipeline Matters: The MDY `2020Q1` Worked Example

Of the **`977,583` non-null monthly redemption rows examined (`2019q4`–`2026q1`)**, **`190,264` (`19.46%`)** — including BlackRock iShares, T. Rowe Price, and SPDR S&P MidCap 400 (`MDY`, 2020–2023) — report `REDEMPTION_FLOW` as a **negative number** rather than a positive outflow magnitude. Computing `sales + reinvestment - redemption` without sign normalization turns selling pressure into massive phantom inflows.

Take **MDY (`CIK:0000936958`)** during the `2020Q1` COVID-19 selloff (single original `NPORT-P` filing `0001752724-20-097052`, filed **`2020-05-20`**):

| Quantity (`MDY`, `2020Q1`) | Raw Unnormalized Sign | Normalized `abs(redemption)` |
|---|---:|---:|
| Quarterly `sales_q` | `$8,567.59M` | `$8,567.59M` |
| Quarterly `redemption_q` | `-$9,702.99M` | `$9,702.99M` |
| **Quarterly `net_flow_q`** | **`+$18,270.58M` (phantom inflow)** | **`-$1,135.40M` (true outflow)** |
| **Flow–TNA Law-of-Motion Error** | **`95.72%` of lagged NAV** | **`0.29%` of lagged NAV** |
| Estimated Flow Exposure to #1 Holding (`Teledyne`, `0001094285`) | `+$126.22M` (wrong sign) | **`-$7.84M`** (90-day) / **`-$7.69M`** (quarter-start) |

Across all `2,020` calendar-FYE fund-quarters affected by negative redemptions, normalizing `redemption` to a non-negative outflow magnitude cuts median TNA reconciliation error from **`19.68%` to `0.41%`** (upper quartile `46.10%` to `0.97%`), and brings overall cross-panel median reconciliation error to **`0.35%`** (`0.24%` on `sales - redemption`).

### Tracing One Stock-Quarter Back to Exact Filings (`Teledyne Technologies Inc`, `CIK 0001094285`, `2020Q1`)

| Metric | 90-Day Vintage (`first_published`) | Quarter-Start Public Holdings (`realtime_pre_quarter`) |
|---|---|---|
| **MDY N-CEN Eligibility Filing** | `0001752724-20-048723` (filed `2020-03-12`) | `0001752724-19-010691` (filed `2019-03-14 <= 2020-01-01`) |
| **MDY Lagged N-PORT Filing** | `0001752724-20-036064` (`2019-12-31`, filed `2020-02-26`, 1d stale) | `0001752724-19-167383` (`2019-09-30`, filed `2019-11-19`, 93d stale) |
| **MDY Lagged Weight in Teledyne (`879360105`)** | `0.6908%` (`$132.13M / $19.13B`) | `0.6769%` (`$129.29M / $19.10B`) — **filed by `2020-01-01`** |
| **Issuer-Link Evidence (`Tier 1`)** | `cusip_map` (`2009-07-01`) × `identifiers` Form 4 (`2006-01-04`) | `cusip_map` (`2009-07-01`) × `identifiers` Form 4 (`2006-01-04`) |
| **MDY Flow Exposure Contribution** | `-$7.84M` (filed `2020-05-20`) | `-$7.69M` (filed `2020-05-20`) |
| **All Passive Funds Holding Teledyne** | `173` funds (`$2,752.99M`) | `127` funds (`$2,305.02M`) |
| **Funds With Full 3-Month Flows by Day 90** | `131 / 173` (`$2,489.85M`, **`90.44%`** value coverage) | `127 / 127` (`$2,305.02M`, **`100.00%`** value coverage) |
| **Total Estimated Passive Flow Exposure** | **`-$49.57M`** (`-1.801%` all / **`-1.991%`** matched) | **`-$48.11M`** (`-2.087%` all & matched) |
| **Latest Included Flow Filing Date** | `max_flow_filed_date = 2020-06-29` | `max_flow_filed_date = 2020-06-29` |

*Note: `passive_flow_usd` measures estimated stock-level exposure to fund-level net flows ($\sum_f w_{f,i,q-1} \cdot \text{net\_flow}_{f,q}$); it does not establish the exact shares each fund traded during quarter $q$. Reproduce this trace anytime via `python examples/mdy_teledyne_trace.py`.*

---

## Point-in-Time Vintages & Released Tables

Two strict filing-date-bounded vintages are published in `data/panel/` (see [docs/DATA_DICTIONARY.md](docs/DATA_DICTIONARY.md) for every column and formula):

1. **90-day vintage** (`fund_quarter_panel.parquet`, `stock_passive_exposure.parquet`, `class_quarter_returns.parquet`; `cutoff = q_end + 90d`):
   Includes contemporaneous pre-quarter holdings (`report_date < q_start`, staleness `<= 95d`) and quarter-$q$ flows filed on or before day 90 after quarter-end, while excluding later-year amendments (`NPORT-P/A`, `N-CEN/A`). Issuer assignment in this table uses the ±200-day date-bounded `security-master` bridge (retrospective within ±200 days for newly listed/redomiciled issuers, while Tier 5 LEI fallback enforces `earliest_filed_date <= filed_date`). Because staggered-FYE funds may report quarter-$q$’s third month after day 90, `stock_passive_exposure.parquet` publishes `n_passive_funds`, `n_passive_funds_with_flows` (strictly `<= n_passive_funds`), matched-sample `passive_holdings_with_flows_lag_usd`, `flow_coverage_value_share`, and `max_flow_filed_date` (the latest filing date among included positive-holder flows; confirming which funds did not report by day 90 still requires waiting until the day-90 cutoff).
2. **Quarter-start public holdings paired with subsequently reported flows** (`fund_quarter_panel_realtime.parquet`, `stock_passive_exposure_realtime.parquet`; holdings, N-CEN & per-quarter issuer bridge gated `<= q_start`, flows `filed_date <= q_end + 90d`):
   Every portfolio weight, N-CEN classification, **and per-quarter issuer-link table** is built strictly from contemporaneous filings and conservative publication-date cutoffs on or before `q_start`: SEC ticker, name, and filing-activity spans (`valid_from`, `valid_to`, `eff_valid_to`, and ranking `observations`) are computed per quarter directly from `ZipLime/security-master` `observations` filtered by `kind != "former_name"`, `observed_on <= q_start`, and conservative accession-year `pub_date <= q_start` (omitting historical XBRL `former_name` records entirely and retiring old CIK tickers once the CIK starts a successor ticker); `cusip_map` contributes only `(cusip, ticker, first_seen)` filtered by conservative estimates of the [SEC FTD semi-monthly release schedule](https://www.sec.gov/data-research/sec-markets-data/fails-deliver-data) (`days 1–15 -> 5th of month M+1`, `days 16–31 -> 20th of month M+1`, both `<= q_start` and `<= filed_date`, never reading full-history `last_seen`, `observations`, `cik`, `match_method`, or `match_confidence`), with causal within-CUSIP ticker superseding and holding-name security-identity guards (no acronym-only matches and no Tier 3 `cusip6` inheritance for registered-fund `RF`/ETF holdings); Tier 3 `cusip6` inherits solely from non-superseded causal Tier 1 for non-fund holdings with name verification; and Tier 5 LEI uniqueness is computed per quarter solely from `realtime_pre_quarter` filings in quarters `<= q` (`filed_date <= q_start`). Truncated-future replays confirm `0` differing rows when all post-`q_start` observations, FTD entries, retrospective columns, and filings are deleted. Those quarter-start holdings are paired with quarter $q$’s subsequently reported flows (`filed_date <= q_end + 90d`); `max_flow_filed_date` records the latest filing date among included positive-holder flows.

| Table (`data/panel/`) | Primary Key | Rows | Size |
|---|---|---:|---:|
| `fund_quarter_panel.parquet` | `(fund_uid, quarter)` | `23,803` (`17,833` full 3m flows) | `3.31 MB` (`3.16 MiB`) |
| `fund_quarter_panel_realtime.parquet` | `(fund_uid, quarter)` | `18,462` | `2.40 MB` (`2.29 MiB`) |
| `class_quarter_returns.parquet` | `(fund_uid, class_uid, quarter)` | `33,561` (`26,620` full 3m returns) | `0.28 MB` (`0.27 MiB`) |
| `stock_passive_exposure.parquet` | `(issuer_cik, quarter)` | `106,673` | `7.79 MB` (`7.43 MiB`) |
| `stock_passive_exposure_realtime.parquet` | `(issuer_cik, quarter)` | `100,122` | `5.73 MB` (`5.46 MiB`) |

Total across all 5 files: **`19.52 MB` (`18.61 MiB`)**. Checksums are recorded in [data/panel/SHA256SUMS.txt](data/panel/SHA256SUMS.txt).

---

## Key Methodological Safeguards

- **UIT Equity ETF Recovery (`fund_identity.py`):** Uses `fund_uid = coalesce(nullif_sentinel(series_id), "CIK:" || zfill10(registrant_cik))`, recovering `SPY`, `QQQ`, `DIA`, and `MDY` (`series_id IS NULL`, `$1.12T` AUM in `2025Q4`) without `SERIES_LEI`-splitting bugs.
- **Date-Bounded Public Issuer Bridge (`issuer_link.py`):** 5-tier date-bounded waterfall (`98.97%` value-weighted U.S. `EC` resolution on the 90-day vintage) plus a per-quarter strictly causal bridge (`98.80%` value-weighted on the quarter-start vintage) built directly from `observations <= q_start`, `cusip_map(cusip, ticker, first_seen <= q_start)`, and per-quarter `realtime_pre_quarter` LEI uniqueness (`0` truncated-future replay diffs). Resolves `2019-12-31` `FB -> 0001326801`, both `GOOG` & `GOOGL -> 0001652044`, and acquired 2019 `XBI` biotechs to their pre-acquisition CIKs. Never uses ZipLime’s undated `unique(cusip)` collapse or static `holdings.issuer_cik`.
- **Cross-Quarter Point-in-Time N-CEN Eligibility (`eligibility.py`):** Parses all 31 raw SEC N-CEN ZIPs (`2018q3`–`2026q1`), ranks cross-quarter amendments strictly with `filing_date <= cutoff`, excludes leveraged/inverse, money-market, and fund-of-funds, flags multi-class Vanguard hybrid ETF share-class series (`is_hybrid_etf_share_class`), and applies the lagged Rule 35d-1 `80%` U.S. equity threshold while retaining continuous `lagged_us_equity_share`.
- **All 6 Data Traps Unit-Tested:** Unstripped `"N/A"`/`"XX"` sentinels & dummy CUSIPs (`000000000`/`999999999`), fabricated `net_flow = 0.0` on all-NULL rows, same-day filing ties `(filed_date DESC, is_amendment DESC, accession_number DESC)`, overlapping `MON1..MON3` months on FYE changes, cross-quarter N-CEN amendments, and zero-valued holdings retention (`value_usd == 0`).

---

## Rebuild Everything From Scratch (Python >= 3.12)

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"

# 1. Run fast synthetic unit tests (no downloads required)
pytest -m "not realdata" -v

# 2. Set SEC Fair-Access User-Agent (required by sec.gov) and download public inputs
export NPORT_SEC_USER_AGENT="nport-panel/0.1 (your.name@institution.edu)"
nport-panel download phase0
nport-panel download phase2-ziplime

# 3. Build all 5 Parquet tables + SHA256SUMS.txt (~90s in Polars)
nport-panel build --start 2020Q1 --end 2025Q4

# 4. Run full validation suite, audit reports, chart, and worked example
pytest -v
python scripts/run_phase1_gate.py
python scripts/generate_panel_validation.py
python examples/make_readme_chart.py
python examples/mdy_teledyne_trace.py
```

---

## Validation & Documentation

- [DESIGN.md](DESIGN.md) — Architecture, locked design choices, and Phase 0–4 specification.
- [docs/DATA_DICTIONARY.md](docs/DATA_DICTIONARY.md) — Full schema, primary keys, vintage definitions, and formulas for all 5 tables.
- [reports/phase1_gate.md](reports/phase1_gate.md) — Phase 1 Go/No-Go fidelity gate verifying that ZipLime `6aa8d40` matched raw SEC `2020q1_nport.zip` and `2024q4_nport.zip` on the audited fields and row counts across two SEC control quarters.
- [reports/panel_validation.md](reports/panel_validation.md) — Phase 4 independent audit covering all 17 invariants (including byte-level SHA-256 verification of all 278 raw inputs and strict causal issuer evidence on the quarter-start vintage), quarter-by-quarter fund counts & AUM, cross-panel distributions, issuer-resolution tiers, and 24-quarter benchmark tables (`XBI`, `XLK`, `Vanguard 500`, `SPY`).

---

## Licensing & Attribution

- **Code license:** All code in this repository is original clean-room work licensed under the **Apache License, Version 2.0** (see [LICENSE](LICENSE) and [NOTICE](NOTICE)). No code was copied from unlicensed third-party N-PORT repositories.
- **Upstream data terms:**
  - **SEC EDGAR / DERA Form N-PORT and Form N-CEN data sets:** Public SEC filing content and DERA data sets are publicly available and free to access and reuse per the [SEC Webmaster FAQ](https://www.sec.gov/about/webmaster-frequently-asked-questions). The SEC does not endorse, certify, or verify this project.
  - **ZipLime datasets:** Pre-parsed N-PORT tables and security-master spans come from **[ZipLime/fund-holdings-nport](https://huggingface.co/datasets/ZipLime/fund-holdings-nport)** (pinned at `6aa8d40e1b06`) and **[ZipLime/security-master](https://huggingface.co/datasets/ZipLime/security-master)** (pinned at `020edda9cc5d`), both distributed by ZipLime under **Apache-2.0**.
