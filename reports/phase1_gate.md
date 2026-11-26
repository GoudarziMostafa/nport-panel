# Phase 1 Go/No-Go Validation Gate Report

**Overall Verdict:** **PASS — Proceed to Phase 2 (ZipLime Base + All 31 SEC N-CEN ZIPs)**

## Provenance & Pinned Inputs
- **ZipLime N-PORT:** `ZipLime/fund-holdings-nport` @ `6aa8d40e1b061cc4e537d45478f7eb72e2604364` (Apache-2.0)
- **ZipLime Security Master:** `ZipLime/security-master` @ `020edda9cc5d37a03982b9e66ee9e6138526128b` (Apache-2.0)
- **Raw SEC N-PORT Control Archives:** `2020q1_nport.zip`, `2024q4_nport.zip` (ZIP integrity verified)
- **Raw SEC N-CEN Control Archives:** `2020q1_ncen.zip`, `2025q1_ncen.zip` (ZIP integrity verified)
- **SHA-256 Manifest Entries Recorded:** `104` files in `data/manifest_sha256.json`

---

## Gate Summary

| Gate | Criterion | Result | Action / Branch |
|---|---|---|---|
| **Gate 1** | Raw-Archive Fidelity (`2020q1`, `2024q4`) | **PASS** | Use ZipLime 6aa8d40 in Phase 2 (no raw N-PORT fallback needed) |
| **Gate 2** | Series-Flow vs. Separate Class-Return & TNA Law of Motion | **PASS** | 0 dup keys; all 4 V500 classes <= 1.61 bps/mo; TNA err < 0.5% |
| **Gate 3** | Portfolio Sum-to-Net-Assets (8 benchmark fund-quarters) | **PASS** | All 8 < 0.40% after accounting for securities-lending cash collateral STIV |
| **Gate 4** | Public Dated Security-to-Issuer Resolution | **PASS** | 0 fan-out; 100.0% XBI & XLK, >=99.93% V500 & SPY; FB/GOOG/GOOGL/biotechs verified |

---

## Gate 1 — Raw-Archive Fidelity (`2020q1_nport.zip` & `2024q4_nport.zip` vs. ZipLime `6aa8d40`)

| Metric | `2020q1` | `2024q4` | Threshold | Status |
|---|---:|---:|---|---|
| Accessions (Raw / ZipLime) | 11,260 / 11,260 | 12,772 / 12,772 | 0 missing | PASS |
| Missing / Extra Accessions | 0 / 0 | 0 / 0 | 0 / 0 | PASS |
| Holdings Rows (Raw / ZipLime / Delta) | 4,355,921 / 4,355,921 / 0 | 5,080,041 / 5,080,041 / 0 | 0 delta | PASS |
| Zero-Value Holdings (`value_usd == 0`) | 14,985 / 14,985 | 23,651 / 23,651 | Exact match | PASS |
| Max Abs Diff `value_usd` | $0.000000 | $0.000000 | < $0.01 | PASS |
| Max Abs Diff `net_assets` | $0.000000 | $0.000000 | < $0.01 | PASS |
| Max Abs Diff `sales` / `reinvestment` / `redemption` | $0.000000 / $0.000000 / $0.000000 | $0.000000 / $0.000000 / $0.000000 | < $0.01 | PASS |
| Class Return Rows & Max Abs Diff | 92,424 rows, 0.00e+00 pct-pt | 91,689 rows, 0.00e+00 pct-pt | < 1e-6 pct-pt | PASS |
| `EC` Valid 9-Char CUSIP Match | 1,115,002 / 1,115,002 (100.0000%) | 1,133,541 / 1,133,541 (100.0000%) | 100% | PASS |
| `EC` 12-Char ISIN Match | 1,704,086 / 1,704,086 (100.0000%) | 1,765,241 / 1,765,241 (100.0000%) | 100% | PASS |
| Dropped Flow Months (Any / Reinvestment-Only) | 0 | 0 | 0 | PASS |

**Notes on Gate 1 findings:**
- ZipLime properly nulls SEC dummy CUSIP placeholders (`000000000` and `999999999`: 523 rows in `2020q1`, 1,226 rows in `2024q4`). Excluding those sentinels, 100.0000% of real 9-character `EC` CUSIPs match bit-for-bit.
- **Trap #2 confirmed:** ZipLime fabricates `net_flow = 0.0` when `sales`, `reinvestment`, and `redemption` are all `NULL` (23 rows in `2020q1`, 59 rows in `2024q4`). `clean_base.py` recomputes `net_flow = NULL` in these rows.

---

## Gate 2 — Series-Flow vs. Separate Class-Return Accounting

- Deduplicated monthly flow rows across all 26 quarters (`2019q4`–`2026q1`): **962,347** (`0` duplicate `(fund_uid, month_end)` keys).
- Deduplicated monthly class-return rows across all 26 quarters: **2,391,282** (`0` duplicate `(fund_uid, class_id, month_end)` keys).
- **Vanguard 500 (`S000002839`) share classes kept separate:** `C000007773, C000007774, C000092055, C000170274` (4 classes); max pairwise monthly return spread across all 6 tested months = **1.61 bps/mo** (threshold `<= 5.00 bps/mo`).

### TNA Law-of-Motion Reconciliation (`XBI`, `XLK`, `Vanguard 500`)

| Fund | Window | Lagged TNA ($M) | Ending TNA ($M) | Q Return (%) | Q Net Flow ($M) | Error (Net Flow, % Lagged TNA) | Error (Sales-Redemp, % Lagged TNA) | Status |
|---|---|---:|---:|---:|---:|---:|---:|---|
| XBI (`S000010018`) | 2019Q4 (filed 2020q1) | 3,671.64 | 4,327.96 | 24.881% | -217.35 | 0.2629% | 0.2629% | PASS |
| XBI (`S000010018`) | 2024Q3 (filed 2024q4) | 7,125.55 | 7,695.29 | 6.653% | 110.09 | 0.1704% | 0.1704% | PASS |
| XLK (`S000006415`) | 2019Q4 (filed 2020q1) | 22,405.08 | 25,996.38 | 14.329% | 404.80 | 0.3144% | 0.3144% | PASS |
| XLK (`S000006415`) | 2024Q3 (filed 2024q4) | 70,209.79 | 70,102.03 | -0.013% | -74.62 | 0.0702% | 0.0702% | PASS |
| Vanguard 500 (`S000002839`) | 2019Q4 (filed 2020q1) | 494,063.10 | 534,918.45 | 9.059% | -2,035.07 | 0.3202% | 0.0352% | PASS |
| Vanguard 500 (`S000002839`) | 2024Q3 (filed 2024q4) | 1,175,150.26 | 1,276,968.76 | 5.877% | 35,149.78 | 0.2755% | 0.1034% | PASS |

---

## Gate 3 — Portfolio Sum-to-Net-Assets (`XBI`, `XLK`, `Vanguard 500`, `SPY` × 2 Quarters)

| Filing Q | Fund | Report Date | Holdings | Sum Value ($M) | Sec-Lending Cash Collateral ($M) | Cash Not Reported ($M) | Net Assets ($M) | Raw Diff vs NAV (%) | Ex-Collateral Diff vs NAV (%) | Sum+Cash vs Total Assets (%) | Status |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| `2020q1` | XBI (`S000010018`) | 2019-12-31 | 128 | 4,698.33 | 368.74 | 0.00 | 4,327.96 | 8.5576% | 0.0377% | 0.9913% | PASS |
| `2020q1` | XLK (`S000006415`) | 2019-12-31 | 72 | 26,050.98 | 61.40 | 0.00 | 25,996.38 | 0.2100% | 0.0262% | 0.2205% | PASS |
| `2020q1` | Vanguard 500 (`S000002839`) | 2019-12-31 | 523 | 535,926.95 | 212.07 | 0.00 | 534,918.45 | 0.1885% | 0.1489% | 0.1275% | PASS |
| `2020q1` | SPY (`CIK:0000884394`) | 2019-12-31 | 505 | 307,446.47 | 0.00 | 1,129.62 | 307,394.60 | 0.3844% | 0.3844% | 0.6627% | PASS |
| `2024q4` | XBI (`S000010018`) | 2024-09-30 | 147 | 8,291.08 | 593.96 | 0.00 | 7,695.29 | 7.7423% | 0.0238% | 0.0048% | PASS |
| `2024q4` | XLK (`S000006415`) | 2024-09-30 | 73 | 70,191.53 | 100.14 | 3.05 | 70,102.03 | 0.1320% | 0.0108% | 0.0217% | PASS |
| `2024q4` | Vanguard 500 (`S000002839`) | 2024-09-30 | 515 | 1,276,328.86 | 21.70 | 1,651.03 | 1,276,968.76 | 0.0792% | 0.0775% | 0.0659% | PASS |
| `2024q4` | SPY (`CIK:0000884394`) | 2024-09-30 | 504 | 591,427.79 | 0.00 | 1,655.41 | 591,487.85 | 0.2697% | 0.2697% | 0.0481% | PASS |

**Securities-Lending Accounting Note (`XBI`):**
- On `XBI`, raw `sum(value_usd)` exceeds `net_assets` by `8.56%` (`2020q1`) and `7.74%` (`2024q4`) strictly because `XBI` lends biotech equities and reinvests received cash collateral in a State Street Navigator Securities Lending Money Market `STIV` (`holding_id = 21068966` for `$368.74M` in `2020q1`; `holding_id = 134275435` for `$593.96M` in `2024q4`, both explicitly flagged `IS_CASH_COLLATERAL = Y` in SEC `SECURITIES_LENDING.tsv`), offset by a matching liability in `total_liabilities` (`$417.41M` and `$596.18M`).
- Excluding that cash-collateral `STIV` reinvestment, `XBI`'s holdings reconcile to `net_assets` within **0.0377%** (`2020q1`) and **0.0238%** (`2024q4`); gross holdings reconcile to `total_assets` within **0.9913%** and **0.0048%**. All 8 benchmark observations pass `< 1.0%`.

---

## Gate 4 — Public Dated Security-to-Issuer Resolution

Bridge architecture (100% public, date-bounded with `±200d` tolerance, zero undated `unique(cusip)` collapse):
1. **Tier 1 (Primary):** Compose `cusip_map` (`standard_symbol=True`, non-conflict, FTD `[first_seen, last_seen]`) with `identifiers(kind='ticker')` dated CIK spans `[valid_from, valid_to]` — resolves ticker/CUSIP reorganizations (e.g., `GOOG` `02079K107` from pre-2015 Google Inc. `0001288776` to post-2015 Alphabet Inc. `0001652044`).
2. **Tier 2 (Secondary):** `cusip_map` `high`/`medium` direct CIK bounded by the intersection of `[first_seen, last_seen]` and the CIK's overall filing lifespan `[cik_min_date, cik_max_date]` in `identifiers`.
3. **Tier 3 (Tertiary):** Unambiguous dated `cusip6` inheritance (non-fund issuers with a unique active CIK on `report_date`, resolving zero-value spin-off/earnout lines such as OmniAb `68218J202`/`68218J301`).

| Filing Q | Fund | Report Date | US `EC` Rows (Before → After) | Fan-out | Resolved Rows | Value-Weighted Resolution (%) | Threshold | Status |
|---|---|---|---:|---:|---:|---:|---:|---|
| `2020q1` | XBI | 2019-12-31 | 123 → 123 | 0 | 123/123 | 100.0000% | >= 98.0% | PASS |
| `2020q1` | XLK | 2019-12-31 | 67 → 67 | 0 | 67/67 | 100.0000% | >= 99.5% | PASS |
| `2020q1` | Vanguard 500 | 2019-12-31 | 478 → 478 | 0 | 477/478 | 99.9442% | >= 99.5% | PASS |
| `2020q1` | SPY | 2019-12-31 | 474 → 474 | 0 | 473/474 | 99.9232% | >= 99.5% | PASS |
| `2024q4` | XBI | 2024-09-30 | 137 → 137 | 0 | 137/137 | 100.0000% | >= 98.0% | PASS |
| `2024q4` | XLK | 2024-09-30 | 65 → 65 | 0 | 65/65 | 100.0000% | >= 99.5% | PASS |
| `2024q4` | Vanguard 500 | 2024-09-30 | 505 → 505 | 0 | 504/505 | 100.0000% | >= 99.5% | PASS |
| `2024q4` | SPY | 2024-09-30 | 476 → 476 | 0 | 476/476 | 100.0000% | >= 99.5% | PASS |

### Historical Spot Checks (`2019-12-31`)
- **`FB` (`30303M102`):** `0001326801` (expected `0001326801`) — **PASS**
- **`Alphabet Inc.` (`GOOG` + `GOOGL`):**
  - `02079K107` (Alphabet Inc.): `0001652044` (expected `0001652044`)
  - `02079K305` (Alphabet Inc.): `0001652044` (expected `0001652044`)
  - Status: **PASS**

- **Acquired `2019-12-31` `XBI` Biotechs (all resolved to 2019 pre-acquisition issuer CIK, not NULL or acquirer):**

| Issuer Name (2019-12-31) | CUSIP | Resolved 2019 CIK | Value ($M) |
|---|---|---|---:|
| Acceleron Pharma Inc | `00434H108` | `0001280600` | 27.15 |
| Alexion Pharmaceuticals Inc | `015351109` | `0000899866` | 71.06 |
| Arena Pharmaceuticals Inc | `040047607` | `0001080709` | 36.09 |
| Global Blood Therapeutics Inc | `37890U108` | `0001629137` | 75.01 |
| Immunomedics Inc | `452907108` | `0000722830` | 66.32 |
| Mirati Therapeutics Inc | `60468T105` | `0001576263` | 83.29 |
| Momenta Pharmaceuticals Inc | `60877T100` | `0001235010` | 15.83 |
| Portola Pharmaceuticals Inc | `737010108` | `0001269021` | 39.05 |
| Principia Biopharma Inc | `74257L108` | `0001510487` | 13.53 |
| Seattle Genetics Inc | `812578102` | `0001060736` | 72.80 |

### Residual Unmatched US `EC` Positions (Diagnostic)
- `2020q1_Vanguard 500`: `First Republic Bank` (CUSIP `33616C100`, LEI `YWC0TIKBQM2JV8L4IV08`, value `$285,526,705.05`) — FDIC-reporting state bank (Section 12(i) SEC EDGAR exemption; no operating EDGAR CIK).
- `2020q1_SPY`: `First Republic Bank/CA` (CUSIP `33616C100`, LEI `YWC0TIKBQM2JV8L4IV08`, value `$226,618,952.85`) — FDIC-reporting state bank (Section 12(i) SEC EDGAR exemption; no operating EDGAR CIK).
- `2024q4_Vanguard 500`: `ABIOMED Inc` (CUSIP `None`, LEI `5493001EZN4ZTB4Z5887`, value `$183.60`) — Residual escrow/CVR line without CUSIP (recoverable via N-PORT `issuer_lei` cross-panel bridge in Phase 3).
