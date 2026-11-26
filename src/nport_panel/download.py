"""Reproducible downloader for ZipLime HuggingFace datasets and SEC DERA ZIPs."""

from __future__ import annotations

import argparse
import hashlib
import json
import time
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable

import httpx
from huggingface_hub import HfApi, hf_hub_download

from nport_panel.config import (
    MANIFEST_PATH,
    NCEN_QUARTERS,
    NPORT_QUARTERS,
    ROOT_DIR,
    SEC_MAX_RPS,
    SEC_NCEN_DIR,
    SEC_NCEN_URL_TEMPLATE,
    SEC_NPORT_DIR,
    SEC_NPORT_URL_TEMPLATE,
    ZIPLIME_NPORT_DIR,
    ZIPLIME_NPORT_REPO,
    ZIPLIME_NPORT_REV,
    ZIPLIME_SECMASTER_DIR,
    ZIPLIME_SECMASTER_REPO,
    ZIPLIME_SECMASTER_REV,
    get_sec_user_agent,
)


def compute_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def load_manifest(path: Path = MANIFEST_PATH) -> dict:
    if path.exists():
        return json.loads(path.read_text(encoding="utf-8"))
    return {"files": {}, "updated_at": None}


def save_manifest(manifest: dict, path: Path = MANIFEST_PATH) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    manifest["updated_at"] = datetime.now(timezone.utc).isoformat()
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(manifest, indent=2, sort_keys=True), encoding="utf-8")
    tmp.replace(path)


def record_file(
    manifest: dict,
    local_path: Path,
    source: str,
    revision: str | None = None,
    zip_ok: bool | None = None,
) -> None:
    rel = str(local_path.relative_to(ROOT_DIR))
    sha = compute_sha256(local_path)
    entry = {
        "sha256": sha,
        "size_bytes": local_path.stat().st_size,
        "source": source,
        "recorded_at": datetime.now(timezone.utc).isoformat(),
    }
    if revision is not None:
        entry["revision"] = revision
    if zip_ok is not None:
        entry["zip_integrity_ok"] = zip_ok
    manifest["files"][rel] = entry


def verify_zip(path: Path) -> bool:
    try:
        with zipfile.ZipFile(path, "r") as zf:
            bad = zf.testzip()
            return bad is None
    except Exception:
        return False


def list_hf_files(repo_id: str, revision: str) -> list[str]:
    api = HfApi()
    return api.list_repo_files(repo_id=repo_id, revision=revision, repo_type="dataset")


def verify_file_against_manifest(
    local_path: Path,
    manifest: dict,
    root_dir: Path = ROOT_DIR,
) -> bool:
    """Verify ``local_path`` SHA-256 bytes against an existing manifest entry if present.

    Returns ``True`` when the entry exists and matches, ``False`` when no entry exists yet,
    and raises ``ValueError`` when an expected digest exists and does NOT match the file on disk.
    """
    rel_key = str(local_path.relative_to(root_dir))
    expected = manifest.get("files", {}).get(rel_key, {}).get("sha256")
    if not expected:
        return False
    actual = compute_sha256(local_path)
    if actual != expected:
        raise ValueError(
            f"SHA-256 mismatch for {rel_key}: expected {expected}, got {actual}. "
            "Refusing to accept modified/corrupted input file."
        )
    return True


def verify_manifest_hashes(
    manifest_path: Path = MANIFEST_PATH,
    root_dir: Path = ROOT_DIR,
) -> tuple[int, list[str]]:
    """Hash every file recorded in ``manifest_path`` and return ``(verified_count, errors)``."""
    manifest = load_manifest(manifest_path)
    files_map = manifest.get("files", {})
    verified = 0
    errors: list[str] = []
    for rel_key, entry in sorted(files_map.items()):
        expected = entry.get("sha256")
        target = root_dir / rel_key
        if not target.exists():
            errors.append(f"MISSING: {rel_key}")
            continue
        actual = compute_sha256(target)
        if actual != expected:
            errors.append(f"MISMATCH: {rel_key} (expected {expected}, got {actual})")
        else:
            verified += 1
    return verified, errors


def download_hf_files(
    repo_id: str,
    revision: str,
    files: Iterable[str],
    dest_dir: Path,
    manifest: dict,
    enforce_manifest: bool = True,
    root_dir: Path = ROOT_DIR,
) -> list[Path]:
    dest_dir.mkdir(parents=True, exist_ok=True)
    downloaded: list[Path] = []
    for rel_file in sorted(files):
        target = dest_dir / rel_file
        rel_key = str(target.relative_to(root_dir))
        if target.exists() and target.stat().st_size > 0:
            if enforce_manifest and rel_key in manifest.get("files", {}):
                verify_file_against_manifest(target, manifest, root_dir=root_dir)
            elif rel_key not in manifest.get("files", {}):
                record_file(manifest, target, f"hf://{repo_id}/{rel_file}", revision=revision)
            downloaded.append(target)
            continue
        print(f"[HF] Downloading {repo_id}@{revision[:7]} {rel_file} ...", flush=True)
        local = hf_hub_download(
            repo_id=repo_id,
            filename=rel_file,
            revision=revision,
            repo_type="dataset",
            local_dir=str(dest_dir),
        )
        p = Path(local)
        if enforce_manifest and rel_key in manifest.get("files", {}):
            verify_file_against_manifest(p, manifest, root_dir=root_dir)
        else:
            record_file(manifest, p, f"hf://{repo_id}/{rel_file}", revision=revision)
            save_manifest(manifest)
        downloaded.append(p)
    return downloaded


def select_ziplime_nport_files(
    all_files: list[str],
    configs: set[str],
    quarters: set[str] | None = None,
) -> list[str]:
    """Select parquet files for requested configs and optional quarter subset.

    Handles both `<config>/<quarter>.parquet` and `data/<config>/...` layouts.
    """
    selected: list[str] = []
    for f in all_files:
        fl = f.lower()
        if not fl.endswith(".parquet"):
            continue
        parts = fl.split("/")
        matched_cfg = None
        for cfg in configs:
            if cfg in parts or any(p.startswith(f"{cfg}-") or p.startswith(f"{cfg}_") for p in parts):
                matched_cfg = cfg
                break
        if matched_cfg is None:
            continue
        if quarters is not None:
            if any(q in fl for q in quarters):
                selected.append(f)
        else:
            selected.append(f)
    return sorted(selected)


def select_secmaster_files(all_files: list[str], tables: set[str]) -> list[str]:
    selected: list[str] = []
    for f in all_files:
        fl = f.lower()
        if not fl.endswith(".parquet"):
            continue
        parts = fl.split("/")
        stem = Path(fl).stem
        if any(t in parts or stem == t or stem.startswith(f"{t}-") or stem.startswith(f"{t}_") for t in tables):
            selected.append(f)
    return sorted(selected)


def download_sec_zip(
    url: str,
    dest: Path,
    manifest: dict,
    client: httpx.Client,
    min_interval: float,
    last_req_time: list[float],
    max_retries: int = 5,
    enforce_manifest: bool = True,
    root_dir: Path = ROOT_DIR,
) -> Path:
    dest.parent.mkdir(parents=True, exist_ok=True)
    rel_key = str(dest.relative_to(root_dir))
    if dest.exists() and dest.stat().st_size > 0 and verify_zip(dest):
        if enforce_manifest and rel_key in manifest.get("files", {}):
            verify_file_against_manifest(dest, manifest, root_dir=root_dir)
        elif rel_key not in manifest.get("files", {}):
            record_file(manifest, dest, url, zip_ok=True)
            save_manifest(manifest)
        print(f"[SEC] Already valid: {dest.name}", flush=True)
        return dest

    tmp = dest.with_suffix(".zip.part")
    for attempt in range(1, max_retries + 1):
        elapsed = time.monotonic() - last_req_time[0]
        if elapsed < min_interval:
            time.sleep(min_interval - elapsed)
        last_req_time[0] = time.monotonic()

        headers = {"User-Agent": get_sec_user_agent(), "Accept-Encoding": "identity"}
        existing_size = tmp.stat().st_size if tmp.exists() else 0
        if existing_size > 0:
            headers["Range"] = f"bytes={existing_size}-"

        try:
            print(
                f"[SEC] Downloading {url} (attempt {attempt}, resume={existing_size}) ...",
                flush=True,
            )
            with client.stream("GET", url, headers=headers, follow_redirects=True) as resp:
                if resp.status_code == 416:
                    # Range not satisfiable; restart cleanly
                    tmp.unlink(missing_ok=True)
                    continue
                if resp.status_code in (429, 500, 502, 503, 504):
                    wait = min(30.0, 2.0 ** attempt)
                    print(f"[SEC] HTTP {resp.status_code}, retrying in {wait:.1f}s ...", flush=True)
                    time.sleep(wait)
                    continue
                resp.raise_for_status()
                mode = "ab" if (resp.status_code == 206 and existing_size > 0) else "wb"
                with tmp.open(mode) as fh:
                    for chunk in resp.iter_bytes(chunk_size=1024 * 256):
                        fh.write(chunk)
            if not verify_zip(tmp):
                print(f"[SEC] ZIP integrity failed for {dest.name}, retrying ...", flush=True)
                tmp.unlink(missing_ok=True)
                time.sleep(2.0 ** attempt)
                continue
            if enforce_manifest and rel_key in manifest.get("files", {}):
                expected = manifest["files"][rel_key]["sha256"]
                actual = compute_sha256(tmp)
                if actual != expected:
                    tmp.unlink(missing_ok=True)
                    raise ValueError(
                        f"SHA-256 mismatch for downloaded {rel_key}: expected {expected}, got {actual}"
                    )
            tmp.replace(dest)
            if rel_key not in manifest.get("files", {}):
                record_file(manifest, dest, url, zip_ok=True)
                save_manifest(manifest)
            print(f"[SEC] Verified {dest.name} ({dest.stat().st_size / 1e6:.1f} MB)", flush=True)
            return dest
        except (httpx.HTTPError, OSError) as exc:
            wait = min(30.0, 2.0 ** attempt)
            print(f"[SEC] Error downloading {dest.name}: {exc}; retrying in {wait:.1f}s", flush=True)
            time.sleep(wait)

    raise RuntimeError(f"Failed to download valid ZIP from {url} after {max_retries} attempts")


def run_phase0_downloads() -> None:
    manifest = load_manifest()

    print("=== Listing ZipLime/fund-holdings-nport ===", flush=True)
    nport_files = list_hf_files(ZIPLIME_NPORT_REPO, ZIPLIME_NPORT_REV)
    print(f"Found {len(nport_files)} total repo files in {ZIPLIME_NPORT_REPO}", flush=True)
    # Also grab LICENSE / NOTICE if present for Apache-2.0 provenance
    meta_files = [f for f in nport_files if Path(f).name.upper() in ("LICENSE", "NOTICE", "README.MD")]

    small_cfg_files = select_ziplime_nport_files(
        nport_files,
        configs={"filings", "flows", "returns"},
        quarters=set(NPORT_QUARTERS),
    )
    # Fallback if configs are single parquet files without quarter in filename
    if not small_cfg_files:
        small_cfg_files = select_ziplime_nport_files(
            nport_files, configs={"filings", "flows", "returns"}, quarters=None
        )
    holdings_p1_files = select_ziplime_nport_files(
        nport_files,
        configs={"holdings"},
        quarters={"2020q1", "2024q4"},
    )
    print(
        f"Selected {len(small_cfg_files)} filings/flows/returns files, "
        f"{len(holdings_p1_files)} Phase-1 holdings files",
        flush=True,
    )
    download_hf_files(
        ZIPLIME_NPORT_REPO,
        ZIPLIME_NPORT_REV,
        meta_files + small_cfg_files + holdings_p1_files,
        ZIPLIME_NPORT_DIR,
        manifest,
    )

    print("=== Listing ZipLime/security-master ===", flush=True)
    sm_files = list_hf_files(ZIPLIME_SECMASTER_REPO, ZIPLIME_SECMASTER_REV)
    sm_meta = [f for f in sm_files if Path(f).name.upper() in ("LICENSE", "NOTICE", "README.MD")]
    sm_selected = select_secmaster_files(sm_files, {"cusip_map", "identifiers", "observations"})
    print(f"Selected {len(sm_selected)} security-master files: {sm_selected}", flush=True)
    download_hf_files(
        ZIPLIME_SECMASTER_REPO,
        ZIPLIME_SECMASTER_REV,
        sm_meta + sm_selected,
        ZIPLIME_SECMASTER_DIR,
        manifest,
    )

    min_interval = 1.0 / SEC_MAX_RPS + 0.05
    last_req = [0.0]
    with httpx.Client(timeout=httpx.Timeout(60.0, read=300.0)) as client:
        for q in ("2020q1", "2024q4"):
            url = SEC_NPORT_URL_TEMPLATE.format(quarter=q)
            download_sec_zip(url, SEC_NPORT_DIR / f"{q}_nport.zip", manifest, client, min_interval, last_req)
        for q in ("2020q1", "2025q1"):
            url = SEC_NCEN_URL_TEMPLATE.format(quarter=q)
            download_sec_zip(url, SEC_NCEN_DIR / f"{q}_ncen.zip", manifest, client, min_interval, last_req)

    save_manifest(manifest)
    print("Phase 0 downloads complete.", flush=True)


def run_phase2_downloads(mode: str = "ziplime") -> None:
    manifest = load_manifest()
    if mode == "ziplime":
        nport_files = list_hf_files(ZIPLIME_NPORT_REPO, ZIPLIME_NPORT_REV)
        holdings_all = select_ziplime_nport_files(
            nport_files, configs={"holdings"}, quarters=set(NPORT_QUARTERS)
        )
        print(f"Downloading {len(holdings_all)} ZipLime holdings files ...", flush=True)
        download_hf_files(
            ZIPLIME_NPORT_REPO, ZIPLIME_NPORT_REV, holdings_all, ZIPLIME_NPORT_DIR, manifest
        )
    elif mode == "sec_raw":
        min_interval = 1.0 / SEC_MAX_RPS + 0.05
        last_req = [0.0]
        with httpx.Client(timeout=httpx.Timeout(60.0, read=300.0)) as client:
            for q in NPORT_QUARTERS:
                url = SEC_NPORT_URL_TEMPLATE.format(quarter=q)
                download_sec_zip(
                    url, SEC_NPORT_DIR / f"{q}_nport.zip", manifest, client, min_interval, last_req
                )
    else:
        raise ValueError(f"Unknown mode: {mode}")

    # Always download all 31 SEC N-CEN ZIPs
    min_interval = 1.0 / SEC_MAX_RPS + 0.05
    last_req = [0.0]
    with httpx.Client(timeout=httpx.Timeout(60.0, read=300.0)) as client:
        for q in NCEN_QUARTERS:
            url = SEC_NCEN_URL_TEMPLATE.format(quarter=q)
            download_sec_zip(
                url, SEC_NCEN_DIR / f"{q}_ncen.zip", manifest, client, min_interval, last_req
            )

    save_manifest(manifest)
    print(f"Phase 2 downloads ({mode} + 31 N-CEN ZIPs) complete.", flush=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="nport-panel data downloader")
    parser.add_argument("phase", choices=["phase0", "phase2-ziplime", "phase2-sec-raw", "list-hf"])
    args = parser.parse_args(argv)
    if args.phase == "list-hf":
        print("NPORT:", list_hf_files(ZIPLIME_NPORT_REPO, ZIPLIME_NPORT_REV)[:40])
        print("SECMASTER:", list_hf_files(ZIPLIME_SECMASTER_REPO, ZIPLIME_SECMASTER_REV))
        return 0
    if args.phase == "phase0":
        run_phase0_downloads()
    elif args.phase == "phase2-ziplime":
        run_phase2_downloads("ziplime")
    elif args.phase == "phase2-sec-raw":
        run_phase2_downloads("sec_raw")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
