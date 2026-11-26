"""Unit tests for SHA-256 manifest verification and tamper detection in download.py."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from nport_panel.download import (
    compute_sha256,
    download_hf_files,
    verify_file_against_manifest,
    verify_manifest_hashes,
)


def test_verify_file_against_manifest_detects_tampering(tmp_path: Path) -> None:
    data_file = tmp_path / "data" / "sample.parquet"
    data_file.parent.mkdir(parents=True, exist_ok=True)
    data_file.write_bytes(b"original-bytes-v1")
    good_sha = compute_sha256(data_file)

    manifest = {"files": {"data/sample.parquet": {"sha256": good_sha}}}
    assert verify_file_against_manifest(data_file, manifest, root_dir=tmp_path) is True

    # Tamper with cached file -> must raise ValueError instead of silently accepting
    data_file.write_bytes(b"corrupted-bytes-v2")
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        verify_file_against_manifest(data_file, manifest, root_dir=tmp_path)

    # download_hf_files must also reject the tampered cached file
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        download_hf_files(
            repo_id="ZipLime/example",
            revision="abc1234",
            files=["sample.parquet"],
            dest_dir=tmp_path / "data",
            manifest=manifest,
            enforce_manifest=True,
            root_dir=tmp_path,
        )


def test_verify_manifest_hashes_reports_ok_missing_and_mismatch(tmp_path: Path) -> None:
    f_ok = tmp_path / "ok.bin"
    f_bad = tmp_path / "bad.bin"
    f_ok.write_bytes(b"good")
    f_bad.write_bytes(b"orig")

    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(
        json.dumps(
            {
                "files": {
                    "ok.bin": {"sha256": compute_sha256(f_ok)},
                    "bad.bin": {"sha256": compute_sha256(f_bad)},
                    "missing.bin": {"sha256": "0" * 64},
                }
            }
        ),
        encoding="utf-8",
    )

    f_bad.write_bytes(b"tampered")
    verified, errors = verify_manifest_hashes(manifest_path, root_dir=tmp_path)
    assert verified == 1
    assert len(errors) == 2
    assert any("MISMATCH: bad.bin" in e for e in errors)
    assert any("MISSING: missing.bin" in e for e in errors)
