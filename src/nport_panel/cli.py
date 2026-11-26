"""Command-line entry point for ``nport-panel``."""

from __future__ import annotations

import argparse

from nport_panel.download import main as download_main
from nport_panel.pipeline import main as build_main


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="nport-panel",
        description="Clean-room U.S. passive equity fund flows & stock-level exposure panel",
    )
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("download", help="Download ZipLime and SEC DERA inputs", add_help=False)
    sub.add_parser("build", help="Build quarterly fund & stock-exposure Parquets", add_help=False)

    known, remainder = parser.parse_known_args(argv)
    if known.command == "download":
        return download_main(remainder)
    if known.command == "build":
        return build_main(remainder)
    parser.error(f"Unknown command: {known.command}")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
