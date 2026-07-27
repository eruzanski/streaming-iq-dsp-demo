from __future__ import annotations

import argparse
import json
from pathlib import Path

from .spool import DurableSpool, SpoolError


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Inspect or assert the I/Q demo database.")
    parser.add_argument("--db", type=Path, default=Path("demo.db"))
    parser.add_argument("--expect-total", type=int)
    parser.add_argument("--expect-results", type=int)
    parser.add_argument("--expect-alerts", type=int)
    parser.add_argument("--min-alerts", type=int, default=0)
    parser.add_argument("--no-failures", action="store_true")
    parser.add_argument("--integrity-check", action="store_true")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    _validate_args(parser, args)
    if not args.db.is_file():
        parser.error(f"database does not exist: {args.db}")

    failures: list[str] = []
    try:
        with DurableSpool.open_read_only(args.db) as spool:
            summary = spool.summary()
            schema_version = spool.schema_version
            integrity = spool.integrity_check() if args.integrity_check else "not-requested"
    except (FileNotFoundError, SpoolError) as error:
        parser.error(str(error))

    if args.expect_total is not None and summary.total_frames != args.expect_total:
        failures.append(f"expected total_frames={args.expect_total}, got {summary.total_frames}")
    if args.expect_results is not None and summary.results != args.expect_results:
        failures.append(f"expected results={args.expect_results}, got {summary.results}")
    if args.expect_alerts is not None and summary.alerts != args.expect_alerts:
        failures.append(f"expected alerts={args.expect_alerts}, got {summary.alerts}")
    if summary.alerts < args.min_alerts:
        failures.append(f"expected at least {args.min_alerts} alerts, got {summary.alerts}")
    if args.no_failures and summary.failed != 0:
        failures.append(f"expected no failed frames, got {summary.failed}")
    if args.integrity_check and integrity != "ok":
        failures.append(f"SQLite integrity check returned {integrity!r}")

    output = {
        "database": str(args.db),
        "schema_version": schema_version,
        "integrity": integrity,
        "summary": summary.as_dict(),
        "assertion_failures": failures,
    }
    print(json.dumps(output, indent=2, sort_keys=True))
    return 1 if failures else 0


def _validate_args(parser: argparse.ArgumentParser, args: argparse.Namespace) -> None:
    for name in ("expect_total", "expect_results", "expect_alerts", "min_alerts"):
        value = getattr(args, name)
        if value is not None and value < 0:
            parser.error(f"--{name.replace('_', '-')} must be nonnegative")


if __name__ == "__main__":
    raise SystemExit(main())
