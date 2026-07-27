from __future__ import annotations

import argparse
import json

from .spool import DurableSpool


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Inspect or assert the I/Q demo database.")
    parser.add_argument("--db", default="demo.db")
    parser.add_argument("--expect-total", type=int)
    parser.add_argument("--expect-results", type=int)
    parser.add_argument("--min-alerts", type=int, default=0)
    parser.add_argument("--no-failures", action="store_true")
    parser.add_argument("--integrity-check", action="store_true")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    failures: list[str] = []

    with DurableSpool(args.db, synchronous="NORMAL") as spool:
        summary = spool.summary()
        integrity = spool.integrity_check() if args.integrity_check else "not-requested"

        if args.expect_total is not None and summary.total_frames != args.expect_total:
            failures.append(
                f"expected total_frames={args.expect_total}, got {summary.total_frames}"
            )
        if args.expect_results is not None and summary.results != args.expect_results:
            failures.append(f"expected results={args.expect_results}, got {summary.results}")
        if summary.alerts < args.min_alerts:
            failures.append(f"expected at least {args.min_alerts} alerts, got {summary.alerts}")
        if args.no_failures and summary.failed != 0:
            failures.append(f"expected no failed frames, got {summary.failed}")
        if args.integrity_check and integrity != "ok":
            failures.append(f"SQLite integrity check returned {integrity!r}")

    output = {
        "database": args.db,
        "integrity": integrity,
        "summary": summary.as_dict(),
        "assertion_failures": failures,
    }
    print(json.dumps(output, indent=2, sort_keys=True))
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
