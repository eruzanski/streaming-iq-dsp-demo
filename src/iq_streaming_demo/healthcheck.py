from __future__ import annotations

import argparse
import json
import urllib.error
import urllib.request


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Check an I/Q service health endpoint.")
    parser.add_argument("--url", required=True)
    parser.add_argument("--timeout-seconds", type=float, default=1.0)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        with urllib.request.urlopen(args.url, timeout=args.timeout_seconds) as response:
            payload = response.read().decode("utf-8", errors="replace")
            if response.status != 200:
                return 1
            try:
                parsed = json.loads(payload)
            except json.JSONDecodeError:
                parsed = payload
            print(json.dumps({"url": args.url, "response": parsed}, sort_keys=True))
            return 0
    except (urllib.error.URLError, TimeoutError):
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
