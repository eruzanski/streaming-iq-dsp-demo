from __future__ import annotations


def main() -> int:
    print(
        "Streaming I/Q DSP Demo\n\n"
        "Commands:\n"
        "  iq-demo        run the local three-process demonstration\n"
        "  iq-publisher   publish synthetic ZeroMQ I/Q frames\n"
        "  iq-capture     validate and durably spool received frames\n"
        "  iq-worker      process pending frames with the DSP detector\n"
        "  iq-inspect     inspect and assert spool/result state\n"
        "  iq-benchmark   benchmark decode and DSP latency\n"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
