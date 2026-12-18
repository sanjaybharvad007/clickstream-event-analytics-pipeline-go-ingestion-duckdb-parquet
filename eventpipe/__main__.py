"""Command line.

    python -m eventpipe run     --raw data/raw --warehouse warehouse [--force]
    python -m eventpipe verify  --warehouse warehouse --truth truth.json
    python -m eventpipe quality --warehouse warehouse
"""
import argparse
import json
import sys


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="eventpipe", description="Batch side of the clickstream pipeline")
    sub = ap.add_subparsers(dest="command", required=True)
    r = sub.add_parser("run", help="absorb new raw segments and rebuild what changed")
    r.add_argument("--raw", required=True); r.add_argument("--warehouse", required=True); r.add_argument("--force", action="store_true")
    v = sub.add_parser("verify", help="compare the output with the simulator's ground truth")
    v.add_argument("--warehouse", required=True); v.add_argument("--truth", required=True)
    q = sub.add_parser("quality", help="run the data-quality checks")
    q.add_argument("--warehouse", required=True)
    args = ap.parse_args(argv)

    if args.command == "run":
        from . import pipeline
        report = pipeline.run(args.raw, args.warehouse, force=args.force)
        for name, t in report["tasks"].items():
            extra = t.get("error") or ""
            print(f"{name:10s} {t['status']:15s} {t['seconds']:6.2f}s {extra}")
        return 0 if report["ok"] else 1
    if args.command == "verify":
        from . import verify
        differences = verify.compare(args.warehouse, args.truth)
        for what, expected, got in differences[:20]:
            print(f"MISMATCH {what}: expected {expected}, got {got}")
        print("exact match" if not differences else f"{len(differences)} differences")
        return 0 if not differences else 1
    if args.command == "quality":
        from . import quality
        checks = quality.run_checks(args.warehouse)
        print(json.dumps(checks, indent=1))
        return 0 if not quality.failed(checks) else 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
