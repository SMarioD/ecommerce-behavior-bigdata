import argparse
import subprocess
import sys
import time

PIPELINE = [
    ("bronze", ["src.ingest.csv_to_bronze"]),
    ("silver", ["src.clean.bronze_to_silver"]),
    ("sessions", ["src.clean.build_sessions"]),
    ("sample", ["src.ingest.make_sample"]),
    ("kpis", ["src.analysis.kpis"]),
    ("funnel", ["src.analysis.funnel"]),
    ("user_features", ["src.analysis.user_features"]),
    ("segments", ["src.analysis.segments", "--k", "5"]),
    ("patterns", ["src.analysis.patterns", "--min-support", "0.001"]),
]

SAMPLE_PIPELINE = [
    ("kpis", ["src.analysis.kpis", "--sample"]),
    ("funnel", ["src.analysis.funnel", "--sample"]),
    ("user_features", ["src.analysis.user_features", "--sample"]),
    ("segments", ["src.analysis.segments", "--sample", "--k", "4"]),
    ("patterns", ["src.analysis.patterns", "--sample", "--min-support", "0.003"]),
]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--sample", action="store_true")
    parser.add_argument("--from", dest="start", default=None)
    parser.add_argument("--skip", nargs="*", default=[])
    args = parser.parse_args()

    steps = SAMPLE_PIPELINE if args.sample else PIPELINE
    names = [name for name, _ in steps]
    for name in ([args.start] if args.start else []) + args.skip:
        if name not in names:
            raise SystemExit(f"Unknown step '{name}'. Steps: {', '.join(names)}")
    if args.start:
        steps = steps[names.index(args.start):]
    steps = [s for s in steps if s[0] not in args.skip]

    results = []
    total = time.time()
    for name, cmd in steps:
        print(f"\n=== {name}: python -m {' '.join(cmd)}", flush=True)
        start = time.time()
        code = subprocess.run([sys.executable, "-m", *cmd]).returncode
        results.append((name, code, time.time() - start))
        if code != 0:
            break

    print("\n=== Summary")
    for name, code, secs in results:
        print(f"  {name:<15}{'OK' if code == 0 else f'FAILED ({code})':<12}{secs:>7.0f}s")
    print(f"  {'total':<27}{time.time() - total:>7.0f}s")
    if any(code != 0 for _, code, _ in results):
        sys.exit(1)


if __name__ == "__main__":
    main()
