import os
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] += r";C:\hadoop\bin"
os.environ["SPARK_LOCAL_HOSTNAME"] = "localhost"

# Landing: split the two source CSVs into one drop file per transaction date,
#   data/landing/2019-01-01/transactions_2019-01-01.csv
# so the rest of the pipeline sees what a daily feed would deliver.
#
# This step is plain Python on purpose. It only copies lines, so every raw row
# reaches the drop file byte for byte and memory use stays flat.
import argparse
import hashlib
import shutil
import time
from datetime import date, timedelta

from src import config

EXPECTED_HEADER = b"," + ",".join(config.RAW_COLUMNS[1:]).encode()


def drop_file(paths, day):
    return paths.landing / day / f"transactions_{day}.csv"


def list_drops(paths, start=None, end=None):
    if not paths.landing.exists():
        return []
    days = [p.name for p in paths.landing.iterdir() if p.is_dir() and drop_file(paths, p.name).exists()]
    return config.in_range(days, start, end)


def scan_drop(paths, day):
    """Row count and content hash of one drop file. Fails if the header changed."""
    raw = drop_file(paths, day).read_bytes()
    lines = raw.splitlines()
    if not lines or lines[0] != EXPECTED_HEADER:
        raise ValueError(f"Unexpected header in {drop_file(paths, day)}: the feed layout has changed.")
    return {"rows": sum(1 for line in lines[1:] if line.strip()), "fingerprint": hashlib.md5(raw).hexdigest()}


def split_source(paths):
    """Write the drop files. A date whose content is unchanged is left untouched."""
    build = paths.landing.parent / "_landing_build"
    shutil.rmtree(build, ignore_errors=True)
    build.mkdir(parents=True)

    source_rows, seen, out, current = {}, set(), None, None
    try:
        for name in config.SOURCE_FILES:
            count = 0
            with open(config.SOURCE_DIR / name, "rb") as src:
                header = src.readline().rstrip(b"\r\n")
                if header != EXPECTED_HEADER:
                    raise ValueError(f"Unexpected header in {name}")
                for line in src:
                    if not line.strip():
                        continue
                    # Row number, then the timestamp: 0,2019-01-01 00:00:18,...
                    start = line.index(b",") + 1
                    day = line[start:start + 10].decode()
                    if day != current:
                        if out:
                            out.close()
                        # Append mode: the train/test cut falls in the middle of a day.
                        out = open(build / f"{day}.csv", "ab")
                        if day not in seen:
                            out.write(EXPECTED_HEADER + b"\n")
                            seen.add(day)
                        current = day
                    out.write(line.rstrip(b"\r\n") + b"\n")
                    count += 1
            source_rows[name] = count
    finally:
        if out:
            out.close()

    changed = 0
    for day in sorted(seen):
        new, target = build / f"{day}.csv", drop_file(paths, day)
        if target.exists() and target.read_bytes() == new.read_bytes():
            continue
        target.parent.mkdir(parents=True, exist_ok=True)
        os.replace(new, target)
        changed += 1
    shutil.rmtree(build, ignore_errors=True)
    return source_rows, changed


def calendar_gaps(days):
    first, last = date.fromisoformat(days[0]), date.fromisoformat(days[-1])
    calendar = [(first + timedelta(n)).isoformat() for n in range((last - first).days + 1)]
    return [d for d in calendar if d not in set(days)]


def main():
    argparse.ArgumentParser(description="Split the source CSVs into daily drop files.").parse_args()
    paths = config.Paths()
    began = time.perf_counter()
    source_rows, changed = split_source(paths)
    days = list_drops(paths)
    counts = {d: scan_drop(paths, d)["rows"] for d in days}
    total, landed = sum(source_rows.values()), sum(counts.values())
    if total != landed:
        raise RuntimeError(f"Landing lost rows: source has {total:,}, drop files have {landed:,}")

    size = sum(drop_file(paths, d).stat().st_size for d in days)
    low, high = min(counts, key=counts.get), max(counts, key=counts.get)
    config.save_result("landing_summary", "Landing: source files split into daily drops", ["Measure", "Value"], [
        *[[f"Rows in {n}", f"{r:,}"] for n, r in source_rows.items()],
        ["Rows in drop files", f"{landed:,}"],
        ["Rows lost", f"{total - landed:,}"],
        ["Daily drops", f"{len(days):,}"],
        ["First drop", days[0]],
        ["Last drop", days[-1]],
        ["Calendar days with no drop", ", ".join(calendar_gaps(days)) or "none"],
        ["Smallest day", f"{counts[low]:,} rows ({low})"],
        ["Largest day", f"{counts[high]:,} rows ({high})"],
        ["Total size", f"{size / 1024 ** 2:,.1f} MB"],
    ])
    print(f"Drop files written or changed: {changed:,} in {time.perf_counter() - began:.1f}s")


if __name__ == "__main__":
    main()
