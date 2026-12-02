#!/usr/bin/python3
import argparse
from collections import Counter
from datetime import date, datetime, timedelta, timezone
import os
from pathlib import Path


def run_cleanup(dry_run):
    cutoff = datetime.now(timezone.utc).date() - timedelta(days=1)
    counts = Counter()
    sizes = Counter()
    for base in (Path("data/research"), Path("state/research/sampling")):
        if not base.is_dir() or base.is_symlink():
            raise RuntimeError(f"Expected a local directory: {base}")
        for directory, _, files in os.walk(base):
            folder = Path(directory)
            if folder != base and folder.name not in {"markets", "orderbooks"}:
                continue
            if folder == Path("data/research"):
                continue
            for name in files:
                if not name.endswith(".jsonl"):
                    continue
                try:
                    day = date.fromisoformat(name[:-6])
                except ValueError:
                    continue
                if name != f"{day.isoformat()}.jsonl" or day >= cutoff:
                    continue
                path = folder / name
                if path.is_symlink() or not path.is_file():
                    continue
                size = path.stat().st_size
                if not dry_run:
                    path.unlink()
                counts[day] += 1
                sizes[day] += size
    action = "Would delete" if dry_run else "Deleted"
    for day in sorted(counts):
        print(f"{action} {day}: {counts[day]} files, {sizes[day] / 2**30:.2f} GiB")
    print(f"{action} {sum(counts.values())} files dated before {cutoff} UTC")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Keep today and yesterday's UTC collector data")
    parser.add_argument("--dry-run", action="store_true")
    run_cleanup(parser.parse_args().dry_run)
