"""Download the pinned January 2024 TLC reference files safely."""

from __future__ import annotations

import argparse
import hashlib
import os
import re
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = ROOT / "data" / "raw"
DATA_DOC = ROOT / "docs" / "DATA.md"
TIME_LIMIT_SECONDS = 600
FILES = {
    "yellow_tripdata_2024-01.parquet": "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet",
    "taxi_zone_lookup.csv": "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv",
}


def expected_hashes() -> dict[str, str]:
    text = DATA_DOC.read_text(encoding="utf-8")
    hashes: dict[str, str] = {}
    for line in text.splitlines():
        cells = [cell.strip() for cell in line.strip().strip("|").split("|")]
        if len(cells) >= 4:
            name = re.fullmatch(r"`([^`]+)`", cells[0])
            digest = re.fullmatch(r"`([0-9a-fA-F]{64})`", cells[3])
            if name and digest:
                hashes[name.group(1)] = digest.group(1).lower()
    return hashes


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def check() -> bool:
    hashes = expected_hashes()
    failed = False
    for name in FILES:
        path = DATA_DIR / name
        wanted = hashes.get(name)
        observed = sha256(path) if path.is_file() else None
        matches = wanted is not None and observed == wanted
        print(f"{'OK' if matches else 'FAIL'} {name}: expected={wanted or 'missing from docs/DATA.md'} observed={observed or 'file missing'}")
        failed |= not matches
    return not failed


def download_one(name: str, url: str, deadline: float) -> None:
    final_path = DATA_DIR / name
    part_path = DATA_DIR / f".{name}.part"
    wanted = expected_hashes().get(name)
    if final_path.is_file() and wanted and sha256(final_path) == wanted:
        print(f"Already verified; keeping {name}")
        return

    offset = part_path.stat().st_size if part_path.exists() else 0
    headers = {"User-Agent": "taxi-lakehouse-platform-data-fetch/1.0"}
    if offset:
        headers["Range"] = f"bytes={offset}-"
    request = urllib.request.Request(url, headers=headers)
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("10-minute total download deadline exceeded")
    try:
        response = urllib.request.urlopen(request, timeout=min(30, remaining))
    except urllib.error.HTTPError as exc:
        raise RuntimeError(f"download failed for {name}: HTTP {exc.code}") from exc
    with response:
        status = getattr(response, "status", response.getcode())
        append = offset > 0 and status == 206 and response.headers.get("Content-Range", "").startswith(f"bytes {offset}-")
        if not append:
            offset = 0
        total_header = response.headers.get("Content-Length")
        total = (offset + int(total_header)) if total_header and total_header.isdigit() else None
        mode = "ab" if append else "wb"
        written = offset
        last_report = 0.0
        with part_path.open(mode) as out:
            while True:
                if time.monotonic() >= deadline:
                    raise TimeoutError("10-minute total download deadline exceeded")
                block = response.read(1024 * 1024)
                if not block:
                    break
                out.write(block)
                written += len(block)
                now = time.monotonic()
                if now - last_report >= 0.5:
                    suffix = f"/{total:,} bytes" if total else " bytes"
                    print(f"\r{name}: {written:,}{suffix}", end="", flush=True)
                    last_report = now
        print(f"\r{name}: {written:,} bytes downloaded")

    observed_hash = sha256(part_path)
    if wanted and observed_hash != wanted.lower():
        part_path.unlink(missing_ok=True)
        raise ValueError(f"SHA-256 mismatch for {name}: expected {wanted}, observed {observed_hash}; final file was not replaced")
    os.replace(part_path, final_path)
    print(f"Installed {name}; sha256={observed_hash}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="verify existing local files against docs/DATA.md")
    args = parser.parse_args(argv)
    if args.check:
        return 0 if check() else 1
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    deadline = time.monotonic() + TIME_LIMIT_SECONDS
    for name, url in FILES.items():
        download_one(name, url, deadline)
    return 0 if check() else 1


if __name__ == "__main__":
    raise SystemExit(main())
