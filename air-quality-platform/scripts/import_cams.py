import argparse
import hashlib
import json
import re
from datetime import date
from pathlib import Path

from aq.core import now
from aq.infra import put_bytes, put_envelope, log


INBOX = Path("/data/cams_inbox")

ALLOWED_EXTENSIONS = {
    ".grib",
    ".grb",
    ".grib2",
    ".grb2",
}

DEFAULT_REQUEST_ID = "3a2f204c-1fc8-436c-b865-c7b7185b69a1"


def sha256_file(path):
    h = hashlib.sha256()

    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)

    return h.hexdigest()


def main():
    parser = argparse.ArgumentParser(
        description="Import CAMS EAC4 GRIB files into MinIO Bronze"
    )

    parser.add_argument(
        "--request-id",
        default=DEFAULT_REQUEST_ID,
    )

    parser.add_argument(
        "--start-date",
        default="2023-09-25",
    )

    parser.add_argument(
        "--end-date",
        default="2023-09-30",
    )

    args = parser.parse_args()

    start = date.fromisoformat(args.start_date)
    end = date.fromisoformat(args.end_date)

    if end < start:
        raise ValueError("End date cannot be earlier than start date")

    if not re.fullmatch(r"[a-zA-Z0-9-]{1,80}", args.request_id):
        raise ValueError("Invalid request ID")

    if not INBOX.exists():
        raise FileNotFoundError(f"Inbox not found: {INBOX}")

    files = sorted(
        p for p in INBOX.iterdir()
        if p.is_file()
        and p.suffix.lower() in ALLOWED_EXTENSIONS
    )

    if not files:
        print("No CAMS GRIB files found in inbox.")
        return

    imported = 0
    total_bytes = 0

    for path in files:

        size = path.stat().st_size

        if size == 0:
            raise ValueError(f"Empty file detected: {path.name}")

        checksum = sha256_file(path)

        safe_name = re.sub(
            r"[^a-zA-Z0-9._-]",
            "_",
            path.name,
        )

        raw_key = (
            f"cams_eac4/raw/{args.request_id}/"
            f"{checksum[:16]}_{safe_name}"
        )

        data = path.read_bytes()

        if hashlib.sha256(data).hexdigest() != checksum:
            raise ValueError(f"File changed while reading: {path.name}")

        put_bytes(
            "bronze",
            raw_key,
            data,
            "application/octet-stream",
        )

        envelope_key = put_envelope({
            "source": "cams_eac4",
            "dataset": "CAMS_GLOBAL_REANALYSIS_EAC4",
            "dataset_kind": "historical_model",
            "request_id": args.request_id,
            "reference_location_id": "1621200",
            "retrieved_at_utc": now(),
            "raw_key": raw_key,
            "file_name": path.name,
            "file_size_bytes": size,
            "sha256": checksum,
            "variables": ["PM2.5", "PM10"],
            "requested_period": {
                "start_date": str(start),
                "end_date": str(end),
            },
            "time_frequency": "3-hourly",
            "format": "GRIB",
            "geographical_area": {
                "north": 30.4,
                "south": 29.7,
                "west": 30.9,
                "east": 31.7,
            },
        })

        imported += 1
        total_bytes += size

        print(json.dumps({
            "file": path.name,
            "raw_key": raw_key,
            "envelope_key": envelope_key,
            "size_bytes": size,
            "sha256": checksum,
            "status": "imported",
        }, ensure_ascii=False))

    log(
        "cams_import_complete",
        request_id=args.request_id,
        files_imported=imported,
        total_bytes=total_bytes,
    )

    print("CAMS import completed.")
    print("Files imported:", imported)
    print("Total bytes:", total_bytes)


if __name__ == "__main__":
    main()