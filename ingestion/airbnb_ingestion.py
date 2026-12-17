"""
airbnb_ingestion.py - Phase 2: get the Inside Airbnb Berlin files and store them, unchanged, in Bronze.

For each file it:
  1. downloads it from Inside Airbnb with Requests (kept on your laptop in output/bronze_download/...)
  2. counts its records and makes a fingerprint (SHA-256), so we can prove the file was not changed
  3. uploads it unchanged to Azure:  bronze/inside_airbnb/<snapshot date>/<file name>
  4. checks that the file in Azure has exactly the same size
Then it writes an ingestion log (source, file, extraction time, records, size, fingerprint)
to logs/ on your laptop and to logs/ in Azure.

Run it from the project folder:
    python -m ingestion.airbnb_ingestion
"""
import hashlib
import json
from datetime import datetime, timezone

import pandas as pd
import requests

from cloud import azure_storage as az
from config import settings

# file name  ->  where it lives on the Inside Airbnb server (after the snapshot folder)
FILES = {
    "listings.csv.gz": "data/listings.csv.gz",
    "calendar.csv.gz": "data/calendar.csv.gz",
    "reviews.csv.gz": "data/reviews.csv.gz",
    "neighbourhoods.geojson": "visualisations/neighbourhoods.geojson",
}

LOCAL_DIR = settings.OUTPUT_DIR / "bronze_download" / "inside_airbnb" / settings.SNAPSHOT_DATE
LAKE_DIR = f"bronze/inside_airbnb/{settings.SNAPSHOT_DATE}"


def download(url, target):
    """Download one file in 1 MB pieces, so even big files do not fill the memory."""
    with requests.get(url, stream=True, timeout=120) as response:
        response.raise_for_status()  # stops here if the server answers with an error (e.g. 404)
        with open(target, "wb") as f:
            for piece in response.iter_content(chunk_size=1024 * 1024):
                f.write(piece)


def fingerprint(path):
    """SHA-256 fingerprint: changes completely if even one byte of the file changes."""
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for piece in iter(lambda: f.read(1024 * 1024), b""):
            h.update(piece)
    return h.hexdigest()


def count_records(path):
    """Number of records: rows for CSV files, map shapes for the GeoJSON file."""
    if path.suffix == ".geojson":
        return len(json.loads(path.read_text(encoding="utf-8"))["features"])
    # reading only the first column is fast and still counts every row correctly
    return len(pd.read_csv(path, usecols=[0]))


def main():
    LOCAL_DIR.mkdir(parents=True, exist_ok=True)
    print("Connecting to Azure ...")
    container = az.get_container()

    log_rows = []
    for name, remote_path in FILES.items():
        url = f"{settings.INSIDE_AIRBNB_BASE_URL}/{remote_path}"
        target = LOCAL_DIR / name
        print(f"\n{name}")

        # 1. download (skipped if we already have a complete copy from an earlier run)
        if target.exists() and target.stat().st_size > 0:
            print("  already on your laptop, using that copy")
        else:
            print(f"  downloading from {url}")
            try:
                download(url, target)
            except requests.RequestException as error:
                target.unlink(missing_ok=True)  # remove a half-downloaded file
                raise SystemExit(
                    f"\nCould not download {name}: {error}\n"
                    f"Download it by hand from https://insideairbnb.com/get-the-data/ (Berlin, {settings.SNAPSHOT_DATE}),\n"
                    f"put it in this folder:\n  {LOCAL_DIR}\nand run this script again."
                )
        extracted_at = datetime.fromtimestamp(target.stat().st_mtime, timezone.utc)

        # 2. count records and make the fingerprint
        records = count_records(target)
        sha = fingerprint(target)
        size = target.stat().st_size
        print(f"  {records:,} records, {size / 1_000_000:.1f} MB")

        # 3. upload unchanged to Bronze (skipped if an identical-size copy is already there from an earlier run)
        lake_path = f"{LAKE_DIR}/{name}"
        if az.lake_file_size(container, lake_path) == size:
            print(f"  already in Bronze: {lake_path}")
        else:
            print(f"  uploading to {lake_path} ...")
            az.upload_file(container, target, lake_path)

        # 4. check: the copy in Azure must have exactly the same size
        same_size = az.lake_file_size(container, lake_path) == size
        print(f"  size in Azure matches: {same_size}")

        log_rows.append({
            "source": "Inside Airbnb",
            "city": settings.CITY,
            "snapshot_date": settings.SNAPSHOT_DATE,
            "file": name,
            "url": url,
            "extracted_at_utc": extracted_at.isoformat(timespec="seconds"),
            "records_downloaded": records,
            "records_in_bronze": records if same_size else None,
            "bytes": size,
            "sha256": sha,
            "bronze_path": lake_path,
            "upload_ok": same_size,
        })

    # Ingestion log: on the laptop and in Azure
    log = pd.DataFrame(log_rows)
    log_file = settings.LOG_DIR / f"ingestion_log_{settings.SNAPSHOT_DATE}.csv"
    log.to_csv(log_file, index=False)
    az.upload_file(container, log_file, f"logs/{log_file.name}")

    print("\n================ INGESTION SUMMARY ================")
    print(log[["file", "records_downloaded", "records_in_bronze", "upload_ok"]].to_string(index=False))
    print(f"\nLog saved: logs/{log_file.name} (laptop and Azure)")
    print("Files in Bronze:")
    for path in az.list_files(container, LAKE_DIR):
        print("  ", path)
    print("\nPHASE 2 DONE: BRONZE IS READY" if log["upload_ok"].all() else "\nPROBLEM: some uploads did not match")


if __name__ == "__main__":
    main()
