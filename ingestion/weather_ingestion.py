"""
weather_ingestion.py - an API call: daily historical weather for Berlin from Open-Meteo -> Bronze.

Inside Airbnb has no API (its data are files to download). This second source is a real REST API:
the Open-Meteo historical weather API (free, no API key, for non-commercial use).

It:
  1. calls the API with Requests (GET, JSON answer), with up to 3 tries if the network fails
  2. saves the answer EXACTLY as received (JSON) on your laptop
  3. uploads it unchanged to Azure:  bronze/open_meteo/<snapshot date>/berlin_daily_weather.json
  4. checks that the file in Azure has exactly the same size
  5. writes an ingestion log (source, URL, extraction time, days, size, fingerprint) to logs/ (laptop and Azure)

Run it from the project folder:
    python -m ingestion.weather_ingestion
"""
import hashlib
import json
import time
from datetime import date, datetime, timedelta, timezone

import pandas as pd
import requests

from cloud import azure_storage as az
from config import settings

API_URL = "https://archive-api.open-meteo.com/v1/archive"
BERLIN_LATITUDE, BERLIN_LONGITUDE = 52.52, 13.405          # Berlin city centre
START_DATE = "2016-01-01"                                   # ten full years before the snapshot, plus 2026
END_DATE = (date.fromisoformat(settings.SNAPSHOT_DATE) - timedelta(days=1)).isoformat()  # day before the snapshot
DAILY_VARIABLES = ["temperature_2m_mean", "temperature_2m_max", "temperature_2m_min",
                   "precipitation_sum", "sunshine_duration"]

FILE_NAME = "berlin_daily_weather.json"
LOCAL_DIR = settings.OUTPUT_DIR / "bronze_download" / "open_meteo" / settings.SNAPSHOT_DATE
LAKE_PATH = f"bronze/open_meteo/{settings.SNAPSHOT_DATE}/{FILE_NAME}"
LOG_FILE = settings.LOG_DIR / f"ingestion_log_open_meteo_{settings.SNAPSHOT_DATE}.csv"


def call_api(params, tries=3):
    """GET request to the API. Network errors, 429 (too many requests) and 5xx errors are tried again."""
    for attempt in range(1, tries + 1):
        try:
            response = requests.get(API_URL, params=params, timeout=60)
        except requests.RequestException as error:
            problem = f"network error: {error}"
        else:
            if response.status_code == 200:
                return response
            if response.status_code != 429 and response.status_code < 500:
                # 400 = a wrong parameter; Open-Meteo explains it in the field "reason"
                try:
                    reason = response.json().get("reason")
                except ValueError:
                    reason = response.text[:300]
                raise SystemExit(f"The API refused the request ({response.status_code}): {reason}\n"
                                 f"URL used: {response.url}")
            problem = f"status code {response.status_code}"
        if attempt < tries:
            wait = 5 * attempt
            print(f"  try {attempt} failed ({problem}), trying again in {wait} s ...")
            time.sleep(wait)
    raise SystemExit(f"The API call failed {tries} times ({problem}). Check your internet and run again.")


def main():
    params = {
        "latitude": BERLIN_LATITUDE,
        "longitude": BERLIN_LONGITUDE,
        "start_date": START_DATE,
        "end_date": END_DATE,
        "daily": ",".join(DAILY_VARIABLES),
        "timezone": "Europe/Berlin",
    }

    # 1. the API call
    print(f"Calling the Open-Meteo API for Berlin, {START_DATE} to {END_DATE} ...")
    response = call_api(params)
    extracted_at = datetime.now(timezone.utc)
    print(f"  status code: {response.status_code}  (200 = OK)")
    try:
        data = response.json()
        days = len(data["daily"]["time"])
    except (ValueError, KeyError, TypeError):
        raise SystemExit("The API answered, but not with the expected JSON (no daily.time list).")
    print(f"  received {days:,} days of weather")

    # 2. save the answer exactly as received
    LOCAL_DIR.mkdir(parents=True, exist_ok=True)
    local_file = LOCAL_DIR / FILE_NAME
    local_file.write_bytes(response.content)
    size = local_file.stat().st_size

    # 3. upload unchanged to Bronze, 4. check the size
    print("Connecting to Azure ...")
    container = az.get_container()
    print(f"  uploading to {LAKE_PATH} ...")
    az.upload_file(container, local_file, LAKE_PATH)
    upload_ok = az.lake_file_size(container, LAKE_PATH) == size
    print(f"  size in Azure matches: {upload_ok}")

    # 5. ingestion log, on the laptop and in Azure
    log = pd.DataFrame([{
        "source": "Open-Meteo historical weather API",
        "city": settings.CITY,
        "snapshot_date": settings.SNAPSHOT_DATE,
        "file": FILE_NAME,
        "url": response.url,
        "extracted_at_utc": extracted_at.isoformat(timespec="seconds"),
        "first_day": START_DATE,
        "last_day": END_DATE,
        "records_downloaded": days,
        "records_in_bronze": days if upload_ok else None,
        "bytes": size,
        "sha256": hashlib.sha256(response.content).hexdigest(),
        "bronze_path": LAKE_PATH,
        "upload_ok": upload_ok,
    }])
    log.to_csv(LOG_FILE, index=False)
    az.upload_file(container, LOG_FILE, f"logs/{LOG_FILE.name}")
    print(f"  log saved: logs/{LOG_FILE.name} (laptop and Azure)")

    print("\nFirst 3 days of the answer, as received:")
    print(json.dumps({k: v[:3] for k, v in data["daily"].items()}, indent=2))
    print("\nWEATHER API DATA IS IN BRONZE" if upload_ok else "\nPROBLEM: the upload did not match")


if __name__ == "__main__":
    main()
