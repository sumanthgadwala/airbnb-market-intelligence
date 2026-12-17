"""
azure_storage.py - talks to Azure Data Lake Storage Gen2.

It can:
  - connect to your storage account and open the container
  - create the Bronze / Silver / Gold / quarantine / logs folders
  - upload a file from your laptop to the Data Lake
  - download a file from the Data Lake to your laptop
  - list the files in a folder

Run this file on its own to test your Azure connection:
    python -m cloud.azure_storage
"""
from datetime import datetime, timezone
from pathlib import Path

from azure.storage.filedatalake import DataLakeServiceClient

from config import settings


def get_container():
    """Connect to Azure and return the Data Lake container (it is created if it does not exist yet)."""
    if not settings.AZURE_STORAGE_CONNECTION_STRING:
        raise RuntimeError(
            "AZURE_STORAGE_CONNECTION_STRING is missing.\n"
            "Make a copy of .env.example, name it .env, and paste your connection string into it."
        )
    # Longer waiting times than the defaults (20 s / 60 s), so slow home internet does not cause timeouts
    service = DataLakeServiceClient.from_connection_string(
        settings.AZURE_STORAGE_CONNECTION_STRING, connection_timeout=120, read_timeout=300
    )
    container = service.get_file_system_client(settings.CONTAINER_NAME)
    if not container.exists():
        container.create_file_system()
        print(f"Created container: {settings.CONTAINER_NAME}")
    return container


def create_folders(container):
    """Create every folder from settings.LAKE_FOLDERS (folders that already exist are left alone)."""
    for folder in settings.LAKE_FOLDERS:
        directory = container.get_directory_client(folder)
        if not directory.exists():
            directory.create_directory()
            print(f"  created folder: {folder}/")
        else:
            print(f"  folder exists:  {folder}/")


def upload_file(container, local_path, lake_path):
    """Copy one file from your laptop (local_path) to the Data Lake (lake_path). Replaces an older copy.

    Big files are sent in small 4 MB pieces (the default is one 100 MB piece, which times out on slow
    internet). If one piece fails, the SDK retries only that piece. Progress is shown in percent.
    """
    def show_progress(done, total):
        if total:
            print(f"\r    upload progress: {done / total:6.1%}", end="", flush=True)

    file_client = container.get_file_client(lake_path)
    with open(local_path, "rb") as f:
        file_client.upload_data(f, overwrite=True, chunk_size=4 * 1024 * 1024, max_concurrency=2,
                                progress_hook=show_progress)
    print()  # end the progress line


def lake_file_size(container, lake_path):
    """Size in bytes of a file in the Data Lake, or None if the file is not there."""
    file_client = container.get_file_client(lake_path)
    if not file_client.exists():
        return None
    return file_client.get_file_properties().size


def download_file(container, lake_path, local_path):
    """Copy one file from the Data Lake (lake_path) to your laptop (local_path)."""
    local_path = Path(local_path)
    local_path.parent.mkdir(parents=True, exist_ok=True)
    file_client = container.get_file_client(lake_path)
    with open(local_path, "wb") as f:
        file_client.download_file(max_concurrency=2).readinto(f)


def download_if_changed(container, lake_path, local_path):
    """Download a Data Lake file, unless an identical-size copy is already on the laptop."""
    lake_size = lake_file_size(container, lake_path)
    if lake_size is None:
        raise SystemExit(f"{lake_path} is not in the Data Lake. Run the previous phase first.")
    local_path = Path(local_path)
    if local_path.exists() and local_path.stat().st_size == lake_size:
        print(f"  using cached copy of {lake_path}")
    else:
        print(f"  downloading {lake_path} from Azure ...")
        download_file(container, lake_path, local_path)
    return local_path


def list_files(container, folder):
    """Return the names of all files and folders inside one Data Lake folder."""
    return [p.name for p in container.get_paths(path=folder, recursive=True)]


# ---------- Connection test (Phase 1) ----------
if __name__ == "__main__":
    print("1. Connecting to Azure ...")
    container = get_container()
    print(f"   Connected. Container: {settings.CONTAINER_NAME}")

    print("2. Creating the Data Lake folders ...")
    create_folders(container)

    print("3. Uploading a small test file ...")
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    test_file = settings.LOG_DIR / "connection_test.txt"
    test_file.write_text(f"Azure connection test at {now}\n", encoding="utf-8")
    upload_file(container, test_file, "logs/connection_test.txt")
    print("   Uploaded: logs/connection_test.txt")

    print("4. Downloading it again and comparing ...")
    copy = settings.OUTPUT_DIR / "connection_test_downloaded.txt"
    download_file(container, "logs/connection_test.txt", copy)
    same = copy.read_text(encoding="utf-8") == test_file.read_text(encoding="utf-8")
    print(f"   Downloaded file is identical: {same}")

    print("5. Files in logs/:", list_files(container, "logs"))
    print()
    print("AZURE CONNECTION TEST PASSED" if same else "TEST FAILED: the downloaded file is different")
