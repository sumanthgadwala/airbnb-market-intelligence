"""
cleanup_lake.py - OPTIONAL, run once: removes the old silver/, gold/ and quarantine/ folders from Azure.

Since the change of design, only Bronze (and logs) live in Azure Data Lake; Silver, quarantine and Gold
live in the DuckDB database warehouse/airbnb_warehouse.duckdb. The old copies in Azure are no longer used.
Bronze and logs are NOT touched. Deleting cannot be undone (they can be rebuilt from Bronze if ever needed).

Run it from the project folder:
    python -m cloud.cleanup_lake
"""
from cloud import azure_storage as az

OLD_FOLDERS = ["silver", "gold", "quarantine"]


def main():
    container = az.get_container()
    present = [f for f in OLD_FOLDERS if container.get_directory_client(f).exists()]
    if not present:
        print("Nothing to delete: silver/, gold/ and quarantine/ are already gone. Bronze and logs stay.")
        return
    print("These folders will be PERMANENTLY deleted from Azure (Bronze and logs stay):")
    for folder in present:
        files = [p.name for p in container.get_paths(path=folder, recursive=True) if not p.is_directory]
        print(f"  {folder}/  ({len(files)} files)")
    if input("Type DELETE to confirm: ").strip() != "DELETE":
        print("Cancelled: nothing was deleted.")
        return
    for folder in present:
        container.get_directory_client(folder).delete_directory()
        print(f"  deleted {folder}/")
    print("Done. Folders left in Azure:", sorted({p.name.split('/')[0] for p in container.get_paths(recursive=False)}))


if __name__ == "__main__":
    main()
