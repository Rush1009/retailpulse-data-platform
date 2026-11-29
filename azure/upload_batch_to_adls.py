"""Upload a generated RetailPulse batch to an ADLS Gen2 filesystem."""

from __future__ import annotations

import argparse
from datetime import date
from pathlib import Path

from azure.core.exceptions import ResourceExistsError
from azure.identity import DefaultAzureCredential
from azure.storage.filedatalake import DataLakeServiceClient


def _ensure_directory(file_system, directory_path: str) -> None:
    current: list[str] = []
    for part in directory_path.strip("/").split("/"):
        if not part:
            continue
        current.append(part)
        try:
            file_system.get_directory_client("/".join(current)).create_directory()
        except ResourceExistsError:
            pass


def upload_batch(
    storage_account: str,
    file_system_name: str,
    raw_root: Path,
    business_date: str,
    prefix: str = "retailpulse/raw",
) -> list[str]:
    date.fromisoformat(business_date)
    batch_dir = raw_root / f"business_date={business_date}"
    files = sorted(batch_dir.glob("*.jsonl"))
    if not files:
        raise FileNotFoundError(f"No generated JSONL files found in {batch_dir}")

    account_url = f"https://{storage_account}.dfs.core.windows.net"
    service = DataLakeServiceClient(account_url=account_url, credential=DefaultAzureCredential())
    file_system = service.get_file_system_client(file_system_name)
    try:
        file_system.create_file_system()
    except ResourceExistsError:
        pass

    batch_path = "/".join(
        part.strip("/") for part in (prefix, f"business_date={business_date}") if part.strip("/")
    )
    _ensure_directory(file_system, batch_path)
    uploaded: list[str] = []
    for local_path in files:
        remote_path = f"{batch_path}/{local_path.name}"
        file_client = file_system.get_file_client(remote_path)
        with local_path.open("rb") as stream:
            file_client.upload_data(stream, overwrite=True)
        uploaded.append(f"{account_url}/{file_system_name}/{remote_path}")
    service.close()
    return uploaded


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--storage-account", required=True)
    parser.add_argument("--file-system", default="landing")
    parser.add_argument("--raw-root", type=Path, default=Path("data/raw"))
    parser.add_argument("--business-date", default=date.today().isoformat())
    parser.add_argument("--prefix", default="retailpulse/raw")
    args = parser.parse_args()

    for path in upload_batch(
        storage_account=args.storage_account,
        file_system_name=args.file_system,
        raw_root=args.raw_root,
        business_date=args.business_date,
        prefix=args.prefix,
    ):
        print(f"Uploaded: {path}")


if __name__ == "__main__":
    main()
