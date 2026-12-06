"""Download complete, year-specific ZIP archives from USAspending."""
import argparse
import hashlib
import json
import shutil
import sys
import time
from pathlib import Path
from urllib.request import Request, urlopen
from zipfile import BadZipFile, ZipFile

from .config import RAW, SNAPSHOT, YEARS


def archive_url(year, snapshot=SNAPSHOT):
    name = f"FY{year}_All_Contracts_Full_{snapshot}.zip"
    return f"https://files.usaspending.gov/award_data_archive/{name}"


def csv_members(archive):
    return [
        item for item in archive.infolist()
        if not item.is_dir() and item.filename.lower().endswith(".csv")
        and "data_dictionary" not in item.filename.lower()
    ]


def inspect_archive(path):
    with ZipFile(path) as archive:
        members = csv_members(archive)
        if not members:
            raise ValueError(f"{path.name}: в ZIP нет CSV")
    with path.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    return {
        "zip_bytes": path.stat().st_size,
        "csv_members": [{"file": item.filename, "bytes": item.file_size} for item in members],
        "sha256": digest,
    }


def download(url, output):
    partial = output.with_suffix(".zip.part")
    for attempt in range(3):
        try:
            request = Request(url, headers={"Accept-Encoding": "identity"})
            with urlopen(request, timeout=60) as response, partial.open("wb") as stream:
                expected = response.headers.get("Content-Length")
                if response.read(4) != b"PK\x03\x04":
                    raise ValueError(f"{url}: получен ответ без сигнатуры ZIP")
                stream.write(b"PK\x03\x04")
                shutil.copyfileobj(response, stream, length=1024 * 1024)
            if expected and partial.stat().st_size != int(expected):
                raise OSError("Размер скачанного файла не соответствует Content-Length")
            info = inspect_archive(partial)
            partial.replace(output)
            return info
        except (OSError, ValueError, BadZipFile) as error:
            partial.unlink(missing_ok=True)
            if attempt == 2:
                raise
            print(f"{output.name}: {error}. Повтор загрузки.", file=sys.stderr, flush=True)
            time.sleep(2 ** attempt)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw", type=Path, default=RAW)
    parser.add_argument("--years", nargs="+", type=int, choices=YEARS, default=YEARS)
    parser.add_argument("--manifest", type=Path)
    parser.add_argument("--inspect-only", action="store_true")
    args = parser.parse_args()
    args.raw.mkdir(parents=True, exist_ok=True)
    records = []
    for year in sorted(set(args.years)):
        url = archive_url(year)
        path = args.raw / url.rsplit("/", 1)[-1]
        print(f"FY {year}: {url}", flush=True)
        if path.exists() or args.inspect_only:
            info = inspect_archive(path)
        else:
            info = download(url, path)
        records.append({"fy": year, "url": url, "file": path.name, **info})
        print(json.dumps(records[-1], ensure_ascii=False), flush=True)
    if args.manifest:
        args.manifest.parent.mkdir(parents=True, exist_ok=True)
        args.manifest.write_text(json.dumps(records, ensure_ascii=False, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
