#!/usr/bin/env python3
"""Find a LoTSS-DR3 field and download its images.tar from the SURF repository."""

import casacore.tables as ct
import json
import shutil
import sys
import tarfile
import time
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import urlopen


def get_field_id(ms: str | Path) -> str:
    path = Path(ms)
    if not path.exists():
        raise FileExistsError("MeasurementSet does not exist.")

    with ct.table(f"{path}::OBSERVATION", ack=False) as observation:
        field_id = observation.getcell("LOFAR_TARGET", 0)

    if isinstance(field_id, bytes):
        return field_id.decode().strip()
    else:
        return str(field_id).strip()


class LoTSSSDRDownloader:
    def __init__(self, output_dir: Path = Path.cwd()):
        self.API_URL = "https://repository.surf.nl/api/records"
        self.output_dir = output_dir

    def find_record(self, field_id: str) -> dict:
        url = f"{self.API_URL}?{urlencode({'q': field_id, 'size': 25})}"
        while url:
            with urlopen(url, timeout=60) as response:
                results = json.load(response)
            for record in results["hits"]["hits"]:
                target = record.get("custom_fields", {}).get("collection:metadata", {}).get("id")
                if target == field_id:
                    with urlopen(record["links"]["self"], timeout=60) as response:
                        self.record = json.load(response)
                        return self.record
            url = results.get("links", {}).get("next")
        raise LookupError(f"No LoTSS-DR3 record found for field {field_id!r}")

    def download_products(self, products: list[str] = ["images.tar", "misc.tar", "uv_misc.tar"]):
        for dl_product in products:
            product = self.output_dir / dl_product
            if product.exists():
                print(f"Output already exists: {product}")

            try:
                content_url = self.record["files"]["entries"][dl_product]["links"]["content"]
            except KeyError as error:
                # TODO: if uv_misc.tar is missing (DR2 field), check for uv.tar first.
                raise LookupError(f"Record {self.record['id']} has no {dl_product} file") from error

            deadline = None
            while True:
                if deadline is not None and time.monotonic() >= deadline:
                    raise TimeoutError("images.tar did not become available within five days")

                with urlopen(content_url, timeout=60) as response:
                    if response.status == 202:
                        message = json.load(response).get("message", "File retrieval has been requested.")
                        if deadline is None:
                            deadline = time.monotonic() + 5 * 24 * 60 * 60
                            print(f"{message} Waiting up to five days.", file=sys.stderr, flush=True)
                        retry_after = min(
                            int(response.headers.get("Retry-After", 60)), int(deadline - time.monotonic())
                        )
                    else:
                        with product.open("xb") as archive:
                            shutil.copyfileobj(response, archive, length=1024 * 1024)
                        break

                time.sleep(max(0, retry_after))

            print(f"Downloaded {product}")

    def extract_products(self):
        tars = self.output_dir.glob("*.tar")
        for tar in tars:
            print(f"Extracting {tar}")
            with tarfile.open(tar, "r") as t:
                t.extractall(self.output_dir, filter="data")
