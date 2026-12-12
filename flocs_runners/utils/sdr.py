#!/usr/bin/env python3
"""Find a LoTSS-DR3 field and download its images.tar from the SURF repository."""

import casacore.tables as ct
import json
import pickle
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
        # Returns a list, but there should usually only be one target.
        field_id = observation.getcell("LOFAR_TARGET", 0)[0]
        if len(field_id) > 1:
            raise NotImplementedError("Multiple targets encountered in OBSERVATION::LOFAR_TARGET")
        else:
            field_id = field_id[0]

    if isinstance(field_id, bytes):
        return field_id.decode().strip()
    else:
        return str(field_id).strip()


class DDFLiteValidationError(Exception):
    pass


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
                continue

            try:
                content_url = self.record["files"]["entries"][dl_product]["links"]["content"]
            except KeyError as error:
                if dl_product == "uv_misc.tar":
                    print("Could not find uv_misc.tar. This may be a DR2 field; trying uv.tar")
                    dl_product = "uv.tar"
                    try:
                        content_url = self.record["files"]["entries"][dl_product]["links"]["content"]
                    except KeyError:
                        raise LookupError(f"Record {self.record['id']} has no {dl_product} file") from error
                else:
                    raise LookupError(f"Record {self.record['id']} has no {dl_product} file") from error

            deadline = None
            while True:
                if deadline is not None and time.monotonic() >= deadline:
                    raise TimeoutError(f"{dl_product} did not become available within five days")

                with urlopen(content_url, timeout=None) as response:
                    if response.status == 202:
                        message = json.load(response).get("message", "File retrieval has been requested.")
                        if deadline is None:
                            deadline = time.monotonic() + 5 * 24 * 60 * 60
                            print(f"{message}\n\nWaiting up to five days.", file=sys.stderr, flush=True)
                        retry_after = min(
                            int(response.headers.get("Retry-After", 60)), int(deadline - time.monotonic())
                        )
                    else:
                        total = int(response.headers.get("Content-Length", 0))
                        downloaded = 0
                        with product.open("xb") as archive:
                            while chunk := response.read(1024 * 1024):
                                archive.write(chunk)
                                downloaded += len(chunk)
                                if sys.stderr.isatty():
                                    if total:
                                        progress = min(downloaded / total, 1)
                                        filled = int(progress * 30)
                                        bar = "=" * filled + " " * (30 - filled)
                                        status = f"[{bar}] {progress:6.1%}"
                                    else:
                                        status = f"{downloaded:,} bytes"
                                    print(
                                        f"\rDownloading {dl_product}: {status}",
                                        end="",
                                        file=sys.stderr,
                                        flush=True,
                                    )
                        if sys.stderr.isatty():
                            print(file=sys.stderr)
                        break

                time.sleep(max(0, retry_after))

            print(f"Downloaded {product}")

    def extract_products(self):
        tars = self.output_dir.glob("*.tar")
        for tar in tars:
            print(f"Extracting {tar}")
            with tarfile.open(tar, "r") as t:
                t.extractall(self.output_dir, filter="data")

    def update_dicomodel(self):
        REQUIRED_KEYS = {
            "Data": {"Dask": False},
            "Weight": {
                "EnableSigmoidTaper": 0,
                "SigmoidTaperInnerCutoff": 0,
                "SigmoidTaperOuterCutoff": 0,
                "SigmoidTaperInnerRolloffStrength": 0.5,
                "SigmoidTaperOuterRolloffStrength": 0.5,
            },
        }
        changed = False
        with (self.output_dir / "image_full_ampphase_di_m.NS.DicoModel").open("rb") as f:
            dm = pickle.load(f)
            for section, keys in REQUIRED_KEYS.items():
                for k, v in keys.items():
                    if k in dm["GD"][section]:
                        continue
                    else:
                        print(f"Adding {k} = {v} to {section}")
                        dm["GD"][section][k] = v
                        changed = True
        if changed:
            print("Overwriting DicoModel with updated version.")
            with (self.output_dir / "image_full_ampphase_di_m.NS.DicoModel").open("wb") as f:
                pickle.dump(dm, f)

    def validate_products(self):
        success = True
        REQUIRED_FILES = [
            "image_full_ampphase_di_m.NS.DicoModel",
            "image_full_ampphase_di_m.NS.app.restored.fits",
            "image_full_ampphase_di_m.NS.mask01.fits",
            "image_dirin_SSD_m.npy.ClusterCat.npy",
        ]
        for f in REQUIRED_FILES:
            if not (self.output_dir / f).exists():
                print(f"{f} does NOT exist.")
                success = False

        if not success:
            raise DDFLiteValidationError("Certain LoTSS products required for ddf lite were missing or corrupt.")
        else:
            self.update_dicomodel()
