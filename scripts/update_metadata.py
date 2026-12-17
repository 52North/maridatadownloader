"""
Compare the static metadata of the downloaders (maridatadownloader/metadata.json) with the live data sources and
optionally update it.

Usage:
    python scripts/update_metadata.py [--update] [KEY ...]

KEY are dataset keys of the metadata, e.g. 'gfs' or 'cmems/cmems_mod_glo_wav_anfc_0.083deg_PT3H-i'. By default, all
datasets except 'era5' are checked: ERA5 cannot be opened lazily, so its check downloads two global time steps of
every variable from the CDS (credentials required, see the README). Name it explicitly to check it.

The live metadata is taken from:
 - GFS, ETOPO, CMEMS: the lazily opened dataset after the steps of the downloader (`select_parameters`,
   `normalize`, `postprocess`), per variable, so that it matches `get_xarray_dataset`. No data is loaded. CMEMS needs
   credentials (see the README). The Copernicus Marine catalogue (`copernicusmarine.describe`) is not used: it
   lists the coordinates in another order than the opened dataset.
 - ERA5: a small download per variable.

Only the variables listed in the metadata are checked. To add a variable, add an empty entry ("NAME": {}) and run the
script with --update. For ERA5, give the CDS variable name: {"request_name": "..."}. To add a CMEMS dataset, add the
key 'cmems/<dataset id>' with the variables, or without variables ({}) to get all variables of the dataset.
"""

import argparse
import json
from datetime import UTC, datetime, timedelta
from typing import Any

from maridatadownloader import BoxSubset, Downloader, Request, get_downloader
from maridatadownloader.metadata import (
    METADATA_FILE,
    VariableInfo,
    variable_info,
    variable_to_json,
)

# Datasets which are only checked if they are named explicitly
EXPLICIT_ONLY = ("era5",)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("keys", nargs="*", help="dataset keys (default: all but era5)")
    parser.add_argument(
        "--update", action="store_true", help="write the live metadata to the file"
    )
    args = parser.parse_args()

    metadata = json.loads(METADATA_FILE.read_text())
    keys = args.keys or [key for key in metadata if key not in EXPLICIT_ONLY]
    unknown = sorted(set(keys) - set(metadata))
    if unknown:
        parser.error(f"Unknown dataset keys {unknown}. Known: {', '.join(metadata)}")

    differences = 0
    for key in keys:
        entries = metadata[key]
        try:
            live = describe_live(key, entries)
        except Exception as error:  # noqa: BLE001 (report and continue with the other datasets)
            print(f"{key}: could not access the data source: {error!r}")
            continue
        if not entries:  # a new dataset without variables gets all variables
            entries.update({name: {} for name in live})
        for name, entry in entries.items():
            if name not in live:
                print(f"{key}/{name}: not available in the data source")
                differences += 1
                continue
            live_entry = variable_to_json(live[name])
            for field in sorted(set(entry) | set(live_entry)):
                if entry.get(field) != live_entry.get(field):
                    print(
                        f"{key}/{name}/{field}: {entry.get(field)!r} -> {live_entry.get(field)!r}"
                    )
                    differences += 1
            entries[name] = live_entry
        print(f"{key}: checked {len(entries)} variables")

    if args.update and differences:
        METADATA_FILE.write_text(json.dumps(metadata, indent=2) + "\n")
        print(f"Updated {METADATA_FILE} ({differences} differences)")
    else:
        print(f"{differences} differences")


def describe_live(key: str, entries: dict[str, Any]) -> dict[str, VariableInfo]:
    if key == "era5":
        return describe_era5(entries)
    if key.startswith("cmems/"):
        downloader = get_downloader("cmems", dataset_id=key.removeprefix("cmems/"))
    else:
        downloader = get_downloader(key)
    return describe_lazy(downloader, list(entries))


def describe_lazy(
    downloader: Downloader, variables: list[str]
) -> dict[str, VariableInfo]:
    """Describe the variables of a lazily opened dataset as returned by the downloader (no data is loaded)"""
    with downloader:
        dataset = downloader.open_dataset(Request())
        infos = {}
        for variable in variables or list(dataset.data_vars):
            if variable not in dataset.data_vars:
                continue
            request = Request.create(variable)
            selected = downloader.select_parameters(dataset, request)
            selected = downloader.normalize(selected, request)
            selected = downloader.postprocess(selected, request)
            infos[variable] = variable_info(selected[variable])
        return infos


def describe_era5(entries: dict[str, Any]) -> dict[str, VariableInfo]:
    """Download two global time steps per variable (per variable because the grids differ, e.g. for waves)"""
    time = datetime.now(UTC).replace(hour=0, minute=0, second=0, microsecond=0)
    time -= timedelta(days=60)  # ERA5 is published with a delay of a few days
    subset = BoxSubset(time=slice(time, time + timedelta(hours=1)))
    infos = {}
    with get_downloader("era5") as downloader:
        for name, entry in entries.items():
            request_name = entry.get("request_name")
            if request_name is None:
                print(f"era5/{name}: no request_name (CDS variable name), skipped")
                continue
            dataset = downloader.get_xarray_dataset(request_name, subset)
            if name in dataset.data_vars:
                infos[name] = variable_info(dataset[name], request_name)
    return infos


if __name__ == "__main__":
    main()
