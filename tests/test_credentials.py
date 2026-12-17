"""
Smoke tests against remote data sources which need credentials. They are not run by default; run them with
`pytest -m credentials`.
"""

from datetime import UTC, datetime, timedelta

import pytest
from test_network import assert_decoded

from maridatadownloader import BoxSubset, get_downloader

pytestmark = pytest.mark.credentials


def test_cmems_wave_box():
    """Needs Copernicus Marine credentials (stored with `copernicusmarine login` or in environment variables)"""
    now = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    subset = BoxSubset(
        time=slice(now, now + timedelta(hours=6)),
        latitude=slice(54.0, 54.5),
        longitude=slice(6.0, 7.0),
    )
    with get_downloader(
        "cmems", dataset_id="cmems_mod_glo_wav_anfc_0.083deg_PT3H-i"
    ) as cmems:
        dataset = cmems.get_xarray_dataset(["VHM0", "VMDR"], subset).load()
    assert dataset.sizes["time"] > 0
    assert_decoded(dataset)
