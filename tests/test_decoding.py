"""
Tests that the downloaders return decoded data: packed values are scaled, fill values are NaN and no encoding
attributes are left. The sources are replaced by packed NetCDF files which are opened the same way as the remote
data (CMEMS is checked in the network tests because the Copernicus Marine Toolbox opens the data itself).
"""

import shutil
from datetime import UTC, datetime

import numpy as np
import pytest
import xarray

from maridatadownloader import BoxSubset, DownloaderERA5, DownloaderETOPO, DownloaderGFS

ENCODING_ATTRS = ("scale_factor", "add_offset", "_FillValue", "missing_value")
PACKING = {
    "dtype": "int16",
    "scale_factor": 0.01,
    "add_offset": 100.0,
    "_FillValue": -32767,
}


def write_packed(dataset: xarray.Dataset, variable: str, path) -> np.ndarray:
    """
    Write the dataset with the variable packed as int16 and a NaN (nodata) at the first grid point.

    :return: the unpacked values (with NaN) which the decoded data must have
    """
    dataset = dataset.copy()
    values = dataset[variable].values.copy()
    values.flat[0] = np.nan
    dataset[variable] = (dataset[variable].dims, values)
    dataset.to_netcdf(path, encoding={variable: PACKING})
    with xarray.open_dataset(path, mask_and_scale=False) as raw:
        assert raw[variable].dtype == np.int16, "the test file is not packed"
    return values


def assert_decoded(dataset: xarray.Dataset, variable: str, expected: np.ndarray):
    data = dataset[variable]
    assert np.issubdtype(data.dtype, np.floating)
    assert not set(ENCODING_ATTRS) & set(data.attrs)
    # nodata is NaN, not the scaled fill value (-32767 * 0.01 + 100 = -227.67)
    assert np.isnan(data.values).sum() == 1
    np.testing.assert_allclose(
        np.sort(data.values.ravel()), np.sort(expected.ravel()), atol=0.005
    )


@pytest.fixture
def values_dataset(dataset):
    """Dataset with values which fit into int16 with the packing (0 ... 300)"""
    return dataset.assign(temperature=dataset.temperature / 3)


def gfs_values(raw_gfs_like_dataset):
    """GFS-like dataset with values which fit into int16, without the reserved global attributes"""
    raw = raw_gfs_like_dataset.assign(
        Temperature_surface=raw_gfs_like_dataset.Temperature_surface * 100
    )
    raw.attrs = {}
    return raw


def test_gfs_forecast_is_decoded(raw_gfs_like_dataset, tmp_path):
    expected = write_packed(
        gfs_values(raw_gfs_like_dataset), "Temperature_surface", tmp_path / "gfs.nc"
    )
    downloader = DownloaderGFS()
    downloader.forecast_url = str(tmp_path / "gfs.nc")
    with downloader:
        result = downloader.get_xarray_dataset("Temperature_surface").load()
    assert_decoded(result, "Temperature_surface", expected)


def test_gfs_archive_is_decoded(raw_gfs_like_dataset, tmp_path, monkeypatch):
    expected = write_packed(
        gfs_values(raw_gfs_like_dataset), "Temperature_surface", tmp_path / "gfs.nc"
    )
    downloader = DownloaderGFS()
    monkeypatch.setattr(
        downloader, "_get_urls_time_window", lambda *args: [str(tmp_path / "gfs.nc")]
    )
    old = BoxSubset(
        time=slice(datetime(2024, 1, 1, tzinfo=UTC), datetime(2024, 1, 2, tzinfo=UTC))
    )
    with downloader:
        result = downloader.get_xarray_dataset("Temperature_surface", old).load()
    assert_decoded(result, "Temperature_surface", expected)


def test_etopo_is_decoded(values_dataset, tmp_path):
    raw = values_dataset.isel(time=0, drop=True)[["temperature"]].rename(
        {"temperature": "z", "latitude": "lat", "longitude": "lon"}
    )
    expected = write_packed(raw, "z", tmp_path / "etopo.nc")
    downloader = DownloaderETOPO()
    downloader.url = str(tmp_path / "etopo.nc")
    with downloader:
        result = downloader.get_xarray_dataset().load()
    assert_decoded(result, "z", expected)


def test_era5_is_decoded(values_dataset, tmp_path, monkeypatch):
    import cdsapi

    raw = values_dataset[["temperature"]].rename(
        {"temperature": "t2m", "time": "valid_time"}
    )
    expected = write_packed(raw, "t2m", tmp_path / "era5.nc")

    class FakeClient:
        def __init__(self, url, key):
            pass

        def retrieve(self, name, request, target):
            shutil.copyfile(tmp_path / "era5.nc", target)

    monkeypatch.setattr(cdsapi, "Client", FakeClient)
    subset = BoxSubset(time=slice("2024-01-01T00:00", "2024-01-01T12:00"))
    result = DownloaderERA5(api_key="key").get_xarray_dataset("2m_temperature", subset)
    assert_decoded(result, "t2m", expected)
