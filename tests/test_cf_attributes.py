"""Tests that the downloaders return variables with correct CF standard names and units."""

import shutil

import pytest

from maridatadownloader import BoxSubset, DownloaderERA5, DownloaderETOPO, DownloaderGFS
from maridatadownloader.utils import set_cf_attributes


def test_set_cf_attributes(dataset):
    dataset["temperature"].attrs = {"standard_name": "height", "units": "K"}
    dataset["pressure"].attrs = {"units": ""}
    result = set_cf_attributes(
        dataset,
        {
            "temperature": {"standard_name": "air_temperature", "units": "degC"},
            "pressure": {"standard_name": "air_pressure", "units": "Pa"},
            "missing": {"standard_name": "eastward_wind"},
        },
    )
    # standard_name is corrected, units are only set if missing or empty
    assert result["temperature"].attrs == {
        "standard_name": "air_temperature",
        "units": "K",
    }
    assert result["pressure"].attrs == {"standard_name": "air_pressure", "units": "Pa"}
    # the input is not modified
    assert dataset["temperature"].attrs["standard_name"] == "height"
    assert dataset["pressure"].attrs == {"units": ""}


def test_gfs(raw_gfs_like_dataset, tmp_path):
    raw = raw_gfs_like_dataset.rename(
        {"u-component_of_wind": "u-component_of_wind_height_above_ground"}
    )
    raw.attrs = {}
    raw["Temperature_surface"].attrs = {"units": "K"}
    raw["u-component_of_wind_height_above_ground"].attrs = {"units": "m/s"}
    raw.to_netcdf(tmp_path / "gfs.nc")
    downloader = DownloaderGFS()
    downloader.forecast_url = str(tmp_path / "gfs.nc")
    with downloader:
        result = downloader.get_xarray_dataset()
    assert result["Temperature_surface"].attrs["standard_name"] == "surface_temperature"
    assert result["Temperature_surface"].attrs["units"] == "K"
    wind = result["u-component_of_wind_height_above_ground"]
    assert wind.attrs["standard_name"] == "eastward_wind"
    assert wind.attrs["units"] == "m/s"


def test_etopo(dataset, tmp_path):
    raw = dataset.isel(time=0, drop=True)[["temperature"]].rename(
        {"temperature": "z", "latitude": "lat", "longitude": "lon"}
    )
    # attributes of the source
    raw["z"].attrs = {"standard_name": "height", "units": "meters", "positive": "up"}
    raw.to_netcdf(tmp_path / "etopo.nc")
    downloader = DownloaderETOPO()
    downloader.url = str(tmp_path / "etopo.nc")
    with downloader:
        result = downloader.get_xarray_dataset()
    assert result["z"].attrs == {
        "standard_name": "bedrock_altitude",
        "units": "meters",
        "positive": "up",
    }


@pytest.mark.parametrize("units", [None, "m s**-1"])
def test_era5(dataset, tmp_path, monkeypatch, units):
    import cdsapi

    raw = dataset[["temperature"]].rename({"temperature": "u10", "time": "valid_time"})
    raw["u10"].attrs = {} if units is None else {"units": units}
    raw.to_netcdf(tmp_path / "era5.nc")

    class FakeClient:
        def __init__(self, url, key):
            pass

        def retrieve(self, name, request, target):
            shutil.copyfile(tmp_path / "era5.nc", target)

    monkeypatch.setattr(cdsapi, "Client", FakeClient)
    result = DownloaderERA5().get_xarray_dataset(
        "10m_u_component_of_wind",
        BoxSubset(time=slice("2024-01-01T00:00", "2024-01-01T12:00")),
    )
    assert result["u10"].attrs["standard_name"] == "eastward_wind"
    # units of the file are kept, missing units are added
    assert result["u10"].attrs["units"] == (units or "m s-1")
