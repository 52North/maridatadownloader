from datetime import timedelta

import numpy as np
import pandas as pd
import pytest
import xarray

from maridatadownloader import get_downloader
from maridatadownloader.cds import CF_ATTRIBUTES as ERA5_CF_ATTRIBUTES
from maridatadownloader.etopo import CF_ATTRIBUTES as ETOPO_CF_ATTRIBUTES
from maridatadownloader.gfs import CF_ATTRIBUTES as GFS_CF_ATTRIBUTES
from maridatadownloader.metadata import (
    Axis,
    VariableInfo,
    axis_from_values,
    load_metadata,
    variable_from_json,
    variable_info,
    variable_to_json,
)


@pytest.mark.parametrize(
    "name, cf_attributes",
    [
        ("gfs", GFS_CF_ATTRIBUTES),
        ("etopo", ETOPO_CF_ATTRIBUTES),
        ("era5", ERA5_CF_ATTRIBUTES),
    ],
)
def test_metadata_matches_cf_attributes(name, cf_attributes):
    """The metadata has the standard names which the downloader sets"""
    variables = get_downloader(name).describe()
    for variable_name, attributes in cf_attributes.items():
        assert variables[variable_name].standard_name == attributes["standard_name"]


def test_era5_metadata_has_request_names():
    assert all(info.request_name for info in get_downloader("era5").describe().values())


def test_unknown_cmems_dataset():
    with pytest.raises(ValueError, match="No metadata for the dataset 'cmems/unknown'"):
        get_downloader("cmems", dataset_id="unknown").describe()


def test_variable_info():
    """Regular and irregular axes, time step and offset of hourly means at :30"""
    times = pd.date_range("2025-01-01T00:30", periods=4, freq="h")
    data_array = xarray.DataArray(
        np.zeros((4, 3, 3, 5), dtype="float32"),
        dims=("time", "height_above_ground", "latitude", "longitude"),
        coords={
            "time": times,
            "height_above_ground": [2.0, 80.0, 100.0],
            "latitude": [-1.0, -0.5, 0.0],
            "longitude": np.arange(5) / 12 - 180,
        },
        name="t",
        attrs={"standard_name": "air_temperature", "units": "K"},
    )
    info = variable_info(data_array)
    assert info == VariableInfo(
        name="t",
        standard_name="air_temperature",
        units="K",
        dims=("time", "height_above_ground", "latitude", "longitude"),
        axes={
            "time": Axis(step=timedelta(hours=1), offset=timedelta(minutes=30)),
            "height_above_ground": Axis(values=(2.0, 80.0, 100.0)),
            "latitude": Axis(start=-1.0, stop=0.0, step=0.5),
            "longitude": Axis(start=-180.0, stop=-179.66666667, step=0.08333333),
        },
    )
    entry = variable_to_json(info)
    assert entry["axes"]["time"] == {"step": "1h", "offset": "30min"}
    assert variable_from_json("t", entry) == info


def test_axis_of_float32_coordinates():
    """A float32 grid (e.g. CMEMS currents) is regular although its steps vary by the float32 precision"""
    longitude = (np.arange(4320) / 12 - 180).astype("float32")
    assert np.ptp(np.diff(longitude)) > 1e-6  # the steps are not equal
    assert axis_from_values(longitude) == Axis(
        start=-180.0, stop=179.91667175, step=0.08333333
    )
    # A grid with a gap is not regular
    assert axis_from_values(np.delete(longitude, 100)).values is not None


def test_variable_info_irregular_time():
    """Irregular time steps (e.g. 1 h, then 3 h) give no step"""
    times = pd.to_datetime(["2025-01-01T00", "2025-01-01T01", "2025-01-01T04"])
    data_array = xarray.DataArray(
        np.zeros(3), dims="time", coords={"time": times}, name="x"
    )
    assert variable_info(data_array).axes["time"] == Axis()


def test_metadata_round_trip():
    """The entries of the metadata file are written back unchanged (the update script relies on this)"""
    for key, entries in load_metadata().items():
        for name, entry in entries.items():
            assert variable_to_json(variable_from_json(name, entry)) == entry, (
                f"{key}/{name}"
            )
