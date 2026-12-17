"""
Static metadata of the datasets of the downloaders (see `Downloader.describe`).

The metadata is stored in `metadata.json` next to this module: per dataset key (the downloader name, for CMEMS
'cmems/<dataset id>') the variables with their CF standard name, units, dimensions and coordinate axes, as returned
by `Downloader.get_xarray_dataset`. The time range is not stored because it moves with the current date for most
datasets.

The metadata is static so that `describe` works without network access and the same way for all downloaders, also
for those which cannot open their data lazily (ERA5). The script `scripts/update_metadata.py` compares it with the
live data sources and updates it.
"""

import json
from dataclasses import dataclass, field
from datetime import timedelta
from functools import cache
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import xarray

METADATA_FILE = Path(__file__).with_name("metadata.json")

# Number of decimals of coordinate values, so that floating-point noise does not show up as a difference
DECIMALS = 8


@dataclass(frozen=True)
class Axis:
    """
    Coordinate axis of a variable.

    Regular axes are given by start, stop (both included) and step, other axes by their values. The time axis has
    only a step (None if irregular) and an offset: the times are offset + n * step after midnight, e.g. hourly means
    at :30 have the step 1 h and the offset 30 min.
    """

    start: float | None = None
    stop: float | None = None
    step: float | timedelta | None = None
    offset: timedelta | None = None
    values: tuple[float, ...] | None = None


@dataclass(frozen=True)
class VariableInfo:
    """
    Metadata of a variable as returned by `Downloader.get_xarray_dataset`.

    :param name: name of the variable in the returned dataset
    :param standard_name: CF standard name or None
    :param units: units or None
    :param dims: dimensions in the returned dataset
    :param axes: axes of the dimensions with a coordinate
    :param request_name: name to request the variable with, if it is not `name` (ERA5: CDS variable name)
    """

    name: str
    standard_name: str | None = None
    units: str | None = None
    dims: tuple[str, ...] = ()
    axes: dict[str, Axis] = field(default_factory=dict)
    request_name: str | None = None


def describe_dataset(key: str) -> dict[str, VariableInfo]:
    """
    Return the variables of a dataset from the static metadata.

    :param key: dataset key, e.g. 'gfs' or 'cmems/cmems_mod_glo_wav_anfc_0.083deg_PT3H-i'
    :raises ValueError: if there is no metadata for the dataset
    """
    metadata = load_metadata()
    if key not in metadata:
        raise ValueError(
            f"No metadata for the dataset '{key}'. Known datasets: {', '.join(metadata)}"
        )
    return {
        name: variable_from_json(name, entry) for name, entry in metadata[key].items()
    }


@cache
def load_metadata() -> dict[str, dict[str, dict[str, Any]]]:
    """Return the content of `METADATA_FILE`: JSON entries by dataset key and variable name"""
    return json.loads(METADATA_FILE.read_text())


def variable_info(
    data_array: xarray.DataArray, request_name: str | None = None
) -> VariableInfo:
    """Return the metadata of a variable, e.g. of a lazily opened dataset (no data is loaded)"""
    return VariableInfo(
        name=str(data_array.name),
        standard_name=data_array.attrs.get("standard_name"),
        units=data_array.attrs.get("units") or None,
        dims=tuple(str(dim) for dim in data_array.dims),
        axes={
            str(dim): axis_from_values(data_array[dim].values)
            for dim in data_array.dims
            if dim in data_array.coords
        },
        request_name=request_name,
    )


def axis_from_values(values: np.ndarray) -> Axis:
    """Return the axis of coordinate values: regular (start, stop, step), time (step, offset) or values"""
    if np.issubdtype(values.dtype, np.datetime64):
        return _time_axis(pd.DatetimeIndex(values))
    # The steps between float values vary by their precision, e.g. by about 1e-5 for float32 values near 180, which
    # is 1e-4 of a 1/12° step
    precision = 0.0
    if np.issubdtype(values.dtype, np.floating) and values.size:
        precision = float(np.finfo(values.dtype).eps * np.abs(values).max())
    values = values.astype(float)
    if values.size > 2:
        steps = np.diff(values)
        if np.all(np.abs(steps - steps[0]) <= 4 * precision + 1e-9 * abs(steps[0])):
            return Axis(
                start=round(float(values[0]), DECIMALS),
                stop=round(float(values[-1]), DECIMALS),
                step=round(float(values[-1] - values[0]) / (values.size - 1), DECIMALS),
            )
    return Axis(values=tuple(round(float(value), DECIMALS) for value in values))


def _time_axis(times: pd.DatetimeIndex) -> Axis:
    steps = np.unique(np.diff(times.values))
    if times.size < 2 or steps.size != 1:
        return Axis()
    step = pd.Timedelta(steps[0]).to_pytimedelta()
    offset = (times[0] - times[0].normalize()).to_pytimedelta() % step
    return Axis(step=step, offset=offset)


def variable_to_json(info: VariableInfo) -> dict[str, Any]:
    """Return the JSON entry of a variable (without its name, which is the key of the entry)"""
    entry: dict[str, Any] = {
        "standard_name": info.standard_name,
        "units": info.units,
        "dims": list(info.dims),
        "axes": {dim: _axis_to_json(axis) for dim, axis in info.axes.items()},
    }
    if info.request_name is not None:
        entry["request_name"] = info.request_name
    return entry


def variable_from_json(name: str, entry: dict[str, Any]) -> VariableInfo:
    """Return the variable of a JSON entry (see `variable_to_json`)"""
    return VariableInfo(
        name=name,
        standard_name=entry.get("standard_name"),
        units=entry.get("units"),
        dims=tuple(entry.get("dims", ())),
        axes={
            dim: _axis_from_json(axis) for dim, axis in entry.get("axes", {}).items()
        },
        request_name=entry.get("request_name"),
    )


def _axis_to_json(axis: Axis) -> dict[str, Any]:
    entry = {}
    for key in ("start", "stop", "step", "offset", "values"):
        value = getattr(axis, key)
        if isinstance(value, timedelta):
            value = _format_timedelta(value)
        elif isinstance(value, tuple):
            value = list(value)
        if value is not None:
            entry[key] = value
    return entry


def _axis_from_json(entry: dict[str, Any]) -> Axis:
    is_time = "offset" in entry
    step = entry.get("step")
    return Axis(
        start=entry.get("start"),
        stop=entry.get("stop"),
        step=pd.Timedelta(step).to_pytimedelta() if is_time and step else step,
        offset=pd.Timedelta(entry["offset"]).to_pytimedelta() if is_time else None,
        values=tuple(entry["values"]) if "values" in entry else None,
    )


def _format_timedelta(value: timedelta) -> str:
    """Format as whole hours ('3h') or minutes ('30min'), which pandas.Timedelta parses"""
    minutes = value // timedelta(minutes=1)
    return f"{minutes // 60}h" if minutes % 60 == 0 else f"{minutes}min"
