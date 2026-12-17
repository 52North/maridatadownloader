"""
Subsetting strategies which are applied to an xarray.Dataset with canonical coordinate names
('time', 'latitude', 'longitude', ...).

References:
 - https://docs.xarray.dev/en/stable/user-guide/indexing.html
 - https://docs.xarray.dev/en/stable/user-guide/indexing.html#vectorized-indexing
 - https://docs.xarray.dev/en/stable/user-guide/interpolation.html#advanced-interpolation
"""

import logging
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Self

import numpy as np
import pandas as pd
import xarray

from maridatadownloader.utils import time_range, to_naive_utc, to_utc_index

logger = logging.getLogger(__name__)


class Subset(ABC):
    """Base class of all subsetting strategies"""

    @abstractmethod
    def apply(self, dataset: xarray.Dataset) -> xarray.Dataset:
        """Return the subset of the dataset"""

    def time_bounds(self) -> tuple[datetime, datetime] | None:
        """Return the requested time range as timezone-aware (UTC) datetime objects or None if unknown"""
        return None

    def bbox(self) -> tuple[float, float, float, float] | None:
        """Return the requested bounding box as (lon_min, lat_min, lon_max, lat_max) or None if unknown"""
        return None


@dataclass
class BoxSubset(Subset):
    """
    Orthogonal subsetting (data cube).

    Each coordinate can be given as a scalar, a sequence or a slice. Coordinates which are not dimensions of the
    dataset are ignored (with a warning).

    :param time: time indexer. Timezone-aware datetime objects are converted to UTC.
    :param latitude: latitude indexer
    :param longitude: longitude indexer
    :param by: 'value' uses xarray.Dataset.sel, 'index' uses xarray.Dataset.isel
    :param method: For by='value', the method for inexact matches (e.g. 'nearest'). If interpolate=True, the
        interpolation method (default: 'linear').
    :param interpolate: Set to True to interpolate to off-grid values using xarray.Dataset.interp.
        Slices are never interpolated.
    :param bracket: For by='value', set to True to extend each slice to the next grid point beyond each of its
        bounds (if available), so the result covers the requested range and can be interpolated within it.
        Slices need both bounds then. Example: for hourly means at :30 (00:30, 01:30, ...),
        time=slice('06:00', '12:00') gives 06:30 ... 11:30 without bracketing, so 06:00 and 12:00 cannot be
        interpolated. With bracketing, it gives 05:30 ... 12:30. A slice step (every n-th grid point) is applied
        from the first bracketing point, and the slice is extended until it covers the stop bound. Note that
        downloaders which subset on the server (e.g. ERA5 by area) only return grid points inside the requested
        bounding box, so there is nothing beyond the spatial bounds to add. A range outside the coordinate gives an
        empty result (as without bracketing).
    :param extra: Indexers for additional coordinates, e.g. {'depth': 0.494, 'height_above_ground': 10}
    :param options: Additional keyword arguments passed to the xarray method (e.g. tolerance)
    """

    time: Any = None
    latitude: Any = None
    longitude: Any = None
    extra: dict[str, Any] = field(default_factory=dict)
    by: str = "value"
    method: str | None = None
    interpolate: bool = False
    bracket: bool = False
    options: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.by not in ("value", "index"):
            raise ValueError(f"'by' must be 'value' or 'index', got '{self.by}'")
        if self.interpolate and self.by == "index":
            raise ValueError("Interpolation cannot be applied with index subsetting")
        if self.bracket and self.by == "index":
            raise ValueError("Bracketing cannot be applied with index subsetting")
        if self.bracket and any(
            isinstance(value, slice) and (value.start is None or value.stop is None)
            for value in self.indexers.values()
        ):
            raise ValueError("Bracketing requires slices with both bounds")

    @property
    def indexers(self) -> dict[str, Any]:
        """All indexers (including `extra`) by coordinate name, without the ones which are None"""
        indexers = {
            "time": self.time,
            "latitude": self.latitude,
            "longitude": self.longitude,
            **self.extra,
        }
        return {name: value for name, value in indexers.items() if value is not None}

    def apply(self, dataset: xarray.Dataset) -> xarray.Dataset:
        indexers = _dimension_indexers(dataset, self.indexers)
        if self.by == "index":
            return dataset.isel(indexers, **self.options)

        if "time" in indexers:
            indexers["time"] = to_naive_utc(indexers["time"])
        # xarray doesn't support inexact matches or interpolation for slices, so apply them separately
        slices = {
            name: value for name, value in indexers.items() if isinstance(value, slice)
        }
        points = {
            name: value
            for name, value in indexers.items()
            if not isinstance(value, slice)
        }
        if slices and self.bracket:
            # sel only returns grid points inside the slice, e.g. 06:30 ... 11:30 for slice('06:00', '12:00') and
            # hourly means at :30. Select by index to add the points beyond the bounds (05:30 and 12:30).
            dataset = dataset.isel(
                {
                    name: _bracketing_value_slice(dataset[name], value)
                    for name, value in slices.items()
                }
            )
        elif slices:
            dataset = dataset.sel(slices)
        if points:
            if self.interpolate:
                dataset = dataset.interp(
                    points, method=self.method or "linear", **self.options
                )
            else:
                dataset = dataset.sel(points, method=self.method, **self.options)
        return dataset

    def time_bounds(self) -> tuple[datetime, datetime] | None:
        if self.time is None or self.by == "index":
            return None
        return time_range(self.time)

    def bbox(self) -> tuple[float, float, float, float] | None:
        if self.by == "index":
            return None
        lon_range = _value_range(self.longitude)
        lat_range = _value_range(self.latitude)
        if lon_range is None or lat_range is None:
            return None
        return lon_range[0], lat_range[0], lon_range[1], lat_range[1]


@dataclass
class TrajectorySubset(Subset):
    """
    Subsetting along a space-time trajectory (vectorized indexing along the dimension `dim`).

    Before the actual subsetting, the dataset is reduced to a sub cube which covers the trajectory including the
    next grid points beyond its bounds and a spatial buffer. Optionally, NaN values in the sub cube are filled
    (e.g. for ocean data with NaN values on land pixels) to avoid NaN values along trajectories close to coasts.
    A ValueError is raised if the trajectory (including the buffer) lies entirely outside the dataset in any
    dimension, e.g. a trajectory in 2025 and a dataset of 2024.

    :param time: sequence of times (timezone-naive values are interpreted as UTC)
    :param latitude: sequence of latitudes
    :param longitude: sequence of longitudes
    :param method: Interpolation method ('linear' or 'nearest') or, if interpolate=False, the method for inexact
        matches
    :param interpolate: If True (default), use xarray.Dataset.interp so the result has the coordinates of the
        trajectory. If False, use xarray.Dataset.sel (inexact matches) so the result has the coordinates of the
        selected grid points.
    :param buffer_deg: spatial buffer in degrees added to the sub cube and the bounding box (bbox). Interpolation
        doesn't need it because the sub cube already includes the next grid points beyond the trajectory. It is
        needed (1) by downloaders which subset on the server with the bounding box (e.g. ERA5), because they only
        return grid points inside it, so a point at 54.1° N with grid rows at 54.0 and 54.25 could not be
        interpolated without a buffer, and (2) by fill_nan, which extrapolates from the valid cells in the sub cube
        and finds none in rows which lie completely on land close to coasts if the sub cube is too small.
    :param fill_nan: Method used to fill NaN values in the sub cube via extrapolation (e.g. 'linear' or
        'nearest'). No filling is applied if None.
    :param extra: Indexers for additional coordinates, e.g. {'height_above_ground': 10}. These are applied as
        exact matches.
    :param dim: name of the trajectory dimension
    :param options: Additional keyword arguments passed to xarray.Dataset.interp or xarray.Dataset.sel
    """

    time: Any
    latitude: Any
    longitude: Any
    method: str = "nearest"
    interpolate: bool = True
    buffer_deg: float = 1.0
    fill_nan: str | None = None
    extra: dict[str, Any] = field(default_factory=dict)
    dim: str = "trajectory"
    options: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        self.time = to_utc_index(self.time)
        self.latitude = np.atleast_1d(np.asarray(self.latitude, dtype=float))
        self.longitude = np.atleast_1d(np.asarray(self.longitude, dtype=float))
        if not len(self.time) == len(self.latitude) == len(self.longitude):
            raise ValueError("time, latitude and longitude must have the same length")

    @classmethod
    def from_dataframe(
        cls, dataframe: pd.DataFrame, every_nth_row: int = 1, **kwargs: Any
    ) -> Self:
        """
        Create a TrajectorySubset from a pandas.DataFrame with the columns 'time', 'latitude' and 'longitude'

        :param dataframe: trajectory points
        :param every_nth_row: use only every n-th row to thin out the trajectory
        :param kwargs: passed to the TrajectorySubset constructor, e.g. method or fill_nan
        """
        rows = dataframe.iloc[::every_nth_row]
        return cls(
            time=rows["time"],
            latitude=rows["latitude"],
            longitude=rows["longitude"],
            **kwargs,
        )

    def apply(self, dataset: xarray.Dataset) -> xarray.Dataset:
        times = self.time.tz_convert(None).values
        lon_min, lat_min, lon_max, lat_max = self.bbox()
        sub_cube_ranges = {
            "time": (times.min(), times.max()),
            "latitude": (lat_min, lat_max),
            "longitude": (lon_min, lon_max),
        }
        sub_cube = {
            name: _bracketing_slice(dataset[name], *value_range)
            for name, value_range in sub_cube_ranges.items()
            if name in dataset.dims
        }
        outside = [
            name for name, index in sub_cube.items() if index.stop == index.start
        ]
        if outside:
            raise ValueError(
                f"The trajectory lies outside the dataset's {outside} range"
            )
        dataset = dataset.isel(sub_cube)

        extra = _dimension_indexers(dataset, self.extra)
        if extra:
            dataset = dataset.sel(extra)

        if self.fill_nan and has_nan(dataset):
            dataset = fill_nan(dataset.load(), method=self.fill_nan)

        points = {
            name: xarray.DataArray(values, dims=self.dim)
            for name, values in (
                ("time", times),
                ("latitude", self.latitude),
                ("longitude", self.longitude),
            )
            if name in dataset.dims
        }
        if self.interpolate:
            return dataset.interp(points, method=self.method, **self.options)
        return dataset.sel(points, method=self.method, **self.options)

    def time_bounds(self) -> tuple[datetime, datetime]:
        return self.time.min().to_pydatetime(), self.time.max().to_pydatetime()

    def bbox(self) -> tuple[float, float, float, float]:
        return (
            self.longitude.min() - self.buffer_deg,
            self.latitude.min() - self.buffer_deg,
            self.longitude.max() + self.buffer_deg,
            self.latitude.max() + self.buffer_deg,
        )


def fill_nan(
    dataset: xarray.Dataset | xarray.DataArray, **kwargs: Any
) -> xarray.Dataset | xarray.DataArray:
    """
    Fill NaN values using extrapolation along longitude and latitude (in this order; changing the order changes the
    result).

    :param dataset: xarray.Dataset or xarray.DataArray
    :param kwargs: Extra keyword arguments passed to interpolate_na, e.g. method.
                   Note that 'limit' does only support monotonically increasing coordinates
                   (https://github.com/pydata/xarray/issues/4637)

    References:
     - https://docs.xarray.dev/en/stable/generated/xarray.Dataset.interpolate_na.html
    """
    for dim in ("longitude", "latitude"):
        if dim in dataset.dims:
            dataset = dataset.interpolate_na(
                dim=dim, use_coordinate=dim, fill_value="extrapolate", **kwargs
            )
    return dataset


def has_nan(dataarray_or_dataset: xarray.DataArray | xarray.Dataset) -> bool:
    """Return True if the xarray.DataArray or any data variable of the xarray.Dataset contains NaN values"""
    if isinstance(dataarray_or_dataset, xarray.Dataset):
        return any(
            has_nan(dataarray_or_dataset[var]) for var in dataarray_or_dataset.data_vars
        )
    return bool(dataarray_or_dataset.isnull().any())


def _bracketing_slice(coord: xarray.DataArray, value_min: Any, value_max: Any) -> slice:
    """
    Return an index slice of the 1D coordinate which covers [value_min, value_max] including the next coordinate
    values beyond the bounds (if available). Works with ascending and descending coordinates.

    A range which doesn't overlap the coordinate gives an empty slice instead of the edge point, so the missing
    data is noticed, e.g. latitudes 50 ... 55 and the range (60, 70) give no latitude. A partial overlap gives the
    covered part, e.g. (54.5, 60) gives 54 and 55.
    """
    values = coord.values
    n = len(values)
    descending = n > 1 and values[0] > values[-1]
    if descending:
        values = values[::-1]
    if n == 0 or value_max < values[0] or value_min > values[-1]:
        return slice(0, 0)
    lower = max(np.searchsorted(values, value_min, side="right") - 1, 0)
    upper = min(np.searchsorted(values, value_max, side="left"), n - 1)
    if descending:
        lower, upper = n - 1 - upper, n - 1 - lower
    return slice(lower, upper + 1)


def _bracketing_value_slice(coord: xarray.DataArray, value: slice) -> slice:
    """
    Return the bracketing index slice of the 1D coordinate for a value slice with both bounds (see
    _bracketing_slice). The order of the bounds doesn't matter.

    A step counts grid points, as for xarray.Dataset.sel, starting at the first bracketing point. The slice is
    extended until a selected point lies beyond the stop bound (if available). Example: for hourly means at :30,
    slice('06:00', '12:00', 3) gives 06:30 and 09:30 with sel, so 12:00 is not covered. With bracketing, it gives
    05:30, 08:30, 11:30 and 14:30.
    """
    bounds = [_as_coordinate_value(coord, bound) for bound in (value.start, value.stop)]
    index = _bracketing_slice(coord, min(bounds), max(bounds))
    step = value.step
    if step is None or step == 1 or index.stop == index.start:
        return index
    # The last bracketing point index.stop - 1 might lie between two selected points: extend to the next one
    steps = -(-(index.stop - 1 - index.start) // step)  # ceil
    last = min(index.start + steps * step, len(coord) - 1)
    return slice(index.start, last + 1, step)


def _as_coordinate_value(coord: xarray.DataArray, value: Any) -> Any:
    """
    Convert a slice bound to a value comparable with the coordinate values. Needed because np.searchsorted
    cannot compare strings with datetime64 values, e.g. '2024-01-01T07:00+01:00' becomes
    numpy.datetime64('2024-01-01T06:00') (naive UTC).
    """
    if np.issubdtype(coord.dtype, np.datetime64):
        timestamp = pd.Timestamp(value)
        if timestamp.tzinfo is not None:
            timestamp = timestamp.tz_convert("UTC").tz_localize(None)
        return timestamp.to_datetime64()
    return value


def _dimension_indexers(
    dataset: xarray.Dataset, indexers: dict[str, Any]
) -> dict[str, Any]:
    """Drop indexers which are not dimensions of the dataset"""
    ignored = [name for name in indexers if name not in dataset.dims]
    if ignored:
        logger.warning(
            f"Ignoring indexers which are not dimensions of the dataset: {ignored}"
        )
    return {name: value for name, value in indexers.items() if name in dataset.dims}


def _value_range(value: Any) -> tuple[float, float] | None:
    """Return (min, max) of a scalar, sequence or slice indexer, independent of its order"""
    if value is None:
        return None
    if isinstance(value, slice):
        if value.start is None or value.stop is None:
            return None
        value = [value.start, value.stop]
    values = np.asarray(value, dtype=float)
    return values.min().item(), values.max().item()
