import logging
from abc import ABC, abstractmethod
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime
from os import PathLike
from pathlib import Path
from types import TracebackType
from typing import Any, ClassVar, Self

import numpy as np
import xarray

from maridatadownloader.metadata import VariableInfo, describe_dataset
from maridatadownloader.subsetting import Subset

logger = logging.getLogger(__name__)

# Global attributes which are maintained by the netCDF-C library itself and must not be written back.
# References:
#  - https://github.com/pydata/xarray/issues/2822
#  - https://github.com/Unidata/netcdf4-python/issues/1020
RESERVED_NETCDF_ATTRS = ("_NCProperties", "_IsNetcdf4", "_SuperblockVersion")

# Attributes which xarray moves to the encoding when decoding. If a returned variable still has one of them in its
# attributes, it was not decoded (e.g. packed values are not scaled and fill values are not NaN).
ENCODING_ATTRS = ("scale_factor", "add_offset", "_FillValue", "missing_value")


@dataclass(frozen=True)
class Request:
    """
    What the user asked for. It is passed to all hooks so that a data source can react to it.

    :param parameters: names of the requested parameters (data variables). Empty means all parameters.
    :param subset: requested subset or None for the whole dataset
    """

    parameters: tuple[str, ...] = ()
    subset: Subset | None = None

    @classmethod
    def create(
        cls,
        parameters: str | Iterable[str] | None = None,
        subset: Subset | None = None,
    ) -> Self:
        """Create a Request, accepting a single parameter name or any iterable of names"""
        if isinstance(parameters, str):
            parameters = (parameters,)
        return cls(tuple(parameters or ()), subset)

    def time_bounds(self) -> tuple[datetime, datetime] | None:
        """Requested time range as timezone-aware (UTC) datetime objects or None"""
        return self.subset.time_bounds() if self.subset else None

    def bbox(self) -> tuple[float, float, float, float] | None:
        """Requested bounding box as (lon_min, lat_min, lon_max, lat_max) or None"""
        return self.subset.bbox() if self.subset else None


class Downloader(ABC):
    """
    Downloader base class.

    Subclasses have to implement `open_dataset`, which returns the (lazy) source dataset as xarray.Dataset.
    Optionally, they can override the hooks `select_parameters`, `normalize` and `postprocess`.

    `get_xarray_dataset` applies the following pipeline:
        open_dataset -> select_parameters -> normalize -> subset.apply -> postprocess

    `normalize` is expected to return a dataset following the package conventions, so that subsets can rely on them:
     - coordinates are named 'time', 'latitude' and 'longitude' (independently of the name in the source)
     - latitude is ascending and defined from -90° to 90°
     - longitude is ascending and defined from -180° to 180°
    """

    name: ClassVar[str] = ""

    _dataset: xarray.Dataset | None = None

    @abstractmethod
    def open_dataset(self, request: Request) -> xarray.Dataset:
        """Return the (lazy) source dataset. The request can be used to choose the source, e.g. URLs."""

    def select_parameters(
        self, dataset: xarray.Dataset, request: Request
    ) -> xarray.Dataset:
        """Select the requested parameters (data variables)"""
        if request.parameters:
            return dataset[list(request.parameters)]
        return dataset

    def normalize(self, dataset: xarray.Dataset, request: Request) -> xarray.Dataset:
        """Apply the package conventions before subsetting, e.g. rename coordinates or transform longitudes"""
        return dataset

    def postprocess(self, dataset: xarray.Dataset, request: Request) -> xarray.Dataset:
        """Apply operations on the subset, e.g. unit conversions"""
        return dataset

    def get_xarray_dataset(
        self,
        parameters: str | Iterable[str] | None = None,
        subset: Subset | None = None,
    ) -> xarray.Dataset:
        """
        :param parameters: str or list of str. All parameters are returned if None.
        :param subset: Subset, e.g. BoxSubset or TrajectorySubset. The whole dataset is returned if None.
        :return: xarray.Dataset (lazy if supported by the data source)
        """
        request = Request.create(parameters, subset)
        dataset = self.open_dataset(request)
        dataset = self.select_parameters(dataset, request)
        dataset = self.normalize(dataset, request)
        if subset is not None:
            dataset = subset.apply(dataset)
        dataset = self.postprocess(dataset, request)
        _check_decoded(dataset, self.name)
        return _drop_reserved_netcdf_attrs(dataset)

    def save_to_file(
        self,
        path: str | PathLike,
        parameters: str | Iterable[str] | None = None,
        subset: Subset | None = None,
        **to_netcdf_kwargs: Any,
    ) -> Path:
        """
        Save the dataset returned by `get_xarray_dataset` as NetCDF file.

        :param path: path of the NetCDF file
        :param parameters: see `get_xarray_dataset`
        :param subset: see `get_xarray_dataset`
        :param to_netcdf_kwargs: passed to xarray.Dataset.to_netcdf
        :return: pathlib.Path of the file
        """
        dataset = self.get_xarray_dataset(parameters, subset)
        logger.info(f"Save dataset to '{path}'")
        dataset.to_netcdf(path, **to_netcdf_kwargs)
        return Path(path)

    @property
    def metadata_key(self) -> str:
        """Key of the dataset in the static metadata (see `describe`)"""
        return self.name

    def describe(self) -> dict[str, VariableInfo]:
        """
        Return the variables of the dataset with their CF standard name, units, dimensions and axes, as returned by
        `get_xarray_dataset`, by variable name.

        The metadata is static (`maridatadownloader/metadata.json`), so no data source is accessed. It lists the
        commonly used variables, not necessarily all variables of a data source, and no time range.

        :raises ValueError: if there is no metadata for the dataset
        """
        return describe_dataset(self.metadata_key)

    def close(self) -> None:
        """Release resources of the source dataset"""
        if self._dataset is not None:
            self._dataset.close()
            self._dataset = None

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.close()


def _check_decoded(dataset: xarray.Dataset, downloader_name: str) -> None:
    """
    Raise a ValueError if a data variable is not decoded, i.e. still has encoding attributes. Only the attributes are
    checked, so lazy data is not loaded.

    Downloaders return decoded data (see the README). Most of them decode via xarray, but some sources are opened by
    their own client library (e.g. the Copernicus Marine Toolbox), whose defaults could change.

    A fill value which is NaN is accepted: the values are NaN where data is missing, also without decoding.
    """
    undecoded = {}
    for name, variable in dataset.data_vars.items():
        attrs = [
            attr
            for attr in ENCODING_ATTRS
            if attr in variable.attrs and not _is_nan(variable.attrs[attr])
        ]
        if attrs:
            undecoded[name] = attrs
    if undecoded:
        raise ValueError(
            f"Downloader '{downloader_name}' returned variables which are not decoded (encoding attributes "
            f"{undecoded}); decode them, e.g. with xarray.decode_cf"
        )


def _is_nan(value: Any) -> bool:
    """Return True if the attribute value is a (scalar) NaN"""
    try:
        return bool(np.isnan(value))
    except (TypeError, ValueError):
        return False


def _drop_reserved_netcdf_attrs(dataset: xarray.Dataset) -> xarray.Dataset:
    if not any(attr in dataset.attrs for attr in RESERVED_NETCDF_ATTRS):
        return dataset
    dataset = dataset.copy(deep=False)
    dataset.attrs = {
        key: value
        for key, value in dataset.attrs.items()
        if key not in RESERVED_NETCDF_ATTRS
    }
    return dataset
