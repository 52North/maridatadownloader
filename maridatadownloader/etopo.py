import logging

import xarray

from maridatadownloader.base import Downloader, Request
from maridatadownloader.registry import register
from maridatadownloader.utils import (
    open_xarray_dataset,
    rename_if_present,
    set_cf_attributes,
)

logger = logging.getLogger(__name__)

# The source names 'z' 'height', which in CF means the height above the surface. The bedrock elevation (also below the
# sea, negative there) relative to the geoid is 'bedrock_altitude'.
CF_ATTRIBUTES = {"z": {"standard_name": "bedrock_altitude", "units": "m"}}


@register("etopo")
class DownloaderETOPO(Downloader):
    """
    Downloader for topography and bathymetric data from NCEI (ETOPO 2022, 30 arc-seconds, bedrock elevation)

    References:
        - https://www.ncei.noaa.gov/products/etopo-global-relief-model
        - https://www.ngdc.noaa.gov/thredds/catalog/global/ETOPO2022/30s/30s_bed_elev_netcdf/catalog.html?dataset=globalDatasetScan/ETOPO2022/30s/30s_bed_elev_netcdf/ETOPO_2022_v1_30s_N90W180_bed.nc  # noqa
    """

    url = (
        "https://www.ngdc.noaa.gov/thredds/dodsC/global/ETOPO2022/30s/30s_bed_elev_netcdf"
        "/ETOPO_2022_v1_30s_N90W180_bed.nc"
    )

    def __init__(self, chunks: int | str | dict | None = None) -> None:
        """
        :param chunks: chunk sizes passed to xarray.open_dataset (requires dask)
        """
        self.chunks = chunks

    def open_dataset(self, request: Request) -> xarray.Dataset:
        if self._dataset is None:
            self._dataset = open_xarray_dataset(self.url, self.chunks)
        return self._dataset

    def normalize(self, dataset: xarray.Dataset, request: Request) -> xarray.Dataset:
        return rename_if_present(dataset, {"lat": "latitude", "lon": "longitude"})

    def postprocess(self, dataset: xarray.Dataset, request: Request) -> xarray.Dataset:
        """Correct the CF standard name of the elevation (see CF_ATTRIBUTES)"""
        return set_cf_attributes(dataset, CF_ATTRIBUTES)
