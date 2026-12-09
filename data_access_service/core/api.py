import asyncio
import gzip
import math
import os
import gc
import json
import time
import zlib


from concurrent.futures import ThreadPoolExecutor
from data_access_service import Config

import dask.dataframe as ddf
import pandas as pd
import logging
import pyarrow as pa
import xarray

from datetime import timedelta, timezone
from io import BytesIO
from typing import Iterator, Optional, Dict, Any, List, Tuple, Hashable, overload
from aodn_cloud_optimised.lib import DataQuery
from aodn_cloud_optimised.lib.DataQuery import (
    ParquetDataSource,
    ZarrDataSource,
    Metadata,
)
from aodn_cloud_optimised.lib.config import get_notebook_url
from bokeh.server.tornado import psutil
from xarray.core.utils import Frozen

from data_access_service.core.constants import (
    PARTITION_KEY_LONG_NAMES,
    PARTITION_KEY_NAMES,
    STR_LATITUDE_UPPER_CASE,
    STR_LONGITUDE_UPPER_CASE,
    STR_TIME_UPPER_CASE,
)
from data_access_service.models.subset_request import NON_SPECIFIED
from data_access_service.utils.cancellation import Cancellation, raise_if_client_gone
from data_access_service.utils.date_time_utils import time_it
from data_access_service.utils.format_utils import SUPPORTED_OUTPUT_FORMATS
from data_access_service.core.estimation_index import sidecar_extent_provider
from data_access_service.core.size_estimation import estimate_single_key_size
from data_access_service.core.data_index_files import ORIGINAL_NETCDF_KEY
from data_access_service.core.data_index_estimation import estimate_original_netcdfs
from data_access_service.utils.subset_request_resolver import resolve_subset_request
from data_access_service.core.descriptor import Depth, Descriptor, Coordinate
from data_access_service.utils.parquet_filter import (
    PARQUET_BATCH_ROWS,
    parquet_data_filter,
    scan_parquet_batches,
    typed_time_filter,
)
from data_access_service.utils.time_column_utils import (
    TimeColumn,
    resolve_time_column,
)

from data_access_service.models.co_datasource.co_data_registory import CODataRegistry
from data_access_service.models.co_datasource.csiro.csiro_data_src import CsiroDataSrc

log = logging.getLogger(__name__)

HEALTH_JSON = "/tmp/status/health.json"


def gzip_compress(data):
    buf = BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb") as f:
        f.write(data.encode("utf-8"))
    return buf.getvalue()


class BaseAPI:
    def get_temporal_extent(
        self, uuid: str, key: str
    ) -> Tuple[pd.Timestamp | None, pd.Timestamp | None]:
        pass

    @overload
    def get_mapped_meta_data(self, uuid: None) -> Dict[str, Dict[str, Descriptor]]: ...

    @overload
    def get_mapped_meta_data(self, uuid: str) -> Dict[str, Descriptor]: ...

    def get_mapped_meta_data(
        self, uuid: str | None
    ) -> Dict[str, Descriptor] | Dict[str, Dict[str, Descriptor]]:
        """Return dataset descriptors.

        When ``uuid`` is a concrete id, returns ``{dataset_name: Descriptor}``
        for that uuid (or a sentinel ``{"not_exist": ...}`` if missing).

        When ``uuid`` is ``None``, returns the full map
        ``{uuid: {dataset_name: Descriptor}}``.
        """
        pass

    def has_data(
        self, uuid: str, key: str, start_date: pd.Timestamp, end_date: pd.Timestamp
    ):
        pass

    def get_dataset(
        self,
        uuid: str,
        key: str,
        date_start: pd.Timestamp = None,
        date_end: pd.Timestamp = None,
        lat_min=None,
        lat_max=None,
        lon_min=None,
        lon_max=None,
        scalar_filter=None,
        columns: list[str] = None,
    ) -> Optional[ddf.DataFrame]:
        pass

    def estimate_datasets_size(
        self,
        uuid: str,
        keys: list[str] = None,
        start_date: str = NON_SPECIFIED,
        end_date: str = NON_SPECIFIED,
        multi_polygon=None,
        columns: list[str] = None,
        output_format: str = None,
        cancellation: Optional[Cancellation] = None,
    ) -> Optional[dict]:
        pass

    def get_api_status(self) -> bool:
        return False

    async def wait_until_ready(self, timeout: float | None = 300) -> bool:
        """Poll get_api_status() until it's ready or timeout elapses.

        Used to hold off other CPU/memory-heavy startup work (repository refresh,
        tiler startup) until metadata init has finished, so it isn't competing
        with them for resources.

        ``timeout=None`` waits indefinitely — tiler warmup uses this, since a
        half-populated index would publish an incomplete catalogue. Returns
        whether the API actually became ready.
        """
        waited = 0.0
        while not self.get_api_status():
            if timeout is not None and waited >= timeout:
                log.warning("Timed out waiting for API to become ready")
                return False
            await asyncio.sleep(0.5)
            waited += 0.5
            # An indefinite wait still has to be observable.
            if timeout is None and waited % 60 == 0:
                log.info(f"Still waiting for API metadata init ({waited:.0f}s)")
        log.info(f"API ready status = {self.get_api_status()} (waited {waited}s)")
        return True

    def map_column_names(
        self, uuid: str, key: str, columns: list[str] | None
    ) -> list[str] | None:
        pass

    def resolve_dim_names(
        self, uuid: str, key: str
    ) -> Tuple[str | None, str | None, str | None]:
        """Return (latitude, longitude, time) dimension names for `key`, from the
        dataset's own metadata. Any axis the dataset does not define comes back
        as None."""

        def _one(column: str) -> str | None:
            mapped = self.map_column_names(uuid, key, [column]) or []
            return mapped[0] if mapped else None

        return (
            _one(STR_LATITUDE_UPPER_CASE),
            _one(STR_LONGITUDE_UPPER_CASE),
            _one(STR_TIME_UPPER_CASE),
        )

    def require_time_column(self, uuid: str, key: str) -> str:
        """Mapped time column for `key`, or raise if the dataset has none.

        Subsetting cannot build a date filter without one. Raising here beats an
        IndexError further down, and beats silently falling back to the hive
        partition key.
        """
        mapped = self.map_column_names(uuid, key, [STR_TIME_UPPER_CASE]) or []
        time_varname = mapped[0] if mapped else None
        if time_varname is None:
            raise ValueError(
                f"No usable time column for uuid={uuid} key={key}. Add the "
                f"dataset's real time column to column_name_mapping.time in "
                f"config.yaml (hive partition keys are rejected on purpose)."
            )
        return time_varname

    def release_memory_for_batch(
        self,
        *,
        keep_uuid: str | None = None,
        keep_suffix: str | None = None,
        drop_instance: bool = False,
    ) -> None:
        """Optional hook: drop catalog dicts a batch job no longer needs.

        Default is a no-op. Concrete :class:`API` keeps matching descriptors
        and schema field-name sets, and drops ``_raw``.
        """

    def _extract_coordinate(
        self, data: dict, uuid: str, key: str, column: str
    ) -> Coordinate | None:

        if data is not None:
            mapped_col = self.map_column_names(uuid, key, [column])
            if mapped_col is None or len(mapped_col) == 0:
                return None
            # Translate to the correct column name for dataset
            val = data.get(mapped_col[0])

            if val is not None:
                return Coordinate(min=val.get("valid_min"), max=val.get("valid_max"))

        return None

    def normalize_to_0_360_if_needed(self, uuid: str, key: str, lon: float | None):
        """
        Normalize a longitude value to the range [0, 360], this happens with satellite data which is not [-180, 180]

        Parameters:
        lon (float): Longitude value (assume range -180, 180).

        Returns:
        float: Normalized longitude in [0, 360].
        """
        if lon is not None:
            if not -180 <= lon <= 180:
                raise TypeError(f"lon {lon} should be within -180, 180")

            desc: Descriptor = self.get_mapped_meta_data(uuid)[key]

            if desc is not None:
                if desc.lng.min == 0 and desc.lng.max == 360:
                    return lon + 180

        return lon

    @staticmethod
    def _extract_depth(data: dict) -> Depth | None:
        # We need to extract depth info
        depth = data.get("DEPTH")

        if depth is not None:
            return Depth(
                depth.get("valid_min"), depth.get("valid_max"), depth.get("units")
            )
        else:
            return None

    @staticmethod
    def normalize_lon(lon: float | None) -> float:
        if lon is None or -180 <= lon <= 180:
            return lon
        else:
            val = ((lon + 180) % 360) - 180
            # Handle special case where input 540 will become -180
            if val == -180 and lon > 180:
                return 180
            elif val == 180 and lon < -180:
                return -180
            else:
                return val

    @staticmethod
    def fix_encode_error_nested_dict(data):
        """
        The metadata may contain UTF-16 encode, this cause decode to json causing, source need to fix it
        but before that we need to work around the problem.
        :param data: Dict of dict where the content may have UTF-16
        :return: A clean dict with UTF-16 ignored
        """
        if isinstance(data, dict):
            return {
                key: BaseAPI.fix_encode_error_nested_dict(value)
                for key, value in data.items()
            }
        elif isinstance(data, list):
            return [BaseAPI.fix_encode_error_nested_dict(item) for item in data]
        elif isinstance(data, str):
            # Clean string by ignoring invalid surrogate characters
            return data.encode("utf-8", errors="ignore").decode("utf-8")
        else:
            return data

    @staticmethod
    def _calculate_chunk_sizes(
        sizes: Frozen[Hashable, int],
        dtype_size: int = 8,
        target_chunk_size_mb: float = 10,
    ) -> dict:
        """
        Calculate chunk sizes for each dimension to achieve a target chunk size in MB.

        Args:
            sizes: Dictionary of dimension names and their sizes (e.g., {'dim0': 388, 'dim1': 500, 'dim2': 500}).
            dtype_size: Size of the data type in bytes (e.g., 8 for float64, 4 for float32).
            target_chunk_size_mb: Target chunk size in MB (default: 50 MB).

        Returns:
            Dictionary of dimension names and their chunk sizes.
        """
        # Convert target chunk size to bytes
        target_chunk_size_bytes = target_chunk_size_mb * 1024 * 1024

        # Estimate available memory (use 50% of available RAM as a conservative limit)
        available_memory = psutil.virtual_memory().available * 0.5
        if target_chunk_size_bytes > available_memory:
            target_chunk_size_bytes = (
                available_memory / 10
            )  # Use 10% of available memory

        # Calculate total elements per chunk
        elements_per_chunk = target_chunk_size_bytes // dtype_size

        # Distribute elements across dimensions
        num_dims = len(sizes)
        if num_dims == 0:
            return {}

        # Start with equal distribution across dimensions
        dim_sizes = list(sizes.values())
        total_size = math.prod(dim_sizes)

        # Initialize chunk sizes
        chunk_sizes = {dim: size for dim, size in sizes.items()}

        if total_size <= elements_per_chunk:
            return chunk_sizes  # No chunking needed if dataset is small

        # Calculate chunk size per dimension (approximate equal split)
        elements_per_dim = int(elements_per_chunk ** (1 / num_dims))

        for dim, size in sizes.items():
            # Set chunk size to min of dimension size and calculated size
            chunk_sizes[dim] = min(size, max(1, elements_per_dim))

        # Adjust to ensure total chunk size is close to target
        current_elements = math.prod(chunk_sizes.values())
        if current_elements > elements_per_chunk:
            # Scale down largest dimension
            max_dim = max(sizes, key=lambda d: sizes[d])
            chunk_sizes[max_dim] = max(
                1, int(chunk_sizes[max_dim] * (elements_per_chunk / current_elements))
            )

        return chunk_sizes

    @staticmethod
    def zarr_to_dask_dataframe(
        dataset: xarray.Dataset,
        columns: Optional[List[str]] = None,
        chunks: Optional[Dict[str, int]] = None,
        target_chunk_size_mb: float = 200.0,
    ) -> ddf.DataFrame | None:
        """
        Convert an xarray Dataset to a Dask DataFrame with selected columns and adaptive chunking.

        This function handles large datasets efficiently by applying dynamic chunking based on
        the dimensions associated with the selected columns and automatically determining the
        number of partitions for the Dask DataFrame. Memory usage is kept within a target range
        (default: 200 MB per chunk). It works for any dataset with one or more dimensions in the
        selected columns, considering only the relevant dimensions for chunking and partitioning.
        All operations are lazy to avoid loading data into memory.

        Args:
            dataset: xarray.Dataset, potentially Zarr-backed.
            columns: List of variable names to select (default: all variables).
            chunks: Dictionary specifying chunk sizes for dimensions (e.g., {'dim1': 100}).
                    If None, chunk sizes are calculated automatically for dimensions in selected columns.
            target_chunk_size_mb: Target size for chunks in MB (default: 200 MB).

        Returns:
            dask.dataframe.DataFrame: DataFrame containing the specified columns, or None if dataset is empty.

        Raises:
            RuntimeError: If the dataset is not initialized.
            KeyError: If requested columns are not found in the dataset.
        """
        # Check if dataset is initialized
        if dataset is None:
            raise RuntimeError("Dataset not initialized")

        # Check if dataset is empty
        if not dataset.sizes or any(size == 0 for size in dataset.sizes.values()):
            return None

        # Get available variables
        available_columns = list(dataset.variables)

        # Use all variables if none specified
        columns = columns or available_columns

        # Validate requested columns
        if not all(col in available_columns for col in columns):
            missing_cols = [col for col in columns if col not in available_columns]
            raise KeyError(f"Columns {missing_cols} not found in {available_columns}")

        # Create a new Dataset with selected variables
        selected_data = {col: dataset[col] for col in columns}
        filtered_dataset = xarray.Dataset(selected_data)

        # Get dimensions associated with selected columns
        relevant_dims = set()
        for col in columns:
            relevant_dims.update(dataset[col].dims)
        relevant_dims = list(relevant_dims)

        # Get sizes of relevant dimensions
        dim_sizes = {dim: filtered_dataset.sizes.get(dim, 1) for dim in relevant_dims}

        # Apply chunking
        if chunks is None:
            # Estimate total size in bytes for selected data
            total_size_bytes = filtered_dataset.nbytes
            bytes_per_element = 8  # Assume float64 for estimation
            target_chunk_size_bytes = target_chunk_size_mb * 1e6
            target_elements = target_chunk_size_bytes // bytes_per_element

            # Calculate total elements
            total_elements = 1
            for size in dim_sizes.values():
                total_elements *= size

            # Calculate chunk sizes for relevant dimensions
            chunk_sizes = {}
            elements_per_chunk = min(target_elements, total_elements)
            if relevant_dims:
                # Distribute elements roughly evenly across relevant dimensions
                elements_per_dim = max(
                    1, int(elements_per_chunk ** (1 / len(relevant_dims)))
                )
                for dim in relevant_dims:
                    chunk_sizes[dim] = min(dim_sizes[dim], elements_per_dim)
            else:
                # Handle case where no dimensions are associated with selected columns
                chunk_sizes = {}
        else:
            # Apply user-specified chunks, but only for relevant dimensions
            chunk_sizes = {
                dim: size for dim, size in chunks.items() if dim in relevant_dims
            }

        filtered_dataset = filtered_dataset.chunk(chunk_sizes)

        # Estimate number of partitions based on chunking
        if relevant_dims:
            # Use the number of chunks along the first relevant dimension as a proxy
            first_dim = relevant_dims[0]
            dim_size = dim_sizes[first_dim]
            chunk_size = chunk_sizes.get(first_dim, dim_size)
            partition_size = max(1, dim_size // chunk_size)
        else:
            # For scalar variables, use a single partition
            partition_size = 1

        # Convert to Dask DataFrame
        df = filtered_dataset.to_dask_dataframe()

        # Reset index if coordinates are dimensions (to include them as columns)
        if any(dim in filtered_dataset.coords for dim in filtered_dataset.dims):
            df = df.reset_index()

        # Filter to requested columns
        df = df[columns]

        # Repartition the DataFrame to the estimated number of partitions
        # To cope with very restrict env, multiple partition by 2 to lower the memory
        if df.npartitions != partition_size:
            df = df.repartition(npartitions=partition_size * 2)

        return df


class API(BaseAPI):
    def __init__(self):
        # the ready flag used to check API status
        self._is_ready = False
        log.info("Init parquet data query instance")

        self._raw: Dict[str, Dict[str, Any]] = dict()
        self._cached_metadata: Dict[str, Dict[str, Descriptor]] = dict()
        # Top-level schema field names per dataset — enough for map_column_names
        # without retaining full compressed schemas in memory.
        self._schema_keys: Dict[str, Dict[str, frozenset[str]]] = dict()
        # Names in _schema_keys that are hive partition keys, not real columns.
        # Kept separate so _schema_keys stays a slim name-only set: holding the
        # full type per column nearly doubles it, this adds ~11%.
        self._partition_keys: Dict[str, Dict[str, frozenset[str]]] = dict()
        # Only three distinct partition-key sets exist across the whole
        # catalog, so share one frozenset object between datasets.
        self._partition_key_pool: Dict[frozenset[str], frozenset[str]] = dict()

        # UUID to metadata mapper
        # self._instance = DataQuery.GetAodn()
        self._instance = CODataRegistry()
        self._metadata: Metadata | None = None

    def destroy(self):
        log.info("Destroying API instance")
        """
        Delete the temp file if it exists, this make sure Ngnix report something
        invalid and AWS knew process ends
        """
        if os.path.exists(HEALTH_JSON):
            try:
                os.remove(HEALTH_JSON)
            except OSError as e:
                # Do nothing as we end process
                pass

    async def async_initialize_metadata(self):
        # Use ThreadPoolExecutor to run blocking calls in a separate thread
        loop = asyncio.get_event_loop()
        with ThreadPoolExecutor() as executor:
            # Schedule the blocking calls in a thread
            await loop.run_in_executor(executor, lambda: self.initialize_metadata())

    def initialize_metadata(self):
        # Create the directory if it doesn't exist
        os.makedirs(os.path.dirname(HEALTH_JSON), exist_ok=True)

        """Write health status"""
        with open(HEALTH_JSON, "w") as f:
            f.write('{"status":"STARTING","status_code":200}')

        """Helper method to run blocking initialization tasks."""
        self._metadata = self._instance.get_metadata()
        self.refresh_uuid_dataset_map()

        # Drop the aodn Metadata object *and* its lru_cached catalog. Setting
        # ``_metadata = None`` alone is not enough: ``Metadata.metadata_catalog``
        # is ``@lru_cache(maxsize=None)`` on the class, which pins every
        # (instance, full catalog dict) for the process lifetime.
        self._release_library_metadata_cache()
        self._log_retained_metadata_size("after init")

        process = psutil.Process()
        rss_mb = process.memory_info().rss / (1024 * 1024)
        vms_mb = process.memory_info().vms / (1024 * 1024)
        log.info(
            f"Done init. Memory usage: RSS = {rss_mb:.2f} MB, VMS = {vms_mb:.2f} MB"
        )
        # init finalised, set as ready
        self._is_ready = True

        with open(HEALTH_JSON, "w") as f:
            f.write('{"status":"UP","status_code":200}')

    def _release_library_metadata_cache(self) -> None:
        """Free the cloud-optimised Metadata catalog held after init/refresh."""
        md = self._metadata
        if md is None:
            return

        # Instance attribute populated in Metadata.__init__
        if isinstance(getattr(md, "catalog", None), dict):
            md.catalog.clear()
            md.catalog = None

        # Class-level lru_cache retains Metadata instances + catalogs otherwise.
        catalog_fn = getattr(type(md), "metadata_catalog", None)
        cache_clear = getattr(catalog_fn, "cache_clear", None)
        if callable(cache_clear):
            cache_clear()
            log.info("Cleared aodn Metadata.metadata_catalog lru_cache")

        self._metadata = None
        gc.collect()

    def _log_retained_metadata_size(self, label: str) -> None:
        raw_bytes = sum(
            len(blob) for datasets in self._raw.values() for blob in datasets.values()
        )
        n_datasets = sum(len(ds) for ds in self._cached_metadata.values())
        n_schema = sum(len(ds) for ds in self._schema_keys.values())
        log.info(
            "[memory] %s: datasets=%s schema_key_sets=%s _raw_compressed=%.1f MB",
            label,
            n_datasets,
            n_schema,
            raw_bytes / (1024 * 1024),
        )

    def release_memory_for_batch(
        self,
        *,
        keep_uuid: str | None = None,
        keep_suffix: str | None = None,
        drop_instance: bool = False,
    ) -> None:
        """Drop catalog dicts this batch job does not need.

        Always drops ``_raw`` (compressed schemas). Keeps descriptors,
        schema field-name sets, and partition-key sets that match:

        * ``keep_uuid`` — only this uuid (zarr subset; every dataset on it
          so ``collection_has_multi_datasets`` stays correct).
        * ``keep_suffix`` — only names with this suffix (PMTiles: ``.parquet``).

        ``drop_instance`` is True when the job does not load data through
        GetAodn (PMTiles uses DuckDB/S3). False when the zarr store is
        still needed.
        """
        if keep_uuid is not None and keep_uuid not in self._cached_metadata:
            log.warning(
                "batch memory trim: uuid=%s not in cached metadata, "
                "leaving catalog as-is",
                keep_uuid,
            )
            return

        kept_cached: Dict[str, Dict[str, Descriptor]] = {}
        kept_schema: Dict[str, Dict[str, frozenset[str]]] = {}
        kept_partitions: Dict[str, Dict[str, frozenset[str]]] = {}

        for uuid, datasets in self._cached_metadata.items():
            if keep_uuid is not None and uuid != keep_uuid:
                continue
            kept = {
                name: desc
                for name, desc in datasets.items()
                if keep_suffix is None or name.endswith(keep_suffix)
            }
            if not kept:
                continue
            kept_cached[uuid] = kept
            src_keys = self._schema_keys.get(uuid, {})
            kept_schema[uuid] = {
                name: src_keys[name] for name in kept if name in src_keys
            }
            # Must survive the trim: map_column_names needs it to keep
            # rejecting partition keys.
            src_partitions = self._partition_keys.get(uuid, {})
            kept_partitions[uuid] = {
                name: src_partitions[name] for name in kept if name in src_partitions
            }

        self._cached_metadata = kept_cached
        self._schema_keys = kept_schema
        self._partition_keys = kept_partitions
        self._raw.clear()
        if drop_instance:
            self._instance = None
        self._release_library_metadata_cache()
        self._log_retained_metadata_size("after batch catalog trim")

        process = psutil.Process()
        rss_mb = process.memory_info().rss / (1024 * 1024)
        log.info(
            "Batch catalog trim complete. RSS = %.2f MB "
            "(keep_uuid=%s keep_suffix=%s drop_instance=%s)",
            rss_mb,
            keep_uuid,
            keep_suffix,
            drop_instance,
        )

    def get_api_status(self) -> bool:
        # used for checking if the API instance is ready
        return self._is_ready

    def get_aodn_instance(self):
        return self._instance

    # Do not use cache, so that we can refresh it again
    def refresh_uuid_dataset_map(self):

        cached_catalog = self._metadata.catalog
        # A map contains dataset name and Metadata class, which is not
        # so useful in our case, we need UUID.
        # Prefer the catalog already built in Metadata.__init__ — calling
        # metadata_catalog_uncached() again would double peak memory (second
        # full catalog from S3) for the same data.
        catalog = getattr(self._metadata, "catalog", None)
        if not isinstance(catalog, dict):
            catalog = self._metadata.metadata_catalog_uncached()
        if catalog == {}:
            log.error("Metadata catalog from cloud-optimised lib is empty.")

        # Metadata_catalog_uncached() is not working for external data resources right now.
        # So we use the cached catalog which is working for all data sources, and merge with the uncached one
        catalog = cached_catalog | catalog
        for key in catalog:
            uuid = None
            try:
                data = catalog.get(key)
                uuid = API.get_metadata_uuid(data)

                if uuid is not None and uuid != "":
                    log.info("Adding uuid " + uuid + " name " + key)
                    if uuid not in self._raw:
                        self._raw[uuid] = dict()
                    # Save memory compress the content
                    self._raw[uuid][key] = zlib.compress(
                        json.dumps(data).encode("utf-8")
                    )
                    # Field names alone are enough for map_column_names lookups.
                    if uuid not in self._schema_keys:
                        self._schema_keys[uuid] = dict()
                    self._schema_keys[uuid][key] = frozenset(data.keys())

                    if uuid not in self._partition_keys:
                        self._partition_keys[uuid] = dict()
                    self._partition_keys[uuid][key] = self._intern_partition_keys(
                        API._extract_partition_keys_from_schema(data)
                    )

                    if uuid not in self._cached_metadata:
                        self._cached_metadata[uuid] = dict()
                    # We can add directly because the dict() created
                    self._cached_metadata[uuid][key] = Descriptor(
                        uuid=uuid,
                        dname=key,
                        href=f"https://{DataQuery.BUCKET_OPTIMISED_DEFAULT}.s3.ap-southeast-2.amazonaws.com/{key}",
                        lat=self._extract_coordinate(
                            data, uuid, key, STR_LATITUDE_UPPER_CASE
                        ),
                        lng=self._extract_coordinate(
                            data, uuid, key, STR_LONGITUDE_UPPER_CASE
                        ),
                        depth=BaseAPI._extract_depth(data),
                    )
                else:
                    log.error("Missing UUID entry for dataset " + key)
            except Exception as e:
                log.error(
                    "Failed to refresh UUID dataset map for dataset=%s uuid=%s. Error: %s",
                    key,
                    uuid,
                    e,
                )

    @overload
    def get_mapped_meta_data(self, uuid: None) -> Dict[str, Dict[str, Descriptor]]: ...

    @overload
    def get_mapped_meta_data(self, uuid: str) -> Dict[str, Descriptor]: ...

    def get_mapped_meta_data(
        self, uuid: str | None
    ) -> Dict[str, Descriptor] | Dict[str, Dict[str, Descriptor]]:
        if uuid is None:
            # Full catalog: uuid -> dataset_name -> Descriptor
            return self._cached_metadata

        value = self._cached_metadata.get(uuid)
        if value is not None:
            return value
        return {"not_exist": Descriptor(uuid=uuid)}

    def get_dataset_variables(self) -> Dict[str, Dict[str, frozenset[str]]]:
        """The ``uuid -> dataset_name -> frozenset(field names)`` index.

        Cheap counterpart to get_raw_meta_data: never decompresses the raw
        catalogue, which is what makes it usable for whole-catalogue scans
        such as tiler product discovery. Live internal index, not a copy —
        treat as read-only and as a snapshot of the moment it was read.
        """
        return self._schema_keys

    def iter_zarr_dataset_variables(
        self,
    ) -> Iterator[Tuple[str, str, frozenset[str]]]:
        """Yield (uuid, dataset_name, variable_names) for every zarr dataset
        captured at init, skipping Parquet entries so callers matching zarr
        variable specs (e.g. tiler product discovery) don't have to filter
        dataset_name themselves.

        variable_names is every top-level field name minus
        "global_attributes" — every remaining key is a real zarr
        variable/coordinate name. Reuses the already-fetched _schema_keys
        index rather than calling self._instance.get_metadata() again, which
        would re-trigger a full S3 catalog scan (see
        _release_library_metadata_cache).
        """
        for uuid, datasets in self._schema_keys.items():
            for dname, field_names in datasets.items():
                if not dname.endswith(".zarr"):
                    continue
                yield uuid, dname, field_names - {"global_attributes"}

    def get_raw_meta_data(self, uuid: str) -> Dict[str, Any]:
        value = self._raw.get(uuid)

        if value is not None:
            decompressed = {
                key: json.loads(zlib.decompress(val).decode("utf-8"))
                for key, val in value.items()
            }
            return BaseAPI.fix_encode_error_nested_dict(decompressed)
        else:
            return dict()

    """
    Given a time range, we find if this uuid temporal cover the whole range
    """

    def _source_temporal_extent(
        self, ds: DataQuery.DataSource, uuid: str, key: str
    ) -> Tuple[pd.Timestamp, pd.Timestamp]:
        """Read min/max time from the cloud-optimised source.

        Parquet extent lookup needs the mapped time column (e.g.
        ``_temporal_extent``). Zarr does not take that argument.
        """
        if isinstance(ds, ParquetDataSource):
            _, _, time_varname = self.resolve_dim_names(uuid, key)
            return ds.get_temporal_extent(time_varname=time_varname)
        return ds.get_temporal_extent()

    def has_data(
        self, uuid: str, key: str, start_date: pd.Timestamp, end_date: pd.Timestamp
    ):
        md: Dict[str, Descriptor] | None = self._cached_metadata.get(uuid)
        if md is not None and md[key] is not None:
            ds: DataQuery.DataSource = self._instance.get_dataset(md[key].dname)
            tes, tee = self._source_temporal_extent(ds, uuid, key)
            return start_date <= tes and tee <= end_date
        return False

    def get_temporal_extent(
        self, uuid: str, key: str
    ) -> Tuple[pd.Timestamp | None, pd.Timestamp | None]:
        md: Dict[str, Descriptor] | None = self._cached_metadata.get(uuid)
        if md is not None:
            # Zarr only needs the time coordinate here. chunks="auto" builds a
            # dask graph over every stored chunk of the store (about 45s for
            # satellite_ghrsst_l3s) before that coordinate can be read.
            chunks = None if key.endswith(".zarr") else "auto"
            ds: DataQuery.DataSource = self._instance.get_dataset(md[key].dname, chunks)
            try:
                start_date, end_date = self._source_temporal_extent(ds, uuid, key)

                if start_date is not None:
                    start_date = start_date.replace(
                        hour=0, minute=0, second=0, microsecond=0, nanosecond=0
                    )

                if end_date is not None:
                    # Some dataset has future date, we need to do a safety check
                    if end_date.tzinfo is None:
                        now_compare = pd.Timestamp.now()
                    else:
                        now_compare = pd.Timestamp.now(tz="UTC")
                        end_date = end_date.tz_convert("UTC")

                    end_date = end_date.replace(
                        hour=23,
                        minute=59,
                        second=59,
                        microsecond=999999,
                        nanosecond=999,
                    )

                    if end_date > now_compare:
                        end_date = now_compare
                return start_date, end_date
            except ValueError as e:
                return None, None
        else:
            return None, None

    @staticmethod
    def _extract_partition_keys_from_schema(data: dict) -> frozenset[str]:
        """Names in a dataset's **schema** that are hive partition keys. NOT the one in the dataframe of parquet

        Identified by long_name, the only partition marker the cloud-optimised
        catalog keeps (the ``@partitioning:`` source tag is stripped upstream).
        """

        def _is_partition(name: str, field: dict) -> bool:
            if field.get("long_name") in PARTITION_KEY_LONG_NAMES:
                return True
            # Older metadata has no long_name. Fall back to the reserved name,
            # but only when the declared type is not temporal.
            return name in PARTITION_KEY_NAMES and not str(
                field.get("type", "")
            ).startswith("timestamp")

        return frozenset(
            name
            for name, field in data.items()
            if isinstance(field, dict) and _is_partition(name, field)
        )

    def _intern_partition_keys(self, keys: frozenset[str]) -> frozenset[str]:
        return self._partition_key_pool.setdefault(keys, keys)

    def get_partition_keys(self, uuid: str, key: str) -> frozenset[str]:
        return self._partition_keys.get(uuid, {}).get(key, frozenset())

    def map_column_names(
        self, uuid: str, key: str, columns: list[str] | None
    ) -> list[str] | None:

        if columns is None:
            return columns

        # Prefer the slim field-name set (always populated at init). Fall back
        # to full raw metadata when schema keys are absent (older/partial state).
        field_names = self._schema_keys.get(uuid, {}).get(key)
        if field_names is None:
            field_names = self.get_raw_meta_data(uuid)[key]

        # A hive partition key carries unix seconds, not real values, so it must
        # never win a lookup even though it sits in the schema like a column
        # (issue 9144: "timestamp" was matching TIME and giving a 1970 extent).
        partition_keys = self.get_partition_keys(uuid, key)

        columns_map = Config.get_config().get_column_name_mapping()
        output = list()
        for column in columns:
            # If the column name can map to target data source column name
            if column.casefold() in columns_map:
                candidates = columns_map.get(column.casefold())
                if candidates is not None:
                    for candidate in candidates:
                        if candidate in field_names and candidate not in partition_keys:
                            output.append(candidate)
                            break
                    else:
                        # None of the mapped candidates exists as a real column. For an
                        # optional axis like TIME this is legitimate (timeless dataset),
                        # so log ignore this error.
                        if column != "TIME":
                            log.error(
                                f"Column {column} is mapped to {candidates} but not in the metadata. "
                                f"Please check this dataset (uuid: {uuid}) if it is correct."
                            )
            else:
                output.append(column)

        return output

    def get_datasource(
        self, uuid: str, key: str, chunks: dict | str | int | None = "auto"
    ) -> Optional[DataQuery.DataSource] | None:
        mds: Dict[str, Descriptor] | None = self._cached_metadata.get(uuid)
        if mds is not None and key in mds:
            md = mds[key]
            if md is not None:
                ds: DataQuery.DataSource | None = self._instance.get_dataset(
                    md.dname, chunks
                )
                return ds
        else:
            return None

    def _naive_utc_range(self, date_start, date_end):
        """UTC timestamps with tz removed, the form pyarrow time filters compare.

        Missing endpoints default to the last 10 days through the end of today.
        A naive timestamp is rejected: the caller has to say which zone it is.
        """
        if date_start is None:
            date_start = (pd.Timestamp.now() - timedelta(days=10)).tz_convert("UTC")
        else:
            if date_start.tz is None:
                raise ValueError("Missing timezone info in date_start")
            date_start = pd.to_datetime(date_start).tz_convert(timezone.utc)

        if date_end is None:
            date_end = (
                pd.Timestamp.now() + pd.offsets.Day(1) - pd.offsets.Nano(1)
            ).tz_convert("UTC")
        else:
            if date_end.tzinfo is None:
                raise ValueError("Missing timezone info in date_end")
            date_end = date_end.tz_convert(timezone.utc)

        if date_start.tz is not None:
            date_start = date_start.tz_localize(None)
        if date_end.tz is not None:
            date_end = date_end.tz_localize(None)
        return date_start, date_end

    def _read_parquet_with_typed_time(
        self,
        ds: ParquetDataSource,
        time_column: TimeColumn,
        date_start: pd.Timestamp,
        date_end: pd.Timestamp,
        lat_min,
        lat_max,
        lon_min,
        lon_max,
        lat_varname: Optional[str],
        lon_varname: Optional[str],
        scalar_filter: Optional[dict],
        columns: Optional[list[str]],
    ) -> pd.DataFrame:
        """Same read as ParquetDataSource.get_data, but with a type-aware time filter.

        Only the time filter differs: its literal follows the type the column is
        stored as, so a string time column (e.g. date_hour_UTC) compares against
        a string instead of raising ArrowNotImplementedError. The bbox filter and
        the sort come from the library path so both paths return the same frame.
        """
        dataset = ds.dataset
        data_filter = typed_time_filter(
            dataset,
            time_column,
            date_start,
            date_end,
            lat_min,
            lat_max,
            lon_min,
            lon_max,
            lat_varname,
            lon_varname,
            scalar_filter,
        )

        log.info(
            "Scanning parquet [%s → %s] on %s (this may take a while)",
            date_start,
            date_end,
            time_column.name,
        )
        started = time.monotonic()
        df = dataset.to_table(filter=data_filter, columns=columns).to_pandas()
        log.info(
            "Finished parquet scan on %s: %s rows in %.1fs",
            time_column.name,
            len(df),
            time.monotonic() - started,
        )

        # Requested columns may leave the time column out, same guard as get_data.
        if time_column.name in df.columns:
            df = df.sort_values(by=time_column.name).reset_index(drop=True)
        return df

    @time_it
    def get_dataset(
        self,
        uuid: str,
        key: str,
        date_start: pd.Timestamp = None,
        date_end: pd.Timestamp = None,
        lat_min=None,
        lat_max=None,
        lon_min=None,
        lon_max=None,
        scalar_filter=None,
        columns: list[str] = None,
    ) -> Optional[ddf.DataFrame]:
        """
        Get the data by calling cloud optimized data library aodn_cloud_optimised
        :param uuid: The UUID of the dataset
        :param key: Each UUID may have more than one dataset, this key is use to select the dataset you need
        :param date_start: Filter by start date
        :param date_end: Filter by end date
        :param lat_min: Filter by min lat, assume -90, 90
        :param lat_max: Filter by max lat, assume -90, 90
        :param lon_min: Filter by min lon, assume -180, 180
        :param lon_max: Filter by max lon, assume -180, 180
        :param scalar_filter: Additional filter not support by the argument
        :param columns: The column include in the return result, this is used to reduce unnecessary data flow
        :return: The dataset, noted zarr and parquest return different data type.
        """
        ds = self.get_datasource(uuid, key)

        if ds is not None:
            # pyarrow compares naive datetimes. Normalise to UTC, then drop the tz.
            date_start, date_end = self._naive_utc_range(date_start, date_end)

            # First, make sure lon is [-180, 180], some map application allow > 180
            lon_min = BaseAPI.normalize_lon(lon_min)
            lon_max = BaseAPI.normalize_lon(lon_max)

            # Now depends on dataset, especially satellite have convention [0,360] inside data
            # so we need to map it back to dataset specific coordinate
            lon_min = self.normalize_to_0_360_if_needed(uuid, key, lon_min)
            lon_max = self.normalize_to_0_360_if_needed(uuid, key, lon_max)

            try:
                # All precision to nanosecond
                if isinstance(ds, ParquetDataSource):
                    # map variable names
                    lat_varname, lon_varname, time_varname = self.resolve_dim_names(
                        uuid, key
                    )

                    # A requested date range is ignored when the dataset has no
                    # temporal extent (e.g. aggregated_seagrass_nonqc).
                    temporal_start, temporal_end = self.get_temporal_extent(uuid, key)
                    if temporal_start is None and temporal_end is None:
                        log.info(
                            "Dataset %s/%s has no temporal extent; "
                            "ignoring date range %s to %s",
                            uuid,
                            key,
                            date_start,
                            date_end,
                        )
                        query_start = None
                        query_end = None
                        query_time_varname = None
                    else:
                        query_start = (
                            f"{date_start.strftime('%Y-%m-%d %H:%M:%S.%f')}"
                            f"{date_start.nanosecond:03d}"
                        )
                        query_end = (
                            f"{date_end.strftime('%Y-%m-%d %H:%M:%S.%f')}"
                            f"{date_end.nanosecond:03d}"
                        )
                        query_time_varname = time_varname

                    time_column = (
                        resolve_time_column(ds.dataset, query_time_varname)
                        if query_time_varname is not None
                        else None
                    )

                    if time_column is not None and not time_column.is_timestamp:
                        # get_data compares the time column against a
                        # pd.Timestamp, which pyarrow cannot do for a string
                        # column. Read it here instead, with a literal that
                        # matches the stored type.
                        result = self._read_parquet_with_typed_time(
                            ds,
                            time_column,
                            date_start,
                            date_end,
                            lat_min,
                            lat_max,
                            lon_min,
                            lon_max,
                            lat_varname,
                            lon_varname,
                            scalar_filter,
                            self.map_column_names(uuid, key, columns),
                        )
                    else:
                        log.info(
                            "Scanning parquet via library get_data for %s/%s "
                            "[%s → %s] (this may take a while)",
                            uuid,
                            key,
                            date_start,
                            date_end,
                        )
                        # Accuracy to nanoseconds
                        result = ds.get_data(
                            query_start,
                            query_end,
                            lat_min,
                            lat_max,
                            lon_min,
                            lon_max,
                            scalar_filter,
                            self.map_column_names(uuid, key, columns),
                            lat_varname=lat_varname,
                            lon_varname=lon_varname,
                            time_varname=query_time_varname,
                        )

                    return ddf.from_pandas(
                        result, npartitions=None, chunksize=None, sort=True
                    )
            except (ValueError, TypeError, IndexError, KeyError) as e:
                err_msg = str(e)
                # Some datasets (particularly secondary ones under a shared UUID)
                # have degenerate TIME coordinates (all-NaN or non-monotonic).
                # The upstream library raises this pandas slicing error in those cases.
                # Handle gracefully by returning no data instead of failing the request.
                if (
                    "non-monotonic" in err_msg
                    or "DatetimeIndex" in err_msg
                    or "partial slicing" in err_msg
                ):
                    log.warning(
                        "Dataset has unusable TIME coordinate, returning empty result for %s/%s: %s",
                        uuid,
                        key,
                        err_msg,
                    )
                    return None
                log.error(f"Error when query ds.get_data: {e}")
                raise e
            except Exception as v:
                log.error(f"Error when query ds.get_data: {v}")
                raise v
        else:
            return None

    def iter_parquet_batches(
        self,
        uuid: str,
        key: str,
        date_start: pd.Timestamp = None,
        date_end: pd.Timestamp = None,
        lat_min=None,
        lat_max=None,
        lon_min=None,
        lon_max=None,
        scalar_filter=None,
        columns: list[str] = None,
        batch_size: int = PARQUET_BATCH_ROWS,
    ) -> Iterator[pa.RecordBatch]:
        """Same rows as `get_dataset` for a parquet key, one batch at a time.

        `get_dataset` materialises the whole window with `ParquetDataSource.get_data`
        (`to_table` then `to_pandas`) and then copies it into a dask frame. A
        single month of argo over a wide bbox reaches the 8 GB task limit inside
        that call, before the subset writer starts. This scanner applies the
        same time, bbox, and scalar filter and yields bounded batches instead.
        """
        ds = self.get_datasource(uuid, key)
        if ds is None or not isinstance(ds, ParquetDataSource):
            return iter(())

        date_start, date_end = self._naive_utc_range(date_start, date_end)
        lon_min = BaseAPI.normalize_lon(lon_min)
        lon_max = BaseAPI.normalize_lon(lon_max)
        lon_min = self.normalize_to_0_360_if_needed(uuid, key, lon_min)
        lon_max = self.normalize_to_0_360_if_needed(uuid, key, lon_max)

        lat_varname, lon_varname, time_varname = self.resolve_dim_names(uuid, key)
        temporal_start, temporal_end = self.get_temporal_extent(uuid, key)
        if temporal_start is None and temporal_end is None:
            log.info(
                "Dataset %s/%s has no temporal extent; " "ignoring date range %s to %s",
                uuid,
                key,
                date_start,
                date_end,
            )
            query_start = None
            query_end = None
            query_time_varname = None
        else:
            query_start = (
                f"{date_start.strftime('%Y-%m-%d %H:%M:%S.%f')}"
                f"{date_start.nanosecond:03d}"
            )
            query_end = (
                f"{date_end.strftime('%Y-%m-%d %H:%M:%S.%f')}"
                f"{date_end.nanosecond:03d}"
            )
            query_time_varname = time_varname

        time_column = (
            resolve_time_column(ds.dataset, query_time_varname)
            if query_time_varname is not None
            else None
        )
        mapped_columns = self.map_column_names(uuid, key, columns)
        dataset = ds.dataset
        data_filter = parquet_data_filter(
            dataset,
            time_column=time_column,
            date_start=date_start,
            date_end=date_end,
            query_start=query_start,
            query_end=query_end,
            time_varname=query_time_varname,
            lat_min=lat_min,
            lat_max=lat_max,
            lon_min=lon_min,
            lon_max=lon_max,
            lat_varname=lat_varname,
            lon_varname=lon_varname,
            scalar_filter=scalar_filter,
        )

        log.info(
            "Scanning parquet in batches of %s rows for %s/%s [%s → %s]",
            batch_size,
            uuid,
            key,
            date_start,
            date_end,
        )
        return scan_parquet_batches(dataset, data_filter, mapped_columns, batch_size)

    def estimate_datasets_size(
        self,
        uuid: str,
        keys: list[str] | None = None,
        start_date: str = NON_SPECIFIED,
        end_date: str = NON_SPECIFIED,
        multi_polygon=None,
        columns: list[str] | None = None,
        output_format: str | None = None,
        cancellation: Optional[Cancellation] = None,
    ) -> Optional[dict]:
        """
        Estimate the total download size across one or more keys of a dataset.

        The request is interpreted by the same resolve_subset_request the batch
        download uses (key expansion, date defaults + extent trim, bboxes), or
        for original_netcdfs keys, by estimate_original_netcdfs.

        A key that cannot produce output_format (e.g. geotiff on non-gridded
        data, csv on a zarr key) is skipped and reported in the notes instead
        of failing the whole request. A parquet key with no usable pre-built
        index is not skipped: it fails the request, so the user sees why.

        :param uuid:
        :param output_format:
        :param columns:
        :param multi_polygon:
        :param end_date:
        :param start_date:
        :param keys:
        :param cancellation: set when the SSE client disconnects; None outside an
            SSE request (batch jobs, tests), which disables the checkpoints
        :return: aggregated estimate dict, or None if no requested key exists
        :raises ValueError: if output_format is none or not supported, the
            dates are unparseable, or NO requested key can produce the format
        :raises EstimationIndexUnavailableError: if a parquet key has no usable
            pre-built index
        :raises ClientGoneError: if the client disconnected
        """
        if output_format is None or output_format not in SUPPORTED_OUTPUT_FORMATS:
            raise ValueError(
                f"output_format must be one of {sorted(SUPPORTED_OUTPUT_FORMATS)}, "
                f"got '{output_format}'"
            )

        if keys is not None and ORIGINAL_NETCDF_KEY in keys:
            return estimate_original_netcdfs(
                uuid, start_date, end_date, multi_polygon, output_format, cancellation
            )

        resolved_subset_request = resolve_subset_request(
            api=self,
            uuid=uuid,
            keys=keys,
            start_date_str=start_date,
            end_date_str=end_date,
            multi_polygon=multi_polygon,
            columns=columns,
            # Estimation only: the dates may come from the pre-built index
            # sidecar. Every download caller of resolve_subset_request passes
            # no provider and keeps the live scan.
            extent_provider=sidecar_extent_provider(self, output_format),
        )

        per_key: list[dict] = []
        missing: list[str] = []
        unsupported: list[str] = []
        for key in resolved_subset_request.keys:
            # One key can take minutes, so stop between keys as well as inside them.
            raise_if_client_gone(cancellation)
            try:
                single = estimate_single_key_size(
                    self,
                    key,
                    resolved_subset_request,
                    output_format=output_format,
                    cancellation=cancellation,
                )
            except ValueError as e:
                # This key cannot download as output_format; skip it so the
                # other keys still get an estimate. Only ValueError - real
                # failures (S3, network) must still fail the request.
                log.warning("size estimate skipped for %s/%s: %s", uuid, key, e)
                unsupported.append(key)
                continue
            if single is None:
                missing.append(key)
                continue
            per_key.append(single)

        if not per_key:
            if unsupported:
                raise ValueError(
                    f"'{output_format}' export not possible for any requested "
                    f"key of {uuid}: {unsupported}"
                )
            # No requested key exists in this dataset -> 404 at the route.
            return None

        notes: list[str] = []
        if missing:
            notes.append(f"keys not found and skipped: {missing}")
        if unsupported:
            notes.append(
                f"keys skipped ('{output_format}' not possible): {unsupported}"
            )
        if len(per_key) > 1:
            notes.append(f"summed {len(per_key)} keys")

        # Todo: we may not need so many fields, but keep it for now for debugging
        return {
            "uuid": uuid,
            "keys": [r["key"] for r in per_key],
            "format": output_format,
            "estimated_uncompressed_bytes": sum(
                r["estimated_uncompressed_bytes"] for r in per_key
            ),
            "estimated_output_bytes": sum(r["estimated_output_bytes"] for r in per_key),
            "notes": "; ".join(notes),
            "per_key": per_key,
        }

    # TODO potential issue with UUID to dataset not 1 to 1
    @staticmethod
    def get_notebook_from(uuid: str) -> str:
        return get_notebook_url(uuid)

    @staticmethod
    def get_metadata_uuid(data: dict) -> str | None:
        if data.get("dataset_metadata") is not None:
            # For parquet data, uuid is found in here
            return data.get("dataset_metadata").get("metadata_uuid")
        elif data.get("global_attributes") is not None:
            # For zarr data, uuid is found in here
            ga = data.get("global_attributes")
            return data.get("global_attributes").get("metadata_uuid")
        else:
            return None
