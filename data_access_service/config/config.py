import logging.config
import os
import tempfile
from enum import Enum
from pathlib import Path
from threading import Lock
from typing import Dict, List, Optional

import boto3
import yaml
from botocore.client import BaseClient
from dotenv import load_dotenv

from data_access_service.models.cache_types import CacheConfig
from data_access_service.models.co_datasource.csiro.csiro_types import CsiroConfig
from data_access_service.models.duckdb_types import DuckDBTuningConfig
from data_access_service.models.estimation_types import (
    EstimationIndexConfig,
    EstimationReadDuckDBConfig,
)
from data_access_service.models.pmtiles_types import (
    HexLayerSpec,
    PmtilesGenerationConfig,
    TimeGroupBy,
)
from data_access_service.models.data_index_types import DataIndexConfig
from data_access_service.models.sites_types import SitesConfig
from data_access_service.models.tiler_types import (
    TilerApiConfig,
    TilerBatchConfig,
    TilerBatchVariableCustomisation,
    TilerBatchDuckDBConfig,
    TilerDuckDBConfig,
)
from data_access_service.models.zarr_chunking_types import ZarrChunkingConfig


class EnvType(Enum):
    DEV = "dev"
    TESTING = "testing"
    EDGE = "edge"
    STAGING = "staging"
    PRODUCTION = "prod"
    DR_PRODUCTION = "dr-production"


class Config:
    DEBUG = True
    LOGLEVEL = logging.DEBUG
    BASE_URL = "/api/v1/das"

    # Singleton storage and lock
    _instances = {}  # Dictionary to store single instances per EnvType
    _lock = Lock()  # Thread-safe lock for singleton initialization

    def __init__(self):
        load_dotenv()
        self.config = None
        self.s3 = None
        self.ses = None
        self.batch = None
        self.duckdb_maxmem = None

    @staticmethod
    def load_config(file_path: str):
        current_dir = Path(__file__)
        resolved_file_path = current_dir.resolve().parent.parent.parent / file_path
        with open(resolved_file_path, "r") as file:
            config = yaml.safe_load(file)
        return config

    @staticmethod
    def _deep_merge(base: Dict, override: Dict) -> Dict:
        """Deep merge override dict into a copy of base. Nested dicts are merged recursively; lists/scalars are replaced by override values."""
        if not isinstance(base, dict):
            base = {}
        if not isinstance(override, dict):
            override = {}
        result = dict(base)
        for key, value in override.items():
            if (
                key in result
                and isinstance(result[key], dict)
                and isinstance(value, dict)
            ):
                result[key] = Config._deep_merge(result[key], value)
            else:
                result[key] = value
        return result

    @staticmethod
    def load_merged_config(base_path: str, override_path: str):
        """Load base config then deep-merge the env/override config on top."""
        base = Config.load_config(base_path) or {}
        override = Config.load_config(override_path) or {}
        return Config._deep_merge(base, override)

    @staticmethod
    def resolve_profile(profile: EnvType = None) -> EnvType:
        """Resolve the active profile, falling back to env detection when not given."""
        if profile is None:
            if os.getenv("PYTEST_CURRENT_TEST") is not None:
                # User do not specify profile but running pytest so it must be testing
                profile = EnvType.TESTING
            else:
                profile = EnvType(os.getenv("PROFILE", EnvType.DEV))
        return profile

    @staticmethod
    def is_profile_in(*env_types: EnvType) -> bool:
        """True if the current active profile is one of the given EnvTypes."""
        return Config.resolve_profile() in env_types

    @staticmethod
    def get_config(profile: EnvType = None):
        profile = Config.resolve_profile(profile)

        # Use lock to ensure thread-safe singleton instantiation
        with Config._lock:
            # Check if instance exists for the given profile
            if profile not in Config._instances:
                print(f"Env profile is : {profile}")
                match profile:
                    case EnvType.PRODUCTION:
                        Config._instances[profile] = ProdConfig()
                    case EnvType.DR_PRODUCTION:
                        Config._instances[profile] = DrProductionConfig()
                    case EnvType.EDGE:
                        Config._instances[profile] = EdgeConfig()
                    case EnvType.STAGING:
                        Config._instances[profile] = StagingConfig()
                    case EnvType.TESTING:
                        Config._instances[profile] = IntTestConfig()
                    case _:
                        Config._instances[profile] = DevConfig()
            return Config._instances[profile]

    @staticmethod
    def get_temp_folder(job_id: str) -> str:
        return tempfile.mkdtemp(suffix=job_id)

    def get_s3_client(self) -> BaseClient:
        return self.s3

    def get_ses_client(self) -> BaseClient:
        return self.ses

    def get_batch_client(self) -> BaseClient:
        return self.batch

    def get_subsetting_bucket_name(self):
        name_env = os.getenv("AWS_S3_BUCKET_NAME_SUBSETTING")
        if name_env:
            return name_env

        if self.config is None:
            return None
        val = self.config["aws"]["s3"]["bucket_name"]["subsetting"]
        return val.strip() if isinstance(val, str) else val

    def get_datavis_data_bucket_name(self):
        if self.config is None:
            return None
        val = self.config["aws"]["s3"]["bucket_name"]["datavis_data"]
        return val.strip() if isinstance(val, str) else val

    def get_job_queue_name(self):
        """
        Env name cannot start with AWS_BATCH_ as it is reserve and will never work
        :return: The job definition
        """
        name_env = os.getenv("DAS_AWS_BATCH_JOB_QUEUE")
        if name_env:
            return name_env

        if self.config is None:
            return None
        return self.config.get("aws", {}).get("batch", {}).get("job_queue")

    def get_job_definition_name(self):
        """
        Env name cannot start with AWS_BATCH_ as it is reserve and will never work
        :return: The job definition
        """
        name_env = os.getenv("DAS_AWS_BATCH_JOB_DEFINITION")
        if name_env:
            return name_env
        if self.config is None:
            return None
        return self.config.get("aws", {}).get("batch", {}).get("job_definition")

    @staticmethod
    def get_s3_temp_folder_name(master_job_id: str):
        """
        Returns the temporary folder (to place all the data file to zip later) name for a given master job ID.
        :param master_job_id: The ID of the master job, which is the init job ID.
        """
        return f"{master_job_id}/temp/"

    @staticmethod
    def get_month_count_per_job():
        """
        Returns the number of months to process in each job.
        This is used to split the date range into smaller chunks for processing.
        """
        return 12

    def get_max_excel_row(self) -> int:
        """
        Returns the max rows per excel tab, header row included.
        Read from subsetting.config.max_excel_row, defaults to 1000000.
        """
        sconfig = (self.config or {}).get("subsetting", {}).get("config", {})
        return int(sconfig.get("max_excel_row", 1000000))

    @staticmethod
    def get_polygon_count_per_job():
        """
        Returns the number of polygon partitions to process in each job.
        This is used to split a dataset without a time column into smaller chunks for processing.
        """
        return 20

    def get_column_name_mapping(self) -> Dict[str, list[str]]:
        """
        Returns the ordered list of candidate column names for standard coordinate/time fields.
        The first candidate that exists in a dataset's metadata is used.

        Structure: { "TIME": ["TIME", "time", "JULD", ...], ... }
        """
        yaml_mapping = self.config.get("column_name_mapping")
        result = {}
        if yaml_mapping:
            # Merge: yaml values override/extend defaults per key, otherwise use default
            for key, candidates in yaml_mapping.items():
                if isinstance(candidates, list) or candidates is None:
                    result[key.casefold()] = candidates
        return result

    def get_sender_email(self):
        return (
            self.config["aws"]["ses"]["sender_email"]
            if self.config is not None
            else None
        )

    def get_cache_config(self) -> CacheConfig:
        """The shared Redis/Valkey cache every container of this service uses.

        ``CACHE_HOST`` is set only in the deployed environments, and that
        endpoint is the only one requiring TLS, so it decides ``is_tls`` too.
        """
        cache_config = self.config.get("cache", {}) if self.config is not None else {}
        host_env = os.getenv("CACHE_HOST")
        return CacheConfig(
            backend=cache_config["backend"],
            host=host_env or cache_config["host"],
            port=int(cache_config["port"]),
            is_tls=host_env is not None,
        )

    def get_csiro_config(self) -> CsiroConfig:
        csiro_config = self.config["csiro"] if self.config is not None else {}
        return CsiroConfig(
            collection_url=csiro_config["collection_url"],
            key_request_url=csiro_config["key_request_url"],
            data_folder=csiro_config["data_folder"],
            request_timeout_seconds=int(csiro_config["request_timeout_seconds"]),
            key_cache_ttl_seconds=int(csiro_config["key_cache_ttl_seconds"]),
            datasets=csiro_config.get("datasets", []),
        )

    def get_api_key(self):
        return os.getenv("API_KEY")

    def get_pmtiles_config(self) -> PmtilesGenerationConfig:
        pmconfig = self.config.get("pmtiles", {}).get("config", {})
        time_group_by_raw = pmconfig.get("time_group_by", TimeGroupBy.MONTH.value)
        try:
            time_group_by = TimeGroupBy(time_group_by_raw)
        except ValueError as e:
            allowed = ", ".join(repr(v.value) for v in TimeGroupBy)
            raise ValueError(
                f"Invalid pmtiles.config.time_group_by={time_group_by_raw!r}. "
                f"Expected one of: {allowed}."
            ) from e

        bucket_name_env = os.getenv("AWS_S3_BUCKET_NAME_PORTAL_DATA")
        if bucket_name_env:
            bucket_name = bucket_name_env
        else:
            bucket_name = self.config["aws"]["s3"]["bucket_name"]["portal_data"]

        return PmtilesGenerationConfig(
            co_bucket=pmconfig.get("co_bucket", "aodn-cloud-optimised"),
            output_pmtiles_dir=pmconfig["output_pmtiles_dir"],
            staged_parquet_dir=pmconfig["staged_parquet_dir"],
            geojsonseq_dir=pmconfig["geojsonseq_dir"],
            duckdb_temp_dir=pmconfig["duckdb_temp_dir"],
            duckdb_database=pmconfig["duckdb_database"],
            memory_limit=pmconfig["memory_limit"],
            threads=pmconfig["threads"],
            fetch_size=pmconfig["fetch_size"],
            bucket_name=bucket_name,
            show_progress=pmconfig.get("show_progress", True),
            time_group_by=time_group_by,
            use_fork_process=bool(pmconfig.get("use_fork_process", True)),
            build_estimation_index=bool(pmconfig.get("build_estimation_index", True)),
        )

    def get_estimation_config(self) -> EstimationIndexConfig:

        econfig = self.config.get("estimation", {}).get("config", {})
        # Source bucket only: the estimation job reads the same cloud-optimised
        # data pmtiles reads, so it reuses that name and nothing else.
        co_bucket = self.config.get("pmtiles", {}).get("config", {}).get("co_bucket")

        bucket_name_env = os.getenv("AWS_S3_BUCKET_NAME_PORTAL_DATA")
        if bucket_name_env:
            bucket_name = bucket_name_env
        else:
            bucket_name = self.config["aws"]["s3"]["bucket_name"]["portal_data"]

        bin_size = float(econfig.get("bin_size", 0.1))
        # Whole numbers only: the size guard coarsens by merging whole cells of
        # the base grid, which is only exact for an integer factor. 1 (the base
        # grid itself) is always the first rung.
        factors = sorted(
            {
                int(factor)
                for factor in econfig.get("bin_merge_factors", [1, 2, 5, 10])
                if int(factor) >= 1
            }
        )
        if not factors or factors[0] != 1:
            factors = [1] + factors

        return EstimationIndexConfig(
            bucket_name=bucket_name,
            s3_prefix=econfig.get("s3_prefix", "portal/estimation"),
            output_dir=econfig.get("output_dir", "portal/estimation/output"),
            bin_size=bin_size,
            bin_merge_factors=tuple(factors),
            max_index_rows=int(econfig.get("max_index_rows", 5_000_000)),
            sample_files=int(econfig.get("sample_files", 8)),
            sample_rows=int(econfig.get("sample_rows", 50_000)),
            row_group_size=int(econfig.get("row_group_size", 100_000)),
            duckdb=self._duckdb_tuning(econfig.get("duckdb", {}), co_bucket=co_bucket),
            read_duckdb=self._estimation_read_duckdb(econfig.get("read_duckdb", {})),
            use_fork_process=bool(econfig.get("use_fork_process", True)),
            chunk_files=max(0, int(econfig.get("chunk_files", 15_000))),
        )

    def get_pmtiles_duckdb_tuning(self) -> DuckDBTuningConfig:
        """The pmtiles job's DuckDB settings, as the client wants them."""
        pmconfig = self.get_pmtiles_config()
        return DuckDBTuningConfig(
            co_bucket=pmconfig.co_bucket,
            duckdb_temp_dir=pmconfig.duckdb_temp_dir,
            duckdb_database=pmconfig.duckdb_database,
            memory_limit=pmconfig.memory_limit,
            threads=pmconfig.threads,
            show_progress=pmconfig.show_progress,
        )

    @staticmethod
    def _estimation_read_duckdb(section: dict) -> EstimationReadDuckDBConfig:
        """Read the ``estimation.config.read_duckdb:`` block.

        Literal defaults, not the build block's or the sites client's: the read
        side must not start following either of them when someone retunes them.
        """
        return EstimationReadDuckDBConfig(
            memory_limit=section.get("memory_limit", "128MB"),
            threads=int(section.get("threads", 2)),
            region=section.get("region", "ap-southeast-2"),
        )

    @staticmethod
    def _duckdb_tuning(section: dict, co_bucket: Optional[str]) -> DuckDBTuningConfig:
        """Read one job's ``duckdb:`` block.

        Defaults are literals rather than the pmtiles values on purpose: a job
        that leaves the block out must not start following pmtiles when someone
        retunes pmtiles.
        """
        return DuckDBTuningConfig(
            co_bucket=section.get("co_bucket") or co_bucket or "aodn-cloud-optimised",
            duckdb_temp_dir=section.get("duckdb_temp_dir", "duckdb_tmp"),
            duckdb_database=section.get("duckdb_database", "disk_db.duckdb"),
            memory_limit=section.get("memory_limit", "3G"),
            threads=int(section.get("threads", 3)),
            show_progress=bool(section.get("show_progress", True)),
            enable_external_file_cache=bool(
                section.get("enable_external_file_cache", True)
            ),
        )

    def get_sites_config(self) -> SitesConfig:
        """DuckDB tuning for the sites API's on-disk Parquet read client.

        On disk (not ``:memory:``) with a memory limit and a temp dir so large
        dataset loads spill to disk instead of OOM-killing the container. More
        than one client can be created within the same process (e.g. multiple
        test clients each triggering their own app lifespan), so the database
        file lives inside a freshly generated temp directory each call (same
        trick as :meth:`get_pmtiles_config`'s ``duckdb_temp_dir``) to avoid
        DuckDB file-lock conflicts between them.

        ``threads`` can be overridden per-process via ``SITES_DUCKDB_THREADS``
        (e.g. set higher for the disposable sites-parquet Batch job than for the
        always-on API service, without splitting the shared yaml config).
        """
        sconfig = self.config.get("sites", {}).get("config", {})
        temp_dir = tempfile.mkdtemp(prefix=sconfig["duckdb_temp_dir"])
        threads_env = os.getenv("SITES_DUCKDB_THREADS")
        threads = int(threads_env) if threads_env else sconfig["threads"]
        return SitesConfig(
            duckdb_database=os.path.join(temp_dir, sconfig["duckdb_database"]),
            co_bucket=sconfig.get("co_bucket", "aodn-cloud-optimised"),
            memory_limit=sconfig["memory_limit"],
            threads=threads,
            duckdb_temp_dir=str(temp_dir),
            region=sconfig["region"],
        )

    def get_data_index_config(self) -> DataIndexConfig:
        """S3 Tables locations for collection mapping and original NetCDF lookup."""
        section = self.config.get("data_index", {}).get("config", {})
        return DataIndexConfig(
            region=section["region"],
            table_bucket=section["table_bucket"],
            namespace=section["namespace"],
            table_name=section["table_name"],
            original_files_table_name=section.get(
                "original_files_table_name", "live_v3"
            ),
            s3_metadata_namespace=section.get("s3_metadata_namespace", "s3_metadata"),
            s3_metadata_table_name=section.get("s3_metadata_table_name", "live"),
            table_bucket_arn=section["table_bucket_arn"],
            catalog_name=section.get("catalog_name", "data_index"),
            memory_limit=section.get("memory_limit", "512MB"),
            batch_memory_limit=section.get("batch_memory_limit", "2GB"),
            threads=int(section.get("threads", 2)),
        )

    def get_sites_reload_interval_hours(self) -> int:
        """Hours between cron sweeps that reload a sites repository if its S3
        snapshot changed (see ``core/scheduler.py``).

        A plain read, unlike :meth:`get_sites_config` — no ``mkdtemp`` side
        effect, so it's safe to call on every scheduler start.
        """
        sconfig = self.config.get("sites", {}).get("config", {})
        return sconfig["reload_interval_hours"]

    def get_zarr_chunking_config(self) -> ZarrChunkingConfig:
        sconfig = self.config.get("subsetting", {}).get("config", {})
        return ZarrChunkingConfig(
            headroom_gb=sconfig["headroom_gb"],
            target_peak_fraction=sconfig["target_peak_fraction"],
            min_chunk_mb=sconfig["min_chunk_mb"],
            memory_fraction=sconfig["memory_fraction"],
            max_chunk_gb=sconfig["max_chunk_gb"],
        )

    def _tiler(self) -> dict:
        return self.config["tiler"]

    def get_tiler_root_dir(self) -> str:
        """The S3 prefix batch writes and the tiler reads."""
        prefix = self._tiler()["config"]["root_prefix"]
        return f"s3://{self.get_datavis_data_bucket_name()}/{prefix}"

    def get_tiler_api_config(self) -> TilerApiConfig:
        api = self._tiler()["config"]["api"]
        duckdb = api["duckdb"]
        return TilerApiConfig(
            store_refresh_interval_hours=int(api["store_refresh_interval_hours"]),
            thread_pool_size=int(api["thread_pool_size"]),
            animation_workers=int(api["animation_workers"]),
            trim_threshold_mb=int(api["trim_threshold_mb"]),
            duckdb=TilerDuckDBConfig(
                memory_limit=duckdb["memory_limit"],
                threads=int(duckdb["threads"]),
                duckdb_temp_dir=duckdb["duckdb_temp_dir"],
                enable_external_file_cache=bool(duckdb["enable_external_file_cache"]),
                parquet_metadata_cache=bool(duckdb["parquet_metadata_cache"]),
                enable_http_metadata_cache=bool(duckdb["enable_http_metadata_cache"]),
            ),
        )

    def get_tiler_batch_products_customisation(
        self,
    ) -> dict[str, tuple[TilerBatchVariableCustomisation, ...]]:
        """Per-store variable overrides for the batch job
        (``tiler.config.batch.products_customisation``).

        The map key is the store name. Each entry names one gridded variable.
        """
        raw = self._tiler()["config"]["batch"]["products_customisation"]
        return {
            store: tuple(
                TilerBatchVariableCustomisation(
                    name=entry["name"],
                    skip_empty_output=bool(entry.get("skip_empty_output", False)),
                )
                for entry in entries
            )
            for store, entries in raw.items()
        }

    def get_tiler_batch_config(self) -> TilerBatchConfig:
        batch = self._tiler()["config"]["batch"]
        duckdb = batch["duckdb"]
        max_chunks = batch["max_chunks_per_run"]
        return TilerBatchConfig(
            tiler_root_dir=self.get_tiler_root_dir(),
            max_chunks_per_run=int(max_chunks) if max_chunks is not None else None,
            regenerate_all=bool(batch["regenerate_all"]),
            use_fork_process=bool(batch["use_fork_process"]),
            duckdb=TilerBatchDuckDBConfig(
                memory_limit=duckdb["memory_limit"],
                threads=int(duckdb["threads"]),
                duckdb_temp_dir=duckdb["duckdb_temp_dir"],
            ),
            products_customisation=self.get_tiler_batch_products_customisation(),
        )

    def get_tiler_blacklist(self) -> list[str]:
        """Stores batch discovery skips (``tiler.catalog.blacklist``)."""
        return self._tiler()["catalog"]["blacklist"]

    def get_tiler_gridded_variables(self) -> list:
        """Variable specs batch discovery turns into products
        (``tiler.catalog.gridded_variables``)."""
        return self._tiler()["catalog"]["gridded_variables"]

    def get_tiler_products_customisation(self) -> list:
        """Per-product tuning the API applies by product id
        (``tiler.products_customisation``)."""
        return self._tiler()["products_customisation"]

    def get_hex_layer_specs(self, dname: str) -> List[HexLayerSpec] | None:
        """
        Returns the list of hex layer specifications for a given dataset.
        :param dname: The name of the dataset.
        """
        if dname.endswith(".parquet"):
            dname = dname.removesuffix(".parquet")
            hex_layer_specs = self.config.get("pmtiles", {}).get("layers", {})

            specs = []
            for spec_name, spec_value in hex_layer_specs.items():
                specs.append(
                    HexLayerSpec(
                        name=spec_name,
                        h3_resolution=spec_value["h3_resolution"],
                        minzoom=spec_value["minzoom"],
                        maxzoom=spec_value["maxzoom"],
                        layer_geojsonseq_file_name=f"{dname}_{spec_name}.geojsonseq",
                    )
                )
            return specs
        else:
            return None


class IntTestConfig(Config):
    def __init__(self):
        super().__init__()
        self.config = Config.load_merged_config(
            "data_access_service/config/config.yaml",
            "tests/config/config-test.yaml",
        )

    def set_s3_client(self, s3_client):
        self.s3 = s3_client

    def set_ses_client(self, ses_client):
        self.ses = ses_client

    def get_api_key(self):
        return "testing"

    @staticmethod
    def get_s3_test_key():
        return "test"

    @staticmethod
    def get_s3_secret():
        return "test"

    @staticmethod
    def get_temp_folder(job_id: str) -> str:
        return f"/tmp/tmp{job_id}"


class DevConfig(Config):
    def __init__(self):
        super().__init__()
        self.config = Config.load_merged_config(
            "data_access_service/config/config.yaml",
            "data_access_service/config/config-dev.yaml",
        )
        self.batch = boto3.client("batch", region_name="ap-southeast-2")
        self.s3 = boto3.client("s3")
        self.ses = boto3.client("ses", region_name="ap-southeast-2")


class EdgeConfig(Config):
    def __init__(self):
        super().__init__()
        self.config = Config.load_merged_config(
            "data_access_service/config/config.yaml",
            "data_access_service/config/config-edge.yaml",
        )
        self.batch = boto3.client("batch")
        self.s3 = boto3.client("s3")
        self.ses = boto3.client("ses")


class StagingConfig(Config):
    DEBUG = False
    LOGLEVEL = logging.INFO

    def __init__(self):
        super().__init__()
        self.config = Config.load_merged_config(
            "data_access_service/config/config.yaml",
            "data_access_service/config/config-staging.yaml",
        )
        self.batch = boto3.client("batch")
        self.s3 = boto3.client("s3")
        self.ses = boto3.client("ses")


class ProdConfig(Config):
    DEBUG = False
    LOGLEVEL = logging.INFO

    def __init__(self):
        super().__init__()
        self.config = Config.load_merged_config(
            "data_access_service/config/config.yaml",
            "data_access_service/config/config-prod.yaml",
        )
        self.batch = boto3.client("batch")
        self.s3 = boto3.client("s3")
        self.ses = boto3.client("ses")


class DrProductionConfig(Config):
    DEBUG = False
    LOGLEVEL = logging.INFO

    def __init__(self):
        super().__init__()
        self.config = Config.load_merged_config(
            "data_access_service/config/config.yaml",
            "data_access_service/config/config-dr-production.yaml",
        )
        self.batch = boto3.client("batch")
        self.s3 = boto3.client("s3")
        self.ses = boto3.client("ses")
