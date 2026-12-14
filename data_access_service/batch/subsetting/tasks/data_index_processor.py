"""Download for the data-index key (ORIGINAL_NETCDF_KEY).

The user gets a list of the collection's data-index files that match the
request (a zipped CSV, one row and one link per file), not the files themselves.
The collection has one key here: ORIGINAL_NETCDF_KEY.

Or a zipped file of original netcdf files, depends on what user requested. (PoC)
"""

import csv
import io
import shutil
import tempfile
import zipfile
from contextlib import closing
from dataclasses import replace
from datetime import datetime
from pathlib import Path
from typing import List, Optional
from urllib.parse import quote

import boto3
from botocore import UNSIGNED
from botocore.config import Config as BotoConfig

from data_access_service import init_log, Config
from data_access_service.core.AWSHelper import AWSHelper
from data_access_service.core.duckdbclients.dataindexclients import (
    DataIndexDuckDBClient,
)
from data_access_service.core.data_index_files import (
    ORIGINAL_NETCDF_KEY,
    data_index_time_window,
    find_data_index_files,
)
from data_access_service.models.data_index_types import DataIndexFile
from data_access_service.models.subset_request import SubsetRequest
from data_access_service.utils.email_templates.download_email import (
    get_finish_download_email_html_body,
)
from data_access_service.utils.email_templates.no_data_email import (
    NO_DATA_EMAIL_SUBJECT,
    get_no_data_email_html_body,
)
from data_access_service.utils.format_utils import OutputFormat

FILE_LIST_COLUMNS = [
    "url",
    "key",
    "time_coverage_start",
    "time_coverage_end",
    "geospatial_lat_min",
    "geospatial_lat_max",
    "geospatial_lon_min",
    "geospatial_lon_max",
]


def _iso(value: Optional[datetime]) -> str:
    """A CSV cell for a time; empty when the index has no time for the file."""
    return value.isoformat() if value is not None else ""


class DataIndexProcessor:
    def __init__(self, job_id: str, subset_request: SubsetRequest):
        self.aws = AWSHelper()
        self.config = Config.get_config()
        self.log = init_log(self.config)
        self.job_id = job_id
        self.subset_request = subset_request
        # The indexed files sit in the same region as the index.
        self.region = self.config.get_data_index_config().region
        self.public_s3 = boto3.client(
            "s3", region_name=self.region, config=BotoConfig(signature_version=UNSIGNED)
        )

    @property
    def uuid(self) -> str:
        return self.subset_request.uuid

    @property
    def recipient(self) -> str:
        return self.subset_request.recipient

    def process(self) -> None:
        self.log.info(
            f"Start data-index download for uuid: {self.uuid}, job id: {self.job_id}"
        )
        keys = self.subset_request.keys
        if "*" in keys or ORIGINAL_NETCDF_KEY in keys:
            # The email shows the actual key, as on the cloud-optimised path.
            # One key, so the file name has no key in it.
            self.subset_request = replace(
                self.subset_request,
                keys=[ORIGINAL_NETCDF_KEY],
                collection_has_multi_datasets=False,
            )
            files = self.__find_files()
        else:
            self.log.warning(
                "uuid %s: unknown keys %s, the only key here is %s",
                self.uuid,
                keys,
                ORIGINAL_NETCDF_KEY,
            )
            files = []

        if not files:
            self.aws.send_email(
                recipient=self.recipient,
                subject=NO_DATA_EMAIL_SUBJECT,
                html_body=get_no_data_email_html_body(self.subset_request),
            )
            return

        url = self.__upload_archive(files)
        self.aws.send_email(
            recipient=self.recipient,
            subject=f"Finish processing data file whose uuid is:  {self.uuid}",
            html_body=get_finish_download_email_html_body(
                subset_request=self.subset_request, object_urls=[url]
            ),
        )

    def __find_files(self) -> List[DataIndexFile]:
        start, end = data_index_time_window(
            self.subset_request.start_date, self.subset_request.end_date
        )
        memory_limit = self.config.get_data_index_config().batch_memory_limit
        with DataIndexDuckDBClient(memory_limit=memory_limit) as client:
            files = find_data_index_files(
                client,
                uuid=self.uuid,
                start=start,
                end=end,
                bboxes=self.subset_request.bboxes,
            )
        self.log.info("Found %d data-index files for uuid %s", len(files), self.uuid)
        return files

    def __file_url(self, file: DataIndexFile) -> str:
        return f"https://{file.bucket}.s3.{self.region}.amazonaws.com/{quote(file.key)}"

    def __upload_archive(self, files: List[DataIndexFile]) -> str:
        originals = self.subset_request.output_format == OutputFormat.NETCDF
        compression = zipfile.ZIP_STORED if originals else zipfile.ZIP_DEFLATED
        base_name = self.subset_request.download_base_name(self.uuid)
        if not originals:
            # The netcdf zip is named after the title alone, as on the
            # cloud-optimised path; only the file list needs telling apart.
            base_name = f"{base_name}-file-list"
        bucket_name = self.config.get_subsetting_bucket_name()
        s3_key = f"{self.job_id}/{base_name}.zip"

        with tempfile.TemporaryDirectory() as work_dir:
            zip_path = Path(work_dir) / f"{base_name}.zip"
            with zipfile.ZipFile(zip_path, "w", compression=compression) as zf:
                if originals:
                    self.__write_originals(zf, files)
                else:
                    self.__write_file_list(zf, files, base_name)
            self.log.info("Uploading download to s3://%s/%s", bucket_name, s3_key)
            return self.aws.upload_file_to_s3(str(zip_path), bucket_name, s3_key)

    def __write_originals(
        self, zf: zipfile.ZipFile, files: List[DataIndexFile]
    ) -> None:
        seen_sources = set()
        used_names = set()
        for file in files:
            origin = (file.bucket, file.key)
            if origin in seen_sources:
                continue
            # Only the .nc file name goes in the zip, no bucket or key folders.
            name = file.key.rsplit("/", 1)[-1]
            if "\\" in name or "\x00" in name or name in ("", ".", ".."):
                raise ValueError(f"Unsafe ZIP member name: {name!r}")
            # Different folders can hold the same file name; keep both.
            if name in used_names:
                stem, dot, ext = name.rpartition(".")
                if not dot:
                    stem, ext = name, ""
                counter = 1
                while name in used_names:
                    name = f"{stem}_{counter}{dot}{ext}"
                    counter += 1
            response = self.public_s3.get_object(Bucket=file.bucket, Key=file.key)
            with closing(response["Body"]) as source, zf.open(
                name, "w", force_zip64=True
            ) as member:
                shutil.copyfileobj(source, member, length=1024 * 1024)
            seen_sources.add(origin)
            used_names.add(name)

    def __write_file_list(
        self, zf: zipfile.ZipFile, files: List[DataIndexFile], base_name: str
    ) -> None:
        with zf.open(f"{base_name}.csv", "w") as raw, io.TextIOWrapper(
            raw, encoding="utf-8", newline=""
        ) as text:
            writer = csv.writer(text)
            writer.writerow(FILE_LIST_COLUMNS)
            for file in files:
                writer.writerow(
                    [
                        self.__file_url(file),
                        file.key,
                        _iso(file.time_coverage_start),
                        _iso(file.time_coverage_end),
                        file.lat_min,
                        file.lat_max,
                        file.lon_min,
                        file.lon_max,
                    ]
                )
