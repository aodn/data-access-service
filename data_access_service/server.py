import asyncio
import logging
import os
import re
from contextlib import asynccontextmanager, suppress
from pathlib import Path

import duckdb
import uvicorn
from fastapi import FastAPI

from data_access_service import Config
from data_access_service.config.config import IntTestConfig
from data_access_service.core.api import API
from data_access_service.core.data_index import (
    close_client as close_data_index_client,
)
from data_access_service.core.data_index import (
    init_client as init_data_index_client,
)
from data_access_service.core.data_index import load_data_index_coverage
from data_access_service.core.duckdbclients.sitedbclient import SitesDuckDBClient
from data_access_service.core.estimation_index import (
    close_client as close_estimation_client,
)
from data_access_service.core.estimation_index import (
    init_client as init_estimation_client,
)
from data_access_service.core.middleware import (
    configure_gzip_middleware,
    configure_request_context_middleware,
)
from data_access_service.core.routes import router as api_router
from data_access_service.core.scheduler import TaskScheduler
from data_access_service.core.tiler_routes import router as tiler_router
from data_access_service.core.tiler_routes.startup import run_tiler_warmup
from data_access_service.exceptions.handlers import register_exception_handlers
from data_access_service.sites.sites_repository import build_repositories
from data_access_service.tiler.services.store.tiler_repository import (
    close_client as close_tiler_duckdb_client,
)
from data_access_service.tiler.services.store.tiler_repository import (
    init_client as init_tiler_duckdb_client,
)

logger = logging.getLogger(__name__)


def api_setup(application: FastAPI) -> API:
    """
    This function is not async which can be use in test, the lifespan however
    expect async function which is not good for testing

    :param application:
    :return:
    """
    api = API()
    application.state.api_instance = api  # type: ignore
    application.state.sites_repositories = {}  # type: ignore

    # Heavy load so try to use a task to complete it in the background
    try:
        if not isinstance(Config.get_config(), IntTestConfig):
            # Check for running event loop first to avoid creating an unawaited coroutine
            asyncio.get_running_loop()
            asyncio.create_task(
                api.async_initialize_metadata(), name="api_metadata_init"
            )
        else:
            api.initialize_metadata()
    except Exception:
        api.initialize_metadata()

    return api


_CACHE_RETRY_DELAYS = (5, 15, 45)


def _transient_read_error(exc: Exception) -> bool:
    if isinstance(exc, (TimeoutError, ConnectionError)):
        return True
    if not isinstance(exc, (duckdb.IOException, duckdb.HTTPException)):
        return False
    # DuckDB reports S3 GET timeouts as IOException, including the URL.
    message = re.sub(r"https?://\S+", "", str(exc).lower())
    return "http" in message and bool(
        re.search(
            r"timeout|timed out|connection reset|\b(408|429|500|502|503|504)\b", message
        )
    )


async def _warm_data_index(stop: asyncio.Event) -> None:
    loop = asyncio.get_running_loop()
    for attempt in range(1, len(_CACHE_RETRY_DELAYS) + 2):
        if stop.is_set():
            return
        started = loop.time()
        logger.info("Starting data-index cache load (attempt %d)", attempt)
        try:
            await asyncio.to_thread(load_data_index_coverage)
        except Exception as exc:
            elapsed = loop.time() - started
            if (
                stop.is_set()
                or attempt > len(_CACHE_RETRY_DELAYS)
                or not _transient_read_error(exc)
            ):
                logger.exception("Data-index cache load failed after %.2fs", elapsed)
                return
            delay = _CACHE_RETRY_DELAYS[attempt - 1]
            logger.exception(
                "Data-index read failed after %.2fs, retrying in %ds", elapsed, delay
            )
            with suppress(asyncio.TimeoutError):
                await asyncio.wait_for(stop.wait(), timeout=delay)
        else:
            logger.info("Data-index cache ready in %.2fs", loop.time() - started)
            return


@asynccontextmanager
async def _data_index_warmup():
    stop = asyncio.Event()
    task = asyncio.create_task(_warm_data_index(stop), name="data_index_warmup")
    try:
        yield
    finally:
        # Stop backoff immediately. Cancelling to_thread would leave DuckDB in use.
        stop.set()
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            await task
            raise


@asynccontextmanager
async def lifespan(application: FastAPI):
    # Write a health file immediately so an external healthcheck (nginx/ELB)
    # can detect the process is starting before heavy initialization completes.
    try:
        os.makedirs("/tmp/status", exist_ok=True)
        with open("/tmp/status/health.json", "w") as f:
            f.write('{"status":"STARTING","status_code":200}')
    except Exception:
        # Ignore any errors writing the health file; do not block startup.
        pass

    # Initialize API
    api = api_setup(application)

    sites_duckdb_session = None
    scheduler = None
    background_tasks: tuple[asyncio.Task, ...] = ()
    try:
        if isinstance(Config.get_config(), IntTestConfig):
            yield
        else:
            sites_duckdb_session = SitesDuckDBClient()
            # The estimate reads the index on its own :memory: connection, not
            # this one - so retuning sites cannot move the estimate. Built here
            # rather than on first use so a broken read path fails the deploy
            # instead of failing every parquet estimate at request time.
            init_estimation_client()
            init_tiler_duckdb_client()
            init_data_index_client()
            application.state.sites_repositories = build_repositories(
                sites_duckdb_session
            )
            scheduler = TaskScheduler(api, application.state.sites_repositories)
            scheduler_startup_task = asyncio.create_task(
                scheduler.start_with_initial_run(), name="task_scheduler_startup"
            )
            tiler_warmup_task = asyncio.create_task(
                run_tiler_warmup(), name="tiler_warmup"
            )
            background_tasks = (
                scheduler_startup_task,
                tiler_warmup_task,
            )

            async with _data_index_warmup():
                yield
    finally:
        logger.info("Shutting down background startup tasks")
        for task in background_tasks:
            task.cancel()
        for task in background_tasks:
            with suppress(asyncio.CancelledError):
                await task

        # Cleanup
        if scheduler:
            scheduler.shutdown()
        close_estimation_client()
        close_tiler_duckdb_client()
        close_data_index_client()
        if sites_duckdb_session:
            sites_duckdb_session.close()
        api.destroy()


app = FastAPI(lifespan=lifespan, title="Data Access Service")
configure_gzip_middleware(app)
configure_request_context_middleware(app)

app.include_router(api_router)
app.include_router(tiler_router)
register_exception_handlers(app)


if __name__ == "__main__":
    # Turn off reload by default, else production will pick set reload true
    reload_mode = os.getenv("FASTAPI_RELOAD", "false").lower() == "true"
    port = int(os.getenv("FASTAPI_PORT", "5000"))
    log_config_path = str(Path(__file__).parent.parent / "log_config.yaml")
    uvicorn.run(
        "data_access_service.server:app",
        host="0.0.0.0",
        port=port,
        reload=reload_mode,
        workers=1,
        log_config=log_config_path,
        timeout_keep_alive=900,  # 15 mins
    )
