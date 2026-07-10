import asyncio
import json
import os
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING

from databricks_cli.jobs.api import JobsApi
from databricks_cli.sdk.api_client import ApiClient
from dotenv import load_dotenv
from fastapi import FastAPI
from resonate.resonate import Resonate
from resonate.types import Value

if TYPE_CHECKING:
    from resonate.context import Context

load_dotenv()

_resonate: Resonate | None = None


async def data_pipeline(ctx: "Context", url: str) -> None:
    p = ctx.promise()
    promise_id = await p.id()
    await ctx.run(run_job, promise_id, int(os.environ["JOB_ID"]), url)
    v = await p
    print(f"databricks execution has finished with value {v}")


def run_job(ctx: "Context", promise_id: str, job: int, url: str) -> None:
    client = ApiClient(
        host=os.environ["DATABRICKS_HOST"],
        token=os.environ["DATABRICKS_TOKEN"],
    )
    jobs = JobsApi(client)
    jobs.run_now(
        job_id=job,
        notebook_params={"promise_id": promise_id, "url": url},
        jar_params=None,
        python_params=None,
        spark_submit_params=None,
    )


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _resonate
    _resonate = Resonate(
        url=os.environ.get("RESONATE_URL", "http://localhost:8001"),
        group="app",
    )
    # Yield to the event loop so the network-start background task can run
    # before the first client call arrives.
    await asyncio.sleep(0)
    _resonate.register(data_pipeline)
    _resonate.register(run_job)
    yield
    await _resonate.stop()


app = FastAPI(lifespan=lifespan)


@app.get("/run")
async def get_run(id: str, url: str):
    assert _resonate is not None
    h = _resonate.run(id, data_pipeline, url)
    if h.done():
        return "I am done"
    return "working on it"


@app.post("/resolve")
async def resolve(id: str, value: str):
    assert _resonate is not None
    await _resonate.promises.resolve(id, Value(data=json.dumps(value)))
