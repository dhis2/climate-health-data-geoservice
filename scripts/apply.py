"""Bring each instance to what its datasets.yaml declares, then export its Chap CSV, over the HTTP API.

    uv run python scripts/apply.py lao                          # one instance
    uv run python scripts/apply.py --all                        # every instance with a datasets.yaml
    uv run python scripts/apply.py lao --plan                   # print the work, change nothing
    uv run python scripts/apply.py lao --only era5land_temperature_monthly
    uv run python scripts/apply.py lao --only chap              # just the Chap CSVs
    uv run python scripts/apply.py lao --only chap_dengue       # just one disease's
    uv run python scripts/apply.py lao --skip-chap              # just the datasets
    uv run python scripts/apply.py lao --url http://127.0.0.1:8011
    uv run python scripts/apply.py lao --out ../chap-exports    # CSVs into ../chap-exports/lao/

Everything goes through the instance server's HTTP API; nothing here imports Open Geo Service.
Without --url, a server is started for the instance on a free port and stopped afterwards, so no
other writable server may run on it (one writer per data_dir).

What the server already holds is skipped, so applying twice does nothing the second time:
  1. vectors   POST /features/{id}/refresh, unless published.
  2. tables    POST /ingestions, unless published (a table's window is its source's, so --refresh
               fetches it again).
  3. rasters   POST /ingestions over the file's start..end (or the entry's own), unless the stored
               coverage spans it. Core fetches only the missing periods; never with overwrite (CLIM-898).
  4. derived   unless published: an openEO batch job calling the recipe's workflow, read from
               /data-sources/{id} `produced_by`, over its input's coverage. The server creates no derived
               dataset by itself; once one exists, it refreshes it after each update of its input.
  5. chap      for each disease under `chap:`, an openEO batch job calling its workflow
               chap_<disease> (plugins/workflows/), which names the covariates and saves the CSV,
               over the file's start..end (or the disease's own); any other key of the entry is
               passed as an argument, `name` excepted. First every dataset the workflow reads is
               checked to be published. chap_<disease>_<ISO3>_admin1_monthly .csv, .graph.json,
               .geojson (boundaries) and .provenance.json go to the instance's exports/ folder
               (gitignored), or <out>/<instance>/.

Each step is a job: posted with `Prefer: respond-async` (or as an openEO batch job), then polled.
If the server stops answering, the script waits for it, restarting it when it is its own; if the
server lost the job, the same request is posted again, and core resumes from the last stored period.
"""

from __future__ import annotations

import argparse
import io
import json
import os
import socket
import subprocess
import sys
import time
import tomllib
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path, PureWindowsPath
from typing import Any

import httpx
import yaml

ROOT = Path(__file__).resolve().parent.parent
INSTANCES = ROOT / "instances"

ASYNC = {"Prefer": "respond-async"}
ATTEMPTS = 3  # times a step is resubmitted after the server lost it
POLL = 3  # seconds between job polls
SERVER_ERRORS = 5  # consecutive 5xx answers to a poll before the job counts as failed
BUSY_POLL, BUSY_WAIT = 30, 6 * 3600  # seconds between posts while another job writes the dataset, and at most

# Final job states and whether each is a success: Open Geo Service's own jobs, then openEO's.
INGESTION_DONE = {"successful": True, "failed": False, "cancelled": False}
OPENEO_DONE = {"finished": True, "error": False, "canceled": False}

# Characters of an ISO date that name a period of each type, to compare a window with a coverage.
DATE_CHARS = {"daily": 10, "monthly": 7, "yearly": 4}

# Processes whose argument names a dataset the graph reads, to check and record a workflow's inputs.
DATASET_ARGUMENT = {"load_collection": "id", "aggregate_by_features": "dataset_id", "load_table": "id", "load_features": "id"}
CHAP_NAME = "chap_{disease}_{iso3}_admin1_monthly"  # each disease's files; a `name:` overrides it


# --- the server -------------------------------------------------------------------------------


class Server:
    """The instance's server: one given by --url, or one started here and restarted if it dies."""

    def __init__(self, instance: Path, url: str | None) -> None:
        self.instance = instance
        self.own = url is None
        self.process: subprocess.Popen | None = None
        self.port: int | None = None
        self.workflow_ids: set[str] | None = None
        self.url = url.rstrip("/") if url else self._start()
        self.http = httpx.Client(base_url=self.url, timeout=120)

    def _start(self) -> str:
        if self.port is None:
            with socket.socket() as probe:
                probe.bind(("127.0.0.1", 0))
                self.port = probe.getsockname()[1]
        env = {**os.environ, "GEOSERVICE_CONFIG": str(self.instance / "geoservice.yaml")}
        log_path = self.instance / "data" / "apply-server.log"
        log = open(log_path, "a", encoding="utf-8")  # noqa: SIM115 — closed with the process
        self.process = subprocess.Popen(
            [sys.executable, "-m", "uvicorn", "open_geo_service.main:app", "--host", "127.0.0.1", "--port", str(self.port)],
            cwd=ROOT,
            env=env,
            stdout=log,
            stderr=subprocess.STDOUT,
        )
        url = f"http://127.0.0.1:{self.port}"
        if not self._answers(url, 300, self.process):
            self.process.terminate()
            raise RuntimeError(
                f"the {self.instance.name} server did not start; see {log_path} "
                "(is another writable server running on this instance? then pass --url)"
            )
        return url

    @staticmethod
    def _answers(url: str, timeout: float, process: subprocess.Popen | None = None) -> bool:
        began = time.monotonic()
        while time.monotonic() - began < timeout:
            if process is not None and process.poll() is not None:
                return False
            try:
                if httpx.get(f"{url}/health", timeout=10).status_code < 500:
                    return True
            except httpx.TransportError:
                pass
            time.sleep(2)
        return False

    def recover(self) -> bool:
        """Wait for the server to answer again; True if it was restarted, so its jobs are gone."""
        if self.own and self.process is not None and self.process.poll() is not None:
            print(f"[{self.instance.name}] the server exited (code {self.process.returncode}); restarting it", flush=True)
            self._start()
            return True
        if self._answers(self.url, 600):
            return False
        raise RuntimeError(f"the server at {self.url} has not answered for 10 minutes")

    def close(self) -> None:
        self.http.close()
        if self.process is not None and self.process.poll() is None:
            self.process.terminate()
            self.process.wait(timeout=30)

    def get(self, path: str, **kwargs: Any) -> Any:
        response = self.http.get(path, **kwargs)
        _raise(response)
        return response.json()


def _raise(response: httpx.Response) -> None:
    if response.is_error:
        try:
            detail = response.json().get("detail", response.text)
        except ValueError:
            detail = response.text
        raise RuntimeError(f"{response.request.method} {response.request.url.path}: {response.status_code} {detail}")


def _items(listing: Any) -> list[dict[str, Any]]:
    return listing if isinstance(listing, list) else next(v for v in listing.values() if isinstance(v, list))


# --- jobs -------------------------------------------------------------------------------------


def run_job(
    server: Server,
    label: str,
    submit: Callable[[], str],
    status_of: Callable[[dict[str, Any]], str],
    done: dict[str, bool],
    failure: Callable[[str, dict[str, Any]], str],
) -> dict[str, Any]:
    """Submit a job and poll it until it ends, following it across a server restart.

    Core persists its jobs and, when a server starts, requeues the ones a previous process left
    running, under the same id (jobs/service.py and openeo/jobs.py `recover_pending_jobs`). So when
    the server goes away, the job is followed again once it answers; posting the request again
    would collide with the requeued job (409, "already running"). Only a job the server no longer
    knows (404) is posted again. *submit* posts the request and returns the job's path;
    *status_of* reads a job record's state; *failure* builds the message of a failed job.
    """
    path: str | None = None
    lost = errors = resubmitted = 0
    last_message, last_print = None, 0.0
    while True:
        try:
            if path is None:
                path = submit()
            response = server.http.get(path)
            if response.status_code == 404:
                resubmitted += 1
                if resubmitted > ATTEMPTS:
                    raise RuntimeError(f"the server lost the job {ATTEMPTS} times")
                print(f"{label}: the server no longer knows {path}; posting it again ({resubmitted}/{ATTEMPTS})", flush=True)
                path = None
                continue
            if response.status_code >= 500 and errors < SERVER_ERRORS:
                # A poll can fail while the job is fine: on Windows, core's job store refuses a
                # read while the job's thread replaces jobs.json (PermissionError, as a 500).
                errors += 1
                time.sleep(POLL)
                continue
            errors = 0
            _raise(response)
            record = response.json()
        except httpx.TransportError as exc:
            lost += 1
            if lost > ATTEMPTS:
                raise RuntimeError(f"lost the server {ATTEMPTS} times") from exc
            print(f"{label}: lost the server ({exc.__class__.__name__}); waiting for it ({lost}/{ATTEMPTS})", flush=True)
            if server.recover() and path is not None:
                print(f"{label}: following {path}, which the restarted server requeues", flush=True)
            continue
        state = status_of(record)
        if state in done:
            if not done[state]:
                raise RuntimeError(failure(path, record))
            return record
        message = _progress(record)
        if message and message != last_message and time.monotonic() - last_print > 15:
            print(f"{label}: {message}", flush=True)
            last_message, last_print = message, time.monotonic()
        time.sleep(POLL)


def _progress(record: dict[str, Any]) -> str | None:
    progress = record.get("progress") or {}
    if not progress:
        return None
    count = f"{progress.get('done')}/{progress.get('total')} " if progress.get("total") else ""
    return f"{count}{progress.get('message') or ''}".strip() or None


def ingestion_job(server: Server, label: str, post: Callable[[], httpx.Response]) -> dict[str, Any]:
    """Run an Open Geo Service ingestion or refresh job (202 + Location: /ingestions/jobs/{id})."""

    def submit() -> str:
        response = post()
        _raise(response)
        if response.status_code != 202:
            raise RuntimeError(f"expected 202 with a job, got {response.status_code}")
        return response.headers["Location"]

    def failure(_path: str, record: dict[str, Any]) -> str:
        error = record.get("error") or {}
        return f"{record.get('status')}: {error.get('type', '')} {error.get('message') or ''}".strip()

    waited = 0.0
    while True:
        try:
            return run_job(server, label, submit, lambda r: str(r.get("status")), INGESTION_DONE, failure)
        except RuntimeError as exc:
            # Another job is writing this dataset: typically one a crashed run left, which the
            # server requeued at startup. Wait for it, then post again; that finds the periods
            # it stored and fetches only what is still missing.
            if "409" not in str(exc) or "already running" not in str(exc) or waited > BUSY_WAIT:
                raise
            print(f"{label}: another job is writing it; posting again in {BUSY_POLL}s", flush=True)
            time.sleep(BUSY_POLL)
            waited += BUSY_POLL


def openeo_job(server: Server, label: str, title: str, graph: dict[str, Any]) -> str:
    """Run a process graph as an openEO batch job; returns the job id."""
    job_ids: list[str] = []

    def submit() -> str:
        response = server.http.post("/jobs", json={"title": title, "process": {"process_graph": graph}})
        _raise(response)
        job_id = response.headers["OpenEO-Identifier"]
        _raise(server.http.post(f"/jobs/{job_id}/results"))
        job_ids.append(job_id)
        print(f"{label}: openEO job {job_id}", flush=True)
        return f"/jobs/{job_id}"

    def failure(path: str, record: dict[str, Any]) -> str:
        logs = server.http.get(f"{path}/logs").json().get("logs", [])
        return f"job ended {record.get('status')}: " + " | ".join(str(entry.get("message", entry)) for entry in logs[-5:])

    run_job(server, label, submit, lambda r: str(r.get("status")), OPENEO_DONE, failure)
    return job_ids[-1]


def download_result(server: Server, job_id: str, asset: str = "result") -> httpx.Response:
    """Download a job's result file through the link its results document advertises.

    Core builds that link with `output_path.rsplit("/")`, so on Windows it holds the whole local
    path (openeo/jobs.py `_result_assets`) and answers 404. Its last component is the file's name
    on either OS, and /jobs/{id}/results/{name} serves it.
    """
    results = server.get(f"/jobs/{job_id}/results")
    href = results["assets"][asset]["href"]
    name = PureWindowsPath(href).name  # splits on both / and \
    response = server.http.get(f"/jobs/{job_id}/results/{name}")
    _raise(response)
    return response


# --- the plan ---------------------------------------------------------------------------------


@dataclass
class Step:
    kind: str  # vector | table | raster | derived | chap
    id: str
    action: str  # what will be done, or why nothing will
    run: bool
    start: str | None = None
    end: str | None = None
    seconds: float | None = None
    extra: dict[str, Any] = field(default_factory=dict)


def _entries(spec: dict[str, Any], kind: str, *, default_window: bool) -> list[dict[str, str]]:
    """The `kind` entries of a datasets.yaml, each with its id and window.

    Rasters take the file's `start`/`end` unless an entry overrides them. Tables take only their
    own: without one, the whole period the source has.
    """
    out = []
    for entry in spec.get(kind) or []:
        item = {"id": entry} if isinstance(entry, str) else dict(entry)
        if default_window:
            item.setdefault("start", spec.get("start"))
            item.setdefault("end", spec.get("end"))
        out.append({k: str(v) for k, v in item.items() if v is not None})
    return out


def _covers(info: dict[str, Any], start: str | None, end: str | None) -> bool:
    """Whether a published dataset's coverage spans start..end, compared at its own period."""
    temporal = (info.get("extent") or {}).get("temporal") or {}
    chars = DATE_CHARS.get(str(info.get("period_type")))
    if not chars or not temporal.get("start") or not start or not end:
        return False  # unknown: let the server decide, which skips what it has
    return temporal["start"][:chars] <= start[:chars] and temporal["end"][:chars] >= end[:chars]


def _coverage(info: dict[str, Any]) -> str:
    temporal = (info.get("extent") or {}).get("temporal") or {}
    return f"{temporal.get('start')}..{temporal.get('end')}" if temporal.get("start") else "no time axis"


def plan(spec: dict[str, Any], server: Server, only: set[str], refresh: bool, skip_chap: bool) -> list[Step]:
    published = {d["dataset_id"]: d for d in _items(server.get("/datasets"))}
    steps: list[Step] = []

    def wanted(dataset_id: str) -> bool:
        return not only or dataset_id in only

    for vector_id in spec.get("vectors") or []:
        if wanted(vector_id):
            if vector_id in published and not refresh:
                steps.append(Step("vector", vector_id, "published; skip (--refresh to fetch again)", False))
            else:
                steps.append(Step("vector", vector_id, "refresh from its provider", True))

    for item in _entries(spec, "tables", default_window=False):
        if wanted(item["id"]):
            window = f"{item.get('start', 'first')}..{item.get('end', 'last')}"
            if item["id"] in published and not refresh:
                info = published[item["id"]]
                steps.append(Step("table", item["id"], f"published {_coverage(info)}; skip (--refresh to fetch again)", False))
            else:
                steps.append(Step("table", item["id"], f"ingest {window}", True, item.get("start"), item.get("end")))

    for item in _entries(spec, "rasters", default_window=True):
        if wanted(item["id"]):
            info = published.get(item["id"])
            window = f"{item['start']}..{item['end']}"
            if info is not None and _covers(info, item["start"], item["end"]) and not refresh:
                steps.append(Step("raster", item["id"], f"published {_coverage(info)}, spans {window}; skip", False))
            elif info is not None:
                action = f"ingest {window}; published {_coverage(info)}, core fetches only missing periods"
                steps.append(Step("raster", item["id"], action, True, item["start"], item["end"]))
            else:
                steps.append(Step("raster", item["id"], f"ingest {window}", True, item["start"], item["end"]))

    for dataset_id in spec.get("derived") or []:
        if wanted(dataset_id):
            source = server.get(f"/data-sources/{dataset_id}")
            recipe = source.get("produced_by")
            if not recipe:
                raise ValueError(f"derived '{dataset_id}' has no produced_by recipe on the server; declare one in plugins/rasters/")
            input_id = recipe["arguments"].get(recipe.get("refresh_on") or "input_dataset_id")
            if dataset_id in published:
                steps.append(Step("derived", dataset_id, f"published {_coverage(published[dataset_id])}; the server's recipe keeps it current", False))
            else:
                action = f"create with workflow {recipe['workflow']} over {input_id}'s coverage"
                steps.append(Step("derived", dataset_id, action, True, extra={"recipe": recipe, "input": input_id}))

    for disease, entry in (spec.get("chap") or {}).items():
        workflow = f"chap_{disease}"
        if skip_chap or (only and "chap" not in only and workflow not in only):
            continue
        entry = dict(entry or {})
        start, end = str(entry.pop("start", spec["start"])), str(entry.pop("end", spec["end"]))
        name = entry.pop("name", None)
        definition = _workflow(server, workflow)
        arguments = {"temporal_extent": [start, end], **entry}
        inputs = workflow_inputs(server, definition, arguments)
        missing = [i for i in inputs if i not in published]
        action = f"run {workflow} over {start}..{end}" + (f"; not published yet: {', '.join(missing)}" if missing else "")
        extra = {"disease": disease, "workflow": workflow, "arguments": arguments, "name": name}
        steps.append(Step("chap", workflow, action, True, start, end, extra=extra))
    return steps


def _workflow(server: Server, workflow_id: str) -> dict[str, Any]:
    response = server.http.get(f"/process_graphs/{workflow_id}")
    if response.status_code == 404:
        raise ValueError(f"workflow '{workflow_id}' is not on the server: add plugins/workflows/{workflow_id}.json and restart it")
    _raise(response)
    return response.json()


def workflow_inputs(server: Server, definition: dict[str, Any], arguments: dict[str, Any]) -> list[str]:
    """Every dataset a workflow reads, following the workflows it calls, in graph order.

    A dataset argument is a literal id, or a parameter filled from *arguments* or its default.
    """
    values = {p["name"]: p.get("default") for p in definition.get("parameters") or []}
    values.update(arguments)

    def resolve(value: Any) -> Any:
        return values.get(value["from_parameter"]) if isinstance(value, dict) and "from_parameter" in value else value

    found: list[str] = []
    for node in definition["process_graph"].values():
        process_id, args = node["process_id"], node.get("arguments") or {}
        if process_id in DATASET_ARGUMENT:  # aggregate_by_features is a core workflow, read here as one input
            nested_ids = [resolve(args.get(DATASET_ARGUMENT[process_id]))]
        elif _is_workflow(server, process_id):
            nested = {key: resolve(value) for key, value in args.items()}
            nested_ids = workflow_inputs(server, _workflow(server, process_id), nested)
        else:
            continue
        found += [d for d in nested_ids if isinstance(d, str) and d not in found]
    return found


def _is_workflow(server: Server, process_id: str) -> bool:
    if server.workflow_ids is None:
        server.workflow_ids = {p["id"] for p in _items(server.get("/process_graphs"))}
    return process_id in server.workflow_ids


# --- the steps --------------------------------------------------------------------------------


def run_step(step: Step, server: Server, label: str, ctx: dict[str, Any]) -> None:
    tag = f"[{label}] {step.kind} {step.id}"
    if step.kind == "vector":
        ingestion_job(
            server, tag, lambda: server.http.post(f"/features/{step.id}/refresh", params={"publish": "true"}, headers=ASYNC)
        )
    elif step.kind in ("table", "raster"):
        body = {"dataset_id": step.id, "publish": True}
        if step.start:
            body["start"] = step.start
        if step.end:
            body["end"] = step.end
        ingestion_job(server, tag, lambda: server.http.post("/ingestions", json=body, headers=ASYNC))
    elif step.kind == "derived":
        create_derived(server, tag, step)
    elif step.kind == "chap":
        export_chap(server, tag, ctx, step)
    else:
        raise ValueError(step.kind)


def create_derived(server: Server, tag: str, step: Step) -> None:
    """Run the recipe's workflow once over its input's whole coverage, as the server does on an update."""
    recipe, input_id = step.extra["recipe"], step.extra["input"]
    temporal = (server.get(f"/datasets/{input_id}").get("extent") or {}).get("temporal") or {}
    if not temporal.get("start"):
        raise ValueError(f"input '{input_id}' of '{step.id}' is not ingested; list it under rasters: first")
    parameters = server.get(f"/process_graphs/{recipe['workflow']}").get("parameters") or []
    intervals = [
        p["name"]
        for p in parameters
        if (p.get("schema") or {}).get("subtype") == "temporal-interval" and p["name"] not in recipe["arguments"]
    ]
    if len(intervals) != 1:
        raise ValueError(f"workflow '{recipe['workflow']}' should leave one temporal-interval parameter open, has {intervals}")
    arguments = {
        **recipe["arguments"],
        "output_dataset_id": step.id,  # core's convention for a recipe's output parameter
        intervals[0]: [temporal["start"], temporal["end"]],
    }
    graph = {"derive": {"process_id": recipe["workflow"], "arguments": arguments, "result": True}}
    title = f"Create {step.id} from {input_id} {temporal['start']}..{temporal['end']} (scripts/apply.py)"
    openeo_job(server, tag, title, graph)
    server.get(f"/datasets/{step.id}")  # refuses if the job finished without publishing it


# --- the Chap CSV -----------------------------------------------------------------------------


def export_chap(server: Server, tag: str, ctx: dict[str, Any], step: Step) -> None:
    """Run the disease's workflow (plugins/workflows/chap_<disease>.json) and write its CSV.

    The workflow names its covariates and saves the CHAPCSV itself; this checks its inputs are
    published, runs it as an openEO batch job, and writes the CSV with what made it.
    """
    instance, spec, config, out_root = ctx["instance"], ctx["spec"], ctx["config"], ctx["out_root"]
    disease, workflow, arguments = step.extra["disease"], step.extra["workflow"], step.extra["arguments"]
    iso3 = str(config["extent"]["country_code"]).upper()
    datasets = {d["dataset_id"]: d for d in _items(server.get("/datasets"))}
    definition = _workflow(server, workflow)
    inputs = workflow_inputs(server, definition, arguments)
    missing = [i for i in inputs if i not in datasets]
    if missing:
        raise ValueError(f"{workflow} reads datasets not published here: {', '.join(missing)}; list them in datasets.yaml")

    graph = {"chap": {"process_id": workflow, "arguments": arguments, "result": True}}
    job_id = openeo_job(server, tag, f"{workflow} {iso3} {step.start}..{step.end}", graph)
    csv = download_result(server, job_id)

    out = out_root / instance.name if out_root is not None else instance / "exports"
    out.mkdir(parents=True, exist_ok=True)
    name = (step.extra.get("name") or CHAP_NAME).format(disease=disease, iso3=iso3)
    (out / f"{name}.csv").write_bytes(csv.content)
    (out / f"{name}.graph.json").write_text(json.dumps({"process_graph": graph}, indent=2), encoding="utf-8")
    boundaries = [i for i in inputs if datasets[i].get("itemType") == "feature"]
    if len(boundaries) == 1:  # the rows' locations, written beside the CSV
        _write_boundaries(server, boundaries[0], out / f"{name}.geojson")
    provenance = {
        "generated_at": datetime.now(UTC).isoformat(),
        "instance": instance.relative_to(INSTANCES).as_posix(),
        "repo": _git(),
        "locked": _locked(),
        "geoservice_yaml": config,
        "chap": {disease: spec["chap"][disease]},
        "graph": graph,
        "workflows": _workflow_definitions(server, definition),
        "job_id": job_id,
        "inputs": {
            dataset_id: {key: datasets[dataset_id].get(key) for key in INPUT_FIELDS} for dataset_id in inputs
        },
    }
    (out / f"{name}.provenance.json").write_text(json.dumps(provenance, indent=2, default=str), encoding="utf-8")
    rows = csv.text.count("\n") - 1
    print(f"{tag}: {rows} rows -> {out / (name + '.csv')}", flush=True)


INPUT_FIELDS = ("dataset_name", "source_dataset_id", "itemType", "variable", "units", "period_type", "extent", "last_updated", "publication", "source", "license")


def _workflow_definitions(server: Server, definition: dict[str, Any]) -> dict[str, Any]:
    """The workflow as the server serves it, and every workflow it calls, by id."""
    found = {definition["id"]: definition}
    for node in definition["process_graph"].values():
        process_id = node["process_id"]
        if process_id not in found and _is_workflow(server, process_id):
            found.update(_workflow_definitions(server, _workflow(server, process_id)))
    return found


def _write_boundaries(server: Server, collection: str, target: Path) -> None:
    import geopandas as gpd

    data = server.http.get(f"/features/{collection}/data.parquet")
    _raise(data)
    gpd.read_parquet(io.BytesIO(data.content)).to_crs(4326).to_file(target, driver="GeoJSON")


def _git() -> dict[str, Any]:
    def run(*args: str) -> str:
        return subprocess.run(["git", *args], cwd=ROOT, capture_output=True, text=True, check=False).stdout.strip()

    return {"commit": run("rev-parse", "HEAD"), "dirty": bool(run("status", "--porcelain"))}


def _locked() -> dict[str, str]:
    lock = tomllib.loads((ROOT / "uv.lock").read_text(encoding="utf-8"))
    wanted = {"open-geo-service", "open-geo-service-plugins", "openeo-processes-dask"}
    out = {}
    for package in lock.get("package", []):
        if package["name"] in wanted:
            source = package.get("source", {})
            out[package["name"]] = source.get("git") or package.get("version", "")
    return out


# --- main -------------------------------------------------------------------------------------


def apply_instance(instance: Path, args: argparse.Namespace) -> int:
    label = instance.relative_to(INSTANCES).as_posix()
    spec = yaml.safe_load((instance / "datasets.yaml").read_text(encoding="utf-8")) or {}
    config = yaml.safe_load((instance / "geoservice.yaml").read_text(encoding="utf-8"))
    began = time.monotonic()
    server = Server(instance, args.url)
    print(f"[{label}] server {server.url}{' (started here)' if server.own else ''}", flush=True)
    failures: list[str] = []
    steps: list[Step] = []
    try:
        steps = plan(spec, server, set(args.only), args.refresh, args.skip_chap)
        for step in steps:
            print(f"[{label}] {'RUN ' if step.run else 'skip'} {step.kind:7} {step.id}: {step.action}", flush=True)
        if args.plan:
            return 0
        ctx = {"instance": instance, "spec": spec, "config": config, "out_root": args.out.resolve() if args.out else None}
        for step in steps:
            if not step.run:
                continue
            if step.kind == "chap" and failures:
                print(f"[{label}] chap: skipped, since {len(failures)} dataset step(s) failed", flush=True)
                continue
            step_began = time.monotonic()
            try:
                run_step(step, server, label, ctx)
                step.seconds = time.monotonic() - step_began
                print(f"[{label}] {step.kind} {step.id}: done in {step.seconds:.0f}s", flush=True)
            except Exception as exc:  # noqa: BLE001 — report and carry on with the next step
                failures.append(f"{step.id}: {exc}")
                print(f"[{label}] {step.kind} {step.id}: FAILED after {time.monotonic() - step_began:.0f}s: {exc}", flush=True)
    finally:
        server.close()

    ran = [s for s in steps if s.seconds is not None]
    summary = ", ".join(f"{s.id} {s.seconds:.0f}s" for s in ran) or "nothing to do"
    print(f"[{label}] {'FAILED' if failures else 'done'} in {time.monotonic() - began:.0f}s: {summary}", flush=True)
    for failure in failures:
        print(f"[{label}]   {failure}", flush=True)
    return 1 if failures else 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("instances", nargs="*", help="instance folders under instances/, e.g. lao")
    parser.add_argument("--all", action="store_true", help="every instance with a datasets.yaml")
    parser.add_argument("--only", action="append", default=[], help="limit to these dataset ids, or 'chap' (repeatable)")
    parser.add_argument("--plan", action="store_true", help="print what would be done, and change nothing")
    parser.add_argument("--refresh", action="store_true", help="request published vectors, tables and rasters again")
    parser.add_argument("--skip-chap", action="store_true", help="bring the datasets up to date, but export no Chap CSV")
    parser.add_argument("--out", type=Path, help="write the Chap CSV to <out>/<instance>/ instead of exports/")
    parser.add_argument("--url", help="use this running server instead of starting one (one instance only)")
    args = parser.parse_args()

    if args.all:
        dirs = sorted(p.parent for p in INSTANCES.glob("*/datasets.yaml"))
    else:
        dirs = []
        for name in args.instances:
            path = (INSTANCES / name).resolve()
            if not (path / "datasets.yaml").is_file():
                parser.error(f"no datasets.yaml in {path}")
            dirs.append(path)
    if not dirs:
        parser.error("name at least one instance, or pass --all")
    if args.url and len(dirs) != 1:
        parser.error("--url serves one instance; name exactly one")

    status = 0
    for instance in dirs:
        try:
            status |= apply_instance(instance, args)
        except Exception as exc:  # noqa: BLE001 — report and carry on with the next instance
            print(f"[{instance.name}] FAILED: {exc}", flush=True)
            status = 1
    return status


if __name__ == "__main__":
    sys.exit(main())
