"""Set up an instance from its datasets.yaml over the HTTP API: the smallest version of apply.py.

    uv run python scripts/apply_min.py lao http://127.0.0.1:8011

Ingests every dataset the running server does not have yet, creates derived datasets from their
recipes, then runs each disease's chap_<disease> workflow and saves its CSV in exports/.
"""

import sys
import time
from pathlib import Path

import httpx
import yaml

instance, url = sys.argv[1], sys.argv[2]
folder = Path(__file__).resolve().parent.parent / "instances" / instance
spec = yaml.safe_load((folder / "datasets.yaml").read_text(encoding="utf-8"))
api = httpx.Client(base_url=url, timeout=120)


def wait(path, done, failed):
    """Poll a job until it ends; return its record."""
    while (job := api.get(path).raise_for_status().json())["status"] not in done + failed:
        time.sleep(3)
    if job["status"] in failed:
        sys.exit(f"{path} {job['status']}: {job.get('error')}")
    return job


def ingest(path, body=None, params=None):
    """Post an Open Geo Service ingestion or refresh as a background job, and wait for it."""
    response = api.post(path, json=body, params=params, headers={"Prefer": "respond-async"}).raise_for_status()
    wait(response.headers["Location"], ["successful"], ["failed", "cancelled"])


def run(graph, title):
    """Run a process graph as an openEO batch job, and wait for it; return its id."""
    response = api.post("/jobs", json={"title": title, "process": {"process_graph": graph}}).raise_for_status()
    job_id = response.headers["OpenEO-Identifier"]
    api.post(f"/jobs/{job_id}/results").raise_for_status()
    wait(f"/jobs/{job_id}", ["finished"], ["error", "canceled"])
    return job_id


def entries(kind):
    for entry in spec.get(kind) or []:
        yield entry if isinstance(entry, dict) else {"id": entry}


have = {d["dataset_id"] for d in api.get("/datasets").json()["items"]}

for vector in entries("vectors"):
    if vector["id"] not in have:
        print("vector", vector["id"])
        ingest(f"/features/{vector['id']}/refresh", params={"publish": "true"})

for kind in ("tables", "rasters"):
    for dataset in entries(kind):
        if dataset["id"] not in have:
            window = {} if kind == "tables" else {"start": str(spec["start"]), "end": str(spec["end"])}
            window.update({k: str(dataset[k]) for k in ("start", "end") if k in dataset})
            print(kind[:-1], dataset["id"], window)
            ingest("/ingestions", {"dataset_id": dataset["id"], "publish": True, **window})

for derived in entries("derived"):
    if derived["id"] not in have:
        recipe = api.get(f"/data-sources/{derived['id']}").json()["produced_by"]
        coverage = api.get(f"/datasets/{recipe['arguments']['input_dataset_id']}").json()["extent"]["temporal"]
        arguments = {**recipe["arguments"], "output_dataset_id": derived["id"],
                     "temporal_extent": [coverage["start"], coverage["end"]]}
        print("derived", derived["id"])
        run({"derive": {"process_id": recipe["workflow"], "arguments": arguments, "result": True}}, derived["id"])

iso3 = yaml.safe_load((folder / "geoservice.yaml").read_text(encoding="utf-8"))["extent"]["country_code"]
for disease, options in (spec.get("chap") or {}).items():
    window = [str((options or {}).get("start", spec["start"])), str((options or {}).get("end", spec["end"]))]
    print("chap", disease, window)
    graph = {"chap": {"process_id": f"chap_{disease}", "arguments": {"temporal_extent": window}, "result": True}}
    job_id = run(graph, f"chap_{disease} {iso3}")
    out = folder / "exports" / f"chap_{disease}_{iso3}_admin1_monthly.csv"
    out.write_bytes(api.get(f"/jobs/{job_id}/results/result.csv").raise_for_status().content)
    print("wrote", out)
