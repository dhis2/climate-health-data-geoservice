# climate-health-data-geoservice

[Open Geo Service](https://github.com/dhis2/open-geo-service) instances that build the Chap
climate and health datasets published in
[dhis2/climate-health-data](https://github.com/dhis2/climate-health-data).

One repo, one instance per country (`instances/lao/`). An instance holds that country's climate
data, boundaries and every disease table, so climate data is stored once however many diseases
use it. Each instance has its own config and data, and all of them share one set of plugins and
one locked Open Geo Service version.

## Layout

```
pyproject.toml, uv.lock     # open-geo-service + open-geo-service-plugins, locked
.env                        # credentials only, shared by all instances (copy .env.example)
plugins/                    # shared by every instance; add rasters/, processes/, workflows/ when needed
  vectors/                  #   vector templates (.yaml) + feature providers (.py)
instances/
  <iso3>/                   # e.g. lao
    geoservice.yaml         # id, extent (bbox + country_code), data_dir, plugins_dir
    datasets.yaml           # its datasets and diseases, for scripts/apply.py
    data/                   # this instance's stores (gitignored)
    exports/                # its Chap CSV, boundaries and provenance (gitignored)
scripts/apply.py            # brings an instance to its datasets.yaml over the HTTP API
```

Datasets come from three places, later ones overriding earlier ones on the same id: Open Geo
Service's built-ins, the installed
[open-geo-service-plugins](https://github.com/dhis2-chap/open-geo-service-plugins), then
`plugins/` here.

## Setup

```powershell
uv sync
Copy-Item .env.example .env    # then fill in credentials
```

## Running an instance

`GEOSERVICE_CONFIG` picks the instance. Open Geo Service reads the config once per process,
so each instance is its own server, and several can run side by side on different ports.

```powershell
$env:GEOSERVICE_CONFIG = "instances/lao/geoservice.yaml"
uv run uvicorn open_geo_service.main:app --host 127.0.0.1 --port 8011
```

```bash
GEOSERVICE_CONFIG=instances/lao/geoservice.yaml \
  uv run uvicorn open_geo_service.main:app --host 127.0.0.1 --port 8011
```

| Instance | Port |
| --- | --- |
| `lao` | 8011 |
| `tha` | 8012 |
| `vnm` | 8013 |

Instances are writable, so bind them to `127.0.0.1` only.

## Applying an instance

`scripts/apply.py` (about 80 lines) sets up an instance from its `datasets.yaml` through the
running server's HTTP API only. It ingests every dataset the server does not have yet, creates
derived datasets from their recipes, then runs each disease's workflow and saves its CSV to
`instances/<iso3>/exports/`.

```powershell
uv run python scripts/apply.py lao http://127.0.0.1:8011
```

Each disease's Chap CSV is defined once, as the workflow `plugins/workflows/chap_<disease>.json`
(e.g. `chap_dengue`), which picks that disease's covariates and saves the CSV. A country makes it
by listing the disease in its `datasets.yaml` (`chap: {dengue: {}}`), and gets
`exports/chap_dengue_<ISO3>_admin1_monthly.csv`.

Datasets the server already has are skipped, so applying twice only re-exports the CSVs. The
script stops at the first error; if the server crashed, restart it and run the script again: the
server finishes its interrupted job and keeps what it stored.

## Adding a country

Copy an existing `instances/<iso3>/` folder, then set `id` (`<iso3>`), `name`,
`extent.bbox` and `extent.country_code`, and give it the next free port.

## Upgrading Open Geo Service

```powershell
uv lock --upgrade; uv sync
```
