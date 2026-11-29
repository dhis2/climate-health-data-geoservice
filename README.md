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

`scripts/apply.py` reads `instances/<iso3>/datasets.yaml` and drives the instance's server over
its HTTP API only: it ingests what the server does not hold yet, creates derived datasets the
first time, then exports the Chap CSV to `instances/<iso3>/exports/`.

```powershell
uv run python scripts/apply.py lao --plan                         # what would run; changes nothing
uv run python scripts/apply.py lao                                # starts its own server on a free port
uv run python scripts/apply.py lao --url http://127.0.0.1:8011    # or uses a running one
uv run python scripts/apply.py --all --skip-chap                  # every instance, datasets only
uv run python scripts/apply.py lao --only chap                    # just the Chap CSVs
```

Each disease's Chap CSV is defined once, as the workflow `plugins/workflows/chap_<disease>.json`
(e.g. `chap_dengue`), which picks that disease's covariates and saves the CSV. A country makes it
by listing the disease in its `datasets.yaml` (`chap: {dengue: {}}`), and gets
`exports/chap_dengue_<ISO3>_admin1_monthly.csv` with its boundaries and provenance.

`scripts/apply_min.py lao http://127.0.0.1:8011` does the same against a running server in
about 80 lines, without the plan, flags, provenance or crash handling: the smallest example of
setting up an instance through its API.

Applying twice does nothing the second time. A crashed or interrupted run is resumed by running
it again: the server keeps what it stored and fetches only what is missing.

## Adding a country

Copy an existing `instances/<iso3>/` folder, then set `id` (`<iso3>`), `name`,
`extent.bbox` and `extent.country_code`, and give it the next free port.

## Upgrading Open Geo Service

```powershell
uv lock --upgrade; uv sync
```
