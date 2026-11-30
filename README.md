# climate-health-data-geoservice

[Open Geo Service](https://github.com/dhis2/open-geo-service) instances that build the Chap
climate and health datasets published in
[dhis2/climate-health-data](https://github.com/dhis2/climate-health-data).

## How it works

Contains Open Geo Service config for every country that we want to publish data for (e.g. `instances/lao/`). 

The repo has to be cloned locally, which then allows you to run each country instance locally. 

Running `apply.py` to one of these instances, will then:

- Ensure that all the datasets defined in `instances/<country>/datasets.yaml` are ingested into the instance, including one or more disease tables.
- Run disease-specific workflows (e.g. `plugins/workflows/chap_dengue.json`) which export the final 
CSV files into `instances/<country>/exports/`. 

These CSV files then have to be uploaded to [dhis2/climate-health-data](https://github.com/dhis2/climate-health-data).

In a future version, the last manual step of uploading CSV files could potentially be automated with a pipeline export directly into the Github repo. 

## Step-by-step instructions

1. Clone the repo locally
2. `uv sync` to set up the local environment
3. Ensure you have the necessary credentials in .env, see `env.example`
4. Start up one of the country geo services
   1. `GEOSERVICE_CONFIG=instances/lao/geoservice.yaml uv run uvicorn open_geo_service.main:app --host 127.0.0.1 --port 8011`
5. Run `uv run python scripts/apply.py lao http://127.0.0.1:8011` to quickly ingest the defined country datasets for the server without having to do it manually (using the official geoservice endpoints). Some details:
   1. Which climate raster data to ingest is defined in the `rasters` part of `instances/<CountryCode>/datasets.yaml`, which is unique to each country and can be customized.
   2. For disease data, the `tables` part of the yaml decides which disease datasets to ingest into geoservice as a table dataset, and each must be defined as a custom table plugin. The current setup uses a plugin for Open Dengue in `plugins/tables/opendengue.py`, but each instance can reference more than one disease table plugins (e.g. one for dengue and one for malaria).
   3. Boundary data is ingested from the `vectors` part of the yaml, and must be the same boundaries used to ingest the disease data. It's the disease table plugin's responsibility to align the disease data with the boundary dataset that is imported here.
   4. The output CSV export is defined in the `chap` part of the yaml, referencing one or more export workflows to be run (e.g. `/plugins/workflows/chap_dengue.json`), and saves the CSVs locally into `instances/<CountryCode>/exports/<filename.csv>`.
   5. Rerunning `apply.py` will skip any datasets that have already been ingested and only rerun the CSV output workflow.
6. You can go to the country instance URL to browse the data that exists there, to check the true source of the data that went into creating the CSVs.

## Plugins

Datasets come from three places, later ones overriding earlier ones on the same id:
- First the Open Geo
Service's built-ins
- Then the installed
[open-geo-service-plugins](https://github.com/dhis2-chap/open-geo-service-plugins)
- Then the `plugins/` folder from this repo. 
  - This is where you should put any custom disease `table` plugins, `vector` boundary plugins, or disease output `workflow` plugins. 

## Adding a country

- Copy an existing `instances/<iso3>/` folder (without the `data` folder)
- In `geoservice.yaml`: set `id` (`<iso3>`), `name`,
`extent.bbox` and `extent.country_code`.
- Customize `datasets.yaml` to whichever climate and disease data you want for that country, as outlined in the Step-by-step guide above. 
