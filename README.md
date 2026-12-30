# About SWERI Data Tools

SWERI Data Tools contains the code used to compile the Treatment Index - the core database at the heart of TWIG. TWIG is
a project of [ReSHAPE](https://reshapewildfire.org/home).

# Contents

```
.
├── .github/workflows          # Utility for unit testing pull requests
├── analysis                   # Visualization of FACTS Activity attributes and 5 year reporting statistics methods
├── docker                     # Docker compose setup
├── gp_tool                    # Geoprocessing utilities
├── load_testing               # Configure load testing with Locust
├── shell_scripts              # Automate processes
├── sweri_utils                # Python utilities
├── .gitignore                 # Ignore files in commits
├── _init_.py                  # Use directory as python package
├── daily_progression.py       # Build daily fire progression polygons  
├── error_flagging.py          # Identify and flag potential errors
├── intersections              # Intersection processing
├── package_list.txt           # Create conda environment
├── requirements.testing.txt   # Testing utilities
├── treatment_index            # Create the treatment index
└── README.md                  # README file - you are here!
```

# Main Script Summaries

The SWERI Data Tools use python3, psycopg, PostgreSQL, PostGIS, OSGeo, and ArcGIS API for Python
to query, transform, and index geospatial records from
multiple endpoints.

The SWERI data tools scripts are:

## main.py

Runs daily progression, scheduled treatment indexing, and intersections. On
SIGTERM or SIGINT, it logs the shutdown, marks any running step as failed with
the signal name, and records the overall processing status as failed. Shutdown
reporting is best effort: SIGKILL, a forced container shutdown, or termination
before the status logger is initialized cannot be reported by the process.
Allow enough container shutdown time for the configured status services to respond.

## treatment_index.py

Queries source databases and crosswalks attributes from each source into a common schema. To run treatment_index.py,
see [TWIG Treatment Index Database Replica](#TWIG-Treatment-Index-Database-Replica) below.

Current source databases:

- [NFPORS](https://usgs.nfpors.gov/arcgis/rest/services/treatmentPoly/FeatureServer/0)
- [IFPRS](https://gis.inform-fuel-post-fire.firenet.gov/server/rest/services/OpenData/IFPRS_Open_Data/FeatureServer/2)
- [FACTS Hazardous Fuel Treatment Reduction: Polygon](https://data.fs.usda.gov/geodata/edw/datasets.php?xmlKeyword=Hazardous+Fuel+Treatment)
- [FACTS Common Attributes](https://data.fs.usda.gov/geodata/edw/datasets.php?xmlKeyword=common+attributes)
- [NASF GARP Hub NFT](https://nft.garphub.org/)

FACTS Common Attributes records are a subset of the database determined to be treatments based on a process detailed in
the _Data Descriptor_ paper. 

Each run a .gdb file of the full treatment index is created and uploaded to s3. 

- [Full TWIG Treatment Index Copy](https://sweri-treatment-index.s3.us-west-2.amazonaws.com/treatment_index.zip)

## PostgreSQL query integration tests

The `sweri_utils` test suite exercises SQL against real PostgreSQL and PostGIS.
Run it from the `scripts` directory in the processing Python environment:

```shell
python -m pytest sweri_utils/tests
```

For a PyCharm module run, set the working directory to `scripts`, enable adding
the content/source roots to `PYTHONPATH`, and select a fully qualified module,
such as `sweri_utils.tests.test_sql`. The `scripts` directory must be on
`PYTHONPATH` so both `sweri_utils` and `intersections` can be imported.

The suite creates databases on the **non-production** server identified by
`DB_HOST`, `DB_PORT` (defaults to 5432), `DB_NAME`,
`DB_USER`, and `DB_PASSWORD`. Export these variables before running; the test
harness does not automatically load `.env`. `DB_NAME` is an existing maintenance
database, not the database under test. The role needs permission to connect to
it, `CREATEDB`, and permission to install PostGIS in a new database; PostGIS
must be available on the server. Missing settings and database errors fail the
test run. Never point these settings at production.

CI runs the same suite on an isolated ARM PostGIS
container from ECR. The `AWS_ECR_IAM_ARN` secret must be available to the test
job, and its role must permit pulling the `postgis-arm` repository. Forked pull
requests do not receive repository secrets and cannot run this job without an
approved trusted execution strategy.

Each test subclassing `DbTestCase` creates an empty, uniquely named
`sweri_test_<uuid>` database from `template0`, installs PostGIS, and applies
`sweri_utils/tests/sql/query_schema.sql`. Import the base from
`sweri_utils.tests.db_support`. Tests can use `self.conn` for the autocommit
connection, `self.settings` for the maintenance database settings, and
`self.test_database.connect()` for additional test database connections.
During each test, `DB_NAME` points to the temporary database so connections
created from the environment use it as well; its previous value is restored
when the test database context exits. Environment variables are process-wide,
so database test contexts must not run concurrently in threads.
Override `schema_file` to use another SQL fixture. If overriding `setUp`, call
`super().setUp()` before loading synthetic data. Database cleanup is registered
with the test case and runs even when subclass setup or a test fails.
Load only synthetic data needed by each test and close any extra connections
before the test finishes. A forced process termination or an open connection
can prevent cleanup. In that
case, inspect the server and remove only the orphaned `sweri_test_<uuid>`
database after verifying it is no longer in use.

The checked-in SQL is a deliberately small, manually maintained test contract,
not an automated copy of the production geodatabase. When a query needs more
tables, columns, indexes, or constraints, add their reviewed definitions to
the SQL file alongside tests and representative synthetic data. Compare the
relevant definitions against the authoritative schema or the documented
scaffolding when it changes; the tests cannot detect production schema drift
automatically. Do not copy production data or assume this fixture implements
ArcGIS geodatabase-specific objects.

## error_flagging.py

Finds and flags errors in treatment index records. Error codes are added to the 'error' field and separated by a
semicolon ';'

Current error codes are:

- DUPLICATE_KEEP : Record has duplicates and should be used as the representative record
- DUPLICATE_DROP : Record is a duplicate and should be dropped during analysis
- DUPLICATE_ID : Two or more records share a unique_id
- HIGH-COST : Cost of treatment is greater than $10,000 per acre
- CHECK_UOM : Unit of Measure is listed as a unit that may affect cost calculations (EACH, MILES)
- SPATIAL : Geom of treatment is outside the state listed in state field
- LARGE_AREA : The polygon covers more than 3 million acres
- MODIFIED_SHAPE : The polygon had more than 10,000 vertices and was simplified to meet Esri geometry rules and load into the Viewer; only vertices within 0.000009° (1 m or less) of the new outline were removed
- BUFFERED_POINT : A state or NGO record that began as a point, buffered by NFT to match its reported acres
- BUFFERED_LINE : A state or NGO record that began as a line, buffered by NFT

More error details available here : [TWIG Data Resources](https://reshapewildfire.org/resources/twig-data-resources/)

## intersections

```
.
└── intersections                 # intersections package
    ├── sweri_intersections.py    # main script for running intersections
    ├── tasks.py                  # celery tasks for running intersections
    └── utilss.py                 # intersection specific utilities
```

Determines the geographic intersection between treatments and other layers of interest and calculates the geodesic area
of the overlap in acres. It uses celery to parallelize the processing of large numbers of intersections between each of
the source layers, listed below.

Current layers intersected:

1. [TWIG Treatment Index](https://gis.reshapewildfire.org/arcgis/home/item.html?id=3d8263f3ee89400fb9da5f5fb5bbf7f1)
2. [WFIGS Current Wildfire Perimeters](https://gis.reshapewildfire.org/arcgis/home/item.html?id=c537b9e406c64450b55e1be2a4ae7db9)
3. [WFIGS Interagency Wildfire Perimeters](https://gis.reshapewildfire.org/arcgis/home/item.html?id=6ecd119b49dd4a23bfb2565cb09c544f)
4. [Interagency Wildland Fire Perimeter History](https://gis.reshapewildfire.org/arcgis/home/item.html?id=d767df2022ae40ffbfa62a1243469404)
5. [US States](https://gis.reshapewildfire.org/arcgis/home/item.html?id=0081c306a470410fa7334164511a8407)
6. [US Census Counties](https://gis.reshapewildfire.org/arcgis/home/item.html?id=a5d6566f2c424e668cb53ce4bd391bc5)
7. [US Federal Lands](https://gis.reshapewildfire.org/arcgis/home/item.html?id=d9fbc27a04064b45954f94c3d60dced9)
8. [119th Congressional Districts](https://gis.reshapewildfire.org/arcgis/home/item.html?id=e3939b55dbea448abed5cc2c03075a6f)

## daily_progression.py

The `daily_progression.py` script is used to
query [WFIGS Current Wildfire Perimeters](https://gis.reshapewildfire.org/arcgis/home/item.html?id=c537b9e406c64450b55e1be2a4ae7db9)
and records any changes from the previous day. These changes are stored in order to visualize the daily progression of
wildfires over time.
This layer is time-enabled with both start and end times.

- start time field: `start_date`
- end time field: `removal_date`

If a record still exists
in [WFIGS Current Wildfire Perimeters](https://gis.reshapewildfire.org/arcgis/home/item.html?id=c537b9e406c64450b55e1be2a4ae7db9)
as of the last `daily_progression.py` run, removal_date for that record will be null

# Utilities, Docker, and Automation

This repository also contains the following related items:

- Module of utilities used by most of the scripts
- Docker related files running intersections processing
- Geoprocessing tools used by the SWERI RESHAPE TWIG Viewer
- Load testing using Locust
- Shell scripts for automating certain processes
- GitHub Actions workflow for unit testing

## sweri_utils package

Contains python modules with helper utilities used by scripts throughout the sweri-data-tools repository.

```
.
└── sweri_utils             # Utilities package
    ├── conversion.py       # Data conversion utilities
    ├── download.py         # Data download utilities
    ├── error_flagging.py   # Updates the error field in the treatment index
    ├── exceptions.py       # Custom exceptions
    ├── files.py            # File creation and management utilities
    ├── hosted.py           # utilities for working with hosted feature services
    ├── s3.py               # AWS s3 utilities
    ├── sql.py              # SQL utilities
    ├── sweri_logging.py    # general logging utilities
    ├── swizzle.py          # Data transformation utilities for hosted views
    └── tests/           # Focused test modules and shared database test support
```

## analysis

This directory contains the R scripts that Common Attributes filtering logic is based on as well as
notebooks used summarize treatments to generate 5 year reporting statistics.
## docker
The docker directory contains files for running intersections in a docker container. The [Dockerfile](docker/Dockerfile) is used to create a Docker image for running the intersections script in a
containerized environment.

There are four docker-compose files in the docker directory:

- [docker-compose.yml](/docker/docker-compose.yml), this is the base docker compose file with the app, rabbitmq, redis,
  and celery containers.
- [docker-compose.dev.yml](/docker/docker-compose.dev.yml), this file is used for local development and includes a
  volume mount for the app container to allow for live code changes, as well as services for pgadmin and a postgres
  database (with PostGIS).
- [docker-compose.staging.yml](/docker/docker-compose.staging.yml), this file is used for staging deployments and includes
  an external docker network for accessing the postgres database.
- [docker-compose.prod.yml](/docker/docker-compose.prod.yml), this file is used for production deployments and includes
  an external docker network for accessing the postgres database.
- 
The services defined in the docker-compose files are:

- **app**: Builds and runs the [intersections script](intersections/sweri_intersections.py). It depends on the database
  service, uses
  environment variables for
  configuration, and mounts the project directory to the container.
- **rabbitmq**: Runs a RabbitMQ message broker for handling task queues.
- **redis**: Runs a Redis server for caching and message brokering.
- **celery**: Runs a Celery worker that processes tasks from the RabbitMQ queue. It depends on the app and rabbitmq
  services and uses environment variables for configuration.
- **db**: (in dev only) Runs a Postgres database with PostGIS extension for local development and testing.
- **pgadmin**: (in dev only) Runs pgAdmin for managing the Postgres database.

In staging and production environments, the app and celery services connect to an external Postgres database.
### Docker environment Variables
```text 
PGADMIN_DEFAULT_EMAIL # default postgres user email
PGADMIN_DEFAULT_PASSWORD # default postgres user password
HOST_PGADMIN_DATA_PATH # host path to persist pgadmin data, for dev only
AWS_DEFAULT_REGION # default AWS region for watchtower, s3
DOCKER_IMAGE_NAME # docker image name to pull
COMPOSE_FILE # compose files to use, like docker-compose.yml:docker-compose.dev.yml

DB_USER # default user for the database
DB_PASSWORD # default password for DB_USER
DB_NAME # database name, usually sweri

DB_HOST # docker internal host or external host for staging/production
DB_PORT # port for the database, usually 5432
SCHEMA # schema for the treatment index, usually staging or sweri
```

## gp_tool

The gp_tool directory contains two scripts and associated `.atbx` files that are used for running and publishing
geoprocessing tools used by
the [SWERI RESHAPE TWIG Viewer](https://reshapewildfire.org/twig/layers).

- [aoi-intersections.py](gp_tool/aoi_intersections.py): This tool dynamically calculates intersections for an input are
  of interest and returns an Esri FeatureSet. The result is used to display metrics about the intersecting features in
  the TWIG Viewer [representative](https://reshapewildfire.org/twig/representatives)
  and [area summary](https://reshapewildfire.org/twig/area) tools.
- [gp_download.py](gp_tool/gp_download.py): This tool downloads features from an Esri Feature Service, and is used
  throughout the TWIG viewer.

## load_testing

The [locustfile.py](load_testing/locustfile.py) script is used for load testing the SWERI TWIG Viewer and associated
services using [Locust](https://locust.io/). It
simulates multiple users interacting with the application to measure its performance under load to help identify
performance bottlenecks.

## shell_scripts

This directory contains shell scripts which are used by a scheduler to automate the process of updating the treatment
index and daily progressions datasets.

## Gihub Actions

the [.github/workflows](.github/workflows) directory contains
a [GitHub Actions workflow file](.github/workflows/unit-test.yml) that runs unit tests on the [sweri_utils](sweri_utils)
module.


# Environment Variables
Here are the environment variables used by the scripts in this repository. Create a `.env` file in the root directory.
Links are as of 10/8/2025 and are subject to change without warning.
```text
ESRI_USER
ESRI_PW
ESRI_PORTAL_URL # ends in /arcgis
ESRI_ROOT_URL
SCRIPTS_DIR
CURRENT_FIRES=https://services3.arcgis.com/T4QMspbfLg3qTGWY/arcgis/rest/services/WFIGS_Interagency_Perimeters_Current/FeatureServer/0
NFPORS_URL=https://usgs.nfpors.gov/arcgis/rest/services/treatmentPoly/FeatureServer/0
FACTS_GDB_URL=https://data.fs.usda.gov/geodata/edw/edw_resources/fc/Actv_HazFuelTrt_PL.gdb.zip
HAZARDOUS_FUELS_URL=https://apps.fs.usda.gov/arcx/rest/services/EDW/EDW_HazardousFuelsTreatments_01/MapServer/15
COMMON_ATTRIBUTES_URL=https://apps.fs.usda.gov/arcx/rest/services/EDW/EDW_ActivityFactsCommonAttributes_01/MapServer/0
EXCLUSION_IDS # IDs of problem polygons for exclusion from NFPORS
INTERSECTION_SOURCES_URL # Feature service with write access for updating intersection sources and last run metrics
INTERSECTION_SOURCES_VIEW_URL=https://gis.reshapewildfire.org/arcgis/rest/services/Hosted/Staging_Intersection_Sources_view/FeatureServer # readonly view with intersection sources
STATE_DATA_SERVICE_URL=https://services.arcgis.com/4fG3YBzBoefRGq66/ArcGIS/rest/services/NASF_National_Fuels_Treatments_for_External_Use/FeatureServer/0
WEBMAP_ITEM_ID # portal webmap item ID to monitor
BOUNDARY_LAYER_GROUP # optional webmap group title, defaults to Administrative Boundaries
CLOUDWATCH_LOG_URL # optional override for the CloudWatch link in Slack status messages

AWS_DEFAULT_REGION # default AWS region for AWS services
S3_BUCKET  # s3 bucket for treatment_index gdb upload
S3_OBJ_NAME # name of the output file for s3 upload, .zip file
DB_HOST
DB_PORT
DB_USER
DB_PASSWORD
DB_NAME
SCHEMA
#CELERY_BROKER_AWS_ACCESS_KEY_ID # optional if using AWS SQS as the broker
#CELERY_BROKER_AWS_SECRET_ACCESS_KEY # optional if using AWS SQS as the broker
#CELERY_BROKER_TRANSPORT_OPTIONS # optional if using AWS SQS as the broker
#CELERY_RESULT_BACKEND # optional if using AWS Redis cache for result backend
POSTGRES_DB
POSTGRES_PASSWORD
POSTGRES_USER
INTERSECTIONS_DATA_ID_1 # hosted feature service item id for intersections output
INTERSECTIONS_DATA_ID_2 # hosted feature service item id for intersections output
INTERSECTIONS_VIEW_ID # hosted feature service item id for intersections output view


TREATMENT_INDEX_DATA_ID_1
TREATMENT_INDEX_DATA_ID_2
TREATMENT_INDEX_VIEW_ID
TREATMENT_INDEX_POINTS_DATA_ID_1
TREATMENT_INDEX_POINTS_DATA_ID_2
TREATMENT_INDEX_POINTS_VIEW_ID
DAILY_PROG_RUN_SYNC_HOSTED_UPLOAD # boolean for whether to upload daily progression output using celery group or synchronously
```
Failed hosted-upload chunks are split into smaller chunks in both modes.
Synchronous uploads retry inline; Celery uploads replace the failed task with a
group of smaller tasks. A failed single-feature upload is logged and not retried.

Core processing checks the configured webmap's operational layers and URL-based intersection sources at the end of each run, including after processing failures. Boundary layers in the named group must reference portal items whose service URLs match the map. The monitor checks service metadata and layer queries, and verifies each URL source's `uid_fields` against its service fields; database-table sources are not checked. It reports warnings in the processing status and logs without changing map visibility or failing processing. This is a point-in-time check, not a measure of long-term stability. Set `PORTAL_API_KEY` if the webmap or its items require portal access. Service URLs must be accessible without that key.

# TWIG Treatment Index Database Replica

Download a replica:

- [Full TWIG Treatment Index Copy](https://sweri-treament-index.s3.us-west-2.amazonaws.com/treatment_index.zip)

Create a replica using [treatment_index.py](#treatment_indexpy):

- [Lookup Tables and Treatment Index Schema](https://sweri-treatment-index.s3.us-west-2.amazonaws.com/database_scaffolding.zip)

The Lookup Tables and Treatment Index Schema download contains all tables and feature classes needed to run
treatment_index.py
on a local postgres database.

Tables and Feature Classes should be uploaded to the same postgres schema.

After the
initial setup, treatment_index.py
can target that schema and populate the treatment_index feature class.

# Citing the Treatment Index

We appreciate citations for TWIG, the Treatment Index, and this software because it lets us find out what people have
been doing with them and motivates further grant funding.

If you use this project, please cite the associated publication:

>Call, A., Tomczyk, N., Withnall, K.A. et al. A new geodatabase of fuel treatments across federal lands in the USA. Sci Data 12, 1485 (2025). https://doi.org/10.1038/s41597-025-05859-z

DOI: https://doi.org/10.1038/s41597-025-05859-z

Please [contact us](aidan-franko@nau.edu) for more information.

# Open Code & Reproducible Science

SWERI Data Tools exist to facilitate open and reproducible science and reporting. This code is available for reuse or modification under the [GPL v3]([url](https://www.gnu.org/licenses/gpl-3.0.en.html)) license. 
