# DataOps Pipeline with Apache Airflow, dbt and Databricks

A data engineering project combining **Apache Airflow, dbt, Databricks, Docker Compose and GitHub Actions** to build and manage a cloud-based data transformation workflow.

The project uses dbt to transform Databricks source tables into structured Bronze and Silver data models, while Docker Compose provides a local Apache Airflow environment and GitHub Actions automates dbt validation and production builds.

## Project Overview

This project demonstrates a modern DataOps workflow with an emphasis on:

- Running Apache Airflow locally using Docker Compose.
- Using CeleryExecutor with Redis and PostgreSQL for Airflow task execution and metadata storage.
- Connecting dbt to Databricks for SQL-based data transformations.
- Organizing data transformations using the Medallion Architecture.
- Applying data quality tests to important dimensions and fact-table columns.
- Automating dbt validation and production builds through GitHub Actions.
- Managing Python dependencies with `uv`.

## Architecture

```mermaid
flowchart TD
    A["Databricks Source Tables<br/>Customers • Products • Locations<br/>Payments • Orders"]
    B["dbt Source Definitions<br/>sources.yml"]
    C["Bronze Layer<br/>Staging and data quality"]
    D["Silver Layer<br/>Joined and enriched data"]
    E["Analytics / Downstream Consumers"]

    A --> B --> C --> D --> E

    subgraph AIRFLOW["Local Airflow Infrastructure - Docker Compose"]
        F["Airflow API Server"]
        G["Scheduler"]
        H["DAG Processor"]
        I["Celery Worker"]
        J["Triggerer"]
        K[("PostgreSQL<br/>Airflow Metadata")]
        L[("Redis<br/>Celery Broker")]
        G --> H
        G --> I
        L --> I
        F --> K
        G --> K
        I --> K
    end

    subgraph CICD["GitHub Actions"]
        M["Push to main / Manual Trigger"]
        N["Install Python 3.12<br/>Install dbt-databricks"]
        O["Create Databricks Profile"]
        P["dbt debug and dbt parse"]
        Q["dbt source freshness"]
        R["dbt build --target prod"]
        M --> N --> O --> P --> Q --> R
    end

    R -. "Builds dbt models in Databricks" .-> C
```

**Architecture note:** Airflow is currently configured as a local orchestration environment, but the repository does not yet include a project-specific DAG that triggers dbt. The GitHub Actions workflow independently executes the dbt production build. The diagram shows these components as separate parts of the current project.

## Technology Stack

| Technology | Purpose |
|---|---|
| Apache Airflow 3.4.0 | Workflow orchestration platform |
| CeleryExecutor | Distributed task execution |
| PostgreSQL 16 | Airflow metadata database |
| Redis 7.2 | Celery message broker |
| Docker Compose | Local infrastructure deployment |
| dbt Core | SQL transformation framework |
| dbt-databricks | Databricks adapter for dbt |
| Databricks | Cloud data platform |
| GitHub Actions | CI/CD automation |
| Python 3.12 | Python runtime |
| uv | Python dependency and environment management |
| SQL | Data transformation language |
## Repository Structure
![dbt dag](https://github.com/smogalloyubio/Dataops-Airflow-project/blob/main/projectfile/Screenshot%202026-12-04%20at%2004.27.05.png)
```text
Dataops-Airflow-project/
│
├── .github/
│   └── workflows/
│       └── dbt-dev.yml
│
├── config/
│   └── airflow.cfg
│
├── logs/
│
├── src/
│   └── dataops_airflow_project/
│       └── __init__.py
│
├── ubioworos/
│   ├── analyses/
│   ├── macros/
│   ├── models/
│   │   ├── source/
│   │   │   └── sources.yml
│   │   │
│   │   ├── bronze/
│   │   │   ├── bronze_dim_customer.sql
│   │   │   ├── bronze_dim_fact_table.sql
│   │   │   ├── bronze_dim_location.sql
│   │   │   ├── bronze_dim_order_status.sql
│   │   │   ├── bronze_dim_payment.sql
│   │   │   ├── bronze_dim_product.sql
│   │   │   ├── bronze_promo_product.sql
│   │   │   └── properties.yml
│   │   │
│   │   └── silver/
│   │       └── silver.sql
│   │
│   ├── seeds/
│   │   ├── lookup.csv
│   │   └── promo_product.csv
│   │
│   ├── snapshots/
│   ├── tests/
│   ├── dbt_project.yml
│   └── pyproject.toml
│
├── docker-compose.yaml
├── pyproject.toml
├── uv.lock
├── .python-version
└── .gitignore
```

## 1. Apache Airflow Infrastructure

The project uses Docker Compose to deploy an Apache Airflow environment based on CeleryExecutor.

The infrastructure includes:

| Service | Responsibility |
|---|---|
| Airflow API Server | Provides the Airflow web interface and API |
| Airflow Scheduler | Schedules and manages workflow execution |
| Airflow DAG Processor | Parses DAG files |
| Airflow Worker | Executes tasks through Celery |
| Airflow Triggerer | Handles deferred and asynchronous tasks |
| PostgreSQL | Stores Airflow metadata |
| Redis | Provides the Celery message broker |
| Airflow Init | Initializes the database and creates the initial administrator |

### Why CeleryExecutor?

CeleryExecutor allows Airflow to distribute task execution across workers rather than running every task directly in the scheduler.

Redis is used as the message broker, while PostgreSQL stores Airflow metadata and task execution information.

## 2. dbt and Databricks Transformation

The dbt project is located inside the `ubioworos/` directory.

It connects to Databricks and uses SQL models to transform existing source tables into structured datasets.

### Source Layer

The source definitions are maintained in:

`ubioworos/models/source/sources.yml`

The project defines source tables including:

- `dim_customer`
- `dim_product`
- `dim_location`
- `dim_payment`
- `dim_order_status`
- `fact_table`
- `silver`
- `promo_product` in the Bronze source schema

### Bronze Layer

The Bronze layer stages source data into individual dbt models.

Examples include:

- `bronze_dim_customer`
- `bronze_dim_product`
- `bronze_dim_location`
- `bronze_dim_payment`
- `bronze_dim_order_status`
- `bronze_dim_fact_table`
- `bronze_promo_product`

These models provide structured tables that can be used by subsequent transformation models.

### Silver Layer

The Silver model combines data from multiple Bronze models to produce an enriched transaction dataset.

The model joins:

- Fact table
- Customer dimension
- Product dimension
- Payment dimension

It also calculates business metrics such as:
![dbt documentation](https://github.com/smogalloyubio/Dataops-Airflow-project/blob/main/projectfile/Screenshot%202026-12-04%20at%2004.13.23.png)

**Gross Amount**

```sql
quantity * unit_price
```

**Discounted Amount**

```sql
(quantity * unit_price) * (1 - COALESCE(discount_pct, 0))
```

The model uses configurable left joins, allowing transaction records to remain in the result even when matching dimension records are unavailable.

### Gold Layer

A Gold layer is not yet implemented in the current repository. It can be added later for business-facing aggregations, reporting tables and analytical data products.

## 3. Data Quality and Testing

The project defines dbt data tests in:

`ubioworos/models/bronze/properties.yml`

Examples of implemented checks include:

- Unique customer and product keys.
- Not-null constraints on important identifiers.
- Accepted values for country, payment method and order status.
- Relationships between fact-table foreign keys and dimension tables.
- Non-negative quantity and price checks.

These checks help identify invalid or inconsistent records during the dbt build process.

## 4. GitHub Actions CI/CD

The GitHub Actions workflow is located at:

`.github/workflows/dbt-dev.yml`

### Workflow triggers

The workflow runs when:

- Code is pushed to the `main` branch.
- The workflow is manually triggered using `workflow_dispatch`.

### Pipeline execution

1. Checks out the repository.
2. Sets up Python 3.12.
3. Installs the dbt Databricks adapter.
4. Creates a temporary Databricks `profiles.yml`.
5. Validates the connection using `dbt debug`.
6. Parses the dbt project using `dbt parse`.
7. Runs source freshness checks.
8. Executes `dbt build` against the production target.

![gitaction workflow](https://github.com/smogalloyubio/Dataops-Airflow-project/blob/main/projectfile/Screenshot%202026-11-28%20at%2011.29.23.png)

### CI/CD workflow

```mermaid
flowchart TD
    A["Developer Pushes Code to main"] --> B["GitHub Actions Trigger"]
    B --> C["Checkout Repository"]
    C --> D["Configure Python 3.12"]
    D --> E["Install dbt-databricks"]
    E --> F["Create Databricks Profile"]
    F --> G["dbt debug"]
    G --> H["dbt parse"]
    H --> I["dbt source freshness"]
    I --> J["dbt build --target prod"]
    J --> K["Databricks Production Models Updated"]
```

## 5. GitHub Secrets and Configuration

The workflow expects the following GitHub Actions secrets:

| Secret | Purpose |
|---|---|
| `DATABRICKS_PROD_HOSTS` | Databricks workspace host |
| `DATABRICKS_PROD_HTTP_PATHS` | Databricks SQL warehouse HTTP path |
| `DATABRICKS_PROD_TOKEN` | Databricks authentication token |

Never commit Databricks access tokens or other credentials to the repository.

The workflow currently configures the Databricks catalog as `dbt_toturial_dev` and the schema as `source`, despite using a production target. Review this configuration before treating the target as an isolated production environment.

## 6. Local Setup and Installation

### Prerequisites

Install the following tools:

- Git
- Docker Desktop or Docker Engine
- Docker Compose
- Python 3.12
- uv
- A Databricks workspace and SQL warehouse

### Clone the repository

```bash
git clone https://github.com/smogalloyubio/Dataops-Airflow-project.git

cd Dataops-Airflow-project
```

### Install uv

```bash
pip install uv
```

### Install Python dependencies

```bash
uv python install 3.12

uv sync
```

The root Python project declares dbt Core and dbt-databricks dependencies. Airflow itself runs inside the Docker Compose containers.

### Configure environment variables

The Compose configuration expects an `.env` file. Create one:

```bash
touch .env
```

For local development, set the Airflow configuration variables as needed:

```env
AIRFLOW_UID=50000
_AIRFLOW_WWW_USER_USERNAME=airflow
_AIRFLOW_WWW_USER_PASSWORD=change_this_password
```

The Compose file supplies development defaults for the PostgreSQL and Redis services. Do not reuse those defaults in a production deployment.

## 7. Start Apache Airflow

Initialize the Airflow environment:

```bash
docker compose up airflow-init
```

Start the services:

```bash
docker compose up -d
```

Check the running containers:

```bash
docker compose ps
```

Access the Airflow web interface:

```text
http://localhost:8080
```

The default administrator credentials configured by the Compose file are:

```text
Username: airflow
Password: airflow
```

Change these credentials for your local environment.

To stop the environment:

```bash
docker compose down
```

To stop the environment and delete the PostgreSQL data volume:

```bash
docker compose down --volumes
```

**Warning:** Removing volumes deletes the locally stored Airflow metadata.

## 8. Configure dbt for Databricks

The dbt project uses the profile name `ubioworos`.

For local execution, create a `profiles.yml` file inside the `ubioworos/` directory.

Example:

```yaml
ubioworos:
  target: prod

  outputs:
    prod:
      type: databricks
      catalog: dbt_toturial_dev
      schema: source
      host: "{{ env_var('DATABRICKS_PROD_HOSTS') }}"
      http_path: "{{ env_var('DATABRICKS_PROD_HTTP_PATHS') }}"
      token: "{{ env_var('DATABRICKS_PROD_TOKEN') }}"
      threads: 2
```

Set the required environment variables before executing dbt commands.

Keep `profiles.yml` and all credentials out of Git.

## 9. Execute dbt Models

Navigate to the dbt project:

```bash
cd ubioworos
```

Check the Databricks connection:

```bash
dbt debug --target prod --profiles-dir .
```

Parse the dbt project:

```bash
dbt parse --target prod --profiles-dir .
```

Build the models and run their associated tests:

```bash
dbt build --target prod --profiles-dir .
```

Run the models without executing tests:

```bash
dbt run --target prod --profiles-dir .
```

Execute the data quality tests:

```bash
dbt test --target prod --profiles-dir .
```

Check source freshness:

```bash
dbt source freshness --target prod --profiles-dir .
```

## 10. Current Project Scope and Future Improvements

The repository provides a foundation for extending the project into a more complete automated DataOps platform.

Potential improvements include:

- Implement Airflow DAGs to orchestrate dbt execution.
- Add a dedicated development and production target with separate Databricks catalogs and schemas.
- Introduce a Gold layer for analytical reporting.
- Add automated pull-request validation before production deployment.
- Pin dbt adapter versions and use the project's locked dependency versions in CI.
- Add Airflow connections and secure credential management.
- Add retry policies, task dependencies and failure notifications.
- Add monitoring and alerting for Airflow workflows.
- Add documentation generation with `dbt docs generate`.


---

