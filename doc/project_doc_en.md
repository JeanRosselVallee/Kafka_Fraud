# Project Documentation 
This project aims to set up a complete data engineering pipeline using Apache Spark.

**Table of Contents**
---

- [1. Context](#1-context)
- [2. Specifications](#2-specifications)
- [3. Technical Solution](#3-technical-solution)
- [4. Administrator Guide](#4-administrator-guide)
- [5. Developer Guide](#5-developer-guide)
- [6. Data Scientist Guide](#6-data-scientist-guide)
- [7. Appendix: Glossary & Acronyms](#7-appendix-glossary-and-acronyms)

---

## 1. Context

### 1.1 Project Description

An e-commerce company continuously collects behavioral data on its users (visits, clicks, add-to-cart, purchases). The objective is to identify hesitant purchase sessions in order to offer personalized discount coupons. To do this, the Data Science team needs a structured, historical, and reliable training dataset covering several weeks of activity.

This project consists of designing and industrializing an extraction–transformation–loading (ETL) pipeline in the form of a Spark job (PySpark). This job is executed on demand by Data Scientists on a Hadoop cluster (Google Cloud Dataproc). It produces an output table aggregated at the `(session utilisateur × article)` level, which will serve as input for a purchase completion predictive model.

### 1.2 Business Objectives

- **Provide Data Scientists** with a rich training dataset, updatable over any date range (up to several months).
- **Automate** the calculation of behavioral features (number of views, session duration, history of previous sessions, etc.) for each session–item pair.
- **Guarantee reproducibility** and traceability of extractions, via explicit parameterization (dates, destination) and execution on a standardized Cloud environment.
- **Enable scaling** to data volumes on the order of several hundred million events (7 months of data, monthly CSV files of 5 to 9 GB).


---

## 2. Specifications

### 2.1 Functional Objectives
- **Data Ingestion**: Retrieval of raw data from various sources.
- **Data Transformation**: Cleaning and aggregation using Spark.
- **Deployment**: Making the transformed results available.

### 2.2 Business Needs & Management Rules

**Execution Parameters** – The Data Scientist launches the job with three mandatory parameters:

- `DATE_START` (ISO UTC format `YYYY-MM-DD HH:MM:SS`) – start of the extraction period.
- `DATE_END` (same format) – end of the period, with the constraint `DATE_START < DATE_END`.
- `DESTINATION` – output path (S3, GCS, or HDFS) where the final CSV file will be placed.

If `DESTINATION` is not provided, the job writes by default to a predefined HDFS directory (`hdfs:///default/output`).

**Output Table Content** – Each row corresponds to a `(user_session, product_id)` pair and must contain:

- **Product Information**: `product_id`, `category_code`, `brand`, `price`.
- **Purchase Indicator**: `purchased` (1 if the item was purchased during the session, 0 otherwise).
- **Product Views**: `num_views_product` (number of `view` events for this item in the session).
- **Total Session Views**: `num_views_session` (number of distinct items viewed in the session).
- **Session Start Timestamp**: `start_time` (HH:MM) and `start_weekday` (day name).
- **Session Duration**: `duration` (in seconds, between first and last event).
- **User History**: `num_prev_sessions` (number of previous sessions by the same user) and `num_prev_product_views` (number of previous views of this product by this user).

**Cleaning Rules** – Sessions associated with multiple distinct `user_id` are discarded (data inconsistency).

### 2.3 Data Description

**Source** – Monthly CSV files (October 2019 to April 2020) initially hosted on AWS S3, then transferred to a GCS bucket via a dedicated transfer job (`job_transfer.py`).

**Raw File Schema** (see section [Input - raw CSV file](#341-input-raw-csv-file)):

**Volume** – A monthly file contains approximately 60 million rows. The job must be able to process several consecutive months (e.g., 2 months = ~120 M rows).

### 2.4 Project Steps

1. **Prototyping on a Sample** – Create a Spark script on a sample of data. The goal of this first step is to create a Spark script that will allow describing step-by-step the different stages to obtain the output table based on its constraints in a Jupyter Notebook. In this first task, only a sample of the data will be used to avoid overloading the calculations.

2. **Parameterization and Target Writing** – Parameterize the Spark script and write the output table to a target system. Having stored the data on an object storage system (AWS S3, GCS, or HDFS), the script must be adapted to take into account the DESTINATION, DATE_START, and DATE_END parameters when launching the Spark job. The script must also be adapted to save the output table in CSV format at the DESTINATION path specified as a parameter.

3. **Real-World Testing** – Test the Spark job under real conditions. By launching a Hadoop cluster in the Cloud, test the Spark job by executing it with DATE_START and DATE_END over two different months with a 2-week gap.

4. **Documentation and Delivery** – Write a guide (README file) explaining the project code and allowing quick onboarding to the project from the Git repository.

### 2.5 Development Environment: Dataproc Sandbox

The environment is a GCP Cloud sandbox with the following components for submitting the Spark job with the desired parameters.

- Dataproc cluster named `main-cluster`, region `us-central1`, with Spark and Hadoop pre-installed.
- GCS bucket to store the transformed output CSV files.
- Storage Transfer Service (STS) to copy files from public URLs to a GCS bucket.
- Time constraints – The sandbox has a limited lifespan of 4 hours. All results are therefore deleted after this period.

# 3. Technical Solution

<img src="../docs/infographic_workflow_river.png" width="90%">


## 3.1 Tools

| Category | Tool / Service | Usage |
|-----------|----------------|-------|
| Language | Python 3.14 | Development of ETL scripts |
| Big Data Framework | PySpark (via pyspark) | Distributed processing on cluster |
| Orchestration | Bash (`run_all_scripts.sh`) | Sequencing of steps (setup, transfer, ETL) |
| Cloud Provider | Google Cloud Platform (GCP) | Infrastructure and services |
| Object Storage | Google Cloud Storage (GCS) | Bucket for raw data, scripts, and outputs |
| Distributed Computing | Google Cloud Dataproc (Spark / Hadoop) | Ephemeral cluster for Spark job execution |
| Data Transfer | Storage Transfer Service (STS) | Copy from public URLs (S3) to GCS |
| Authentication | gcloud CLI + Application Default Credentials (ADC) | Secure access to GCP APIs |
| Testing | Pytest | Unit and integration validation |
| Configuration Management | configparser (INI) + argparse | Centralized parameters and command-line override |
| Logging | logging (Python) | Colored console logs + file |


## 3.2 Project Tree Structure
```bash
.
├── src/
│   ├── config.ini
│   ├── job_spark.py        # Spark job
│   ├── job_transfer.py     # AWS → GCS transfer utility
│   ├── lib_common.py       # Shared utilities
│   ├── nbook_prototype.ipynb # Required with R/W to local storage
│   └── nbook_cloud.ipynb   # Optional with R/W to GCS
├── log/
│   ├── run_all_scripts_<timestamp>.log
│   ├── job_transfer.log
│   └── test_etl_job.log
├── tests/
│   ├── mock_data.csv       # Sample input for tests
│   ├── expected_output.csv # Reference output
│   └── test_etl_job.py     # Pytest suite
├── pytest.ini              # Pytest configuration
├── setup_dev_env.sh        # Dev environment setup
├── requirements.txt        # Python dependencies
├── run_all_scripts.sh      # Convenience runner
├── setup_data_services.sh  # GCS/S3 bucket provisioning
└── README.md
```

**Roles of Key Files:**
- `lib_common.py` – shared classes and functions (configuration, logging, GCS access, generation of monthly file names).
- `job_transfer.py` – transfer of raw files from S3 (public URLs) to the GCS bucket via STS.
- `job_spark.py` – main ETL job: CSV reading, cleaning, feature engineering, CSV writing.
- `config.ini` – storage parameters, Spark (thresholds), logging, and debugging.
- `run_all_scripts.sh` – orchestrator: setup, transfer, Spark submission with parameters.
- `tests/` – mock datasets and expected results + Pytest suite.
- `requirements.txt` – Python dependencies (pyspark, google-cloud-storage, etc.)

## 3.3 Architecture

### 3.3.1 Data Flow Diagram
```mermaid
%%{init: {'flowchart': {'rankSpacing': 30}}}%%
flowchart TD
  %% Define styles (couleur d'arrière-plan des blocs)
  classDef lightblueStyle fill:#e3f2fd,stroke:#0d47a1,stroke-width:2px;
  classDef greenStyle fill:#e8f5e9,stroke:#1b5e20,stroke-width:2px;
  classDef yellowStyle fill:#fff9c4,stroke:#f9a825,stroke-width:2px;
  classDef orangeStyle fill:#ffcc80,stroke:#e65100,stroke-width:2px;
  classDef compact font-size:10px

  %% Nœuds / flèches
  A["Data Scientist (launches script with parameters)"]:::compact --> B[run_all_scripts.sh];
  B:::compact --> C[setup_env_dev.sh]:::compact;
  B:::compact --> D[setup_data_services.sh]:::compact;
  B:::compact --> E[job_transfer.py];
  E:::compact --> F[S3 URLs];
  F:::compact --> G[Storage Transfer Service];
  G:::compact --> H["GCS Bucket (data/raw/)"];
  B:::compact --> I[job_spark.py];
  H:::compact --> I;
  I:::compact --> J["Dataproc Cluster (Spark/Hadoop)"]:::compact;
  J:::compact --> K["GCS Bucket (data/processed/)"]:::compact;
  K:::compact --> L["Data Scientist (obtains CSV)"]:::compact;

  %% Associer chaque nœud à une couleur stylisée
  class A greenStyle;
  class B orangeStyle;
  class C yellowStyle;
  class D yellowStyle;
  class E yellowStyle;
  class F lightblueStyle;
  class G lightblueStyle;
  class H lightblueStyle;
  class I yellowStyle;
  class J lightblueStyle;
  class K lightblueStyle;
  class L greenStyle;
  ```

Detailed Flow:

1. Initial Injection – Monthly CSV files are hosted on AWS S3 (public URLs).
2. Transfer – job_transfer.py builds a list of URLs, generates a TSV file, creates an STS job that copies the files to the GCS bucket in data/raw/.
3. ETL – job_spark.py is submitted to Dataproc. It reads the monthly files corresponding to the DATE_START – DATE_END range, applies transformations (cleaning, aggregations by session/product, historical windows) and writes the result as CSV to DESTINATION.
4. Retrieval – The Data Scientist downloads the CSV file from the specified path.


### 3.3.2 Sequence Diagram
```mermaid
sequenceDiagram
    actor DS as Data Scientist
    participant Orch as run_all_scripts.sh
    participant STS as Storage Transfer Service
    participant GCS as Cloud Storage
    participant DP as Dataproc Cluster
    DS->>Orch: ./run_all_scripts.sh -f all -s ... -e ... -d ...
    Orch->>Orch: Setup ENV (venv, deps)
    Orch->>STS: Créer job transfert (TSV URLs)
    STS->>GCS: Copier data/raw/YYYY-Mon.csv
    STS-->>Orch: Succès transfert
    Orch->>DP: gcloud dataproc jobs submit pyspark job_spark.py
    DP->>GCS: Lire data/raw/
    DP->>DP: ETL (Clean, Agg, Window)
    DP->>GCS: Écrire data/processed/.../part-*.csv + _SUCCESS
    DP-->>Orch: Job Succeeded
    Orch-->>DS: Chemin sortie GCS + Logs
```

The diagram illustrates the typical execution flow of the Blent Spark pipeline when a Data Scientist launches the job from their workstation.

This flow shows how the orchestration scripts, the transfer service, and the Spark cluster interact sequentially to go from raw data from URLs to an exploitable output table in GCS.


1. Initiation
    - The Data Scientist executes the orchestration script `run_all_scripts.sh` specifying the parameters for the period to process (DATE_START, DATE_END) and the GCS destination path.

2. Pre‑configuration
    - `run_all_scripts.sh` first triggers setup_env_dev.sh, which installs the Python environment (venv) and the dependencies listed in requirements.txt.
    - Then, it launches setup_data_services.sh, which handles GCP authentication (gcloud auth), creation of the GCS bucket (if needed), and assignment of the necessary IAM roles (Storage Admin, Service Account Admin, etc.).

3. Raw Data Transfer
    - The script invokes job_transfer.py.
    - This retrieves the list of public URLs containing the monthly CSV files.
    - A TSV file containing the URLs and their sizes is generated and then uploaded to the GCS bucket, in the data/raw/ directory.
    - The Storage Transfer Service (STS) copies the files from the URLs to the GCS bucket, displaying progress in percentage and volume.

4. Spark Job Execution
    - After the transfer, `run_all_scripts.sh` submits the Spark job via gcloud dataproc jobs submit pyspark job_spark.py.
    - The Dataproc cluster (Spark/Hadoop) starts, reads the CSV files from the data/raw/ bucket, applies the cleaning, aggregations, and window calculations defined in job_spark.py.
    - The job writes the final result as partitioned CSV (part-*.csv) in the data/processed/ directory of the GCS bucket, then creates the _SUCCESS file to indicate success.

5. Retrieving results
    - Once the job is complete, the Data Scientist uses gcloud storage cp or gcloud storage cat to download or concatenate the CSV files from the provided GCS path. 

## 3.4 Data Schema

### 3.4.1 Input (raw CSV file)

| Column | Type | Description |
|---------|------|-------------|
| `event_time` | string (UTC) | Event timestamp |
| `event_type` | string | `view`, `purchase`, `cart`, etc. |
| `product_id` | string | Product identifier |
| `category_id` | string | Category identifier |
| `category_code` | string | Category code (can be `nan`) |
| `brand` | string | Brand (can be `nan`) |
| `price` | double | Unit price |
| `user_id` | string | User identifier |
| `user_session` | string | Session identifier (temporary) |

### 3.4.2 Output (final CSV – session × item grain)

| Column | Type | Description |
|---------|------|-------------|
| `product_id` | string | Product identifier |
| `category_code` | string | Category code |
| `brand` | string | Brand |
| `price` | double | Unit price |
| `user_session` | string | Session concerned |
| `purchased` | int (0/1) | Purchase of the item in the session |
| `num_views_product` | int | Number of views of the item in the session |
| `num_views_session` | int | Number of distinct items viewed in the session |
| `start_time` | string (HH:MM) | Session start time |
| `start_weekday` | string | Day of the week (e.g., Monday) |
| `duration` | long | Session duration (seconds) |
| `num_prev_sessions` | int | Number of previous sessions for the user |
| `num_prev_product_views` | int | Number of previous views of this product by the user |


### 3.5 Project Step Implementation
The project was implemented following the steps detailed in section [2.4 Project Steps](#24-project-steps)

1. **Prototyping on a sample** – A Jupyter notebook [nbook_prototype.ipynb](../src/nbook_prototype.ipynb) was created to design the Spark transformations step by step on a 150 MB extract (October 2019 sample). This notebook was used to validate the calculation formulas (aggregations, windows, joins) and to define the final table structure.

2. **Parameterization and target writing** – The script [job_spark.py](../src/job_spark.py) was adapted to read the parameters `DESTINATION`, `DATE_START`, `DATE_END` via `argparse`. The output is written as CSV to the target system (GCS or HDFS). The file `config.ini` centralizes default values (paths, cache thresholds, date format).

3. **Unit and integration tests** – The directory `tests/` contains:
   - [mock_data.csv](../tests/mock_data.csv) – a small synthetic dataset.
   - [expected_output.csv](../tests/expected_output.csv) – the corresponding reference output.
   - [test_etl_job.py](../tests/test_etl_job.py) – a Pytest suite that validates the cleaning, aggregation, and feature calculation functions on the mock, as well as the integration of the complete pipeline (extraction → transformation → in-memory loading).
   
   See [test_job_spark_20260724_2358.log](./test_job_spark_20260724_2358.log) which shows the test execution.

4. **Real-world testing** – A connection to a Dataproc cluster (Hadoop + Spark) was established via `setup_data_services.sh`. The job was run with two-month ranges to validate performance and stability. See [run_all_scripts_20260727_1439.log](./run_all_scripts_20260727_1439.log) for the period 2019-12-01 → 2020-02-01.

5. **Documentation and delivery** – A complete `README.md` describes the architecture, prerequisites, installation and execution commands, as well as expected results.

## 3.6 Data Referencing

### 3.6.1 Source Storage (Initial Ingestion)
- **Format** : Monthly CSV, named `YYYY-Mon.csv` (e.g., `2019-Oct.csv`).
- **Initial location** : Public AWS S3 URLs (parameter `SOURCE_URL_DIR` in `config.ini`).
- **Example** : `https://blent-learning-user-ressources.s3.eu-west-3.amazonaws.com/projects/9c15cb/2019-Oct.csv`

### 3.6.2 Spark DataFrames (in-memory)
- **Raw DataFrame** : direct reading of CSVs with `spark.read.csv(..., inferSchema=False)` – all columns as `string`.
- **Cleaned DataFrame** : after filtering inconsistent sessions (multiple `user_id`).
- **Filtered DataFrame** : after applying filters `DATE_START` and `DATE_END` on `event_time`.
- **Intermediate Feature DataFrames** :
  - `sdf_per_product` : aggregation by `(user_session, product_id)` – calculation of `purchased` and `num_views_product`.
  - `sdf_per_session` : aggregation by `user_session` – calculation of `num_views_session`, `start_time`, `weekday`, `duration`, `num_prev_sessions` (via window).
  - `sdf_features` : join between the two, then addition of `num_prev_product_views` (via window on `(product_id, user_id)`).

### 3.6.3 Destination Storage
- **Format** : CSV with header, written in `overwrite` mode.
- **Path** : parameter `DESTINATION` (e.g., `gs://bucket9/data/processed/run_20260714`).
- **Generated files** : multiple `part-*.csv` (coalesce or repartition depending on volume).
- **Success file** : `_SUCCESS` present if the write is complete.

## 3.7 Traceability Matrix

| Functional Requirement | Technical Implementation | File / Function | Associated Test |
|------------------------|--------------------------|-------------------|--------------|
| Parameters DATE_START, DATE_END, DESTINATION | argparse + config.ini | `job_spark.py` (parse_arguments) / `run_all_scripts.sh` | `test_etl_job.py` (mock with dates) |
| Date range filtering | `filter(col("event_time") >= start & <= end)` | `transform()` in `job_spark.py` | Verification on mock |
| Default HDFS output if DESTINATION empty | Default value in argparse | `parse_arguments()` | Test with `DESTINATION=None` |
| ** Multi-user session cleaning | `groupBy("user_session").count().filter(count>1)` then `left_anti` | `clean_data()` | `test_clean_data()` |
| Calculation of `purchased` | `max(event_type == "purchase")` by group | `get_features_per_product()` | `test_purchased_flag()` |
| Calculation of `num_views_product` | `sum(event_type == "view")` by group | `get_features_per_product()` | `test_num_views_product()` |
| Calculation of `num_views_session` | `countDistinct(product_id)` filtered on `view` | `get_features_per_session()` | `test_num_views_session()` |
| Calculation of `duration` | `unix_timestamp(max) - unix_timestamp(min)` | `get_features_per_session()` | `test_duration()` |
| Calculation of `start_time` / `start_weekday` | `date_format(min(event_time), "HH:mm")` and `"EEEE"` | `get_features_per_session()` | `test_start_metadata()` |
| Calculation of `num_prev_sessions` | Window `Window.partitionBy("user_id").orderBy("temp_start_dt").rowsBetween(-∞, -1)` | `get_features_per_session()` | `test_num_prev_sessions()` |
| Calculation of `num_prev_product_views` | Window on `(product_id, user_id)` with `sum(num_views_product)` before session | `get_features_per_product_per_session()` | `test_num_prev_product_views()` |
| CSV writing | `df.write.mode("overwrite").csv(path, header=True)` | `load()` | Verification of `_SUCCESS` presence |
| ** Volume management | Conditional cache (`persist`) + repartition (`repartition(optimal)`) | `transform()` and `get_optimal_nb_partitions()` | Performance test on 2 months |
| ** Logging and monitoring | `logging` + `run_all_scripts.sh` redirects stdout/stderr to log | `lib_common.py` / shell | Log verification |

**: Requirements added by our implementation choices

## 3.8 Improvement Choices

### 3.8.1 Performance – cache and partitioning
- **Conditional cache** : The DataFrame after filtering is persisted (`sdf.persist()`) only if its row count is less than `MAX_NB_CACHED_ROWS` (200 M). This threshold avoids saturating executor memory while optimizing the two branches (product and session aggregation) derived from the same source.
- **Optimized repartitioning** : Before writing, the output DataFrame is repartitioned into `optimal_nb_partitions = max(10, sdf_count / 200_000)`. This balances the load and avoids files that are too large or too numerous.
- **Reading without inferSchema** : All columns are read as `string` to speed up ingestion. Conversions are performed only when necessary (e.g., `event_time`).
- **Use of `spark.sql.legacy.timeParserPolicy=LEGACY`** : Allows accepting the "UTC" suffix in timestamps without error.

### 3.8.2 Robustness
- **Parameter validation** : Verification that `DATE_START < DATE_END` and that `DESTINATION` is indeed a sub-path of the bucket.
- **Error handling** : Try/except in `main()` with `sys.exit(1)` in case of failure, and systematic logging of the current step.
- **Source file presence** : Before submitting the Spark job, `job_transfer.py` checks that the URLs are accessible (HEAD request) and that the files are indeed present in the bucket after transfer.
- **STS transfer monitoring** : The script `monitor_transfer()` periodically queries the STS job status and displays progress (percentage, volume transferred) until completion.
- **Cache management** : The feature DataFrame is cached with `cache()` before counting rows, avoiding re-reading the data.

### 3.8.3 Security
- **Application Default Credentials (ADC) authentication** : Calls to GCP APIs use `google.auth.default()`, which retrieves the credentials of the logged-in user via `gcloud auth application-default login`.
- **Secret management** : No plaintext secrets in the code. Credentials are those of the operator (IAM); the STS service account is managed automatically by Google.
- **Limited bucket access** : IAM policies are applied via `setup_data_services.sh` (role `storage.objectAdmin` for the operator, `storage.admin` for the STS account).
- **Secure logging** : Logs do not contain sensitive data (user_id, session_id are technical identifiers).
- **Role separation** : The transfer uses a Master service account (managed by the user) and a Worker account (managed by Google) – permissions are strictly limited to necessary operations.

# 4 Administrator Guide

## 4.1 Deployment

### Step 1: Cloud Infrastructure Preparation

Before any deployment, the administrator must ensure that the GCP prerequisites are met. They must have an active GCP project with billing enabled, and possess the following IAM roles: Storage Admin, Service Account Admin, and Dataproc Admin. The necessary APIs (Dataproc, Cloud Storage, Storage Transfer Service, IAM) must be enabled on the project via the GCP console or the command below.

```bash
gcloud services enable dataproc.googleapis.com storage.googleapis.com storagetransfer.googleapis.com iam.googleapis.com
```

The administrator then verifies that the config.ini file contains the correct identifiers for the bucket (BUCKET_NAME) and region (REGION). If the bucket name is already in use, they will need to choose another and update the configuration. The connection to the Dataproc cluster will be made automatically by the script `setup_data_services.sh`. To verify that the APIs are enabled, use:

```bash
gcloud services list --enabled --filter="NAME:dataproc OR NAME:storage OR NAME:storagetransfer"
```

### Step 2: Cloning and Software Configuration

The administrator clones the Git repository containing all the sources onto the local machine or a bastion VM. They then execute the `script setup_env_dev.sh` which automatically installs GCloud CLI (if absent), creates a Python virtual environment (venv_spark), and installs all dependencies listed in requirements.txt. This script is designed to be idempotent: it can be re-executed without side effects.

```bash
git clone <url-du-depot>
cd <nom-du-projet>
source ./setup_env_dev.sh
```

Once the environment is ready, the administrator verifies that the paths in config.ini are correct, especially LOG_DIR for local logging and the default values of Spark parameters. They can also adjust the MAX_NB_CACHED_ROWS threshold based on the available memory on the Dataproc executors. No modification of the source code is normally required, except for specific adaptations (e.g., changing the date format or adding a new output column). To test that the environment is operational:

```bash
python3 -c "import pyspark, google.cloud.storage; print('OK')"
```

### Step 3: Role and Permission Management

The administrator must ensure that the operator user (the one executing the scripts) has the appropriate IAM rights. The script `setup_data_services.sh` automatically checks that the operator has the roles/iam.serviceAccountAdmin role to create the Storage Transfer Service service account. If not, the administrator must assign this role via the GCP console or using the following command:

```bash
PROJECT_ID=$(gcloud projects list --filter='projectId:blent-sandbox-*' --format='value(projectId)' --limit=1)
OPERATOR_EMAIL=$(gcloud config get-value account)
gcloud projects add-iam-policy-binding $PROJECT_ID \
    --member="user:$OPERATOR_EMAIL" \
    --role="roles/iam.serviceAccountAdmin"
```

The same script creates the GCS bucket and assigns access policies: the storage.objectAdmin role for the operator, and the storage.admin role for the STS service account (identified by project-{PROJECT_NUMBER}@storage-transfer-service.iam.gserviceaccount.com). If the administrator wishes to further restrict access, they can adjust these roles after execution. Finally, they must ensure that the Dataproc service account (default compute-engine) has at least the storage.objectAdmin role on the bucket to read scripts and data, and write results.

```bash
BUCKET_NAME=$(grep "^BUCKET_NAME =" ./src/config.ini | cut -d" " -f 3)
PROJECT_NUMBER=$(gcloud projects describe $PROJECT_ID --format='value(projectNumber)')
STS_AGENT="project-${PROJECT_NUMBER}@storage-transfer-service.iam.gserviceaccount.com"
gcloud storage buckets add-iam-policy-binding gs://$BUCKET_NAME \
    --member="serviceAccount:$STS_AGENT" \
    --role="roles/storage.admin"
```

#### Required roles for file transfer

|          Action              |Component |      Required Role         |    Token    | GCP Backend |
|------------------------------|----------|----------------------------|-------------|-------------|
| Create Bucket                | Operator | storage.admin              | Token       | GCS API     |
| Grant objectAdmin to Operator| Operator | storage.admin              | Token       | IAM Service |
| Create Key for Master SA     | Operator | iam.serviceAccountAdmin    | Token       | IAM API     |
| Create STS Agent             | Operator | serviceusage.service<br>.UsageConsumer (incl.)         | Token       | STS API     |
| Grant storage.admin to Worker| Operator | storage.admin              | Token       | IAM Service |
| Upload TSV File              | Operator | storage.objectAdmin        | Token       | GCS API     |
| Create/Run/Monitor Job       | Master   | storagetransfer.user (auto)| Credentials | STS API     |
| Perform Data Transfer        | Worker   | storage.admin              | Token       | GCS API     |
| List Transferred Files       | Operator | storage.objectViewer (auto)| ADC         | GCS API     |

**Legend:**
- Operator: GCP User. Master: User-managed Service Account. Worker: Google-managed STS Agent
- incl.: included in the role Project Owner of the Operator; auto : automatically granted

## 4.2 Monitoring & Operations

### Cloud Transfer Job

The transfer job `job_transfer.py` is launched automatically by `run_all_scripts.sh`. During its execution, it displays progress in the console as a percentage and volume of data transferred (e.g., "45.3% of 120.5 MB"). The administrator can monitor the detailed job status via the GCP console, in the "Storage Transfer" -> "Jobs" section. There they will find complete metrics: number of successful files, any failures, bytes copied, duration.

In case of failure, the script generates an explicit error in the logs and stops execution. Common causes are: inaccessible source URL (404 error), insufficient STS permissions, or full destination bucket. The administrator can consult the local log file (in LOG_DIR/run_all_scripts_<timestamp>.log) to get the exact error context. To list active transfer jobs:

```bash
gcloud transfer jobs list
```

To monitor a specific job from the command line:

```bash
gcloud transfer jobs describe <JOB_NAME> --project=$PROJECT_ID
```

### Cloud Spark Job

The Spark job is submitted via the gcloud dataproc jobs submit pyspark command from `run_all_scripts.sh`. The administrator can track its progress in two ways:

1. **Console interface** : via "Dataproc" -> "Jobs", they can view stages, tasks, and executor logs.
2. **Command line** : to list submitted jobs and retrieve driver logs in case of failure.

```bash
gcloud dataproc jobs list --cluster=main-cluster --region=us-central1 --state-filter=ACTIVE
gcloud dataproc jobs describe <JOB_ID> --region=us-central1
gcloud dataproc jobs wait <JOB_ID> --region=us-central1
```

If the job fails, the administrator can consult the driver log (in the Dataproc console or via the command above) to identify the cause (e.g., insufficient memory, incorrect schema, invalid date). They can adjust allocated resources by modifying Spark properties via the --properties parameter in `run_all_scripts.sh`. To increase executor memory, add for example:

```bash
--properties="spark.executor.memory=8g,spark.executor.cores=4"
```

### Script `run_all_scripts.sh`

This script is the single entry point for the administrator. It can be launched with different arguments to partially execute the pipeline:

**Default (without option)** : executes all steps (setup, transfer, Spark).

```bash
./run_all_scripts.sh
```

**With -f transfer** : only runs the transfer and Spark job (skips the initial setup).

```bash
./run_all_scripts.sh -f transfer -s "2019-10-01 00:00:00" -e "2019-10-16 00:00:00"
```

**With -f spark** : only runs the Spark job (data must already be present).

```bash
./run_all_scripts.sh -f spark -d "gs://$BUCKET_NAME/data/processed/run_manual"
```

The parameters -s (DATE_START), -e (DATE_END), and -d (DESTINATION) are passed to both jobs. The administrator must ensure that DESTINATION is a sub-path of the GCS bucket (automatically verified by the script). The script generates a unique identifier based on the timestamp for each execution, which prevents overwriting previous results. To force an explicit job name:

```bash
./run_all_scripts.sh -f spark -d "gs://$BUCKET_NAME/data/processed/campaign_q3_2026"
```

### Local log files

All logs are redirected both to the console (with color codes for easy reading) and to a file in the LOG_DIR directory defined in config.ini. The file name follows the format run_all_scripts_<YYYYMMDD_HHMM>.log. These logs contain all outputs from sub-processes (transfer and Spark), with timestamps and log levels (INFO, ERROR). The administrator can consult these files to:

Audit the parameters used in each execution.

```bash
grep -E "python3 | submit |   • [A-Z_]*: " ./log/run_all_scripts_*.log | tail -5
```

Diagnose errors without having to restart the console.

```bash
grep -i "error" ./log/run_all_scripts_$(date +"%Y%m%d_%H%M").log
```

View the Spark worker configuration.

```bash
grep "Executor Configuration" ./log/run_all_scripts_*.log
```

It is recommended to regularly purge this directory (or set up log rotation) to avoid saturating local storage. If LOG_DIR is left empty in config.ini, no log file is created (only the console is used). To automate rotation:

```bash
find ./log -name "run_all_scripts_*.log" -mtime +30 -delete
```

### 4.3 Error Management

## Common Incident Resolution Table

| Symptom (Log / UI) | Probable Root Cause | Corrective Action (Runbook) | Escalation |
|---------------------|----------------------|----------------------------|----------|
| `FAILED: Transfer job` + `PERMISSION_DENIED` | STS service account missing role `storage.admin` on bucket | `gcloud storage buckets add-iam-policy-binding ... --role=roles/storage.admin --member=serviceAccount:project-...@storage-transfer...` | Cloud Ops |
| `OutOfMemoryError` / `ExecutorLostFailure` | `MAX_NB_CACHED_ROWS` too high / partition too large | 1. Lower `MAX_NB_CACHED_ROWS` in `config.ini`<br>2. Increase `--properties=spark.executor.memory=8g,spark.executor.cores=4` | Data Eng |
| `_SUCCESS` missing + `part-*` empty | Date filter excludes all data / CSV schema changed | Check `DATE_START/END` vs file names `YYYY-Mon.csv` + Validate source header | Data Scientist |
|`YarnScheduler: Lost executor ... bad node ... Killed ...`| insufficient memory on workers | Even if the task is relaunched successfully, it is better to increase the memory allocated to workers | Cloud Ops |

# 5 Developer Guide

## 5.1 Running the scripts
All scripts can be executed individually. Alternatively, their sequential execution has been automated. They must all be run from the project root.

### 5.1.1 Simplified execution
The orchestration script **run_all_scripts.sh** runs all or part of the project scripts.

```bash
# Full Pipeline Execution (setup, transfer, Spark)
./run_all_scripts.sh

# Executes only transfer and Spark job (no initial setup)
./run_all_scripts.sh -f transfer -s "2019-12-01 00:00:00" -e "2019-12-31 00:00:00"

# Executes only Spark job (transfer already done)
./run_all_scripts.sh -f spark -d "gs://mon-bucket/processed/experiment_v2"

# Run with custom parameters
./run_all_scripts.sh -f spark -s "2020-01-01 00:00:00" -e "2020-01-31 00:00:00" -d "gs://mon-bucket/data/processed/campaign_2026"
```

### 5.1.2 Individual job execution

#### `job_transfer.py`
```bash
python3 -m src.job_transfer --DATE_START="YYYY-MM-DD HH:MM:SS" --DATE_END="YYYY-MM-DD HH:MM:SS"
```

#### `job_spark.py`
```bash
BUCKET_NAME=`grep "^BUCKET_NAME =" ./src/config.ini | cut -d" " -f 3`
GCS_PATH="gs://$BUCKET_NAME"
FILEPATHS="src/config.ini src/job_spark.py src/lib_common.py"
for PATH_i in $FILEPATHS; do
    gcloud storage cp ./$PATH_i ${GCS_PATH}/$PATH_i
done

gcloud dataproc jobs submit pyspark $GCS_PATH/src/job_spark.py \
--cluster=main-cluster --region=us-central1 \
--files="$GCS_PATH/src/config.ini" \
--py-files="$GCS_PATH/src/lib_common.py" -- \
--DATE_START="YYYY-MM-DD HH:MM:SS" --DATE_END="YYYY-MM-DD HH:MM:SS" \
--DESTINATION="${GCS_PATH}/data/processed/run_20260714"
```
---

## 5.2 Code description

### 5.2.1 `lib_common.py`
This file centralizes shared utilities between `job_transfer.py` and `job_spark.py`. It defines the **CONF_VARS** dataclass containing configuration parameters and notably exposes:

- `apply_config_values()`: loads configuration from `config.ini` and initializes logging.
- `clean_data()`: removes sessions with multiple `user_id` via a *left_anti* join.
- `transform()`: orchestrates feature aggregations and transformations.

### 5.2.2 `job_transfer.py`
Transfers raw files AWS → GCS via Storage Transfer Service (STS):

1. Generates the list of files to process with `list_files_to_process()`.
2. Creates a **TSV** file containing the source URLs.
3. Uploads the TSV to the bucket and launches the STS job.
4. Shows the transfer progress (e.g., `45.3% of 120.5 GB`) until success or failure.

### 5.2.3 `job_spark.py`
Runs the ETL pipeline on the Dataproc cluster:

1. Initializes Spark (`create_spark_session`) with the GCS connector.
2. Extracts raw data into a DataFrame.
3. Creates features.
4. Writes the final result as CSV to GCS.
---
**Feature Calculation**
| Table | Feature (Type / Intermediate) | Formula | Description |
| :--- | :--- | :--- | :--- |
| **Product** | `purchased` (`int`) | `max(event_type = "purchase")` grouped by product and session | 1 if a purchase occurred for this product during the session, 0 otherwise. |
| **Product** | `num_views_product` (`int`) | `sum(event_type = "view")` grouped by product and session | Counts the number of times this product was viewed in the session. |
| **Session** | `num_views_session` (`int`) | `countDistinct(product_id)` where `event_type = "view"` grouped by session and user | Counts the number of distinct products viewed in this session. |
| **Session** | `start_time` (`string`) | `format(temp_start_dt, "HH:mm")` | Extracts the session start hour from the `temp_start_dt` timestamp. |
| **Session** | `start_weekday` (`string`) | `format(temp_start_dt, "EEEE")` | Extracts the day of the week name from the `temp_start_dt` timestamp. |
| **Session** | `duration` (`long`) | `unix_timestamp(temp_end_dt) - unix_timestamp(temp_start_dt)` | Calculates the session duration in seconds. |
| **Session** | `num_prev_sessions` (`int`) | `count(user_session)` over a window of previous sessions per user | Counts the number of sessions of the same user that started before the current session. |
| **Session & Product** | `num_prev_product_views` (`int`) | `sum(num_views_product)` over a window of previous sessions, by product and user | Sums the views of this product during the user's previous sessions. |
---

### 5.2.4 `config.ini`
```ini
# STORAGE: S3/GCS sources and raw data paths
# SPARK: date range and processing thresholds
# LOGGING: console/file output settings
# GENERAL: helper flags and format references
# TESTING: directory & files involved in testing of Spark job

[STORAGE]
# Mandatory provision of these 3 values
SOURCE_URL_DIR = https://blent-learning-user-ressources.s3.eu-west-3.amazonaws.com/projects/9c15cb
BUCKET_NAME = blent_spark_bucket_0
REGION = us-central1

# RAW DIR is Transfer Job's output and becomes Spark Job's input
REL_RAW_DIR = data/raw

# Char "%" is doubled for Python's compatibility
DATE_FORMAT = %%Y-%%m-%%d %%H:%%M:%%S

[SPARK]
# Default arguments' values for testing Spark job
DATE_START = 2019-12-16 00:00:00
DATE_END = 2020-01-15 00:00:00
REL_PROCESSED_DIR = data/processed

# Empirical threshold : nb of rows of a DataFrame that executors can handle
# Used in transformation optimization by caching a sdf involved in 2 branches
# 1 source raw file for 1 month of data represents around 60 million rows
MAX_NB_CACHED_ROWS = 200000000

[LOGGING]
LOG_LEVEL = INFO
LOG_FORMAT = ▶️ %%(asctime)s: %%(message)s

# Leave log directory empty to avoid creating a log file
LOG_DIR = ./log

[GENERAL]
HELP_DATE_FORMAT = YYYY-MM-DD HH:MM:SS
DEBUG_ENABLED = False
# DEBUG_ENABLED = True

[TESTING]
TEST_REL_DIR = ./tests
MOCK_INPUT_FILE = mock_data.csv
EXPECTED_OUTPUT = expected_output.csv
```
   
## 5.3 Tests
Tests are run locally and launched from the root. Their purpose is to test:
- read/write access to the GCS bucket
- data extraction and transformation in `job_spark`

```bash
# Run all tests
    pytest -v tests/

# Run all tests and log to a file
    pytest tests/test_job_spark.py -vv --disable-warnings 2>&1 |
    tee ./log/test_job_spark_`date +"%Y%m%d_%H%M"`.log

# Test a single feature
    pytest tests/test_job_spark.py -k <feature_name> -vv --disable-warnings

```

## 5.4 Architecture and best practices
- **Spark Caching**: enabled via `MAX_NB_CACHED_ROWS` in `config.ini`.
- **Partition optimization**: dynamic calculation with `get_optimal_nb_partitions()`.
- **Monitoring**: 
  ```bash
  # STS
  gcloud transfer jobs list --project=$PROJECT_ID

  # Dataproc
  gcloud dataproc jobs describe <JOB_ID> --region=us-central1
  ```
- **Logging**: colored logs in console, timestamped files in `LOG_DIR/run_all_scripts_*.log`.
- **User cleanup**: removal of sessions linked to multiple `user_id` via a *left_anti* join.
- **Temporal filtering**: only events between `DATE_START` and `DATE_END`.
- **Proofs of concept**: 2 Jupyter notebooks with local Spark execution on a data sample.
  - [nbook_prototype.ipynb](../src/nbook_prototype.ipynb) on local storage 
  - [nbook_cloud.ipynb](../src/nbook_cloud.ipynb) on GCS.

---  

# 6. Data Scientist Guide

## 6.1 Context

As a Data Scientist, you have an automated ETL pipeline that extracts behavioral data from e-commerce site users, transforms it into relevant features, and produces a training dataset ready for your predictive models. This pipeline is designed to be run on demand, for any date range, without technical intervention on your part.

The Spark job produces an output table at the **(user session × item)** level. Each row contains:

*   Item information: `prix`, `marque`, `catégorie`.
*   Behavioral indicators: number of views, purchase or not (`purchased`).
*   Session characteristics: duration, start day, time.
*   User history: previous sessions, prior views of the product.

This table is directly usable for training a binary classification model (purchase completed or not) or for exploratory analyses. You do not need to know the technical details of the Cloud infrastructure (Dataproc, GCS, STS). Everything is orchestrated by a single script that only asks you to specify the extraction period and the save location for the results.

<img src="../docs/infographic_workflow_details.png" width="90%">

## 6.2 Usage Instructions

### 6.2.1 Prerequisites

Before running the pipeline, ensure you have the following:

1.  Access to the GCP project and the GCS bucket (your credentials must have the `storage.objectAdmin` role).
2.  The `gcloud CLI` and `Python 3.9+` tools installed on your machine.
3.  The project Git repository cloned locally.
4.  The script `run_all_scripts.sh` activates the virtual environment automatically, but to run the Spark job or the transfer script individually, it must be activated with this command:
    ```bash
    source venv_spark/bin/activate
    ```

### 6.2.2 Using the `run_all_scripts.sh` script

The orchestration script `run_all_scripts.sh` is the recommended entry point, at least for the first pipeline execution, as it covers:
- environment installation
- authentication management
- transfer of raw files from URLs to GCS
- submission of the Spark job on Dataproc.

#### General syntax

```bash
./run_all_scripts.sh -f <phase> -s "YYYY-MM-DD HH:MM:SS" -e "YYYY-MM-DD HH:MM:SS" -d "gs://<BUCKET_NAME>/<chemin_sortie>"
```

#### Parameters

| Parameter | Required | Description |
| :--- | :--- | :--- |
| `-f` | No | Startup phase. Values: `1` or `all` (default: setup env & data services + transfer + Spark), `2` or `auth` (omit setup env), `3` or `transfer` (transfer + Spark), `4` or `spark` (Spark only). |
| `-s` | **Yes** | `DATE_START` in format `YYYY-MM-DD HH:MM:SS` (e.g., `"2019-12-01 00:00:00"`). |
| `-e` | **Yes** | `DATE_END` in format `YYYY-MM-DD HH:MM:SS` (e.g., `"2020-01-15 00:00:00"`). Must be > `DATE_START`. |
| `-d` | No | `DESTINATION`: full GCS path where the final CSV will be saved. E.g., `"gs://bucket9/data/processed/campaign_q4_2019"`. If omitted, uses the default path from `config.ini`. |

#### Concrete examples

```bash
# Extraction sur deux mois (décembre 2019 et janvier 2020), avec transfert automatique
./run_all_scripts.sh -f all -s "2019-12-01 00:00:00" -e "2020-01-31 00:00:00" -d "gs://bucket9/data/processed/experiment_dec_jan"

# Extraction sur une quinzaine (les données sont déjà dans GCS, on saute le transfert)
./run_all_scripts.sh -f spark -s "2019-10-01 00:00:00" -e "2019-10-15 00:00:00" -d "gs://bucket9/data/processed/test_quick"

# Extraction sur une période sans spécifier de destination (utilise le chemin par défaut)
./run_all_scripts.sh -f spark -s "2020-02-01 00:00:00" -e "2020-02-28 00:00:00"
```

#### What happens during execution?

1.  **Transfer phase (if enabled)**: The script checks whether the monthly CSV files corresponding to your date range are already present in the GCS bucket. If not, it copies them from the public URLs via Storage Transfer Service. You will see progress in percentage and volume in the console (e.g., `Transfer in progress: 45.3% of 120.5 MB ⏳`). This phase can last from a few minutes to several tens of minutes depending on the volume.
2.  **Spark phase**: The script submits the Spark job to the Dataproc cluster. You will see the job URL in the console (e.g., `Job [spark-etl-20260714_1530] submitted`). During execution, the console displays key steps: data extraction, cleaning, feature calculation, writing. Each step is accompanied by the number of rows processed (e.g., `🧹 15_234_567 rows after cleaning`).

### Direct use of the Spark job (without orchestration)
If you want to run the Spark job independently (for example for iterative testing or to avoid restarting the transfer), you can directly use `job_spark.py`:

```bash
python3 -m src.job_spark --DATE_START="2019-11-01 00:00:00" --DATE_END="2019-11-30 00:00:00" --DESTINATION="gs://mon-bucket/data/processed/test_local"
```

The arguments are the same as for `run_all_scripts.sh`, but without the `-f` option. This mode is useful for debugging or for quick runs on small volumes (remember to enable `DEBUG_ENABLED=True` in `config.ini` to limit to 1 million rows).

## 6.3 Locating results

### 6.3.1 Output path

The final CSV file is written to the directory specified by the `DESTINATION` parameter. If you used `run_all_scripts.sh`, the script automatically adds a timestamped subdirectory (e.g., `run_20260714_1530`) to avoid overwriting previous results. The full path will therefore be of the form:

```text
gs://<BUCKET_NAME>/data/processed/campaign_q4_2019/run_20260714_1530/
```

### 6.3.2 Directory contents

*   Several `part-*.csv` files (the number depends on the data volume and partitioning). Each file contains a portion of the rows from the output table.
*   A (empty) `_SUCCESS` file that attests that the write completed without error. **Its presence is the signal that you can retrieve the data.**

### 6.3.3 Retrieving data

To download the results to your local machine, use the `gcloud storage` command:

```bash
# Télécharger tous les fichiers CSV (récursif)
gcloud storage cp -r gs://<BUCKET_NAME>/data/processed/campaign_q4_2019/run_20260714_1530/ ./mon_dossier_local/

# Ou bien concaténer les fichiers en un seul CSV
gcloud storage cat gs://<BUCKET_NAME>/data/processed/campaign_q4_2019/run_20260714_1530/part-*.csv > ma_table_finale.csv
```

### 6.3.4 Data verification

After downloading, you can load the CSV into a Pandas DataFrame for quick inspection:

```python
import pandas as pd

df = pd.read_csv("ma_table_finale.csv")
print(df.shape)
print(df.head())
print(df[["purchased", "num_views_product", "duration", "num_prev_sessions"]].describe())
```

### 6.3.5 Output table format

The columns are as follows (in order):

<div style="overflow-x: auto">
  <table border="1" style="border-collapse: collapse; font-size: 11px;">
    <tbody>
      <tr>
        <td><strong>Colonne</td>
        <td>product<br>id</td>
        <td>category<br>code</td>
        <td>brand</td>
        <td>price</td>
        <td>user<br>session</td>
        <td>purchased</td>
        <td>num<br>views<br>product</td>
        <td>num<br>views<br>session</td>
        <td>start<br>time</td>
        <td>start<br>weekday</td>
        <td>duration</td>
        <td>num<br>prev<br>sessions</td>
        <td>num<br>prev<br>product<br>views</td>
      </tr>
      <tr>
        <td><strong>Type</strong></td>
        <td>string</td>
        <td>string</td>
        <td>string</td>
        <td>double</td>
        <td>string</td>
        <td>int<br>(0/1)</td>
        <td>int</td>
        <td>int</td>
        <td>string<br>(HH:MM)</td>
        <td>string<br>(ex: "Monday")</td>
        <td>long<br>(secondes)</td>
        <td>int</td>
        <td>int</td>
      </tr>
    </tbody>
  </table>
</div>


## 6.4 Best practices

1.  **Always keep the `_SUCCESS` file** as proof of integrity.
2.  For your experiments, use explicit destination names (e.g., `experiment_model_v2_seed42`) and date them to keep a history.
3.  If you are working on very large volumes (> 3 months), allow enough time (the Spark job can take 30 to 60 minutes) and verify that the Dataproc cluster has sufficient resources (if necessary, contact the administrator to increase executor memory).
4.  In case of failure, consult the local log file `./log/run_all_scripts_<timestamp>.log` or the Dataproc interface to identify the error. Common causes are:
    *   Incorrectly formatted date (respect the space between date and time: `YYYY-MM-DD HH:MM:SS`).
    *   Date range too long (> 6 months).
    *   Destination bucket full.


# 7. Appendix: Glossary and Acronyms
Essential for newcomers and business validation.

| Term / Acronym | Definition |
| :--- | :--- |
| **ADC** | **Application Default Credentials**: Authentication method used by Google APIs to automatically retrieve the connected user's credentials. |
| **CLI** | **Command Line Interface**: Command-line interface (notably the `gcloud CLI`) used to manage cloud services. |
| **Dataproc** | Managed Google Cloud service for running distributed **Spark** and **Hadoop** clusters. |
| **GCP** | **Google Cloud Platform**: The cloud ecosystem hosting all the project's infrastructure and services. |
| **GCS** | **Google Cloud Storage**: Object storage service used to store raw data, scripts, and final results. |
| **HDFS** | **Hadoop Distributed File System**: Distributed file system used by Dataproc as an alternative storage. |
| **IAM** | **Identity and Access Management**: Permission management system for defining roles (e.g., *Storage Admin*) on GCP resources. |
| **Left Anti Join** | Type of Spark join used to remove inconsistent sessions associated with multiple user identifiers. |
| **Maille** | Data granularity level; the output table is at the **user session × product** level. |
| **OOM** | **Out Of Memory**: Memory saturation error that can occur on the cluster if the data volume exceeds executor resources. |
| **S3** | **Simple Storage Service**: Amazon (AWS) storage service where the source CSV files are initially hosted. |
| **STS** | **Storage Transfer Service**: GCP service used to automate file transfer from AWS S3 to GCS buckets. |
| **TSV** | **Tab-Separated Values**: Intermediate file format generated to list source URLs when using the STS service. |
| **UTC** | **Coordinated Universal Time**: Universal time standard used for formatting timestamps and date parameters. |
