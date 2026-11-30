# H&M Retail Data Platform

## Why we built it

We wanted to see how a large retail history can be turned into answers a business team can use. The H&M dataset contains more than 31 million transactions, alongside separate customer and article files. Working with these files by hand makes it hard to repeat an analysis, and loading all transactions into a single in-memory script can become a bottleneck.

This project brings those steps together: validate the source data, move transactions through Kafka, process the records with Spark, and make the resulting sales analysis, customer segments, and recommendations available to Tableau. Building it also gave us a chance to compare the practical costs and benefits of streaming, distributed processing, and a relational serving layer on a single machine.

## Run it end to end

### 1. Prepare the data and config

You will need Docker Desktop, Python 3.11 or newer, Java 17 or newer, and the H&M CSV files: `transactions_train.csv`, `customers.csv`, and `articles.csv`. Extract the files into `h-and-m-personalized-fashion-recommendations/`, then copy `config.example.toml` to `config.toml`. The example config expects the files at that location and uses local Kafka and storage settings.

```powershell
Copy-Item config.example.toml config.toml
```

### 2. Run ingestion with Airflow

From the project directory, build Airflow and start it with PostgreSQL. Compose starts Kafka automatically because Airflow depends on it:

```powershell
docker compose build airflow
docker compose up -d airflow postgres
```

Open [http://localhost:8080](http://localhost:8080) and sign in with `airflow` / `airflow` for a local setup. In the Airflow UI, unpause `hm_end_to_end_pipeline` and trigger it with inclusive `start_date` and `end_date` values. Use `2018-09-20` through `2020-09-22` to replay the full transaction history; a smaller window is handy for a first run.

The DAG validates and archives the customer and article snapshots, validates and archives the transaction source, replays matching transactions to Kafka, and writes available Kafka events to raw Parquet. It keeps checkpoints and outputs in Docker volumes so a stopped container does not discard them. The DAG runs on demand; it does not schedule a new replay automatically.

### 3. Build the analytics and recommendations

The Spark processing and database export currently run from the notebook, after the Airflow ingestion run. Install the notebook dependencies into the Python environment you use for Jupyter or your IDE:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -e ".[kafka,s3]" pyspark pandas numpy matplotlib pyarrow ipykernel
$env:HM_TRANSACTION_SOURCE = "kafka_raw"
```

Open `notebooks/02_hm_pyspark_full_pipeline.ipynb` and run its cells from top to bottom. With `HM_TRANSACTION_SOURCE` set to `kafka_raw`, the notebook drains Kafka into its local raw Parquet zone, then cleans and joins the data, writes processed and analytics Parquet, trains the RFM K-Means and ALS recommendation models, and exports the marts to PostgreSQL. The notebook's Kafka setting should point to `localhost:9092`, as in `config.example.toml`.

Once the export finishes, open `tableau/H&M_Analytics_Dashboard.twbx` in Tableau and connect to PostgreSQL at `localhost:5432`, database `hm_analytics`, user `tableau`, password `tableau123`. The included Compose credentials are for local development; change them before using the setup beyond a private machine.

The full history and model training can take a while, especially on a laptop. If you only want to check the flow, use a short replay window first. To use S3 for storage, configure the bucket and AWS credentials before starting the ingestion or notebook steps.

## Why we made these choices

- **Kafka for transactions, batch for reference data.** Transactions are time-ordered events that we can replay over a chosen date range. Kafka decouples publishing from processing, and customer keys keep a customer's events on the same partition. Checkpoints let replay resume after interruption; deterministic event IDs help identify duplicates if a failure happens between Kafka acknowledgement and checkpoint save. Customer and article files change less often, so we validate and archive them as snapshots.
- **Spark and Parquet for large-scale processing.** Spark can clean, join, and aggregate the full dataset without collecting it all into Python memory. We use log-transformed, standardized RFM features for K-Means, and filter ALS training data to keep the recommendation job manageable on one host. Parquet gives us reusable raw, processed, and analytics outputs without tying them to a database.
- **PostgreSQL and Tableau for serving.** PostgreSQL gives the curated marts indexes and reliable SQL access, so dashboard queries do not have to rerun Spark. Tableau connects to those tables for sales trends, product rankings, customer segments, and recommendations.
- **Airflow and Docker Compose for repeatable runs.** Airflow makes the ingestion dependencies visible and provides task-level logs; retry behavior can be configured per task. Docker Compose brings up Kafka, Airflow, and PostgreSQL with shared persistent volumes. This is a single-host project setup, not a multi-node production deployment. The current DAG covers ingestion through raw storage; Spark analytics, model training, and the PostgreSQL export remain notebook-driven.
