# MetroBike Real-Time Analytics Platform

An end-to-end data engineering project on Microsoft Azure that combines
**real-time streaming** and **batch processing** in a single analytics
platform. Live bike station status is streamed from the Citi Bike GBFS
API into Azure Event Hub, processed through a Bronze/Silver/Gold
medallion architecture in Azure Databricks, and landed as Delta tables
in ADLS Gen2. Historical trip data is ingested in parallel with Azure
Data Factory. Azure Synapse Analytics exposes SQL views over both
datasets, and Power BI delivers the dashboards.

![Architecture](docs/images/architecture.png)

## What this project demonstrates

- **Structured Streaming** from Event Hub (Kafka endpoint) into Delta
  Lake with checkpoint-based fault tolerance
- **Medallion architecture**: raw preservation (Bronze), cleaning and
  enrichment (Silver), business-ready curation (Gold)
- **Batch orchestration** with an ADF Copy Data pipeline for historical
  trip files
- **Stream and batch integration**: a Synapse view that joins historical
  demand against live availability
- **Derived business logic**: occupancy percentage, station status
  classification, and rebalancing priority for operations teams
- **Window functions** to retain the latest record per station from a
  continuous stream

## Tech stack

| Category | Technology |
|---|---|
| Language | Python (PySpark) |
| Live source | Citi Bike GBFS station status API |
| Batch source | Citi Bike historical trip CSVs |
| Streaming | Azure Event Hub |
| Orchestration | Azure Data Factory |
| Storage | Azure Data Lake Storage Gen2, Delta Lake |
| Processing | Azure Databricks (Structured Streaming) |
| Analytics | Azure Synapse Analytics (serverless SQL) |
| Reporting | Power BI |

## Repository structure

```
├── producer/                    # Python producer that streams GBFS data to Event Hub
│   ├── producer.py              # Streaming producer (polls GBFS, publishes batches)
│   ├── explore_api.py           # Initial API exploration script
│   ├── config.example.py        # Copy to config.py (gitignored) and add your keys
│   └── requirements.txt
├── notebooks/                   # Databricks notebooks (medallion architecture)
│   ├── 01_Bronze_Stream.py
│   ├── 02_Silver_Transform.py
│   └── 04_Gold_Transform.py
├── synapse/                     # Synapse serverless SQL
│   ├── 01_database_setup.sql    # Database, credential, external data source
│   ├── 02_batch_views.sql       # Views over historical trip CSVs
│   ├── 03_live_views.sql        # Views over the Gold Delta table
│   └── 04_analysis_queries.sql  # Operational analysis queries
├── adf/                         # Data Factory pipeline documentation
├── powerbi/                     # Report structure notes (.pbix exceeds GitHub limits)
├── docs/                        # Full write-up and evidence screenshots
└── data/                        # Data source references (raw files not committed)
```

## How the pipelines work

**Streaming path.** A Python producer polls the GBFS station status
feed every 30 seconds and publishes each station record to the
`bike-events` Event Hub in batches. Databricks reads the stream through
the Kafka-compatible endpoint. The Bronze notebook parses the JSON
against a fixed schema and appends raw records with an ingestion
timestamp. The Silver notebook derives capacity, occupancy percentage,
and a station status label (Empty when no bikes remain, Low Bikes
below 20% occupancy, Nearly Full above 80%), then joins station
metadata (name, coordinates, capacity) from the station information
feed. The Gold
notebook keeps the latest record per station with a window function and
assigns a rebalancing priority (Critical, High, Normal).

**Batch path.** Historical trip CSVs land in the `batch` folder of the
data lake. The ADF pipeline `PL_BatchTrip_Ingestion` copies them to
`processed`, where Synapse queries them directly.

**Reporting.** A three-page Power BI report covers live operations
(critical stations, e-bike availability, occupancy), historical demand
(hourly peaks, daily trends, rider and bike types), and an operational
intelligence page that joins historical demand with live availability.

**Analytics.** Synapse serverless SQL connects to the data lake
through an external data source with a managed identity credential.
Eleven views cover live station status,
rebalancing priorities, e-bike distribution, peak hour demand, rider
and bike type breakdowns, and a combined view of historical demand
versus current availability. Power BI connects to these views.

## Running it yourself

1. **Provision Azure resources**: a storage account (ADLS Gen2, container
   `metrobike` with folders `batch`, `processed`, `bronze`, `silver`,
   `gold`, `checkpoints`), an Event Hub namespace with hub `bike-events`,
   a Databricks workspace, a Data Factory, and a Synapse workspace.
2. **Store secrets** in a Databricks secret scope named `metrobike`
   (`eventhub-connection-string`, `adls-access-key`).
3. **Start the producer**:
   ```bash
   cd producer
   cp config.example.py config.py   # then fill in your values
   pip install -r requirements.txt
   python producer.py
   ```
4. **Run the notebooks** in order: Bronze and Silver run as continuous
   streams; the Gold notebook runs as a batch refresh that rebuilds
   `gold/current_station_status`.
5. **Upload historical CSVs** to `batch` and trigger the ADF pipeline.
6. **Set up Synapse** by running the scripts in `synapse/` in order
   (database setup, batch views, live views), then connect Power BI.

## Design decisions

- **Why Event Hub batching?** Grouping station records into batches
  cuts network round trips and raises throughput when roughly 2,500
  stations update every poll cycle. The producer also handles batch
  overflow: when a batch hits the Event Hub size limit, it is sent,
  a new batch is created, and the pending event is re-added.
- **Why keep a raw Bronze layer?** Preserving unmodified events makes
  every downstream transformation replayable and auditable.
- **Why checkpoints?** Structured Streaming checkpoints let the
  pipeline resume from the last processed event after a cluster
  restart, preventing data loss and duplicate processing.
- **Why views in Synapse?** Business logic lives in SQL views rather
  than in each report, so dashboards stay simple and logic changes in
  one place.

## Documentation

The full write-up with screenshots of every stage is in
[docs/PROJECT_DOCUMENTATION.md](docs/PROJECT_DOCUMENTATION.md).

## Data sources

Citi Bike GBFS feeds and the public trip data archive. See
[data/README.md](data/README.md).
