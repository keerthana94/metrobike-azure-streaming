# MetroBike Real-Time Analytics Platform: Full Documentation

## 1. Project overview

The MetroBike Real-Time Analytics Platform is an end-to-end data
engineering project built on Microsoft Azure to demonstrate both
real-time streaming and batch data processing. The solution collects
live bike station status from the Citi Bike GBFS API while also
incorporating historical trip data, providing operational and
analytical insight in one platform.

A Python producer continuously streams live station updates into Azure
Event Hub, where Azure Databricks processes the events through the
medallion architecture (Bronze, Silver, Gold). Historical trip datasets
are ingested separately through Azure Data Factory. Processed datasets
live in Azure Data Lake Storage Gen2 as Delta tables, are queried
through Azure Synapse Analytics, and are visualized in Power BI.

### Objectives

- Build an end-to-end real-time pipeline on Azure
- Stream live station status from the GBFS API into Event Hub
- Process the stream in Databricks with Delta Lake and the medallion
  architecture
- Ingest historical trip data with Azure Data Factory
- Store structured datasets in ADLS Gen2
- Query both datasets through Synapse Analytics
- Deliver interactive Power BI dashboards

## 2. Solution architecture

![Architecture diagram](images/architecture.png)

*Figure 1. End-to-end architecture showing the real-time streaming
pipeline and the historical batch ingestion pipeline.*

Two complementary ingestion paths feed one analytics layer:

**Real-time streaming.** The producer polls the GBFS station status
feed every 30 seconds and publishes each station record to Event Hub.
Databricks consumes the events and moves them through Bronze, Silver,
and Gold Delta tables in ADLS Gen2.

**Batch processing.** Historical trip CSVs are uploaded to the data
lake, and an ADF Copy Data pipeline moves them from `batch` to
`processed`, where Synapse can query them.

**Analytics and reporting.** Synapse serverless SQL provides a unified
query layer over both the curated streaming data and the historical
trip files. SQL views expose operational metrics that Power BI
dashboards consume.

## 3. Azure resources

![Provisioned resources](images/azure-resources.png)

| Azure service | Purpose |
|---|---|
| Storage account (ADLS Gen2) | Historical CSVs, Delta tables, streaming checkpoints |
| Event Hub | Receives live station events from the producer |
| Data Factory | Batch ingestion of historical trip data |
| Databricks | PySpark processing; Bronze, Silver, Gold layers |
| Synapse Analytics | SQL views and analytical queries |
| Power BI | Dashboards and reporting |

## 4. Storage layout

![Storage structure](images/storage-structure.png)

The `metrobike` container is organized by pipeline stage:

| Folder | Purpose | Used by |
|---|---|---|
| `batch` | Original historical trip CSVs | Data Factory |
| `processed` | Trip files after the ADF copy completes | Data Factory |
| `bronze` | Raw streaming events in Delta format | Databricks |
| `silver` | Cleaned and enriched streaming data | Databricks |
| `gold` | Curated, analytics-ready dataset | Databricks |
| `checkpoints` | Structured Streaming checkpoint metadata | Databricks |

Checkpoints record streaming query progress rather than business data.
If a stream stops or the cluster restarts, processing resumes from the
last successfully processed event, preventing duplicates and data loss.

## 5. Batch ingestion with Azure Data Factory

![ADF pipeline](images/adf-pipeline.png)

Pipeline `PL_BatchTrip_Ingestion` contains one Copy Data activity,
`CA_CopyBatchTrips`, which moves historical trip files from the source
dataset to the destination dataset.

![Source dataset](images/adf-source-dataset.png)

`DS_BatchTrips` reads delimited CSVs from the `batch` folder.

![Sink dataset](images/adf-sink-dataset.png)

`DS_BatchTrips_Processed` writes to the `processed` folder. Separating
source and destination preserves the original files while giving
downstream analytics a dedicated location.

## 6. Real-time streaming

### Producer

Code: [`producer/producer.py`](../producer/producer.py)

The producer polls the GBFS station status API every 30 seconds,
converts each station record to a JSON event, groups events into
batches, and publishes them to the `bike-events` Event Hub. The API
provides station id, available bikes, available docks, available
e-bikes, operational status, and the last reported timestamp.

Batching reduces network requests, improves transmission efficiency,
and raises throughput, which matters when hundreds of stations update
every poll cycle.

Connection settings live in `config.py` (gitignored; see
`config.example.py`). In production these would come from Azure Key
Vault.

### Event Hub

![Event Hub](images/event-hub.png)

Event Hub bridges the producer and the processing pipeline. It is built
for high-throughput event ingestion rather than long-term storage.
Databricks consumes the stream through the Kafka-compatible endpoint
using Structured Streaming.

## 7. Bronze layer: raw ingestion

Code: [`notebooks/01_Bronze_Stream.py`](../notebooks/01_Bronze_Stream.py)

The Bronze notebook connects to Event Hub through the Kafka endpoint,
parses each JSON event against a predefined schema (station id, bike
availability, dock availability, e-bike availability, status flags,
last reported timestamp), adds an ingestion timestamp for lineage, and
appends the records to the Bronze Delta table. No business rules are
applied, so the raw events are preserved intact. A checkpoint location
keeps the streaming query recoverable.

## 8. Silver layer: cleaning and enrichment

Code: [`notebooks/02_Silver_Transform.py`](../notebooks/02_Silver_Transform.py)

The Silver notebook reads the Bronze table as a stream and applies:

- Unix timestamp conversion to a readable datetime
- Total capacity derived from bikes plus docks
- Occupancy percentage
- Station status classification: Empty (no bikes), Low Bikes
  (occupancy below 20%), Nearly Full (occupancy above 80%), Normal

The status feed carries no descriptive attributes, so the notebook
pulls station metadata (name, coordinates, capacity) from the GBFS
station information API and joins it to the stream on `station_id`.
The enriched output is written continuously to the Silver Delta table.

Silver output columns: station name, available bikes, available docks,
available e-bikes, station capacity, occupancy percentage, station
status, latitude, longitude, last reported time.

## 9. Gold layer: business-ready data

Code: [`notebooks/04_Gold_Transform.py`](../notebooks/04_Gold_Transform.py)

The Gold notebook reads the Silver table, keeps only reporting columns
with friendly names, and uses a window function partitioned by station
and ordered by recency to retain a single current record per station.
It then derives a rebalancing priority:

| Station status | Rebalancing priority |
|---|---|
| Empty | Critical |
| Low Bikes | High |
| Nearly Full | High |
| Normal | Normal |

The result is one current record per station, optimized for SQL
analysis and dashboards, written as the Gold Delta table.

## 10. Azure Synapse Analytics

Code: [`synapse/01_database_setup.sql`](../synapse/01_database_setup.sql),
[`synapse/02_batch_views.sql`](../synapse/02_batch_views.sql),
[`synapse/03_live_views.sql`](../synapse/03_live_views.sql),
[`synapse/04_analysis_queries.sql`](../synapse/04_analysis_queries.sql)

Synapse serverless SQL queries the Delta tables and processed CSVs
directly in the data lake, without duplicating data. Access goes
through an external data source (`MetroBikeData`) backed by a database
scoped credential using the workspace managed identity. The batch view
`vw_BatchTrips` applies an explicit column schema with UTF8 collations
when reading the CSVs; the join between batch and live data uses a
COLLATE clause to reconcile the two collations. Eleven views expose
curated datasets for reporting:

| View | Purpose |
|---|---|
| vw_BatchTrips | Structured view over processed historical trip CSVs |
| vw_LiveStationStatus | Latest live station status from the Gold table |
| vw_EmptyFullStations | Stations that are empty or nearly full |
| vw_EBikeAvailability | E-bike distribution across the network |
| vw_RebalancingPriority | Stations requiring operational attention |
| vw_PeakHourDemand | Trips by hour of day |
| vw_HistoricalTripDemand | Trips per day for demand trends |
| vw_StationDemand | Trips originating from each station |
| vw_RiderTypeDemand | Member vs casual rider comparison |
| vw_BikeTypeDemand | Trip counts by bike type |
| vw_TripDemandVsAvailability | Historical demand joined with live availability |

Views keep business logic out of the reports: dashboards connect to
predefined datasets, and logic changes happen in one place.

Questions these views answer:

- Which stations currently have the fewest available bikes?
- Which stations require immediate rebalancing?
- Which locations experience the highest trip demand?
- What are the busiest hours of the day?
- How does historical demand compare with current availability?

## 11. Power BI dashboards

The report (`MetroBike.pbix`) connects to the Synapse views and
contains three pages.

### Live Operation Dashboard

KPI cards for total available bikes, total available e-bikes, critical
stations, and average occupancy percentage. A Top 20 Critical Stations
table (from `vw_RebalancingPriority`) lists stations needing attention
with their bike and e-bike counts, and a bar chart shows e-bike
availability by station (from `vw_EBikeAvailability`).

![Live Operation Dashboard](images/pbi-live-operations.png)

### Historical Demand Analysis

KPI cards for total trips, peak hour trips, member trips, and casual
trips. Line charts show demand by hour of day (`vw_PeakHourDemand`)
and the daily trip trend (`vw_HistoricalTripDemand`). Bar and column
charts rank the top 10 stations by trip demand (`vw_StationDemand`)
and compare bike type usage (`vw_BikeTypeDemand`).

![Historical Demand Analysis](images/pbi-historical-demand.png)

### Operational Intelligence

This page combines both pipelines through `vw_TripDemandVsAvailability`.
KPI cards show highest station demand, average available bikes, average
available e-bikes, and critical stations. A demand versus availability
table pairs each station's historical trip volume with its current
bikes, e-bikes, and rebalancing priority. A bar chart ranks the top 10
high demand critical stations, and a matrix summarizes trips and
availability by rebalancing priority.

![Operational Intelligence](images/pbi-operational-intelligence.png)

**Note on the .pbix file:** the report file embeds cached data and
exceeds GitHub's 100 MB file limit, so it is not committed. A data-free
template can be shared instead: in Power BI Desktop, File > Export >
Power BI template (.pbit), saved under `powerbi/`.

## 12. Conclusion

This project implements a complete end-to-end data engineering solution
on Microsoft Azure, integrating real-time streaming and batch
processing into a unified analytics platform. It exercises pipeline
design, Structured Streaming, the medallion architecture, Delta Lake,
SQL analytics over a data lake, and business intelligence delivery
across the Azure ecosystem.
