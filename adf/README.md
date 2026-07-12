# Azure Data Factory: Batch Ingestion

Pipeline **PL_BatchTrip_Ingestion** moves historical Citi Bike trip
CSV files from the `batch` folder to the `processed` folder in ADLS
Gen2 using a single Copy Data activity (**CA_CopyBatchTrips**).

| Component | Name | Role |
|---|---|---|
| Pipeline | PL_BatchTrip_Ingestion | Orchestrates the batch ingestion |
| Activity | CA_CopyBatchTrips | Copies CSVs from source to sink |
| Source dataset | DS_BatchTrips | Delimited CSVs in `metrobike/batch` |
| Sink dataset | DS_BatchTrips_Processed | Output location `metrobike/processed` |

![ADF pipeline](../docs/images/adf-pipeline.png)

## Exporting the real pipeline definitions

To make this folder fully reproducible, export the JSON definitions
from the ADF studio and commit them here:

1. In ADF Studio, open **Manage > ARM template > Export ARM template**,
   or connect the factory to this Git repository
   (**Manage > Git configuration**) so pipeline JSON is versioned
   automatically under `adf/`.
2. Remove or parameterize any linked service credentials before
   committing. Connection strings and keys must never appear in Git.
