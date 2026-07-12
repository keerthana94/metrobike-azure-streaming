# Data Sources

Raw data files are not committed to this repository.

**Live data:** Citi Bike GBFS feeds (public, no authentication)
- Station status: https://gbfs.citibikenyc.com/gbfs/en/station_status.json
- Station information: https://gbfs.citibikenyc.com/gbfs/en/station_information.json

**Historical data:** Citi Bike trip data archive
- https://citibikenyc.com/system-data

Download one or more monthly trip CSVs and upload them to the
`batch` folder of the `metrobike` container in ADLS Gen2 before
running the ADF pipeline.
