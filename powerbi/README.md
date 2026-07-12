# Power BI Report

`MetroBike.pbix` connects to the Synapse serverless SQL views and
contains three report pages:

| Page | Focus | Main sources |
|---|---|---|
| Live Operation Dashboard | Current network state: available bikes, e-bikes, critical stations, occupancy | vw_RebalancingPriority, vw_EBikeAvailability |
| Historical Demand Analysis | Trip trends: hourly peaks, daily volume, top stations, rider and bike types | vw_PeakHourDemand, vw_HistoricalTripDemand, vw_StationDemand, vw_RiderTypeDemand, vw_BikeTypeDemand |
| Operational Intelligence | Historical demand joined with live availability and rebalancing priority | vw_TripDemandVsAvailability |

The .pbix itself is not committed because the embedded data cache puts
it over GitHub's 100 MB file limit. To share a reusable report
definition, export a template from Power BI Desktop
(File > Export > Power BI template) and place the .pbit here. Templates
strip the data while keeping the model, queries, and visuals.

Page screenshots live in `../docs/images/` and are embedded in the
project documentation.
