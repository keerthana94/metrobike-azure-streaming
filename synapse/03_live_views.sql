-- ============================================================
-- 03. Live views over the Gold Delta table
-- vw_LiveStationStatus exposes the latest station state written
-- by the Gold notebook; the remaining views slice it for
-- specific reporting needs. The final view joins batch demand
-- with live availability, integrating both pipelines.
-- ============================================================

USE MetroBikeDB;
GO

CREATE OR ALTER VIEW vw_LiveStationStatus AS
SELECT *
FROM OPENROWSET(
    BULK 'gold/current_station_status',
    DATA_SOURCE = 'MetroBikeData',
    FORMAT = 'DELTA'
) AS GoldStationStatus;
GO

-- Stations that are empty, full, or available
CREATE OR ALTER VIEW vw_EmptyFullStations AS
SELECT
    station_name,
    latitude,
    longitude,
    available_bikes,
    available_docks,
    station_status,
    last_updated
FROM vw_LiveStationStatus;
GO

-- E-bike distribution across the network
CREATE OR ALTER VIEW vw_EBikeAvailability AS
SELECT
    station_name,
    available_ebikes,
    available_bikes,
    available_docks,
    latitude,
    longitude,
    last_updated
FROM vw_LiveStationStatus;
GO

-- Stations requiring operational attention
CREATE OR ALTER VIEW vw_RebalancingPriority AS
SELECT
    station_name,
    available_bikes,
    available_docks,
    available_ebikes,
    occupancy_percentage,
    rebalancing_priority,
    latitude,
    longitude,
    last_updated
FROM vw_LiveStationStatus;
GO

-- Historical demand joined with current live availability.
-- The COLLATE clause aligns the UTF8 binary collation of the CSV
-- columns with the collation of the Delta-sourced view.
CREATE OR ALTER VIEW vw_TripDemandVsAvailability AS
SELECT
    b.start_station_name AS station_name,
    b.TotalTripsStarted,
    l.available_bikes,
    l.available_ebikes,
    l.available_docks,
    l.occupancy_percentage,
    l.rebalancing_priority,
    l.latitude,
    l.longitude,
    l.last_updated
FROM vw_StationDemand b
INNER JOIN vw_LiveStationStatus l
ON b.start_station_name COLLATE SQL_Latin1_General_CP1_CI_AS =
   l.station_name;
GO
