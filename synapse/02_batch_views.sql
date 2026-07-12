-- ============================================================
-- 02. Batch views over historical trip data
-- vw_BatchTrips reads the processed trip CSVs with an explicit
-- schema; the remaining views aggregate it for reporting.
-- ============================================================

USE MetroBikeDB;
GO

CREATE OR ALTER VIEW vw_BatchTrips AS
SELECT *
FROM OPENROWSET(
    BULK 'processed/*.csv',
    DATA_SOURCE = 'MetroBikeData',
    FORMAT = 'CSV',
    PARSER_VERSION = '2.0',
    HEADER_ROW = TRUE
)
WITH
(
    ride_id VARCHAR(100) COLLATE Latin1_General_100_BIN2_UTF8,
    rideable_type VARCHAR(50) COLLATE Latin1_General_100_BIN2_UTF8,
    started_at DATETIME2,
    ended_at DATETIME2,
    start_station_name VARCHAR(200) COLLATE Latin1_General_100_BIN2_UTF8,
    start_station_id VARCHAR(50) COLLATE Latin1_General_100_BIN2_UTF8,
    end_station_name VARCHAR(200) COLLATE Latin1_General_100_BIN2_UTF8,
    end_station_id VARCHAR(50) COLLATE Latin1_General_100_BIN2_UTF8,
    start_lat FLOAT,
    start_lng FLOAT,
    end_lat FLOAT,
    end_lng FLOAT,
    member_casual VARCHAR(20) COLLATE Latin1_General_100_BIN2_UTF8
) AS trips;
GO

-- Trips by hour of day to identify peak riding periods
CREATE OR ALTER VIEW vw_PeakHourDemand AS
SELECT
    DATEPART(HOUR, started_at) AS RideHour,
    COUNT(*) AS TotalTrips
FROM vw_BatchTrips
GROUP BY DATEPART(HOUR, started_at);
GO

-- Trips per day for demand trends
CREATE OR ALTER VIEW vw_HistoricalTripDemand AS
SELECT
    CAST(started_at AS DATE) AS TripDate,
    COUNT(*) AS TotalTrips
FROM vw_BatchTrips
GROUP BY CAST(started_at AS DATE);
GO

-- Trips originating from each station
CREATE OR ALTER VIEW vw_StationDemand AS
SELECT
    start_station_name,
    COUNT(*) AS TotalTripsStarted
FROM vw_BatchTrips
WHERE start_station_name IS NOT NULL
GROUP BY start_station_name;
GO

-- Member vs casual rider comparison
CREATE OR ALTER VIEW vw_RiderTypeDemand AS
SELECT
    member_casual,
    COUNT(*) AS TotalTrips
FROM vw_BatchTrips
GROUP BY member_casual;
GO

-- Trip counts by bike type
CREATE OR ALTER VIEW vw_BikeTypeDemand AS
SELECT
    rideable_type,
    COUNT(*) AS TotalTrips
FROM vw_BatchTrips
GROUP BY rideable_type;
GO
