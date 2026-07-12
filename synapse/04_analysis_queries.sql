-- ============================================================
-- 04. Operational analysis queries
-- Business questions answered directly against the live view.
-- ============================================================

USE MetroBikeDB;
GO

-- 1. Total bikes available across the network
SELECT SUM(available_bikes) AS TotalAvailableBikes
FROM vw_LiveStationStatus;

-- 2. Empty stations
SELECT COUNT(*) AS EmptyStations
FROM vw_LiveStationStatus
WHERE station_status = 'Empty';

-- 3. Low bike stations
SELECT COUNT(*) AS LowBikeStations
FROM vw_LiveStationStatus
WHERE station_status = 'Low Bikes';

-- 4. Nearly full stations
SELECT COUNT(*) AS NearlyFullStations
FROM vw_LiveStationStatus
WHERE station_status = 'Nearly Full';

-- 5. Top 10 stations needing rebalancing
SELECT TOP 10
    station_name,
    available_bikes,
    available_docks,
    station_status,
    rebalancing_priority
FROM vw_LiveStationStatus
WHERE rebalancing_priority IN ('Critical', 'High')
ORDER BY
    CASE rebalancing_priority
        WHEN 'Critical' THEN 1
        WHEN 'High' THEN 2
    END,
    available_bikes;

-- 6. Average occupancy
SELECT ROUND(AVG(occupancy_percentage), 2) AS AverageOccupancy
FROM vw_LiveStationStatus;

-- 7. Station status distribution
SELECT
    station_status,
    COUNT(*) AS TotalStations
FROM vw_LiveStationStatus
GROUP BY station_status
ORDER BY TotalStations DESC;

-- 8. Top 10 stations with most bikes
SELECT TOP 10
    station_name,
    available_bikes
FROM vw_LiveStationStatus
ORDER BY available_bikes DESC;

-- 9. Top 10 stations with fewest open docks
SELECT TOP 10
    station_name,
    available_docks
FROM vw_LiveStationStatus
ORDER BY available_docks ASC;

-- 10. Top 10 stations by e-bike availability
SELECT TOP 10
    station_name,
    available_ebikes
FROM vw_LiveStationStatus
ORDER BY available_ebikes DESC;
