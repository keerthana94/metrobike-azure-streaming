-- ============================================================
-- 01. Database and external data source setup
-- Creates the Synapse serverless database, a database scoped
-- credential using the workspace managed identity, and an
-- external data source pointing at the metrobike container.
-- ============================================================

CREATE DATABASE MetroBikeDB;
GO
USE MetroBikeDB;
GO

-- Replace <StrongPassword> with your own value. Do not commit
-- the real password to source control.
CREATE MASTER KEY ENCRYPTION BY PASSWORD = '<StrongPassword>';
GO

CREATE DATABASE SCOPED CREDENTIAL MetroBikeCredential
WITH IDENTITY = 'Managed Identity';
GO

CREATE EXTERNAL DATA SOURCE MetroBikeData
WITH (
    LOCATION = 'abfss://metrobike@stmetrobike001.dfs.core.windows.net',
    CREDENTIAL = MetroBikeCredential
);
GO

-- Smoke test: query the Gold Delta table through the data source
SELECT TOP 100 *
FROM OPENROWSET (
    BULK 'gold/current_station_status',
    DATA_SOURCE = 'MetroBikeData',
    FORMAT = 'DELTA'
) AS rows;
