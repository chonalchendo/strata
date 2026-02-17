-- Batch snapshot ingestion from S3 landing zone.
--
-- For users and products which are full snapshots (not streaming).
-- Run this in a Databricks SQL Warehouse.
--
-- Replace {bucket} with your S3 landing bucket name.
-- Replace {env} with your environment (dev, prd).

-- -----------------------------------------------------------------
-- Users (dimension snapshot)
-- -----------------------------------------------------------------
COPY INTO ecommerce_{env}.landing.users_raw
FROM 's3://{bucket}/ecommerce/{env}/users.csv'
FILEFORMAT = CSV
FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'true');

-- -----------------------------------------------------------------
-- Products (dimension snapshot)
-- -----------------------------------------------------------------
COPY INTO ecommerce_{env}.landing.products_raw
FROM 's3://{bucket}/ecommerce/{env}/products.csv'
FILEFORMAT = CSV
FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'true');
