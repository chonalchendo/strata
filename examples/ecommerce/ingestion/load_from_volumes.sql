-- Load seed data from managed volumes into landing tables.
--
-- Run this in a Databricks SQL Warehouse after uploading CSVs
-- with upload_to_volumes.py.
--
-- Replace {env} with your environment (dev, prd).
-- For example, in a dev environment the catalog is ecommerce_dev.

-- -----------------------------------------------------------------
-- Events (behavioural stream — click, cart, purchase, etc.)
-- -----------------------------------------------------------------
COPY INTO ecommerce_{env}.landing.events_raw
FROM '/Volumes/ecommerce_{env}/landing/seed/events.csv'
FILEFORMAT = CSV
FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'true');

-- -----------------------------------------------------------------
-- Users (dimension snapshot)
-- -----------------------------------------------------------------
COPY INTO ecommerce_{env}.landing.users_raw
FROM '/Volumes/ecommerce_{env}/landing/seed/users.csv'
FILEFORMAT = CSV
FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'true');

-- -----------------------------------------------------------------
-- Products (dimension snapshot)
-- -----------------------------------------------------------------
COPY INTO ecommerce_{env}.landing.products_raw
FROM '/Volumes/ecommerce_{env}/landing/seed/products.csv'
FILEFORMAT = CSV
FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'true');
