CREATE STORAGE INTEGRATION s3_integration
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = 'S3'
  ENABLED = TRUE
  STORAGE_ALLOWED_LOCATIONS = ('s3://ecomm-raw-data-titans/')
  STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::839692872439:role/snowtitans-s3-role';

  DESC INTEGRATION s3_integration;
  
CREATE DATABASE IF NOT EXISTS ecomm_db;
-- Create a schema
CREATE SCHEMA IF NOT EXISTS ecomm_db.raw;

USE DATABASE ecomm_db;
USE SCHEMA raw;

  CREATE STAGE s3_stage
  STORAGE_INTEGRATION = s3_integration
  URL = 's3://ecomm-raw-data-titans/'
  FILE_FORMAT = (TYPE = CSV FIELD_OPTIONALLY_ENCLOSED_BY = '"' SKIP_HEADER = 1);

  
  LIST @s3_stage;



  -- Customers table
CREATE TABLE IF NOT EXISTS ecomm_db.raw.raw_customers (
    customer_id       VARCHAR,
    first_name        VARCHAR,
    last_name         VARCHAR,
    email             VARCHAR,
    phone             VARCHAR,
    city              VARCHAR,
    state             VARCHAR,
    zip               VARCHAR,
    registration_date DATE,
    customer_tier     VARCHAR,
    is_newsletter     VARCHAR,
    age               NUMBER,
    gender            VARCHAR
);

-- Products table
CREATE TABLE IF NOT EXISTS ecomm_db.raw.raw_products (
    product_id       VARCHAR,
    product_name     VARCHAR,
    category         VARCHAR,
    unit_price       NUMBER,
    stock_quantity   NUMBER,
    supplier         VARCHAR,
    rating           NUMBER,
    review_count     NUMBER,
    is_active        VARCHAR,
    launch_date      DATE
);

-- Website visits table
CREATE TABLE IF NOT EXISTS ecomm_db.raw.raw_website_visits (
    visit_id           VARCHAR,
    customer_id        VARCHAR,
    session_id         VARCHAR,
    visit_date         DATE,
    visit_time         VARCHAR,
    pages_viewed       NUMBER,
    time_on_site_mins  NUMBER,
    referral_source    VARCHAR,
    device             VARCHAR,
    did_add_to_cart    VARCHAR,
    did_purchase       VARCHAR,
    bounce             VARCHAR
);

-- Orders table (JSON - stored as VARIANT)
CREATE TABLE IF NOT EXISTS ecomm_db.raw.raw_orders (
    raw_data VARIANT
);

-- Payments table (JSON - stored as VARIANT)
CREATE TABLE IF NOT EXISTS ecomm_db.raw.raw_payments (
    raw_data VARIANT
);



USE DATABASE ecomm_db;
USE SCHEMA raw;

-- Snowpipe for customers
CREATE OR REPLACE PIPE pipe_customers
  AUTO_INGEST = TRUE
AS
COPY INTO ecomm_db.raw.raw_customers
FROM @ecomm_db.raw.s3_stage/
PATTERN = '.*raw_customers.*\.csv'
FILE_FORMAT = (TYPE = CSV FIELD_OPTIONALLY_ENCLOSED_BY = '"' SKIP_HEADER = 1);

-- Snowpipe for products
CREATE OR REPLACE PIPE pipe_products
  AUTO_INGEST = TRUE
AS
COPY INTO ecomm_db.raw.raw_products
FROM @ecomm_db.raw.s3_stage/
PATTERN = '.*raw_products.*\.csv'
FILE_FORMAT = (TYPE = CSV FIELD_OPTIONALLY_ENCLOSED_BY = '"' SKIP_HEADER = 1);

-- Snowpipe for website visits
CREATE OR REPLACE PIPE pipe_visits
  AUTO_INGEST = TRUE
AS
COPY INTO ecomm_db.raw.raw_website_visits
FROM @ecomm_db.raw.s3_stage/
PATTERN = '.*raw_website_visits.*\.csv'
FILE_FORMAT = (TYPE = CSV FIELD_OPTIONALLY_ENCLOSED_BY = '"' SKIP_HEADER = 1);

-- Snowpipe for orders
CREATE OR REPLACE PIPE pipe_orders
  AUTO_INGEST = TRUE
AS
COPY INTO ecomm_db.raw.raw_orders
FROM @ecomm_db.raw.s3_stage/
PATTERN = '.*raw_orders.*\.json'
FILE_FORMAT = (TYPE = JSON);

-- Snowpipe for payments
CREATE OR REPLACE PIPE pipe_payments
  AUTO_INGEST = TRUE
AS
COPY INTO ecomm_db.raw.raw_payments
FROM @ecomm_db.raw.s3_stage/
PATTERN = '.*raw_payments.*\.json'
FILE_FORMAT = (TYPE = JSON);

-- Load customers
COPY INTO ecomm_db.raw.raw_customers
FROM @ecomm_db.raw.s3_stage/raw_customers.csv
FILE_FORMAT = (TYPE = CSV FIELD_OPTIONALLY_ENCLOSED_BY = '"' SKIP_HEADER = 1)
ON_ERROR = 'CONTINUE';

-- Load products
COPY INTO ecomm_db.raw.raw_products
FROM @ecomm_db.raw.s3_stage/raw_products.csv
FILE_FORMAT = (TYPE = CSV FIELD_OPTIONALLY_ENCLOSED_BY = '"' SKIP_HEADER = 1)
ON_ERROR = 'CONTINUE';

-- Load website visits
COPY INTO ecomm_db.raw.raw_website_visits
FROM @ecomm_db.raw.s3_stage/raw_website_visits.csv
FILE_FORMAT = (TYPE = CSV FIELD_OPTIONALLY_ENCLOSED_BY = '"' SKIP_HEADER = 1)
ON_ERROR = 'CONTINUE';

-- Load orders (JSON)
COPY INTO ecomm_db.raw.raw_orders
FROM @ecomm_db.raw.s3_stage/raw_orders.json
FILE_FORMAT = (TYPE = JSON)
ON_ERROR = 'CONTINUE';

-- Load payments (JSON)
COPY INTO ecomm_db.raw.raw_payments
FROM @ecomm_db.raw.s3_stage/raw_payments.json
FILE_FORMAT = (TYPE = JSON)
ON_ERROR = 'CONTINUE';


SHOW PIPES IN DATABASE ecomm_db;

SELECT SYSTEM$PIPE_STATUS('ecomm_db.raw.pipe_customers');
SELECT SYSTEM$PIPE_STATUS('ecomm_db.raw.pipe_orders');
SELECT SYSTEM$PIPE_STATUS('ecomm_db.raw.pipe_payments');
SELECT SYSTEM$PIPE_STATUS('ecomm_db.raw.pipe_products');
SELECT SYSTEM$PIPE_STATUS('ecomm_db.raw.pipe_visits');
```

---




-- Check customers
SELECT COUNT(*) FROM ecomm_db.raw.raw_customers;

-- Check products
SELECT COUNT(*) FROM ecomm_db.raw.raw_products;

-- Check website visits
SELECT COUNT(*) FROM ecomm_db.raw.raw_website_visits;

-- Check orders
SELECT COUNT(*) FROM ecomm_db.raw.raw_orders;

-- Check payments
SELECT COUNT(*) FROM ecomm_db.raw.raw_payments;

CREATE SCHEMA IF NOT EXISTS ecomm_db.validated;

--streams for automation
USE DATABASE ecomm_db;
USE SCHEMA raw;

CREATE OR REPLACE STREAM raw_customers_stream 
    ON TABLE ecomm_db.raw.raw_customers;

CREATE OR REPLACE STREAM raw_orders_stream 
    ON TABLE ecomm_db.raw.raw_orders;

CREATE OR REPLACE STREAM raw_payments_stream 
    ON TABLE ecomm_db.raw.raw_payments;

CREATE OR REPLACE STREAM raw_products_stream 
    ON TABLE ecomm_db.raw.raw_products;

CREATE OR REPLACE STREAM raw_visits_stream 
    ON TABLE ecomm_db.raw.raw_website_visits;

--create and load the validated customers table:
CREATE TABLE IF NOT EXISTS ecomm_db.validated.customers AS
SELECT
    customer_id,
    INITCAP(first_name)                    AS first_name,
    INITCAP(last_name)                     AS last_name,
    LOWER(email)                           AS email,
    phone,
    INITCAP(city)                          AS city,
    UPPER(state)                           AS state,
    zip,
    registration_date::DATE                AS registration_date,
    UPPER(customer_tier)                   AS customer_tier,
    UPPER(is_newsletter)                   AS is_newsletter,
    age,
    UPPER(gender)                          AS gender
FROM ecomm_db.raw.raw_customers
WHERE customer_id IS NOT NULL
  AND email IS NOT NULL
QUALIFY ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY registration_date DESC) = 1;

--verification
SELECT COUNT(*) FROM ecomm_db.validated.customers;
SELECT * FROM ecomm_db.validated.customers LIMIT 5;

--clean the products table:
CREATE TABLE IF NOT EXISTS ecomm_db.validated.products AS
SELECT
    product_id,
    INITCAP(product_name)                  AS product_name,
    INITCAP(category)                      AS category,
    unit_price::NUMBER(10,2)               AS unit_price,
    stock_quantity::NUMBER                 AS stock_quantity,
    INITCAP(supplier)                      AS supplier,
    rating::NUMBER(3,1)                    AS rating,
    review_count::NUMBER                   AS review_count,
    UPPER(is_active)                       AS is_active,
    launch_date::DATE                      AS launch_date
FROM ecomm_db.raw.raw_products
WHERE product_id IS NOT NULL
  AND unit_price IS NOT NULL
  AND unit_price > 0
QUALIFY ROW_NUMBER() OVER (PARTITION BY product_id ORDER BY launch_date DESC) = 1;

--verify
SELECT COUNT(*) FROM ecomm_db.validated.products;
SELECT * FROM ecomm_db.validated.products LIMIT 5;

--clean the website visits table:
CREATE TABLE IF NOT EXISTS ecomm_db.validated.website_visits AS
SELECT
    visit_id,
    customer_id,
    session_id,
    visit_date::DATE                       AS visit_date,
    visit_time::TIME                       AS visit_time,
    pages_viewed::NUMBER                   AS pages_viewed,
    time_on_site_mins::NUMBER(10,2)        AS time_on_site_mins,
    UPPER(referral_source)                 AS referral_source,
    UPPER(device)                          AS device,
    UPPER(did_add_to_cart)                 AS did_add_to_cart,
    UPPER(did_purchase)                    AS did_purchase,
    UPPER(bounce)                          AS bounce
FROM ecomm_db.raw.raw_website_visits
WHERE visit_id IS NOT NULL
  AND visit_date IS NOT NULL
QUALIFY ROW_NUMBER() OVER (PARTITION BY visit_id ORDER BY visit_date DESC) = 1;

--verify
SELECT COUNT(*) FROM ecomm_db.validated.website_visits;
SELECT * FROM ecomm_db.validated.website_visits LIMIT 5;
--orders
CREATE TABLE IF NOT EXISTS ecomm_db.validated.orders AS
SELECT
    raw_data:order_id::VARCHAR             AS order_id,
    raw_data:customer_id::VARCHAR          AS customer_id,
    raw_data:product_id::VARCHAR           AS product_id,
    raw_data:product_name::VARCHAR         AS product_name,
    raw_data:category::VARCHAR             AS category,
    raw_data:quantity::NUMBER              AS quantity,
    raw_data:unit_price::NUMBER(10,2)      AS unit_price,
    raw_data:discount_pct::NUMBER(5,2)     AS discount_pct,
    raw_data:total_amount::NUMBER(10,2)    AS total_amount,
    raw_data:order_date::DATE              AS order_date,
    raw_data:delivery_date::DATE           AS delivery_date,
    UPPER(raw_data:order_status::VARCHAR)  AS order_status,
    UPPER(raw_data:channel::VARCHAR)       AS channel,
    UPPER(raw_data:referral_source::VARCHAR) AS referral_source,
    raw_data:is_fraud::BOOLEAN             AS is_fraud,
    raw_data:fraud_reason::VARCHAR         AS fraud_reason,
    raw_data:shipping_address:city::VARCHAR   AS shipping_city,
    raw_data:shipping_address:state::VARCHAR  AS shipping_state,
    raw_data:shipping_address:zip::VARCHAR    AS shipping_zip
FROM ecomm_db.raw.raw_orders
WHERE raw_data:order_id IS NOT NULL
  AND raw_data:customer_id IS NOT NULL
QUALIFY ROW_NUMBER() OVER (PARTITION BY raw_data:order_id::VARCHAR ORDER BY raw_data:order_date::DATE DESC) = 1;

SELECT COUNT(*) FROM ecomm_db.validated.orders;
SELECT * FROM ecomm_db.validated.orders LIMIT 5;
--payments
CREATE TABLE IF NOT EXISTS ecomm_db.validated.payments AS
SELECT
    raw_data:payment_id::VARCHAR           AS payment_id,
    raw_data:order_id::VARCHAR             AS order_id,
    raw_data:customer_id::VARCHAR          AS customer_id,
    UPPER(raw_data:payment_method::VARCHAR) AS payment_method,
    raw_data:amount::NUMBER(10,2)          AS amount,
    UPPER(raw_data:currency::VARCHAR)      AS currency,
    raw_data:payment_date::TIMESTAMP       AS payment_date,
    UPPER(raw_data:payment_status::VARCHAR) AS payment_status,
    UPPER(raw_data:gateway::VARCHAR)       AS gateway,
    raw_data:card_last_four::VARCHAR       AS card_last_four,
    raw_data:billing_address:city::VARCHAR    AS billing_city,
    raw_data:billing_address:state::VARCHAR   AS billing_state,
    raw_data:billing_address:zip::VARCHAR     AS billing_zip,
    raw_data:is_fraud::BOOLEAN             AS is_fraud,
    raw_data:fraud_score::NUMBER(5,2)      AS fraud_score
FROM ecomm_db.raw.raw_payments
WHERE raw_data:payment_id IS NOT NULL
  AND raw_data:order_id IS NOT NULL
QUALIFY ROW_NUMBER() OVER (PARTITION BY raw_data:payment_id::VARCHAR ORDER BY raw_data:payment_date::TIMESTAMP DESC) = 1;

--verify 
SELECT COUNT(*) FROM ecomm_db.validated.payments;
SELECT * FROM ecomm_db.validated.payments LIMIT 5;




USE DATABASE ecomm_db;
USE SCHEMA raw;

-- Task: RAW customers → VALIDATED customers
CREATE OR REPLACE TASK task_validate_customers
    WAREHOUSE = COMPUTE_WH
    SCHEDULE = '5 MINUTE'
WHEN
    SYSTEM$STREAM_HAS_DATA('ecomm_db.raw.raw_customers_stream')
AS
INSERT INTO ecomm_db.validated.customers
SELECT
    customer_id,
    INITCAP(first_name)                    AS first_name,
    INITCAP(last_name)                     AS last_name,
    LOWER(email)                           AS email,
    phone,
    INITCAP(city)                          AS city,
    UPPER(state)                           AS state,
    zip,
    registration_date::DATE                AS registration_date,
    UPPER(customer_tier)                   AS customer_tier,
    UPPER(is_newsletter)                   AS is_newsletter,
    age,
    UPPER(gender)                          AS gender
FROM ecomm_db.raw.raw_customers_stream
WHERE customer_id IS NOT NULL
  AND email IS NOT NULL;

-- Task: RAW products → VALIDATED products
CREATE OR REPLACE TASK task_validate_products
    WAREHOUSE = COMPUTE_WH
    SCHEDULE = '5 MINUTE'
WHEN
    SYSTEM$STREAM_HAS_DATA('ecomm_db.raw.raw_products_stream')
AS
INSERT INTO ecomm_db.validated.products
SELECT
    product_id,
    INITCAP(product_name)                  AS product_name,
    INITCAP(category)                      AS category,
    unit_price::NUMBER(10,2)               AS unit_price,
    stock_quantity::NUMBER                 AS stock_quantity,
    INITCAP(supplier)                      AS supplier,
    rating::NUMBER(3,1)                    AS rating,
    review_count::NUMBER                   AS review_count,
    UPPER(is_active)                       AS is_active,
    launch_date::DATE                      AS launch_date
FROM ecomm_db.raw.raw_products_stream
WHERE product_id IS NOT NULL
  AND unit_price IS NOT NULL
  AND unit_price > 0;

-- Task: RAW visits → VALIDATED visits
CREATE OR REPLACE TASK task_validate_visits
    WAREHOUSE = COMPUTE_WH
    SCHEDULE = '5 MINUTE'
WHEN
    SYSTEM$STREAM_HAS_DATA('ecomm_db.raw.raw_visits_stream')
AS
INSERT INTO ecomm_db.validated.website_visits
SELECT
    visit_id,
    customer_id,
    session_id,
    visit_date::DATE                       AS visit_date,
    visit_time::TIME                       AS visit_time,
    pages_viewed::NUMBER                   AS pages_viewed,
    time_on_site_mins::NUMBER(10,2)        AS time_on_site_mins,
    UPPER(referral_source)                 AS referral_source,
    UPPER(device)                          AS device,
    UPPER(did_add_to_cart)                 AS did_add_to_cart,
    UPPER(did_purchase)                    AS did_purchase,
    UPPER(bounce)                          AS bounce
FROM ecomm_db.raw.raw_visits_stream
WHERE visit_id IS NOT NULL
  AND visit_date IS NOT NULL;

-- Task: RAW orders → VALIDATED orders
CREATE OR REPLACE TASK task_validate_orders
    WAREHOUSE = COMPUTE_WH
    SCHEDULE = '5 MINUTE'
WHEN
    SYSTEM$STREAM_HAS_DATA('ecomm_db.raw.raw_orders_stream')
AS
INSERT INTO ecomm_db.validated.orders
SELECT
    raw_data:order_id::VARCHAR             AS order_id,
    raw_data:customer_id::VARCHAR          AS customer_id,
    raw_data:product_id::VARCHAR           AS product_id,
    raw_data:product_name::VARCHAR         AS product_name,
    raw_data:category::VARCHAR             AS category,
    raw_data:quantity::NUMBER              AS quantity,
    raw_data:unit_price::NUMBER(10,2)      AS unit_price,
    raw_data:discount_pct::NUMBER(5,2)     AS discount_pct,
    raw_data:total_amount::NUMBER(10,2)    AS total_amount,
    raw_data:order_date::DATE              AS order_date,
    raw_data:delivery_date::DATE           AS delivery_date,
    UPPER(raw_data:order_status::VARCHAR)  AS order_status,
    UPPER(raw_data:channel::VARCHAR)       AS channel,
    UPPER(raw_data:referral_source::VARCHAR) AS referral_source,
    raw_data:is_fraud::BOOLEAN             AS is_fraud,
    raw_data:fraud_reason::VARCHAR         AS fraud_reason,
    raw_data:shipping_address:city::VARCHAR   AS shipping_city,
    raw_data:shipping_address:state::VARCHAR  AS shipping_state,
    raw_data:shipping_address:zip::VARCHAR    AS shipping_zip
FROM ecomm_db.raw.raw_orders_stream
WHERE raw_data:order_id IS NOT NULL
  AND raw_data:customer_id IS NOT NULL;

-- Task: RAW payments → VALIDATED payments
CREATE OR REPLACE TASK task_validate_payments
    WAREHOUSE = COMPUTE_WH
    SCHEDULE = '5 MINUTE'
WHEN
    SYSTEM$STREAM_HAS_DATA('ecomm_db.raw.raw_payments_stream')
AS
INSERT INTO ecomm_db.validated.payments
SELECT
    raw_data:payment_id::VARCHAR           AS payment_id,
    raw_data:order_id::VARCHAR             AS order_id,
    raw_data:customer_id::VARCHAR          AS customer_id,
    UPPER(raw_data:payment_method::VARCHAR) AS payment_method,
    raw_data:amount::NUMBER(10,2)          AS amount,
    UPPER(raw_data:currency::VARCHAR)      AS currency,
    raw_data:payment_date::TIMESTAMP       AS payment_date,
    UPPER(raw_data:payment_status::VARCHAR) AS payment_status,
    UPPER(raw_data:gateway::VARCHAR)       AS gateway,
    raw_data:card_last_four::VARCHAR       AS card_last_four,
    raw_data:billing_address:city::VARCHAR    AS billing_city,
    raw_data:billing_address:state::VARCHAR   AS billing_state,
    raw_data:billing_address:zip::VARCHAR     AS billing_zip,
    raw_data:is_fraud::BOOLEAN             AS is_fraud,
    raw_data:fraud_score::NUMBER(5,2)      AS fraud_score
FROM ecomm_db.raw.raw_payments_stream
WHERE raw_data:payment_id IS NOT NULL
  AND raw_data:order_id IS NOT NULL;


ALTER TASK ecomm_db.raw.task_validate_customers RESUME;
ALTER TASK ecomm_db.raw.task_validate_products RESUME;
ALTER TASK ecomm_db.raw.task_validate_visits RESUME;
ALTER TASK ecomm_db.raw.task_validate_orders RESUME;
ALTER TASK ecomm_db.raw.task_validate_payments RESUME;


  USE DATABASE ecomm_db;
USE SCHEMA validated;

-- Streams on VALIDATED tables
CREATE OR REPLACE STREAM validated_customers_stream 
    ON TABLE ecomm_db.validated.customers;

CREATE OR REPLACE STREAM validated_orders_stream 
    ON TABLE ecomm_db.validated.orders;

CREATE OR REPLACE STREAM validated_payments_stream 
    ON TABLE ecomm_db.validated.payments;

CREATE OR REPLACE STREAM validated_products_stream 
    ON TABLE ecomm_db.validated.products;

CREATE OR REPLACE STREAM validated_visits_stream 
    ON TABLE ecomm_db.validated.website_visits;


SHOW STREAMS IN DATABASE ecomm_db;
--curated layer
CREATE SCHEMA IF NOT EXISTS ecomm_db.curated;

CREATE TABLE IF NOT EXISTS ecomm_db.curated.dim_time AS
SELECT DISTINCT
    order_date                              AS date_key,
    DAY(order_date)                         AS day,
    MONTH(order_date)                       AS month,
    MONTHNAME(order_date)                   AS month_name,
    QUARTER(order_date)                     AS quarter,
    YEAR(order_date)                        AS year,
    DAYOFWEEK(order_date)                   AS day_of_week,
    DAYNAME(order_date)                     AS day_name,
    CASE WHEN DAYOFWEEK(order_date) IN (1,7)
        THEN 'Weekend' ELSE 'Weekday'
    END                                     AS day_type
FROM ecomm_db.validated.orders
WHERE order_date IS NOT NULL;

SELECT COUNT(*) FROM ecomm_db.curated.dim_time;
SELECT * FROM ecomm_db.curated.dim_time LIMIT 5;
--dim customers
CREATE TABLE IF NOT EXISTS ecomm_db.curated.dim_customers AS
SELECT
    c.customer_id,
    c.first_name,
    c.last_name,
    c.first_name || ' ' || c.last_name      AS full_name,
    c.email,
    c.phone,
    c.city,
    c.state,
    c.zip,
    c.registration_date,
    c.customer_tier,
    c.is_newsletter,
    c.age,
    CASE 
        WHEN c.age < 25 THEN 'Gen Z'
        WHEN c.age BETWEEN 25 AND 40 THEN 'Millennial'
        WHEN c.age BETWEEN 41 AND 56 THEN 'Gen X'
        ELSE 'Boomer'
    END                                      AS age_group,
    c.gender,
    DATEDIFF('day', c.registration_date, CURRENT_DATE) AS days_since_registration
FROM ecomm_db.validated.customers c;

--verify
SELECT COUNT(*) FROM ecomm_db.curated.dim_customers;
SELECT * FROM ecomm_db.curated.dim_customers LIMIT 5;

--dim_product
CREATE TABLE IF NOT EXISTS ecomm_db.curated.dim_products AS
SELECT
    p.product_id,
    p.product_name,
    p.category,
    p.unit_price,
    p.stock_quantity,
    p.supplier,
    p.rating,
    p.review_count,
    p.is_active,
    p.launch_date,
    CASE
        WHEN p.unit_price < 50   THEN 'Budget'
        WHEN p.unit_price < 200  THEN 'Mid Range'
        WHEN p.unit_price < 500  THEN 'Premium'
        ELSE 'Luxury'
    END                                      AS price_tier,
    CASE
        WHEN p.rating >= 4.5 THEN 'Excellent'
        WHEN p.rating >= 4.0 THEN 'Good'
        WHEN p.rating >= 3.0 THEN 'Average'
        ELSE 'Poor'
    END                                      AS rating_category,
    DATEDIFF('day', p.launch_date, CURRENT_DATE) AS days_since_launch
FROM ecomm_db.validated.products p;



SELECT COUNT(*) FROM ecomm_db.curated.dim_products;
SELECT * FROM ecomm_db.curated.dim_products LIMIT 5;
--fact table
CREATE TABLE IF NOT EXISTS ecomm_db.curated.fact_orders AS
SELECT
    o.order_id,
    o.customer_id,
    o.product_id,
    o.order_date                            AS date_key,
    o.quantity,
    o.unit_price,
    o.discount_pct,
    o.total_amount,
    o.order_status,
    o.channel,
    o.referral_source,
    o.shipping_city,
    o.shipping_state,
    o.shipping_zip,
    o.is_fraud,
    o.fraud_reason,
    o.delivery_date,
    DATEDIFF('day', o.order_date, o.delivery_date) AS delivery_days,
    p.payment_id,
    p.payment_method,
    p.payment_status,
    p.payment_date,
    p.gateway,
    p.fraud_score,
    p.billing_city,
    p.billing_state,
    -- calculated fields
    o.total_amount * (1 - o.discount_pct/100) AS final_amount,
    CASE
        WHEN o.is_fraud = TRUE THEN 'Fraudulent'
        ELSE 'Legitimate'
    END                                      AS fraud_label
FROM ecomm_db.validated.orders o
LEFT JOIN ecomm_db.validated.payments p
    ON o.order_id = p.order_id;

SELECT COUNT(*) FROM ecomm_db.curated.fact_orders;
SELECT * FROM ecomm_db.curated.fact_orders LIMIT 5;


USE DATABASE ecomm_db;
USE SCHEMA validated;

-- Task: Update dim_customers
CREATE OR REPLACE TASK task_curate_customers
    WAREHOUSE = COMPUTE_WH
    SCHEDULE = '10 MINUTE'
WHEN
    SYSTEM$STREAM_HAS_DATA('ecomm_db.validated.validated_customers_stream')
AS
INSERT INTO ecomm_db.curated.dim_customers
SELECT
    c.customer_id,
    c.first_name,
    c.last_name,
    c.first_name || ' ' || c.last_name      AS full_name,
    c.email,
    c.phone,
    c.city,
    c.state,
    c.zip,
    c.registration_date,
    c.customer_tier,
    c.is_newsletter,
    c.age,
    CASE 
        WHEN c.age < 25 THEN 'Gen Z'
        WHEN c.age BETWEEN 25 AND 40 THEN 'Millennial'
        WHEN c.age BETWEEN 41 AND 56 THEN 'Gen X'
        ELSE 'Boomer'
    END                                      AS age_group,
    c.gender,
    DATEDIFF('day', c.registration_date, CURRENT_DATE) AS days_since_registration
FROM ecomm_db.validated.validated_customers_stream c
WHERE METADATA$ACTION = 'INSERT';

-- Task: Update dim_products
CREATE OR REPLACE TASK task_curate_products
    WAREHOUSE = COMPUTE_WH
    SCHEDULE = '10 MINUTE'
WHEN
    SYSTEM$STREAM_HAS_DATA('ecomm_db.validated.validated_products_stream')
AS
INSERT INTO ecomm_db.curated.dim_products
SELECT
    p.product_id,
    p.product_name,
    p.category,
    p.unit_price,
    p.stock_quantity,
    p.supplier,
    p.rating,
    p.review_count,
    p.is_active,
    p.launch_date,
    CASE
        WHEN p.unit_price < 50   THEN 'Budget'
        WHEN p.unit_price < 200  THEN 'Mid Range'
        WHEN p.unit_price < 500  THEN 'Premium'
        ELSE 'Luxury'
    END                                      AS price_tier,
    CASE
        WHEN p.rating >= 4.5 THEN 'Excellent'
        WHEN p.rating >= 4.0 THEN 'Good'
        WHEN p.rating >= 3.0 THEN 'Average'
        ELSE 'Poor'
    END                                      AS rating_category,
    DATEDIFF('day', p.launch_date, CURRENT_DATE) AS days_since_launch
FROM ecomm_db.validated.validated_products_stream p
WHERE METADATA$ACTION = 'INSERT';

-- Task: Update fact_orders
CREATE OR REPLACE TASK task_curate_orders
    WAREHOUSE = COMPUTE_WH
    SCHEDULE = '10 MINUTE'
WHEN
    SYSTEM$STREAM_HAS_DATA('ecomm_db.validated.validated_orders_stream')
AS
INSERT INTO ecomm_db.curated.fact_orders
SELECT
    o.order_id,
    o.customer_id,
    o.product_id,
    o.order_date                            AS date_key,
    o.quantity,
    o.unit_price,
    o.discount_pct,
    o.total_amount,
    o.order_status,
    o.channel,
    o.referral_source,
    o.shipping_city,
    o.shipping_state,
    o.shipping_zip,
    o.is_fraud,
    o.fraud_reason,
    o.delivery_date,
    DATEDIFF('day', o.order_date, o.delivery_date) AS delivery_days,
    p.payment_id,
    p.payment_method,
    p.payment_status,
    p.payment_date,
    p.gateway,
    p.fraud_score,
    p.billing_city,
    p.billing_state,
    o.total_amount * (1 - o.discount_pct/100) AS final_amount,
    CASE
        WHEN o.is_fraud = TRUE THEN 'Fraudulent'
        ELSE 'Legitimate'
    END                                      AS fraud_label
FROM ecomm_db.validated.validated_orders_stream o
LEFT JOIN ecomm_db.validated.payments p
    ON o.order_id = p.order_id
WHERE o.METADATA$ACTION = 'INSERT';



ALTER TASK ecomm_db.validated.task_curate_customers RESUME;
ALTER TASK ecomm_db.validated.task_curate_products RESUME;
ALTER TASK ecomm_db.validated.task_curate_orders RESUME;


-- KPI 1: Total Revenue
SELECT
    SUM(final_amount)                       AS total_revenue,
    COUNT(order_id)                         AS total_orders,
    AVG(final_amount)                       AS avg_order_value,
    MIN(final_amount)                       AS min_order_value,
    MAX(final_amount)                       AS max_order_value
FROM ecomm_db.curated.fact_orders
WHERE order_status = 'COMPLETED'
  AND is_fraud = FALSE;
  --revenue broken down by month:
SELECT
    t.year,
    t.month_name,
    COUNT(f.order_id)                       AS total_orders,
    SUM(f.final_amount)                     AS monthly_revenue,
    AVG(f.final_amount)                     AS avg_order_value
FROM ecomm_db.curated.fact_orders f
JOIN ecomm_db.curated.dim_time t
    ON f.date_key = t.date_key
WHERE f.order_status = 'COMPLETED'
  AND f.is_fraud = FALSE
GROUP BY t.year, t.month, t.month_name
ORDER BY t.year, t.month;


-- KPI 2: Customer Lifetime Value
SELECT
    c.customer_id,
    c.full_name,
    c.customer_tier,
    c.age_group,
    c.city,
    c.state,
    COUNT(f.order_id)                       AS total_orders,
    SUM(f.final_amount)                     AS lifetime_value,
    AVG(f.final_amount)                     AS avg_order_value,
    MIN(f.date_key)                         AS first_order_date,
    MAX(f.date_key)                         AS last_order_date,
    DATEDIFF('day',
        MIN(f.date_key),
        MAX(f.date_key))                    AS customer_lifespan_days
FROM ecomm_db.curated.fact_orders f
JOIN ecomm_db.curated.dim_customers c
    ON f.customer_id = c.customer_id
WHERE f.order_status = 'COMPLETED'
  AND f.is_fraud = FALSE
GROUP BY
    c.customer_id,
    c.full_name,
    c.customer_tier,
    c.age_group,
    c.city,
    c.state
ORDER BY lifetime_value DESC;

--top 10 ost valuable customers:
SELECT
    c.full_name,
    c.customer_tier,
    c.age_group,
    COUNT(f.order_id)                       AS total_orders,
    SUM(f.final_amount)                     AS lifetime_value
FROM ecomm_db.curated.fact_orders f
JOIN ecomm_db.curated.dim_customers c
    ON f.customer_id = c.customer_id
WHERE f.order_status = 'COMPLETED'
  AND f.is_fraud = FALSE
GROUP BY
    c.full_name,
    c.customer_tier,
    c.age_group
ORDER BY lifetime_value DESC
LIMIT 10;


-- KPI 3: Overall Conversion Rate
SELECT
    COUNT(visit_id)                         AS total_visits,
    COUNT(CASE WHEN did_add_to_cart = 'Y' 
        THEN 1 END)                         AS added_to_cart,
    COUNT(CASE WHEN did_purchase = 'Y' 
        THEN 1 END)                         AS total_purchases,
    ROUND(COUNT(CASE WHEN did_add_to_cart = 'Y' 
        THEN 1 END) * 100.0 / 
        COUNT(visit_id), 2)                 AS add_to_cart_rate,
    ROUND(COUNT(CASE WHEN did_purchase = 'Y' 
        THEN 1 END) * 100.0 / 
        COUNT(visit_id), 2)                 AS purchase_conversion_rate
FROM ecomm_db.validated.website_visits;
--Conversion rate by device and referral source:
SELECT
    device,
    referral_source,
    COUNT(visit_id)                         AS total_visits,
    COUNT(CASE WHEN did_purchase = 'Y' 
        THEN 1 END)                         AS purchases,
    ROUND(COUNT(CASE WHEN did_purchase = 'Y'
        THEN 1 END) * 100.0 /
        COUNT(visit_id), 2)                 AS conversion_rate
FROM ecomm_db.validated.website_visits
GROUP BY device, referral_source
ORDER BY conversion_rate DESC;


-- KPI 4: Top Selling Products by Revenue
SELECT
    p.product_id,
    p.product_name,
    p.category,
    p.price_tier,
    p.rating_category,
    COUNT(f.order_id)                       AS total_orders,
    SUM(f.quantity)                         AS total_units_sold,
    SUM(f.final_amount)                     AS total_revenue,
    AVG(f.final_amount)                     AS avg_order_value
FROM ecomm_db.curated.fact_orders f
JOIN ecomm_db.curated.dim_products p
    ON f.product_id = p.product_id
WHERE f.order_status = 'COMPLETED'
  AND f.is_fraud = FALSE
GROUP BY
    p.product_id,
    p.product_name,
    p.category,
    p.price_tier,
    p.rating_category
ORDER BY total_revenue DESC
LIMIT 10;
--Top selling by category:
SELECT
    p.category,
    COUNT(f.order_id)                       AS total_orders,
    SUM(f.quantity)                         AS total_units_sold,
    SUM(f.final_amount)                     AS total_revenue,
    ROUND(SUM(f.final_amount) * 100.0 /
        SUM(SUM(f.final_amount)) OVER(), 2) AS revenue_share_pct
FROM ecomm_db.curated.fact_orders f
JOIN ecomm_db.curated.dim_products p
    ON f.product_id = p.product_id
WHERE f.order_status = 'COMPLETED'
  AND f.is_fraud = FALSE
GROUP BY p.category
ORDER BY total_revenue DESC;

-- KPI 5: Overall Cart Abandonment Rate
SELECT
    COUNT(visit_id)                         AS total_visits,
    COUNT(CASE WHEN did_add_to_cart = 'Y'
        THEN 1 END)                         AS added_to_cart,
    COUNT(CASE WHEN did_add_to_cart = 'Y'
        AND did_purchase = 'N'
        THEN 1 END)                         AS abandoned_cart,
    COUNT(CASE WHEN did_add_to_cart = 'Y'
        AND did_purchase = 'Y'
        THEN 1 END)                         AS completed_purchase,
    ROUND(COUNT(CASE WHEN did_add_to_cart = 'Y'
        AND did_purchase = 'N'
        THEN 1 END) * 100.0 /
        NULLIF(COUNT(CASE WHEN did_add_to_cart = 'Y'
        THEN 1 END), 0), 2)                 AS abandonment_rate,
    ROUND(COUNT(CASE WHEN did_add_to_cart = 'Y'
        AND did_purchase = 'Y'
        THEN 1 END) * 100.0 /
        NULLIF(COUNT(CASE WHEN did_add_to_cart = 'Y'
        THEN 1 END), 0), 2)                 AS cart_completion_rate
FROM ecomm_db.validated.website_visits;
--Abandonment rate by device:
SELECT
    device,
    COUNT(CASE WHEN did_add_to_cart = 'Y'
        THEN 1 END)                         AS added_to_cart,
    COUNT(CASE WHEN did_add_to_cart = 'Y'
        AND did_purchase = 'N'
        THEN 1 END)                         AS abandoned_cart,
    ROUND(COUNT(CASE WHEN did_add_to_cart = 'Y'
        AND did_purchase = 'N'
        THEN 1 END) * 100.0 /
        NULLIF(COUNT(CASE WHEN did_add_to_cart = 'Y'
        THEN 1 END), 0), 2)                 AS abandonment_rate
FROM ecomm_db.validated.website_visits
GROUP BY device
ORDER BY abandonment_rate DESC;

-- Overall Fraud Summary
SELECT
    COUNT(order_id)                         AS total_orders,
    COUNT(CASE WHEN is_fraud = TRUE
        THEN 1 END)                         AS fraud_orders,
    COUNT(CASE WHEN is_fraud = FALSE
        THEN 1 END)                         AS legitimate_orders,
    ROUND(COUNT(CASE WHEN is_fraud = TRUE
        THEN 1 END) * 100.0 /
        COUNT(order_id), 2)                 AS fraud_rate,
    SUM(CASE WHEN is_fraud = TRUE
        THEN final_amount ELSE 0 END)       AS fraud_revenue_loss,
    AVG(CASE WHEN is_fraud = TRUE
        THEN fraud_score ELSE NULL END)     AS avg_fraud_score
FROM ecomm_db.curated.fact_orders;

-- Fraud by Payment Method
SELECT
    payment_method,
    COUNT(order_id)                         AS total_orders,
    COUNT(CASE WHEN is_fraud = TRUE
        THEN 1 END)                         AS fraud_orders,
    ROUND(COUNT(CASE WHEN is_fraud = TRUE
        THEN 1 END) * 100.0 /
        COUNT(order_id), 2)                 AS fraud_rate,
    SUM(CASE WHEN is_fraud = TRUE
        THEN final_amount ELSE 0 END)       AS fraud_amount
FROM ecomm_db.curated.fact_orders
GROUP BY payment_method
ORDER BY fraud_rate DESC;


-- High Risk Orders (fraud score > 0.7)
SELECT
    f.order_id,
    f.customer_id,
    c.full_name,
    f.payment_method,
    f.final_amount,
    f.fraud_score,
    f.fraud_label,
    f.fraud_reason,
    f.date_key                              AS order_date
FROM ecomm_db.curated.fact_orders f
JOIN ecomm_db.curated.dim_customers c
    ON f.customer_id = c.customer_id
WHERE f.fraud_score > 0.7
ORDER BY f.fraud_score DESC;

-- Fraud by Category
SELECT
    p.category,
    COUNT(f.order_id)                       AS total_orders,
    COUNT(CASE WHEN f.is_fraud = TRUE
        THEN 1 END)                         AS fraud_orders,
    ROUND(COUNT(CASE WHEN f.is_fraud = TRUE
        THEN 1 END) * 100.0 /
        COUNT(f.order_id), 2)               AS fraud_rate,
    SUM(CASE WHEN f.is_fraud = TRUE
        THEN f.final_amount ELSE 0 END)     AS fraud_amount
FROM ecomm_db.curated.fact_orders f
JOIN ecomm_db.curated.dim_products p
    ON f.product_id = p.product_id
GROUP BY p.category
ORDER BY fraud_rate DESC;

USE DATABASE ecomm_db;
USE SCHEMA raw;

-- Check streams don't already exist
SHOW STREAMS;


USE ROLE ACCOUNTADMIN;

-- =====================
-- STEP 1: CREATE ROLES
-- =====================

CREATE ROLE IF NOT EXISTS DATA_ENGINEER_ROLE;
CREATE ROLE IF NOT EXISTS DATA_ANALYST_ROLE;
CREATE ROLE IF NOT EXISTS DATA_VIEWER_ROLE;

-- =====================


-- STEP 2: ROLE HIERARCHY
-- =====================

-- Engineers are above analysts
GRANT ROLE DATA_ANALYST_ROLE TO ROLE DATA_ENGINEER_ROLE;
-- Analysts are above viewers
GRANT ROLE DATA_VIEWER_ROLE TO ROLE DATA_ANALYST_ROLE;
-- Sysadmin manages all
GRANT ROLE DATA_ENGINEER_ROLE TO ROLE SYSADMIN;


USE ROLE ACCOUNTADMIN;

-- =====================
-- STEP 3: WAREHOUSE ACCESS
-- =====================

GRANT USAGE ON WAREHOUSE COMPUTE_WH TO ROLE DATA_ENGINEER_ROLE;
GRANT USAGE ON WAREHOUSE COMPUTE_WH TO ROLE DATA_ANALYST_ROLE;
GRANT USAGE ON WAREHOUSE COMPUTE_WH TO ROLE DATA_VIEWER_ROLE;

-- =====================
-- STEP 4: DATABASE ACCESS
-- =====================

GRANT USAGE ON DATABASE ecomm_db TO ROLE DATA_ENGINEER_ROLE;
GRANT USAGE ON DATABASE ecomm_db TO ROLE DATA_ANALYST_ROLE;
GRANT USAGE ON DATABASE ecomm_db TO ROLE DATA_VIEWER_ROLE;

-- =====================
-- STEP 5: SCHEMA ACCESS
-- =====================

-- Engineers get all schemas
GRANT USAGE ON SCHEMA ecomm_db.raw TO ROLE DATA_ENGINEER_ROLE;
GRANT USAGE ON SCHEMA ecomm_db.validated TO ROLE DATA_ENGINEER_ROLE;
GRANT USAGE ON SCHEMA ecomm_db.curated TO ROLE DATA_ENGINEER_ROLE;

-- Analysts get validated + curated only
GRANT USAGE ON SCHEMA ecomm_db.validated TO ROLE DATA_ANALYST_ROLE;
GRANT USAGE ON SCHEMA ecomm_db.curated TO ROLE DATA_ANALYST_ROLE;

-- Viewers get curated only
GRANT USAGE ON SCHEMA ecomm_db.curated TO ROLE DATA_VIEWER_ROLE;

-- =====================
-- STEP 6: TABLE ACCESS
-- =====================

-- Engineers get full access to all tables
GRANT ALL ON ALL TABLES IN SCHEMA ecomm_db.raw TO ROLE DATA_ENGINEER_ROLE;
GRANT ALL ON ALL TABLES IN SCHEMA ecomm_db.validated TO ROLE DATA_ENGINEER_ROLE;
GRANT ALL ON ALL TABLES IN SCHEMA ecomm_db.curated TO ROLE DATA_ENGINEER_ROLE;

-- Analysts get read only on validated + curated
GRANT SELECT ON ALL TABLES IN SCHEMA ecomm_db.validated TO ROLE DATA_ANALYST_ROLE;
GRANT SELECT ON ALL TABLES IN SCHEMA ecomm_db.curated TO ROLE DATA_ANALYST_ROLE;

-- Viewers get read only on curated only
GRANT SELECT ON ALL TABLES IN SCHEMA ecomm_db.curated TO ROLE DATA_VIEWER_ROLE;

-- Future tables automatically get same permissions
GRANT SELECT ON FUTURE TABLES IN SCHEMA ecomm_db.validated TO ROLE DATA_ANALYST_ROLE;
GRANT SELECT ON FUTURE TABLES IN SCHEMA ecomm_db.curated TO ROLE DATA_ANALYST_ROLE;
GRANT SELECT ON FUTURE TABLES IN SCHEMA ecomm_db.curated TO ROLE DATA_VIEWER_ROLE;
GRANT ALL ON FUTURE TABLES IN SCHEMA ecomm_db.raw TO ROLE DATA_ENGINEER_ROLE;
GRANT ALL ON FUTURE TABLES IN SCHEMA ecomm_db.validated TO ROLE DATA_ENGINEER_ROLE;
GRANT ALL ON FUTURE TABLES IN SCHEMA ecomm_db.curated TO ROLE DATA_ENGINEER_ROLE;



USE ROLE ACCOUNTADMIN;

-- =====================
-- STEP 7: DATA MASKING
-- =====================

-- Mask email
-- Engineers see full email
-- Analysts see partial email (j***@gmail.com)
-- Viewers see completely masked (***@***.com)
CREATE OR REPLACE MASKING POLICY ecomm_db.curated.mask_email
AS (val STRING) RETURNS STRING ->
    CASE
        WHEN CURRENT_ROLE() = 'DATA_ENGINEER_ROLE' or CURRENT_ROLE()  THEN val
        WHEN CURRENT_ROLE() = 'DATA_ANALYST_ROLE' 
            THEN REGEXP_REPLACE(val, '^(.).*@', '\\1***@')
        ELSE '***@***.com'
    END;

-- Mask phone number
-- Engineers see full phone
-- Analysts see partial (***-***-5114)
-- Viewers see fully masked
CREATE OR REPLACE MASKING POLICY ecomm_db.curated.mask_phone
AS (val STRING) RETURNS STRING ->
    CASE
        WHEN CURRENT_ROLE() = 'DATA_ENGINEER_ROLE' THEN val
        WHEN CURRENT_ROLE() = 'DATA_ANALYST_ROLE' 
            THEN CONCAT('***-***-', RIGHT(val, 4))
        ELSE '***-***-****'
    END;

-- Mask zip code
-- Engineers see full zip
-- Analysts see full zip
-- Viewers see masked
CREATE OR REPLACE MASKING POLICY ecomm_db.curated.mask_zip
AS (val STRING) RETURNS STRING ->
    CASE
        WHEN CURRENT_ROLE() IN (
            'DATA_ENGINEER_ROLE',
            'DATA_ANALYST_ROLE') THEN val
        ELSE '*****'
    END;

-- Mask customer name
-- Engineers see full name
-- Analysts see first name only
-- Viewers see initials only
CREATE OR REPLACE MASKING POLICY ecomm_db.curated.mask_name
AS (val STRING) RETURNS STRING ->
    CASE
        WHEN CURRENT_ROLE() = 'DATA_ENGINEER_ROLE' THEN val
        WHEN CURRENT_ROLE() = 'DATA_ANALYST_ROLE' 
            THEN SPLIT_PART(val, ' ', 1)
        ELSE CONCAT(LEFT(val, 1), '***')
    END;

-- =====================
-- STEP 8: APPLY MASKS
-- TO dim_customers
-- =====================

ALTER TABLE ecomm_db.curated.dim_customers
    MODIFY COLUMN email
    SET MASKING POLICY ecomm_db.curated.mask_email;

ALTER TABLE ecomm_db.curated.dim_customers
    MODIFY COLUMN phone
    SET MASKING POLICY ecomm_db.curated.mask_phone;

ALTER TABLE ecomm_db.curated.dim_customers
    MODIFY COLUMN zip
    SET MASKING POLICY ecomm_db.curated.mask_zip;

ALTER TABLE ecomm_db.curated.dim_customers
    MODIFY COLUMN full_name
    SET MASKING POLICY ecomm_db.curated.mask_name;

ALTER TABLE ecomm_db.curated.dim_customers
    MODIFY COLUMN first_name
    SET MASKING POLICY ecomm_db.curated.mask_name;



    USE ROLE ACCOUNTADMIN;

-- =====================
-- STEP 9: CREATE USERS
-- =====================

-- Data Engineer user
CREATE USER IF NOT EXISTS engineer_user
    PASSWORD = 'Engineer@123'
    DEFAULT_ROLE = DATA_ENGINEER_ROLE
    DEFAULT_WAREHOUSE = COMPUTE_WH
    DEFAULT_NAMESPACE = ecomm_db.curated
    MUST_CHANGE_PASSWORD = FALSE;

-- Data Analyst user
CREATE USER IF NOT EXISTS analyst_user
    PASSWORD = 'Analyst@123'
    DEFAULT_ROLE = DATA_ANALYST_ROLE
    DEFAULT_WAREHOUSE = COMPUTE_WH
    DEFAULT_NAMESPACE = ecomm_db.curated
    MUST_CHANGE_PASSWORD = FALSE;

-- Data Viewer user
CREATE USER IF NOT EXISTS viewer_user
    PASSWORD = 'Viewer@123'
    DEFAULT_ROLE = DATA_VIEWER_ROLE
    DEFAULT_WAREHOUSE = COMPUTE_WH
    DEFAULT_NAMESPACE = ecomm_db.curated
    MUST_CHANGE_PASSWORD = FALSE;

-- =====================
-- STEP 10: ASSIGN ROLES
-- =====================

GRANT ROLE DATA_ENGINEER_ROLE TO USER engineer_user;
GRANT ROLE DATA_ANALYST_ROLE TO USER analyst_user;
GRANT ROLE DATA_VIEWER_ROLE TO USER viewer_user;

ALTER USER <Hemanthkumar> SET DEFAULT_ROLE = <DATA_ENGINEER_ROLE>;
