SET datestyle = 'ISO, MDY';

CREATE TEMP TABLE mock_data_stage (
    id                    integer,
    customer_first_name   text,
    customer_last_name    text,
    customer_age          integer,
    customer_email        text,
    customer_country      text,
    customer_postal_code  text,
    customer_pet_type     text,
    customer_pet_name     text,
    customer_pet_breed    text,
    seller_first_name     text,
    seller_last_name      text,
    seller_email          text,
    seller_country        text,
    seller_postal_code    text,
    product_name          text,
    product_category      text,
    product_price         numeric(12, 2),
    product_quantity      integer,
    sale_date             date,
    sale_customer_id      integer,
    sale_seller_id        integer,
    sale_product_id       integer,
    sale_quantity         integer,
    sale_total_price      numeric(14, 2),
    store_name            text,
    store_location        text,
    store_city            text,
    store_state           text,
    store_country         text,
    store_phone           text,
    store_email           text,
    pet_category          text,
    product_weight        numeric(10, 2),
    product_color         text,
    product_size          text,
    product_brand         text,
    product_material      text,
    product_description   text,
    product_rating        numeric(3, 1),
    product_reviews       integer,
    product_release_date  date,
    product_expiry_date   date,
    supplier_name         text,
    supplier_contact      text,
    supplier_email        text,
    supplier_phone        text,
    supplier_address      text,
    supplier_city         text,
    supplier_country      text
);

CREATE TABLE mock_data (
    file_no integer NOT NULL,
    LIKE mock_data_stage,
    PRIMARY KEY (file_no, id)
);

DO $$
DECLARE
    n integer;
    path text;
BEGIN
    FOR n IN 0..9 LOOP
        path := CASE WHEN n = 0 THEN '/data/MOCK_DATA.csv'
                     ELSE format('/data/MOCK_DATA (%s).csv', n) END;
        EXECUTE format('COPY mock_data_stage FROM %L WITH (FORMAT csv, HEADER true)', path);
        INSERT INTO mock_data SELECT n, s.* FROM mock_data_stage s;
        TRUNCATE mock_data_stage;
    END LOOP;
END
$$;

DROP TABLE mock_data_stage;
