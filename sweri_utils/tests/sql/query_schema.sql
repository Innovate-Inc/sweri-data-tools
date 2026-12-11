-- A deliberately small test contract, not the production geodatabase schema.
CREATE SCHEMA query_test;

CREATE TABLE query_test.treatments
(
    objectid   integer PRIMARY KEY,
    category   text,
    status     text,
    shape      geometry(Polygon, 4326),
    total_cost numeric,
    acres      numeric,
    error      text,
    treatment_date timestamp without time zone
);

