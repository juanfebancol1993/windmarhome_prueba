-- Databricks notebook source
CREATE TABLE workspace.market.products (
    id INT,
    name STRING,
    description STRING,
    price FLOAT,
    category STRING,
    created_at DATE
);

CREATE TABLE workspace.market.purchases (
    id STRING,
    status STRING,               
    credit_card_type STRING,
    purchase_date DATE,
    total FLOAT
);

CREATE TABLE workspace.market.purchase_products (
    purchase_id STRING,
    product_id INT,
    quantity INT
);




-- COMMAND ----------

SELECT *
FROM workspace.market.purchase_products