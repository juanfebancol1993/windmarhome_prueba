# Proyecto ETL – Integración de API REST a Data Warehouse en Databricks

Por: Juan Felipe Bañol Colorado

## Descripción del Proyecto

Este proyecto implementa pipelines ETL (Extract, Transform, Load) para consumir información de **productos** y **compras** desde una **API REST externa**, transformarla con **Apache Spark** en **Databricks** y cargarla en un **Data Warehouse basado en Delta Tables**.

El objetivo es centralizar información clave de un e-commerce para análisis posteriores, creando tres tablas relacionales:

1. `products`
2. `purchases`
3. `purchase_products`

El proceso ETL fue desarrollado completamente dentro de Databricks utilizando **Python (PySpark)**, **Delta Lake** y **SQL**.

---

## Arquitectura del Flujo ETL


_(Se incluye un diagrama explicativo como anexo en el repositorio.)_

---

## Extracción

- Se consumen los endpoints `/products` y `/purchases` mediante `requests`.
- La autenticación se realiza mediante una **API Key** suministrada previamente.

---

## Transformación

1. Normalización de fechas.  
2. Limpieza de campos.  
3. Cálculo de totales por compra con descuentos.  
4. Explosión de arrays para obtener productos individuales.  
5. Cálculo de cantidades (`quantity`) por producto en cada compra.  

---

## Carga

Los datos finales se almacenan como **tablas Delta** en:

- `workspace.market.products`
- `workspace.market.purchases`
- `workspace.market.purchase_products`

---

## Stack Tecnológico Usado

- Databricks  
- Apache Spark / PySpark  
- Delta Lake  
- SQL (Databricks SQL)  
- Python  

---

## Requests

Los datos finales pueden visualizarse y compartirse usando Azure Storage.

---

## Scripts SQL – Creación de Tablas

```sql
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


