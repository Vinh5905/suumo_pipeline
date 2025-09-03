
## Introduction

The dataset was collected from:

👉 [GitHub Repository](https://github.com/Vinh5905/suumo_crawl?utm_source=chatgpt.com)

The goal of this project is to **analyze the rental housing market** (rooms and apartments) in  **Yodogawa, Osaka** .

---

## Project Progress

### ✅ Bronze Layer

* Collected raw data from  **Suumo** .
* Stored unprocessed data.

### 🚧 Silver Layer (in progress)

* Cleaning data: removing duplicates, normalizing currency, area, direction, structure, floors, etc.
* Parsing address and nearest station has **not** been implemented yet.

### ⏳ Gold Layer (expected design)

Following a **Star Schema** with fact and dimension tables for analysis:

* **fact_rent** : central fact table containing rent, fees, area, floor → used for averages, totals, and distributions.
* **dim_location** : analyze market by prefecture, city, ward, nearby lines and stations.
* **dim_building** : compare rents by building type, structure, total floors, and building age.
* **dim_room** : analyze rents by room layout, direction, and area.
* **dim_time** : analyze rent trends over time (time-series).
* ⚠️ Note: since Suumo overwrites old listings, a long-term data collection process is required for meaningful time-series analysis.

---

## 🎯 Final Goal

Build a **Power BI dashboard** to provide deep insights into the rental housing market in  **Yodogawa, Osaka** .
