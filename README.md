# Enterprise E-commerce Data Platform

**End-to-end Data Engineering project built with Databricks, PySpark, SQL and GitHub Actions.**

An enterprise-style Lakehouse platform designed to ingest, transform, validate and analyze e-commerce data, with automated orchestration and CI/CD deployment.

## Project Overview

This project implements an end-to-end data platform based on the Medallion Architecture (Bronze, Silver and Gold).

It covers the complete data lifecycle:
- Raw data ingestion.
- Data cleansing and transformation.
- Data quality controls and quarantine management.
- Business analytics and KPI generation.
- Machine learning experiments.
- Workflow orchestration.
- Automated testing and CI/CD deployment.

**Important:** All business data used in this project is synthetic. Financial indicators are illustrative and do not represent a real company.

## Power BI Dashboards

The project includes five interactive Power BI report pages:

### Executive Overview
![Executive Overview](screenshots/executive-overview.png)

### Sales Performance
![Sales Performance](screenshots/sales-performance.png)

### Customer Analytics
![Customer Analytics](screenshots/customer-analytics.png)

### Product Analytics
![Product Analytics](screenshots/product-analytics.png)

### Recommendations
![Recommendations](screenshots/recommendations.png)

## Validated Business KPIs

| KPI | Value |
|---|---:|
| Delivered Net Revenue | €20,729,362.32 |
| Delivered Gross Margin | €7,348,926.81 |
| Gross Margin Rate | 35.45% |
| Delivered Orders | 21,549 |

Power BI measures were reconciled against Databricks Gold-layer reference values.

## Architecture

```mermaid
flowchart TD
    A["Synthetic E-commerce CSV Data"] --> B["Bronze Layer"]
    B --> C["Silver Layer"]
    C --> D["Gold Layer"]
    C --> Q["Quarantine Tables"]
    D --> E["Business Analytics"]
    C --> F["Machine Learning"]
    G["Databricks Workflows"] --> B
    G --> C
    G --> D
    G --> H["Data Quality Checks"]
    I["GitHub Actions CI/CD"] --> J["Databricks Asset Bundles"]
    J --> G
```

## Technology Stack

| Category | Technologies |
|---|---|
| Cloud Data Platform | Databricks |
| Data Processing | Apache Spark, PySpark |
| Query Language | SQL |
| Architecture | Medallion Architecture |
| Data Quality | PySpark validation, quarantine tables |
| Analytics | Databricks AI/BI Dashboards |
| Machine Learning | PySpark MLlib |
| Programming | Python |
| Testing | Pytest |
| CI/CD | GitHub Actions |
| Deployment | Databricks Asset Bundles |
| Version Control | Git, GitHub |

## Data Architecture

### 1. Bronze – Raw Ingestion

Six synthetic CSV datasets are ingested into the Bronze layer:

- Customers
- Products
- Orders
- Order Items
- Inventory
- Payments

Raw records are preserved with ingestion metadata.

### 2. Silver – Data Transformation

The Silver layer applies:
- Duplicate removal.
- Missing-value handling.
- Business-rule validation.
- Data type and consistency checks.
- Invalid-record quarantine.

Separate quarantine tables preserve invalid products, order items and payments instead of silently discarding them.

### 3. Gold – Business Analytics

The Gold layer contains analytical tables and KPIs, including:

- Sales performance by order status.
- Monthly sales evolution.
- Sales by product category.
- Sales by channel.
- Customer performance.
- Product performance.

## Business Results

Illustrative KPIs calculated from the synthetic dataset:

| KPI | Result |
|---|---:|
| Delivered net revenue | €20,729,362.32 |
| Delivered gross margin | €7,348,926.81 |
| Gross margin rate | 35.45% |
| Delivered orders | 21,549 |
| Gold fact sales records | 56,300 |

These indicators demonstrate how raw transactional data can be transformed into business-ready information.

## Data Quality and Monitoring

The platform includes:
- Duplicate detection.
- Missing-value checks.
- Invalid quantity and amount detection.
- Quarantine management.
- Pipeline execution monitoring.
- Task duration and failure tracking.

Databricks system tables are used to monitor workflow execution history.

## Machine Learning Experiments

A dedicated ML component explores order cancellation and return-risk prediction.

Experiments include:
- Logistic Regression.
- Random Forest.
- Class weighting.
- Random and chronological train/test splits.
- Precision, Recall, F1-score, ROC-AUC and PR-AUC evaluation.

**Important finding:** The models showed limited predictive performance, close to random ranking. This highlights the importance of data quality, predictive signal and realistic evaluation before considering production use.

## Workflow Orchestration

The Databricks Job orchestrates four sequential tasks:

1. Bronze Ingestion
2. Silver Transformation
3. Gold Analytics
4. Data Quality Checks

The workflow is scheduled daily at 07:00 (Europe/Paris).

All four tasks have been successfully executed.

## CI/CD Automation

GitHub Actions automates the deployment process:

1. Checkout repository.
2. Set up Python.
3. Check Python syntax.
4. Execute automated Pytest tests.
5. Validate the Databricks bundle.
6. Deploy the bundle to Databricks.

Deployment is triggered by changes pushed to the `main` branch.

GitHub Secrets are used to manage Databricks authentication credentials securely.

## Repository Structure

```text
enterprise-ecommerce-data-platform/
│
├── .github/
│   └── workflows/
│       ├── ci.yml
│       ├── cd.yml
│       ├── bind-job.yml
│       ├── plan.yml
│       └── deploy.yml
│
├── notebooks/
│   ├── 01_bronze_ingestion.py
│   ├── 02_silver_transformation.py
│   ├── 03_gold_analytics.py
│   └── 04_data_quality_checks.py
│
├── data/
├── sql/
├── screenshots/
├── docs/
├── src/
│   └── data_quality.py
│
├── tests/
│   └── test_data_quality.py
│
└── databricks.yml
```

## How to Run

### Prerequisites

- A Databricks workspace.
- Databricks CLI.
- Python 3.11 or later.
- GitHub account.

### 1. Clone the repository

```bash
git clone https://github.com/lebosanoko/enterprise-ecommerce-data-platform.git

cd enterprise-ecommerce-data-platform
```

### 2. Run Python tests

```bash
pip install pytest
python -m pytest tests/ -v
```

### 3. Validate the Databricks bundle

```bash
databricks bundle validate --target dev
```

### 4. Deploy to Databricks

Configure your Databricks authentication credentials securely, then run:

```bash
databricks bundle deploy --target dev
```

## Key Engineering Practices

- Separation of raw, cleaned and analytical data.
- Explicit data quality rules.
- Quarantine instead of silent data loss.
- Sequential workflow orchestration.
- Automated Python testing.
- Version-controlled notebooks.
- Infrastructure and job configuration managed as code.
- Automated CI/CD deployment.

## Future Improvements

- Add automated integration tests for Spark transformations.
- Strengthen authentication with a dedicated service principal and OAuth.
- Improve ML predictive performance using more representative data.
- Add further monitoring and alerting capabilities.
- Extend deployment to separate development and production environments.

## Author

**Data Engineering Portfolio Project**

Technologies: Databricks | PySpark | Python | SQL | GitHub Actions | CI/CD
