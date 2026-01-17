# Finance Analytics Lakehouse Framework

End-to-end financial data lakehouse for spend analytics, supplier performance, and executive reporting using Apache Spark, Airflow, MinIO, Trino, and Superset.

## Quick Start

```bash
# 1. Start all services
docker-compose up -d

# 2. Generate finance sample data (Transactions, Suppliers, Budgets)
python data/sample/finance_generator.py

# 3. Upload to MinIO
pip install minio pandas
python scripts/upload_to_minio.py

# 4. Trigger pipeline via Airflow
```

### Services Status
| Service | Status | URL | Credentials |
|---------|--------|-----|-------------|
| **Airflow** | ✅ Running | http://localhost:8082 | admin/admin |
| **Superset** | ✅ Running | http://localhost:8088 | admin/admin |
| **Spark Master** | ✅ Running | http://localhost:8080 | - |
| **MinIO** | ✅ Healthy | http://localhost:9001 | admin/minio123 |
| **Trino** | ✅ Healthy | http://localhost:8083 | - |

## Finance Analytics Mode

This framework is configured for financial analytics use cases such as:
- **Spend & Supplier Analysis**: Tracking vendor performance and spend concentration.
- **KPI Reporting**: Automated calculation of monthly run rates and variance.
- **Budget vs Actual**: Executive dashboards for financial governance.
- **Regulatory Reporting**: Audit-ready data lineage from raw transaction to report.

**Example Pipeline:**
`transactions` → `clean & validate` → `aggregate by cost center` → `Monthly Spend KPIs` → `Executive Dashboard`

## Governance & Controls

- **Schema Enforcement**: Strict typing for financial amounts (Decimal vs Float).
- **Data Quality Gates**: Automated checks for missing cost centers or invalid supplier IDs.
- **Audit Trails**: lineage tracking for every financial metric.
- **Reproducibility**: Parameterized pipelines for reliable month-end closing.

## Tech Stack

- **Storage**: MinIO (S3-compatible)
- **Compute**: Apache Spark 3.4.0
- **Format**: Delta Lake 2.4.0 (ACID transactions for financial integrity)
- **Orchestration**: Apache Airflow 2.8
- **Query**: Trino
- **Visualization**: Apache Superset

**Gold Layer**: Executive Financial Dashboards & KPIs

