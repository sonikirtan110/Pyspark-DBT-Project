# Pyspark-DBT-Project

A comprehensive data transformation and analytics project combining **PySpark** for distributed data processing with **dbt (data build tool)** for data transformation workflows.

---

## 📋 Project Overview

This project demonstrates a modern **medallion architecture** with three data layers:
- **Bronze**: Raw ingestion layer (source data)
- **Silver**: Cleaned and transformed data
- **Gold**: Business-ready analytics layer

```
┌─────────────────────────────────────────────────────────────┐
│         PYSPARK-DBT-PROJECT ARCHITECTURE                    │
└─────────────────────────────────────────────────────────────┘

                    ┌──────────────────┐
                    │  Data Sources    │
                    │  (CSV, JSON...)  │
                    └────────┬─────────┘
                             │
                    ┌────────▼─────────┐
                    │  BRONZE LAYER    │
                    │  (Raw Ingestion) │
                    │                  │
                    │ PySpark Scripts: │
                    │ bronze_ingestion │
                    └────────┬─────────┘
                             │
                    ┌────────▼─────────┐
                    │  SILVER LAYER    │
                    │  (Transformed)   │
                    │                  │
                    │ dbt Models:      │
                    │ - Cleaned data   │
                    │ - Aggregations   │
                    │ - Joins          │
                    └────────┬─────────┘
                             │
                    ┌────────▼─────────┐
                    │  GOLD LAYER      │
                    │  (Analytics)     │
                    │                  │
                    │ dbt Models:      │
                    │ - KPIs           │
                    │ - Dashboards     │
                    │ - Reports        │
                    └──────────────────┘
```

---

## 📁 Project Structure

```
pyspark-dbt-project/
│
├── Databricks/                      # PySpark ETL Scripts
│   ├── bronze_ingestion.py         # Raw data ingestion
│   ├── silver_transformation.py    # Data transformation logic
│   └── utils/
│       └── custom_utils.py         # Helper functions
│
├── models/                          # dbt Models
│   ├── source/                     # Source definitions
│   │   └── sources.yml
│   ├── silver/                     # Silver layer transformations
│   │   └── trips.sql
│   └── gold/                       # Gold layer analytics
│
├── macros/                          # Custom Jinja Macros
│   └── generate_schema_name.sql
│
├── tests/                           # dbt Tests
│   └── (test files here)
│
├── seeds/                           # Seed Data (CSV files)
│   └── (seed data here)
│
├── snapshots/                       # Historical Snapshots
│   ├── SCDs.yml
│   └── fact.yml
│
├── dbt_project.yml                  # dbt Configuration
├── packages.yml                     # dbt Package Dependencies
└── README.md                        # This file
```

---

## 🚀 Getting Started

### Prerequisites

- **Python** 3.8+
- **dbt-core** 1.5+
- **PySpark** 3.2+
- **Databricks** account (optional, for cloud execution)
- **Git**

### Installation

1. **Clone the repository**
   ```bash
   git clone git@github-personal:sonikirtan110/Pyspark-DBT-Project.git
   cd Pyspark-DBT-Project
   ```

2. **Create a virtual environment**
   ```bash
   python -m venv venv
   source venv/bin/activate  # On Windows: venv\Scripts\activate
   ```

3. **Install dependencies**
   ```bash
   pip install dbt-spark pyspark pandas
   dbt deps
   ```

4. **Configure dbt profiles**
   - Create `~/.dbt/profiles.yml` with your database connection
   - Update `dbt_project.yml` with your project settings

---

## 📊 Data Pipeline Flow

```
┌──────────────────────────────────────────────────────────────┐
│                    DATA PIPELINE FLOW                        │
└──────────────────────────────────────────────────────────────┘

1. INGESTION PHASE
   ├─ Read raw data from sources
   ├─ PySpark: bronze_ingestion.py
   └─ Load → Bronze Layer (Data Lake)

2. TRANSFORMATION PHASE
   ├─ dbt run (execute models)
   ├─ Silver: Clean, validate, aggregate
   ├─ Gold: Business logic, KPIs
   └─ Output → Analytics Tables

3. TESTING PHASE
   ├─ dbt test
   ├─ Data quality checks
   ├─ Integrity validations
   └─ Report results

4. DEPLOYMENT PHASE
   ├─ dbt docs generate
   ├─ CI/CD pipeline
   └─ Production activation
```

---

## 🛠️ Key Components

### PySpark Scripts (Databricks/)

#### `bronze_ingestion.py`
- Reads raw data from various sources
- Performs initial validation
- Loads data into Bronze layer
- Handles schema detection and error handling

#### `silver_transformation.py`
- Applies business logic transformations
- Data cleaning and deduplication
- Joins and aggregations
- Intermediate data processing

#### `utils/custom_utils.py`
- Reusable utility functions
- Data validation helpers
- Logging and monitoring utilities

### dbt Models

#### Source Models (`models/source/`)
- Define raw data source locations
- Document source system details
- Establish data lineage

#### Silver Models (`models/silver/`)
- Cleaned and normalized data
- Business rule transformations
- Dimension and fact tables preparation

#### Gold Models (`models/gold/`)
- Analytics-ready datasets
- KPI calculations
- Dashboard data aggregations

---

## 📝 Usage Examples

### Running PySpark Scripts

```bash
# Execute bronze ingestion
python Databricks/bronze_ingestion.py

# Execute silver transformations
python Databricks/silver_transformation.py
```

### Running dbt Commands

```bash
# Execute all models
dbt run

# Execute with selection
dbt run --select model_name

# Execute specific path
dbt run --select path:models/silver

# Test data quality
dbt test

# Generate documentation
dbt docs generate
dbt docs serve

# Debug queries
dbt debug
dbt parse
```

---

## 🧪 Testing & Quality

dbt includes automated testing for:
- **Uniqueness**: Ensures no duplicates
- **Not Null**: Validates required fields
- **Referential Integrity**: Foreign key relationships
- **Custom Tests**: Business logic validation

```bash
# Run all tests
dbt test

# Run tests for specific model
dbt test --select model_name
```

---

## 📈 Snapshots & Versioning

Capture historical changes using Slowly Changing Dimensions (SCD):

```bash
dbt snapshot
```

Located in `snapshots/` directory:
- `SCDs.yml` - SCD type 2 configurations
- `fact.yml` - Fact table snapshot definitions

---

## 📦 Dependencies

Package management via `packages.yml`:

```yaml
packages:
  - package: dbt-labs/dbt_utils
    version: 0.9.2
```

Install packages:
```bash
dbt deps
```

---

## 🔄 CI/CD Integration

This project supports integration with:
- **GitHub Actions** - Automated testing and deployment
- **Databricks Workflows** - Orchestration
- **Apache Airflow** - Workflow management

---

## 📚 Documentation

Generate and view interactive dbt documentation:

```bash
dbt docs generate
dbt docs serve  # Opens docs at http://localhost:8000
```

Includes:
- Data lineage graphs
- Column-level documentation
- Test coverage reports
- Model dependencies

---

## 🤝 Contributing

1. **Create a feature branch**
   ```bash
   git checkout -b feature/your-feature
   ```

2. **Make changes and test**
   ```bash
   dbt run
   dbt test
   ```

3. **Commit with clear messages**
   ```bash
   git commit -m "feat: add new transformation model"
   ```

4. **Push and create a Pull Request**
   ```bash
   git push origin feature/your-feature
   ```

---

## 📋 Commit Message Convention

Follow conventional commits:
- `feat:` for new features
- `fix:` for bug fixes
- `docs:` for documentation
- `test:` for test additions
- `refactor:` for code refactoring

Example:
```
feat: add customer aggregation model in gold layer
docs: update silver layer documentation
```

---

## 🔐 Environment Variables

Create a `.env` file for sensitive data:

```env
DB_HOST=your_host
DB_USER=your_user
DB_PASSWORD=your_password
SCHEMA_NAME=your_schema
```

> **Note**: Add `.env` to `.gitignore`

---

## 📞 Support & Resources

- **dbt Documentation**: https://docs.getdbt.com/
- **PySpark Docs**: https://spark.apache.org/docs/
- **Databricks Guide**: https://docs.databricks.com/
- **dbt Community**: https://discourse.getdbt.com/

---

## 📄 License

This project is licensed under the MIT License - see LICENSE file for details.

---

## 👤 Author

**Kirtan Soni**
- GitHub: [@sonikirtan110](https://github.com/sonikirtan110)
- Repository: [Pyspark-DBT-Project](https://github.com/sonikirtan110/Pyspark-DBT-Project)

---

## 📅 Changelog

### v1.0.0 (March 18, 2026)
- Initial project setup
- Medallion architecture foundation
- Bronze, Silver, Gold layer structure
- PySpark ingestion scripts
- dbt model templates
