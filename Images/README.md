# Images for Pyspark-DBT-Project

This folder contains diagrams and illustrations for the project README.

## Expected Images

### 1. `architecture.png`
**Description**: Medallion Architecture Diagram showing the flow from Data Sources → Bronze Layer → Silver Layer → Gold Layer

**What to include:**
- Data sources (CSV, JSON, APIs)
- Three layer boxes (Bronze, Silver, Gold)
- Data flow arrows between layers
- PySpark and dbt components

**Dimensions**: 1200x600px (landscape)

### 2. `pipeline-flow.png`
**Description**: Data Pipeline Flow diagram showing the four phases

**What to include:**
- Phase 1: INGESTION (PySpark scripts reading data)
- Phase 2: TRANSFORMATION (dbt models processing)
- Phase 3: TESTING (Quality checks)
- Phase 4: DEPLOYMENT (Production activation)
- Arrows showing progression between phases

**Dimensions**: 1200x800px (landscape)

## How to Add Images

1. Create professional diagrams using:
   - **Draw.io** (free, browser-based)
   - **Lucidchart** (premium alternative)
   - **Figma** (design tool)
   - **Miro** (collaboration whiteboard)
   - **PlantUML** (code-to-diagram)

2. Export as PNG with transparent background
3. Optimize image size (compress using tools like TinyPNG)
4. Place images in this folder
5. Update README.md with the image references

## Recommended Tools

- **Draw.io**: https://draw.io (free)
- **PlantUML**: http://plantuml.com/
- **TinyPNG**: https://tinypng.com/ (compression)

## Example PlantUML Diagram Code

### Architecture Diagram
```plantuml
@startuml
!define AWSPUML https://raw.githubusercontent.com/awslabs/aws-icons-for-plantuml/v14.0/dist
!include AWSPUML/AmazonRDS.puml
!include AWSPUML/Analytics/ApacheSpark.puml

rectangle "Data Sources" as sources #e1f5ff
rectangle "Bronze Layer\n(Raw Data)" as bronze #ffebee
rectangle "Silver Layer\n(Transformed)" as silver #fff3e0
rectangle "Gold Layer\n(Analytics)" as gold #e8f5e9

sources --> bronze : PySpark\nIngestion
bronze --> silver : dbt\nTransformation
silver --> gold : dbt\nModeling

@enduml
```

### Pipeline Flow Diagram
```plantuml
@startuml
rectangle "INGESTION PHASE" as ingest #ffcdd2 {
    (Read Raw Data)
    (Schema Detection)
    (Load to Bronze)
}

rectangle "TRANSFORMATION PHASE" as transform #fff9c4 {
    (dbt Models)
    (Data Cleaning)
    (Aggregations)
}

rectangle "TESTING PHASE" as testing #c8e6c9 {
    (Data Quality)
    (dbt Tests)
    (Validations)
}

rectangle "DEPLOYMENT PHASE" as deploy #bbdefb {
    (Generate Docs)
    (CI/CD)
    (Production)
}

ingest --> transform
transform --> testing
testing --> deploy

@enduml
```

---

**Last Updated**: March 18, 2026
