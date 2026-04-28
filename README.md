# AWS Serverless ETL Pipeline — Supply Chain Analytics

A production-grade, fully serverless ETL pipeline built with **AWS Lambda**, **DynamoDB**, **S3**, and **Python**. Designed for supply chain data ingestion, transformation, and storage at scale.

---

## Architecture

```
REST API (Source)
      │
      ▼
 AWS Lambda (Extract → Transform → Load)
      │
      ├──► DynamoDB (structured, low-latency queries)
      │
      └──► S3 Data Lake (raw JSON backup, partitioned by date)
```

**CI/CD:** GitHub Actions → lint → test → deploy to Staging / Production

---

## Project Structure

```
aws-etl-supply-chain-pipeline/
├── lambda_handler.py       # Main Lambda entry point
├── extractor.py            # REST API data extraction with pagination
├── transformer.py          # Data cleaning, validation, enrichment
├── loader.py               # DynamoDB batch writes + S3 upload
├── dynamodb_schema.json    # Table design with keys and GSI
├── requirements.txt
├── tests/
│   └── test_transformer.py # Unit tests (pytest)
└── .github/
    └── workflows/
        └── deploy.yml      # CI/CD pipeline (lint → test → deploy)
```

---

## DynamoDB Design

| Key       | Pattern                                      | Purpose                              |
|-----------|----------------------------------------------|--------------------------------------|
| PK (Hash) | `SUPPLIER#<supplier_id>`                    | All orders for a supplier            |
| SK (Range)| `ORDER_DATE#<date>#PRODUCT#<product_id>`   | Date-range & product queries         |
| GSI       | `category` (hash) + `order_date` (range)    | Query all orders in a category       |

---

## Setup & Deployment

### Prerequisites
- Python 3.11+
- AWS CLI configured
- AWS account with Lambda, DynamoDB, S3 permissions

### Local Setup
```bash
git clone https://github.com/Dineshreddt/aws-etl-supply-chain-pipeline.git
cd aws-etl-supply-chain-pipeline
pip install -r requirements.txt
```

### Run Tests
```bash
pip install pytest pytest-cov
pytest tests/ -v --cov=.
```

### Create DynamoDB Table
```bash
aws dynamodb create-table --cli-input-json file://dynamodb_schema.json --region us-east-1
```

### Deploy Lambda (Manual)
```bash
pip install -r requirements.txt --target ./package
cp *.py ./package/
cd package && zip -r ../lambda.zip . && cd ..
aws lambda update-function-code --function-name supply-chain-etl-pipeline --zip-file fileb://lambda.zip
```

### Environment Variables (Lambda)
| Variable                | Description                          |
|-------------------------|--------------------------------------|
| `SUPPLY_CHAIN_API_URL`  | Base URL of the source REST API      |
| `SUPPLY_CHAIN_API_KEY`  | API key for authentication           |
| `DYNAMODB_TABLE`        | DynamoDB table name                  |
| `S3_BUCKET`             | S3 bucket for raw data archival      |
| `AWS_REGION`            | AWS region (default: us-east-1)      |

---

## CI/CD Pipeline

| Trigger               | Action                            |
|-----------------------|-----------------------------------|
| PR to `main`          | Lint + Unit Tests                 |
| Push to `staging`     | Lint → Test → Deploy to Staging   |
| Push to `main`        | Lint → Test → Deploy to Prod      |

Add secrets to GitHub repository settings:
- `AWS_ACCESS_KEY_ID`
- `AWS_SECRET_ACCESS_KEY`

---

## Tech Stack
- **Runtime:** Python 3.11
- **Compute:** AWS Lambda
- **Storage:** AWS DynamoDB (NoSQL), AWS S3
- **CI/CD:** GitHub Actions
- **Monitoring:** AWS CloudWatch
- **Testing:** pytest, pytest-cov
