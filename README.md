# Scheduled ALB S3 Log JSON Lambda

This project contains an AWS Lambda function that scans consolidated Application Load Balancer access logs in S3, parses gzipped log files, enriches entries with region and request metadata, and writes structured JSON events to CloudWatch Logs.

This repository uses a single shared Lambda codebase under `lambda_assets/` with environment-specific deployment configuration in `config/dev/` and `config/prod/`.

## Layout

- `lambda_assets/lambda_function.py` - shared Lambda implementation.
- `config/dev/scheduler-alb-s3-log-json-lambda.json` - dev deployment configuration placeholders.
- `config/prod/scheduler-alb-s3-log-json-lambda.json` - prod deployment configuration placeholders.
- `policies/kms-policy.json` - reusable KMS access policy template with placeholder ARNs.
- `manual_test/` - optional AWS CLI scripts for invoking and monitoring the Lambda.
- `env.example` - example local environment variables. Do not commit real credentials.

## Architecture

This solution is designed as a shared Lambda pipeline with separate deployment configuration for `dev` and `prod`.
The Lambda function runs on a schedule, reads gzipped ALB access logs from a centralized S3 bucket, parses and enriches each log line, and emits structured JSON records to CloudWatch Logs.
Duplicate processing is prevented by tracking processed S3 objects in DynamoDB, and optional notifications can be sent through SNS.

The diagram uses a smaller set of color groups for readability: source/storage nodes, compute/processing nodes, and output/notification nodes.

```mermaid
flowchart TD
    A["ALB access logs"] -->|Cross-Region replication / consolidation| B["S3 bucket"]
    B -->|Scheduled Lambda trigger| C["Lambda function"]
    C --> D["Parse + enrich ALB log entries"]
    D --> E["CloudWatch Logs JSON"]
    D --> F["DynamoDB processed file tracker"]
    D -.-> G["SNS notifications (optional)"]
    style A fill:#fff9c4,stroke:#8b6b3f,stroke-width:1px
    style B fill:#ffecb3,stroke:#8b6b3f,stroke-width:1px
    style C fill:#ffe0b2,stroke:#8b6b3f,stroke-width:1px
    style D fill:#ffd54f,stroke:#8b6b3f,stroke-width:1px
    style E fill:#c5e1a5,stroke:#659b42,stroke-width:1px
    style F fill:#b2dfdb,stroke:#388e8e,stroke-width:1px
    style G fill:#ffccbc,stroke:#8b6b3f,stroke-width:1px
```

## Required Lambda Environment Variables

- `S3_BUCKET` - S3 bucket containing consolidated ALB logs.
- `AWS_ACCOUNT_ID` - account ID used in the default ALB log prefix.
- `ALB_LOG_REGIONS` - comma-separated list of regions to scan, for example `us-west-2,us-east-1,us-east-2`.
- `ELB_REGION_MAPPING` - JSON object mapping ELB identifiers to regions.
- `PROCESSED_FILES_TABLE` - DynamoDB table used to prevent duplicate processing.

Optional variables:

- `S3_BASE_PREFIX` - overrides the default `AWSLogs/<account-id>/elasticloadbalancing/` prefix.
- `CW_LOG_GROUP_JSON` - overrides the structured JSON CloudWatch log group.
- `CW_LOG_GROUP_DEBUG` - overrides the Lambda debug log group.
- `DEBUG` - set to `1` or `true` for verbose logs.
- `AWS_DYNAMODB_ENDPOINT_URL` - DynamoDB VPC endpoint URL, if needed.
- `SNS_TOPIC_ARN` - notification topic ARN, if used by your deployment wrapper.

## Public Repo Notes

This repository has been sanitized for public publication. All example account IDs, ARNs, VPC IDs, subnet IDs, KMS key IDs, and other environment identifiers are placeholders. Replace them with your own values before deploying.
