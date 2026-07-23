# lambda_function.py - Line-by-line explanation

This document explains `lambda_assets/lambda_function.py` in detail and shows how the code components collaborate to process ALB log files in AWS Lambda.

## Architecture overview

The Lambda function has two main entry points:

- `lambda_handler`: the scheduled runner that scans S3 for new ALB logs and processes them.
- `process_s3_event`: the file-level processor that streams a gzipped `.log.gz` file from S3, parses it, and sends structured JSON to CloudWatch.

The code also includes helpers for request parsing, ALB log parsing, batching logs, and deduplication via DynamoDB.

```mermaid
flowchart TD
    subgraph Lambda
        LB[lambda_handler]
        PE[process_s3_event]
        PC[process_log_chunk]
        PL[parse_alb_log]
        PR[parse_request]
        CW[CloudWatchLogger]
        IP[is_file_processed]
        MP[mark_file_processed]
    end

    subgraph AWS
        S3[S3 bucket]
        DD[DynamoDB table]
        CWL[CloudWatch Logs]
    end

    event[Scheduled event / specificFiles event] --> LB
    LB -->|calls| IP
    LB -->|calls| PE
    PE -->|reads gzipped file| S3
    PE -->|uses| CW
    PE -->|streams log chunks| PC
    PC -->|parses each log line| PL
    PL -->|parses request| PR
    PL -->|returns structured JSON| CW
    PE -->|marks processed| MP
    MP --> DD
    IP --> DD
    CW --> CWL
```

## Header and module imports

The file begins with a multi-line docstring describing the purpose of the function and the expected inputs/outputs. It is followed by imports for:

- `gzip` and `json`: used to read compressed S3 objects and serialize JSON logs.
- `logging` and `os`: for runtime logging and environment variable access.
- `datetime`, `timezone`, `timedelta`: time handling and TTL management.
- `typing`: static type annotations.
- `urllib.parse.urlparse`: parsing HTTP request URLs.
- `boto3`: AWS SDK for S3, CloudWatch Logs, and DynamoDB.

## Logging and AWS clients

The global logger is configured with `logger = logging.getLogger()` and `logger.setLevel(logging.INFO)`.
The SDK noise is reduced by setting verbosity for `boto3`, `botocore`, and `urllib3` to `WARNING`.

Global AWS clients/resources:

- `s3_client = boto3.client('s3')`
- `logs_client = boto3.client('logs')`
- `dynamodb = boto3.resource('dynamodb', endpoint_url=...)`

The DynamoDB endpoint can optionally be overridden with `AWS_DYNAMODB_ENDPOINT_URL` for VPC endpoint use.

## Environment configuration

The code reads:

- `PROCESSED_FILES_TABLE` from `os.environ`, defaulting to `alb-log-processed-files`.
- `DEBUG` from `os.environ`, interpreted as boolean when set to `1` or `true`.
- `VERSION` is a static version string.

### ELB region mapping

`_load_elb_region_mapping()` reads `ELB_REGION_MAPPING` from environment variables and parses it as JSON. It returns a dictionary mapping ELB identifiers to AWS region names.

If the value is missing or invalid, it logs a warning and returns an empty mapping.

The result is stored in the global variable:

- `ELB_REGION_MAPPING`

## Helper functions

### `_get_csv_env(name, default)`

Splits a comma-separated environment variable into a list of trimmed strings.

Example:

- `ALB_LOG_REGIONS=us-west-2,us-east-1`
- returns `['us-west-2', 'us-east-1']`

### `RequestComponents`

A `NamedTuple` that stores parsed request details:

- `method`
- `protocol`
- `host`
- `port`
- `uri`
- `http_version`

## CloudWatchLogger class

This class encapsulates log group creation, log stream management, batching, and CloudWatch writes.

### `__init__(self, context)`

- Builds the JSON log group path from `CW_LOG_GROUP_JSON` or defaults to `/aws/lambda/{function_name}-json`.
- Builds the debug log group path from `CW_LOG_GROUP_DEBUG` or defaults to `/aws/lambda/{function_name}`.
- Generates a stream name based on current date and Lambda request ID.
- Calls `_setup_logging_infrastructure()` to create groups and streams.
- Calls `_log_environment_variables()` if `DEBUG` is enabled.

### Logging infrastructure methods

- `_create_log_group(log_group)`: creates a CloudWatch Logs group if it does not exist.
- `_create_log_stream(log_group)`: creates a log stream with the generated stream name.
- `_get_sequence_token(log_group)`: obtains the upload sequence token used by `put_log_events`.

### Serialization helper

- `_serialize_datetime(obj)`: converts datetime objects into ISO strings for JSON serialization.

### `log_entries(self, data)`

- Accepts a list of parsed ALB log dictionaries.
- Converts each entry to JSON and computes an estimated event size.
- Batches events by count and byte-size limits to stay within CloudWatch Logs constraints.
- Sends each batch with `_send_batch()`.

### `log_debug(self, message)`

- Sends a debug message to the debug log group only if `DEBUG` is enabled.

### `_send_batch(self, batch, log_group, sequence_token)`

- Attempts to send a batch to CloudWatch Logs.
- Handles `InvalidSequenceTokenException` by retrying with the expected token.
- Handles `ResourceNotFoundException` by creating the missing stream and retrying.
- Retries up to `MAX_RETRIES` before failing.

## Request parsing

### `parse_request(request_string)`

Parses a request line from the ALB log and returns a `RequestComponents` instance.

Key steps:

- Splits the request line into 3 parts: method, URL, and HTTP version.
- Ensures the URL is fully qualified by adding `https://` when needed.
- Parses the URL to extract host, port, path, and scheme.
- Normalizes port values and handles invalid port strings.
- Obfuscates sensitive authorization client paths by replacing `/v1/authorize/client/...` with `/v1/authorize/client/***`.

If parsing fails, the function logs a warning and returns `None`.

## ALB log parsing

### `parse_alb_log(log_line)`

Parses a single ALB access log line into a structured dictionary.

The function:

- Splits the line on whitespace.
- Validates that the line has at least 31 fields.
- Finds the SSL cipher index by scanning for `ECDHE-` or `TLS` values.
- Extracts the request and user-agent fields from the variable-length request section.
- Parses the timestamp from field `parts[1]`.
- Uses `ELB_REGION_MAPPING` to map the ELB identifier (`parts[2]`) to an AWS region.
- Extracts the target group ARN and tries to derive `target_group_name`.
- Extracts the load balancer name from `parts[2]`.
- Calls `parse_request(request)` to extract request components.
- Builds `x_tg_endpoint` from region, target group name, host, and URI.

### Returned fields

The returned dictionary includes:

- standard ALB fields such as `client_ip`, `target_ip`, `request_processing_time`, `elb_status_code`, etc.
- extended fields with `x_` prefixes, including:
  - `x_load_balancer_name`
  - `x_target_group_name`
  - `x_request_host`
  - `x_request_uri`
  - `x_request_endpoint`
  - `x_aws_region`
  - `x_tg_endpoint`
  - `x_lambda_function_v`

This dictionary is what gets sent to CloudWatch Logs by `CloudWatchLogger.log_entries()`.

## Chunk processing

### `process_log_chunk(chunk_data, cloudwatch_logger)`

Processes a block of log text, typically a decoded chunk from a gzipped file.

For each non-empty line:

- validates the line structure
- calls `parse_alb_log(line)` if it appears to be a full ALB log entry
- collects valid entries into `valid_logs`
- increments `invalid_count` for malformed lines

If any entries are valid, it sends them to CloudWatch through `cloudwatch_logger.log_entries(valid_logs)`.

When `DEBUG` is enabled, it logs a small sample of parsed entries and the count of skipped invalid lines.

It returns the number of valid records processed.

## Lambda entrypoint

### `lambda_handler(event, context)`

This is the main scheduled Lambda entry point.

The handler:

1. Records a start time and logs the invocation.
2. Creates a `CloudWatchLogger` using the Lambda context.
3. Reads the required environment variables:
   - `S3_BUCKET`
   - `AWS_ACCOUNT_ID` and optional `S3_BASE_PREFIX`
   - `ALB_LOG_REGIONS`
4. Validates that `S3_BUCKET` is configured.
5. Initializes counters for entries, files, chunks, file size, and per-region counts.

### SpecificFiles mode

If `event['specificFiles']` is present:

- Iterates over each provided S3 object key.
- Builds a mock S3 event record for backward compatibility.
- Skips files already present in DynamoDB using `is_file_processed()`.
- Calls `process_s3_event()` for each new file.
- Marks success with `mark_file_processed()`.
- Updates metrics and returns a summary payload.

### Region scan mode

When `specificFiles` is absent, the handler scans each configured region:

- Builds `region_prefix = f"{base_prefix}{region}/"`
- Uses `s3_client.get_paginator('list_objects_v2')` to page through objects.
- Counts files, and for each `.log.gz` file that was modified in the last 15 minutes:
  - checks deduplication with `is_file_processed()`
  - processes the file with `process_s3_event()`
  - marks it processed with `mark_file_processed()`
  - updates metrics

At the end, the handler returns a summary of total entries, files, region counts, and timing metrics.

## Deduplication helpers

### `is_file_processed(file_key)`

Checks DynamoDB for an item with the partition key `{'file_key': file_key}`.

- Returns `True` if the item exists.
- Logs the status and the item details.
- Returns `False` on exception.

### `mark_file_processed(file_key)`

Records a processed file in DynamoDB with a 7-day TTL.

- Writes `file_key`, `processed_at`, and `ttl`.
- Uses `datetime.now() + timedelta(days=7)` to calculate expiration.
- Logs success or errors.

This provides exactly-once processing for repeated Lambda runs.

## File processing logic

### `process_s3_event(event, context)`

This function is responsible for the heavy lifting when a specific S3 object is provided.

Steps:

1. Validates the incoming event structure.
2. Extracts `bucket` and `key` from the S3 record.
3. Instantiates `CloudWatchLogger`.
4. Uses `s3_client.head_object()` to calculate file size in MB.
5. Calls `s3_client.get_object()` to fetch the gzip object.
6. Chooses a chunk size dynamically based on file size.
7. Opens the gzip stream with `gzip.GzipFile(fileobj=response['Body'])`.
8. Reads data in chunks and decodes to UTF-8.
9. Buffers incomplete lines across chunk boundaries.
10. Calls `process_log_chunk()` for each complete block of lines.
11. Tracks `total_entries` and `total_chunks`.
12. Returns processing metrics.

## How the parts collaborate

- `lambda_handler()` orchestrates S3 scanning, deduplication, and file requests.
- `process_s3_event()` reads a single file and feeds its contents into `process_log_chunk()`.
- `process_log_chunk()` iterates over each line and delegates parsing to `parse_alb_log()`.
- `parse_alb_log()` analyzes a single ALB log line, enriches it, and returns a JSON-ready dictionary.
- `CloudWatchLogger` batches and sends parsed events into CloudWatch Logs.
- `is_file_processed()` and `mark_file_processed()` use DynamoDB to prevent reprocessing the same file.

## Important collaboration details

### Global config and shared state

- `ELB_REGION_MAPPING` is loaded once at import time, then reused by `parse_alb_log()`.
- `PROCESSED_FILES_TABLE` is loaded once and used by the deduplication helpers.
- `DEBUG` controls whether additional internal logs are emitted.

### Reusable S3 event wrapper

The code builds a mock S3 event record in both the scheduled scan path and the `specificFiles` path. This allows `process_s3_event()` to remain reusable for both direct event-driven invocation and for scheduled polling.

### Batching for CloudWatch Logs

`CloudWatchLogger.log_entries()` avoids sending too many events in a single request by enforcing:

- `MAX_BATCH_SIZE = 10000`
- `MAX_BATCH_BYTES = 1 MB`

This is crucial for CloudWatch Logs, where batch limits can reject oversize requests.

### Error handling

- Individual log parsing failures are skipped and counted.
- CloudWatch put failures retry on invalid sequence token and missing log stream.
- S3 file processing failures are logged at the file level so the Lambda can continue scanning other files.

## Summary of main responsibilities

- `lambda_handler`: scan S3 + orchestrate file processing
- `process_s3_event`: stream and parse one compressed log file
- `process_log_chunk`: parse each line in a text chunk
- `parse_alb_log`: convert ALB text line to JSON-ready structure
- `CloudWatchLogger`: batch and write events to CloudWatch Logs
- `is_file_processed` / `mark_file_processed`: deduplicate file processing with DynamoDB

## Notes for readers

- This file is focused on AWS Lambda serverless operation rather than a framework like Django, Flask, or FastAPI.
- The core competency is AWS event ingestion, gzipped file streaming, log parsing, JSON enrichment, and reliable delivery to CloudWatch.
- The architecture is suitable for multi-region ALB logs consolidated into a shared S3 bucket.
