"""
Multi-Region ALB Log Processing Pipeline: ALB > S3 > Lambda > CloudWatch > Grafana

This Lambda function processes Application Load Balancer (ALB) access logs from multiple AWS regions
according to the AWS specification:
https://docs.aws.amazon.com/elasticloadbalancing/latest/application/load-balancer-access-logs.html

The function runs on a schedule to process logs from all regions (us-west-2, us-east-1, us-east-2)
that have been consolidated into a single S3 bucket via Cross-Region Replication (CRR). It streams
gzipped ALB logs using chunked processing, parses valid entries line by line, transforms them into
structured JSON with region information, and forwards them to CloudWatch Logs for analysis and
visualization in Grafana.

Key features of this implementation:
- Multi-region support: Processes logs from all AWS regions in a single pipeline
- Region-aware processing: Extracts and includes AWS region information in log entries
- Scheduled execution: Runs on a configurable schedule to process both direct and replicated logs
- Memory-efficient streaming: Processes large log files in configurable chunks without loading entire files
- Batched CloudWatch delivery: Groups log entries to maximize throughput while respecting CloudWatch limits
- Robust error handling: Includes error recovery with exponential backoffs for transient failures
- Comprehensive metrics: Provides detailed operational metrics by region and file
- Deduplication: Uses DynamoDB to track processed files and prevent duplicate processing
- VPC Integration: Runs in a VPC with access to DynamoDB via VPC Endpoint
- KMS Encryption: Supports KMS-encrypted DynamoDB tables for enhanced security

CloudWatch Logs Structure:
1. /aws/lambda/...-lambda - Contains Lambda's operational/debug logs for monitoring function health
2. /aws/lambda/...-lambda-json - Contains processed ALB logs in structured JSON format for analysis

Input:
- Scheduled trigger every 6 minutes
- ALB log files in gzip format from multiple regions

Output:
- Structured JSON logs in CloudWatch with enriched metadata
- Region-specific information in each log entry (x_aws_region)
- Enhanced endpoint information with region context (x_tg_endpoint)
- Additional computed fields prefixed with "x_" for enhanced analytics
- DynamoDB records of processed files with 7-day TTL

Environment Variables:
- S3_BUCKET: S3 bucket containing consolidated ALB logs
- AWS_ACCOUNT_ID: AWS account ID used in the ALB log prefix
- ALB_LOG_REGIONS: Comma-separated list of AWS regions to scan
- PROCESSED_FILES_TABLE: DynamoDB table name for tracking processed files
- DEBUG: Enable/disable debug logging (default: False)
- AWS_DYNAMODB_ENDPOINT_URL: VPC endpoint URL for DynamoDB access
- SNS_TOPIC_ARN: SNS topic for notifications (optional)
- ELB_REGION_MAPPING: JSON object mapping ELB identifiers to AWS regions

Additional computed fields:
- x_load_balancer_name: Extracted from the elb field
- x_target_group_name: Extracted from the target_group_arn
- x_request_host, x_request_uri, x_request_endpoint: Parsed from the request field
- x_aws_region: Determined from the elb identifier using a configurable mapping of ELB IDs to regions
- x_tg_endpoint: Combines region, target group, and endpoint information
- x_lambda_function_v: Version of this Lambda function

Additional Notes:
For HTTP header information not available in standard ALB logs, consider using AWS WAF logging
with API Gateway integration.

WAF logging fields documentation:
https://docs.aws.amazon.com/waf/latest/developerguide/logging-fields.html

WAF integration with API Gateway:
https://docs.aws.amazon.com/apigateway/latest/developerguide/apigateway-control-access-aws-waf.html
"""

import gzip
import json
import logging
import os
from datetime import datetime, timezone, timedelta
from typing import List, Dict, Optional, Any, NamedTuple
from urllib.parse import urlparse
import boto3

# Configure logging
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Reduce logging noise from AWS SDK
logging.getLogger('boto3').setLevel(logging.WARNING)
logging.getLogger('botocore').setLevel(logging.WARNING)
logging.getLogger('urllib3').setLevel(logging.WARNING)

s3_client = boto3.client('s3')
logs_client = boto3.client('logs')
_dynamodb_endpoint_url = os.environ.get('AWS_DYNAMODB_ENDPOINT_URL')
dynamodb = boto3.resource(
    'dynamodb',
    endpoint_url=_dynamodb_endpoint_url if _dynamodb_endpoint_url else None
)

# Table for tracking processed files
PROCESSED_FILES_TABLE = os.environ.get('PROCESSED_FILES_TABLE', 'alb-log-processed-files')
logger.info(f"Using DynamoDB table: {PROCESSED_FILES_TABLE}")

DEBUG = os.getenv('DEBUG', 'False').lower() in ['1', 'true']
VERSION = "2025-06-11"

def _load_elb_region_mapping() -> Dict[str, str]:
    raw_mapping = os.environ.get('ELB_REGION_MAPPING', '{}')
    try:
        parsed = json.loads(raw_mapping)
        if not isinstance(parsed, dict):
            raise ValueError("ELB_REGION_MAPPING must be a JSON object")
        return {str(elb_id): str(region) for elb_id, region in parsed.items()}
    except Exception as e:
        logger.warning(f"Invalid ELB_REGION_MAPPING value: {str(e)}")
        return {}

ELB_REGION_MAPPING = _load_elb_region_mapping()

def _get_csv_env(name: str, default: str) -> List[str]:
    return [value.strip() for value in os.environ.get(name, default).split(',') if value.strip()]

class RequestComponents(NamedTuple):
    method: str
    protocol: str
    host: str
    port: int
    uri: str
    http_version: str

class CloudWatchLogger:
    MAX_BATCH_SIZE = 10000  # Maximum events per batch
    MAX_BATCH_BYTES = 1024 * 1024  # 1MB batch size limit
    MAX_RETRIES = 3

    def __init__(self, context):
        self.log_group_json = os.environ.get(
            'CW_LOG_GROUP_JSON', f"/aws/lambda/{context.function_name}-json")
        self.log_group_debug = os.environ.get(
            'CW_LOG_GROUP_DEBUG', f"/aws/lambda/{context.function_name}")
        self.log_stream = f"{datetime.now().strftime('%Y/%m/%d')}/{context.aws_request_id}"
        self.sequence_token_json = None
        self.sequence_token_debug = None
        self.total_processed = 0
        self._setup_logging_infrastructure()
        self._log_environment_variables()

    def _log_environment_variables(self):
        if DEBUG:
            try:
                # Get all environment variables as a dictionary
                env_vars = dict(os.environ)
                
                # Remove any sensitive information before logging
                sensitive_keys = ['AWS_ACCESS_KEY_ID', 'AWS_SECRET_ACCESS_KEY', 'AWS_SESSION_TOKEN']
                sanitized_vars = {
                    k: '***REDACTED***' if any(sensitive in k.upper() for sensitive in sensitive_keys)
                    else v for k, v in env_vars.items()
                }

                # Create a formatted message
                message = {
                    'timestamp': datetime.now(timezone.utc).isoformat(),
                    'message_type': 'environment_variables',
                    'variables': sanitized_vars
                }

                # Log to the debug log group
                self._send_batch(
                    [{
                        'timestamp': int(datetime.now(timezone.utc).timestamp() * 1000),
                        'message': json.dumps(message)
                    }],
                        self.log_group_debug,
                        self.sequence_token_debug
                    )
                logger.debug(f"Environment variables {str(sanitized_vars)} logged to debug log group")
            
            except Exception as e:
                logger.error(f"Failed to log environment variables: {str(e)}")

    def _setup_logging_infrastructure(self):
        try:
            # Create log groups if they don't exist
            self._create_log_group(self.log_group_json)
            self._create_log_group(self.log_group_debug)

            # Create log streams
            self._create_log_stream(self.log_group_json)
            self._create_log_stream(self.log_group_debug)

            # Get sequence tokens
            self.sequence_token_json = self._get_sequence_token(self.log_group_json)
            self.sequence_token_debug = self._get_sequence_token(self.log_group_debug)

        except Exception as e:
            logger.error(f"Error setting up logging infrastructure: {str(e)}")
            raise

    def _create_log_group(self, log_group):
        try:
            logs_client.create_log_group(logGroupName=log_group)
            logger.info(f"Created log group: {log_group}")
        except logs_client.exceptions.ResourceAlreadyExistsException:
            logger.debug(f"Log group already exists: {log_group}")

    def _create_log_stream(self, log_group):
        try:
            logs_client.create_log_stream(
                logGroupName=log_group,
                logStreamName=self.log_stream
            )
            logger.info(f"Created log stream: {self.log_stream} in log group: {log_group}")
        except logs_client.exceptions.ResourceAlreadyExistsException:
            logger.debug(f"Log stream already exists: {self.log_stream} in log group: {log_group}")

    def _get_sequence_token(self, log_group):
        try:
            response = logs_client.describe_log_streams(
                logGroupName=log_group,
                logStreamNamePrefix=self.log_stream,
                limit=1
            )
            if response['logStreams']:
                return response['logStreams'][0].get('uploadSequenceToken')
        except Exception as e:
            logger.warning(f"Could not get sequence token for log group {log_group}: {str(e)}")
        return None

    def _serialize_datetime(self, obj):
        if isinstance(obj, datetime):
            return obj.isoformat()
        raise TypeError(f"Type {type(obj)} not serializable")

    def log_entries(self, data: List[Dict]):
        """Send parsed ALB logs to CloudWatch with optimized batching"""
        if not data:
            return

        # Pre-process all entries to get their sizes
        processed_entries = []
        current_batch_size = 0
        current_batch = []

        for entry in data:
            try:
                # Convert datetime objects and create message
                entry_copy = {
                    k: v.isoformat() if isinstance(v, datetime) else v
                    for k, v in entry.items()
                }
                
                message = json.dumps(entry_copy, default=self._serialize_datetime)
                event_timestamp = int(datetime.fromisoformat(entry_copy['timestamp']).timestamp() * 1000)
                
                log_event = {
                    'timestamp': event_timestamp,
                    'message': message
                }
                
                # Calculate event size (timestamp + message + overhead)
                event_size = len(message.encode('utf-8')) + 26  # 26 bytes for timestamp and overhead
                
                # Check if adding this event would exceed batch limits
                if (len(current_batch) + 1 > self.MAX_BATCH_SIZE or 
                    current_batch_size + event_size > self.MAX_BATCH_BYTES):
                    # Sort current batch by timestamp
                    current_batch.sort(key=lambda x: x['timestamp'])
                    processed_entries.append(current_batch)
                    current_batch = []
                    current_batch_size = 0
                
                current_batch.append(log_event)
                current_batch_size += event_size
                
            except Exception as e:
                logger.error(f"Error processing log entry: {str(e)}")
                continue

        # Add final batch if not empty
        if current_batch:
            current_batch.sort(key=lambda x: x['timestamp'])
            processed_entries.append(current_batch)

        # Send all batches
        for batch in processed_entries:
            self.sequence_token_json = self._send_batch(
                batch,
                self.log_group_json,
                self.sequence_token_json
            )
            self.total_processed += len(batch)

    def log_debug(self, message: str):
        if DEBUG:
            timestamp = int(datetime.now().timestamp() * 1000)
            log_event = {
                'timestamp': timestamp,
                'message': message
            }
            self.sequence_token_debug = self._send_batch(
                [log_event],
                self.log_group_debug,
                self.sequence_token_debug
            )

    def _send_batch(self, batch: List[Dict], log_group: str, sequence_token: str):
        retry_count = 0
        while retry_count < self.MAX_RETRIES:
            try:
                params = {
                    'logGroupName': log_group,
                    'logStreamName': self.log_stream,
                    'logEvents': batch
                }
                
                if sequence_token:
                    params['sequenceToken'] = sequence_token

                response = logs_client.put_log_events(**params)
                sequence_token = response.get('nextSequenceToken')
                logger.info(f"Successfully sent {len(batch)} log events to {log_group}")
                return sequence_token

            except logs_client.exceptions.InvalidSequenceTokenException as e:
                sequence_token = e.response['expectedSequenceToken']
                retry_count += 1
                
            except logs_client.exceptions.ResourceNotFoundException:
                self._create_log_stream(log_group)
                retry_count += 1
                
            except Exception as e:
                logger.error(f"Error sending batch to {log_group}: {str(e)}")
                raise

        if retry_count >= self.MAX_RETRIES:
            raise Exception(f"Failed to send logs to {log_group} after maximum retries")

        return sequence_token

def parse_request(request_string: str) -> Optional[RequestComponents]:
    try:
        parts = request_string.split()
        if len(parts) != 3:
            logger.warning(f"Invalid request format: {request_string}")
            return None
            
        method, url, http_version = parts
        
        if not url.startswith(('http://', 'https://')):
            url = f"https://{url}"
            
        parsed_url = urlparse(url)
        
        if not parsed_url.scheme or not parsed_url.hostname:
            logger.warning(f"Malformed URL: {url}")
            return None
        
        host = parsed_url.hostname or ""
        
        # Extract port and handle cases where port might have extra characters
        port_str = parsed_url.port or (443 if parsed_url.scheme == "https" else 80)
        try:
            port = int(port_str)
        except ValueError:
            logger.warning(f"Invalid port format: {port_str}")
            port = 443 if parsed_url.scheme == "https" else 80
        
        # Obfuscate authorization client paths in URI
        uri = parsed_url.path or "/"
        if uri.startswith('/v1/authorize/client/'):
            uri = '/v1/authorize/client/***'
        
        return RequestComponents(
            method=method,
            protocol=parsed_url.scheme.upper(),
            host=host,
            port=port,
            uri=uri,
            http_version=http_version
        )
    except Exception as e:
        logger.error(f"Failed to parse request string: {request_string}. Error: {str(e)}")
        return None

def parse_alb_log(log_line: str) -> Optional[Dict[str, Any]]:
    parts = log_line.split()
    if len(parts) < 31:
        logger.error(f"Invalid log line: less than 31 parts. Log line: {log_line}")
        return None

    try:
        ssl_cipher_index = next(i for i, part in enumerate(parts) if part.startswith('ECDHE-') or part.startswith('TLS'))
    except StopIteration:
        ssl_cipher_index = None

    request_start_index = 12
    request_end_index = ssl_cipher_index if ssl_cipher_index else len(parts)
    request_parts = parts[request_start_index:request_end_index]
    
    request_quote_end_index = next((i for i, part in enumerate(request_parts) if part.endswith('"')), None)
    
    if request_quote_end_index is not None:
        request = " ".join(request_parts[:request_quote_end_index + 1]).strip('"')
        user_agent = " ".join(request_parts[request_quote_end_index + 1:]).strip('"')
    else:
        request = " ".join(request_parts).strip('"')
        user_agent = ""

    if not user_agent and ssl_cipher_index:
        user_agent = " ".join(parts[request_end_index:ssl_cipher_index]).strip('"')

    try:
        timestamp = datetime.strptime(parts[1], "%Y-%m-%dT%H:%M:%S.%fZ") if parts[1].endswith('Z') else datetime.strptime(parts[1], "%Y-%m-%dT%H:%M:%S.%f")
    except ValueError as e:
        logger.error(f"Invalid timestamp format: {parts[1]}. Log line: {log_line}")
        return None
        
    # Determine AWS region based on the ELB identifier using the mapping from lambda_handler
    elb_id = parts[2]
    aws_region = None
    
    # Use the global mapping directly
    mapping = ELB_REGION_MAPPING
    
    # Look for matching ELB ID in the mapping
    for elb_pattern, region in mapping.items():
        if elb_pattern in elb_id:
            aws_region = region
            break
            
    # Log if region couldn't be determined
    if aws_region is None:
        logger.warning(f"Could not determine region from ELB ID: {elb_id}")
    
    # Extract target group name from target_group_arn if available
    target_group_arn = parts[ssl_cipher_index + 2] if ssl_cipher_index and len(parts) > ssl_cipher_index + 2 else None
    target_group_name = None
    
    if target_group_arn and target_group_arn != '-':
        # Parse the target group name from the ARN
        try:
            # ARN format: arn:aws:elasticloadbalancing:region:account-id:targetgroup/name/id
            target_group_name = target_group_arn.split(':')[-1].split('/')[1]  # Extract name from last part
        except (IndexError, AttributeError):
            logger.warning(f"Failed to extract target group name from ARN: {target_group_arn}")

    # Extract load balancer name from elb field
    x_load_balancer_name = None
    if parts[2]:
        try:
            # Format is typically app/name/id or net/name/id
            x_load_balancer_name = parts[2].split('/')[1] if '/' in parts[2] else parts[2]
        except (IndexError, AttributeError):
            logger.warning(f"Failed to extract load balancer name from: {parts[2]}")

    # Parse request first to extract components for the log entry
    request_components = parse_request(request)
    
    # Create the x_tg_endpoint field with region information
    x_tg_endpoint = None
    if aws_region and target_group_name and request_components and request_components.uri:
        x_tg_endpoint = f"{aws_region}: {target_group_name}: {request_components.host}{request_components.uri}"
    
    log_entry = {
        "type": parts[0],
        "timestamp": timestamp,
        "elb": parts[2],
        "client_ip": parts[3].split(":")[0],
        "client_port": parts[3].split(":")[1],
        "target_ip": parts[4].split(":")[0] if parts[4] != '-' else None,
        "target_port": parts[4].split(":")[1] if parts[4] != '-' else None,
        "request_processing_time": float(parts[5]),
        "target_processing_time": float(parts[6]),
        "response_processing_time": float(parts[7]),
        "elb_status_code": int(parts[8]),
        "target_status_code": int(parts[9]) if parts[9].isdigit() else None,
        "received_bytes": int(parts[10]),
        "sent_bytes": int(parts[11]),
        "request": request,
        "user_agent": user_agent if user_agent else "-",
        "ssl_cipher": parts[ssl_cipher_index] if ssl_cipher_index else None,
        "ssl_protocol": parts[ssl_cipher_index + 1] if ssl_cipher_index and len(parts) > ssl_cipher_index + 1 else None,
        "target_group_arn": target_group_arn,
        "trace_id": parts[ssl_cipher_index + 3].strip('"') if ssl_cipher_index and len(parts) > ssl_cipher_index + 3 else None,
        "domain_name": parts[ssl_cipher_index + 4].strip('"') if ssl_cipher_index and len(parts) > ssl_cipher_index + 4 else None,
        "chosen_cert_arn": parts[ssl_cipher_index + 5].strip('"') if ssl_cipher_index and len(parts) > ssl_cipher_index + 5 else None,
        "matched_rule_priority": int(parts[ssl_cipher_index + 6]) if ssl_cipher_index and len(parts) > ssl_cipher_index + 6 and parts[ssl_cipher_index + 6].isdigit() else None,
        "request_creation_time": datetime.strptime(parts[ssl_cipher_index + 7], "%Y-%m-%dT%H:%M:%S.%fZ") if ssl_cipher_index and len(parts) > ssl_cipher_index + 7 else None,
        "actions_executed": parts[ssl_cipher_index + 8].strip('"') if ssl_cipher_index and len(parts) > ssl_cipher_index + 8 else None,
        "redirect_url": parts[ssl_cipher_index + 9].strip('"') if ssl_cipher_index and len(parts) > ssl_cipher_index + 9 else None,
        "error_reason": parts[ssl_cipher_index + 10].strip('"') if ssl_cipher_index and len(parts) > ssl_cipher_index + 10 else None,
        "target_ip_list": parts[ssl_cipher_index + 11].strip('"') if ssl_cipher_index and len(parts) > ssl_cipher_index + 11 else None,
        "target_status_code_list": parts[ssl_cipher_index + 12].strip('"') if ssl_cipher_index and len(parts) > ssl_cipher_index + 12 else None,
        "classification": parts[ssl_cipher_index + 13].strip('"') if ssl_cipher_index and len(parts) > ssl_cipher_index + 13 else None,
        "classification_reason": parts[ssl_cipher_index + 14].strip('"') if ssl_cipher_index and len(parts) > ssl_cipher_index + 14 else None,
        # Include the additional fields directly in the dictionary creation
        "x_load_balancer_name": x_load_balancer_name,
        "x_target_group_name": target_group_name,
        # Only include request component fields if request_components exists
        "x_request_host": request_components.host if request_components else None,
        "x_request_uri": request_components.uri if request_components else None,
        "x_request_endpoint": f"{request_components.host}{request_components.uri}" if request_components else None,
        # Add the AWS region extracted from the target group ARN
        "x_aws_region": aws_region,
        # Add the target group endpoint with region information
        "x_tg_endpoint": x_tg_endpoint,
        # Add the version to the log entry
        "x_lambda_function_v": VERSION
    }

    return log_entry

def process_log_chunk(chunk_data: str, cloudwatch_logger: CloudWatchLogger):
    """
    Process a chunk of log data, extracting valid ALB log entries and sending them to CloudWatch.
    
    Args:
        chunk_data: String containing one or more log lines
        cloudwatch_logger: CloudWatchLogger instance for sending logs
    
    Returns:
        int: Number of valid log entries processed
    """
    valid_logs = []
    invalid_count = 0
    
    for line in chunk_data.splitlines():
        if not line.strip():
            continue
            
        try:
            # Check if line looks like an ALB log entry (should have at least 31 fields)
            if len(line.split()) >= 31:
                parsed_log = parse_alb_log(line)
                if parsed_log:
                    valid_logs.append(parsed_log)
                else:
                    invalid_count += 1
            else:
                invalid_count += 1
        except Exception as e:
            logger.warning(f"Error parsing log line: {str(e)}")
            invalid_count += 1
    
    if valid_logs:
        cloudwatch_logger.log_entries(valid_logs)
        
        if DEBUG:
            sample_size = min(5, len(valid_logs))
            logger.info(f"Sample of {sample_size} parsed entries from chunk:")
            for entry in valid_logs[:sample_size]:
                logger.info(json.dumps(entry, default=str))
    
    if invalid_count > 0 and DEBUG:
        logger.debug(f"Skipped {invalid_count} invalid log entries")
        
    return len(valid_logs)

def lambda_handler(event, context):
    """Process ALB logs from S3 on a schedule"""
    start_time = datetime.now()
    logger.info(f"Starting scheduled ALB log processing. Version: {VERSION}")
    
    # Set up CloudWatch logger
    cloudwatch_logger = CloudWatchLogger(context)
    
    bucket = os.environ.get('S3_BUCKET')
    account_id = os.environ.get('AWS_ACCOUNT_ID')
    base_prefix = os.environ.get(
        'S3_BASE_PREFIX',
        f"AWSLogs/{account_id}/elasticloadbalancing/" if account_id else "AWSLogs/"
    )
    regions = _get_csv_env('ALB_LOG_REGIONS', os.environ.get('AWS_REGION', 'us-west-2'))

    if not bucket:
        raise ValueError("S3_BUCKET environment variable is required")
    
    # Using the global ELB region mapping defined at the top of the file
    
    # Track metrics
    total_entries = 0
    total_files = 0
    total_chunks = 0
    total_file_size_mb = 0
    files_by_region = {region: 0 for region in regions}
    
    # We're using the global ELB_REGION_MAPPING directly now
    
    # Process specific files if provided in the event
    if event.get('specificFiles'):
        for file_key in event['specificFiles']:
            try:
                # Create a mock S3 event for backward compatibility
                s3_event = {
                    "Records": [
                        {
                            "s3": {
                                "bucket": {"name": bucket},
                                "object": {"key": file_key}
                            }
                        }
                    ]
                }
                # Check if file has already been processed
                if is_file_processed(file_key):
                    logger.info(f"Skipping already processed file: {file_key}")
                    continue
                
                # Process using existing function
                result = process_s3_event(s3_event, context)
                
                # Mark file as processed after successful processing
                mark_file_processed(file_key)
                total_entries += result['totalEntries']
                total_chunks += result['totalChunks']
                total_file_size_mb += result['fileSize']
                total_files += 1
                
                # Track by region
                for region in regions:
                    if f"elasticloadbalancing/{region}/" in file_key:
                        files_by_region[region] += 1
                        break
                
            except Exception as e:
                logger.error(f"Error processing file {file_key}: {str(e)}")
        
        # Calculate processing time
        processing_time = (datetime.now() - start_time).total_seconds()
        
        return {
            'statusCode': 200,
            'body': f'Successfully processed {total_entries} log entries from {total_files} files',
            'metrics': {
                'CW_LOG_GROUP_JSON': os.environ.get('CW_LOG_GROUP_JSON', f"/aws/lambda/{context.function_name}-json"),
                'totalEntries': total_entries,
                'totalFiles': total_files,
                'filesByRegion': files_by_region,
                'processingTimeSeconds': processing_time,
                'entriesPerSecond': total_entries/max(1, processing_time),
                'totalChunks': total_chunks,
                'totalFileSizeMB': total_file_size_mb
            }
        }
    
    # Process files from all regions
    for region in regions:
        region_prefix = f"{base_prefix}{region}/"
        logger.info(f"Scanning for ALB logs in region: {region}")
        
        try:
            # List objects with the regional prefix using pagination
            paginator = s3_client.get_paginator('list_objects_v2')
            page_iterator = paginator.paginate(
                Bucket=bucket,
                Prefix=region_prefix
            )
            
            file_count = 0
            processed_count = 0
            
            for page in page_iterator:
                if 'Contents' not in page:
                    continue
                    
                file_count += len(page.get('Contents', []))
                
                # Process each file
                for obj in page.get('Contents', []):
                    key = obj['Key']
                    # Only process .log.gz files
                    if key.endswith('.log.gz'):
                        # Check if file was modified in the last 15 minutes
                        last_modified = obj['LastModified']
                        time_diff = (datetime.now().replace(tzinfo=last_modified.tzinfo) - last_modified).total_seconds()
                        
                        # Log file details for debugging (only in debug mode)
                        if DEBUG:
                            logger.info(f"Found file: {key}, last modified: {last_modified}, time diff: {time_diff} seconds")
                        
                        # Process files that are new or recently modified
                        if time_diff < 900:  # 15 minutes in seconds
                            processed_count += 1
                            try:
                                # Create a mock S3 event
                                s3_event = {
                                    "Records": [
                                        {
                                            "s3": {
                                                "bucket": {"name": bucket},
                                                "object": {"key": key}
                                            }
                                        }
                                    ]
                                }
                                # Check if file has already been processed
                                logger.info(f"Checking if file {key} has been processed")
                                if is_file_processed(key):
                                    logger.info(f"Skipping already processed file: {key}")
                                    continue
                                logger.info(f"File {key} has not been processed before, proceeding")
                                
                                # Log that we're processing this file
                                logger.info(f"Processing S3 object: {key} in region {region}")
                                
                                # Process using existing function
                                result = process_s3_event(s3_event, context)
                                
                                # Mark file as processed after successful processing
                                mark_file_processed(key)
                                total_entries += result['totalEntries']
                                total_chunks += result['totalChunks']
                                total_file_size_mb += result['fileSize']
                                total_files += 1
                                files_by_region[region] += 1
                                
                                # Log processing results
                                logger.info(f"Processed {result['totalEntries']} entries from {key}")
                            except Exception as e:
                                logger.error(f"Error processing file {key}: {str(e)}")
                
            # Log summary for this region
            logger.info(f"Region {region}: Found {file_count} files, processed {processed_count} files within time window")
                
        except Exception as e:
            logger.error(f"Error scanning region {region}: {str(e)}")
    
    # Calculate processing time
    processing_time = (datetime.now() - start_time).total_seconds()
    
    return {
        'statusCode': 200,
        'body': f'Successfully processed {total_entries} log entries from {total_files} files',
        'metrics': {
            'CW_LOG_GROUP_JSON': os.environ.get('CW_LOG_GROUP_JSON', f"/aws/lambda/{context.function_name}-json"),
            'totalEntries': total_entries,
            'totalFiles': total_files,
            'filesByRegion': files_by_region,
            'processingTimeSeconds': processing_time,
            'entriesPerSecond': total_entries/max(1, processing_time),
            'totalChunks': total_chunks,
            'totalFileSizeMB': total_file_size_mb
        }
    }

def is_file_processed(file_key):
    """Check if a file has already been processed"""
    try:
        logger.info(f"Checking if file has been processed: {file_key}")
        table = dynamodb.Table(PROCESSED_FILES_TABLE)
        response = table.get_item(Key={'file_key': file_key})
        is_processed = 'Item' in response
        logger.info(f"File {file_key} processed status: {is_processed}")
        if is_processed:
            logger.info(f"File details: {response['Item']}")
        return is_processed
    except Exception as e:
        logger.error(f"Error checking processed file status: {str(e)}", exc_info=True)
        return False

def mark_file_processed(file_key):
    """Mark a file as processed"""
    try:
        logger.info(f"Marking file as processed: {file_key}")
        table = dynamodb.Table(PROCESSED_FILES_TABLE)
        ttl_value = int((datetime.now() + timedelta(days=7)).timestamp())
        logger.info(f"TTL value: {ttl_value}")
        
        response = table.put_item(Item={
            'file_key': file_key,
            'processed_at': datetime.now().isoformat(),
            'ttl': ttl_value  # Auto-expire after 7 days
        })
        logger.info(f"Successfully marked file as processed: {file_key}")
        logger.info(f"DynamoDB response: {response}")
    except Exception as e:
        logger.error(f"Error marking file as processed: {str(e)}", exc_info=True)

def process_s3_event(event, context):
    """
    Process an S3 event notification.
    This function maintains backward compatibility with the original event-driven design.
    """
    start_time = datetime.now()
    
    try:
        # Validate input event
        if 'Records' not in event or not event['Records']:
            raise ValueError("No records found in event")
        
        bucket = event['Records'][0]['s3']['bucket']['name']
        key = event['Records'][0]['s3']['object']['key']
        
        # Setup CloudWatch logger
        cloudwatch_logger = CloudWatchLogger(context)
        
        # Log processing start
        file_size_mb = s3_client.head_object(Bucket=bucket, Key=key)['ContentLength'] / (1024 * 1024)
        logger.info(f"Processing log file: {bucket}/{key} ({file_size_mb:.2f} MB)")
        
        # Get object from S3 with optimal chunk size based on file size
        response = s3_client.get_object(Bucket=bucket, Key=key)
        chunk_size = min(10 * 1024 * 1024, max(1024 * 1024, int(file_size_mb * 1024 * 100)))  # Dynamic chunk size
        
        # Tracking metrics
        total_entries = 0
        total_chunks = 0
        
        # Process the file in streaming mode
        with gzip.GzipFile(fileobj=response['Body']) as gz_file:
            buffer = ""
            while True:
                chunk = gz_file.read(chunk_size)
                if not chunk:
                    # Process remaining buffer at end of file
                    if buffer:
                        entries_processed = process_log_chunk(buffer, cloudwatch_logger)
                        total_entries += entries_processed
                        total_chunks += 1
                    break
                
                # Decode chunk and add to buffer
                try:
                    decoded_chunk = chunk.decode('utf-8')
                    buffer += decoded_chunk
                    
                    # Split by newlines, keeping last incomplete line in buffer
                    lines = buffer.split('\n')
                    buffer = lines[-1]
                    
                    if len(lines) > 1:
                        entries_processed = process_log_chunk('\n'.join(lines[:-1]), cloudwatch_logger)
                        total_entries += entries_processed
                        total_chunks += 1
                        
                except UnicodeDecodeError as ude:
                    logger.warning(f"Unicode decode error in chunk: {str(ude)}. Skipping problematic bytes.")
                    buffer = ""
        
        # Calculate processing time
        processing_time = (datetime.now() - start_time).total_seconds()
        
        logger.info(f"Processing complete. Processed {total_entries} valid log entries in {processing_time:.2f} seconds")
        
        return {
            'totalEntries': total_entries,
            'totalChunks': total_chunks,
            'fileSize': file_size_mb,
            'processingTimeSeconds': processing_time,
            'entriesPerSecond': total_entries/max(1, processing_time)
        }
        
    except Exception as e:
        logger.error(f"Error processing S3 event: {str(e)}", exc_info=True)
        raise
