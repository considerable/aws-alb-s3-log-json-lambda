#!/bin/bash
set -euo pipefail

ENV="${ENV:-dev}"
AWS_REGION="${AWS_REGION:-${AWS_DEFAULT_REGION:-us-west-2}}"
AWS_PROFILE="${AWS_PROFILE:-default}"
FUNCTION_NAME="${FUNCTION_NAME:-${ENV}-scheduler-alb-s3-log-json-lambda}"
LOG_GROUP="${LOG_GROUP:-/aws/lambda/${FUNCTION_NAME}-json}"
QUERY="${QUERY:-fields @timestamp, @message | sort @timestamp desc | limit 100}"
OUTPUT_FILE="${OUTPUT_FILE:-query_results.json}"

QUERY_ID=$(aws logs start-query \
  --log-group-name "$LOG_GROUP" \
  --start-time "$(date -u -v-24H +%s)" \
  --end-time "$(date -u +%s)" \
  --query-string "$QUERY" \
  --region "$AWS_REGION" \
  --profile "$AWS_PROFILE" \
  --output text)

STATUS="Running"
while [ "$STATUS" = "Running" ] || [ "$STATUS" = "Scheduled" ]; do
  RESULT=$(aws logs get-query-results \
    --query-id "$QUERY_ID" \
    --region "$AWS_REGION" \
    --profile "$AWS_PROFILE")

  STATUS=$(echo "$RESULT" | jq -r '.status')

  if [ "$STATUS" = "Running" ] || [ "$STATUS" = "Scheduled" ]; then
    sleep 2
  fi
done

echo "$RESULT" > "$OUTPUT_FILE"
echo "$RESULT" | jq '.results[]'
