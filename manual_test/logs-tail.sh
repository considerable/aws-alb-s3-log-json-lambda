#!/bin/bash
set -euo pipefail

ENV="${ENV:-dev}"
AWS_REGION="${AWS_REGION:-${AWS_DEFAULT_REGION:-us-west-2}}"
AWS_PROFILE="${AWS_PROFILE:-default}"
FUNCTION_NAME="${FUNCTION_NAME:-${ENV}-scheduler-alb-s3-log-json-lambda}"
EVENT_FILE="${EVENT_FILE:-test-event.json}"

aws lambda invoke \
  --function-name "$FUNCTION_NAME" \
  --payload "file://$EVENT_FILE" \
  --cli-binary-format raw-in-base64-out \
  response.json \
  --region "$AWS_REGION" \
  --profile "$AWS_PROFILE"

aws logs tail "/aws/lambda/$FUNCTION_NAME" \
  --follow \
  --region "$AWS_REGION" \
  --profile "$AWS_PROFILE"
