#!/bin/bash
set -euo pipefail

ENV="${ENV:-dev}"
AWS_REGION="${AWS_REGION:-${AWS_DEFAULT_REGION:-us-west-2}}"
AWS_PROFILE="${AWS_PROFILE:-default}"
FUNCTION_NAME="${FUNCTION_NAME:-${ENV}-scheduler-alb-s3-log-json-lambda}"
RULE_NAME="${RULE_NAME:-${FUNCTION_NAME}-rule}"
SCHEDULE_EXPRESSION="${SCHEDULE_EXPRESSION:-rate(6 minutes)}"

LAMBDA_ARN=$(aws lambda get-function \
  --function-name "$FUNCTION_NAME" \
  --query 'Configuration.FunctionArn' \
  --output text \
  --region "$AWS_REGION" \
  --profile "$AWS_PROFILE")

if [ -z "$LAMBDA_ARN" ] || [ "$LAMBDA_ARN" = "None" ]; then
  echo "Error: Lambda function $FUNCTION_NAME not found"
  exit 1
fi

echo "Lambda ARN: $LAMBDA_ARN"

aws events put-rule \
  --name "$RULE_NAME" \
  --schedule-expression "$SCHEDULE_EXPRESSION" \
  --state ENABLED \
  --description "Scheduled trigger for ALB log processing Lambda" \
  --region "$AWS_REGION" \
  --profile "$AWS_PROFILE"

aws events put-targets \
  --rule "$RULE_NAME" \
  --targets "Id"="1","Arn"="$LAMBDA_ARN" \
  --region "$AWS_REGION" \
  --profile "$AWS_PROFILE"

RULE_ARN=$(aws events describe-rule \
  --name "$RULE_NAME" \
  --query 'Arn' \
  --output text \
  --region "$AWS_REGION" \
  --profile "$AWS_PROFILE")

aws lambda add-permission \
  --function-name "$FUNCTION_NAME" \
  --statement-id "EventBridge-$RULE_NAME" \
  --action 'lambda:InvokeFunction' \
  --principal events.amazonaws.com \
  --source-arn "$RULE_ARN" \
  --region "$AWS_REGION" \
  --profile "$AWS_PROFILE" || true

aws events describe-rule \
  --name "$RULE_NAME" \
  --output json \
  --region "$AWS_REGION" \
  --profile "$AWS_PROFILE"

aws events list-targets-by-rule \
  --rule "$RULE_NAME" \
  --output json \
  --region "$AWS_REGION" \
  --profile "$AWS_PROFILE"
