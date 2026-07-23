#!/bin/bash
set -euo pipefail

ENV="${ENV:-dev}"
AWS_REGION="${AWS_REGION:-${AWS_DEFAULT_REGION:-us-west-2}}"
AWS_PROFILE="${AWS_PROFILE:-default}"
FUNCTION_NAME="${FUNCTION_NAME:-${ENV}-scheduler-alb-s3-log-json-lambda}"
RULE_NAME="${RULE_NAME:-}"

aws events list-rules \
  --query "Rules[?contains(Name, 'scheduler-alb') || contains(Name, 'alb-s3-log')].{Name:Name,Schedule:ScheduleExpression,State:State}" \
  --output table \
  --region "$AWS_REGION" \
  --profile "$AWS_PROFILE"

if [ -z "$RULE_NAME" ]; then
  RULE_NAME=$(aws events list-rules \
    --query "Rules[?contains(Name, '$FUNCTION_NAME')].Name | [0]" \
    --output text \
    --region "$AWS_REGION" \
    --profile "$AWS_PROFILE")
fi

if [ -n "$RULE_NAME" ] && [ "$RULE_NAME" != "None" ]; then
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
fi

aws lambda get-policy \
  --function-name "$FUNCTION_NAME" \
  --output json \
  --region "$AWS_REGION" \
  --profile "$AWS_PROFILE" 2>/dev/null || echo "No resource-based policy found"
