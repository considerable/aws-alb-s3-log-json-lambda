#!/bin/bash
set -euo pipefail

ENV="${ENV:-dev}"
AWS_REGION="${AWS_REGION:-${AWS_DEFAULT_REGION:-us-west-2}}"
AWS_PROFILE="${AWS_PROFILE:-default}"
FUNCTION_NAME="${FUNCTION_NAME:-${ENV}-scheduler-alb-s3-log-json-lambda}"
RULE_NAME="${RULE_NAME:-${FUNCTION_NAME}-rule}"

START_TIME=$(date -u -v-1H +%Y-%m-%dT%H:%M:%SZ)
END_TIME=$(date -u +%Y-%m-%dT%H:%M:%SZ)
START_MS=$(date -u -v-30M +%s000)
START_HOUR_MS=$(date -u -v-1H +%s000)

aws cloudwatch get-metric-statistics \
  --namespace AWS/Lambda \
  --metric-name Invocations \
  --dimensions Name=FunctionName,Value="$FUNCTION_NAME" \
  --start-time "$START_TIME" \
  --end-time "$END_TIME" \
  --period 300 \
  --statistics Sum \
  --region "$AWS_REGION" \
  --profile "$AWS_PROFILE" \
  --output table

aws events describe-rule \
  --name "$RULE_NAME" \
  --region "$AWS_REGION" \
  --profile "$AWS_PROFILE" \
  --query "{Name:Name,State:State,ScheduleExpression:ScheduleExpression}" \
  --output table

aws logs filter-log-events \
  --log-group-name "/aws/lambda/$FUNCTION_NAME" \
  --start-time "$START_MS" \
  --limit 10 \
  --region "$AWS_REGION" \
  --profile "$AWS_PROFILE" \
  --query "events[*].{Timestamp:timestamp,Message:message}" \
  --output table

aws logs filter-log-events \
  --log-group-name "/aws/lambda/$FUNCTION_NAME" \
  --filter-pattern "\"START RequestId\"" \
  --start-time "$START_HOUR_MS" \
  --region "$AWS_REGION" \
  --profile "$AWS_PROFILE" \
  --query "length(events)" \
  --output text
