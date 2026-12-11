#!/usr/bin/env bash
# Prepara los recursos SQS de LocalStack para TP-2.
# Las credenciales se obtienen del entorno, nunca del código.
set -euo pipefail

ENDPOINT="${VULCANO_SQS_ENDPOINT_URL:-http://localhost:4566}"
REGION="${AWS_DEFAULT_REGION:-us-east-1}"
QUEUE_NAME="${VULCANO_QUEUE_NAME:-vulcano-events-queue}"
DLQ_NAME="${VULCANO_DLQ_NAME:-vulcano-events-dlq}"
VISIBILITY_TIMEOUT="${VULCANO_SQS_VISIBILITY_TIMEOUT_SECONDS:-30}"
MAX_RECEIVE_COUNT="${VULCANO_SQS_MAX_RECEIVE_COUNT:-5}"
: "${AWS_ACCESS_KEY_ID:?Defina AWS_ACCESS_KEY_ID (use 'test' para LocalStack)}"
: "${AWS_SECRET_ACCESS_KEY:?Defina AWS_SECRET_ACCESS_KEY (use 'test' para LocalStack)}"

if [[ ! "$VISIBILITY_TIMEOUT" =~ ^(0|[1-9][0-9]*)$ ]] || (( VISIBILITY_TIMEOUT > 43200 )); then
  printf 'VULCANO_SQS_VISIBILITY_TIMEOUT_SECONDS debe ser un entero entre 0 y 43200\n' >&2
  exit 2
fi

if [[ ! "$MAX_RECEIVE_COUNT" =~ ^[1-9][0-9]*$ ]] || (( MAX_RECEIVE_COUNT > 1000 )); then
  printf 'VULCANO_SQS_MAX_RECEIVE_COUNT debe ser un entero entre 1 y 1000\n' >&2
  exit 2
fi

aws_local() {
  aws --endpoint-url="$ENDPOINT" --region "$REGION" "$@"
}

aws_local sqs create-queue --queue-name "$DLQ_NAME" >/dev/null
aws_local sqs create-queue --queue-name "$QUEUE_NAME" >/dev/null

DLQ_URL="$(aws_local sqs get-queue-url --queue-name "$DLQ_NAME" --query QueueUrl --output text)"
QUEUE_URL="$(aws_local sqs get-queue-url --queue-name "$QUEUE_NAME" --query QueueUrl --output text)"
DLQ_ARN="$(aws_local sqs get-queue-attributes --queue-url "$DLQ_URL" --attribute-names QueueArn --query 'Attributes.QueueArn' --output text)"

# RedrivePolicy es JSON anidado dentro del JSON de atributos; se usa Python para codificar ambos niveles.
ATTRIBUTES="$(python3 -c 'import json,sys; print(json.dumps({"VisibilityTimeout": sys.argv[2], "RedrivePolicy": json.dumps({"deadLetterTargetArn": sys.argv[1], "maxReceiveCount": sys.argv[3]})}))' "$DLQ_ARN" "$VISIBILITY_TIMEOUT" "$MAX_RECEIVE_COUNT")"
aws_local sqs set-queue-attributes --queue-url "$QUEUE_URL" --attributes "$ATTRIBUTES"

printf 'Colas listas: %s (VisibilityTimeout=%s, redrive -> %s, maxReceiveCount=%s)\n' \
  "$QUEUE_NAME" "$VISIBILITY_TIMEOUT" "$DLQ_NAME" "$MAX_RECEIVE_COUNT"
