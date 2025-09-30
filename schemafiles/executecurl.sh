#!/bin/bash

SR_URL="psrc-yg906.us-east-2.aws.confluent.cloud"
SR_KEY="7BAFJ2ZCCYQJDU3L"
SR_SECRET="cfltf0fv13WcrIJZZnyAryRaVknj0b4C2MsB7XfWPXvVrvS+c4aG6fewu2USSWhg"

curl -X POST \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -u "${SR_KEY}:${SR_SECRET}" \
  --data "{
    \"schema\": \"$(jq -c . < corporate.avsc | sed 's/"/\\"/g')\"
  }" \
  "https://${SR_URL}/subjects/fromscrap-corporate-value/versions"

curl -X POST \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -u "${SR_KEY}:${SR_SECRET}" \
  --data "{
    \"schema\": \"$(jq -c . < onlyforsite.avsc | sed 's/"/\\"/g')\"
  }" \
  "https://${SR_URL}/subjects/fromscrap-onlyforsite-value/versions"

curl -X POST \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -u "${SR_KEY}:${SR_SECRET}" \
  --data "{
    \"schema\": \"$(jq -c . < searched.avsc | sed 's/"/\\"/g')\"
  }" \
  "https://${SR_URL}/subjects/fromscrap-searched-value/versions"
