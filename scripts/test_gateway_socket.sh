#!/bin/bash

# URLs
GATEWAY_URL="http://localhost:32075/api/gateway"
USER_SERVICE_URL="http://localhost:32075/api/gateway"    # Gateway forwards to user service
MESSAGE_SERVICE_URL="http://localhost:32075/api/gateway" # Gateway forwards to message service
WS_URL="ws://localhost:32075/ws"

echo "=== Register Users ==="
curl -s -X POST $GATEWAY_URL/register \
  -H "Content-Type: application/json" \
  -d '{"username":"alice","password":"1234"}'; echo

curl -s -X POST $GATEWAY_URL/register \
  -H "Content-Type: application/json" \
  -d '{"username":"bob","password":"1234"}'; echo

curl -s -X POST $GATEWAY_URL/register \
  -H "Content-Type: application/json" \
  -d '{"username":"carol","password":"1234"}'; echo

echo "=== Login Users ==="
curl -s -X POST $GATEWAY_URL/login \
  -H "Content-Type: application/json" \
  -d '{"username":"alice","password":"1234"}'; echo

curl -s -X POST $GATEWAY_URL/login \
  -H "Content-Type: application/json" \
  -d '{"username":"bob","password":"1234"}'; echo

curl -s -X POST $GATEWAY_URL/login \
  -H "Content-Type: application/json" \
  -d '{"username":"carol","password":"1234"}'; echo

echo "=== Users Registered and Logged In ==="
