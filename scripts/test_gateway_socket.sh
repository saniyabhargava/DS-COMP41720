#!/bin/bash
GATEWAY_URL="http://localhost:8080/api/gateway"
USER_SERVICE_URL="http://localhost:8082/api/user"
MESSAGE_SERVICE_URL="http://localhost:8081/api/message"
WS_URL="ws://localhost:8080/ws"

echo "=== Register Users ==="
curl -X POST $GATEWAY_URL/register -H "Content-Type: application/json" -d '{"username":"alice","password":"1234"}'; echo
curl -X POST $GATEWAY_URL/register -H "Content-Type: application/json" -d '{"username":"bob","password":"1234"}'; echo
curl -X POST $GATEWAY_URL/register -H "Content-Type: application/json" -d '{"username":"carol","password":"1234"}'; echo

echo "=== Login Users ==="
curl -X POST $GATEWAY_URL/login -H "Content-Type: application/json" -d '{"username":"alice","password":"1234"}'; echo
curl -X POST $GATEWAY_URL/login -H "Content-Type: application/json" -d '{"username":"bob","password":"1234"}'; echo