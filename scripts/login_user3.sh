#!/bin/bash
GATEWAY_URL="http://localhost:8080/api/gateway"
USER_SERVICE_URL="http://localhost:8082/api/user"
MESSAGE_SERVICE_URL="http://localhost:8081/api/message"
WS_URL="ws://localhost:8080/ws"
curl -X POST $GATEWAY_URL/login -H "Content-Type: application/json" -d '{"username":"carol","password":"1234"}'; echo