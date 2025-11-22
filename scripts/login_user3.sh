#!/bin/bash
GATEWAY_URL="http://localhost:32075/api/gateway"
USER_SERVICE_URL="http://localhost:32075/api/gateway"    # Gateway forwards to user service
MESSAGE_SERVICE_URL="http://localhost:32075/api/gateway" # Gateway forwards to message service
WS_URL="ws://localhost:32075/ws"
curl -X POST $GATEWAY_URL/login -H "Content-Type: application/json" -d '{"username":"carol","password":"1234"}'; echo