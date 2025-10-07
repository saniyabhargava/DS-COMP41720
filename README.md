# Chat Gateway — Owner: Phirada
Role: Entry point; route to message-service; aggregate health; retry/failover.

# Week 5 build:
- GET /health
- GET /gateway/health/full -> call 8081 & 8082 /health
- POST /gateway/messages -> forward to MESSAGE_SERVICE_URL/messages
---

# Application properties:
- server.port=8080
- message.service.url=http://localhost:8081
- user.presence.service.url=http://localhost:8082
---

# Run:
```bash
mvn -pl services/chat-gateway spring-boot:run
```
