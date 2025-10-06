# Chat Gateway Service — Owner: Phirada

This service is the **entry point for clients**.  
It routes requests to the right Message Service node and ensures the system stays up if one node fails.

---

## What To Build (Week 5)
- Spring Boot REST app (Java 11)
- Endpoints:
  - `GET /health` → `{ "status": "ok" }`
  - `GET /gateway/health/full` → fetches `/health` from both Message and Presence services and returns a combined JSON
  - `POST /gateway/messages` → forwards a message to the Message Service

---

## Expectations
- Use `RestTemplate` to call the other services:
  - Message Service → `http://localhost:8081`
  - User Presence Service → `http://localhost:8082`
- Later weeks:
  - Add simple **load balancing** (round-robin or random)
  - Add **retry** if a node fails
  - Add **service discovery simulation** (list of message nodes)
- Include `/health` for quick status checks
- Add one JUnit test for `/health`

---

## How To Run
```bash
cd services/chat-gateway
mvn spring-boot:run
curl http://localhost:8080/health
```
Example cURL Tests
```bash
curl http://localhost:8080/gateway/health/full
curl -X POST http://localhost:8080/gateway/messages \
     -H "Content-Type: application/json" \
     -d '{"chatId":"c1","senderId":"u1","text":"test"}'
```
### Distributed Focus: Scalability, routing, and fault tolerance.

---
