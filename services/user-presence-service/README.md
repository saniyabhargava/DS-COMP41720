# User & Presence Service — Owner: Alicja 

This service manages **user accounts, login sessions, and online presence**. 
It keeps track of who is online and informs other services (like Message Service) about user status. 

--- 

## What To Build (Week 5) 
- Spring Boot REST app (Java 11) 
- Endpoints: 
    - GET /health → { "status": "ok" } 
    - POST /users/login → accepts { username, password } → returns { token: "stub-<username>" } 
    - GET /users/online → returns a static or in-memory list of online users 
    - POST /presence → updates a user’s presence (ONLINE or OFFLINE) 

--- 

## Expectations 
- Store data in a simple in-memory Map or List 
- Later weeks: 
    - Notify Message Service when users go offline 
    - Simulate **distributed state sharing** (multiple presence nodes) 
    - Add **fault detection** (heartbeat or timeout) 
- Include /health endpoint 
- Add one JUnit test for /health 

--- 

## How To Run
```bash
cd services/user-presence
mvn spring-boot:run
curl http://localhost:8082/health
```

Example cURL Tests
```bash
curl -X POST http://localhost:8082/users/login \
     -H "Content-Type: application/json" \
     -d '{"username":"alice","password":"123"}'

curl http://localhost:8082/users/online

curl -X POST http://localhost:8082/presence \
     -H "Content-Type: application/json" \
     -d '{"userId":"alice","status":"ONLINE"}'
```
Distributed Focus: State distribution and failure detection.