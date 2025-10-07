# User & Presence Service — Owner: Alicja
Role: users, login, online/offline presence; notify others.

Week 5 build:
- GET /health
- POST /users/login -> {token:"stub-<username>"}
- GET /users/online
- POST /presence -> {userId,status}
- Port: 8082

# Run:
```bash
mvn -pl services/user-presence-service spring-boot:run
```
