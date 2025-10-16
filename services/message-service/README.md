# Message Service — Owner: Saniya
Role: Store/deliver messages; focus on ordering & replication.

Week 5 build:
- GET /health -> { "status":"ok" }
- GET /messages?chatId=c1 -> static list
- POST /messages -> echo with fake id + timestamp
Port: 8081
Run: mvn -pl services/message-service spring-boot:run
