# Message Service — Owner: Saniya

This service handles **storing, ordering, and replicating messages** between chat users.  
It’s the **core distributed component**, focusing on consistency and fault tolerance.

---

## What To Build (Week 5)
- Spring Boot REST app (Java 11)
- Endpoints:
  - `GET /health` → returns `{ "status": "ok" }`
  - `GET /messages?chatId=123` → returns a static list of 2–3 fake messages
  - `POST /messages` → accepts `{ chatId, senderId, text }` and returns the same data with a fake `id` + `timestamp`

---

## Expectations
- For now, keep data in memory (List or Map)
- In later weeks, simulate:
  - **Message ordering** (Lamport or vector clock logic)
  - **Replication** (two message nodes mirror data)
  - **Recovery** (reload from backup if one crashes)
- Expose `/health` so the Gateway can check your status
- Write one small JUnit test for `/health`

---

## How To Run
```bash
cd services/message-service
mvn spring-boot:run
curl http://localhost:8081/health
```
