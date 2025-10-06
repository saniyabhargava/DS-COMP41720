# Distributed Chat System using Spring Boot, Java 11, REST APIs

A distributed chat system built with **Spring Boot** and **RESTful APIs**, decomposed into three core services:
1. **Message Service** — Handles message storage, delivery, and ordering.
2. **User & Presence Service** — Manages users (signup/login) and tracks online status.
3. **Chat Gateway Service** — Acts as the client entry point, routing messages and managing failover.

---

## Team Members
| Name | Student ID | Assigned Service |
|------|-------------|------------------|
| **Saniya Bhargava** | 24241014 | Message Service |
| **Phirada Kanjanangkulpunt** | 24225127 | Chat Gateway Service |
| **Alicja Koziel** | 20484896 | User & Presence Service |

---

##  Useful Links
- [Google Drive – Project Info & API Contract](https://drive.google.com/drive/folders/1bKfQhwzmETOUEn54oQcL4pjSguFG4Dux?usp=drive_link)
- [Google Form Submission](https://docs.google.com/forms/d/e/1FAIpQLScHqINQ7T4aQacXmkSjcd_JxUUz96sCh5gVwVRpMrIcPk5YYg/viewform)
- [Project Resources (Notion)](https://www.notion.so/Resources-2801fd238ae08050aac0dc89970228a7?pvs=21)

---

## Tech Stack
- **Language:** Java 11  
- **Framework:** Spring Boot 3.x  
- **Build Tool:** Maven  
- **Architecture:** Microservices (RESTful APIs)  
- **Testing:** JUnit, Postman/cURL  
- **CI/CD:** GitHub Actions (Build + Test)  
- **Version Control:** Git / GitHub  

---

## Repository Structure
```bash
.
├── README.md
├── .gitignore
├── .env.example
├── pom.xml # Parent Maven config
├── docker-compose.yml # (Optional for later integration)
├── .github/
│ ├── workflows/ci.yml # CI pipeline
│ └── pull_request_template.md
└── services/
├── chat-gateway/
├── message-service/
└── user-presence-service/
```
---

## Getting Started

### 1. Prerequisites
Ensure you have:
- **Java 11+**
- **Maven 3.8+**
- **Git**

### 2. Clone Repository
```bash
git clone https://github.com/<your-username>/DS-COMP41720.git
cd DS-COMP41720
```
3. Copy Environment Variables
```bash
cp .env.example .env
```
4. Build & Run
```bash
mvn clean package -DskipTests
mvn spring-boot:run -pl services/message-service
mvn spring-boot:run -pl services/user-presence-service
mvn spring-boot:run -pl services/chat-gateway
```

### Default Ports
- Service	Port	Description
- Chat Gateway	8080	Entry point
- Message Service	8081	Message handling
- User & Presence	8082	User management & presence


### Workflow:

```bash
# Create and push your branch
git checkout -b feat/message-service
git push -u origin feat/message-service

# Commit changes
git add .
git commit -m "feat(message): add /messages route"
git push
```

### Health Checks
```bash
Copy code
curl http://localhost:8080/health       # Chat Gateway
curl http://localhost:8081/health       # Message Service
curl http://localhost:8082/health
```

# Ports
- GATEWAY_PORT=8080
- MESSAGE_SERVICE_PORT=8081
- USER_PRESENCE_SERVICE_PORT=8082

# URLs
- MESSAGE_SERVICE_URL=http://localhost:8081
- USER_PRESENCE_SERVICE_URL=http://localhost:8082

# License
This project is for academic use only under the University College Dublin coursework module.

