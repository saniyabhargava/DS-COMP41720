# Distributed Chat System using Spring Boot, Java 17, and REST APIs

A distributed chat system built with **Spring Boot** and **RESTful APIs**, decomposed into three core services:

1. **Message Service** — Handles message storage, delivery, and ordering.
2. **User & Presence Service** — Manages users (signup/login) and tracks online status.
3. **Chat Gateway Service** — Acts as the client entry point, routing messages and managing failover.

---

## Team Members
| Name | Student ID | Assigned Service |
|------|-------------|------------------|
| Saniya Bhargava | 24241014 | Message Service |
| Phirada Kanjanangkulpunt | 24225127 | Chat Gateway Service |
| Alicja Koziel | 20484896 | User & Presence Service |

---

## Tech Stack
- **Language:** Java 17  
- **Framework:** Spring Boot 3.x  
- **Build Tool:** Maven  
- **Architecture:** Microservices (REST APIs)  
- **Testing:** JUnit, Postman/cURL  
- **CI/CD:** GitHub Actions  
- **Version Control:** Git / GitHub

---

##  Repository Structure
```bash
.
├── README.md
├── .gitignore
├── pom.xml # Parent Maven config
├── services/
│ ├── chat-gateway/ # Phirada's module
│ ├── message-service/ # Saniya's module
│ └── user-presence-service/ # Alicja's module
└── LICENSE

```
---

##  Setup
### Prerequisites
- Java 17+
- Maven 3.8+
- Git

### Build & Run
```bash
# Clone repository
git clone https://github.com/saniyabhargava/DS-COMP41720.git
cd DS-COMP41720
```

# Build
mvn clean package -DskipTests

# Run any service
mvn -pl services/message-service spring-boot:run
mvn -pl services/chat-gateway spring-boot:run
mvn -pl services/user-presence-service spring-boot:run

## Default Ports
ServicePortDescription
Chat Gateway8080Entry point
Message Service8081Message handling
User & Presence8082User management & presence

## Workflow

Each team member works on their branch:

feat/message-service

feat/chat-gateway

feat/user-presence

Commit → push → open PR → review → merge to main.

### Health Checks
curl http://localhost:8080/health
curl http://localhost:8081/health
curl http://localhost:8082/health

# License

This project is for academic use only under University College Dublin coursework module.
