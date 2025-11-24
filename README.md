# Distributed Chat System - Group 4
A microservices-based distributed chat system built using Spring Boot, Java 17, and WebSockets for live communication, supported by REST APIs for user and service management, deployed on Kubernetes for scalability and fault tolerance.

The system is decomposed into three core services:

1. **Message Service** — Handles message storage, delivery, and ordering.
2. **User & Presence Service** — Manages users (registration/login) and tracks online presence.
3. **Chat Gateway Service** — Acts as the client entry point, routing messages and managing failover.

---

## Team Members
| Name                         | Student ID | Assigned Service        |
| ---------------------------- | ---------- | ----------------------- |
| **Saniya Bhargava**          | 24241014   | Message Service         |
| **Phirada Kanjanangkulpunt** | 24225127   | Chat Gateway Service    |
| **Alicja Koziel**            | 20484896   | User & Presence Service |

---

## Tech Stack
- **Language:** Java 17  
- **Framework:** Spring Boot 3.3.4  
- **Build Tool:** Maven 3.8+
- **Databases:** PostgreSQL (via Kubernetes StatefulSets + PVCs)
- **Communication:** REST + WebSockets 
- **Containerisation:** Docker
- **Orchestration:** Kubernetes (Docker Desktop)
- **Testing:** JUnit
- **Version Control:** Git / GitHub

---

## **Overview**
This system implements a fully distributed real-time chat platform using three microservices:

1. **Message Service**
   * Stores messages (PostgreSQL + Persistent Volume)
   * Exposes REST endpoints
   * Ensures message ordering
   * Supports multiple replicas (load-balanced)

2. **User & Presence Service**
   * Handles registration and authentication
   * Maintains user presence (online/offline)
   * Includes a Presence Monitor that automatically marks inactive users offline (fault tolerance)

3. **Chat Gateway Service**
   * Entry point for all clients
   * Handles WebSocket connections
   * Routes messages to other services
   * Provides failover and load-balancing behavior

Deployed on **Kubernetes**, the system supports:
* Auto-scaling
* Pod failover
* Load balancing
* Persistent databases
* Real-time messaging
* Stress testing with an automated WebSocket script

---

##  Repository Structure
```bash
.
├── README.md
├── .gitignore
├── pom.xml # Parent Maven config
├── docker-compose.yml
├── services/
│ ├── chat-gateway/
│ ├── message-service/
│ └── user-presence-service/
├── scripts/
├── websocket-test/
└── kubernetes/   

```
---

##  Local Setup (optional)

### **1. Clone**
```bash
# Clone repository
git clone https://github.com/saniyabhargava/DS-COMP41720.git
cd DS-COMP41720
```

### **2. Build**
```bash
mvn clean package -DskipTests
```

### **3. Run any service**
```bash
# Chat Gateway
mvn -pl services/chat-gateway spring-boot:run

# Message Service
mvn -pl services/message-service spring-boot:run

# User & Presence Service
mvn -pl services/user-presence-service spring-boot:run
```

### **4. Health Checks**
```bash
curl http://localhost:8080/health
curl http://localhost:8081/health
curl http://localhost:8082/health
```

### **Default Ports**
| Service         | Port     | Description                |
| --------------- | -------- | -------------------------- |
| Chat Gateway    | **8080** | Entry point                |
| Message Service | **8081** | Messaging & storage        |
| User & Presence | **8082** | User management + presence |

##  Official Setup - Deployment on Kubernetes
### **1. Enable Kubernetes in Docker Desktop**

Make sure *Docker Desktop → Kubernetes → Enable* is on.

Check node status:

```bash
kubectl get nodes
# You should see: docker-desktop Ready
```

---

### **2. Apply all deployment files**

From project root:

```bash
cd kubernetes
kubectl apply -R -f .
```

---

### **3. Verify pods are running**

```bash
kubectl get pods
```

Expected:

* 2× chat-gateway pods
* 2× message-service pods
* 1× user-presence pod
* DB pods (userdb + messagedb)

---

### **4. Verify persistent volumes**

```bash
kubectl get pvc
```

Both databases should show **Bound**.

---

### **5. Check services**

```bash
kubectl get svc
```

---

### **6. Test Chat Gateway**

Find its port:

```bash
kubectl get svc chat-gateway
```

Health check:

```
http://localhost:32075/health
```

---

### **7. Test Internal Service Communication**

Enter the gateway pod:

```bash
kubectl exec -it <chat-gateway-pod> -- /bin/sh
```

#### Message Service health

```bash
curl http://message-service:8081/api/message/health
```

#### User Presence Service health

```bash
curl http://user-presence-service:8082/api/user/health
```

---

## ** Functional System Testing**

### **1. Register a User**

Example (PowerShell):

```powershell
Invoke-RestMethod -Method Post `
    -Uri "http://localhost:32075/api/gateway/register" `
    -ContentType "application/json" `
    -Body (@{ username = "alice"; password = "pass123" } | ConvertTo-Json)
```

### **2. Log In**

```powershell
Invoke-RestMethod -Method Post `
  -Uri "http://localhost:32075/api/gateway/login" `
  -ContentType "application/json" `
  -Body (@{ username = "alice"; password = "pass123" } | ConvertTo-Json)
```

---

## **Database Validation**

### User DB

```bash
kubectl exec -it userdb-<pod> -- psql -U postgres -d chat_system_db
SELECT * FROM users;
```

### Message DB

```bash
kubectl exec -it messagedb-<pod> -- psql -U postgres -d messages_db
SELECT * FROM messages;
```

---

## **Scaling, Fault Tolerance & Load Balancing Test**

A custom **websocket-test** deployment is provided to simulate clients.

### **1. Build test image**

```bash
cd websocket-test
docker build -t websocket-test .
```

### **2. Deploy tester**

```bash
kubectl apply -f ../kubernetes/deployments/websocket-test-deployment.yaml
```

### **3. Run**

```bash
kubectl logs deployment/websocket-test -f
```

The script will prompt you to delete pods while traffic flows.

#### Kill a gateway pod:

```bash
kubectl delete pod -l app=chat-gateway --force --grace-period=0
```

#### Kill a message-service pod:

```bash
kubectl delete pod -l app=message-service --force --grace-period=0
```

Kubernetes will automatically restart pods.

#### **Expected behavior**

* Clients remain connected
* Messages continue flowing
* Traffic routes to remaining replicas
* System self-heals automatically

---

# License
This project is for academic use only as part of COMP41720 — Distributed Systems, University College Dublin.
