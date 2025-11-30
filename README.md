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

## Overview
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

## Ports
| Service         | Port     | Description                |
| --------------- | -------- | -------------------------- |
| Chat Gateway    | **8080** | Entry point                |
| Message Service | **8081** | Messaging & storage        |
| User & Presence | **8082** | User management + presence |

---

## Setup
## Clone Repository
```bash
git clone https://github.com/saniyabhargava/DS-COMP41720.git
cd DS-COMP41720
```

##  Deployment on Kubernetes

### 1. Docker images
**Important:** Before deploying to Kubernetes, build all Docker images locally. 

> **Note:** Ensure Docker Desktop is running.

```bash
# From project root
mvn clean package
docker build -t ds-comp41720-user-presence-service:latest -f ./services/user-presence-service/Dockerfile .
docker build -t ds-comp41720-message-service:latest -f ./services/message-service/Dockerfile .
docker build -t ds-comp41720-chat-gateway:latest -f ./services/chat-gateway/Dockerfile .
```
Build the websocket-test pod
```bash
cd ../websocket-test
docker build -t websocket-test .
```

> **Note:** The `userdb` and `messagedb` deployments use the official Postgres image (`postgres:16`) with `imagePullPolicy: Never`.
> If you do not already have this image locally, pull it with:
>
> ```bash
> docker pull postgres:16
> ```


### 2. Enable Kubernetes in Docker Desktop

Make sure *Docker Desktop → Kubernetes → Enable* is on.

Check node status:

```bash
kubectl get nodes
# You should see: docker-desktop Ready
```

---

### 3. Apply all deployment files

From project root:

```bash
cd kubernetes
kubectl apply -R -f .
```

---

### 4. Verify pods are running

```bash
kubectl get pods
```

Expected:

* 2× chat-gateway pods
* 2× message-service pods
* 1× user-presence pod
* Database pods (userdb + messagedb)
* 1× WebSocket Test pod

---

### 5. Verify persistent volumes

```bash
kubectl get pvc
```

Both databases should show **Bound**.

---

### 6. Check services

```bash
kubectl get svc
```

---

### 7. Test Chat Gateway

Find its port:

```bash
kubectl get svc chat-gateway
```

Health check (in browser):

```
http://localhost:32075/health
```

---

### 8. Test Internal Service Communication

Enter the gateway pod:

```bash
# Pod name can be checked by running: kubectl get pods
kubectl exec -it <chat-gateway-pod> -- /bin/sh
```

#### Message Service health

```bash
curl http://message-service:8081/api/message/health # You should see "status: UP"
```

#### User Presence Service health

```bash
curl http://user-presence-service:8082/api/user/health # You should see "User-presence service is healthy."
```

Type `exit` to leave shell.

---

## Functional & Load Testing
The system provides two test scripts for different purposes:

### 1. Kubernetes WebSocket Test (Java)

* **Location:** `websocket-test/KubernetesWebSocketTest.java`
* **Purpose:** Test **WebSocket connectivity, multi-pod failover, and fault tolerance** within Kubernetes.
* **Behaviour:**
  * Simulates multiple clients (~10) connecting to the User Presence service.
  * Manual pod deletion is required to verify failover.
  * Tests system resilience inside the cluster using service DNS.
* **Usage:**

1. Verify the pod is running:

```bash
kubectl get pods
```

2. Run script in Kubernetes:

```bash
kubectl logs deployment/websocket-test -f
```

3. The script will prompt you to delete pods while traffic flows.

#### Kill a gateway pod:

```bash
# In a separate terminal
kubectl delete pod -l app=chat-gateway --force --grace-period=0
```

#### Kill a message-service pod:

```bash
# In a separate terminal
kubectl delete pod -l app=message-service --force --grace-period=0
```

Kubernetes will automatically restart pods.

#### **Expected behaviour**
* Clients remain connected
* Messages continue flowing
* Traffic routes to remaining replicas
* System self-heals automatically

---

### 2. Load Test Script (JavaScript)

* **Location:** `services/chat-gateway/load-test/chat_load_test.js`
* **Purpose:** Simulate **hundreds of users** to test **system performance, message throughput, and stress handling**.
* **Behaviour:**
  * Fully automated: register → login → connect via WebSocket → send messages → logout.
  * Tests system under heavy load from **outside Kubernetes**, via the Gateway service.
* **Usage:**

#### TO RUN THE LOAD TEST

**macOS**
1. Navigate to the `load-test` folder.
2. Run the test script:
```bash
./run-test.sh
```
**Or** run `loadtest` directly:
```bash
node loadtest.bundle.js
```

**Windows / PowerShell**
1. Navigate to the `load-test` folder.
2. Run the test script:
```powershell
./run-window.bat
```
**Or** run `loadtest` directly:
```powershell
node loadtest.bundle.js
```
    
**Key Differences**

| Aspect          | Java Kubernetes Test       | JS Load Test Script      |
| --------------- | -------------------------- | ------------------------ |
| Context         | Inside Kubernetes pods     | External client (local)  |
| Focus           | Fault tolerance & failover | Performance & throughput |
| Client count    | Small (~10)                | Large (~300)             |
| Pod interaction | Manual deletion required   | Fully automated          |
| Technology      | Java WebSocket client      | JS + SockJS + STOMP      |

---

## **UI Testing**
A simple web-based test interface is provided to **simulate real user interactions** and verify **instant messaging behavior**, including offline message storage.

### **1. Test Scenario**

* Register 3 users
* Log in 2 users
* Test sending messages between online users and check what happens if a user is offline

### **Windows Option**

1. Go into the `scripts/` folder

```bash
cd scripts 
```

2. Set execution policy to allow running local scripts:

```powershell
Set-ExecutionPolicy -ExecutionPolicy RemoteSigned -Scope CurrentUser
```

3. Run the test script:

```powershell
.\test_gateway_socket.ps1
```

---

### **2. Verify Users in Database**

Check the user entries in PostgreSQL:

```bash
# Find pod name
kubectl get pods

# Get into the pod
kubectl exec -it userdb-<pod-name> -- psql -U postgres -d chat_system_db
SELECT * FROM users; # Note their user_ids
```

Type `exit` (or `q` then `exit`) to leave the database.

---

### **3. Run Web UI**

1. Open `test.html` in **three browser tabs**.
2. In **each tab**, enter a different **user ID** (**1** in the first tab, **2** in the second tab, **3** in the third tab) and press **Connect** in every tab.
3. To send a message, enter the **Recipient ID** (1, 2, or 3) and the message, then press **Send**.
4. Message behaviour:
   * Messages are delivered instantly if the recipient is online.
   * Messages are stored for later delivery if the recipient is offline.
   * Pending messages are released once the offline user comes online.
5. Optionally, watch gateway logs:

```bash
kubectl logs -f chat-gateway-<pod-name>
```

### **4. Verify Messages in Database**

Check stored messages in PostgreSQL:

```bash
# Find pod name
kubectl get pods

# Get into the pod
kubectl exec -it messagedb-<pod-name> -- psql -U postgres -d messages_db
SELECT * FROM messages;
```

Type `exit` (or `q` then `exit`) to leave the database.

---

### **macOS Option**
1. Go into the `scripts/` folder

```bash
cd scripts 
```

2. Set execution policy to allow running local scripts:
```bash
chmod +x test_gateway_socket.sh

#or additional test with user 3
chmod +x login_user3.sh
chmod +x logout_user3.sh
```
3. Run the test script:

```powershell
.\test_gateway_socket.sh
```

---

### **2. Verify Users in Database**

Check the user entries in PostgreSQL:

```bash
# Find pod name
kubectl get pods

# Get into the pod
kubectl exec -it userdb-7dbc569bc5-m7n6k -- psql -U postgres -d chat_system_db
SELECT * FROM users; # Note their user_ids
```

Type `\q` to leave the database.

---

### **3. Run Web UI**

1. Open `test.html` in **three browser tabs**.
2. In **each tab**, enter a different **user ID** (**1** in the first tab, **2** in the second tab, **3** in the third tab) and press **Connect** in every tab.
3. To send a message, enter the **Recipient ID** (1, 2, or 3) and the message, then press **Send**.
4. Message behaviour:
   * Messages are delivered instantly if the recipient is online.
   * Messages are stored for later delivery if the recipient is offline.
   * Pending messages are released once the offline user comes online.
5. Optionally, watch gateway logs:

```bash
kubectl logs -f chat-gateway-<pod-name>
```

### **4. Verify Messages in Database**

Check stored messages in PostgreSQL:

```bash
# Find pod name
kubectl get pods

# Get into the pod
kubectl exec -it messagedb-77f6dc98bd-7csqx -- psql -U postgres -d messages_db
SELECT * FROM messages;
```

Type `exit` (or `q` then `exit`) to leave the database.


---
# License
This project is for academic use only as part of COMP41720 — Distributed Systems, University College Dublin.
