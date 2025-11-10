# ===== Build =====
FROM maven:3.9.5-eclipse-temurin-17 AS builder
WORKDIR /app

# Copy root parent POM
COPY pom.xml .

# Copy all module POMs
COPY services/chat-gateway/pom.xml ./services/chat-gateway/pom.xml
COPY services/message-service/pom.xml ./services/message-service/pom.xml
COPY services/user-presence-service/pom.xml ./services/user-presence-service/pom.xml

# Copy all source code
COPY services/chat-gateway/src ./services/chat-gateway/src
COPY services/message-service/src ./services/message-service/src
COPY services/user-presence-service/src ./services/user-presence-service/src

# Build the multi-module Maven project
RUN mvn clean package -DskipTests

# ===== Run =====
FROM eclipse-temurin:17-jdk
WORKDIR /app

# Copy the chat-gateway jar from builder
COPY --from=builder /app/services/message-service/target/*.jar app.jar

EXPOSE 8081
ENTRYPOINT ["java","-jar","app.jar"]
