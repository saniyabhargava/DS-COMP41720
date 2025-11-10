# To build image, from root: docker build -f services/user-presence-service/Dockerfile -t user-presence-service .
# To run container: docker run -p 8082:8082 `
#   -e "SPRING_DATASOURCE_URL=jdbc:postgresql://host.docker.internal:5433/chat_system_db" `
#   -e "SPRING_DATASOURCE_USERNAME=postgres" `
#   -e "SPRING_DATASOURCE_PASSWORD=x" `
#   user-presence-service
# Check health: http://localhost:8082/api/user/health

# Build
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

# Run
FROM eclipse-temurin:17-jdk
WORKDIR /app

# Copy built JAR
COPY --from=builder /app/services/user-presence-service/target/*.jar app.jar

# Expose port
EXPOSE 8082

# Run the JAR
ENTRYPOINT ["java", "-jar", "app.jar"]
