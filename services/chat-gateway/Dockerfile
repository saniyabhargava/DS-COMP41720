# Use a base image with Java 17
FROM maven:3.9.5-eclipse-temurin-17 AS builder

# Set working directory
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

# Copy the build jar into the container
COPY --from=builder /app/services/chat-gateway/target/*.jar app.jar

# Expose the port your Spring Boot app runs on
EXPOSE 8080

# Run the application
ENTRYPOINT ["java", "-jar", "app.jar"]
