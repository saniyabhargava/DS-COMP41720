# Build stage
FROM maven:3.9.5-eclipse-temurin-17 AS builder
WORKDIR /app

COPY pom.xml .
COPY src ./src

RUN mvn clean package -DskipTests

# Runtime stage
FROM eclipse-temurin:17-jdk
WORKDIR /app

COPY --from=builder /app/target/websocket-test.jar app.jar

ENTRYPOINT ["java", "-jar", "app.jar"]
