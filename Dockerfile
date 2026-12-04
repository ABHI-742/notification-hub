# Build stage: Maven image, so the build does not depend on the wrapper script's line endings.
FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /src
COPY pom.xml .
RUN mvn -B -q dependency:go-offline
COPY src src
RUN mvn -B -q package -DskipTests

# Run stage: JRE only, as a non-root user.
FROM eclipse-temurin:17-jre
WORKDIR /app
RUN useradd --system --home /app app
COPY --from=build /src/target/*.jar app.jar
USER app
# 8090: admin API, WebSocket and demo page. 9091: health checks and metrics, for the container network only.
EXPOSE 8090 9091
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
