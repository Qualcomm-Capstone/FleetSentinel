FROM eclipse-temurin:21-jre
WORKDIR /app
COPY service-telemetry-ingestion-0.1.0.jar /app/ingestion.jar
USER 10001:10001
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=60", "-XX:+ExitOnOutOfMemoryError", "-jar", "/app/ingestion.jar"]
