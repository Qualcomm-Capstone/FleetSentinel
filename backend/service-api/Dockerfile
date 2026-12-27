FROM eclipse-temurin:21-jre
WORKDIR /app
COPY build/libs/service-api-0.1.0.jar /app/api.jar
USER 10001:10001
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=65", "-XX:+ExitOnOutOfMemoryError", "-jar", "/app/api.jar"]
