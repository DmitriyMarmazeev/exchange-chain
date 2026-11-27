FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY pom.xml .
COPY src src
RUN mvn -B package dependency:copy -Dartifact=io.opentelemetry.javaagent:opentelemetry-javaagent:2.15.0 -DoutputDirectory=/otel
FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /src/target/exchange-chain-1.0.jar app.jar
COPY --from=build /otel/opentelemetry-javaagent-2.15.0.jar /app/agent.jar
USER 10001
ENTRYPOINT ["java","-javaagent:/app/agent.jar","-jar","app.jar"]
