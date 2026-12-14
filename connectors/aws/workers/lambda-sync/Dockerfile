FROM maven:3.9.11-eclipse-temurin-21 AS build
WORKDIR /src
COPY . .
RUN mvn -B -ntp -pl :atlas-aws-lambda-sync -am package -DskipTests

FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /src/connectors/aws/workers/lambda-sync/target/atlas-aws-lambda-sync-0.1.0-SNAPSHOT.jar /app/worker.jar
USER 10001:10001
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "/app/worker.jar"]
