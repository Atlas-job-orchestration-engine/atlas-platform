FROM maven:3.9.11-eclipse-temurin-21 AS build
WORKDIR /src
COPY . .
RUN mvn -B -ntp -pl :atlas-aws-ec2-ssm -am package -DskipTests

FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /src/connectors/aws/workers/ec2-ssm/target/atlas-aws-ec2-ssm-0.1.0-SNAPSHOT.jar /app/worker.jar
USER 10001:10001
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "/app/worker.jar"]
