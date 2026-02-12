FROM maven:3.9.9-eclipse-temurin-17 AS builder
WORKDIR /workspace
COPY services/alert-java/pom.xml ./pom.xml
COPY services/alert-java/src ./src
RUN mvn -q -DskipTests package

FROM eclipse-temurin:17-jre
WORKDIR /app
COPY --from=builder /workspace/target/alert-java-0.1.0.jar /app/app.jar
EXPOSE 8081
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
