FROM maven:3.9.9-eclipse-temurin-17 AS builder
WORKDIR /workspace
COPY streaming/flink-job/pom.xml ./pom.xml
COPY streaming/flink-job/src ./src
RUN mvn -q -DskipTests package

FROM flink:1.18.1-scala_2.12-java17
WORKDIR /opt/flink/usrlib
COPY --from=builder /workspace/target/flink-job-0.1.0.jar /opt/flink/usrlib/telemetry-job.jar
COPY streaming/flink-job/submit.sh /opt/flink/usrlib/submit.sh
RUN chmod +x /opt/flink/usrlib/submit.sh
