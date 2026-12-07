FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /app
COPY pom.xml .
COPY src src
RUN mvn -B package

FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /app/target/reliable-webhook-delivery-0.6.0.jar app.jar
RUN mkdir -p /data && chown 10001:10001 /data
USER 10001
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
