# Используем базовый образ (например, OpenJDK 21 LTS slim)
# FROM openjdk:24-ea-jdk-slim
FROM maven:3.9-eclipse-temurin-24 AS build

WORKDIR /app
COPY . /app

RUN mvn package

EXPOSE 6060
CMD ["mvn", "spring-boot:run"]

