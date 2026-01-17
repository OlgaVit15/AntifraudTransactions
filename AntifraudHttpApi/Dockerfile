# Стейдж сборки
FROM maven:3.9.6-eclipse-temurin-17 AS build
WORKDIR /app
COPY pom.xml .
# Кэшируем зависимости
RUN mvn dependency:go-offline

COPY src ./src
RUN mvn clean package -DskipTests

# Стейдж запуска
FROM eclipse-temurin:17-jdk-jammy
WORKDIR /app
# Копируем только готовый jar
COPY --from=build /app/target/*.jar app.jar

EXPOSE 7077
ENTRYPOINT ["java", "-jar", "app.jar"]

