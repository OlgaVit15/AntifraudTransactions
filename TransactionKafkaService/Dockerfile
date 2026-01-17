# Используем базовый образ (например, OpenJDK 21 LTS slim)
# FROM openjdk:24-ea-jdk-slim
FROM maven:3.9-eclipse-temurin-24 AS build

# WORKDIR /app
# COPY . /app
#
# RUN mvn package
#
# EXPOSE 9087
# CMD ["mvn", "run"]
#
# WORKDIR /app

# Копируем pom.xml отдельно, чтобы использовать кэширование слоев для зависимостей
# Если pom.xml не меняется, зависимости не будут скачиваться заново при каждой сборке
COPY pom.xml .
RUN mvn dependency:go-offline # Скачиваем все зависимости, чтобы они были в кэше

# Копируем остальной исходный код
COPY src ./src

# Компилируем проект и создаем исполняемый JAR/WAR файл
# -DskipTests позволяет пропустить тесты на этапе Docker-сборки, что ускоряет ее
RUN mvn package -DskipTests

# --- Этап выполнения (Run Stage) ---
FROM maven:3.9-eclipse-temurin-24

WORKDIR /app

COPY --from=build ./target/TransactionKafkaService-1.0-SNAPSHOT.jar ./app.jar

EXPOSE 5050


ENTRYPOINT ["java", "-jar", "app.jar"]

# CMD может использоваться для передачи дополнительных аргументов,
# но в данном случае он не нужен, так как ENTRYPOINT запускает приложение.
# CMD ["--spring.profiles.active=prod"]


