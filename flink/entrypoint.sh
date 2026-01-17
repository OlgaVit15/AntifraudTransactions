#!/bin/sh
apk add --no-cache jq curl
# Функция для проверки доступности сервиса
wait_for_service() {
  local url=$1
  local timeout=60  # Максимальное время ожидания в секундах
  local interval=5   # Интервал проверки в секундах
  local elapsed=0    # Время, прошедшее с начала ожидания

  echo "Ожидание доступности сервиса на $url..."

  while [ $elapsed -lt $timeout ]; do
    if curl -s "$url" > /dev/null; then
      echo "Сервис доступен!"
      return 0
    fi
    echo "Сервис недоступен, ждем..."
    sleep $interval
    elapsed=$((elapsed + interval))
  done

  echo "Сервис не стал доступен за $timeout секунд."
  exit 1
}

# Ожидание доступности Flink JobManager
wait_for_service http://host.docker.internal:8081

# Загрузка JAR-файла
response=$(curl -X POST -H "Expect:" -F "jarfile=@/scripts/Antifraud-1.0-SNAPSHOT-shaded.jar" http://host.docker.internal:8081/jars/upload)

# Извлечение jarid из ответа (предполагается, что ответ в формате JSON)
jarid=$(echo "$response" | jq -r '.filename | split("/") | .[-1]')
#| awk -F'/' '{print $NF}')

if [ -z "$jarid" ]; then
  echo "Не удалось извлечь jarid из ответа: $response"
  exit 1
fi

echo "Загруженный jarid: $jarid"

# Запуск JAR-файла с параметрами (при необходимости)
#curl -X POST "http://host.docker.internal:8081/jars/$jarid/run"
#     -H "Content-Type: application/json"
#     -d '{
#           "programArgs": "",
#           "allowNonRestoredState": false,
#           "savepointPath": "",
#           "entryClass": "org.analyzer.Main",
#           "parallelism": 1
#         }'
curl -X POST "http://host.docker.internal:8081/jars/$jarid/run?allowNonRestoredState=false&entry-class=org.analyzer.Main&parallelism=1"


echo "Запрос на запуск JAR-файла отправлен."
