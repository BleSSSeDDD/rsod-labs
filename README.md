# Анализ трендов YouTube

PySpark сравнивает долю лайков от просмотров у всех роликов и у роликов с упоминанием бренда или срочности в заголовке. Группировка по месяцам и категориям, обмен данными через Kafka.

Нужны Python 3.12+, Java 17, Poetry и Docker Compose. Положите `RU_youtube_trending_data.csv` в корень проекта.

```sh
poetry install --no-root
docker compose up -d
poetry run python main.py
```

`poetry run python load_test.py` · 100 000 строк за 22,19 с со стартом Spark, локальная Kafka.

Дождитесь готовности Kafka на `localhost:9092` или задайте адрес через `KAFKA_BOOTSTRAP_SERVERS`. Скрипт выводит первые пять строк текущего запуска.
