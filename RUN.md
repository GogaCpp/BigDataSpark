# Инструкция по запуску

Нужны Docker Compose и доступ в интернет: при первом запуске Spark скачивает
JDBC-драйверы и коннектор MongoDB из Maven Central.

## 1. Поднять окружение

```bash
[ -f .env ] || cp .env.example .env
docker compose up -d
```

При первом старте PostgreSQL сам выполняет `init-scripts/postgres/01_mock_data.sql`
и загружает 10 CSV в `public.mock_data` (10 000 строк). ClickHouse создаёт шесть
таблиц отчётов из `init-scripts/clickhouse/01_reports.sql`.

Скрипты инициализации выполняются только на пустом томе. Чтобы начать с нуля:
`docker compose down -v && docker compose up -d`.

В `mock_data` есть колонка `file_no`: `id` в каждом CSV идёт заново с 1 и означает
других клиентов, продавцов и товары, поэтому ключ строки — `(file_no, id)`.

## 2. Построить модель «звезда» (PostgreSQL)

```bash
docker compose exec spark /opt/spark/bin/spark-submit \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages org.postgresql:postgresql:42.7.5 \
  /opt/spark/work-dir/jobs/build_star.py
```

Создаются `dim_customer`, `dim_seller`, `dim_product`, `dim_store`, `dim_supplier`,
`dim_date` и `fact_sales`. Повторный запуск перезаписывает таблицы.

## 3. Отчёты в ClickHouse

```bash
docker compose exec spark /opt/spark/bin/spark-submit \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages org.postgresql:postgresql:42.7.5,com.clickhouse:clickhouse-jdbc:0.6.5 \
  /opt/spark/work-dir/jobs/reports_clickhouse.py
```

## 4. Отчёты в MongoDB (бонус)

```bash
docker compose exec spark /opt/spark/bin/spark-submit \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages org.postgresql:postgresql:42.7.5,org.mongodb.spark:mongo-spark-connector_2.12:10.4.1 \
  /opt/spark/work-dir/jobs/reports_mongo.py
```

Коллекции называются так же, как таблицы ClickHouse.

## 5. Проверка

PostgreSQL:

```bash
docker compose exec postgres psql -U postgres -d bigdata -c \
  "SELECT (SELECT count(*) FROM mock_data) src, (SELECT count(*) FROM fact_sales) fact"
```

ClickHouse (`docker compose exec clickhouse clickhouse-client --user student --password student_local_password -d bigdata`):

```sql
-- 1. Продукты: топ-10, выручка по категориям, рейтинг и отзывы
SELECT product_name, units_sold, revenue FROM report_product_sales WHERE units_rank <= 10 ORDER BY units_rank;
SELECT category, sum(revenue) FROM report_product_sales GROUP BY category;
SELECT product_name, rating, reviews FROM report_product_sales LIMIT 10;
-- 2. Клиенты
SELECT customer_name, total_spent FROM report_customer_sales WHERE spent_rank <= 10 ORDER BY spent_rank;
SELECT country, count() FROM report_customer_sales GROUP BY country ORDER BY 2 DESC;
SELECT customer_name, avg_check FROM report_customer_sales LIMIT 10;
-- 3. Время
SELECT year, month, revenue, avg_order_value, revenue_change_pct FROM report_sales_time ORDER BY year, month;
SELECT year, sum(revenue) FROM report_sales_time GROUP BY year;
-- 4. Магазины
SELECT store_name, revenue FROM report_store_sales WHERE revenue_rank <= 5 ORDER BY revenue_rank;
SELECT country, city, sum(revenue) FROM report_store_sales GROUP BY country, city;
-- 5. Поставщики
SELECT supplier_name, revenue FROM report_supplier_sales WHERE revenue_rank <= 5 ORDER BY revenue_rank;
SELECT country, sum(revenue) FROM report_supplier_sales GROUP BY country;
-- 6. Качество
SELECT product_name, rating FROM report_product_quality WHERE rating_rank_desc <= 10 ORDER BY rating_rank_desc;
SELECT product_name, rating FROM report_product_quality WHERE rating_rank_asc <= 10 ORDER BY rating_rank_asc;
SELECT product_name, reviews FROM report_product_quality WHERE reviews_rank <= 10 ORDER BY reviews_rank;
SELECT any(rating_sales_corr) FROM report_product_quality;
```

MongoDB:

```bash
docker compose exec mongodb mongosh -u student -p student_local_password \
  --authenticationDatabase admin bigdata --eval \
  'db.report_store_sales.find({revenue_rank: {$lte: 5}}).sort({revenue_rank: 1})'
```

Порты на хосте: PostgreSQL `5432`, ClickHouse HTTP `8124` / native `9001`, MongoDB `27017`.

## Допущения

- Все продажи в данных относятся к 2021 году, поэтому «годовой тренд» состоит из одной точки.
- `sale_total_price` в CSV не равна `price * quantity`, выручка считается по `sale_total_price`.
- Магазины и поставщики не имеют id в источнике, их ключ — хэш всех атрибутов.
