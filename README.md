
Цель задания:

1) Научиться собирать простую витрину на основе нескольких таблиц (users, orders, products) в PySpark.
2) Освоить вычисление производной метрики revenue = qty * price и агрегирование по нескольким ключам (city, product_id, product_name).
3) Отработать объединение датафреймов по ключам (join) и вычисление Top‑N по группе с использованием оконных функций.
4)Научиться сохранять результаты в формате Parquet в файловое хранилище (S3 или HDFS) с режимом overwrite и повторно читать данные для проверки.
5) Отработать базовые требования к оформлению кода и репозитория при работе с PySpark‑ноутбуками (Zeppelin).

Для запуска проекта мможно использовать готовый docker-образ:

```
docker-compose up -d
```

###### Инфра
Jupyter-notebook
http://localhost:8888

Minio
http://localhost:9001/

Создание DataFrame

```
users = spark.createDataFrame(
    [
        ("u1", "Berlin"),
        ("u2", "Berlin"),
        ("u3", "Munich"),
        ("u4", "Hamburg"),
    ],
    ["user_id", "city"]
)

orders = spark.createDataFrame(
    [
        ("o1", "u1", "p1", 2, 10.0),
        ("o2", "u1", "p2", 1, 30.0),
        ("o3", "u2", "p1", 1, 10.0),
        ("o4", "u2", "p3", 5, 7.0),
        ("o5", "u3", "p2", 3, 30.0),
        ("o6", "u3", "p3", 1, 7.0),
        ("o7", "u4", "p1", 10, 10.0),
    ],
    ["order_id", "user_id", "product_id", "qty", "price"]
)

products = spark.createDataFrame(
    [
        ("p1", "Ring VOLA"),
        ("p2", "Ring POROG"),
        ("p3", "Ring TISHINA"),
    ],
    ["product_id", "product_name"]
)
```


Посчитать revenue = qty * price

```
orders.groupBy("product_id").agg(F.sum(F.col("qty") * F.col("price")).alias("revenue")).show()

+----------+-------+
|product_id|revenue|
+----------+-------+
|        p1|  130.0|
|        p2|  120.0|
|        p3|   42.0|
+----------+-------+
```

Объединить orders с users и products

```
df = orders.join(products, "product_id", "right").join(users, "user_id", "right")

+-------+----------+--------+---+-----+------------+-------+
|user_id|product_id|order_id|qty|price|product_name|   city|
+-------+----------+--------+---+-----+------------+-------+
|     u1|        p2|      o2|  1| 30.0|  Ring POROG| Berlin|
|     u1|        p1|      o1|  2| 10.0|   Ring VOLA| Berlin|
|     u2|        p3|      o4|  5|  7.0|Ring TISHINA| Berlin|
|     u2|        p1|      o3|  1| 10.0|   Ring VOLA| Berlin|
|     u3|        p3|      o6|  1|  7.0|Ring TISHINA| Munich|
|     u3|        p2|      o5|  3| 30.0|  Ring POROG| Munich|
|     u4|        p1|      o7| 10| 10.0|   Ring VOLA|Hamburg|
+-------+----------+--------+---+-----+------------+-------+
```


Посчитать метрики по (city, product_id, product_name):
- orders_cnt (кол-во заказов)
- qty_sum (сумма qty)
- revenue_sum (сумма revenue)

```
# Получаем количество заказов по городам
df.groupBy("city").agg(F.count("order_id").alias("orders_cnt")).show()

+-------+----------+
|   city|orders_cnt|
+-------+----------+
| Berlin|         4|
|Hamburg|         1|
| Munich|         2|
+-------+----------+

# Получаем количество заказов по id продукта
df.groupBy("product_id").agg(F.count("order_id").alias("orders_cnt")).show()

+----------+----------+
|product_id|orders_cnt|
+----------+----------+
|        p2|         2|
|        p1|         3|
|        p3|         2|
+----------+----------+

# Получаем количество заказов по имени продукта
df.groupBy("product_name").agg(F.count("order_id")).show()

+------------+---------------+
|product_name|count(order_id)|
+------------+---------------+
|   Ring VOLA|              3|
|Ring TISHINA|              2|
|  Ring POROG|              2|
+------------+---------------+

# Получаем количество суммарно (штук) для каждого города
df.groupBy("city").agg(F.sum("qty").alias("qty_sum")).show()

+-------+-------+
|   city|qty_sum|
+-------+-------+
| Berlin|      9|
|Hamburg|     10|
| Munich|      4|
+-------+-------+

# Получаем количество суммарно (штук) для каждого id продукта
df.groupBy("product_id").agg(F.sum("qty").alias("qty_sum")).show()

+----------+-------+
|product_id|qty_sum|
+----------+-------+
|        p2|      4|
|        p1|     13|
|        p3|      6|
+----------+-------+

# Получаем количество суммарно (штук) для каждого имени продукта
df.groupBy("product_name").agg(F.sum("qty").alias("qty_sum")).show()

+------------+-------+
|product_name|qty_sum|
+------------+-------+
|   Ring VOLA|     13|
|Ring TISHINA|      6|
|  Ring POROG|      4|
+------------+-------+


```


Для каждого города выбрать Top-2 товара по revenue_sum используя Window

```
df = df.withColumn("revenue", F.col("qty") * F.col("price"))

+-------+----------+--------+---+-----+------------+-------+-------+
|user_id|product_id|order_id|qty|price|product_name|   city|revenue|
+-------+----------+--------+---+-----+------------+-------+-------+
|     u1|        p2|      o2|  1| 30.0|  Ring POROG| Berlin|   30.0|
|     u1|        p1|      o1|  2| 10.0|   Ring VOLA| Berlin|   20.0|
|     u2|        p3|      o4|  5|  7.0|Ring TISHINA| Berlin|   35.0|
|     u2|        p1|      o3|  1| 10.0|   Ring VOLA| Berlin|   10.0|
|     u3|        p3|      o6|  1|  7.0|Ring TISHINA| Munich|    7.0|
|     u3|        p2|      o5|  3| 30.0|  Ring POROG| Munich|   90.0|
|     u4|        p1|      o7| 10| 10.0|   Ring VOLA|Hamburg|  100.0|
+-------+----------+--------+---+-----+------------+-------+-------+
```
