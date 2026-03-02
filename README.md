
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

Посчитать revenue = qty * price

```
```

Объединить orders с users и products

```
```


Посчитать метрики по (city, product_id, product_name):
- orders_cnt (кол-во заказов)
- qty_sum (сумма qty)
- revenue_sum (сумма revenue)

```
```


Для каждого города выбрать Top-2 товара по revenue_sum используя Window

```
```
