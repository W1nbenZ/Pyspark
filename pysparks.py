from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# 3. Создаем SparkSession
spark = SparkSession.builder.appName("ProductsCategories").getOrCreate()

# 4. Данные
products = [(1, "Хлеб"), (2, "Молоко"), (3, "Сыр"), (4, "Яблоко")]
categories = [(1, "Еда"), (2, "Молочные продукты")]
product_categories = [(1, 1), (2, 1), (2, 2), (3, 2)]

# 5. Создаем датафреймы
products_df = spark.createDataFrame(products, ["id", "name"])
categories_df = spark.createDataFrame(categories, ["id", "name"])
product_categories_df = spark.createDataFrame(product_categories, ["product_id", "category_id"])

# 6. Метод для получения всех пар продукт – категория
def product_category_pairs(products_df, categories_df, product_categories_df):
    return (
        products_df
        .join(product_categories_df, products_df.id == product_categories_df.product_id, "left")
        .join(categories_df, product_categories_df.category_id == categories_df.id, "left")
        .select(
            products_df["name"].alias("product_name"),
            categories_df["name"].alias("category_name")
        )
    )

# 7. Вызываем метод
result_df = product_category_pairs(products_df, categories_df, product_categories_df)

# 8. Показываем результат
result_df.show(truncate=False)