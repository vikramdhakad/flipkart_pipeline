from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, desc, asc, to_date, to_timestamp, when, now, lit, avg, current_date, coalesce, trim, regexp_replace, year, month, current_timestamp
from pyspark.sql.types import IntegerType, DoubleType, StringType, BooleanType
from logging_config import get_logger
from dotenv import load_dotenv
import os
import datetime

logger = get_logger(__name__)

load_dotenv(dotenv_path=".env")

CHK_ENV = os.getenv("ENV")

class Transform():
    def __init__(self):
        # self.df = df
        self.spark = self.start_spark_session()

    # def start_spark_session(self):
    #     if CHK_ENV == 'LOCAL':
    #         spark = SparkSession.builder \
    #             .appName("Local_transform") \
    #             .master("local[*]") \
    #             .getOrCreate()
    #         logger.info("Spark Session created for local system")
    #     elif CHK_ENV == 'PROD':
    #         spark = SparkSession.builder \
    #             .appName("Prod_transform") \
    #             .config("spark.serializer","org.apache.spark.serializer.KryoSerializer") \
    #             .config("spark.sql.adaptive.enabled","true") \
    #             .config("spark.sql.shuffle.partitions","200") \
    #             .getOrCreate()
    #         logger.info("Spark Session created for production servers")
            
    #     return spark

    def start_spark_session(self):

        aws_key = os.getenv("AWS_ACCESS_KEY")
        aws_secret = os.getenv("AWS_SECRET_KEY")
        # aws_region = os.getenv("AWS_DEFAULT_REGION")

        if not aws_key or not aws_secret:
            raise ValueError("AWS credentials not found in .env file")

        builder = SparkSession.builder.appName("Flipkart_Pipeline")

        # ⭐ S3 SUPPORT (MOST IMPORTANT)
        builder = builder.config(
            "spark.jars.packages",
            "org.apache.hadoop:hadoop-aws:3.3.4,"
            "com.amazonaws:aws-java-sdk-bundle:1.12.262"
        )

        builder = builder.config("spark.hadoop.fs.s3a.impl",
                                "org.apache.hadoop.fs.s3a.S3AFileSystem")
        # builder = builder.config("spark.hadoop.fs.s3a.path.style.access", "true")
        builder = builder.config("spark.hadoop.fs.s3a.connection.ssl.enabled", "true")

        # ⭐ AWS CREDENTIALS (.env se)
        builder = builder.config(
            "spark.hadoop.fs.s3a.access.key",
            os.getenv("AWS_ACCESS_KEY")
        )
        builder = builder.config(
            "spark.hadoop.fs.s3a.secret.key",
            os.getenv("AWS_SECRET_KEY")
        )
        # builder = builder.config(
        #     "spark.hadoop.fs.s3a.endpoint",
        #     "s3.amazonaws.com"
        # )
        builder = builder.config(
            "spark.hadoop.fs.s3a.endpoint",
            "s3.ap-south-1.amazonaws.com"
        )

        builder = builder.config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
        )

        # LOCAL vs PROD
        if CHK_ENV == "LOCAL":
            spark = builder.master("local[*]").getOrCreate()
            logger.info("Spark Session created for LOCAL")
        else:
            spark = builder \
                .config("spark.serializer","org.apache.spark.serializer.KryoSerializer") \
                .config("spark.sql.adaptive.enabled","true") \
                .config("spark.sql.shuffle.partitions","200") \
                .getOrCreate()
            logger.info("Spark Session created for PROD")

        return spark

    def data_read(self):

        now = datetime.datetime.now()

        year = now.strftime("%Y")
        month = now.strftime("%m")
        day = now.strftime("%d")
        # time_part = now.strftime("%H%M%S")

        key = f"s3a://scrape-data-store-s3/raw_data/year={year}/month={month}/day={day}"

        # path = "s3a://scrape-data-store-s3/raw_data/year=2026/month=05/day=20"
        path = key
        df = self.spark.read.parquet(path)
        return df
    
    def data_clean(self, df):
        df = df.dropDuplicates()

        df = df.na.drop(subset=["product","price"])
        df = df.fillna({"rating":0, "review":0})

        # df = df.withColumn("price", regexp_replace("price", "₹|,", ""))
        # df = df.withColumn("price", regexp_replace("price", ",", ""))
        # df = df.withColumn("price", col("price").cast(DoubleType()))
        df = df.withColumn(
            "price",
            regexp_replace(col("price"), "₹|,", "").cast(DoubleType())
        )
        logger.info("Cleaned the price column")

        # df = df.withColumn("review", regexp_replace("review", ",", ""))
        # df = df.withColumn("review", regexp_replace("review", "(", ""))
        # df = df.withColumn("review", regexp_replace("review", ")", ""))
        # df = df.withColumn("review", col("review").cast(IntegerType()))
        df = df.withColumn(
            "review",
            regexp_replace(col("review"), "[^0-9]", "").cast(IntegerType())
        )
        logger.info("Cleaned the review column")
        df = df.withColumn("etl_date", current_date())
        df = df.withColumn("etl_timestamp", current_timestamp())
        df = df.withColumn("year", year("etl_date"))
        df = df.withColumn("month", month("etl_date"))

        return df
    
    def transformed_data(self, df):
        logger.info("Writing processed data to silver layer")
        
        now = datetime.datetime.now()

        year = now.strftime("%Y")
        month = now.strftime("%m")
        day = now.strftime("%d")
        # time_part = now.strftime("%H%M%S")

        key = f"s3a://scrape-data-store-s3/processed_data/year={year}/month={month}/day={day}/"
        # output_path = "s3a://scrape-data-store-s3/processed_data/flipkart_earphones/"
        output_path = key
        df = df.repartition(4)

        df.write \
            .mode("append") \
            .partitionBy("year","month") \
            .parquet(output_path)
        logger.info("Data successfully written to S3")
        
    def run(self):
        df = self.data_read()
        df = self.data_clean(df)
        self.transformed_data(df)
        logger.info("Data Transfomed and data stored in new data lake.")