from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, TimestampType
from config import configuration

def main():
    # 1. Initialize Spark Session with required Kafka and AWS JARs
    spark = SparkSession.builder.appName("SmartCityStreaming") \
        .config("spark.jars.packages",
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
                "org.apache.hadoop:hadoop-aws:3.3.1,"
                "com.amazonaws:aws-java-sdk-bundle:1.11.469") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.hadoop.fs.s3a.access.key", configuration.get('AWS_ACCESS_KEY')) \
        .config("spark.hadoop.fs.s3a.secret.key", configuration.get('AWS_SECRET_KEY')) \
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", 
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider") \
        .getOrCreate()
 
    spark.sparkContext.setLogLevel('WARN')

    # 2. Define Schemas (Keeping your schemas exactly as they were)
    vehicleSchema = StructType([
        StructField("id", StringType(), True),
        StructField("deviceId", StringType(), True),
        StructField("timestamp", TimestampType(), True),
        StructField("location", StringType(), True),
        StructField("speed", DoubleType(), True),
        StructField("direction", StringType(), True),
        StructField("make", StringType(), True),
        StructField("model", StringType(), True),
        StructField("year", IntegerType(), True),
        StructField("fuelType", StringType(), True)
    ])

    gpsSchema = StructType([
        StructField("id", StringType(), True),
        StructField("deviceId", StringType(), True),
        StructField("timestamp", TimestampType(), True),
        StructField("speed", DoubleType(), True),
        StructField("direction", StringType(), True),
        StructField("vehicleType", StringType(), True)
    ])

    trafficSchema = StructType([
        StructField("id", StringType(), True),
        StructField("deviceId", StringType(), True),
        StructField("cameraId", StringType(), True),
        StructField("location", StringType(), True),
        StructField("timestamp", TimestampType(), True),
        StructField("snapshot", StringType(), True)
    ])

    weatherSchema = StructType([
        StructField("id", StringType(), True),
        StructField("deviceId", StringType(), True),
        StructField("location", StringType(), True),
        StructField("timestamp", TimestampType(), True),
        StructField("temperature", DoubleType(), True),
        StructField("weatherCondition", StringType(), True),
        StructField("precipitation", DoubleType(), True),
        StructField("windSpeed", DoubleType(), True),
        StructField("humidity", IntegerType(), True),
        StructField("airQualityIndex", DoubleType(), True)
    ])

    emergencySchema = StructType([
        StructField("id", StringType(), True),
        StructField("deviceId", StringType(), True),
        StructField("incidentId", StringType(), True),
        StructField("type", StringType(), True),
        StructField("timestamp", TimestampType(), True),
        StructField("location", StringType(), True),
        StructField("status", StringType(), True),
        StructField("description", StringType(), True)
    ])

    # 3. Helper Function to Read Kafka Topics with Watermarking
    def read_kafka_topic(topic, schema):
        return (spark.readStream
                .format('kafka')
                .option('kafka.bootstrap.servers', 'localhost:9092')
                .option('subscribe', topic)
                .option('startingOffsets', 'earliest')
                .load()
                .selectExpr('CAST(value AS STRING)')
                .select(from_json(col('value'), schema).alias('data'))
                .select('data.*')
                .withWatermark("timestamp", "2 minutes")) # Handle late-arriving data

    # 4. Stream Writer Function
    def streamWriter(input_df, checkpointFolder, output_path):
        return (input_df.writeStream
            .format('parquet')
            .option('checkpointLocation', checkpointFolder)
            .option('path', output_path)
            .outputMode('append')
            .start())
    
    # 5. Create DataFrames for each topic
    vehicle_df = read_kafka_topic('vehicle_data', vehicleSchema)
    gps_df = read_kafka_topic('gps_data', gpsSchema)
    traffic_df = read_kafka_topic('traffic_data', trafficSchema)
    weather_df = read_kafka_topic('weather_data', weatherSchema)
    emergency_df = read_kafka_topic('emergency_data', emergencySchema)

    # 6. Execute Sinks (Writing to S3)
    # Ensure this bucket name matches yours exactly!
    bucket = "s3a://spark-streaming-data-engineering-project"

    query1 = streamWriter(vehicle_df, f"{bucket}/checkpoints/vehicle_data", f"{bucket}/data/vehicle_data")
    query2 = streamWriter(gps_df, f"{bucket}/checkpoints/gps_data", f"{bucket}/data/gps_data")
    query3 = streamWriter(traffic_df, f"{bucket}/checkpoints/traffic_data", f"{bucket}/data/traffic_data")
    query4 = streamWriter(weather_df, f"{bucket}/checkpoints/weather_data", f"{bucket}/data/weather_data")
    query5 = streamWriter(emergency_df, f"{bucket}/checkpoints/emergency_data", f"{bucket}/data/emergency_data")

    # Keep the streaming running until termination
    query5.awaitTermination()

if __name__ == "__main__":
    main()