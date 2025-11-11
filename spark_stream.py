import logging
import uuid
from datetime import datetime
from cassandra.cluster import Cluster
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from pyspark.sql.functions import from_json, col, udf, lit, expr

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')


def create_keyspace(session):
    """
    Creates a keyspace in Cassandra (like a database in SQL)
    """
    session.execute(
        """
        CREATE KEYSPACE IF NOT EXISTS spark_keyspace
        WITH REPLICATION = { 'class' : 'SimpleStrategy', 'replication_factor' : 1 }
        """
    )
    logging.info("Keyspace created successfully.")


def create_table(session):
    """
    Creates the users table in Cassandra
    """
    session.execute(
        """
        DROP TABLE IF EXISTS spark_keyspace.created_users
        """
    )
    session.execute(
        """
        CREATE TABLE IF NOT EXISTS spark_keyspace.created_users (
            id TEXT PRIMARY KEY,
            first_name TEXT,
            last_name TEXT,
            gender TEXT,
            address TEXT,
            postcode TEXT,
            email TEXT,
            username TEXT,
            registered_date TEXT,
            phone TEXT,
            picture TEXT,
            dob TEXT
        )
        """
    )
    logging.info("Table created successfully.")


def create_spark_connection():
    """
    Creates and returns a Spark session configured for Kafka and Cassandra
    """
    s_conn = None
    try:
        s_conn = SparkSession.builder \
            .appName('SparkDataStreamingApp') \
            .master("local[*]") \
            .config("spark.hadoop.io.native.lib.available", "false") \
            .config('spark.jars.packages', 
                    'com.datastax.spark:spark-cassandra-connector_2.13:3.4.1,'
                    'org.apache.spark:spark-sql-kafka-0-10_2.13:3.4.1') \
            .config("spark.cassandra.connection.host", "localhost") \
            .config("spark.sql.streaming.checkpointLocation", "./spark_checkpoint") \
            .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true") \
            .getOrCreate()
        
        s_conn.sparkContext.setLogLevel("WARN")  # Changed to WARN to see more details
        logging.info("Spark session created successfully.")
    except Exception as e:
        logging.error(f"Error creating Spark session: {e}")

    return s_conn


def connect_to_kafka(spark_conn):
    """
    Connects to Kafka and returns a streaming DataFrame
    """
    spark_df = None
    try:
        spark_df = spark_conn \
            .readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "localhost:9092") \
            .option("subscribe", "users_created") \
            .option("startingOffsets", "earliest") \
            .option("failOnDataLoss", "false") \
            .option("maxOffsetsPerTrigger", "100") \
            .load()
        
        logging.info("Kafka dataframe created successfully.")
    except Exception as e:
        logging.error(f"Error creating Kafka dataframe: {e}")
    
    return spark_df


def create_cassandra_connection():
    """
    Creates and returns a Cassandra session
    """
    try:
        cluster = Cluster(['localhost'])
        session = cluster.connect()
        logging.info("Cassandra connection created successfully.")
        return session
    except Exception as e:
        logging.error(f'Could not connect to Cassandra due to {e}')   
        return None


def create_df_selection_from_kafka(spark_df):
    """
    Parses JSON data from Kafka and creates a structured DataFrame
    """
    # Define the schema matching your actual Kafka data
    schema = StructType([
        StructField("first_name", StringType(), True),
        StructField("last_name", StringType(), True),
        StructField("gender", StringType(), True),
        StructField("address", StringType(), True),
        StructField("postcode", StringType(), True),
        StructField("email", StringType(), True),
        StructField("dob", StringType(), True),
        StructField("registered_date", StringType(), True),
        StructField("phone", StringType(), True),
        StructField("picture", StringType(), True)
    ])

    # First, let's see the raw Kafka data
    raw_df = spark_df.selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)", "topic", "partition", "offset")
    
    # Parse JSON from Kafka message value
    sel = spark_df.selectExpr("CAST(value AS STRING) as value") \
        .select(from_json(col("value"), schema).alias("data")) \
        .select("data.*")
    
    # Create UDF for generating unique UUIDs per row
    uuid_udf = udf(lambda: str(uuid.uuid4()), StringType())
    
    # Generate unique UUID for each row and create username
    sel = sel.withColumn("id", uuid_udf()) \
        .withColumn("username", col("email"))
    
    # Ensure all fields are strings
    final_df = sel.select(
        "id",
        "first_name",
        "last_name",
        "gender",
        "address",
        col("postcode").cast(StringType()).alias("postcode"),
        "email",
        "username",
        "registered_date",
        "phone",
        "picture",
        "dob"
    )
    
    logging.info("DataFrame selection created successfully.")
    return final_df, raw_df


# Custom streaming query listener for better debugging
def process_batch(batch_df, batch_id):
    """
    Process each micro-batch - useful for debugging
    """
    logging.info(f"========== Processing Batch {batch_id} ==========")
    count = batch_df.count()
    logging.info(f"Batch {batch_id} contains {count} rows")
    
    if count > 0:
        # Show first few rows
        logging.info("Sample data from batch:")
        batch_df.show(5, truncate=False)
        
        # Write to Cassandra
        batch_df.write \
            .format("org.apache.spark.sql.cassandra") \
            .mode("append") \
            .option("keyspace", "spark_keyspace") \
            .option("table", "created_users") \
            .save()
        
        logging.info(f"Batch {batch_id} written to Cassandra successfully")
    else:
        logging.warning(f"Batch {batch_id} is empty!")


if __name__ == "__main__":
    # Step 1: Create Spark connection
    logging.info("Starting Spark Streaming application...")
    spark_connection = create_spark_connection()

    if spark_connection is not None:
        # Step 2: Connect to Kafka
        spark_df = connect_to_kafka(spark_connection)
        
        if spark_df is not None:
            # Step 3: Transform data
            selection_df, raw_df = create_df_selection_from_kafka(spark_df)
            
            logging.info("DataFrame Schema:")
            selection_df.printSchema()
            
            # Step 4: Connect to Cassandra
            session = create_cassandra_connection()

            if session is not None:
                # Step 5: Setup Cassandra keyspace and table
                create_keyspace(session)
                create_table(session)

                # Step 6: Start streaming data to Cassandra
                logging.info("Starting streaming queries...")

                # DEBUGGING QUERY 1: Show raw Kafka messages
                raw_query = (raw_df.writeStream
                    .format("console")
                    .option("truncate", "false")
                    .outputMode("append")
                    .trigger(processingTime='10 seconds')
                    .start())
                
                logging.info("Raw Kafka console query started")

                # DEBUGGING QUERY 2: Show parsed data
                console_query = (selection_df.writeStream
                    .format("console")
                    .option("truncate", "false")
                    .outputMode("append")
                    .trigger(processingTime='10 seconds')
                    .start())
                
                logging.info("Parsed data console query started")

                # MAIN QUERY: Write to Cassandra using foreachBatch for better control
                streaming_query = (selection_df.writeStream
                    .foreachBatch(process_batch)
                    .option('checkpointLocation', './cassandra_checkpoint')
                    .trigger(processingTime='10 seconds')
                    .start())

                logging.info("Cassandra streaming query started")
                
                # Monitor streaming progress
                import time
                try:
                    counter = 0
                    while streaming_query.isActive:
                        time.sleep(10)
                        counter += 1
                        
                        status = streaming_query.status
                        progress = streaming_query.recentProgress
                        
                        logging.info(f"===== Status Check #{counter} =====")
                        logging.info(f"Is active: {streaming_query.isActive}")
                        logging.info(f"Status message: {status.get('message', 'N/A')}")
                        logging.info(f"Data available: {status.get('isDataAvailable', False)}")
                        logging.info(f"Trigger active: {status.get('isTriggerActive', False)}")
                        
                        if progress and len(progress) > 0:
                            latest = progress[-1]
                            logging.info(f"Batch ID: {latest.get('batchId', 'N/A')}")
                            logging.info(f"Input rows: {latest.get('numInputRows', 0)}")
                            logging.info(f"Input rate: {latest.get('inputRowsPerSecond', 0)}")
                            logging.info(f"Processing rate: {latest.get('processedRowsPerSecond', 0)}")
                            
                            # Check for errors in sink
                            if 'sink' in latest:
                                logging.info(f"Sink info: {latest['sink']}")
                        else:
                            logging.warning("No progress data available - query may be stuck")
                            
                        # Check Cassandra row count
                        try:
                            result = session.execute("SELECT COUNT(*) FROM spark_keyspace.created_users")
                            row_count = result.one()[0]
                            logging.info(f"Current Cassandra row count: {row_count}")
                        except Exception as e:
                            logging.error(f"Error querying Cassandra: {e}")
                            
                except KeyboardInterrupt:
                    logging.info("Stopping streaming queries...")
                    streaming_query.stop()
                    console_query.stop()
                    raw_query.stop()
                    logging.info("Streaming stopped successfully.")