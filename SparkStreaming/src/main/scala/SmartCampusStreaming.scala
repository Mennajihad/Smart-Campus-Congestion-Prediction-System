
import java.util.Date

import com.mongodb.client.{MongoClients, MongoCollection}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.bson.Document

object SmartCampusStreaming {

  private val eventSchema = StructType(Seq(
    StructField("event_id", StringType, nullable = true),
    StructField("student_id", StringType, nullable = true),
    StructField("location_id", StringType, nullable = true),
    StructField("timestamp", StringType, nullable = true),
    StructField("event_type", StringType, nullable = true)
  ))

  def main(args: Array[String]): Unit = {

    val kafkaServers =
      sys.env.getOrElse("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:19092")

    val topic =
      sys.env.getOrElse("KAFKA_TOPIC", "campus_events")

    val mongoUri =
      sys.env.getOrElse("MONGODB_URI", "mongodb://127.0.0.1:27018")

    val mongoDb =
      sys.env.getOrElse("MONGODB_DATABASE", "smart_campus")

    val mongoCollection =
      sys.env.getOrElse("MONGODB_COLLECTION", "streaming_metrics")

    val locationsPath =
      sys.env.getOrElse("LOCATIONS_CSV", "../data/campus_locations.csv")

    val checkpoint =
      sys.env.getOrElse(
        "CHECKPOINT_LOCATION",
        "./checkpoint/smart-campus-stream"
      )

    val spark = SparkSession.builder()
      .appName("SmartCampusSparkStructuredStreaming")
      .master(sys.env.getOrElse("SPARK_MASTER", "local[*]"))
      .config("spark.sql.shuffle.partitions", "4")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val locations = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv(locationsPath)
      .select(
        col("location_id").cast(StringType),
        col("location_name").cast(StringType),
        col("capacity").cast(IntegerType)
      )

    // Read JSON messages from Kafka.
    val kafka = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", kafkaServers)
      .option("subscribe", topic)
      .option("startingOffsets", "latest")
      .option("failOnDataLoss", "false")
      .load()

    // Parse incoming JSON events.
    val parsed = kafka
      .selectExpr("CAST(value AS STRING) AS json_value")
      .select(from_json(col("json_value"), eventSchema).as("event"))
      .select("event.*")
      .withColumn(
        "event_time",
        to_timestamp(col("timestamp"), "yyyy-MM-dd'T'HH:mm:ss")
      )

    // Validate and normalize incoming events.
    val validEvents = parsed
      .withColumn("event_type", upper(trim(col("event_type"))))
      .filter(
        col("event_id").isNotNull &&
          col("student_id").isNotNull &&
          col("location_id").isNotNull &&
          col("event_time").isNotNull &&
          col("event_type").isin("ENTRY", "EXIT")
      )

      .withWatermark("event_time", "10 minutes")
      .dropDuplicatesWithinWatermark("event_id")


    val aggregated = validEvents
      .groupBy(
        window(col("event_time"), "5 minutes"),
        col("location_id")
      )
      .agg(
        sum(
          when(col("event_type") === "ENTRY", 1).otherwise(0)
        ).cast("long").as("entry_count"),

        sum(
          when(col("event_type") === "EXIT", 1).otherwise(0)
        ).cast("long").as("exit_count"),

        count(lit(1)).cast("long").as("total_events")
      )
      .withColumn(
        "net_flow",
        col("entry_count") - col("exit_count")
      )
      .withColumn("window_start", col("window.start"))
      .withColumn("window_end", col("window.end"))
      .drop("window")
      .join(locations, Seq("location_id"), "left")

      .withColumn(
        "entry_pressure_ratio",
        when(
          col("capacity") > 0,
          col("entry_count").cast("double") / col("capacity")
        ).otherwise(lit(null).cast("double"))
      )

      .withColumn(
        "congestion_indicator",
        when(col("entry_pressure_ratio") >= 0.75, "HIGH")
          .when(col("entry_pressure_ratio") >= 0.40, "MEDIUM")
          .otherwise("LOW")
      )
      .withColumn("processed_at", current_timestamp())

    val query = aggregated.writeStream
      .outputMode("update")
      .option("checkpointLocation", checkpoint)
      .foreachBatch { (batchDF: DataFrame, batchId: Long) =>

        if (!batchDF.isEmpty) {

          val rows = batchDF.collect()

          val client = MongoClients.create(mongoUri)

          try {
            val collection: MongoCollection[Document] =
              client.getDatabase(mongoDb)
                .getCollection(mongoCollection)

            rows.foreach { row =>

              val windowStart =
                Date.from(
                  row.getAs[java.sql.Timestamp]("window_start").toInstant
                )

              val windowEnd =
                Date.from(
                  row.getAs[java.sql.Timestamp]("window_end").toInstant
                )

              val processedAt =
                Date.from(
                  row.getAs[java.sql.Timestamp]("processed_at").toInstant
                )

              val doc = new Document()
                .append("batch_id", Long.box(batchId))
                .append("location_id", row.getAs[String]("location_id"))
                .append("location_name", row.getAs[String]("location_name"))
                .append("capacity", row.getAs[java.lang.Integer]("capacity"))
                .append("entry_count", Long.box(row.getAs[Long]("entry_count")))
                .append("exit_count", Long.box(row.getAs[Long]("exit_count")))
                .append("total_events", Long.box(row.getAs[Long]("total_events")))
                .append("net_flow", Long.box(row.getAs[Long]("net_flow")))
                .append(
                  "entry_pressure_ratio",
                  row.getAs[java.lang.Double]("entry_pressure_ratio")
                )
                .append(
                  "congestion_indicator",
                  row.getAs[String]("congestion_indicator")
                )
                .append("window_start", windowStart)
                .append("window_end", windowEnd)
                .append("processed_at", processedAt)

              // Stable key makes update-mode writes idempotent.
              val filter = new Document(
                "location_id",
                row.getAs[String]("location_id")
              ).append("window_start", windowStart)

              collection.replaceOne(
                filter,
                doc,
                new com.mongodb.client.model.ReplaceOptions().upsert(true)
              )
            }

            println(
              s"MongoDB: wrote ${rows.length} aggregated rows from batch $batchId"
            )

          } finally {
            client.close()
          }
        }
      }
      .start()

    println(
      s"Spark Streaming started. Kafka=$kafkaServers, topic=$topic"
    )

    query.awaitTermination()
  }
}
