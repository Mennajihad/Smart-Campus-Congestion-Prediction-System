package amir

import org.mongodb.scala._
import org.mongodb.scala.model.{IndexOptions, ReplaceOptions}
import org.mongodb.scala.model.Indexes.ascending
import org.mongodb.scala.bson.{BsonDateTime, BsonInt64, BsonNull, BsonString, BsonValue}
import scala.concurrent.Await
import scala.concurrent.duration._

object Campus {
  val database = sys.env.getOrElse("MONGODB_DATABASE", "smart_campus")
  val collection = sys.env.getOrElse("MONGODB_COLLECTION", "streaming_metrics")
  val zone = java.time.ZoneId.of(sys.env.getOrElse("CAMPUS_TIMEZONE", "Asia/Jerusalem"))
  def client(): MongoClient = MongoClient(sys.env.getOrElse("MONGODB_URI",
    "mongodb://127.0.0.1:27017"))
  def band(n: Long, capacity: Long): String =
    if (capacity <= 0 || n < 0) "UNKNOWN"
    else if (n >= capacity * .75) "HIGH"
    else if (n >= capacity * .4) "MEDIUM" else "LOW"

  def number(d: Document, field: String): Long =
    d.get(field).filter(_.isNumber).map(_.asNumber.longValue).getOrElse(-1L)
  def text(d: Document, field: String): String =
    d.get(field).filter(_.isString).map(_.asString.getValue).getOrElse("—")
  def id(d: Document): String = d("location_id").asString.getValue
  def time(d: Document, field: String): Long = d(field).asDateTime.getValue
  def key(d: Document): Document =
    Document("location_id" -> id(d), "window_start" -> d("window_start"))

  def derive(input: Seq[Document]): Seq[Document] = {
    val totals = scala.collection.mutable.Map.empty[String, Long].withDefaultValue(0L)
    input.sortBy(time(_, "window_start")).map { row =>
      val loc = id(row)
      totals(loc) += row("net_flow").asNumber.longValue
      val n = totals(loc)
      val value: BsonValue = if (n < 0) BsonNull() else BsonInt64(n)
      row + ("occupancy" -> value) +
        ("occupancy_level" -> BsonString(band(n, number(row, "capacity"))))
    }
  }

  def attach(row: Document, prediction: Option[Document]): Document =
    prediction.filter(p => p.get("source_processed_at").exists(t =>
      row.get("processed_at").contains(t))).fold(row) { p =>
      Seq("predicted_occupancy", "predicted_level", "model", "target")
        .foldLeft(row)((r, k) => r + (k -> p(k)))
    }
}

final class Storage(db: MongoDatabase) {
  import Campus._
  private val windows = db.getCollection(collection)
  private val occupancy = db.getCollection("occupancy")
  private val predictions = db.getCollection("predictions")
  private val bloom = db.getCollection("bloom_results")
  private def waitFor[T](result: Observable[T]): Seq[T] =
    Await.result(result.toFuture(), 25.seconds)
  private def read(c: MongoCollection[Document]): Seq[Document] =
    waitFor(c.find().projection(Document("_id" -> 0)))
  def hasWindows: Boolean = waitFor(windows.find().limit(1)).nonEmpty
  def initialize(): Unit = {
    waitFor(db.runCommand(Document("ping" -> 1)))
    for (c <- Seq(windows, occupancy, predictions)) {
      waitFor(c.createIndex(ascending("location_id", "window_start"), IndexOptions().unique(true)))
      waitFor(c.createIndex(ascending("window_start")))
    }
    waitFor(bloom.createIndex(ascending("processed_at")))
  }

  private def upsert(c: MongoCollection[Document], rows: Seq[Document]): Unit =
    rows.grouped(500).foreach { group =>
      val writes = group.map(r => org.mongodb.scala.model.ReplaceOneModel(
        key(r), r, ReplaceOptions().upsert(true)))
      waitFor(c.bulkWrite(writes))
    }

  private[amir] def seed(rows: Seq[Document]): Unit = {
    require(db.name.endsWith("_demo"), "Only demo databases accept CSV imports")
    upsert(windows, rows)
  }

  def savePrediction(row: Document, count: Long, target: Long, model: String,
                     results: Document = Document()): Unit = {
    require(count >= 0 && target > time(row, "window_end"))
    val prediction = key(row) ++ Document("predicted_occupancy" -> count,
      "predicted_level" -> band(count, number(row, "capacity")), "model" -> model,
      "target" -> BsonDateTime(target), "source_processed_at" -> row("processed_at"),
      "results" -> results)
    upsert(predictions, Seq(prediction))
  }

  def saveBloom(runId: String, results: Document): Unit = {
    val filter = Document("_id" -> runId)
    waitFor(bloom.replaceOne(filter, filter ++ Document("results" -> results,
      "processed_at" -> BsonDateTime(System.currentTimeMillis())), ReplaceOptions().upsert(true)))
  }

  def latestBloom: Option[Document] =
    waitFor(bloom.find().sort(Document("processed_at" -> -1)).limit(1)).headOption

  def load(): Seq[Document] = synchronized {
    val rows = derive(read(windows))
    val stored = read(occupancy).map(r => key(r) -> r).toMap
    upsert(occupancy, rows.filterNot(r => stored.get(key(r)).contains(r)))
    val forecasts = read(predictions).map(r => key(r) -> r).toMap
    rows.map(r => attach(r, forecasts.get(key(r))))
  }
}
