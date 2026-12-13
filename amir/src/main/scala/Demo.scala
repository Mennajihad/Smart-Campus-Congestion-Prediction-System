package amir

import java.time.LocalDateTime
import org.mongodb.scala.Document
import org.mongodb.scala.bson.BsonDateTime
import scala.util.Using

object Demo {
  import Campus._
  // The team's generator writes simple unquoted CSV values.
  private def csv(name: String): Vector[Array[String]] =
    Using.resource(scala.io.Source.fromFile(sys.env.getOrElse("CAMPUS_DATA", "data") +
      "/campus_" + name + ".csv", "UTF-8")) {
      _.getLines().drop(1).map(_.split(",", -1)).toVector
    }

  def windows(limit: Int = Int.MaxValue): Seq[Document] = {
    val locations = csv("locations").map(a => a(0) -> (a(1), a(2).toInt)).toMap
    val groups = csv("events").take(limit).distinctBy(_(0)).groupBy { event =>
      val epoch = LocalDateTime.parse(event(3)).atZone(zone).toInstant.toEpochMilli
      (epoch / 300000 * 300000, event(2))
    }
    val now = BsonDateTime(System.currentTimeMillis())
    groups.toVector.sortBy(_._1).map { case ((start, loc), events) =>
      val (name, cap) = locations(loc)
      val entries = events.count(_(4) == "ENTRY").toLong
      val exits = events.count(_(4) == "EXIT").toLong
      Document("location_id" -> loc, "location_name" -> name, "capacity" -> cap,
        "window_start" -> BsonDateTime(start), "window_end" -> BsonDateTime(start + 300000),
        "batch_id" -> 0L, "processed_at" -> now, "entry_count" -> entries,
        "exit_count" -> exits, "total_events" -> (entries + exits), "net_flow" -> (entries - exits),
        "entry_pressure_ratio" -> entries.toDouble / cap, "congestion_indicator" -> band(entries, cap))
    }
  }

  def run(store: Storage): Unit = {
    val rows = windows()
    val cutoff = java.time.Instant.ofEpochMilli(time(rows.last, "window_start"))
      .atZone(zone).toLocalDate.atTime(12, 30).atZone(zone).toInstant.toEpochMilli
    store.initialize()
    store.seed(rows.filter(time(_, "window_end") <= cutoff))
    val latest = store.load().groupBy(id).values.map(_.last)
    latest.foreach { r =>
      val estimate = math.max(0L, number(r, "occupancy") + number(r, "net_flow"))
      store.savePrediction(r, estimate, time(r, "window_end") + 300000, "Demo · repeat last net flow")
    }
    val verified = store.load()
    val current = verified.groupBy(id).values.map(_.last)
    require(current.size == latest.size && current.forall(_.contains("predicted_occupancy")),
      "Missing saved demo forecasts")
    println(s"Verified ${verified.size} windows and ${current.size} facility forecasts in MongoDB")
  }

  def main(args: Array[String]): Unit = Using.resource(client()) { c =>
    run(new Storage(c.getDatabase(database + "_demo")))
  }
}
