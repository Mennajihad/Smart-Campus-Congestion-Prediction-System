package amir

import org.mongodb.scala.Document
import org.mongodb.scala.bson.{BsonInt64, BsonString}
import scala.concurrent.Await
import scala.concurrent.duration._

object Checks {
  import Campus._
  def main(args: Array[String]): Unit = {
    val rows = Demo.windows()
    assert(rows.map(number(_, "total_events")).sum == 10000)
    assert(rows.map(key).distinct.size == rows.size)
    val estimates = derive(rows.reverse)
    val grouped = estimates.groupBy(id)
    assert(grouped.size == 8 && grouped.values.forall(rs => number(rs.last,"occupancy") == 0))
    assert(Seq(39,40,75).map(band(_,100)) == Seq("LOW","MEDIUM","HIGH"))
    assert(band(1,0) == "UNKNOWN")
    assert(derive(Seq(rows.head + ("net_flow" -> BsonInt64(-1)))).head("occupancy").isNull)
    assert(Dashboard.render(Nil,"",None).contains("No stored windows"))
    val row = estimates.head
    val forecast = Document("source_processed_at" -> row("processed_at"),
      "target" -> row("window_end"), "predicted_occupancy" -> 150L,
      "predicted_level" -> "HIGH", "model" -> "<test>")
    assert(attach(row,Some(forecast - "source_processed_at")) == row)
    val alert = Dashboard.render(Seq(attach(row,Some(forecast))), "", None)
    assert(alert.contains("Expected crowding") && alert.contains("&lt;test&gt;"))
    val html = Dashboard.render(estimates,"L05",None)
    assert(html.contains("Student Services") && html.contains("<svg") &&
      !html.contains("data-location=\"L01\"") && html.contains("Unavailable"))
    assert(html.contains("data-location=\"L05\"") && html.contains("Entries") && html.contains("Exits"))
    assert(Dashboard.render(estimates,"",None).sliding(14).count(_ == "data-location=") == 8)
    assert(Dashboard.page(false,true,html,replay=true).contains("Synthetic replay"))
    assert(!Dashboard.page(true,true,html).contains("http-equiv"))
    assert(Dashboard.page(false,false,html).contains("http-equiv"))
    println(s"Offline checks passed · ${rows.size} windows · ${grouped.size} facilities")
    if (args.contains("--mongo")) live(rows.take(100))
    args.find(_.startsWith("--replay=")).foreach(arg => verifyReplay(arg.stripPrefix("--replay=").toInt))
  }

  // Compare an isolated, completed prefix of the bundled producer's ordered CSV
  // with the actual Spark upserts. Never seed the replay database from this test.
  def verifyReplay(limit: Int): Unit = scala.util.Using.resource(client()) { mongo =>
    require(limit > 0)
    val actual = new Storage(mongo.getDatabase(database + "_replay")).load()
    val expected = derive(Demo.windows(limit)).map(r => key(r) -> r).toMap
    require(actual.nonEmpty && actual.size == expected.size,
      s"Expected ${expected.size} Spark windows, got ${actual.size}")
    for (row <- actual; field <- Seq("entry_count","exit_count","total_events","net_flow",
                                    "capacity","occupancy","congestion_indicator","location_name","window_end")) {
      require(row(field) == expected(key(row))(field), s"Mismatch: ${key(row)} $field")
    }
    println(s"Verified ${actual.size} Spark windows, ${actual.map(number(_,"total_events")).sum} unique events")
  }

  def live(rows: Seq[Document]): Unit = scala.util.Using.resource(client()) { mongo =>
    val db = mongo.getDatabase("amir_test_" + java.util.UUID.randomUUID() + "_demo")
    val store = new Storage(db)
    try {
      store.initialize()
      assert(store.load().isEmpty)
      store.seed(rows)
      store.seed(rows)
      val saved = store.load()
      assert(saved.size == rows.size)
      val r = saved.last
      store.savePrediction(r,200,time(r,"window_end")+300000,"fixture")
      store.saveBloom("fixture",Document("duplicates" -> 2))
      assert(store.latestBloom.nonEmpty)
      assert(Dashboard.render(store.load(),"",store.latestBloom).contains("Expected crowding"))
      println("Live MongoDB checks passed")
    } finally Await.result(db.drop().toFuture(), 15.seconds)
  }
}
