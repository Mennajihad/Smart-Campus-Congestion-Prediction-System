package amir

import java.net.{InetSocketAddress, URLDecoder}
import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant
import java.time.format.DateTimeFormatter
import com.sun.net.httpserver.HttpServer
import org.mongodb.scala.Document
import scala.util.control.NonFatal

object Dashboard {
  import Campus._
  private val formatter = DateTimeFormatter.ofPattern("dd MMM yyyy HH:mm").withZone(zone)
  private def escape(s: String): String = s.replace("&", "&amp;").replace("<", "&lt;")
    .replace(">", "&gt;").replace("'", "&#39;").replace("\"", "&quot;")
  private val css = scala.util.Using.resource(
    scala.io.Source.fromResource("campus.css"))(_.mkString)
  private val icons = Map(
    "campus" -> "M2 8L12 3L22 8V10H2ZM5 12V18M10 12V18M14 12V18M19 12V18M2 21H22",
    "people" -> "M2 20V18Q2 14 9 14T16 18V20M9 11A4 4 0 1 1 9 3A4 4 0 1 1 9 11M16 4Q22 7 16 10M18 14Q22 15 22 20",
    "alert" -> "M12 3L22 21H2ZM12 10V14M12 17V17.2",
    "gauge" -> "M3 18A10 10 0 1 1 21 18ZM12 15L17 9",
    "chart" -> "M2 18L9 11L13 15L22 6M15 6H22V13",
    "in" -> "M5 5L19 19M6 19H19V6",
    "out" -> "M5 19L19 5M6 5H19V18",
    "refresh" -> "M21 10A9 9 0 1 0 20 17M21 4V10H15",
    "food" -> "M4 3V8Q4 13 8 13T12 8V3M8 3V21M20 3Q15 4 16 14H20M20 3V21",
    "book" -> "M12 6Q7 3 2 5V19Q7 17 12 20Q17 17 22 19V5Q17 3 12 6V20",
    "screen" -> "M2 4H22V17H2ZM12 17V21M7 21H17")
  private def icon(name: String) =
    s"""<svg class="icon" viewBox="0 0 24 24" fill="none" stroke="currentColor"
      stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">
      <path d="${icons(name)}"/></svg>"""
  private def count(n: Long) = if (n < 0) "—" else n.toString
  private def stamp(d: Document, field: String) =
    formatter.format(Instant.ofEpochMilli(time(d,field)))
  private def badge(b: String) = s"<span class='badge ${escape(b)}'>${escape(b)}</span>"
  private def kpi(symbol: String, name: String, value: String, subtitle: String, tone: String = "") =
    s"""<article class="card"><div class="label">${icon(symbol)}$name</div>
      <div class="value $tone">$value</div><small>$subtitle</small></article>"""
  private def meter(value: Double, tone: String) =
    s"<div class='track $tone'><div style='width:${value.min(100).max(0)}%'></div></div>"

  private def facility(r: Document): String = {
    val n = number(r,"occupancy")
    val cap = number(r,"capacity")
    val percent = if (n < 0 || cap <= 0) None else Some(100.0 * n / cap)
    val name = escape(text(r,"location_name"))
    val tone = escape(text(r,"occupancy_level"))
    val symbol = if (name.contains("Cafeteria")) "food" else if (name.contains("Library")) "book"
      else if (name.contains("Labs")) "screen" else if (name.contains("Services")) "people" else "campus"
    val forecast = if (!r.contains("target")) "Unavailable" else
      s"""${badge(text(r,"predicted_level"))} · ${stamp(r,"target")} · ${escape(text(r,"model"))}"""
    val anchor = java.net.URLEncoder.encode(id(r), UTF_8)
    s"""<article class="card facility" data-location="${escape(id(r))}">
      <div class="row"><div class="symbol">${icon(symbol)}</div>
      <div class="title"><h3>$name</h3><small>${escape(id(r))} · ${stamp(r,"window_end")}</small></div>${badge(tone)}</div>
      <div class="row people"><div><strong>${count(n)}</strong><span> / ${count(cap)} capacity</span></div>
      <b class="percent $tone">${percent.map(v => f"$v%.1f%%").getOrElse("—")}</b></div>
      ${meter(percent.getOrElse(0.0),tone)}
      <div class="flow">
      <div><small>${icon("in")}Entries</small><strong>${count(number(r,"entry_count"))}</strong></div>
      <div><small>${icon("out")}Exits</small><strong>${count(number(r,"exit_count"))}</strong></div>
      <div><small>${icon("chart")}Predicted</small><strong>${count(number(r,"predicted_occupancy"))}</strong></div></div>
      <div class="row meta">Entry pressure · ${escape(text(r,"congestion_indicator"))}
      <a href="#history-$anchor">History ↗</a></div><small>Forecast · $forecast</small></article>"""
  }

  private def analytics(groups: Seq[(String,Seq[Document])]): String = {
    val history = groups.flatMap(_._2).filter(number(_,"occupancy") >= 0)
    val hours = history.groupBy(r => Instant.ofEpochMilli(time(r,"window_end")).atZone(zone).getHour)
      .toSeq.sortBy(_._1).map { case (h,rs) => h -> (rs.map(number(_,"occupancy")).sum.toDouble / rs.size) }
    val max = hours.map(_._2).maxOption.getOrElse(0.0)
    val width = 600.0 / hours.size.max(1)
    val bars = hours.zipWithIndex.map { case ((h,avg),i) =>
      val x = (i + .5)*width
      val height = if (max > 0) 145*avg/max else 0.0
      val w = (width*.64).min(58)
      val label = f"$h%02d"
      s"""<rect class="${if(avg==max) "peak" else ""}" x="${x-w/2}" y="${175-height}" width="$w" height="$height" rx="4">
        <title>$label:00 · ${f"$avg%.2f"} people</title></rect>
        <text x="$x" y="${165-height}">${f"$avg%.1f"}</text><text x="$x" y="198">$label</text>"""
    }.mkString
    val distribution = Seq("LOW","MEDIUM","HIGH").map { b =>
      val size = history.count(text(_,"occupancy_level")==b)
      s"""<div class="row">${badge(b)}<b>$size</b></div>${meter(100.0*size/history.size.max(1),b)}"""
    }.mkString
    val trends = groups.map { case (loc,rs) =>
      val values = rs.filter(number(_,"occupancy")>=0)
      val maxN = values.map(number(_,"occupancy")).maxOption.getOrElse(-1L)
      val start = time(rs.head,"window_end")
      val span = (time(rs.last,"window_end")-start).max(1L)
      val points = values.map { r =>
        val x = 900L*(time(r,"window_end")-start)/span
        val y = 115L-110L*number(r,"occupancy")/maxN.max(1L)
        s"$x,$y"
      }.mkString(" ")
      s"""<details id="history-${java.net.URLEncoder.encode(loc, UTF_8)}">
        <summary>${escape(text(rs.last,"location_name"))}<span>Peak ${count(maxN)} ＋</span></summary>
        <svg class="chart" viewBox="0 0 900 120" aria-label="Occupancy history">
        <polyline points="$points" fill="none" stroke="#e5bf80" stroke-width="2"/></svg>
        <div class="row dim">${stamp(rs.head,"window_end")}<span>${stamp(rs.last,"window_end")}</span></div></details>"""
    }.mkString
    s"""<h2 class="heading" id="analytics">Activity analysis</h2><div class="analytics">
      <article class="card"><h3>Occupancy by hour</h3><small>Mean people per recorded window · $zone</small>
      <svg class="chart" viewBox="0 0 600 210" text-anchor="middle" aria-label="Hourly occupancy">$bars</svg></article>
      <article class="card distribution"><h3>Congestion distribution</h3><small>Recorded facility windows</small>$distribution</article>
      </div><h2 class="heading">Occupancy history</h2>$trends"""
  }

  def render(all: Seq[Document], selected: String, bloom: Option[Document]): String = {
    if (all.isEmpty) return """<article class="card empty"><h2>No stored windows yet</h2>
      <p>Start the producer and Spark stream, or explore the synthetic CSV demo.</p>
      <a class="primary button" href="/?demo=1">Open CSV demo →</a></article>"""
    val groups = all.groupBy(id).toSeq.sortBy(_._1)
    val visible = groups.filter(g => selected.isEmpty || selected == g._1)
    val options = groups.map { case (loc,rs) =>
      s"""<option value="${escape(loc)}" ${if(loc==selected) "selected" else ""}>${escape(text(rs.last,"location_name"))}</option>"""
    }.mkString
    val picker = s"""<select aria-label="Filter facilities" name="facility" onchange="this.form.submit()">
      <option value="">All facilities</option>$options</select>"""
    if (visible.isEmpty) return picker + "<p>Facility unavailable.</p>"
    val latest = visible.map(_._2.last)
    val total = if(latest.forall(number(_,"occupancy")>=0)) latest.map(number(_,"occupancy")).sum else -1L
    val capacity = if(latest.forall(number(_,"capacity")>0)) latest.map(number(_,"capacity")).sum else 0L
    val peak = Seq("HIGH","MEDIUM","LOW").find(b => latest.exists(r =>
      text(r,"predicted_level")==b)).getOrElse("—")
    val warnings = latest.filter(r => text(r,"occupancy_level")=="HIGH" || text(r,"predicted_level")=="HIGH")
    val alerts = warnings.map { r =>
      val reason = if (text(r,"predicted_level")=="HIGH") "Expected crowding" else "High occupancy"
      s"<p class='note'>$reason · ${escape(text(r,"location_name"))}</p>"
    }.mkString
    val status = band(total,capacity)
    val forecasts = latest.count(_.contains("predicted_occupancy"))
    val evaluation = bloom.map(d => s"<details><summary>Latest Bloom evaluation</summary><pre>${escape(d.toJson())}</pre></details>").getOrElse("")
    val scope = if(selected.isEmpty) "Campus overview" else escape(text(latest.head,"location_name"))
    s"""<div class="hero row"><div><div class="eyebrow">Operations center</div><h1>$scope</h1>
      <p class="dim">Latest window ends ${stamp(latest.maxBy(time(_,"window_end")),"window_end")} · $zone</p></div>
      $picker</div><section class="kpis">
      ${kpi("campus","Facilities",latest.size.toString,"Monitored locations")}
      ${kpi("people","Occupancy",count(total),if(capacity>0) s"of $capacity places" else "Capacity unknown")}
      ${kpi("gauge","Congestion",status,"Overall occupancy",status)}
      ${kpi("chart","Predicted",peak,forecasts match {
        case 0 => "No forecast available"
        case 1 => "One facility forecast"
        case n => s"Highest of $n forecasts"
      },if(peak=="—") "" else peak)}
      ${kpi("alert","Active alerts",warnings.size.toString,"High now or forecast",if(warnings.nonEmpty) "HIGH" else "")}
      </section>$alerts${if(total<0) "<p class='note'>Negative balance detected. Check event history.</p>" else ""}
      <div class="heading row" id="facilities"><h2>Facility monitoring</h2><small>Entries and exits · latest 5 min per facility</small></div>
      <section class="grid">${latest.map(facility).mkString}</section>${analytics(visible)}$evaluation"""
  }

  def page(demo: Boolean, paused: Boolean, content: String, replay: Boolean = false,
           updated: String = "—"): String = {
    val seconds = sys.env.get("REFRESH_SECONDS").flatMap(_.toIntOption).filter(_>0).getOrElse(15)
    val refresh = if(paused) "" else s"<meta http-equiv='refresh' content='$seconds'>"
    val mode = if(demo) "demo" else if(replay) "replay" else "stream"
    val label = if(demo) "CSV demo" else if(replay) "Kafka replay" else "Spark stream"
    val source = if(demo) "Synthetic CSV demo · illustrative forecasts only"
      else if(replay) "Synthetic replay · team producer → Kafka → Spark → MongoDB"
      else "Spark output · the bundled producer uses synthetic events"
    s"""<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">$refresh
      <title>Smart Campus · $label</title><style>$css</style></head><body id="overview">
      <header><div class="wrap"><div class="brand"><span class="logo">${icon("campus")}</span>Smart Campus</div>
      <nav><a class="active" href="#overview">Overview</a><a href="#facilities">Facilities</a><a href="#analytics">Analytics</a></nav>
      <div class="tools"><span class="mode"><i class="dot"></i>$label</span><small>Last update<br>$updated</small>
      <button class="primary" type="submit" form="filters">${icon("refresh")}Refresh</button></div></div></header>
      <main class="wrap"><form id="filters" method="get">
      <div class="row heading"><div class="actions"><select name="source" aria-label="Data source" onchange="this.form.facility && (this.form.facility.value='');this.form.submit()">
      <option value="stream" ${if(mode=="stream") "selected" else ""}>Spark stream</option>
      <option value="replay" ${if(replay) "selected" else ""}>Kafka replay</option>
      <option value="demo" ${if(demo) "selected" else ""}>CSV demo</option></select>
      <span class="dim">$source</span></div>
      <label><input type="checkbox" name="pause" value="1" onchange="this.form.submit()" ${if(paused) "checked" else ""}> Pause ${seconds}s refresh</label></div>
      $content</form><footer>Estimated occupancy assumes complete history and zero initial occupancy. Entry pressure counts entries only.
      LOW below 40% · MEDIUM from 40% · HIGH from 75%.</footer></main>
      <script>
      function showSection(){
        const hash=location.hash||'#overview';
        const el=document.getElementById(hash.slice(1));
        if(el && el.tagName==='DETAILS'){el.open=true;el.scrollIntoView()}
        document.querySelectorAll('nav a').forEach(a=>a.classList.toggle('active',a.hash===hash));
      }
      addEventListener('hashchange',showSection);showSection();
      </script></body></html>"""
  }

  def main(args: Array[String]): Unit = {
    val mongo = client()
    val stores = Seq("", "_demo", "_replay").map(s => s -> new Storage(mongo.getDatabase(database+s))).toMap
    val server = HttpServer.create(new InetSocketAddress(sys.env.getOrElse("BIND_ADDRESS","127.0.0.1"),8501), 0)
    server.setExecutor(java.util.concurrent.Executors.newFixedThreadPool(4))
    server.createContext("/", exchange => {
      val uri = exchange.getRequestURI
      val params = Option(uri.getRawQuery).getOrElse("").split("&").flatMap { item =>
        item.split("=",2) match {
          case Array(k,v) => Some(k -> URLDecoder.decode(v, UTF_8))
          case _ => None
        }
      }.toMap
      val demo = params.contains("demo") || params.get("source").contains("demo")
      val replay = !demo && params.get("source").contains("replay")
      val (status, body) = if (uri.getPath == "/health") (200, "ok") else try {
        val showReplay = replay || (!demo && !params.contains("source") &&
          !stores("").hasWindows && stores("_replay").hasWindows)
        val store = stores(if(demo) "_demo" else if(showReplay) "_replay" else "")
        store.initialize()
        val rows = store.load()
        val updated = rows.maxByOption(time(_,"processed_at")).map(stamp(_,"processed_at")).getOrElse("—")
        val content = render(rows, params.getOrElse("facility",""), store.latestBloom)
        (200, page(demo, params.contains("pause"), content, showReplay, updated))
      } catch {
        case NonFatal(e) =>
          System.err.println(e.getClass.getSimpleName)
          (503, page(demo, params.contains("pause"), "<article>Data unavailable. Check MongoDB, indexes and window fields.</article>", replay))
      }
      val bytes = body.getBytes(UTF_8)
      exchange.getResponseHeaders.set("Content-Type","text/html; charset=utf-8")
      exchange.sendResponseHeaders(status, bytes.length)
      try exchange.getResponseBody.write(bytes) finally exchange.close()
    })
    sys.addShutdownHook { server.stop(0); mongo.close() }
    server.start()
    println("Smart Campus listening on http://localhost:8501 · CSV demo at /?demo=1")
    // Keep sbt runMain alive until the operator stops the server.
    new java.util.concurrent.CountDownLatch(1).await()
  }
}

object Health {
  def main(args: Array[String]): Unit =
    scala.util.Using.resource(scala.io.Source.fromURL("http://127.0.0.1:8501/health")) {
      source => require(source.mkString == "ok")
    }
}
