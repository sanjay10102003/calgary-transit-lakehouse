# Databricks notebook source
# MAGIC %md
# MAGIC ## Follow one trip through every layer
# MAGIC Picks one trip that has plenty of data and shows what it looks like in Bronze, Silver and Gold.
# MAGIC Run it top to bottom and read each output.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

from pyspark.sql import functions as F

# a trip with lots of detected arrivals
pick = (spark.table(f"{GOLD}.fact_stop_event")
        .groupBy("service_date", "trip_id", "route_id").count()
        .orderBy(F.desc("count")).first())
TRIP, DAY, ROUTE = pick.trip_id, pick.service_date, pick.route_id
print(f"trip {TRIP} on route {ROUTE}, {DAY}, {pick['count']} arrivals")

# COMMAND ----------

# MAGIC %md ### 1. Landing: the raw file the poller uploaded
# MAGIC One gzipped JSON-lines file per feed every 5 minutes. Each line is one entity from the feed.

# COMMAND ----------

f = spark.table(f"{BRONZE}.raw_vehicle_positions").select("_source_file").first()[0]
print(f)
print(spark.read.text(f).first()[0][:800])

# COMMAND ----------

# MAGIC %md ### 2. Bronze: raw_vehicle_positions
# MAGIC Same as the file, as a Delta table. entity_json is still untouched text.

# COMMAND ----------

display(spark.table(f"{BRONZE}.raw_vehicle_positions")
        .where(F.col("entity_json").contains(f'"trip_id": "{TRIP}"'))
        .orderBy("feed_ts").limit(5))

# COMMAND ----------

# MAGIC %md ### 3. Bronze: raw_trip_updates
# MAGIC One trip update holds predictions for every stop the bus hasn't reached yet.

# COMMAND ----------

row = (spark.table(f"{BRONZE}.raw_trip_updates")
       .where(F.col("entity_json").contains(f'"trip_id": "{TRIP}"'))
       .orderBy("feed_ts").first())
print(row.feed_ts)
print(row.entity_json[:1500])

# COMMAND ----------

# MAGIC %md ### 4. Bronze: the schedule for this trip (gtfs_stop_times, raw strings)

# COMMAND ----------

display(spark.table(f"{BRONZE}.gtfs_stop_times").where(F.col("trip_id") == TRIP)
        .orderBy(F.col("stop_sequence").cast("int")).limit(10))

# COMMAND ----------

# MAGIC %md ### 5. Silver: vehicle_positions
# MAGIC Parsed into columns, duplicates removed. Watch the bus move: lat/lon change every ~30 s.

# COMMAND ----------

display(spark.table(f"{SILVER}.vehicle_positions").where((F.col("trip_id") == TRIP) & (F.col("service_date") == DAY))
        .select("event_ts", "vehicle_id", "lat", "lon", "speed_mps", "current_status", "stop_id")
        .orderBy("event_ts").limit(15))

# COMMAND ----------

# MAGIC %md ### 6. Silver: quarantine (rows that failed checks, any trip)

# COMMAND ----------

display(spark.table(f"{SILVER}.quarantine_vehicle_positions").select("dq_reason", "vehicle_id", "lat", "lon", "event_ts", "poll_ts").limit(10))

# COMMAND ----------

# MAGIC %md ### 7. Silver: stop_predictions
# MAGIC After the MERGE: one row per stop, holding the last prediction we saw. n_updates = how many times it changed.

# COMMAND ----------

display(spark.table(f"{SILVER}.stop_predictions").where((F.col("trip_id") == TRIP) & (F.col("service_date") == DAY))
        .select("stop_sequence", "stop_id", "predicted_arrival_ts", "arrival_delay_s", "first_seen_ts", "last_seen_ts", "n_updates")
        .orderBy("stop_sequence").limit(15))

# COMMAND ----------

# MAGIC %md ### 8. Silver: scheduled_stop_times
# MAGIC The timetable turned into real timestamps (UTC) for this date.

# COMMAND ----------

display(spark.table(f"{SILVER}.scheduled_stop_times").where((F.col("trip_id") == TRIP) & (F.col("service_date") == DAY))
        .select("stop_sequence", "stop_id", "stop_lat", "stop_lon", "scheduled_arrival_ts")
        .orderBy("stop_sequence").limit(15))

# COMMAND ----------

# MAGIC %md ### 9. Silver: stop_events
# MAGIC Scheduled vs actual for each stop. pred_ts and geo_ts are the two methods side by side.

# COMMAND ----------

display(spark.table(f"{SILVER}.stop_events").where((F.col("trip_id") == TRIP) & (F.col("service_date") == DAY))
        .select("stop_sequence", "stop_id", "scheduled_arrival_ts", "actual_arrival_ts", "delay_s",
                "detection_method", "pred_ts", "geo_ts", F.round("geo_dist_m", 1).alias("geo_dist_m"), "on_time")
        .orderBy("stop_sequence"))

# COMMAND ----------

# MAGIC %md ### 10. Gold: fact_stop_event (local time, minutes)

# COMMAND ----------

display(spark.table(f"{GOLD}.fact_stop_event").where((F.col("trip_id") == TRIP) & (F.col("service_date") == DAY))
        .select("stop_sequence", "stop_id", "scheduled_arrival_local", "actual_arrival_local",
                F.round("delay_min", 1).alias("delay_min"), "on_time", "is_late", "detection_method")
        .orderBy("stop_sequence"))

# COMMAND ----------

# MAGIC %md ### 11. Gold: the trip summarised, and its route on the scorecard

# COMMAND ----------

display(spark.table(f"{GOLD}.fact_trip_summary").where((F.col("trip_id") == TRIP) & (F.col("service_date") == DAY)))
display(spark.table(f"{GOLD}.agg_route_scorecard").where(F.col("route_id") == ROUTE))
