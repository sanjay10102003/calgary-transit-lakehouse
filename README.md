# Calgary Transit Live

How late is Calgary Transit, really? This project pulls Calgary Transit's real-time GPS feed every 30
seconds, compares each bus and train against the published schedule, and works out how late it was at
every stop. Everything after ingestion runs on Databricks. On top of the finished tables sits a small AI
agent that answers questions about the data in plain English.

![Dashboard](docs/dashboard.png)

From the first evening of data (Oct 16, 2026): 20,430 stop arrivals measured across 124 routes,
74.5% on time (1 min early to 5 min late), average delay 2.15 min. Route 302 was the least reliable
that evening at about 19% on time, though that's a small sample. The numbers update hourly as more data
comes in.

## How it works

```
Calgary Open Data (GTFS-realtime, protobuf)
        |
        |  poller.py - polls every 30 s, decodes, writes 5-min gzipped JSON batches
        v
Unity Catalog Volume (landing)
        |
        |  Auto Loader
        v
Bronze   raw feed tables, plus the static schedule (one table per GTFS file, per version)
        |
        v
Silver   cleaned vehicle positions (+ quarantine), latest stop predictions (MERGE),
         schedule expanded to every trip/stop/day, stop events with actual vs scheduled time
        |
        v
Gold     fact_stop_event, fact_trip_summary, route/stop/date/time dimensions,
         dashboard aggregates, data quality results
        |
        v
Agent    plain-English question -> LLM writes read-only Spark SQL -> answer from the Gold tables
```

An hourly Databricks job runs the five notebooks in order. The poller runs outside Databricks because
Free Edition doesn't allow outbound internet from serverless compute, so something else has to fetch the
feed and land files.

### Ingestion

`poller/poller.py` fetches vehicle positions, trip updates and alerts, decodes the protobuf with
`gtfs-realtime-bindings`, and buffers one JSON line per entity. Every 5 minutes it writes a gzipped file
per feed and uploads it to the Volume through the Databricks Files API. Batching matters here: one file
per poll would be about 8,600 small files a day.

Files go to a local spool folder first and are only deleted after the upload succeeds, so if the
network or Databricks is down nothing is lost. Polls where the feed timestamp hasn't changed are skipped.

### Bronze

Auto Loader with an explicit schema. The entity itself is stored as a raw JSON string, so if Calgary
Transit adds fields, Bronze doesn't break. Parsing happens in Silver. Runs with `availableNow`, so each
job run picks up only new files and exits.

### Silver

- **Positions:** parsed, deduplicated on (vehicle, timestamp) with a 30-minute watermark (the feed repeats a
  vehicle's last ping when it hasn't moved), and checked against rules like "inside Calgary" and
  "timestamp not in the future". Failures go to a quarantine table with a reason instead of being dropped.
- **Predictions:** trip updates are exploded to one row per upcoming stop, and a MERGE keeps only the newest
  prediction per trip and stop.
- **Schedule:** every schedule zip is kept as a version with valid-from/valid-to dates (SCD type 2), then
  expanded using `calendar.txt` and `calendar_dates.txt` into one row per service date, trip and stop.
  GTFS times can go past 24:00 (`25:30:00` = 1:30 AM next day), so those are converted carefully into UTC.
- **Stop events:** for each scheduled stop, the actual arrival time comes from one of two methods:
  1. the last arrival prediction seen before the stop dropped out of the feed
  2. the GPS ping closest to the stop, within 75 m

  The two agree within a minute about 75% of the time, which I use as a sanity check on both.

To avoid comparing every ping with every stop, coordinates are bucketed into ~100 m grid cells and each
stop is copied into its 9 surrounding cells. The spatial match becomes a normal join on (trip, cell),
and the haversine distance is only computed for nearby pairs.

The last two service days are recomputed on every run (`replaceWhere`), which handles late data and
makes reruns safe.

### Gold

A small star schema (`fact_stop_event` at one row per trip per stop, plus route, stop, date and time
dimensions) and pre-aggregated tables for the dashboard.

## Ask it questions (the agent)

The dashboard answers the questions I thought of. The agent answers the ones I didn't. You type a
question like "Which 5 routes had the worst average delay?" and it works out the SQL, runs it on the
Gold tables, and replies with the numbers and the table it used.

```
Which 5 routes had the worst average delay?

[step 1] list_tables
[step 2] run_sql

| Route | Avg Delay (min) |
|-------|-----------------|
| 151   | 12.42           |
| 152   | 10.49           |
| 131   | 10.13           |
| 699   | 9.57            |
| 414   | 9.41            |

Source: workspace.transit_gold.agg_route_scorecard
```

### How it works

It's a plain Python loop with no agent framework, so every step is visible:

1. The question goes to the model along with two tools.
2. The model picks a tool. `list_tables` returns every Gold table with its columns. `run_sql` runs one
   Spark SQL query.
3. My code runs the tool and sends the result back to the model.
4. The model either calls another tool or writes the final answer. The loop stops there.

The model is GPT-OSS 120B, hosted by Databricks and called through the workspace's OpenAI-compatible
client, so the notebook needs no outside account or API key. The loop doesn't depend on the model: the
same code works with any model in the workspace that has tool calling turned on.

### Guardrails

The model writes the SQL, so the code decides what is allowed to run:

- **Read-only.** One statement only, and it has to start with `SELECT` or `WITH`. Words like `DROP`,
  `DELETE`, `UPDATE` and `INSERT` are rejected, even if they appear inside a longer query.
- **Row limit.** Every query is wrapped in a `LIMIT 200`, so the model can't pull a whole fact table into
  its context.
- **Step cap.** At most 6 tool calls per question, so it can't loop forever.
- **Errors go back to the model.** If the SQL fails or is rejected, the model sees the message and gets
  to fix the query and retry. Most mistakes are fixed this way without me doing anything.

### Evaluation

To see how good it really is, I wrote 20 questions. Each one has a "truth" SQL query that I can read and
trust. The test runs the agent, then checks that the values from the truth query appear in its answer.
Whole numbers have to match exactly; decimals can be off by 0.06.

| Level | Count | Examples |
|---|---|---|
| Easy | 6 | one table, one number or name: "How many stops are in dim_stop?" |
| Medium | 8 | filters, grouping, ordering: "Among stops with at least 500 arrivals, which has the highest average delay?" |
| Harder | 6 | joins and thresholds: "What is the full name of the route with the highest average delay?" |

**Result: 20 of 20 correct.** The automatic check first scored 18 of 20. I read the two "failures" by hand
and both answers were right (see below).

This is a small test that I wrote myself, so treat the score with care. Most questions are
single-table lookups, the questions name the tables fairly clearly, and I haven't tried vague or
multi-step questions yet. The agent also only reads the Gold schema.

## Things that broke along the way

- **The documented feed URL is dead.** Every GTFS directory I checked lists
  `transitdata.calgary.ca/ctransit/*.pb`, which just times out. The feeds now live behind
  `data.calgary.ca/download/<dataset-id>/...`.
- **Truncated downloads.** The portal sometimes serves the file while it's being rewritten, and the
  protobuf won't parse. The poller now waits a few seconds and re-downloads.
- **Delays of -56 years.** The plausible-delay check flagged about 1,200 arrivals averaging -29 million
  minutes. The feed sends `arrival.time = 0` when it only knows the delay, and 0 converts to 1970. Treating
  non-positive times as missing and falling back to scheduled time plus delay fixed it, and recovered
  ~500 arrivals that had been thrown away.
- **Out-and-back routes.** Buses pass within 75 m of stops they serve later in the same trip (the other side
  of the road), which showed up as arrivals 30-50 minutes early. Geo matches now have to fall within
  20 minutes early to 90 minutes late of the scheduled time.
- **Spark won't nest `explode()` inside arithmetic**, which my first version of the grid join did.
- **Correct answers marked wrong.** Two evaluation questions asked for a date. The model wrote the dates
  with a non-breaking hyphen (a look-alike of `-`), so my plain text match missed them. The agent was
  right and my checker was wrong. The checker now swaps those characters for a normal hyphen before
  comparing, and also accepts forms like "November 30, 2026".
- **Looking in the wrong catalog.** On Free Edition my own tables are in the `workspace` catalog, not
  `main`. `main` only held a demo schema, so the agent had nothing to query until I pointed it at
  `workspace.transit_gold`.

## Data quality

Each run appends to `transit_gold.dq_results`. After the first evening:

| Check | Pass rate |
|---|---|
| Vehicle positions passing validation | 99.99% |
| Delays within -30 to +120 min | 89%, before the fix above |
| GPS and prediction methods agree within 60 s | 75% |
| Scheduled stops with a detected arrival | 24% (low because most trips were only partly observed) |

## Running it

You need a Databricks workspace (Free Edition works) and a personal access token.

```bash
python3 -m venv .venv && .venv/bin/pip install -r poller/requirements.txt
cp .env.example .env        # fill in DATABRICKS_HOST and DATABRICKS_TOKEN
set -a; source .env; set +a
```

Create the schemas and Volume by running `notebooks/00_setup.sql`, then:

```bash
.venv/bin/python poller/poller.py --check    # checks credentials and that the Volume exists
.venv/bin/python poller/poller.py --static   # uploads the schedule
./poller/run_poller.sh                       # starts polling (leave this running)

.venv/bin/python tools/deploy_notebooks.py   # copies notebooks into the workspace
.venv/bin/python tools/create_job.py         # creates the hourly job and starts a run
```

There's also a `databricks.yml` if you'd rather deploy with Asset Bundles. Dashboard queries are in
`dashboards/dashboard_queries.sql`.

### Running the agent

Once the Gold tables exist, the agent runs inside Databricks, so there is nothing to install on your
machine and no API key to set.

1. Import `notebooks/transit_agent.py` into your workspace (Workspace, three dots, Import).
2. In the first settings cell, set `CATALOG` and `SCHEMA` to where your Gold tables live
   (`workspace` and `transit_gold` here).
3. Run the cells from the top. The model cell tests the connection and prints which model it is using.
4. Ask a question: `print(ask("Which routes were late yesterday?"))`
5. To run the evaluation, run the last cell. It takes about three minutes and prints the score and any
   failures.

The model has to support tool calling. In your workspace, AI Gateway lists which models do.

## Layout

```
poller/       real-time ingestion (runs on any machine with Python)
notebooks/    the Databricks pipeline (00 to 06), shared config, and the agent notebook (transit_agent)
tools/        scripts that deploy notebooks and create the job through the REST API
dashboards/   SQL behind the dashboard
docs/         screenshots and notes
```

## Stack

Databricks (serverless, Unity Catalog), Delta Lake, PySpark, Structured Streaming, Auto Loader,
Spark SQL, Lakeflow Jobs, AI/BI dashboards, Python, Protocol Buffers, LLM tool calling (GPT-OSS 120B on
Databricks model serving).

Data from City of Calgary Open Data under the Open Government Licence – City of Calgary. Not affiliated
with Calgary Transit.