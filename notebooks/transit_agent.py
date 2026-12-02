# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Transit Insights Agent (Databricks-hosted model)
# MAGIC Ask a question in plain English. A model hosted in Databricks reads your Calgary Transit tables and answers.
# MAGIC Run the cells from top to bottom. No outside API key is needed.

# COMMAND ----------

# MAGIC %pip install -U databricks-sdk openai

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# STEP 1: Tell the notebook where your tables are.
# Change these two names to match YOUR tables.
CATALOG = "workspace"       
SCHEMA = "transit_gold"     


# COMMAND ----------

# STEP 2: Connect to the Databricks-hosted model.
from databricks.sdk import WorkspaceClient

client = WorkspaceClient().serving_endpoints.get_open_ai_client()


CANDIDATES = ["databricks-gpt-oss-120b", "system.ai.gpt-oss-120b"]
MODEL = None
for name in CANDIDATES:
    try:
        client.chat.completions.create(
            model=name, messages=[{"role": "user", "content": "Say OK"}], max_tokens=100)
        MODEL = name
        print("Using model:", name)
        break
    except Exception as e:
        print(f"{name} did not work: {str(e)[:200]}")
if MODEL is None:
    raise RuntimeError("No model worked. Copy the messages above and send them to Claude.")

# COMMAND ----------

# STEP 3: Safety check. The agent can only read data, never change it.
import re

BLOCKED = {"insert", "update", "delete", "drop", "alter", "create", "merge",
           "truncate", "grant", "revoke", "call", "copy", "optimize", "vacuum",
           "replace", "set", "use", "refresh", "msck", "restore"}
MAX_ROWS = 200

class UnsafeSQL(ValueError):
    pass

def check_and_limit(sql):
    cleaned = sql.strip().rstrip(";").strip()
    if not cleaned:
        raise UnsafeSQL("Empty query.")
    if ";" in cleaned:
        raise UnsafeSQL("Only one statement is allowed.")
    no_comments = re.sub(r"--[^\n]*|/\*.*?\*/", " ", cleaned, flags=re.S)
    no_strings = re.sub(r"'(?:[^']|'')*'", "''", no_comments)
    words = re.findall(r"[a-zA-Z_]+", no_strings.lower())
    if not words or words[0] not in {"select", "with"}:
        raise UnsafeSQL("Only SELECT queries are allowed.")
    bad = BLOCKED.intersection(words)
    if bad:
        raise UnsafeSQL("Blocked keyword(s): " + ", ".join(sorted(bad)))
    return f"SELECT * FROM ({cleaned}) AS agent_q LIMIT {MAX_ROWS}"

# COMMAND ----------

# STEP 4: The two tools the model can use.
import json

def tool_list_tables():
    out = {}
    tables = spark.sql(f"SHOW TABLES IN {CATALOG}.{SCHEMA}").collect()
    for t in tables:
        name = t["tableName"]
        cols = spark.sql(f"DESCRIBE TABLE {CATALOG}.{SCHEMA}.{name}").collect()
        out[f"{CATALOG}.{SCHEMA}.{name}"] = [
            f'{c["col_name"]} ({c["data_type"]})'
            for c in cols if c["col_name"] and not c["col_name"].startswith("#")
        ]
    return json.dumps(out)

def tool_run_sql(query):
    safe = check_and_limit(query)
    rows = [r.asDict() for r in spark.sql(safe).collect()]
    return json.dumps(rows, default=str)[:20000]

def run_tool(name, args):
    """Returns (output, is_error). Errors go back to the model so it can fix its SQL."""
    try:
        if name == "list_tables":
            return tool_list_tables(), False
        if name == "run_sql":
            return tool_run_sql(args["query"]), False
        return f"Unknown tool: {name}", True
    except UnsafeSQL as e:
        return f"Rejected by safety check: {e}", True
    except Exception as e:
        return f"Error: {e}", True

TOOLS = [
    {"type": "function", "function": {
        "name": "list_tables",
        "description": "List tables and columns available in the transit schema.",
        "parameters": {"type": "object", "properties": {}}}},
    {"type": "function", "function": {
        "name": "run_sql",
        "description": "Run one read-only Spark SQL SELECT query. Max 200 rows returned.",
        "parameters": {"type": "object",
                       "properties": {"query": {"type": "string"}},
                       "required": ["query"]}}},
]

SYSTEM = f"""You are a data analyst for Calgary Transit data in Databricks.
Tables live in {CATALOG}.{SCHEMA}. Call list_tables first if you do not know the columns.
Write Spark SQL and always use full table names ({CATALOG}.{SCHEMA}.table).
Use run_sql to get facts. Never guess numbers.
If a query fails, read the error and fix the SQL.
Keep the final answer short, with the key numbers, and say which table(s) you used."""

# COMMAND ----------

# STEP 5: The agent loop. This is the "agentic" part.
MAX_STEPS = 6

def text_of(content):
    """Some models return a list of blocks. Keep only the text."""
    if content is None:
        return ""
    if isinstance(content, str):
        return content
    return "".join(b.get("text", "") for b in content
                   if isinstance(b, dict) and b.get("type") == "text")

def ask(question, show_steps=True):
    messages = [{"role": "system", "content": SYSTEM},
                {"role": "user", "content": question}]
    for step in range(MAX_STEPS):
        resp = client.chat.completions.create(
            model=MODEL, messages=messages, tools=TOOLS, max_tokens=3000)
        msg = resp.choices[0].message
        calls = msg.tool_calls or []

        if not calls:
            return text_of(msg.content)

        messages.append({
            "role": "assistant",
            "content": text_of(msg.content),
            "tool_calls": [{"id": c.id, "type": "function",
                            "function": {"name": c.function.name,
                                         "arguments": c.function.arguments}}
                           for c in calls],
        })
        for c in calls:
            try:
                args = json.loads(c.function.arguments or "{}")
            except json.JSONDecodeError:
                args = {}
            output, is_error = run_tool(c.function.name, args)
            if show_steps:
                print(f"[step {step + 1}] {c.function.name}: {json.dumps(args)[:300]}")
                if is_error:
                    print("   ->", output[:300])
            messages.append({"role": "tool", "tool_call_id": c.id, "content": output})
    return "I could not finish within the step limit. Try a narrower question."

# COMMAND ----------

# STEP 6: Ask a question!
print(ask("Which 5 routes had the worst average delay?"))

# COMMAND ----------

# ===== EVALUATION CELL =====
# Paste this into a NEW cell at the bottom of your notebook and run it.
# It needs the earlier cells (STEP 1 to STEP 5) to have run already.
#
# How it works:
#  1. Each test has a question and a "truth" SQL query that YOU can read and trust.
#  2. The agent answers the question in plain English.
#  3. The code checks if the correct values from the truth query appear in the answer.
#  4. You then read the FAIL cases yourself. Some may be formatting issues, not wrong answers.

import re, time, datetime
import pandas as pd
from decimal import Decimal

CATALOG, SCHEMA = "workspace", "transit_gold"
G = f"{CATALOG}.{SCHEMA}"

TESTS = [
    # ---- EASY: one table, one number or name ----
    ("Which route has the highest average delay (avg_delay_min) in the route scorecard? Give the route_short_name.",
     f"SELECT route_short_name, ROUND(avg_delay_min,2) FROM {G}.agg_route_scorecard ORDER BY avg_delay_min DESC LIMIT 1"),
    ("How many routes appear in the route scorecard?",
     f"SELECT COUNT(DISTINCT route_id) FROM {G}.agg_route_scorecard"),
    ("What is the total number of arrivals across all routes in the route scorecard?",
     f"SELECT SUM(arrivals) FROM {G}.agg_route_scorecard"),
    ("How many stops are in dim_stop?",
     f"SELECT COUNT(*) FROM {G}.dim_stop"),
    ("How many different service dates are in agg_daily_trend?",
     f"SELECT COUNT(DISTINCT service_date) FROM {G}.agg_daily_trend"),
    ("What is the latest service_date in fact_stop_event?",
     f"SELECT MAX(service_date) FROM {G}.fact_stop_event"),

    # ---- MEDIUM: filters, grouping, ordering ----
    ("Among routes with at least 1000 arrivals, which route_short_name has the highest on_time_pct in the route scorecard?",
     f"SELECT route_short_name, ROUND(on_time_pct,2) FROM {G}.agg_route_scorecard WHERE arrivals >= 1000 ORDER BY on_time_pct DESC LIMIT 1"),
    ("Which service_date has the most total arrivals in agg_daily_trend?",
     f"SELECT service_date FROM {G}.agg_daily_trend GROUP BY service_date ORDER BY SUM(arrivals) DESC LIMIT 1"),
    ("Which mode has the most routes in dim_route, and how many routes does it have?",
     f"SELECT mode, COUNT(*) FROM {G}.dim_route GROUP BY mode ORDER BY COUNT(*) DESC LIMIT 1"),
    ("Among stops with at least 500 arrivals in agg_delay_hotspots, which stop_name has the highest avg_delay_min?",
     f"SELECT stop_name, ROUND(avg_delay_min,2) FROM {G}.agg_delay_hotspots WHERE arrivals >= 500 ORDER BY avg_delay_min DESC LIMIT 1"),
    ("In agg_otp_by_hour, on weekends (is_weekend = true), which time_band has the most total arrivals?",
     f"SELECT time_band FROM {G}.agg_otp_by_hour WHERE is_weekend = true GROUP BY time_band ORDER BY SUM(arrivals) DESC LIMIT 1"),
    ("How many stop events in fact_stop_event were late (is_late = true)?",
     f"SELECT COUNT(*) FROM {G}.fact_stop_event WHERE is_late = true"),
    ("How many stop events in fact_stop_event were more than 10 minutes late (delay_min > 10)?",
     f"SELECT COUNT(*) FROM {G}.fact_stop_event WHERE delay_min > 10"),
    ("What percentage of all stop events in fact_stop_event were on time? Round to 1 decimal.",
     f"SELECT ROUND(100*AVG(CAST(on_time AS INT)),1) FROM {G}.fact_stop_event"),

    # ---- HARDER: joins, thresholds, two-step reasoning ----
    ("What is the route_long_name of the route with the highest avg_delay_min in the route scorecard?",
     f"SELECT d.route_long_name FROM {G}.agg_route_scorecard s JOIN {G}.dim_route d ON s.route_id = d.route_id ORDER BY s.avg_delay_min DESC LIMIT 1"),
    ("Which route_id has the largest average delay_growth_s in fact_trip_summary, among routes with at least 50 trips?",
     f"SELECT route_id, ROUND(avg_growth,2) FROM (SELECT route_id, AVG(delay_growth_s) AS avg_growth, COUNT(*) AS n FROM {G}.fact_trip_summary GROUP BY route_id) t WHERE n >= 50 ORDER BY avg_growth DESC LIMIT 1"),
    ("Which route_short_name has the most stop events in fact_stop_event? (Join to dim_route for the name.)",
     f"SELECT d.route_short_name FROM {G}.fact_stop_event f JOIN {G}.dim_route d ON f.route_id = d.route_id GROUP BY d.route_short_name ORDER BY COUNT(*) DESC LIMIT 1"),
    ("What is the average delay_min of stop events on weekends? Use fact_stop_event joined with dim_date on date_key. Round to 2 decimals.",
     f"SELECT ROUND(AVG(f.delay_min),2) FROM {G}.fact_stop_event f JOIN {G}.dim_date d ON f.date_key = d.date_key WHERE d.is_weekend = true"),
    ("In agg_otp_by_hour, which route_short_name and hour have the highest avg_delay_min among rows with at least 100 arrivals?",
     f"SELECT route_short_name, hour, ROUND(avg_delay_min,2) FROM {G}.agg_otp_by_hour WHERE arrivals >= 100 ORDER BY avg_delay_min DESC LIMIT 1"),
    ("How many trips in fact_trip_summary had a max_delay_s of more than 600 seconds?",
     f"SELECT COUNT(*) FROM {G}.fact_trip_summary WHERE max_delay_s > 600"),
]

# ---------- checking logic ----------
def numbers_in(text):
    out = []
    for m in re.findall(r"-?\d[\d,]*\.?\d*", text):
        try:
            out.append(float(m.replace(",", "").rstrip(".")))
        except ValueError:
            pass
    return out

def value_found(expected, answer):
    """Is one expected value (from the truth query) present in the answer text?"""
    if expected is None:
        return True
    if isinstance(expected, bool):
        return str(expected).lower() in answer.lower()
    if isinstance(expected, datetime.date):          # accept common date styles
        d = expected
        forms = [d.isoformat(),
                 f"{d.strftime('%B')} {d.day}, {d.year}", f"{d.strftime('%b')} {d.day}, {d.year}",
                 f"{d.day} {d.strftime('%B')} {d.year}", f"{d.day} {d.strftime('%b')} {d.year}",
                 f"{d.strftime('%B')} {d.day}", f"{d.strftime('%b')} {d.day}"]
        low = answer.lower()
        return any(f.lower() in low for f in forms)
    if isinstance(expected, (int, float, Decimal)):
        e = float(expected)
        nums = numbers_in(answer)
        if e == int(e):                      # whole numbers must match exactly
            return any(n == e for n in nums)
        return any(abs(n - e) <= 0.06 for n in nums)   # decimals: small tolerance
    return str(expected).strip().lower() in answer.lower()

def check(answer, truth_row):
    return all(value_found(v, answer) for v in truth_row)

# ---------- run all tests ----------
results = []
for i, (question, truth_sql) in enumerate(TESTS, 1):
    try:
        truth_row = list(spark.sql(truth_sql).collect()[0])
    except Exception as e:
        results.append({"#": i, "result": "TRUTH ERROR", "question": question,
                        "expected": str(e)[:1500], "agent_answer": ""})
        print(f"[{i}/{len(TESTS)}] TRUTH ERROR (fix this test): {str(e)[:1500]}")
        continue
    try:
        answer = ask(question, show_steps=False)
    except Exception as e:
        answer = f"AGENT ERROR: {str(e)[:200]}"
    ok = check(answer, truth_row)
    results.append({"#": i, "result": "PASS" if ok else "FAIL", "question": question,
                    "expected": str(truth_row), "agent_answer": answer.replace("\n", " ")[:300]})
    print(f"[{i}/{len(TESTS)}] {'PASS' if ok else 'FAIL'}")
    time.sleep(1)

df = pd.DataFrame(results)
graded = df[df["result"].isin(["PASS", "FAIL"])]
passed = int((graded["result"] == "PASS").sum())
print(f"\nScore: {passed} of {len(graded)} correct ({100*passed/max(len(graded),1):.0f}%)")
print("Read the FAIL rows below. If the agent was right but formatted it differently "
      "(for example a date), count it as correct by hand.")
display(df[df["result"] != "PASS"] if (df["result"] != "PASS").any() else df.head(0))

# COMMAND ----------

for r in results:
    if r["result"] != "PASS":
        print("QUESTION:", r["question"])
        print("EXPECTED:", r["expected"])
        print("AGENT   :", r["agent_answer"])
        print()