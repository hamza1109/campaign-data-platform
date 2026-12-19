"""Ask the gold tables a question in plain English (text-to-SQL).

    question -> LLM writes SQL -> safety check -> run on Databricks -> LLM explains result

If the SQL fails, the error is sent back to the LLM once so it can fix its own
query (a simple self-correction loop).

Usage:
    uv run --env-file .env python -m ai_assistant.ask "Which platform had the highest CPC?"
"""

from __future__ import annotations

import argparse
import os
import re
from dataclasses import dataclass, field

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementState

MODEL = "databricks-meta-llama-3-3-70b-instruct"
SCHEMA = "workspace.gold"
TABLES = [
    "fct_campaign_daily",
    "dim_campaign",
    "dim_date",
    "kpi_campaign_monthly",
    "dq_daily_summary",
    "anomaly_campaign_daily",
]
MAX_ROWS = 200

BUSINESS_NOTES = """
- fct_campaign_daily: one row per campaign per day. Join dim_campaign ON campaign_key, dim_date ON date_day.
- platform values: google_ads, meta, linkedin, marketo.
- CTR = sum(clicks) / sum(impressions). CPC = sum(cost_eur) / sum(clicks). Always ratio of SUMS, never avg of ratios.
- kpi_campaign_monthly has one row per CAMPAIGN per month, so its ctr and cpc_eur are per campaign.
  For a platform, country, month or overall CTR/CPC, compute sum()/sum() from fct_campaign_daily.
  Never use min(), max() or avg() of ctr or cpc_eur to describe a platform.
- Costs are in EUR. Dates are DATE columns; filter months with date_day BETWEEN '2026-11-01' AND '2026-11-30'.
- dq_daily_summary: failed_rows per platform, day and data quality rule (rule_name).
- anomaly_campaign_daily: is_anomaly = true for unusual days, anomaly_type = spend_spike or traffic_drop.
"""

FORBIDDEN = re.compile(
    r"\b(insert|update|delete|merge|drop|create|alter|truncate|grant|revoke|copy|optimize|vacuum)\b",
    re.IGNORECASE,
)


class SqlError(Exception):
    pass


@dataclass
class Answer:
    question: str
    sql: str
    columns: list[str]
    rows: list[list[str]]
    text: str
    attempts: int
    errors: list[str] = field(default_factory=list)


# --- Databricks helpers ----------------------------------------------------


def workspace() -> WorkspaceClient:
    return WorkspaceClient(host=f"https://{os.environ['DATABRICKS_HOST']}", auth_type="external-browser")


def warehouse_id() -> str:
    return os.environ["DATABRICKS_HTTP_PATH"].rstrip("/").rsplit("/", 1)[-1]


def run_sql(w: WorkspaceClient, sql: str) -> tuple[list[str], list[list[str]]]:
    """Run a query on the SQL warehouse and return (column names, rows)."""
    response = w.statement_execution.execute_statement(
        statement=sql, warehouse_id=warehouse_id(), wait_timeout="50s"
    )
    status = response.status
    if status is None or status.state != StatementState.SUCCEEDED:
        message = status.error.message if status and status.error else str(status)
        raise SqlError(message)
    columns = [c.name or "" for c in (response.manifest.schema.columns or [])] if response.manifest and response.manifest.schema else []
    rows = response.result.data_array if response.result and response.result.data_array else []
    return columns, rows


def schema_description(w: WorkspaceClient) -> str:
    """Describe the gold tables (columns and types) for the prompt."""
    table_list = ", ".join(f"'{t}'" for t in TABLES)
    _, rows = run_sql(
        w,
        "select table_name, column_name, data_type from workspace.information_schema.columns "
        f"where table_schema = 'gold' and table_name in ({table_list}) "
        "order by table_name, ordinal_position",
    )
    tables: dict[str, list[str]] = {}
    for table, column, dtype in rows:
        tables.setdefault(str(table), []).append(f"{column} {dtype}")
    return "\n".join(f"{SCHEMA}.{t}({', '.join(cols)})" for t, cols in tables.items())


# --- LLM steps -------------------------------------------------------------


def chat(w: WorkspaceClient, system: str, user: str, max_tokens: int = 500) -> str:
    client = w.serving_endpoints.get_open_ai_client()
    reply = client.chat.completions.create(
        model=MODEL,
        messages=[{"role": "system", "content": system}, {"role": "user", "content": user}],
        temperature=0.0,  # same question -> same SQL
        max_tokens=max_tokens,
    )
    return reply.choices[0].message.content or ""


def write_sql(w: WorkspaceClient, question: str, schema: str, previous_error: str | None, previous_sql: str | None) -> str:
    system = (
        "You write Databricks SQL for marketing campaign data. "
        "Use only these tables (always with the full name):\n"
        f"{schema}\n\nBusiness rules:{BUSINESS_NOTES}\n"
        "Return exactly one SELECT query in a ```sql code block, and nothing else."
    )
    user = f"Question: {question}"
    if previous_error:
        user += f"\n\nYour previous query:\n{previous_sql}\nfailed with this error:\n{previous_error}\nFix it."
    reply = chat(w, system, user)
    match = re.search(r"```sql\s*(.*?)```", reply, re.DOTALL | re.IGNORECASE)
    return (match.group(1) if match else reply).strip().rstrip(";").strip()


def check_safe(sql: str) -> str:
    """Guardrails: one read-only query on the gold schema, with a row limit."""
    if ";" in sql:
        raise SqlError("Only one statement is allowed.")
    if not re.match(r"^\s*(select|with)\b", sql, re.IGNORECASE):
        raise SqlError("Only SELECT queries are allowed.")
    if FORBIDDEN.search(sql):
        raise SqlError("The query contains a forbidden keyword.")
    for schema in re.findall(r"\bworkspace\.(\w+)\.", sql, re.IGNORECASE):
        if schema.lower() != "gold":
            raise SqlError(f"Only the gold schema may be queried, not '{schema}'.")
    return f"select * from (\n{sql}\n) limit {MAX_ROWS}"


def explain(w: WorkspaceClient, question: str, columns: list[str], rows: list) -> str:
    preview = "\n".join(", ".join(str(v) for v in row) for row in rows[:30])
    return chat(
        w,
        "Answer the question in 1-3 short sentences using only the query result. "
        "Round numbers sensibly and mention units (EUR, %) where relevant.",
        f"Question: {question}\nColumns: {', '.join(columns)}\nResult rows:\n{preview or '(no rows)'}",
        max_tokens=200,
    )


def ask(question: str, w: WorkspaceClient | None = None, schema: str | None = None, explain_answer: bool = True) -> Answer:
    w = w or workspace()
    schema = schema or schema_description(w)
    errors: list[str] = []
    sql = ""
    for attempt in (1, 2):  # second attempt = self-correction with the error message
        sql = write_sql(w, question, schema, errors[-1] if errors else None, sql or None)
        try:
            columns, rows = run_sql(w, check_safe(sql))
        except SqlError as error:
            errors.append(str(error)[:500])
            continue
        text = explain(w, question, columns, rows) if explain_answer else ""
        return Answer(question, sql, columns, rows, text, attempt, errors)
    return Answer(question, sql, [], [], f"Could not answer: {errors[-1]}", 2, errors)


def main() -> None:
    parser = argparse.ArgumentParser(description="Ask the campaign data a question.")
    parser.add_argument("question")
    args = parser.parse_args()

    answer = ask(args.question)
    print(f"\nSQL (attempt {answer.attempts}):\n{answer.sql}\n")
    if answer.columns:
        print(" | ".join(answer.columns))
        for row in answer.rows[:10]:
            print(" | ".join(str(v) for v in row))
    print(f"\nAnswer: {answer.text}")


if __name__ == "__main__":
    main()
