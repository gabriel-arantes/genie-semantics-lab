"""Ask both Genie spaces the same ambiguous questions and score them.

For each question there is a ground-truth SQL that applies the OFFICIAL
business definitions. The script asks the BEFORE space (raw tables) and the
AFTER space (semantic layer + instructions + curated examples), extracts each
numeric answer, and prints a before/after scorecard.

The eval questions are paraphrases — not literal copies — of the curated
examples, so the AFTER space has to generalize the definitions, not parrot them.

Usage:
  DATABRICKS_CONFIG_PROFILE=<profile> python scripts/04_eval_consistency.py
Requires .spaces.env (written by scripts/03_create_spaces.sh).
"""

import json
import os
import subprocess
import time
from pathlib import Path

from databricks.connect import DatabricksSession

CATALOG = os.environ.get("LAB_CATALOG", "my_catalog")
SCHEMA = os.environ.get("LAB_SCHEMA", "genie_semantics_lab")
FQ = f"{CATALOG}.{SCHEMA}"
REPO_ROOT = Path(__file__).resolve().parent.parent

QUESTIONS = [
    {
        "trap": "metric — 'engagement' (page views vs qualified)",
        "question": "What was our total engagement over the past 30 days?",
        "ground_truth_sql": f"""
            SELECT SUM(qualified_engagements) FROM {FQ}.vw_daily_engagement
            WHERE event_date >= date_sub(current_date(), 30)
        """,
    },
    {
        "trap": "cohort + platform — 'new readers on mobile'",
        "question": "How many engagement events did new readers generate on mobile in the last 60 days?",
        "ground_truth_sql": f"""
            SELECT SUM(qualified_engagements) FROM {FQ}.vw_daily_engagement
            WHERE user_cohort = 'new' AND platform_group = 'mobile'
              AND event_date >= date_sub(current_date(), 60)
        """,
    },
    {
        "trap": "calendar — 'Q3' (fiscal Jan-Mar vs calendar Jul-Sep)",
        "question": "What was engagement in Q3?",
        "ground_truth_sql": f"""
            SELECT SUM(qualified_engagements) FROM {FQ}.vw_daily_engagement
            WHERE fiscal_quarter = 3
              AND fiscal_year = (SELECT MAX(fiscal_year)
                                 FROM {FQ}.vw_daily_engagement
                                 WHERE fiscal_quarter = 3)
        """,
    },
]


def cli(*args: str) -> dict:
    out = subprocess.run(
        ["databricks", *args, "-o", "json"], capture_output=True, text=True, check=True
    )
    return json.loads(out.stdout)


def ask_genie(space_id: str, question: str, timeout_s: int = 180) -> dict:
    """Ask one question, return {'answer': float|None, 'sql': str, 'text': str}."""
    start = cli("genie", "start-conversation", "--no-wait", space_id, question)
    conv_id, msg_id = start["conversation_id"], start["message_id"]

    deadline = time.time() + timeout_s
    while time.time() < deadline:
        msg = cli("genie", "get-message", space_id, conv_id, msg_id)
        if msg.get("status") in ("COMPLETED", "FAILED", "CANCELLED"):
            break
        time.sleep(5)

    result = {"answer": None, "sql": "", "text": "", "status": msg.get("status")}
    if msg.get("status") != "COMPLETED":
        result["text"] = str(msg.get("error", "no answer"))
        return result

    for att in msg.get("attachments", []):
        if att.get("text"):
            result["text"] = att["text"].get("content", "")
        if att.get("query"):
            result["sql"] = att["query"].get("query", "")
            try:
                qr = cli(
                    "genie", "get-message-attachment-query-result",
                    space_id, conv_id, msg_id, att["attachment_id"],
                )
                rows = qr["statement_response"]["result"].get("data_array") or []
                cols = [
                    c["name"].lower()
                    for c in qr["statement_response"]["manifest"]["schema"]["columns"]
                ]
                first_row = rows[0] if rows else []
                # Prefer metric-named columns so we don't grab e.g. a year column.
                metric_idx = [
                    i for i, name in enumerate(cols)
                    if any(k in name for k in ("engagement", "count", "total", "events"))
                ]
                for i in metric_idx + list(range(len(first_row))):
                    try:
                        result["answer"] = float(first_row[i])
                        break
                    except (TypeError, ValueError, IndexError):
                        continue
            except Exception as exc:  # noqa: BLE001 — keep evaluating other questions
                result["text"] = f"query result fetch failed: {exc}"
    return result


def main() -> None:
    env = dict(
        line.strip().split("=", 1)
        for line in (REPO_ROOT / ".spaces.env").read_text().splitlines()
        if "=" in line
    )
    spaces = {"BEFORE": env["BEFORE_SPACE_ID"], "AFTER": env["AFTER_SPACE_ID"]}

    spark = DatabricksSession.builder.serverless(True).getOrCreate()

    lines = ["# Eval — before vs after the semantic layer", ""]
    scores = {"BEFORE": 0, "AFTER": 0}

    for q in QUESTIONS:
        gt = float(spark.sql(q["ground_truth_sql"]).collect()[0][0])
        print(f"\n=== {q['trap']}\n    Q: {q['question']}\n    ground truth: {gt:,.0f}")
        lines += [f"## {q['trap']}", f"**Q:** {q['question']}", f"**Ground truth:** {gt:,.0f}", ""]

        for label, space_id in spaces.items():
            r = ask_genie(space_id, q["question"])
            ans = r["answer"]
            ok = ans is not None and abs(ans - gt) < 0.5
            scores[label] += ok
            ans_str = f"{ans:,.0f}" if ans is not None else f"(no numeric answer: {r['text'][:120]})"
            verdict = "✅ matches official definition" if ok else "❌ diverges"
            print(f"    {label:6s}: {ans_str}  {verdict}")
            lines += [f"**{label}:** {ans_str} — {verdict}", "", "```sql", r["sql"].strip(), "```", ""]

    n = len(QUESTIONS)
    summary = (
        f"\nScorecard — answers matching the official business definitions:\n"
        f"  BEFORE (raw tables):     {scores['BEFORE']}/{n}\n"
        f"  AFTER  (semantic layer): {scores['AFTER']}/{n}"
    )
    print(summary)
    lines += ["## Scorecard", "", f"- BEFORE (raw tables): **{scores['BEFORE']}/{n}**",
              f"- AFTER (semantic layer): **{scores['AFTER']}/{n}**", ""]

    out = REPO_ROOT / "assets" / "eval_results.md"
    out.parent.mkdir(exist_ok=True)
    out.write_text("\n".join(lines))
    print(f"\nFull report: {out}")


if __name__ == "__main__":
    main()
