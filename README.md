# genie-semantics-lab

**Teach Databricks Genie your business meaning — a reproducible before/after lab on the free Databricks Free Edition.**

Ask two data agents the same question and get two different answers. Both are
"correct". That's exactly why both are wrong: the *business meaning* — what
counts as engagement, who counts as a new user, when Q3 starts — was never
written down anywhere the agent could see.

This lab reproduces that failure mode and its fix, end to end, on
[Databricks Free Edition](https://www.databricks.com/learn/free-edition):

| | BEFORE space | AFTER space |
|---|---|---|
| Sees | 4 raw tables | curated views + definitions + examples |
| "Total engagement, past 30 days?" | 2,863,583 ❌ (summed dwell seconds) | 35,972 ✅ |
| "New readers on mobile, last 60 days?" | 79 ❌ (`ILIKE '%mobile%'` misses AMP; wrong cohort rule) | 72 ✅ |
| "Engagement in Q3?" | 64,379 ❌ (wrong quarter + wrong metric) | 34,011 ✅ |
| **Scorecard vs official definitions** | **0/3** | **3/3** |

*(numbers from a real run — yours will differ slightly; data is random. Full
report with the generated SQL: [assets/eval_results.md](assets/eval_results.md))*

The gap between a demo and production for data agents is **semantics, not
models**. This is the discipline that Databricks announced platform-level
support for at DAIS 2026 with **Genie Ontology** — a continuous-learning
semantic layer, governed in Unity Catalog, shared by every agent. This lab
shows you the *why* with tools you can run today: Genie Spaces, curated views,
text instructions, and example SQL.

## The four semantic traps

The synthetic data (a news-media engagement domain) is deliberately seeded with
four concepts that each have two plausible readings:

| Concept | Naive reading | Official definition |
|---|---|---|
| "engagement" | any page view / dwell time | `dwell_seconds >= 30` OR a deep interaction (video, share, comment) |
| "new user" | signed up recently (any rule) | signed up within 30 days of the event |
| "mobile" | `platform = 'mobile_app'` | `mobile_app` **+** `amp` (mobile web) |
| "Q3" | calendar Jul–Sep | fiscal Jan–Mar (fiscal year starts Jul 1) |

The BEFORE Genie space gets only the raw tables and guesses. The AFTER space
gets a semantic layer (two views that encode the definitions), one text
instruction block, and three curated example queries — and converges.

## Quickstart

Prereqs: a [Free Edition](https://www.databricks.com/learn/free-edition)
account, the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/) (>=
v0.292) authenticated (`databricks auth login`), [uv](https://docs.astral.sh/uv/),
and `jq`.

```bash
git clone https://github.com/gabriel-arantes/genie-semantics-lab.git && cd genie-semantics-lab
uv venv --python 3.12 .venv
uv pip install --python .venv/bin/python -r requirements.txt

export DATABRICKS_CONFIG_PROFILE=<your-profile>
# optional: export LAB_CATALOG=my_catalog LAB_SCHEMA=genie_semantics_lab

.venv/bin/python scripts/01_generate_data.py      # ~300K synthetic events (serverless)
.venv/bin/python scripts/02_semantic_layer.py     # the views that encode meaning
./scripts/03_create_spaces.sh                     # BEFORE + AFTER Genie spaces
.venv/bin/python scripts/04_eval_consistency.py   # ask both, score vs ground truth
```

Then open both spaces in the workspace UI (Genie section) and ask your own
ambiguous questions.

To iterate on the AFTER space (add instructions, fix examples):

```bash
# edit genie/space_after.json, then
./scripts/05_update_after_space.sh
.venv/bin/python scripts/04_eval_consistency.py
```

## Repo layout

```
scripts/01_generate_data.py       synthetic data — UDF-free Spark SQL, runs on Free Edition serverless
scripts/02_semantic_layer.py      vw_engagement_enriched + vw_daily_engagement (the "official meaning")
scripts/03_create_spaces.sh       creates the two Genie spaces
scripts/04_eval_consistency.py    the before/after scorecard
scripts/05_update_after_space.sh  push edits to the AFTER space (improvement loop)
genie/space_before.json           raw tables, no curation
genie/space_after.json            views + text instructions + curated example SQL
assets/eval_results.md            sample eval report from a real run
```

## Notes & gotchas

- **Free Edition serverless does not support Python UDFs** (sandbox startup
  fails), so the data generator uses pure Spark SQL expressions — no Faker.
- Genie's `serialized_space` format has strict rules (32-hex-char ids, arrays
  for text fields, sort orders, max one text instruction). The templates in
  `genie/` follow them; see the comments in `scripts/03_create_spaces.sh`.
- The BEFORE space is also **non-deterministic**: run the eval twice and it may
  pick a different wrong reading each time. That inconsistency is the point.

## License

MIT — see [LICENSE](LICENSE).
