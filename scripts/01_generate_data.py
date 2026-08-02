"""Generate synthetic news-media engagement data on Databricks serverless.

Creates four tables in {CATALOG}.{SCHEMA}:
  - dim_users              20K readers, growth-skewed signups
  - dim_articles           2K articles across sections, one viral outlier
  - fact_engagement_events 300K events, power-law user/article activity
  - dim_fiscal_calendar    calendar->fiscal mapping (fiscal year starts Jul 1)

The data is deliberately seeded with semantic ambiguity — the whole point of
this lab. "Engagement", "new users", "Q3" and "mobile" each have two plausible
readings, and only one matches the business definition. See README.md.

UDF-free on purpose: names and headlines come from Spark SQL expression lookups,
so the script runs on Databricks Free Edition serverless (whose sandbox does not
support Python UDFs) with no extra cluster-side dependencies.

Usage:
  DATABRICKS_CONFIG_PROFILE=<profile> python scripts/01_generate_data.py
Optional env vars: LAB_CATALOG (default my_catalog), LAB_SCHEMA (default genie_semantics_lab)
"""

import os
from datetime import date

from databricks.connect import DatabricksSession
from pyspark.sql import functions as F

CATALOG = os.environ.get("LAB_CATALOG", "my_catalog")
SCHEMA = os.environ.get("LAB_SCHEMA", "genie_semantics_lab")
FQ = f"{CATALOG}.{SCHEMA}"

N_USERS = 20_000
N_ARTICLES = 2_000
N_EVENTS = 300_000

TODAY = date.today()
EVENTS_DAYS = 180                      # events cover the last ~6 months
SPIKE_DAY_OFFSET = 45                  # viral politics story ~45 days ago
VIRAL_ARTICLE_IDX = 0                  # article 0 is the viral one

FIRST_NAMES = [
    "Ana", "Bruno", "Carla", "Diego", "Elena", "Felipe", "Grace", "Henry",
    "Isabela", "James", "Karen", "Lucas", "Maria", "Nathan", "Olivia", "Pedro",
    "Quinn", "Rafael", "Sofia", "Thomas", "Uma", "Victor", "Wendy", "Xavier",
    "Yara", "Zoe", "Alice", "Ben", "Clara", "Daniel", "Emma", "Frank",
]
LAST_NAMES = [
    "Almeida", "Brown", "Costa", "Davis", "Evans", "Ferreira", "Garcia", "Hill",
    "Ibrahim", "Johnson", "Kim", "Lima", "Martins", "Nguyen", "Oliveira", "Park",
    "Quintana", "Rodrigues", "Silva", "Taylor", "Ueda", "Vieira", "Walker", "Xu",
    "Young", "Zhang", "Anderson", "Barros", "Carvalho", "Dias", "Esposito", "Fox",
]
HEADLINE_LEADS = [
    "Breaking", "Exclusive", "Analysis", "Explained", "In depth", "Live updates",
    "Opinion", "Investigation", "Report", "Timeline",
]
HEADLINE_TOPICS = [
    "election results", "budget vote", "championship final", "market rally",
    "storm season", "tech layoffs", "housing prices", "energy prices",
    "trade talks", "streaming wars", "transfer window", "city council",
    "startup boom", "rate decision", "award season", "border policy",
]
HEADLINE_TAILS = [
    "what it means for you", "five things to know", "the full story",
    "experts weigh in", "what happens next", "behind the numbers",
    "a closer look", "key takeaways", "why it matters", "the road ahead",
]


def pick(options: list[str], seed: int) -> F.Column:
    """Deterministic-ish random pick from a list, as a Spark expression."""
    arr = F.array(*[F.lit(o) for o in options])
    idx = (F.rand(seed=seed) * len(options)).cast("int") + 1
    return F.element_at(arr, idx)


spark = DatabricksSession.builder.serverless(True).getOrCreate()

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {FQ}")


# ---------------------------------------------------------------- dim_users
# Growth-skewed signups: rand()^0.45 biases toward recent dates, so a healthy
# share of readers signed up in the last few months (feeds the "new user"
# cohort ambiguity).
users_df = spark.range(0, N_USERS, numPartitions=8).select(
    F.col("id").alias("user_idx"),
    F.concat(F.lit("U-"), F.lpad(F.col("id").cast("string"), 6, "0")).alias("user_id"),
    F.concat_ws(" ", pick(FIRST_NAMES, 20), pick(LAST_NAMES, 21)).alias("full_name"),
    F.date_sub(
        F.lit(TODAY), (F.pow(F.rand(seed=1), 0.45) * 1095).cast("int")
    ).alias("signup_date"),
    F.when(F.rand(seed=2) < 0.55, "US")
    .when(F.rand(seed=2) < 0.70, "BR")
    .when(F.rand(seed=2) < 0.82, "UK")
    .when(F.rand(seed=2) < 0.92, "CA")
    .otherwise("AU")
    .alias("country"),
    F.when(F.rand(seed=3) < 0.70, "free")
    .when(F.rand(seed=3) < 0.95, "registered")
    .otherwise("premium")
    .alias("subscription_tier"),
)
users_df.write.mode("overwrite").saveAsTable(f"{FQ}.dim_users")
print(f"dim_users: {spark.table(f'{FQ}.dim_users').count():,} rows")


# -------------------------------------------------------------- dim_articles
articles_df = spark.range(0, N_ARTICLES, numPartitions=8).select(
    F.col("id").alias("article_idx"),
    F.concat(F.lit("A-"), F.lpad(F.col("id").cast("string"), 5, "0")).alias("article_id"),
    F.when(F.col("id") == VIRAL_ARTICLE_IDX, "politics")  # the viral story
    .when(F.rand(seed=4) < 0.35, "news")
    .when(F.rand(seed=4) < 0.55, "politics")
    .when(F.rand(seed=4) < 0.75, "sports")
    .when(F.rand(seed=4) < 0.90, "entertainment")
    .otherwise("business")
    .alias("section"),
    F.date_sub(F.lit(TODAY), (F.rand(seed=5) * 200).cast("int")).alias("publish_date"),
    F.concat_ws(
        ": ",
        pick(HEADLINE_LEADS, 22),
        F.concat_ws(" — ", pick(HEADLINE_TOPICS, 23), pick(HEADLINE_TAILS, 24)),
    ).alias("headline"),
)
articles_df.write.mode("overwrite").saveAsTable(f"{FQ}.dim_articles")
print(f"dim_articles: {spark.table(f'{FQ}.dim_articles').count():,} rows")


# ----------------------------------------------------- fact_engagement_events
users_lookup = spark.table(f"{FQ}.dim_users").select("user_idx", "user_id", "signup_date")
articles_lookup = spark.table(f"{FQ}.dim_articles").select(
    "article_idx", "article_id", "section"
)

base = spark.range(0, N_EVENTS, numPartitions=16).select(
    F.col("id").alias("event_idx"),
    # Power-law reader activity: heavy readers dominate (80/20).
    (F.pow(F.rand(seed=6), 2.5) * N_USERS).cast("long").alias("user_idx"),
    # Power-law article popularity; ~8% of traffic funnels to the viral story.
    F.when(F.rand(seed=7) < 0.08, F.lit(VIRAL_ARTICLE_IDX))
    .otherwise((F.pow(F.rand(seed=8), 3.0) * N_ARTICLES).cast("long"))
    .alias("article_idx"),
    # Time: last 180 days, biased recent; spike day gets a burst.
    F.when(F.rand(seed=9) < 0.12, F.lit(SPIKE_DAY_OFFSET))
    .otherwise((F.pow(F.rand(seed=10), 1.3) * EVENTS_DAYS).cast("int"))
    .alias("days_ago"),
    F.when(F.rand(seed=11) < 0.60, "page_view")
    .when(F.rand(seed=11) < 0.80, "scroll_50")
    .when(F.rand(seed=11) < 0.90, "video_start")
    .when(F.rand(seed=11) < 0.96, "share")
    .otherwise("comment")
    .alias("event_type"),
    F.when(F.rand(seed=12) < 0.45, "web")
    .when(F.rand(seed=12) < 0.85, "mobile_app")
    .otherwise("amp")  # accelerated mobile pages — mobile web
    .alias("platform"),
    F.rand(seed=13).alias("dwell_seed"),
)

events_df = (
    base.withColumn("event_date", F.date_sub(F.lit(TODAY), F.col("days_ago")))
    .withColumn(
        "event_ts",
        F.to_timestamp(F.col("event_date"))
        + F.make_interval(secs=(F.rand(seed=14) * 86_400).cast("int")),
    )
    # Dwell time: log-normal-ish, deeper event types dwell longer. Median for
    # page_view sits just under the 30s "qualified" threshold — the ambiguity.
    .withColumn(
        "dwell_seconds",
        F.when(
            F.col("event_type") == "page_view",
            (F.exp(F.col("dwell_seed") * 2.2 + 1.8)).cast("int"),
        )
        .when(
            F.col("event_type") == "scroll_50",
            (F.exp(F.col("dwell_seed") * 1.8 + 3.2)).cast("int"),
        )
        .otherwise((F.exp(F.col("dwell_seed") * 1.5 + 3.8)).cast("int")),
    )
    .join(users_lookup, on="user_idx")
    .join(articles_lookup, on="article_idx")
    # No engagement before the reader existed.
    .where(F.col("event_date") >= F.col("signup_date"))
    .select(
        F.concat(F.lit("E-"), F.lpad(F.col("event_idx").cast("string"), 8, "0")).alias(
            "event_id"
        ),
        "user_id",
        "article_id",
        "section",
        "event_ts",
        "event_date",
        "event_type",
        "platform",
        "dwell_seconds",
    )
)
events_df.write.mode("overwrite").saveAsTable(f"{FQ}.fact_engagement_events")
print(f"fact_engagement_events: {spark.table(f'{FQ}.fact_engagement_events').count():,} rows")


# ---------------------------------------------------------- dim_fiscal_calendar
# Fiscal year starts July 1 (FY named for the ending year), so:
#   fiscal Q3 = Jan-Mar, while calendar Q3 = Jul-Sep. "Q3" is ambiguous on purpose.
cal_start = date(TODAY.year - 2, 1, 1)
n_days = (date(TODAY.year, 12, 31) - cal_start).days + 1
calendar_df = (
    spark.range(0, n_days, numPartitions=8)
    .select(F.date_add(F.lit(cal_start), F.col("id").cast("int")).alias("calendar_date"))
    .withColumn("calendar_quarter", F.quarter("calendar_date"))
    .withColumn("calendar_year", F.year("calendar_date"))
    .withColumn(
        "fiscal_year",
        F.when(F.month("calendar_date") >= 7, F.year("calendar_date") + 1).otherwise(
            F.year("calendar_date")
        ),
    )
    .withColumn(
        "fiscal_quarter",
        F.when(F.month("calendar_date").between(7, 9), 1)
        .when(F.month("calendar_date").between(10, 12), 2)
        .when(F.month("calendar_date").between(1, 3), 3)
        .otherwise(4),
    )
)
calendar_df.write.mode("overwrite").saveAsTable(f"{FQ}.dim_fiscal_calendar")
print(f"dim_fiscal_calendar: {spark.table(f'{FQ}.dim_fiscal_calendar').count():,} rows")

print("\nDone. Tables created in", FQ)
