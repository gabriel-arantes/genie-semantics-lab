"""Create the semantic layer — the 'business meaning' the AFTER space uses.

Two views encode the four ambiguous concepts with their official definitions:
  - engagement  -> is_qualified_engagement (dwell >= 30s OR a deep interaction)
  - new user    -> user_cohort ('new' = signed up within 30 days of the event)
  - mobile      -> platform_group ('mobile' = mobile_app + amp)
  - Q3          -> fiscal_quarter from dim_fiscal_calendar (FY starts Jul 1)

The BEFORE Genie space only sees the raw tables; the AFTER space sees these
views plus instructions and curated examples.

Usage:
  DATABRICKS_CONFIG_PROFILE=<profile> python scripts/02_semantic_layer.py
"""

import os

from databricks.connect import DatabricksSession

CATALOG = os.environ.get("LAB_CATALOG", "my_catalog")
SCHEMA = os.environ.get("LAB_SCHEMA", "genie_semantics_lab")
FQ = f"{CATALOG}.{SCHEMA}"

spark = DatabricksSession.builder.serverless(True).getOrCreate()

spark.sql(f"""
CREATE OR REPLACE VIEW {FQ}.vw_engagement_enriched
  COMMENT 'Engagement events enriched with the OFFICIAL business definitions: qualified engagement, user cohort, platform group, fiscal calendar.'
AS
SELECT
  e.event_id,
  e.user_id,
  e.article_id,
  e.section,
  e.event_ts,
  e.event_date,
  e.event_type,
  e.platform,
  e.dwell_seconds,
  -- OFFICIAL definition of "mobile": native app + AMP mobile web
  CASE WHEN e.platform IN ('mobile_app', 'amp') THEN 'mobile' ELSE 'desktop_web' END
    AS platform_group,
  -- OFFICIAL definition of "engagement": >= 30s of attention or a deep interaction
  (e.dwell_seconds >= 30 OR e.event_type IN ('video_start', 'share', 'comment'))
    AS is_qualified_engagement,
  -- OFFICIAL definition of "new user": within 30 days of signup at event time
  CASE WHEN datediff(e.event_date, u.signup_date) <= 30 THEN 'new' ELSE 'returning' END
    AS user_cohort,
  u.subscription_tier,
  u.country,
  c.fiscal_year,
  c.fiscal_quarter,
  c.calendar_year,
  c.calendar_quarter
FROM {FQ}.fact_engagement_events e
JOIN {FQ}.dim_users u USING (user_id)
JOIN {FQ}.dim_fiscal_calendar c ON e.event_date = c.calendar_date
""")
print("created vw_engagement_enriched")

spark.sql(f"""
CREATE OR REPLACE VIEW {FQ}.vw_daily_engagement
  COMMENT 'Daily gold aggregate of engagement. qualified_engagements is THE engagement metric; page_views is traffic, not engagement.'
AS
SELECT
  event_date,
  fiscal_year,
  fiscal_quarter,
  section,
  platform_group,
  user_cohort,
  COUNT(*)                                              AS total_events,
  SUM(CASE WHEN event_type = 'page_view' THEN 1 END)    AS page_views,
  SUM(CASE WHEN is_qualified_engagement THEN 1 END)     AS qualified_engagements,
  COUNT(DISTINCT user_id)                               AS unique_users
FROM {FQ}.vw_engagement_enriched
GROUP BY ALL
""")
print("created vw_daily_engagement")

# Quick sanity check: how far apart are the two readings of "engagement"?
row = spark.sql(f"""
SELECT
  SUM(CASE WHEN event_type = 'page_view' THEN 1 END)   AS naive_page_views,
  SUM(CASE WHEN is_qualified_engagement THEN 1 END)    AS qualified_engagements
FROM {FQ}.vw_engagement_enriched
WHERE event_date >= date_sub(current_date(), 30)
""").collect()[0]
print(
    f"last 30d — naive 'engagement' (page views): {row.naive_page_views:,} "
    f"vs qualified engagements: {row.qualified_engagements:,}"
)
