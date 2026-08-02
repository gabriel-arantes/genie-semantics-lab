# Eval — before vs after the semantic layer

## metric — 'engagement' (page views vs qualified)
**Q:** What was our total engagement over the past 30 days?
**Ground truth:** 35,972

**BEFORE:** 2,863,583 — ❌ diverges

```sql
SELECT SUM(`dwell_seconds`) AS total_engagement
FROM `my_catalog`.`genie_semantics_lab`.`fact_engagement_events`
WHERE `event_date` BETWEEN DATE_SUB(CURRENT_DATE, 29) AND CURRENT_DATE
```

**AFTER:** 35,972 — ✅ matches official definition

```sql
SELECT SUM(qualified_engagements) AS engagement
FROM my_catalog.genie_semantics_lab.vw_daily_engagement
WHERE event_date >= date_sub(current_date(), 30)
```

## cohort + platform — 'new readers on mobile'
**Q:** How many engagement events did new readers generate on mobile in the last 60 days?
**Ground truth:** 72

**BEFORE:** 79 — ❌ diverges

```sql
SELECT COUNT(*) AS engagement_event_count
FROM `my_catalog`.`genie_semantics_lab`.`fact_engagement_events` e
JOIN `my_catalog`.`genie_semantics_lab`.`dim_users` u ON e.`user_id` = u.`user_id`
WHERE e.`platform` ILIKE '%mobile%'
  AND e.`event_date` BETWEEN DATE_SUB(CURRENT_DATE, 59) AND CURRENT_DATE
  AND u.`signup_date` BETWEEN DATE_SUB(CURRENT_DATE, 59) AND CURRENT_DATE
```

**AFTER:** 72 — ✅ matches official definition

```sql
SELECT SUM(`qualified_engagements`) AS engagement
FROM `my_catalog`.`genie_semantics_lab`.`vw_daily_engagement`
WHERE `user_cohort` = 'new'
  AND `platform_group` = 'mobile'
  AND `event_date` >= date_sub(current_date(), 60)
```

## calendar — 'Q3' (fiscal Jan-Mar vs calendar Jul-Sep)
**Q:** What was engagement in Q3?
**Ground truth:** 34,011

**BEFORE:** 64,379 — ❌ diverges

```sql
SELECT c.calendar_year, COUNT(e.event_id) AS event_count, SUM(e.dwell_seconds) AS total_dwell_seconds
FROM `my_catalog`.`genie_semantics_lab`.`fact_engagement_events` e
JOIN `my_catalog`.`genie_semantics_lab`.`dim_fiscal_calendar` c
  ON e.event_date = c.calendar_date
WHERE c.fiscal_quarter = 3
  AND e.event_id IS NOT NULL
  AND e.dwell_seconds IS NOT NULL
  AND c.calendar_year IS NOT NULL
GROUP BY c.calendar_year
ORDER BY c.calendar_year
```

**AFTER:** 34,011 — ✅ matches official definition

```sql
SELECT SUM(qualified_engagements) AS engagement
FROM my_catalog.genie_semantics_lab.vw_daily_engagement
WHERE fiscal_quarter = 3
  AND fiscal_year = (SELECT MAX(fiscal_year)
                     FROM my_catalog.genie_semantics_lab.vw_daily_engagement
                     WHERE fiscal_quarter = 3)
```

## Scorecard

- BEFORE (raw tables): **0/3**
- AFTER (semantic layer): **3/3**
