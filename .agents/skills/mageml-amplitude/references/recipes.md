# Analysis recipes over Amplitude events

For events synced into PostgreSQL (`amplitude.events`, see [sync.md](sync.md)), as SQL
transformers on the same profile, or the same logic in Polars over `load_events`. Each ran
against the local Amplitude's events.

## Funnel

Listeners who played, then added to cart, then bought, in that order:

```sql
WITH steps AS (
    SELECT
        user_id,
        MIN(event_time) FILTER (WHERE event_type = 'Play Song') AS played,
        MIN(event_time) FILTER (WHERE event_type = 'Add To Cart') AS carted,
        MIN(event_time) FILTER (WHERE event_type = 'Purchase') AS bought
    FROM amplitude.events
    WHERE user_id IS NOT NULL
    GROUP BY user_id
)
SELECT
    COUNT(played) AS played,
    COUNT(*) FILTER (WHERE carted > played) AS carted_after_play,
    COUNT(*) FILTER (WHERE bought > carted AND carted > played) AS bought_after_cart
FROM steps
```

## Next-day retention

By the day each user was first seen:

```sql
WITH days AS (
    SELECT DISTINCT user_id, (event_time AT TIME ZONE 'UTC')::date AS day
    FROM amplitude.events
    WHERE user_id IS NOT NULL
),
first_seen AS (
    SELECT user_id, MIN(day) AS cohort_day FROM days GROUP BY user_id
)
SELECT
    f.cohort_day,
    COUNT(*) AS users,
    COUNT(d.user_id) AS back_next_day,
    ROUND(100.0 * COUNT(d.user_id) / COUNT(*), 1) AS retained_pct
FROM first_seen AS f
LEFT JOIN days AS d ON d.user_id = f.user_id AND d.day = f.cohort_day + 1
GROUP BY f.cohort_day
ORDER BY f.cohort_day
```

"First seen" is first seen in the synced range: start the sync early enough, or the first
days count returning users as new.

## Sessions

```sql
WITH sessions AS (
    SELECT
        user_id,
        session_id,
        MIN(event_time) AS started_at,
        EXTRACT(EPOCH FROM MAX(event_time) - MIN(event_time)) AS seconds,
        COUNT(*) AS events
    FROM amplitude.events
    WHERE session_id IS NOT NULL AND session_id <> -1   -- -1: no session
    GROUP BY user_id, session_id
)
SELECT
    (started_at AT TIME ZONE 'UTC')::date AS day,
    COUNT(*) AS sessions,
    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY seconds) AS median_seconds,
    ROUND(AVG(events), 1) AS events_per_session
FROM sessions
GROUP BY 1
ORDER BY 1
```

## Checking against Amplitude's own metrics

```sql
SELECT
    (e.event_time AT TIME ZONE 'UTC')::date AS day,
    COUNT(DISTINCT e.user_id) AS from_events,
    MAX(a.value) AS amplitude_metric
FROM amplitude.events AS e
LEFT JOIN amplitude.active_users AS a
    ON a.date::date = (e.event_time AT TIME ZONE 'UTC')::date
GROUP BY 1
ORDER BY 1
```

Finished days match; the current day's metric is ahead, because events stop at the newest
hour Amplitude finished. Amplitude counts active users by its own rules (any active event,
anonymous devices merged to users): when the numbers differ on finished days, compare
`count(DISTINCT amplitude_id)` too before suspecting the sync.

## Features for a model

The transformer in [python-client.md](python-client.md) builds one row per user (plays,
skip rate, purchases, revenue, plan) in Polars. Read the last N days each run, not only new
events: features over a window stay complete when events arrive late.
