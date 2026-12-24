-- The database is separate for each feed. Only complete UTC days qualify.
SELECT date(time_ms / 1000, 'unixepoch') AS day,
       max(high) AS high, min(low) AS low,
       round(max(high) - min(low), 8) AS daily_range,
       sum(volume) AS volume, count(*) AS candles
FROM candles
GROUP BY day
HAVING count(*) = :slots
ORDER BY day
