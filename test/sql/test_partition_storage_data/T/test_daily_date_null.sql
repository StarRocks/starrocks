-- name: test_daily_date_null
CREATE TABLE daily_date_null (d DATE NULL, v INT)
DUPLICATE KEY(d)
PARTITION BY RANGE(d) (
    PARTITION p0 VALUES [('0000-01-01'), ('0000-01-02')),
    PARTITION p1 VALUES [('2025-01-01'), ('2025-01-02'))
)
DISTRIBUTED BY HASH(v) BUCKETS 1
PROPERTIES ("replication_num" = "1");
INSERT INTO daily_date_null VALUES (NULL, 1);
SELECT MIN(d), MAX(d) FROM daily_date_null;
INSERT INTO daily_date_null VALUES ('2025-01-01', 2);
SELECT MIN(d), MAX(d) FROM daily_date_null;
DROP TABLE daily_date_null;
