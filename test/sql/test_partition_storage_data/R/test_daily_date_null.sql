-- name: test_daily_date_null
CREATE TABLE daily_date_null (d DATE NULL, v INT)
DUPLICATE KEY(d)
PARTITION BY RANGE(d) (
    PARTITION p0 VALUES [('0000-01-01'), ('0000-01-02')),
    PARTITION p1 VALUES [('2025-01-01'), ('2025-01-02'))
)
DISTRIBUTED BY HASH(v) BUCKETS 1
PROPERTIES ("replication_num" = "1");
-- result:
-- !result
INSERT INTO daily_date_null VALUES (NULL, 1);
-- result:
-- !result
SELECT MIN(d), MAX(d) FROM daily_date_null;
-- result:
None	None
-- !result
INSERT INTO daily_date_null VALUES ('2025-01-01', 2);
-- result:
-- !result
SELECT MIN(d), MAX(d) FROM daily_date_null;
-- result:
2025-01-01	2025-01-01
-- !result
DROP TABLE daily_date_null;
-- result:
-- !result
