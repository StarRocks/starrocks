-- name: test_insert_values_nullable_default
CREATE TABLE t_${uuid0} (
    id INT NOT NULL,
    a INT NULL DEFAULT NULL,
    b VARCHAR(30) NULL,
    c INT NOT NULL DEFAULT '100'
)
DUPLICATE KEY(id)
DISTRIBUTED BY HASH(id) BUCKETS 1
PROPERTIES ("replication_num" = "1");
-- result:
-- !result
INSERT INTO t_${uuid0} VALUES
    (1, DEFAULT, DEFAULT, DEFAULT),
    (2, 10, DEFAULT, 200),
    (3, DEFAULT, DEFAULT, DEFAULT);
-- result:
-- !result
INSERT INTO t_${uuid0} (id) VALUES (4);
-- result:
-- !result
INSERT INTO t_${uuid0} (b, id, a) VALUES (DEFAULT, 5, 20), ('abc', 6, NULL);
-- result:
-- !result
INSERT INTO t_${uuid0} VALUES (7, NULL, NULL, DEFAULT);
-- result:
-- !result
INSERT INTO t_${uuid0} VALUES (DEFAULT, 99, 'rejected', 300);
-- result:
E: (1064, 'Getting analyzing error. Detail message: Column has no default value, column=id.')
-- !result
SELECT id, a, b, c FROM t_${uuid0} ORDER BY id;
-- result:
1	None	None	100
2	10	None	200
3	None	None	100
4	None	None	100
5	20	None	100
6	None	abc	100
7	None	None	100
-- !result
DROP TABLE t_${uuid0};
-- result:
-- !result