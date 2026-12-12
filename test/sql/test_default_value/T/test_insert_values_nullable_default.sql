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

INSERT INTO t_${uuid0} VALUES
    (1, DEFAULT, DEFAULT, DEFAULT),
    (2, 10, DEFAULT, 200),
    (3, DEFAULT, DEFAULT, DEFAULT);

INSERT INTO t_${uuid0} (id) VALUES (4);
INSERT INTO t_${uuid0} (b, id, a) VALUES (DEFAULT, 5, 20), ('abc', 6, NULL);
INSERT INTO t_${uuid0} VALUES (7, NULL, NULL, DEFAULT);
INSERT INTO t_${uuid0} VALUES (DEFAULT, 99, 'rejected', 300);

SELECT id, a, b, c FROM t_${uuid0} ORDER BY id;

DROP TABLE t_${uuid0};
