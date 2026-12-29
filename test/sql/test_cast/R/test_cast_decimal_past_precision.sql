-- name: test_cast_decimal_past_precision
create database decimal_precision_${uuid0};
-- result:
-- !result
use decimal_precision_${uuid0};
-- result:
-- !result
create table t (id int, n bigint, s varchar(32), d decimal(9, 2)) duplicate key(id) distributed by hash(id) buckets 1 properties ('replication_num'='1');
-- result:
-- !result
insert into t values (1, 100003, '100003', 1234567.89), (2, 999, '999.99', 999.99), (3, null, null, null);
-- result:
-- !result
select id, cast(n as decimal(5, 2)), cast(s as decimal(5, 2)), cast(d as decimal(5, 2)) from t order by id;
-- result:
1	None	None	None
2	999.00	999.99	999.99
3	None	None	None
-- !result
select cast('99999' as decimal(3, 0)), cast(999.995 as decimal(5, 2)), cast(999.99 as decimal(5, 2));
-- result:
None	None	999.99
-- !result
select cast([9999, 999] as array<decimal(3, 0)>);
-- result:
[null,999]
-- !result
create table target (id int, d decimal(5, 2)) duplicate key(id) distributed by hash(id) buckets 1 properties ('replication_num'='1');
-- result:
-- !result
set enable_insert_strict = true;
-- result:
-- !result
insert into target select id, n from t where id = 1;
-- result:
[REGEX].*Insert has filtered data.*
-- !result
insert into target select id, cast(n as decimal(5, 2)) from t where id = 1;
-- result:
-- !result
select * from target order by id;
-- result:
1	None
-- !result
set enable_decimal_cast_precision_check = false;
-- result:
-- !result
select id, cast(n as decimal(5, 2)), cast(d as decimal(5, 2)) from t order by id;
-- result:
1	100003.00	1234567.89
2	999.00	999.99
3	None	None
-- !result
select cast('99999' as decimal(3, 0));
-- result:
99999
-- !result
set enable_decimal_cast_precision_check = true;
-- result:
-- !result
create table lp (id int, k bigint) duplicate key(id) partition by list(k) (partition p9999 values in ('9999'), partition p999 values in ('999'), partition p5 values in ('5'), partition pnull values in (null)) distributed by hash(id) buckets 1 properties ('replication_num'='1');
-- result:
-- !result
insert into lp values (1, 9999), (2, 999), (3, 5), (4, null);
-- result:
-- !result
select id from lp where cast(k as decimal(3, 0)) > 0 order by id;
-- result:
2
3
-- !result
select id from lp where cast(k as decimal(3, 0)) != 5 order by id;
-- result:
2
-- !result
select id from lp where cast(k as decimal(3, 0)) in (999, 5) order by id;
-- result:
2
3
-- !result
select id from lp where cast(k as decimal(3, 0)) <=> null order by id;
-- result:
1
4
-- !result
select id from lp where cast(k as decimal(3, 0)) is null order by id;
-- result:
1
4
-- !result
set sql_mode = 'ERROR_IF_OVERFLOW';
-- result:
-- !result
select cast(n as decimal(5, 2)) from t where id = 1;
-- result:
[REGEX].*The type cast from other types to decimal overflows.*
-- !result
select cast(d as decimal(5, 2)) from t where id = 1;
-- result:
[REGEX].*The type cast from decimal to decimal overflows.*
-- !result
select id, cast(n as decimal(5, 2)), cast(d as decimal(5, 2)) from t where id > 1 order by id;
-- result:
2	999.00	999.99
3	None	None
-- !result
select cast('99999' as decimal(3, 0));
-- result:
[REGEX].*The type cast from string to decimal overflows.*
-- !result
select array_min(cast([9999] as array<decimal(3, 0)>));
-- result:
[REGEX].*The type cast from other types to decimal overflows.*
-- !result
select id from lp where cast(k as decimal(3, 0)) > 0 order by id;
-- result:
[REGEX].*The type cast from other types to decimal overflows.*
-- !result