-- name: test_cast_decimal_past_precision
create database decimal_precision_${uuid0};
use decimal_precision_${uuid0};
create table t (id int, n bigint, s varchar(32), d decimal(9, 2)) duplicate key(id) distributed by hash(id) buckets 1 properties ('replication_num'='1');
insert into t values (1, 100003, '100003', 1234567.89), (2, 999, '999.99', 999.99), (3, null, null, null);
-- An explicit cast gives NULL for a value with more digits than the precision, which the storage type could hold
select id, cast(n as decimal(5, 2)), cast(s as decimal(5, 2)), cast(d as decimal(5, 2)) from t order by id;
select cast('99999' as decimal(3, 0)), cast(999.995 as decimal(5, 2)), cast(999.99 as decimal(5, 2));
select cast([9999, 999] as array<decimal(3, 0)>);
-- An implicit cast leaves such a value to the sink
create table target (id int, d decimal(5, 2)) duplicate key(id) distributed by hash(id) buckets 1 properties ('replication_num'='1');
set enable_insert_strict = true;
insert into target select id, n from t where id = 1;
insert into target select id, cast(n as decimal(5, 2)) from t where id = 1;
select * from target order by id;
-- The session variable turns the check off
set enable_decimal_cast_precision_check = false;
select id, cast(n as decimal(5, 2)), cast(d as decimal(5, 2)) from t order by id;
select cast('99999' as decimal(3, 0));
set enable_decimal_cast_precision_check = true;
-- ERROR_IF_OVERFLOW raises the overflow error instead, but not for a NULL row
set sql_mode = 'ERROR_IF_OVERFLOW';
select cast(n as decimal(5, 2)) from t where id = 1;
select cast(d as decimal(5, 2)) from t where id = 1;
select id, cast(n as decimal(5, 2)), cast(d as decimal(5, 2)) from t where id > 1 order by id;
select cast('99999' as decimal(3, 0));
select array_min(cast([9999] as array<decimal(3, 0)>));
