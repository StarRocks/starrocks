[sql]
select
  s_name,
  s_address
from
  supplier,
  nation
where
  s_suppkey in (
    select
      ps_suppkey
    from
      partsupp
    where
      ps_partkey in (
        select
          p_partkey
        from
          part
        where
          p_name like 'forest%'
      )
      and ps_availqty > (
        select
          0.5 * sum(l_quantity)
        from
          lineitem
        where
          l_partkey = ps_partkey
          and l_suppkey = ps_suppkey
          and l_shipdate >= date '1994-01-01'
          and l_shipdate < date '1994-01-01' + interval '1' year
      )
  )
  and s_nationkey = n_nationkey
  and n_name = 'CANADA'
order by
  s_name;
[scheduler]
PLAN FRAGMENT 0(F09)
  DOP: 16
  INSTANCES
    INSTANCE(0-F09#0)
      BE: 10001

PLAN FRAGMENT 1(F00)
  DOP: 16
  INSTANCES
    INSTANCE(1-F00#0)
      DESTINATIONS: 0-F09#0
      BE: 10001
      SCAN RANGES
        BUCKET SEQUENCES: [2, 5, 8, 11]
        0:OlapScanNode
          1. partitionID=1484,tabletID=1491
          2. partitionID=1484,tabletID=1497
          3. partitionID=1484,tabletID=1503
          4. partitionID=1484,tabletID=1509
    INSTANCE(2-F00#1)
      DESTINATIONS: 0-F09#0
      BE: 10002
      SCAN RANGES
        BUCKET SEQUENCES: [0, 3, 6, 9]
        0:OlapScanNode
          1. partitionID=1484,tabletID=1487
          2. partitionID=1484,tabletID=1493
          3. partitionID=1484,tabletID=1499
          4. partitionID=1484,tabletID=1505
    INSTANCE(3-F00#2)
      DESTINATIONS: 0-F09#0
      BE: 10003
      SCAN RANGES
        BUCKET SEQUENCES: [1, 4, 7, 10]
        0:OlapScanNode
          1. partitionID=1484,tabletID=1489
          2. partitionID=1484,tabletID=1495
          3. partitionID=1484,tabletID=1501
          4. partitionID=1484,tabletID=1507

PLAN FRAGMENT 2(F07)
  DOP: 16
  INSTANCES
    INSTANCE(4-F07#0)
      DESTINATIONS: 1-F00#0,2-F00#1,3-F00#2
      BE: 10003
      SCAN RANGES
        17:OlapScanNode
          1. partitionID=2442,tabletID=2443

PLAN FRAGMENT 3(F01)
  DOP: 16
  INSTANCES
    INSTANCE(5-F01#0)
      DESTINATIONS: 2-F00#1,3-F00#2,1-F00#0,2-F00#1,3-F00#2,1-F00#0,2-F00#1,3-F00#2,1-F00#0,2-F00#1,3-F00#2,1-F00#0
      BE: 10001
      SCAN RANGES
        BUCKET SEQUENCES: [16, 1, 4, 7, 10, 13]
        1:OlapScanNode
          1. partitionID=1440,tabletID=1445
          2. partitionID=1440,tabletID=1451
          3. partitionID=1440,tabletID=1457
          4. partitionID=1440,tabletID=1463
          5. partitionID=1440,tabletID=1469
          6. partitionID=1440,tabletID=1475
        2:OlapScanNode
          1. partitionID=1401,tabletID=1406
          2. partitionID=1401,tabletID=1412
          3. partitionID=1401,tabletID=1418
          4. partitionID=1401,tabletID=1424
          5. partitionID=1401,tabletID=1430
          6. partitionID=1401,tabletID=1436
    INSTANCE(6-F01#1)
      DESTINATIONS: 2-F00#1,3-F00#2,1-F00#0,2-F00#1,3-F00#2,1-F00#0,2-F00#1,3-F00#2,1-F00#0,2-F00#1,3-F00#2,1-F00#0
      BE: 10002
      SCAN RANGES
        BUCKET SEQUENCES: [17, 2, 5, 8, 11, 14]
        1:OlapScanNode
          1. partitionID=1440,tabletID=1447
          2. partitionID=1440,tabletID=1453
          3. partitionID=1440,tabletID=1459
          4. partitionID=1440,tabletID=1465
          5. partitionID=1440,tabletID=1471
          6. partitionID=1440,tabletID=1477
        2:OlapScanNode
          1. partitionID=1401,tabletID=1408
          2. partitionID=1401,tabletID=1414
          3. partitionID=1401,tabletID=1420
          4. partitionID=1401,tabletID=1426
          5. partitionID=1401,tabletID=1432
          6. partitionID=1401,tabletID=1438
    INSTANCE(7-F01#2)
      DESTINATIONS: 2-F00#1,3-F00#2,1-F00#0,2-F00#1,3-F00#2,1-F00#0,2-F00#1,3-F00#2,1-F00#0,2-F00#1,3-F00#2,1-F00#0
      BE: 10003
      SCAN RANGES
        BUCKET SEQUENCES: [0, 3, 6, 9, 12, 15]
        1:OlapScanNode
          1. partitionID=1440,tabletID=1443
          2. partitionID=1440,tabletID=1449
          3. partitionID=1440,tabletID=1455
          4. partitionID=1440,tabletID=1461
          5. partitionID=1440,tabletID=1467
          6. partitionID=1440,tabletID=1473
        2:OlapScanNode
          1. partitionID=1401,tabletID=1404
          2. partitionID=1401,tabletID=1410
          3. partitionID=1401,tabletID=1416
          4. partitionID=1401,tabletID=1422
          5. partitionID=1401,tabletID=1428
          6. partitionID=1401,tabletID=1434

PLAN FRAGMENT 4(F04)
  DOP: 16
  INSTANCES
    INSTANCE(8-F04#0)
      DESTINATIONS: 7-F01#2,5-F01#0,6-F01#1,7-F01#2,5-F01#0,6-F01#1,7-F01#2,5-F01#0,6-F01#1,7-F01#2,5-F01#0,6-F01#1,7-F01#2,5-F01#0,6-F01#1,7-F01#2,5-F01#0,6-F01#1
      BE: 10003
    INSTANCE(9-F04#1)
      DESTINATIONS: 7-F01#2,5-F01#0,6-F01#1,7-F01#2,5-F01#0,6-F01#1,7-F01#2,5-F01#0,6-F01#1,7-F01#2,5-F01#0,6-F01#1,7-F01#2,5-F01#0,6-F01#1,7-F01#2,5-F01#0,6-F01#1
      BE: 10002
    INSTANCE(10-F04#2)
      DESTINATIONS: 7-F01#2,5-F01#0,6-F01#1,7-F01#2,5-F01#0,6-F01#1,7-F01#2,5-F01#0,6-F01#1,7-F01#2,5-F01#0,6-F01#1,7-F01#2,5-F01#0,6-F01#1,7-F01#2,5-F01#0,6-F01#1
      BE: 10001

PLAN FRAGMENT 5(F03)
  DOP: 16
  INSTANCES
    INSTANCE(11-F03#0)
      DESTINATIONS: 8-F04#0,9-F04#1,10-F04#2
      BE: 10001
      SCAN RANGES
        6:OlapScanNode
          1. partitionID=1001,tabletID=1004
          2. partitionID=1001,tabletID=1010
          3. partitionID=1001,tabletID=1016
          4. partitionID=1001,tabletID=1022
          5. partitionID=1001,tabletID=1028
          6. partitionID=1001,tabletID=1034
          7. partitionID=1001,tabletID=1040
    INSTANCE(12-F03#1)
      DESTINATIONS: 8-F04#0,9-F04#1,10-F04#2
      BE: 10002
      SCAN RANGES
        6:OlapScanNode
          1. partitionID=1001,tabletID=1006
          2. partitionID=1001,tabletID=1012
          3. partitionID=1001,tabletID=1018
          4. partitionID=1001,tabletID=1024
          5. partitionID=1001,tabletID=1030
          6. partitionID=1001,tabletID=1036
          7. partitionID=1001,tabletID=1042
    INSTANCE(13-F03#2)
      DESTINATIONS: 8-F04#0,9-F04#1,10-F04#2
      BE: 10003
      SCAN RANGES
        6:OlapScanNode
          1. partitionID=1001,tabletID=1009
          2. partitionID=1001,tabletID=1015
          3. partitionID=1001,tabletID=1021
          4. partitionID=1001,tabletID=1027
          5. partitionID=1001,tabletID=1033
          6. partitionID=1001,tabletID=1039

[fragment]
PLAN FRAGMENT 0
 OUTPUT EXPRS:2: s_name | 3: s_address
  PARTITION: UNPARTITIONED

  RESULT SINK

  23:MERGING-EXCHANGE

PLAN FRAGMENT 1
 OUTPUT EXPRS:
  PARTITION: RANDOM

  STREAM DATA SINK
    EXCHANGE ID: 23
    UNPARTITIONED

  22:SORT
  |  order by: <slot 2> 2: s_name ASC
  |  offset: 0
  |  
  21:Project
  |  <slot 2> : 2: s_name
  |  <slot 3> : 3: s_address
  |  
  20:HASH JOIN
  |  join op: INNER JOIN (BROADCAST)
  |  colocate: false, reason: 
  |  equal join conjunct: 4: s_nationkey = 8: n_nationkey
  |  
  |----19:EXCHANGE
  |    
  16:Project
  |  <slot 2> : 2: s_name
  |  <slot 3> : 3: s_address
  |  <slot 4> : 4: s_nationkey
  |  
  15:HASH JOIN
  |  join op: LEFT SEMI JOIN (BUCKET_SHUFFLE)
  |  colocate: false, reason: 
  |  equal join conjunct: 1: s_suppkey = 13: ps_suppkey
  |  
  |----14:EXCHANGE
  |    
  0:OlapScanNode
     TABLE: supplier
     PREAGGREGATION: ON
     partitions=1/1
     rollup: supplier
     tabletRatio=12/12
     cardinality=1
     avgRowSize=73.0

PLAN FRAGMENT 2
 OUTPUT EXPRS:
  PARTITION: RANDOM

  STREAM DATA SINK
    EXCHANGE ID: 19
    UNPARTITIONED

  18:Project
  |  <slot 8> : 8: n_nationkey
  |  
  17:OlapScanNode
     TABLE: nation
     PREAGGREGATION: ON
     PREDICATES: 9: n_name = 'CANADA'
     partitions=1/1
     rollup: nation
     tabletRatio=1/1
     cardinality=1
     avgRowSize=29.0

PLAN FRAGMENT 3
 OUTPUT EXPRS:
  PARTITION: RANDOM

  STREAM DATA SINK
    EXCHANGE ID: 14
    BUCKET_SHUFFLE_HASH_PARTITIONED: 13: ps_suppkey

  13:Project
  |  <slot 13> : 13: ps_suppkey
  |  
  12:HASH JOIN
  |  join op: INNER JOIN (BUCKET_SHUFFLE)
  |  colocate: false, reason: 
  |  equal join conjunct: 12: ps_partkey = 28: L_PARTKEY
  |  equal join conjunct: 13: ps_suppkey = 29: L_SUPPKEY
  |  other join predicates: CAST(14: ps_availqty AS DOUBLE) > 0.5 * 44: sum
  |  
  |----11:EXCHANGE
  |    
  5:Project
  |  <slot 12> : 12: ps_partkey
  |  <slot 13> : 13: ps_suppkey
  |  <slot 14> : 14: ps_availqty
  |  
  4:HASH JOIN
  |  join op: LEFT SEMI JOIN (COLOCATE)
  |  colocate: true
  |  equal join conjunct: 12: ps_partkey = 17: p_partkey
  |  
  |----3:Project
  |    |  <slot 17> : 17: p_partkey
  |    |  
  |    2:OlapScanNode
  |       TABLE: part
  |       PREAGGREGATION: ON
  |       PREDICATES: 18: p_name LIKE 'forest%'
  |       partitions=1/1
  |       rollup: part
  |       tabletRatio=18/18
  |       cardinality=1
  |       avgRowSize=63.0
  |    
  1:OlapScanNode
     TABLE: partsupp
     PREAGGREGATION: ON
     partitions=1/1
     rollup: partsupp
     tabletRatio=18/18
     cardinality=1
     avgRowSize=20.0

PLAN FRAGMENT 4
 OUTPUT EXPRS:
  PARTITION: HASH_PARTITIONED: 28: L_PARTKEY, 29: L_SUPPKEY

  STREAM DATA SINK
    EXCHANGE ID: 11
    BUCKET_SHUFFLE_HASH_PARTITIONED: 28: L_PARTKEY

  10:AGGREGATE (merge finalize)
  |  output: sum(44: sum)
  |  group by: 28: L_PARTKEY, 29: L_SUPPKEY
  |  
  9:EXCHANGE

PLAN FRAGMENT 5
 OUTPUT EXPRS:
  PARTITION: RANDOM

  STREAM DATA SINK
    EXCHANGE ID: 09
    HASH_PARTITIONED: 28: L_PARTKEY, 29: L_SUPPKEY

  8:AGGREGATE (update serialize)
  |  STREAMING
  |  output: sum(31: L_QUANTITY)
  |  group by: 28: L_PARTKEY, 29: L_SUPPKEY
  |  
  7:Project
  |  <slot 28> : 28: L_PARTKEY
  |  <slot 29> : 29: L_SUPPKEY
  |  <slot 31> : 31: L_QUANTITY
  |  
  6:OlapScanNode
     TABLE: lineitem
     PREAGGREGATION: ON
     PREDICATES: 37: L_SHIPDATE >= '1994-01-01', 37: L_SHIPDATE <= '1994-12-31'
     partitions=1/1
     rollup: lineitem
     tabletRatio=20/20
     cardinality=1
     avgRowSize=24.0
[end]

