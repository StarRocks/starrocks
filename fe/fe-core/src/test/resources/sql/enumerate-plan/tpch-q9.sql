[planCount]
10
[plan-1]
TOP-N (order by [[53: N_NAME ASC NULLS FIRST, 57: year DESC NULLS LAST]])
    TOP-N (order by [[53: N_NAME ASC NULLS FIRST, 57: year DESC NULLS LAST]])
        AGGREGATE ([GLOBAL] aggregate [{59: sum=sum(59: sum)}] group by [[53: N_NAME, 57: year]] having [null]
            EXCHANGE SHUFFLE[53, 57]
                AGGREGATE ([LOCAL] aggregate [{59: sum=sum(58: expr)}] group by [[53: N_NAME, 57: year]] having [null]
                    INNER JOIN (join-predicate [42: O_ORDERKEY = 19: L_ORDERKEY] post-join-predicate [null])
                        SCAN (columns[42: O_ORDERKEY, 46: O_ORDERDATE] predicate[null])
                        EXCHANGE SHUFFLE[19]
                            EXCHANGE SHUFFLE[19]
                                INNER JOIN (join-predicate [21: L_SUPPKEY = 11: S_SUPPKEY] post-join-predicate [null])
                                    INNER JOIN (join-predicate [20: L_PARTKEY = 1: P_PARTKEY] post-join-predicate [null])
                                        INNER JOIN (join-predicate [21: L_SUPPKEY = 37: PS_SUPPKEY AND 20: L_PARTKEY = 36: PS_PARTKEY] post-join-predicate [null])
                                            EXCHANGE SHUFFLE[20]
                                                SCAN (columns[19: L_ORDERKEY, 20: L_PARTKEY, 21: L_SUPPKEY, 23: L_QUANTITY, 24: L_EXTENDEDPRICE, 25: L_DISCOUNT] predicate[null])
                                            EXCHANGE SHUFFLE[36]
                                                SCAN (columns[36: PS_PARTKEY, 37: PS_SUPPKEY, 39: PS_SUPPLYCOST] predicate[null])
                                        EXCHANGE BROADCAST
                                            SCAN (columns[1: P_PARTKEY, 2: P_NAME] predicate[2: P_NAME LIKE %peru%])
                                    EXCHANGE BROADCAST
                                        INNER JOIN (join-predicate [14: S_NATIONKEY = 52: N_NATIONKEY] post-join-predicate [null])
                                            SCAN (columns[11: S_SUPPKEY, 14: S_NATIONKEY] predicate[null])
                                            EXCHANGE BROADCAST
                                                SCAN (columns[52: N_NATIONKEY, 53: N_NAME] predicate[null])
[end]
[plan-2]
TOP-N (order by [[53: N_NAME ASC NULLS FIRST, 57: year DESC NULLS LAST]])
    TOP-N (order by [[53: N_NAME ASC NULLS FIRST, 57: year DESC NULLS LAST]])
        AGGREGATE ([GLOBAL] aggregate [{59: sum=sum(59: sum)}] group by [[53: N_NAME, 57: year]] having [null]
            EXCHANGE SHUFFLE[53, 57]
                AGGREGATE ([LOCAL] aggregate [{59: sum=sum(58: expr)}] group by [[53: N_NAME, 57: year]] having [null]
                    INNER JOIN (join-predicate [42: O_ORDERKEY = 19: L_ORDERKEY] post-join-predicate [null])
                        SCAN (columns[42: O_ORDERKEY, 46: O_ORDERDATE] predicate[null])
                        EXCHANGE SHUFFLE[19]
                            EXCHANGE SHUFFLE[19]
                                INNER JOIN (join-predicate [21: L_SUPPKEY = 11: S_SUPPKEY] post-join-predicate [null])
                                    INNER JOIN (join-predicate [20: L_PARTKEY = 1: P_PARTKEY] post-join-predicate [null])
                                        EXCHANGE SHUFFLE[20]
                                            INNER JOIN (join-predicate [21: L_SUPPKEY = 37: PS_SUPPKEY AND 20: L_PARTKEY = 36: PS_PARTKEY] post-join-predicate [null])
                                                EXCHANGE SHUFFLE[20]
                                                    SCAN (columns[19: L_ORDERKEY, 20: L_PARTKEY, 21: L_SUPPKEY, 23: L_QUANTITY, 24: L_EXTENDEDPRICE, 25: L_DISCOUNT] predicate[null])
                                                EXCHANGE SHUFFLE[36]
                                                    SCAN (columns[36: PS_PARTKEY, 37: PS_SUPPKEY, 39: PS_SUPPLYCOST] predicate[null])
                                        EXCHANGE SHUFFLE[1]
                                            SCAN (columns[1: P_PARTKEY, 2: P_NAME] predicate[2: P_NAME LIKE %peru%])
                                    EXCHANGE BROADCAST
                                        INNER JOIN (join-predicate [14: S_NATIONKEY = 52: N_NATIONKEY] post-join-predicate [null])
                                            SCAN (columns[11: S_SUPPKEY, 14: S_NATIONKEY] predicate[null])
                                            EXCHANGE BROADCAST
                                                SCAN (columns[52: N_NATIONKEY, 53: N_NAME] predicate[null])
[end]
[plan-3]
TOP-N (order by [[53: N_NAME ASC NULLS FIRST, 57: year DESC NULLS LAST]])
    TOP-N (order by [[53: N_NAME ASC NULLS FIRST, 57: year DESC NULLS LAST]])
        AGGREGATE ([GLOBAL] aggregate [{59: sum=sum(59: sum)}] group by [[53: N_NAME, 57: year]] having [null]
            EXCHANGE SHUFFLE[53, 57]
                AGGREGATE ([LOCAL] aggregate [{59: sum=sum(58: expr)}] group by [[53: N_NAME, 57: year]] having [null]
                    INNER JOIN (join-predicate [42: O_ORDERKEY = 19: L_ORDERKEY] post-join-predicate [null])
                        SCAN (columns[42: O_ORDERKEY, 46: O_ORDERDATE] predicate[null])
                        EXCHANGE SHUFFLE[19]
                            EXCHANGE SHUFFLE[19]
                                INNER JOIN (join-predicate [21: L_SUPPKEY = 11: S_SUPPKEY] post-join-predicate [null])
                                    EXCHANGE SHUFFLE[21]
                                        INNER JOIN (join-predicate [20: L_PARTKEY = 1: P_PARTKEY] post-join-predicate [null])
                                            INNER JOIN (join-predicate [21: L_SUPPKEY = 37: PS_SUPPKEY AND 20: L_PARTKEY = 36: PS_PARTKEY] post-join-predicate [null])
                                                EXCHANGE SHUFFLE[20]
                                                    SCAN (columns[19: L_ORDERKEY, 20: L_PARTKEY, 21: L_SUPPKEY, 23: L_QUANTITY, 24: L_EXTENDEDPRICE, 25: L_DISCOUNT] predicate[null])
                                                EXCHANGE SHUFFLE[36]
                                                    SCAN (columns[36: PS_PARTKEY, 37: PS_SUPPKEY, 39: PS_SUPPLYCOST] predicate[null])
                                            EXCHANGE BROADCAST
                                                SCAN (columns[1: P_PARTKEY, 2: P_NAME] predicate[2: P_NAME LIKE %peru%])
                                    EXCHANGE SHUFFLE[11]
                                        INNER JOIN (join-predicate [14: S_NATIONKEY = 52: N_NATIONKEY] post-join-predicate [null])
                                            SCAN (columns[11: S_SUPPKEY, 14: S_NATIONKEY] predicate[null])
                                            EXCHANGE BROADCAST
                                                SCAN (columns[52: N_NATIONKEY, 53: N_NAME] predicate[null])
[end]
[plan-4]
TOP-N (order by [[53: N_NAME ASC NULLS FIRST, 57: year DESC NULLS LAST]])
    TOP-N (order by [[53: N_NAME ASC NULLS FIRST, 57: year DESC NULLS LAST]])
        AGGREGATE ([GLOBAL] aggregate [{59: sum=sum(59: sum)}] group by [[53: N_NAME, 57: year]] having [null]
            EXCHANGE SHUFFLE[53, 57]
                AGGREGATE ([LOCAL] aggregate [{59: sum=sum(58: expr)}] group by [[53: N_NAME, 57: year]] having [null]
                    INNER JOIN (join-predicate [42: O_ORDERKEY = 19: L_ORDERKEY] post-join-predicate [null])
                        SCAN (columns[42: O_ORDERKEY, 46: O_ORDERDATE] predicate[null])
                        EXCHANGE SHUFFLE[19]
                            EXCHANGE SHUFFLE[19]
                                INNER JOIN (join-predicate [21: L_SUPPKEY = 11: S_SUPPKEY] post-join-predicate [null])
                                    EXCHANGE SHUFFLE[21]
                                        INNER JOIN (join-predicate [20: L_PARTKEY = 1: P_PARTKEY] post-join-predicate [null])
                                            EXCHANGE SHUFFLE[20]
                                                INNER JOIN (join-predicate [21: L_SUPPKEY = 37: PS_SUPPKEY AND 20: L_PARTKEY = 36: PS_PARTKEY] post-join-predicate [null])
                                                    EXCHANGE SHUFFLE[20]
                                                        SCAN (columns[19: L_ORDERKEY, 20: L_PARTKEY, 21: L_SUPPKEY, 23: L_QUANTITY, 24: L_EXTENDEDPRICE, 25: L_DISCOUNT] predicate[null])
                                                    EXCHANGE SHUFFLE[36]
                                                        SCAN (columns[36: PS_PARTKEY, 37: PS_SUPPKEY, 39: PS_SUPPLYCOST] predicate[null])
                                            EXCHANGE SHUFFLE[1]
                                                SCAN (columns[1: P_PARTKEY, 2: P_NAME] predicate[2: P_NAME LIKE %peru%])
                                    EXCHANGE SHUFFLE[11]
                                        INNER JOIN (join-predicate [14: S_NATIONKEY = 52: N_NATIONKEY] post-join-predicate [null])
                                            SCAN (columns[11: S_SUPPKEY, 14: S_NATIONKEY] predicate[null])
                                            EXCHANGE BROADCAST
                                                SCAN (columns[52: N_NATIONKEY, 53: N_NAME] predicate[null])
[end]
[plan-5]
TOP-N (order by [[53: N_NAME ASC NULLS FIRST, 57: year DESC NULLS LAST]])
    TOP-N (order by [[53: N_NAME ASC NULLS FIRST, 57: year DESC NULLS LAST]])
        AGGREGATE ([GLOBAL] aggregate [{59: sum=sum(59: sum)}] group by [[53: N_NAME, 57: year]] having [null]
            EXCHANGE SHUFFLE[53, 57]
                AGGREGATE ([LOCAL] aggregate [{59: sum=sum(58: expr)}] group by [[53: N_NAME, 57: year]] having [null]
                    INNER JOIN (join-predicate [21: L_SUPPKEY = 11: S_SUPPKEY] post-join-predicate [null])
                        INNER JOIN (join-predicate [42: O_ORDERKEY = 19: L_ORDERKEY] post-join-predicate [null])
                            SCAN (columns[42: O_ORDERKEY, 46: O_ORDERDATE] predicate[null])
                            EXCHANGE SHUFFLE[19]
                                EXCHANGE SHUFFLE[19]
                                    INNER JOIN (join-predicate [20: L_PARTKEY = 1: P_PARTKEY] post-join-predicate [null])
                                        INNER JOIN (join-predicate [21: L_SUPPKEY = 37: PS_SUPPKEY AND 20: L_PARTKEY = 36: PS_PARTKEY] post-join-predicate [null])
                                            EXCHANGE SHUFFLE[20]
                                                SCAN (columns[19: L_ORDERKEY, 20: L_PARTKEY, 21: L_SUPPKEY, 23: L_QUANTITY, 24: L_EXTENDEDPRICE, 25: L_DISCOUNT] predicate[null])
                                            EXCHANGE SHUFFLE[36]
                                                SCAN (columns[36: PS_PARTKEY, 37: PS_SUPPKEY, 39: PS_SUPPLYCOST] predicate[null])
                                        EXCHANGE BROADCAST
                                            SCAN (columns[1: P_PARTKEY, 2: P_NAME] predicate[2: P_NAME LIKE %peru%])
                        EXCHANGE BROADCAST
                            INNER JOIN (join-predicate [14: S_NATIONKEY = 52: N_NATIONKEY] post-join-predicate [null])
                                SCAN (columns[11: S_SUPPKEY, 14: S_NATIONKEY] predicate[null])
                                EXCHANGE BROADCAST
                                    SCAN (columns[52: N_NATIONKEY, 53: N_NAME] predicate[null])
[end]
[plan-6]
TOP-N (order by [[53: N_NAME ASC NULLS FIRST, 57: year DESC NULLS LAST]])
    TOP-N (order by [[53: N_NAME ASC NULLS FIRST, 57: year DESC NULLS LAST]])
        AGGREGATE ([GLOBAL] aggregate [{59: sum=sum(59: sum)}] group by [[53: N_NAME, 57: year]] having [null]
            EXCHANGE SHUFFLE[53, 57]
                AGGREGATE ([LOCAL] aggregate [{59: sum=sum(58: expr)}] group by [[53: N_NAME, 57: year]] having [null]
                    INNER JOIN (join-predicate [21: L_SUPPKEY = 11: S_SUPPKEY] post-join-predicate [null])
                        INNER JOIN (join-predicate [42: O_ORDERKEY = 19: L_ORDERKEY] post-join-predicate [null])
                            SCAN (columns[42: O_ORDERKEY, 46: O_ORDERDATE] predicate[null])
                            EXCHANGE SHUFFLE[19]
                                EXCHANGE SHUFFLE[19]
                                    INNER JOIN (join-predicate [20: L_PARTKEY = 1: P_PARTKEY] post-join-predicate [null])
                                        EXCHANGE SHUFFLE[20]
                                            INNER JOIN (join-predicate [21: L_SUPPKEY = 37: PS_SUPPKEY AND 20: L_PARTKEY = 36: PS_PARTKEY] post-join-predicate [null])
                                                EXCHANGE SHUFFLE[20]
                                                    SCAN (columns[19: L_ORDERKEY, 20: L_PARTKEY, 21: L_SUPPKEY, 23: L_QUANTITY, 24: L_EXTENDEDPRICE, 25: L_DISCOUNT] predicate[null])
                                                EXCHANGE SHUFFLE[36]
                                                    SCAN (columns[36: PS_PARTKEY, 37: PS_SUPPKEY, 39: PS_SUPPLYCOST] predicate[null])
                                        EXCHANGE SHUFFLE[1]
                                            SCAN (columns[1: P_PARTKEY, 2: P_NAME] predicate[2: P_NAME LIKE %peru%])
                        EXCHANGE BROADCAST
                            INNER JOIN (join-predicate [14: S_NATIONKEY = 52: N_NATIONKEY] post-join-predicate [null])
                                SCAN (columns[11: S_SUPPKEY, 14: S_NATIONKEY] predicate[null])
                                EXCHANGE BROADCAST
                                    SCAN (columns[52: N_NATIONKEY, 53: N_NAME] predicate[null])
[end]
[plan-7]
TOP-N (order by [[53: N_NAME ASC NULLS FIRST, 57: year DESC NULLS LAST]])
    TOP-N (order by [[53: N_NAME ASC NULLS FIRST, 57: year DESC NULLS LAST]])
        AGGREGATE ([GLOBAL] aggregate [{59: sum=sum(59: sum)}] group by [[53: N_NAME, 57: year]] having [null]
            EXCHANGE SHUFFLE[53, 57]
                AGGREGATE ([LOCAL] aggregate [{59: sum=sum(58: expr)}] group by [[53: N_NAME, 57: year]] having [null]
                    INNER JOIN (join-predicate [14: S_NATIONKEY = 52: N_NATIONKEY] post-join-predicate [null])
                        INNER JOIN (join-predicate [42: O_ORDERKEY = 19: L_ORDERKEY] post-join-predicate [null])
                            SCAN (columns[42: O_ORDERKEY, 46: O_ORDERDATE] predicate[null])
                            EXCHANGE SHUFFLE[19]
                                EXCHANGE SHUFFLE[19]
                                    INNER JOIN (join-predicate [21: L_SUPPKEY = 11: S_SUPPKEY] post-join-predicate [null])
                                        INNER JOIN (join-predicate [20: L_PARTKEY = 1: P_PARTKEY] post-join-predicate [null])
                                            INNER JOIN (join-predicate [21: L_SUPPKEY = 37: PS_SUPPKEY AND 20: L_PARTKEY = 36: PS_PARTKEY] post-join-predicate [null])
                                                EXCHANGE SHUFFLE[20]
                                                    SCAN (columns[19: L_ORDERKEY, 20: L_PARTKEY, 21: L_SUPPKEY, 23: L_QUANTITY, 24: L_EXTENDEDPRICE, 25: L_DISCOUNT] predicate[null])
                                                EXCHANGE SHUFFLE[36]
                                                    SCAN (columns[36: PS_PARTKEY, 37: PS_SUPPKEY, 39: PS_SUPPLYCOST] predicate[null])
                                            EXCHANGE BROADCAST
                                                SCAN (columns[1: P_PARTKEY, 2: P_NAME] predicate[2: P_NAME LIKE %peru%])
                                        EXCHANGE BROADCAST
                                            SCAN (columns[11: S_SUPPKEY, 14: S_NATIONKEY] predicate[null])
                        EXCHANGE BROADCAST
                            SCAN (columns[52: N_NATIONKEY, 53: N_NAME] predicate[null])
[end]
[plan-8]
TOP-N (order by [[53: N_NAME ASC NULLS FIRST, 57: year DESC NULLS LAST]])
    TOP-N (order by [[53: N_NAME ASC NULLS FIRST, 57: year DESC NULLS LAST]])
        AGGREGATE ([GLOBAL] aggregate [{59: sum=sum(59: sum)}] group by [[53: N_NAME, 57: year]] having [null]
            EXCHANGE SHUFFLE[53, 57]
                AGGREGATE ([LOCAL] aggregate [{59: sum=sum(58: expr)}] group by [[53: N_NAME, 57: year]] having [null]
                    INNER JOIN (join-predicate [14: S_NATIONKEY = 52: N_NATIONKEY] post-join-predicate [null])
                        INNER JOIN (join-predicate [42: O_ORDERKEY = 19: L_ORDERKEY] post-join-predicate [null])
                            SCAN (columns[42: O_ORDERKEY, 46: O_ORDERDATE] predicate[null])
                            EXCHANGE SHUFFLE[19]
                                EXCHANGE SHUFFLE[19]
                                    INNER JOIN (join-predicate [21: L_SUPPKEY = 11: S_SUPPKEY] post-join-predicate [null])
                                        INNER JOIN (join-predicate [20: L_PARTKEY = 1: P_PARTKEY] post-join-predicate [null])
                                            EXCHANGE SHUFFLE[20]
                                                INNER JOIN (join-predicate [21: L_SUPPKEY = 37: PS_SUPPKEY AND 20: L_PARTKEY = 36: PS_PARTKEY] post-join-predicate [null])
                                                    EXCHANGE SHUFFLE[20]
                                                        SCAN (columns[19: L_ORDERKEY, 20: L_PARTKEY, 21: L_SUPPKEY, 23: L_QUANTITY, 24: L_EXTENDEDPRICE, 25: L_DISCOUNT] predicate[null])
                                                    EXCHANGE SHUFFLE[36]
                                                        SCAN (columns[36: PS_PARTKEY, 37: PS_SUPPKEY, 39: PS_SUPPLYCOST] predicate[null])
                                            EXCHANGE SHUFFLE[1]
                                                SCAN (columns[1: P_PARTKEY, 2: P_NAME] predicate[2: P_NAME LIKE %peru%])
                                        EXCHANGE BROADCAST
                                            SCAN (columns[11: S_SUPPKEY, 14: S_NATIONKEY] predicate[null])
                        EXCHANGE BROADCAST
                            SCAN (columns[52: N_NATIONKEY, 53: N_NAME] predicate[null])
[end]
[plan-9]
TOP-N (order by [[53: N_NAME ASC NULLS FIRST, 57: year DESC NULLS LAST]])
    TOP-N (order by [[53: N_NAME ASC NULLS FIRST, 57: year DESC NULLS LAST]])
        AGGREGATE ([GLOBAL] aggregate [{59: sum=sum(59: sum)}] group by [[53: N_NAME, 57: year]] having [null]
            EXCHANGE SHUFFLE[53, 57]
                AGGREGATE ([LOCAL] aggregate [{59: sum=sum(58: expr)}] group by [[53: N_NAME, 57: year]] having [null]
                    INNER JOIN (join-predicate [14: S_NATIONKEY = 52: N_NATIONKEY] post-join-predicate [null])
                        INNER JOIN (join-predicate [42: O_ORDERKEY = 19: L_ORDERKEY] post-join-predicate [null])
                            SCAN (columns[42: O_ORDERKEY, 46: O_ORDERDATE] predicate[null])
                            EXCHANGE SHUFFLE[19]
                                EXCHANGE SHUFFLE[19]
                                    INNER JOIN (join-predicate [21: L_SUPPKEY = 11: S_SUPPKEY] post-join-predicate [null])
                                        EXCHANGE SHUFFLE[21]
                                            INNER JOIN (join-predicate [20: L_PARTKEY = 1: P_PARTKEY] post-join-predicate [null])
                                                INNER JOIN (join-predicate [21: L_SUPPKEY = 37: PS_SUPPKEY AND 20: L_PARTKEY = 36: PS_PARTKEY] post-join-predicate [null])
                                                    EXCHANGE SHUFFLE[20]
                                                        SCAN (columns[19: L_ORDERKEY, 20: L_PARTKEY, 21: L_SUPPKEY, 23: L_QUANTITY, 24: L_EXTENDEDPRICE, 25: L_DISCOUNT] predicate[null])
                                                    EXCHANGE SHUFFLE[36]
                                                        SCAN (columns[36: PS_PARTKEY, 37: PS_SUPPKEY, 39: PS_SUPPLYCOST] predicate[null])
                                                EXCHANGE BROADCAST
                                                    SCAN (columns[1: P_PARTKEY, 2: P_NAME] predicate[2: P_NAME LIKE %peru%])
                                        EXCHANGE SHUFFLE[11]
                                            SCAN (columns[11: S_SUPPKEY, 14: S_NATIONKEY] predicate[null])
                        EXCHANGE BROADCAST
                            SCAN (columns[52: N_NATIONKEY, 53: N_NAME] predicate[null])
[end]
[plan-10]
TOP-N (order by [[53: N_NAME ASC NULLS FIRST, 57: year DESC NULLS LAST]])
    TOP-N (order by [[53: N_NAME ASC NULLS FIRST, 57: year DESC NULLS LAST]])
        AGGREGATE ([GLOBAL] aggregate [{59: sum=sum(59: sum)}] group by [[53: N_NAME, 57: year]] having [null]
            EXCHANGE SHUFFLE[53, 57]
                AGGREGATE ([LOCAL] aggregate [{59: sum=sum(58: expr)}] group by [[53: N_NAME, 57: year]] having [null]
                    INNER JOIN (join-predicate [14: S_NATIONKEY = 52: N_NATIONKEY] post-join-predicate [null])
                        INNER JOIN (join-predicate [42: O_ORDERKEY = 19: L_ORDERKEY] post-join-predicate [null])
                            SCAN (columns[42: O_ORDERKEY, 46: O_ORDERDATE] predicate[null])
                            EXCHANGE SHUFFLE[19]
                                EXCHANGE SHUFFLE[19]
                                    INNER JOIN (join-predicate [21: L_SUPPKEY = 11: S_SUPPKEY] post-join-predicate [null])
                                        EXCHANGE SHUFFLE[21]
                                            INNER JOIN (join-predicate [20: L_PARTKEY = 1: P_PARTKEY] post-join-predicate [null])
                                                EXCHANGE SHUFFLE[20]
                                                    INNER JOIN (join-predicate [21: L_SUPPKEY = 37: PS_SUPPKEY AND 20: L_PARTKEY = 36: PS_PARTKEY] post-join-predicate [null])
                                                        EXCHANGE SHUFFLE[20]
                                                            SCAN (columns[19: L_ORDERKEY, 20: L_PARTKEY, 21: L_SUPPKEY, 23: L_QUANTITY, 24: L_EXTENDEDPRICE, 25: L_DISCOUNT] predicate[null])
                                                        EXCHANGE SHUFFLE[36]
                                                            SCAN (columns[36: PS_PARTKEY, 37: PS_SUPPKEY, 39: PS_SUPPLYCOST] predicate[null])
                                                EXCHANGE SHUFFLE[1]
                                                    SCAN (columns[1: P_PARTKEY, 2: P_NAME] predicate[2: P_NAME LIKE %peru%])
                                        EXCHANGE SHUFFLE[11]
                                            SCAN (columns[11: S_SUPPKEY, 14: S_NATIONKEY] predicate[null])
                        EXCHANGE BROADCAST
                            SCAN (columns[52: N_NATIONKEY, 53: N_NAME] predicate[null])
[end]