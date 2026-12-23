#!/bin/bash

function test_explain_analyze() {
    analyze_output=$(${mysql_cmd} -e "$1")
    if grep -q "Summary" <<< "${analyze_output}"; then
        echo "Analyze profile succeeded"
    else
        echo "Analyze profile failed"
        exit 1
    fi
    # The Summary prints "?" for a counter the execution profile does not have. QueryPeakMemoryUsage
    # was read under a name the FE merge never writes, so it was always "?" (#68695).
    # On stderr: the SQL-tester shows a failed shell statement's stderr, not its stdout.
    if ! grep -q -E "QueryPeakMemoryUsage: [0-9]" <<< "${analyze_output}"; then
        echo "QueryPeakMemoryUsage has no value: $(grep -o -E 'QueryPeakMemoryUsage: [^,]*' <<< "${analyze_output}" | head -1)" >&2
        exit 1
    fi
}

sql=$(cat << EOF
explain analyze
select count(*) from t0;
EOF
)

test_explain_analyze "${sql}"
test_explain_analyze "set enable_runtime_adaptive_dop = true; ${sql}"
test_explain_analyze "set enable_spill = true; set spill_mode = 'force'; ${sql}"

sql=$(cat << EOF
explain analyze
insert into t0 select * from t0;
EOF
)

test_explain_analyze "${sql}"
test_explain_analyze "set enable_runtime_adaptive_dop = true; ${sql}"
test_explain_analyze "set enable_spill = true; set spill_mode = 'force'; ${sql}"

sql=$(cat << EOF
explain analyze select * from t0  left join[bucket] temp1 on t0.v1 = temp1.v1 limit 2;
EOF
)
test_explain_analyze "${sql}"
test_explain_analyze "set enable_runtime_adaptive_dop = true; ${sql}"
test_explain_analyze "set enable_spill = true; set spill_mode = 'force'; ${sql}"