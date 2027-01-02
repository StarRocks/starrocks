#!/bin/bash
# Kills a mysql client whose query is not done yet and prints the state in the final profile of that query.
# usage: test_disconnected_client_profile.sh <sending|running> <custom query id>

query_is=$1
query_id=$2
hint="/*+ SET_VAR(enable_profile = true, enable_async_profile = false, custom_query_id = '${query_id}') */"

function fail() {
    # On stderr: the SQL-tester shows a failed shell statement's stderr, not its stdout.
    echo "$1" >&2
    exit 1
}

if [ "${query_is}" = "sending" ]; then
    # 64 MB, far more than the socket buffers hold. Nobody reads more than one byte from the client, so the client stops
    # reading too, and the FE still has most of the result to send when the client is killed.
    sql="select ${hint} repeat('a', 100000) from table(generate_series(1, 640))"
else
    sql="select ${hint} sleep(60) from table(generate_series(1, 1))"
fi
exec 3< <(exec ${mysql_cmd} --quick -N -e "${sql}")
client=$!

if [ "${query_is}" = "sending" ]; then
    read -r -t 30 -n 1 -u 3 || fail "no result within 30 seconds"
else
    for _ in $(seq 30); do
        exec_state=$(${mysql_cmd} -N -e "show proc '/current_queries'" | grep -F "${query_id}" | grep -o -w RUNNING)
        [ -n "${exec_state}" ] && break
        sleep 1
    done
    [ -n "${exec_state}" ] || fail "the query does not run after 30 seconds"
    # The query is listed as RUNNING as soon as it is planned, which is a moment before it can be cancelled.
    sleep 1
fi
kill -9 ${client}

for _ in $(seq 60); do
    state=$(${mysql_cmd} -N -e "select regexp_extract(get_query_profile('${query_id}'), 'Query State: ([A-Za-z]+)', 1)")
    [ "${state}" = "Finished" ] || [ "${state}" = "Error" ] && break
    sleep 1
done
echo "${state}"
