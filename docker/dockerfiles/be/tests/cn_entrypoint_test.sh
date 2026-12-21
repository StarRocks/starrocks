#!/usr/bin/env bash
# Tests cn_entrypoint.sh against a fake FE. Usage: bash cn_entrypoint_test.sh
#
# The fake `mysql` keeps the registered compute nodes in a file and behaves like FE where
# the entrypoint depends on it: SHOW COMPUTE NODES prints a header only when nodes exist,
# ADD rejects an existing host:port, and DROP ... FROM WAREHOUSE checks the warehouse.
set -u

here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../../../.." && pwd)
work=$(mktemp -d) || exit 1
trap 'rm -rf "$work"' EXIT

mkdir -p "$work/bin" "$work/root/cn/bin" "$work/root/cn/conf"
cp "$repo/bin/common.sh" "$work/root/cn/bin/"
printf '#!/bin/bash\nexit 3\n' > "$work/root/cn/bin/start_cn.sh"
# Shorter probe timeout and interval, so the timeout cases take seconds.
sed -e 's/^PROBE_TIMEOUT=60$/PROBE_TIMEOUT=4/' -e 's/^PROBE_INTERVAL=2$/PROBE_INTERVAL=1/' \
    "$here/../cn_entrypoint.sh" > "$work/cn_entrypoint.sh"

cat > "$work/bin/hostname" <<'EOF'
#!/bin/bash
case "$1" in -i) echo 10.0.0.1 ;; -f) echo cn-0.cn-svc.ns.svc.cluster.local ;; esac
EOF

cat > "$work/bin/mysql" <<'EOF'
#!/bin/bash
# State lines: id<TAB>host<TAB>port<TAB>warehouse
state=$FAKE_DIR/nodes
while [[ $# -gt 0 ]]; do [[ "$1" == "-e" ]] && sql="$2"; shift; done
echo "$sql" >> "$FAKE_DIR/sql.log"
touch "$state"
re_hp='"([^:"]+):([0-9]+)"'
re_into='INTO WAREHOUSE `([^`]+)`;'
re_from='FROM WAREHOUSE `([^`]+)`'
case "$sql" in
  "SHOW COMPUTE NODES;")
    [[ -e "$FAKE_DIR/show_fail" ]] && exit 1
    [[ -s "$state" ]] || exit 0
    if [[ -e "$FAKE_DIR/shared_nothing" ]]; then
      printf 'ComputeNodeId\tIP\tHeartbeatPort\tBePort\tAlive\tErrMsg\n'
      awk -F'\t' -v OFS='\t' '{print $1,$2,$3,9060,"true",""}' "$state"
    else
      printf 'ComputeNodeId\tIP\tHeartbeatPort\tBePort\tAlive\tErrMsg\tStarletPort\tWorkerId\tWarehouseName\tTabletNum\n'
      awk -F'\t' -v OFS='\t' '{print $1,$2,$3,9060,"true","",9070,$1,$4,0}' "$state"
    fi ;;
  CREATE\ WAREHOUSE*) ;;
  *ADD\ COMPUTE\ NODE*)
    [[ "$sql" =~ $re_hp ]]; h=${BASH_REMATCH[1]}; p=${BASH_REMATCH[2]}
    wh=default_warehouse; [[ "$sql" =~ $re_into ]] && wh=${BASH_REMATCH[1]}
    [[ -e "$FAKE_DIR/add_fail" ]] && { echo "ERROR: add failed" >&2; exit 1; }
    if awk -F'\t' -v h="$h" -v p="$p" '$2==h && $3==p {f=1} END{exit !f}' "$state"; then
      echo "ERROR 1064: Compute node already exists with same host $h and port $p" >&2; exit 1
    fi
    printf '%s\t%s\t%s\t%s\n' "$RANDOM" "$h" "$p" "$wh" >> "$state" ;;
  *DROP\ COMPUTE\ NODE*)
    [[ "$sql" =~ $re_hp ]]; h=${BASH_REMATCH[1]}; p=${BASH_REMATCH[2]}
    wh=; [[ "$sql" =~ $re_from ]] && wh=${BASH_REMATCH[1]}
    if ! awk -F'\t' -v h="$h" -v p="$p" -v w="$wh" '$2==h && $3==p && (w=="" || $4==w) {f=1} END{exit !f}' "$state"; then
      echo "ERROR: compute node does not exist in warehouse $wh" >&2; exit 1
    fi
    awk -F'\t' -v h="$h" -v p="$p" '!($2==h && $3==p)' "$state" > "$state.new" && mv "$state.new" "$state" ;;
  *) echo "unexpected SQL: $sql" >&2; exit 1 ;;
esac
EOF
chmod +x "$work/bin/hostname" "$work/bin/mysql" "$work/root/cn/bin/start_cn.sh"

failed=0

# Usage: run <name> <expected exit> <expected nodes> <seed nodes> [flags...]
# Nodes are ";"-separated host:port:warehouse. The CN process exits 3, so a CN that
# registered and started exits 3, and one that gave up exits 1.
# The environment is passed through, e.g. KUBE_STARROCKS_MULTI_WAREHOUSE and HOST_TYPE.
run()
{
    local name=$1 want_rc=$2 want_nodes=$3 seed=$4 rows r h p w rc got want
    shift 4
    export FAKE_DIR=$work/state
    rm -rf "$FAKE_DIR" && mkdir -p "$FAKE_DIR"
    : > "$FAKE_DIR/sql.log"
    IFS=';' read -ra rows <<< "$seed"
    for r in "${rows[@]}"; do
        [[ -z "$r" ]] && continue
        IFS=':' read -r h p w <<< "$r"
        printf '%s\t%s\t%s\t%s\n' "$RANDOM" "$h" "$p" "$w" >> "$FAKE_DIR/nodes"
    done
    for r in "$@"; do touch "$FAKE_DIR/$r"; done

    PATH=$work/bin:$PATH STARROCKS_ROOT=$work/root LOG_CONSOLE=1 \
        bash "$work/cn_entrypoint.sh" fe-svc > "$FAKE_DIR/out.log" 2>&1
    rc=$?
    got=$(awk -F'\t' '{print $2":"$3":"$4}' "$FAKE_DIR/nodes" 2>/dev/null | sort | paste -sd';')
    want=$(tr ';' '\n' <<< "$want_nodes" | sed '/^$/d' | sort | paste -sd';')
    if [[ "$rc" == "$want_rc" && "$got" == "$want" ]]; then
        echo "PASS: $name"
    else
        echo "FAIL: $name: exit $rc (want $want_rc), nodes [$got] (want [$want])"
        sed 's/^/    /' "$FAKE_DIR/out.log"
        sed 's/^/    sql: /' "$FAKE_DIR/sql.log"
        failed=1
    fi
}

conf() { printf "$@" > "$work/root/cn/conf/cn.conf"; }

conf 'heartbeat_service_port = 9050\n'

export KUBE_STARROCKS_MULTI_WAREHOUSE=batch
run 'registers into the target warehouse'               3 '10.0.0.1:9050:batch' ''
run 'an existing registration in the target is kept'    3 '10.0.0.1:9050:batch' '10.0.0.1:9050:batch'
run 'a stale registration in default_warehouse moves'   3 '10.0.0.1:9050:batch' '10.0.0.1:9050:default_warehouse'
run 'a stale registration in another warehouse moves'   3 '10.0.0.1:9050:batch;10.0.0.9:9050:serving' \
                                                          '10.0.0.1:9050:serving;10.0.0.9:9050:serving'
if ! grep -Fxq 'ALTER SYSTEM DROP COMPUTE NODE "10.0.0.1:9050" FROM WAREHOUSE `serving`;' "$FAKE_DIR/sql.log"; then
    echo 'FAIL: DROP should specify the stale warehouse'; failed=1
fi
run 'the same IP on another port is not this CN'        3 '10.0.0.1:9051:serving;10.0.0.1:9050:batch' '10.0.0.1:9051:serving'
run 'an IP with this IP as prefix is not this CN'       3 '10.0.0.12:9050:serving;10.0.0.1:9050:batch' '10.0.0.12:9050:serving'
run 'gives up when ADD keeps failing'                   1 '' '' add_fail
run 'gives up when FE is unreachable'                   1 '' '' show_fail
if grep -qv '^SHOW COMPUTE NODES;$' "$FAKE_DIR/sql.log"; then
    echo 'FAIL: a failed lookup should not change registrations'; failed=1
fi
HOST_TYPE=FQDN run 'FQDN registers by host name'        3 'cn-0.cn-svc.ns.svc.cluster.local:9050:batch;10.0.0.1:9050:serving' \
                                                          '10.0.0.1:9050:serving'
export KUBE_STARROCKS_MULTI_WAREHOUSE='`select`'
run 'registers into a backtick-quoted warehouse'        3 '10.0.0.1:9050:select' ''
if ! grep -Fxq 'CREATE WAREHOUSE IF NOT EXISTS `select`;' "$FAKE_DIR/sql.log"; then
    echo 'FAIL: CREATE should quote the warehouse name once'; failed=1
fi
run 'keeps an existing registration with a quoted target' 3 '10.0.0.1:9050:select' '10.0.0.1:9050:select'
if grep -qv '^SHOW COMPUTE NODES;$' "$FAKE_DIR/sql.log"; then
    echo 'FAIL: matching a quoted target should only query FE'; failed=1
fi
KUBE_STARROCKS_MULTI_WAREHOUSE=" 'batch' " run 'normalizes a string-quoted warehouse' 3 '10.0.0.1:9050:batch' ''
unset KUBE_STARROCKS_MULTI_WAREHOUSE
run 'registers into default_warehouse without a target' 3 '10.0.0.1:9050:default_warehouse' ''
run 'a stale registration in batch moves to default'    3 '10.0.0.1:9050:default_warehouse' '10.0.0.1:9050:batch'
run 'shared-nothing FE has no WarehouseName column'     3 '10.0.0.1:9050:default_warehouse' '' shared_nothing
run 'shared-nothing keeps an existing registration'     3 '10.0.0.1:9050:default_warehouse' '10.0.0.1:9050:default_warehouse' shared_nothing

# The heartbeat port is resolved as CN resolves it, so a registered CN finds itself.
export KUBE_STARROCKS_MULTI_WAREHOUSE=batch
conf 'heartbeat_service_port = 9050\nheartbeat_service_port = 9061\n'
run 'the last heartbeat_service_port assignment wins'   3 '10.0.0.1:9061:batch' '10.0.0.1:9061:batch'
conf 'heartbeat_service_port = ${CN_PORT}\n'
CN_PORT=9062 run 'heartbeat_service_port expands ${VAR} from the environment' \
                                                        3 '10.0.0.1:9062:batch' '10.0.0.1:9062:batch'
conf 'BASE_PORT = 9063\nCN_PORT = $BASE_PORT\nheartbeat_service_port = ${CN_PORT}\n'
run 'heartbeat_service_port expands what cn.conf exports' 3 '10.0.0.1:9063:batch' '10.0.0.1:9063:batch'
conf '# heartbeat_service_port = 9064\n'
run 'heartbeat_service_port defaults to 9050'           3 '10.0.0.1:9050:batch' '10.0.0.1:9050:batch'
no_sql()
{
    if [[ -s "$FAKE_DIR/sql.log" ]]; then
        echo "FAIL: $1 sent SQL:"; sed 's/^/    sql: /' "$FAKE_DIR/sql.log"; failed=1
    fi
}
KUBE_STARROCKS_MULTI_WAREHOUSE='`batch' run 'rejects an unmatched backtick before DROP' \
                                                        1 '10.0.0.1:9050:batch' '10.0.0.1:9050:batch'
no_sql 'an unmatched backtick'
conf 'heartbeat_service_port = ${UNSET_CN_PORT}\n'
run 'an unresolved heartbeat_service_port stops CN'     1 '' ''
no_sql 'an unresolved heartbeat_service_port'
conf 'heartbeat_service_port = 90x0\n'
run 'an invalid heartbeat_service_port stops CN'        1 '' ''
no_sql 'an invalid heartbeat_service_port'

exit $failed
