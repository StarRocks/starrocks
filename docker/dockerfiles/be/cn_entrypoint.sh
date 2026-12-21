#!/bin/bash

# Notes:
# COREDUMP_ENABLED=true enables coredump collection and restarts the CN process after a crash.
# DEBUG_MODE=true restarts the CN process after every exit.
# CN_RESTART_WAIT_SECONDS sets the restart delay in seconds and defaults to 5.
# Without COREDUMP_ENABLED and DEBUG_MODE (production mode), this script replaces itself with the CN process.

# Kubernetes and `docker stop` send SIGTERM to the container's PID 1 only, and a PID 1 that has no handler for it
# drops it. When an init launched this script (the tini ENTRYPOINT of the image, `docker run --init`), the init is
# PID 1 and passes SIGTERM on, so nothing is done here. The StarRocks operator, however, runs this script as the
# container command, which bypasses the ENTRYPOINT and leaves this script as PID 1: restart it under tini then.
if [[ $$ -eq 1 && -x /usr/bin/tini-static ]] ; then
    exec /usr/bin/tini-static -- /bin/bash "$0" "$@"
fi

HOST_TYPE=${HOST_TYPE:-"IP"}
FE_QUERY_PORT=${FE_QUERY_PORT:-9030}
PROBE_TIMEOUT=60
PROBE_INTERVAL=2
HEARTBEAT_PORT=9050
MY_SELF=
MY_IP=`hostname -i`
MY_HOSTNAME=`hostname -f`
STARROCKS_ROOT=${STARROCKS_ROOT:-"/opt/starrocks"}
export STARROCKS_HOME=${STARROCKS_ROOT}/cn
CN_CONFIG=$STARROCKS_HOME/conf/cn.conf


log_stderr()
{
    echo "[`date`] $@" >&2
}

check_restart_configuration()
{
    if [[ "$COREDUMP_ENABLED" == "true" ]]; then
        local missing_dependencies=()
        for dependency in inotifywait pigz rclone; do
            if ! command -v "$dependency" >/dev/null 2>&1; then
                missing_dependencies+=("$dependency")
            fi
        done

        if [[ ${#missing_dependencies[@]} -ne 0 ]]; then
            log_stderr "COREDUMP_ENABLED=true requires these commands: ${missing_dependencies[*]}"
            return 1
        fi
    fi

    if [[ ("$COREDUMP_ENABLED" == "true" || "$DEBUG_MODE" == "true") && ! "$CN_RESTART_WAIT_SECONDS" =~ ^[1-9][0-9]*$ ]]; then
        log_stderr "CN_RESTART_WAIT_SECONDS must be a positive integer, got: $CN_RESTART_WAIT_SECONDS"
        return 1
    fi

    return 0
}

update_conf_from_configmap()
{
    if [[ "x$CONFIGMAP_MOUNT_PATH" == "x" ]] ; then
        log_stderr 'Empty $CONFIGMAP_MOUNT_PATH env var, skip it!'
        return 0
    fi
    if ! test -d $CONFIGMAP_MOUNT_PATH ; then
        log_stderr "$CONFIGMAP_MOUNT_PATH not exist or not a directory, ignore ..."
        return 0
    fi
    local tgtconfdir=$STARROCKS_HOME/conf
    for conffile in `ls $CONFIGMAP_MOUNT_PATH`
    do
        log_stderr "Process conf file $conffile ..."
        local tgt=$tgtconfdir/$conffile
        if test -e $tgt ; then
            # make a backup
            mv -f $tgt ${tgt}.bak
        fi
        ln -sfT $CONFIGMAP_MOUNT_PATH/$conffile $tgt
    done
}

show_compute_nodes(){
    timeout 15 mysql --connect-timeout 2 -h $svc -P $FE_QUERY_PORT -u root --skip-column-names --batch -e 'SHOW COMPUTE NODES;'
}

# Mirror start_backend.sh in a subshell so cn.conf exports cannot change the entrypoint's environment.
read_heartbeat_port()
(
    curdir=$STARROCKS_HOME/bin
    source "$STARROCKS_HOME/bin/common.sh" || exit 1
    export_shared_envvars
    export_env_from_conf "$CN_CONFIG"

    local line value rest name
    line=`grep -E '^[[:space:]]*heartbeat_service_port[[:space:]]*=' "$CN_CONFIG" | tail -n 1`
    if [[ -z "$line" ]] ; then
        echo "$HEARTBEAT_PORT"
        exit 0
    fi

    rest=${line#*=}
    value=
    while [[ "$rest" == *'${'* ]] ; do
        value+=${rest%%'${'*}
        rest=${rest#*'${'}
        [[ "$rest" == *'}'* ]] || exit 1
        name=${rest%%'}'*}
        rest=${rest#*'}'}
        [[ "$name" =~ ^[A-Za-z_][A-Za-z0-9_]*$ && -n "${!name+set}" ]] || exit 1
        value+=${!name}
    done
    value+=$rest

    value=${value#"${value%%[![:space:]]*}"}
    value=${value%"${value##*[![:space:]]}"}
    [[ "$value" =~ ^[0-9]+$ ]] && (( 10#$value >= 1 && 10#$value <= 65535 )) || exit 1
    echo $(( 10#$value ))
)

collect_env_info()
{
    # The registration is matched by host and heartbeat port, so the port must be the one CN uses.
    if ! HEARTBEAT_PORT=`read_heartbeat_port` ; then
        log_stderr "Invalid or unresolved heartbeat_service_port in $CN_CONFIG"
        exit 1
    fi

    if [[ "x$HOST_TYPE" == "xIP" ]] ; then
        MY_SELF=$MY_IP
    else
        MY_SELF=$MY_HOSTNAME
    fi

}

# Prints the warehouse of the compute node registered as $MY_SELF:$HEARTBEAT_PORT.
# Columns are looked up by name, and the host and the heartbeat port must both match.
# Prints nothing if FE has no WarehouseName column (shared-nothing mode).
# Returns 0 if the node is registered, 1 if it is not, and 2 if FE could not be queried.
lookup_self_warehouse()
{
    local svc=$1
    local nodes

    nodes=`timeout 15 mysql --connect-timeout 2 -h $svc -P $FE_QUERY_PORT -u root --batch -e 'SHOW COMPUTE NODES;'` || return 2
    # FE prints no header when there are no compute nodes.
    if [[ "x$nodes" == "x" ]] ; then
        return 1
    fi

    echo "$nodes" | awk -F '\t' -v host="$MY_SELF" -v port="$HEARTBEAT_PORT" '
        NR == 1 {
            for (i = 1; i <= NF; i++) col[$i] = i
            if (!("IP" in col) || !("HeartbeatPort" in col)) { status = 2; exit }
            next
        }
        $col["IP"] == host && $col["HeartbeatPort"] == port {
            print ("WarehouseName" in col) ? $col["WarehouseName"] : ""
            status = 0
            exit
        }
        BEGIN { status = 1 }
        END { exit status }'
}

# Usage: is_target_warehouse <registered warehouse> <target warehouse>
is_target_warehouse()
{
    # Shared-nothing FE has no WarehouseName column; every node is in default_warehouse there.
    [[ "$1" == "$2" || ( "x$1" == "x" && "$2" == "default_warehouse" ) ]]
}

add_self()
{
    local svc=$1
    start=`date +%s`
    local timeout=$PROBE_TIMEOUT
    local target=${KUBE_STARROCKS_MULTI_WAREHOUSE:-default_warehouse}
    local registered=
    local ret=

    # SHOW COMPUTE NODES returns the name without SQL identifier or string quotes.
    target=${target#"${target%%[![:space:]]*}"}
    target=${target%"${target##*[![:space:]]}"}
    case "$target" in
        \`*\`|\'*\'|\"*\") target=${target:1:-1} ;;
    esac
    if [[ -z "$target" || "$target" == *'`'* ]] ; then
        log_stderr "Invalid warehouse name in KUBE_STARROCKS_MULTI_WAREHOUSE"
        return 1
    fi

    while true
    do
        registered=`lookup_self_warehouse $svc`
        ret=$?

        if [[ $ret -eq 0 ]] && is_target_warehouse "$registered" "$target" ; then
            log_stderr "Found myself ($MY_SELF:$HEARTBEAT_PORT) in warehouse $target"
            break
        fi

        if [[ $ret -eq 0 ]] ; then
            # After Pod IP reuse, starting CN would revive the old warehouse's record even if ADD failed.
            log_stderr "$MY_SELF:$HEARTBEAT_PORT is registered in warehouse '$registered', not $target. Drop the stale record ..."
            if [[ "x$registered" == "x" ]] ; then
                timeout 15 mysql --connect-timeout 2 -h $svc -P $FE_QUERY_PORT -u root --skip-column-names --batch -e \
                  "ALTER SYSTEM DROP COMPUTE NODE \"$MY_SELF:$HEARTBEAT_PORT\";"
            else
                timeout 15 mysql --connect-timeout 2 -h $svc -P $FE_QUERY_PORT -u root --skip-column-names --batch -e \
                  "ALTER SYSTEM DROP COMPUTE NODE \"$MY_SELF:$HEARTBEAT_PORT\" FROM WAREHOUSE \`$registered\`;"
            fi
        elif [[ $ret -eq 1 ]] ; then
            log_stderr "Add myself ($MY_SELF:$HEARTBEAT_PORT) into FE ..."
            # ADD omits CNGROUP, so warehouses that require an explicit CN group are not supported.
            if  [[ "x$KUBE_STARROCKS_MULTI_WAREHOUSE" != "x" ]] ; then
                timeout 15 mysql --connect-timeout 2 -h $svc -P $FE_QUERY_PORT -u root --skip-column-names --batch -e \
                  "CREATE WAREHOUSE IF NOT EXISTS \`$target\`;"
                timeout 15 mysql --connect-timeout 2 -h $svc -P $FE_QUERY_PORT -u root --skip-column-names --batch -e \
                  "ALTER SYSTEM ADD COMPUTE NODE \"$MY_SELF:$HEARTBEAT_PORT\" INTO WAREHOUSE \`$target\`;"
            else
                timeout 15 mysql --connect-timeout 2 -h $svc -P $FE_QUERY_PORT -u root --skip-column-names --batch -e \
                  "ALTER SYSTEM ADD COMPUTE NODE \"$MY_SELF:$HEARTBEAT_PORT\";"
            fi
        else
            log_stderr "Failed to list compute nodes from FE, retry ..."
        fi

        # Check the result of an ADD right away, as before.
        if [[ $ret -eq 1 ]] ; then
            registered=`lookup_self_warehouse $svc`
            if [[ $? -eq 0 ]] && is_target_warehouse "$registered" "$target" ; then
                log_stderr "Found myself ($MY_SELF:$HEARTBEAT_PORT) in warehouse $target"
                break
            fi
        fi

        let "expire=start+timeout"
        now=`date +%s`
        if [[ $expire -le $now ]] ; then
            log_stderr "Time out, abort!"
            exit 1
        fi

        sleep $PROBE_INTERVAL

    done
}

drop_my_self()
{
    local svc=$1
    local start=`date +%s`
    local memlist=

    # If we infinitely retry to drop myself, it may cause the pod to be stuck in the Terminating state.
    for ((i=0;i<3;++i))
    do
        log_stderr "try to drop myself($MY_SELF) from FE ..."
        memlist=`show_compute_nodes $svc`
        ret=$?
        if [[ $ret -eq 0 ]] ; then
            # return code 0: no error
            selfinfo=`echo "$memlist" | grep -w "\<$MY_SELF\>" | awk '{printf("%s:%s\n", $2, $3);}'`
            if [[ "x$selfinfo" == "x" ]] ; then
                log_stderr "myself is not in fe cluster"
                return 0
            else
                log_stderr "drop my self $selfinfo ..."
                timeout 15 mysql --connect-timeout 2 -h $svc -P $FE_QUERY_PORT -u root --skip-column-names --batch -e "ALTER SYSTEM DROP COMPUTE NODE \"$selfinfo\";"
                break;
            fi
        else
            log_stderr "Got error $ret, sleep and retry ..."
            sleep $PROBE_INTERVAL
        fi
    done
}

exit_clean()
{
    log_stderr "Got SIGTERM, exit ..."
    exit 143
}

svc_name=$1
if [[ "x$svc_name" == "x" ]] ; then
    echo "Need a required parameter!"
    echo "  Example: $0 <fe_service_name>"
    exit 1
fi

CN_RESTART_WAIT_SECONDS=${CN_RESTART_WAIT_SECONDS:-5}
check_restart_configuration || exit $?

update_conf_from_configmap
collect_env_info
add_self $svc_name || exit $?
trap exit_clean SIGTERM

log_stderr "run start_cn.sh"

if [[ "$COREDUMP_ENABLED" == "true" ]]; then
    # Start an inotifywait loop daemon to monitor core dump generation.
    "$STARROCKS_ROOT/upload_coredump.sh" &
fi

addition_args=
if [[ "x$LOG_CONSOLE" == "x1" ]] ; then
    # env var `LOG_CONSOLE=1` can be added to enable logging to console
    addition_args="--logconsole"
fi

if [[ "$DEBUG_MODE" != "true" && "$COREDUMP_ENABLED" != "true" ]]; then
    # Production mode: replace this script with the CN process (start_cn.sh execs starrocks_be), so that the
    # SIGTERM sent to the container reaches starrocks_be and stops it gracefully.
    exec $STARROCKS_HOME/bin/start_cn.sh $addition_args
fi

# Debug and troubleshooting mode: keep this script running to restart the CN process.
while true; do
    $STARROCKS_HOME/bin/start_cn.sh $addition_args
    ret=$?

    if [[ $ret -ne 0 && "x$LOG_CONSOLE" != "x1" ]] ; then
        nol=50
        log_stderr "Last $nol lines of cn.INFO ..."
        tail -n $nol $STARROCKS_HOME/log/cn.INFO
        log_stderr "Last $nol lines of cn.out ..."
        tail -n $nol $STARROCKS_HOME/log/cn.out
    fi

    # Repeat launching the CN process in the two scenarios:
    #  a. DEBUG_MODE is true;
    #  b. coredump is enabled, and the error code is SIGABRT(6) or SIGSEGV(11);
    # otherwise the CN process should still exit.
    should_exit=true
    if [[ "$DEBUG_MODE" == "true" ]]; then
        should_exit=false
    fi

    if [[ "$COREDUMP_ENABLED" == "true" && ($ret -eq 134 || $ret -eq 139) ]]; then
        should_exit=false
    fi

    if [[ "$should_exit" == "true" ]]; then
        if [[ $ret -eq 0 || $ret -eq 137 ]] ; then
            # The reason why we need to sleep here is to avoid the pod being killed by k8s before the preStop hook is exited.
            # If the CN subprocess fails to start, we also want the entrypoint script to exit as soon as possible.
            sleep 5
        fi

        # Keep the same return code from start_cn.sh.
        exit $ret
    fi

    log_stderr "starrocks CN process exited with status: $ret"
    log_stderr "Restarting the CN process after $CN_RESTART_WAIT_SECONDS seconds ..."
    sleep "$CN_RESTART_WAIT_SECONDS"
done
