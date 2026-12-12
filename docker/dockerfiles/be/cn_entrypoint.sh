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

parse_confval_from_cn_conf()
{
    # a naive script to grep given confkey from cn conf file
    # assume conf format: ^\s*<key>\s*=\s*<value>\s*$
    local confkey=$1
    local confvalue=`grep "\<$confkey\>" $CN_CONFIG | grep -v '^\s*#' | sed 's|^\s*'$confkey'\s*=\s*\(.*\)\s*$|\1|g'`
    echo "$confvalue"
}

collect_env_info()
{
    # heartbeat_port from conf file
    local heartbeat_port=`parse_confval_from_cn_conf "heartbeat_service_port"`
    if [[ "x$heartbeat_port" != "x" ]] ; then
        HEARTBEAT_PORT=$heartbeat_port
    fi

    if [[ "x$HOST_TYPE" == "xIP" ]] ; then
        MY_SELF=$MY_IP
    else
        MY_SELF=$MY_HOSTNAME
    fi

}

add_self()
{
    local svc=$1
    start=`date +%s`
    local timeout=$PROBE_TIMEOUT

    while true
    do
        log_stderr "Add myself ($MY_SELF:$HEARTBEAT_PORT) into FE ..."
        # if KUBE_STARROCKS_MULTI_WAREHOUSE environment variable is set, add compute node to the specified warehouse
        if  [[ "x$KUBE_STARROCKS_MULTI_WAREHOUSE" != "x" ]] ; then
            timeout 15 mysql --connect-timeout 2 -h $svc -P $FE_QUERY_PORT -u root --skip-column-names --batch -e \
              "CREATE WAREHOUSE IF NOT EXISTS $KUBE_STARROCKS_MULTI_WAREHOUSE;"
            timeout 15 mysql --connect-timeout 2 -h $svc -P $FE_QUERY_PORT -u root --skip-column-names --batch -e \
              "ALTER SYSTEM ADD COMPUTE NODE \"$MY_SELF:$HEARTBEAT_PORT\" INTO WAREHOUSE $KUBE_STARROCKS_MULTI_WAREHOUSE;"
        else
            timeout 15 mysql --connect-timeout 2 -h $svc -P $FE_QUERY_PORT -u root --skip-column-names --batch -e \
              "ALTER SYSTEM ADD COMPUTE NODE \"$MY_SELF:$HEARTBEAT_PORT\";"
        fi

        memlist=`show_compute_nodes $svc`
        if echo "$memlist" | grep -q -w "$MY_SELF" &>/dev/null ; then
            break;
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
