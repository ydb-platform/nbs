#!/usr/bin/env bash

# The local filestore with fast shards: initctl.sh plus the NBS server and the
# disk agents with the fast shard devices. See ../FASTSHARD.md.

set -e

find_bin_dir() {
    readlink -e `dirname $0`
}

BIN_DIR=`find_bin_dir`
LOGS_DIR=$BIN_DIR/data
NBS_DIR=$BIN_DIR/data/nbs
PID_FILE=$BIN_DIR/pids.txt

FAST_SHARD_STORAGE_KIND=${FAST_SHARD_STORAGE_KIND:-quorum_mirror}
AGENT_COUNT=3
DEVICE_COUNT=${DEVICE_COUNT:-8}
# as in nbs/nbs-disk-agent-N.txt
DEVICE_SIZE=8589934592

KIKIMR_PORT=${KIKIMR_PORT:-9001}
export NBS_SERVER_PORT=${NBS_SERVER_PORT:-9766}

export STORAGE_FILE=$BIN_DIR/nfs/nfs-storage-fastshard.txt

# the kikimr init scripts and the configs use relative paths
cd $BIN_DIR

# ya make links the shared libraries next to the binary link, not to its target
for bin in filestore-client filestore-server filestore-vhost; do
    if [[ -e "$BIN_DIR/$bin" ]]; then
        bin_link=`readlink $BIN_DIR/$bin`
        export LD_LIBRARY_PATH=$LD_LIBRARY_PATH:`dirname $bin_link`
    fi
done

blockstore_client() {
    $BIN_DIR/blockstore-client "$@" --port $NBS_SERVER_PORT --verbose error
}

################################################################################
# SETUP

setup() {
    # relative, so that the links from the bin directory are relative too
    PERSISTENT_TMP_DIR=${PERSISTENT_TMP_DIR:-tmp} $BIN_DIR/setup.sh

    local build_root=`readlink -e $BIN_DIR/../../blockstore/buildall`

    ln -svf $build_root/cloud/blockstore/apps/server/nbsd $BIN_DIR/
    ln -svf $build_root/cloud/blockstore/apps/disk_agent/diskagentd $BIN_DIR/
    ln -svf $build_root/cloud/blockstore/apps/client/blockstore-client $BIN_DIR/
}

################################################################################
# FORMAT

format_nbs() {
    rm -rf $NBS_DIR

    for agent in `seq 0 $((AGENT_COUNT - 1))`; do
        mkdir -p $NBS_DIR/agent-$agent
        truncate -s $((DEVICE_SIZE * DEVICE_COUNT)) $NBS_DIR/agent-$agent/NVMEFS01
    done
}

################################################################################
# START

start_nbs() {
    $BIN_DIR/nbs-server.sh &>>$LOGS_DIR/nbs-server-log.txt &
    echo $! >> $PID_FILE
    echo "started nbs server $!"
}

start_agents() {
    for agent in `seq 0 $((AGENT_COUNT - 1))`; do
        AGENT=$agent \
            $BIN_DIR/disk-agent.sh &>>$LOGS_DIR/disk-agent-$agent-log.txt &
        echo $! >> $PID_FILE
        echo "started disk agent $agent $!"
    done
}

################################################################################
# INITIALIZE

init_nbs() {
    $BIN_DIR/ydbd -s grpc://localhost:$KIKIMR_PORT \
        admin database /Root/NBS create --no-tx ssd:1

    start_nbs

    blockstore_client executeaction \
        --action diskregistrysetwritablestate \
        --input-bytes '{"State":true}'
    blockstore_client updatediskregistryconfig \
        --input $BIN_DIR/nbs/nbs-disk-registry.txt \
        --proto

    start_agents
    sleep 5

    for agent in `seq 0 $((AGENT_COUNT - 1))`; do
        blockstore_client executeaction \
            --action cms \
            --input-bytes "{\"Actions\":[{\"Type\":\"ADD_HOST\",\"Host\":\"agent-$agent\"}]}"
    done

    echo "waiting for the journalled devices"
    while blockstore_client queryagentsinfo | grep -q DeviceDirtySpaceInBytes; do
        sleep 1
    done
}

################################################################################

while [[ $# -gt 0 ]]; do
    case "$1" in
        setup)
            setup
            ;;
        format)
            $BIN_DIR/initctl.sh format
            format_nbs
            ;;
        initialize)
            # removes the pid file, so goes first
            $BIN_DIR/initctl.sh initialize
            init_nbs
            ;;
        start)
            $BIN_DIR/initctl.sh start
            start_nbs
            start_agents
            ;;
        create)
            CREATE_ARGS="--fast-shard-storage-kind $FAST_SHARD_STORAGE_KIND" \
                $BIN_DIR/initctl.sh create
            ;;
        *)
            $BIN_DIR/initctl.sh "$1"
            ;;
    esac
    shift
done
