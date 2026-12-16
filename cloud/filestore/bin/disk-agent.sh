#!/usr/bin/env bash

find_bin_dir() {
    readlink -e `dirname $0`
}

BIN_DIR=`find_bin_dir`
CONFIG_DIR=`readlink -e $BIN_DIR/nbs`
NODE_CONFIG_DIR=`readlink -e $BIN_DIR/nfs`

AGENT=${AGENT:-0}
AGENT_IC_PORT=${AGENT_IC_PORT:-29600}
AGENT_MON_PORT=${AGENT_MON_PORT:-9100}
KIKIMR_PORT=${KIKIMR_PORT:-9001}

# ya tool gdb --args \
$BIN_DIR/diskagentd \
    --domain             Root \
    --node-broker        localhost:$KIKIMR_PORT \
    --ic-port            $((AGENT_IC_PORT + AGENT)) \
    --mon-port           $((AGENT_MON_PORT + AGENT)) \
    --location-file      $CONFIG_DIR/nbs-location-$AGENT.txt \
    --disk-agent-file    $CONFIG_DIR/nbs-disk-agent-$AGENT.txt \
    --storage-file       $CONFIG_DIR/nbs-storage.txt \
    --dr-proxy-file      $CONFIG_DIR/nbs-dr-proxy.txt \
    --log-file           $CONFIG_DIR/nbs-log.txt \
    --diag-file          $CONFIG_DIR/nbs-diag.txt \
    --sys-file           $NODE_CONFIG_DIR/nfs-sys.txt \
    --domains-file       $NODE_CONFIG_DIR/nfs-domains.txt \
    --naming-file        $NODE_CONFIG_DIR/nfs-names.txt \
    --ic-file            $NODE_CONFIG_DIR/nfs-ic.txt \
    $@
