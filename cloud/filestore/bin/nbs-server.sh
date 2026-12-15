#!/usr/bin/env bash

find_bin_dir() {
    readlink -e `dirname $0`
}

BIN_DIR=`find_bin_dir`
CONFIG_DIR=`readlink -e $BIN_DIR/nbs`
NODE_CONFIG_DIR=`readlink -e $BIN_DIR/nfs`
LOG_DIR=`readlink -e $BIN_DIR/data`

NBS_IC_PORT=${NBS_IC_PORT:-29502}
KIKIMR_PORT=${KIKIMR_PORT:-9001}
NBS_SERVER_PORT=${NBS_SERVER_PORT:-9766}
NBS_DATA_SERVER_PORT=${NBS_DATA_SERVER_PORT:-9767}
NBS_MON_PORT=${NBS_MON_PORT:-8766}

# ya tool gdb --args \
$BIN_DIR/nbsd \
    --service            kikimr \
    --domain             Root \
    --node-broker        localhost:$KIKIMR_PORT \
    --ic-port            $NBS_IC_PORT \
    --mon-port           $NBS_MON_PORT \
    --server-port        $NBS_SERVER_PORT \
    --data-server-port   $NBS_DATA_SERVER_PORT \
    --server-file        $CONFIG_DIR/nbs-server.txt \
    --storage-file       $CONFIG_DIR/nbs-storage.txt \
    --dr-proxy-file      $CONFIG_DIR/nbs-dr-proxy.txt \
    --log-file           $CONFIG_DIR/nbs-log.txt \
    --diag-file          $CONFIG_DIR/nbs-diag.txt \
    --sys-file           $NODE_CONFIG_DIR/nfs-sys.txt \
    --domains-file       $NODE_CONFIG_DIR/nfs-domains.txt \
    --naming-file        $NODE_CONFIG_DIR/nfs-names.txt \
    --ic-file            $NODE_CONFIG_DIR/nfs-ic.txt \
    --profile-file       $LOG_DIR/nbs-server-profile-log.bin \
    $@
