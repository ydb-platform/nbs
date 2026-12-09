#!/usr/bin/env bash

DATA_DIRS=" \
    certs \
    data \
    logs \
    "
find_bin_dir() {
    readlink -e -- "$(dirname -- "$0")"
}

LOCALHOST=$(hostname --fqdn)
JOURNAL_PORT=${JOURNAL_PORT:-29900}
BIN_DIR=$(find_bin_dir)
PERSISTENT_TMP_DIR=${PERSISTENT_TMP_DIR:-$HOME/tmp/nbs}
source ./prepare_binaries.sh || exit 1

set -e

require_bins "$BLOCKSTORE_VHOST_SERVER_BIN"

for dir in $DATA_DIRS; do
    mkdir -p "$PERSISTENT_TMP_DIR/$dir"
    ln -svfT "$PERSISTENT_TMP_DIR/$dir" "$BIN_DIR/$dir"
done

generate_cert() {
    local pass="pass123"
    local name="$1"
    local fallback_name="$name-fallback"
    local dir="$2"
    openssl genrsa -passout pass:$pass -des3 -out $dir/$name.key 4096
    openssl req -passin pass:$pass -new -key $dir/$name.key -out $dir/$name.csr -subj "/C=RU/L=MyCity/O=MyCloud/OU=Infrastructure/CN=$LOCALHOST"
    openssl req -passin pass:$pass -new -key $dir/$name.key -out $dir/$fallback_name.csr -subj "/C=RU/L=MyCity/O=MyCloud/OU=Infrastructure/CN=localhost"
    openssl x509 -req -passin pass:$pass -days 365 -in $dir/$name.csr -signkey $dir/$name.key -set_serial 01 -out $dir/$name.crt
    openssl x509 -req -passin pass:$pass -days 365 -in $dir/$fallback_name.csr -signkey $dir/$name.key -set_serial 01 -out $dir/$fallback_name.crt
    openssl rsa -passin pass:$pass -in $dir/$name.key -out $dir/$name.key
    rm $dir/$name.csr $dir/$fallback_name.csr
}

ln -sfn "$BLOCKSTORE_VHOST_SERVER_BIN" data/blockstore-vhost-server
mkdir -p data/endpoints data/endpoints2 backups.1 backups.2

generate_cert "server" "certs"

format_disk() {
    DISK_GUID=$1
    DISK_SIZE=$2

    DISK_FILE=data/pdisk-${DISK_GUID}.data

    rm -f $DISK_FILE
    dd if=/dev/zero of=$DISK_FILE bs=1 count=0 seek=$DISK_SIZE
}

setup_remote_disk_agent() {
    if [ -z "$1" ]; then echo "Agent number is required"; exit 1; fi

    local device device_file offset size_config
    local file_devices=""
    local slice_size=$((1024 * 1024 * 1024))

    local split_file="$BIN_DIR/data/remote$1-1024-split.bin"
    if [[ ${NBS_EXAMPLE_SPLIT_DEVICE:-1} == 1 ]]; then
        truncate -s 4G "$split_file"
    fi

    for device in 1 2 3 4; do
        size_config=""
        if [[ ${NBS_EXAMPLE_SPLIT_DEVICE:-1} == 1 ]]; then
            device_file="$split_file"
            offset=$(( (device - 1) * slice_size ))
            size_config=$'\n'"    Offset: $offset"$'\n'"    FileSize: $slice_size"
        else
            device_file="$BIN_DIR/data/remote$1-1024-$device.bin"
            truncate -s 1G "$device_file"
        fi

        file_devices+=$(cat <<EOF
FileDevices: {
    Path: "$device_file"
    DeviceId: "remote$1-1024-$device"
    BlockSize: 4096$size_config
}
EOF
)
        file_devices+=$'\n\n'
    done

    cat > $BIN_DIR/nbs/nbs-disk-agent-$1.txt <<EOF
AgentId: "remote$1.cloud-example.net"
Enabled: true
DedicatedDiskAgent: true
Backend: DISK_AGENT_BACKEND_AIO
AcquireRequired: true
JournalledDeviceTcpServerListenAddress: "localhost:$(( JOURNAL_PORT + $1 ))"

${file_devices}
ThrottlingConfig: {
    InfraThrottlingConfigPath: "nbs/nbs-throttling.json"
    DefaultNetworkMbitThroughput: 100
    DirectCopyBandwidthFraction: 0.5
    MaxDeviceBandwidthMiB: 15
}

ChaosConfig: {
    CritEventReportingPolicy: CCERP_ALL_ERRORS
    ChaosProbability: 0.001
    ErrorCodes: 0x80000002 # E_REJECTED
    DataDamageProbability: 0.0
    ImmediateReplyProbability: 0.5
}

EOF

cat > $BIN_DIR/nbs/nbs-location-$1.txt <<EOF
DataCenter: "local-dc"
Rack: "rack-$1"
EOF

} # setup_remote_disk_agent

setup_local_disk_agent() {
    truncate -s  1G "$BIN_DIR/data/local-1024-1.bin"
    truncate -s  1G "$BIN_DIR/data/local-1024-2.bin"
    truncate -s  1G "$BIN_DIR/data/local-1024-3.bin"

    cat > $BIN_DIR/nbs/nbs-disk-agent-0.txt <<EOF
AgentId: "$LOCALHOST"
Enabled: true
DedicatedDiskAgent: true
Backend: DISK_AGENT_BACKEND_AIO
AcquireRequired: true
JournalledDeviceTcpServerListenAddress: "localhost:$JOURNAL_PORT"

FileDevices: {
    Path: "$BIN_DIR/data/local-1024-1.bin"
    DeviceId: "local-1024-1"
    BlockSize: 512
    PoolName: "local-ssd"
}

FileDevices: {
    Path: "$BIN_DIR/data/local-1024-2.bin"
    DeviceId: "local-1024-2"
    BlockSize: 512
    PoolName: "local-ssd"
}

FileDevices: {
    Path: "$BIN_DIR/data/local-1024-3.bin"
    DeviceId: "local-1024-3"
    BlockSize: 512
    PoolName: "local-ssd"
}

ThrottlingConfig: {
    InfraThrottlingConfigPath: "nbs/nbs-throttling.json"
    DefaultNetworkMbitThroughput: 100
    DirectCopyBandwidthFraction: 0.5
}

EOF

cat > $BIN_DIR/nbs/nbs-location-0.txt <<EOF
DataCenter: "local-dc"
Rack: "rack-local"
EOF

} # setup_local_disk_agent


setup_nonrepl_disk_registry() {

    setup_local_disk_agent
    local agent device
    local known_remote_agents=""
    for agent in 1 2 3 4; do
        setup_remote_disk_agent "$agent"
        known_remote_agents+=$'KnownAgents {\n'
        known_remote_agents+="    AgentId: \"remote$agent.cloud-example.net\""$'\n'
        for device in 1 2 3 4; do
            known_remote_agents+="    Devices: \"remote$agent-1024-$device\""$'\n'
        done
        known_remote_agents+=$'}\n\n'
    done

    cat > "$BIN_DIR"/nbs/nbs-disk-registry.txt <<EOF
IgnoreVersion: true

${known_remote_agents}
KnownAgents {
    AgentId: "$LOCALHOST"
    Devices: "local-1024-1"
    Devices: "local-1024-2"
    Devices: "local-1024-3"
}

KnownDevicePools: <
  Name: "local-ssd"
  AllocationUnit: 1073741824
  Kind: DEVICE_POOL_KIND_LOCAL
>

EOF
}

format_disk ssd-1 64G
format_disk ssd-2 64G
format_disk rot 32G

setup_nonrepl_disk_registry

SCRIPT_DIR=$( cd -- "$( dirname -- "${BASH_SOURCE[0]}" )" &> /dev/null && pwd )
test -d static || ln -s "${SCRIPT_DIR}/static" static
test -d dynamic || ln -s "${SCRIPT_DIR}/dynamic" dynamic
test -d nbs || ln -s "${SCRIPT_DIR}/nbs" nbs
