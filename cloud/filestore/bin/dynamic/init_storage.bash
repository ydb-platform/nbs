set -eu

DEFINE_BOX=dynamic/DefineBox.txt
if [[ -e inmem-pdisks.use ]]; then
    DEFINE_BOX=inmem-pdisks/DefineBox.txt
fi

./ydbd -s grpc://localhost:9001 admin bs config invoke --proto-file $DEFINE_BOX
./ydbd -s grpc://localhost:9001 admin bs config invoke --proto-file dynamic/DefineStoragePools.txt
