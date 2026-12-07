#include <cloud/fastshard/libs/filesystem/impl/bench/lib/hash_table_index_bench.h>

namespace NCloud::NFastShard {

namespace {

////////////////////////////////////////////////////////////////////////////////

[[maybe_unused]] const bool registered = [] {
    RegisterHashTableIndexShardBenchmarks(
        "HashTableIndexShard",
        0 /* maxCpuCount */);
    return true;
}();

}   // namespace

}   // namespace NCloud::NFastShard
