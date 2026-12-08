// This is an adapted reproduction scenario for a stale cache read
// when unconfirmed writes were enabled. On each iteration it makes
// two writes and then verifies that SEEK_END points to an expected
// position. In the failure scenario SEEK_END returned a stale offset:
//  - Write response is sent before AddBlob transaction completes.
//  - In-memory cache is updated just CompleteTx_AddBlob call.
// If an attribute read is issued between these two points, it may
// get stale data from cache.

#include <util/datetime/base.h>
#include <util/generic/size_literals.h>
#include <util/random/random.h>
#include <util/stream/output.h>
#include <util/string/cast.h>
#include <util/system/file.h>

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <vector>

namespace {

////////////////////////////////////////////////////////////////////////////////

// To excercise unconfirmed writes we must at least satisfy conditions
// for three-stage write. Note that these sizes are not aligned to
// block boundary hence UnalignedThreeStageWriteEnabled option must be
// set.
constexpr size_t MinChunk = 10_KB;
constexpr size_t MaxChunk = 100_KB;

std::vector<char> GenerateRandomData(size_t size)
{
    std::vector<char> buffer(size);
    for (size_t i = 0; i < size; ++i) {
        buffer[i] = static_cast<char>(RandomNumber<ui32>(256));
    }
    return buffer;
}

// Generate random chunk size
size_t RandomChunkSize()
{
    return MinChunk + RandomNumber(MaxChunk - MinChunk + 1);
}

bool RunTest(const char* filename)
{
    TFile file(filename, CreateAlways | RdWr | DirectAligned);

    size_t totalWritten = 0;

    for (size_t i = 0; i < 2; i++) {
        size_t sz = RandomChunkSize();
        auto data = GenerateRandomData(sz);
        file.Write(data.data(), data.size());
        totalWritten += data.size();
    }

    off_t endPos = file.Seek(0, sEnd);
    if (totalWritten != static_cast<size_t>(endPos)) {
        Cout << "Total written: " << totalWritten << " bytes\n";
        Cout << "File size (via lseek): " << endPos << " bytes\n";
        return false;
    }

    return true;
}

bool RunLoop(const char* filename, ui32 seconds)
{
    const auto deadline = TDuration::Seconds(seconds).ToDeadLine();
    while (TInstant::Now() < deadline) {
        if (!RunTest(filename)) {
            return false;
        }
    }
    Cout << "Success!\n";
    return true;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

int main(int argc, char** argv)
{
    ui32 seconds = 60;
    if (argc < 2 || argc > 3 ||
        (argc == 3 && !TryFromString<ui32>(argv[2], seconds)) || !seconds)
    {
        Cerr << "Usage: " << argv[0] << " FILE [SECONDS > 0]" << Endl;
        return EXIT_FAILURE;
    }

    bool res = false;
    try {
        res = RunLoop(argv[1], seconds);
    } catch (std::exception& e) {
        Cerr << "Error: " << e.what() << "\n";
        return EXIT_FAILURE;
    }
    return res ? EXIT_SUCCESS : EXIT_FAILURE;
}
