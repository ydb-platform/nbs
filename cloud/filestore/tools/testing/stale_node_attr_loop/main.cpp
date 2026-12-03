// This is an adopted reproduction scenario for a stale cache read
// when unconfirmed writes were enabled. On each iteration it makes
// two writes and then verifies that SEEK_END points to an expected
// position. In the failure scenario SEEK_END returned a stale offset:
//  - Write response is sent before AddBlob transaction completes.
//  - In-memory cache is updated just CompleteTx_AddBlob call.
// If an attribute read is issued between these two points, it may
// get stale data from cache.

#include <util/datetime/base.h>
#include <util/stream/output.h>
#include <util/string/cast.h>

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <random>
#include <vector>

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr size_t MIN_CHUNK = 10 * 1024;
constexpr size_t MAX_CHUNK = 100 * 1024;

std::vector<char> GenerateRandomData(size_t size)
{
    static std::mt19937 rng(std::random_device{}());
    static std::uniform_int_distribution<int> dist(0, 255);

    std::vector<char> buffer(size);
    for (size_t i = 0; i < size; ++i) {
        buffer[i] = static_cast<char>(dist(rng));
    }
    return buffer;
}

// Generate random chunk size
size_t RandomChunkSize()
{
    static std::mt19937 rng(std::random_device{}());
    static std::uniform_int_distribution<size_t> dist(MIN_CHUNK, MAX_CHUNK);
    return dist(rng);
}

// Write all bytes (handle partial writes)
bool WriteAll(int fd, const std::vector<char>& data)
{
    size_t total = 0;
    while (total < data.size()) {
        ssize_t written = write(fd, data.data() + total, data.size() - total);
        if (written < 0) {
            if (errno == EINTR) {
                continue;
            }
            perror("write");
            return false;
        }
        total += written;
    }
    return true;
}

bool RunTest(const char* filename)
{
    int fd = open(filename, O_CREAT | O_TRUNC | O_RDWR | O_DIRECT, 0644);
    if (fd < 0) {
        perror("open");
        return false;
    }

    size_t totalWritten = 0;

    for (size_t i = 0; i < 2; i++) {
        size_t sz = RandomChunkSize();
        auto data = GenerateRandomData(sz);
        if (!WriteAll(fd, data)) {
            return false;
        }
        totalWritten += sz;
    }

    off_t endPos = lseek(fd, 0, SEEK_END);
    if (endPos == (off_t)-1) {
        perror("lseek");
        return false;
    }

    close(fd);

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
        return 2;
    }

    const char* filename = argv[1];
    return !RunLoop(filename, seconds);
}
