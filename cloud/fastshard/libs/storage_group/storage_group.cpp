#include "storage_group.h"

#include <silk/fibers/fiber.h>

#include <memory>

namespace NCloud::NFastShard {

namespace {

////////////////////////////////////////////////////////////////////////////////

class TFiberTimer final: public ITimer
{
public:
    TInstant Now() override
    {
        return TInstant::Now();
    }

    void Sleep(TDuration duration) override
    {
        silk::FiberScheduler::sleep(duration.NanoSeconds());
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

ITimerPtr CreateFiberTimer()
{
    return std::make_shared<TFiberTimer>();
}

}   // namespace NCloud::NFastShard
