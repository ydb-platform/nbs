#include <cloud/blockstore/libs/cells/iface/forward_service.h>

#include <cloud/blockstore/libs/service/request_helpers.h>
#include <cloud/blockstore/libs/service/service.h>
#include <cloud/blockstore/libs/service/service_method.h>

#include <cloud/storage/core/libs/diagnostics/logging.h>

namespace NCloud::NBlockStore::NCells {

using namespace NThreading;

namespace {

////////////////////////////////////////////////////////////////////////////////

bool IsWhitelisted(EBlockStoreRequest request)
{
    return request == EBlockStoreRequest::MountVolume
        || request == EBlockStoreRequest::UnmountVolume
        || request == EBlockStoreRequest::DescribeVolume;
}

bool IsTrustedSource(NCloud::NProto::ERequestSource source)
{
    // the single trusted source for now; rdma adds its own here when control
    // starts flowing over it - a deliberate security decision, never a side
    // effect
    return source == NCloud::NProto::SOURCE_SECURE_CONTROL_CHANNEL;
}

////////////////////////////////////////////////////////////////////////////////

class TCellForwardService final
    : public TBlockStoreImpl<TCellForwardService, IBlockStore>
{
private:
    const IBlockStorePtr Authorized;
    const IBlockStorePtr Trusted;
    TLog Log;

public:
    TCellForwardService(
            IBlockStorePtr authorized,
            IBlockStorePtr trusted,
            ILoggingServicePtr logging)
        : Authorized(std::move(authorized))
        , Trusted(std::move(trusted))
    {
        Log = logging->CreateLog("BLOCKSTORE_CELLS");
    }

    void Start() override
    {
        // Authorized wraps the same inner stack Trusted points at, so
        // starting it starts everything once; starting Trusted too would
        // double-start the shared inner services
        Authorized->Start();
    }

    void Stop() override
    {
        Authorized->Stop();
    }

    TStorageBuffer AllocateBuffer(size_t bytesCount) override
    {
        return Authorized->AllocateBuffer(bytesCount);
    }

    template <typename TMethod>
    TFuture<typename TMethod::TResponse> Execute(
        TCallContextPtr callContext,
        std::shared_ptr<typename TMethod::TRequest> request)
    {
        const auto& headers = request->GetHeaders();
        const bool whitelisted = IsWhitelisted(TMethod::BlockStoreRequest);
        const bool hasCellId = !headers.GetCellId().empty();
        const auto source = headers.GetInternal().GetRequestSource();
        const bool trustedSource = IsTrustedSource(source);

        if (whitelisted && hasCellId && !trustedSource) {
            STORAGE_WARN(
                "[cell " << headers.GetCellId() << "] inter-cell marker from"
                    << " an untrusted source "
                    << static_cast<int>(source)
                    << ", authorizing normally");
        }

        const bool forwardAsTrusted = whitelisted && hasCellId && trustedSource;
        auto* service = forwardAsTrusted ? Trusted.get() : Authorized.get();
        if (forwardAsTrusted) {
            STORAGE_TRACE(
                "[cell " << headers.GetCellId() << "] inter-cell "
                         << GetBlockStoreRequestName(TMethod::BlockStoreRequest)
                         << ", peer=" << headers.GetInternal().GetPeer()
                         << " disk=" << GetDiskId(*request));
        }

        return TMethod::Execute(
            service,
            std::move(callContext),
            std::move(request));
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IBlockStorePtr CreateCellForwardService(
    IBlockStorePtr authorized,
    IBlockStorePtr trusted,
    ILoggingServicePtr logging)
{
    return std::make_shared<TCellForwardService>(
        std::move(authorized),
        std::move(trusted),
        std::move(logging));
}

}   // namespace NCloud::NBlockStore::NCells
