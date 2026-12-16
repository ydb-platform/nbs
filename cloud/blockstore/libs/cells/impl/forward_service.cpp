#include <cloud/blockstore/libs/cells/iface/forward_service.h>

#include <cloud/blockstore/libs/service/request_helpers.h>
#include <cloud/blockstore/libs/service/service.h>
#include <cloud/blockstore/libs/service/service_method.h>

#include <cloud/storage/core/libs/diagnostics/logging.h>

#include <util/string/builder.h>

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

// The shared control endpoint uses the server-stamped request source.
bool IsTrustedSource(NCloud::NProto::ERequestSource source)
{
    return source == NCloud::NProto::SOURCE_SECURE_CONTROL_CHANNEL;
}

////////////////////////////////////////////////////////////////////////////////

class TCellForwardService final
    : public TBlockStoreImpl<TCellForwardService, IBlockStore>
{
private:
    const IBlockStorePtr Authorized;
    const IBlockStorePtr Trusted;
    const ECellIngress Ingress;
    TLog Log;

public:
    TCellForwardService(
            IBlockStorePtr authorized,
            IBlockStorePtr trusted,
            ILoggingServicePtr logging,
            ECellIngress ingress)
        : Authorized(std::move(authorized))
        , Trusted(std::move(trusted))
        , Ingress(ingress)
    {
        Log = logging->CreateLog("BLOCKSTORE_CELLS");
    }

    void Start() override
    {
        // The two paths share the same inner service. Start it only once.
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
        auto* service = Authorized.get();
        if (headers.GetCopyLinkUUID()) {
            auto error = CheckCopyWrite<TMethod>(*request, callContext);
            if (HasError(error)) {
                return MakeFuture<typename TMethod::TResponse>(
                    TErrorResponse(std::move(error)));
            }
            callContext->IsCellCopy = true;
            service = Trusted.get();
        } else if (IsTrustedControlRequest<TMethod>(*request)) {
            service = Trusted.get();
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

private:
    // Link handlers validate the destination cell. Mount and describe
    // requests keep their original forwarding rules.
    template <typename TMethod>
    bool IsTrustedControlRequest(const typename TMethod::TRequest& request)
    {
        const auto& headers = request.GetHeaders();
        if (Ingress != ECellIngress::SharedControl || !headers.GetCellId()) {
            return false;
        }

        constexpr auto method = TMethod::BlockStoreRequest;
        const auto source = headers.GetInternal().GetRequestSource();
        const bool trusted = IsTrustedSource(source);
        if (IsWhitelisted(method)) {
            if (!trusted) {
                STORAGE_WARN(
                    "[cell " << headers.GetCellId()
                             << "] inter-cell marker from an untrusted source "
                             << static_cast<int>(source)
                             << ", authorizing normally");
            }
            return trusted;
        }

        if (!trusted || !headers.GetExactDiskIdMatch()) {
            return false;
        }
        if constexpr (method == EBlockStoreRequest::ExecuteAction) {
            return IsCellLinkAction(request);
        }
        return method == EBlockStoreRequest::UpdateLinkOnFollower;
    }

    // Mounted I/O can use the same connection. Only sessionless writes
    // may skip mount handling. Storage validates their destination.
    template <typename TMethod>
    NProto::TError CheckCopyWrite(
        const typename TMethod::TRequest& request,
        const TCallContextPtr& callContext) const
    {
        if constexpr (!TMethod::IsWriteRequest()) {
            return MakeError(
                E_ARGUMENT,
                TStringBuilder()
                    << "CopyLinkUUID is invalid for " << TMethod::Name);
        } else {
            const auto& headers = request.GetHeaders();
            const auto source = headers.GetInternal().GetRequestSource();
            const bool trusted =
                Ingress == ECellIngress::CellData || IsTrustedSource(source);
            if (!trusted || !callContext || request.GetSessionId()) {
                return MakeError(
                    E_UNAUTHORIZED,
                    TStringBuilder() << TMethod::Name << " for disk "
                                     << request.GetDiskId().Quote()
                                     << " requires a sessionless cell request");
            }
            return {};
        }
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IBlockStorePtr CreateCellForwardService(
    IBlockStorePtr authorized,
    IBlockStorePtr trusted,
    ILoggingServicePtr logging,
    ECellIngress ingress)
{
    return std::make_shared<TCellForwardService>(
        std::move(authorized),
        std::move(trusted),
        std::move(logging),
        ingress);
}

}   // namespace NCloud::NBlockStore::NCells
