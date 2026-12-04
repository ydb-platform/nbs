#include "storage_node.h"

#include <cloud/storage/core/libs/common/error.h>

namespace NCloud::NFastShard {

namespace {

////////////////////////////////////////////////////////////////////////////////

class TStorageNodeStub: public IStorageNode
{
public:
#define SN_STUB_METHOD(name, ...)                                              \
    NProto::T##name##Response name(                                            \
        TFastShardContext& ctx,                                                \
        NProto::T##name##Request request) override                             \
    {                                                                          \
        Y_UNUSED(request, ctx);                                                \
        NProto::T##name##Response response;                                    \
        *response.MutableError() = MakeError(                                  \
            E_NOT_IMPLEMENTED,                                                 \
            "storage node stub: " #name " is not implemented");                \
        return response;                                                       \
    }                                                                          \
    // SN_STUB_METHOD

    SN_METHODS(SN_STUB_METHOD)

#undef SN_STUB_METHOD
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IStorageNodePtr CreateStorageNodeStub()
{
    return std::make_shared<TStorageNodeStub>();
}

}   // namespace NCloud::NFastShard
