#pragma once

#include "verbs.h"
#include "poll.h"

#include <library/cpp/deprecated/atomic/atomic.h>

#include <util/generic/deque.h>
#include <util/generic/vector.h>
#include <util/system/spinlock.h>

namespace NCloud::NStorage::NRdma::NVerbs {

////////////////////////////////////////////////////////////////////////////////

struct TTestContext: TAtomicRefCount<TTestContext>
{
    ~TTestContext()
    {
        for (auto* send: SendEvents) {
            delete send;
        }
    }

    rdma_cm_id* Connection = nullptr;
    TEventHandle ConnectionHandle;
    TVector<std::unique_ptr<rdma_cm_id>> ClientConnections;
    TDeque<NVerbs::TConnectionEventPtr> ConnectionEvents;
    bool AllowConnect = false;
    TSpinLock ConnectionLock;
    ui8 ToS = 0;

    TEventHandle CompletionHandle;
    TDeque<ibv_send_wr*> SendEvents;
    TDeque<ui32> ReqIds;
    TDeque<ibv_recv_wr*> RecvEvents;
    TDeque<ibv_recv_wr*> ProcessedRecvEvents;
    TSpinLock CompletionLock;
    std::atomic<size_t> PostSendCounter = 0;
    TAtomic PostRecvCounter = 0;
    std::atomic<ui32> RKey = 0;
    std::atomic<ui32> MaxInlineData = 0;

    std::function<void(ibv_qp* qp, ibv_send_wr* wr)> PostSend;
    std::function<void(ibv_qp* qp, ibv_recv_wr* wr)> PostRecv;
    std::function<void(rdma_cm_id* id, int backlog)> Listen;
    std::function<void(ibv_wc* wc)> HandleCompletionEvent;
    std::function<void(rdma_cm_id* id, ibv_qp_init_attr* attr)> CreateQP;
    std::function<void(rdma_cm_id* id, const void* data, ui8 size)> Reject;
    std::function<
        TAddressInfoPtr(const TString& host, ui32 port, rdma_addrinfo* hints)>
        GetAddressInfo;
    std::function<void(rdma_cm_id* id)> DestroyQP;
    std::function<void(ibv_qp* qp, ibv_qp_attr* attr, int mask)> ModifyQP;
    std::function<void(rdma_cm_id* id, ui8 timeout)> SetAckTimeout;
    std::function<void(ibv_pd* pd, void* addr, size_t length, int flags)>
        RegisterMemoryRegion;
    std::function<void(ibv_mw* mw)> DestroyMemoryWindow;
    std::function<void(rdma_cm_id* id)> DestroyConnection;
    std::function<void()> DestroyEventChannel;

    // If set, called when TTestVerbs resolves address/route.
    std::function<void(
        rdma_cm_id* id,
        sockaddr* srcAddr,
        sockaddr* dstAddr,
        TDuration timeout)> HandleResolveAddress;
    std::function<void(rdma_cm_id* id, TDuration timeout)> HandleResolveRoute;

    // If set, overrides the default behavior of TTestVerbs::Connect. The test
    // can use it together with EnqueueAcceptEvent / EnqueueRejectEvent helpers
    // to simulate custom server-side responses (e.g. specific reject or accept
    // messages).
    std::function<void(rdma_cm_id* id, rdma_conn_param* param)> HandleConnect;

    // If set, called when server Accept() is invoked.
    std::function<void(rdma_cm_id* id, rdma_conn_param* param)> HandleAccept;
};

using TTestContextPtr = TIntrusivePtr<TTestContext>;

////////////////////////////////////////////////////////////////////////////////

template <typename M>
void PostSend(TTestContextPtr context, ibv_qp* qp, ibv_send_wr* wr)
{
    Y_UNUSED(qp);
    with_lock (context->CompletionLock) {
        const auto* msg = reinterpret_cast<M*>(wr->sg_list[0].addr);
        context->ReqIds.push_back(msg->ReqId);
        context->SendEvents.push_back(new ibv_send_wr(*wr));
        context->CompletionHandle.Set();
    }
}

////////////////////////////////////////////////////////////////////////////////

IVerbsPtr CreateTestVerbs(TTestContextPtr context);

void CreateConnection(TTestContextPtr context);
void CreateConnection(
    TTestContextPtr context,
    ui16 sendQueueSize,
    ui16 recvQueueSize,
    ui32 maxBufferSize,
    ui32 maxEagerRequestBytes);
// Enqueues an RDMA_CM_EVENT_CONNECT_REQUEST with the supplied private data
// (typically a TConnectMessage followed by options).
void CreateConnection(
    TTestContextPtr context,
    const void* privateData,
    size_t privateDataLen);
void Flush(TTestContextPtr context);
void Disconnect(TTestContextPtr context);

// Enqueues an RDMA_CM_EVENT_ESTABLISHED for the given connection with the
// supplied private data (typically a TAcceptMessage). Intended to be used from
// TTestContext::HandleConnect.
void EnqueueAcceptEvent(
    TTestContextPtr context,
    rdma_cm_id* id,
    const void* privateData,
    size_t privateDataLen);

// Enqueues an RDMA_CM_EVENT_REJECTED for the given connection with the
// supplied private data (typically a TRejectMessage).
// Intended to be used from TTestContext::HandleConnect.
void EnqueueRejectEvent(
    TTestContextPtr context,
    rdma_cm_id* id,
    const void* privateData,
    size_t privateDataLen);

}   // namespace NCloud::NStorage::NRdma::NVerbs
