#pragma once

#include "public.h"

#include "model/quota.h"

#include <cloud/filestore/public/api/protos/quota.pb.h>

#include <util/generic/hash.h>
#include <util/generic/vector.h>

namespace NCloud::NFileStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

class TQuotaStore
{
private:
    // Non-empty only in the main tablet: quota names are never propagated to
    // the shards, which identify quotas by id only
    THashMap<TString, ui32> QuotaIdByName;
    THashMap<ui32, NProto::TQuota> QuotaById;
    THashMap<ui32, TQuotaUsage> UsageByQuotaId;

public:
    void UpdateQuota(const NProto::TQuota& quota);
    void RemoveQuota(ui32 quotaId);

    [[nodiscard]] const NProto::TQuota* FindQuota(ui32 quotaId) const;
    [[nodiscard]] const NProto::TQuota* FindQuotaByName(
        const TString& name) const;
    [[nodiscard]] TVector<NProto::TQuota> GetQuotas() const;
    [[nodiscard]] ui32 GetQuotaCount() const;

    [[nodiscard]] ui64 CalculateHash() const;

    void LoadUsage(const TQuotaUsage& usage);

    // Returns the updated usage, or nullptr for quotaId == 0 (a no-op).
    const TQuotaUsage* UpdateUsage(
        ui32 quotaId,
        i64 bytesDelta,
        i64 nodesDelta);

    [[nodiscard]] const TQuotaUsage* FindUsage(ui32 quotaId) const;
    [[nodiscard]] TVector<TQuotaUsage> GetUsages() const;
};

}   // namespace NCloud::NFileStore::NStorage
