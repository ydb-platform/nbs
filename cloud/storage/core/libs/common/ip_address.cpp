#include "ip_address.h"

#include <library/cpp/ipv6_address/ipv6_address.h>

namespace NCloud {

////////////////////////////////////////////////////////////////////////////////

bool IsWildcardIP(TStringBuf ip)
{
    bool ok = false;
    const auto address = TIpv6Address::FromString(ip, ok);
    return ok && address.IsNull();
}

}   // namespace NCloud
