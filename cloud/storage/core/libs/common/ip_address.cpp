#include "ip_address.h"

#include <library/cpp/ipv6_address/ipv6_address.h>

#include <util/network/address.h>
#include <util/network/interface.h>

namespace NCloud {

namespace {

////////////////////////////////////////////////////////////////////////////////

bool HasScope(const sockaddr* address)
{
    return address->sa_family == AF_INET6 &&
           reinterpret_cast<const sockaddr_in6*>(address)->sin6_scope_id != 0;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

bool IsWildcardIP(TStringBuf ip)
{
    bool ok = false;
    const auto address = TIpv6Address::FromString(ip, ok);
    return ok && address.IsNull();
}

TString FindInterfaceAddress(TStringBuf interfaceName)
{
    for (const auto& interface: NAddr::GetNetworkInterfaces()) {
        if (interface.Name == interfaceName &&
            !HasScope(interface.Address->Addr()))
        {
            return NAddr::PrintHost(*interface.Address);
        }
    }

    return {};
}

}   // namespace NCloud
