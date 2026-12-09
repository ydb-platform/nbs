#pragma once

#include <util/generic/strbuf.h>
#include <util/generic/string.h>

namespace NCloud {

////////////////////////////////////////////////////////////////////////////////

/**
 * Checks whether a string is a wildcard IP address, the one that means "any
 * address": "0.0.0.0", "::" and their other spellings.
 *
 * @param ip - String to check.
 * @return - True for a wildcard IPv4 or IPv6 address. False for any other
 *  address and for a string that is not an IP address, e.g. a host name.
 */
bool IsWildcardIP(TStringBuf ip);

/**
 * Finds the first address of a network interface, skipping the IPv6 addresses
 * that have a scope (the link-local ones).
 *
 * @param interfaceName - Name of the interface, e.g. "eth0".
 * @return - The address. An empty string if there is no such interface or it
 *  has no such address.
 */
TString FindInterfaceAddress(TStringBuf interfaceName);

}   // namespace NCloud
