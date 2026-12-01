#pragma once

#include <util/generic/strbuf.h>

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

}   // namespace NCloud
