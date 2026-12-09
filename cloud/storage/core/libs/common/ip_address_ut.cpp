#include "ip_address.h"

#include <library/cpp/testing/gtest/gtest.h>

namespace NCloud {

////////////////////////////////////////////////////////////////////////////////

TEST(TIpAddressTest, ShouldDetectWildcardIP)
{
    for (TStringBuf ip: {"::", "::0", "0:0:0:0:0:0:0:0", "0.0.0.0"}) {
        EXPECT_TRUE(IsWildcardIP(ip)) << ip;
    }

    for (TStringBuf ip: {
            "",
            "::1",
            "127.0.0.1",
            "192.168.0.101",
            "2a02:6b8::1",
            "0.0.0",
            "[::]",
            "localhost",
            "host.example.com"})
    {
        EXPECT_FALSE(IsWildcardIP(ip)) << ip;
    }
}

TEST(TIpAddressTest, ShouldFindInterfaceAddress)
{
    EXPECT_EQ("", FindInterfaceAddress(""));
    EXPECT_EQ("", FindInterfaceAddress("no-such-interface"));

    const auto address = FindInterfaceAddress("lo");
    EXPECT_TRUE(address == "127.0.0.1" || address == "::1") << address;
}

}   // namespace NCloud
