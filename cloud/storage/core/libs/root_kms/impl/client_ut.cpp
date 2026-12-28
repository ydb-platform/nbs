#include "client.h"

#include <cloud/storage/core/libs/diagnostics/logging.h>
#include <cloud/storage/core/libs/diagnostics/monitoring.h>
#include <cloud/storage/core/libs/encryption/encryption_key.h>
#include <cloud/storage/core/libs/grpc/tls_utils.h>
#include <cloud/storage/core/libs/root_kms/iface/client.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>
#include <library/cpp/string_utils/base64/base64.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/folder/path.h>
#include <util/folder/tempdir.h>
#include <util/generic/maybe.h>
#include <util/generic/string.h>
#include <util/stream/file.h>
#include <util/system/env.h>
#include <util/system/fs.h>

#include <chrono>

namespace NCloud {

using namespace std::chrono_literals;

namespace {

////////////////////////////////////////////////////////////////////////////////

struct TFixture: NUnitTest::TBaseFixture
{
    const TString KekId = "nbs";
    const TString CountersGroupName = "test";

    ILoggingServicePtr Logging;
    IMonitoringServicePtr Monitoring = CreateMonitoringServiceStub();
    IRootKmsClientPtr Client;

    void SetUp(NUnitTest::TTestContext&) override
    {
        Logging =
            CreateLoggingService("console", {.FiltrationLevel = TLOG_DEBUG});
        Logging->Start();
    }

    void TearDown(NUnitTest::TTestContext&) override
    {
        UNIT_ASSERT(Client);

        Client->Stop();
        Logging->Stop();
    }

    static TCreateRootKmsClientParams MakeParams(
        TDuration requestTimeout = {},
        TString certChainFile = GetEnv("FAKE_ROOT_KMS_CLIENT_CRT"))
    {
        return {
            .Address = "localhost:" + GetEnv("FAKE_ROOT_KMS_PORT"),
            .RootCertsFile = GetEnv("FAKE_ROOT_KMS_CA"),
            .CertChainFile = std::move(certChainFile),
            .PrivateKeyFile = GetEnv("FAKE_ROOT_KMS_CLIENT_KEY"),
            .RequestTimeout = requestTimeout};
    }

    void StartClient(TCreateRootKmsClientParams params = MakeParams())
    {
        Client = CreateRootKmsClient(
            Logging,
            Monitoring,
            CountersGroupName,
            std::move(params));
        Client->Start();
    }

    TMaybe<ui64> GetExpireTs(const TString& certPath) const
    {
        auto counter = Monitoring->GetCounters()
            ->GetSubgroup("counters", CountersGroupName)
            ->GetSubgroup("component", "certificates")
            ->GetSubgroup("path", certPath)
            ->GetSubgroup("client", "root_kms")
            ->FindCounter("ExpireTs");
        return counter ? TMaybe<ui64>(counter->Val()) : Nothing();
    }

    NProto::TError GenerateKey() const
    {
        auto future = Client->GenerateDataEncryptionKey(KekId);
        return future.GetValueSync().GetError();
    }

    static ui64 GetNotAfter(const TString& certPath)
    {
        auto notAfter = NTlsUtils::GetCertificateNotAfterTimestampSec(
            TFileInput(certPath).ReadAll());
        UNIT_ASSERT_C(!HasError(notAfter), FormatError(notAfter.GetError()));
        return notAfter.GetResult();
    }

    void WaitReady() const
    {
        while (!IsRootKmsAlive()) {
            Sleep(1s);
        }
    }

    bool IsRootKmsAlive() const
    {
        const auto future = Client->Decrypt(TString(), TString());
        const auto& [_, error] = future.GetValueSync();

        return error.GetCode() == E_GRPC_NOT_FOUND;
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TRootKmsClientTest)
{
    Y_UNIT_TEST_F(ShouldGenerateAndDecryptDEK, TFixture)
    {
        StartClient();
        WaitReady();

        {
            auto gen = Client->GenerateDataEncryptionKey(KekId);

            auto [key, genError] = gen.GetValueSync();

            UNIT_ASSERT_VALUES_EQUAL_C(S_OK, genError.GetCode(), genError);
            UNIT_ASSERT_VALUES_EQUAL(KekId, key.KekId);
            UNIT_ASSERT_VALUES_UNEQUAL("", key.Ciphertext);

            auto decrypt = Client->Decrypt(KekId, key.Ciphertext);

            const auto& [decryptedDEK, decryptError] = decrypt.GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                decryptError.GetCode(),
                decryptError);
            UNIT_ASSERT_VALUES_UNEQUAL("", decryptedDEK.GetKey());
        }

        {
            auto future = Client->GenerateDataEncryptionKey("unknown");

            auto [key, error] = future.GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_GRPC_NOT_FOUND,
                error.GetCode(),
                error);
        }

        {
            auto future = Client->Decrypt("unknown", "ciphertext");

            const auto& [key, error] = future.GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_GRPC_NOT_FOUND,
                error.GetCode(),
                error);
        }
    }

    Y_UNIT_TEST_F(ShouldReturnDeadlineExceededOnRequestTimeout, TFixture)
    {
        constexpr TDuration requestTimeout = 1ms;

        StartClient(MakeParams(requestTimeout));

        const auto future = Client->Decrypt(TString(), TString());
        const auto& [_, error] = future.GetValueSync();

        UNIT_ASSERT_VALUES_EQUAL_C(
            E_GRPC_DEADLINE_EXCEEDED,
            error.GetCode(),
            error);
    }

    Y_UNIT_TEST_F(ShouldUseLoadedCertificateUntilRestart, TFixture)
    {
        const TString validCert = GetEnv("FAKE_ROOT_KMS_CLIENT_CRT");
        const TString expiredCert =
            TFsPath(validCert).Parent() / "client-expired.crt";

        // Otherwise requests could fail because the server is not up yet
        StartClient();
        WaitReady();
        Client->Stop();

        TTempDir dir;
        const TString certPath = dir.Path() / "client.crt";
        NFs::Copy(expiredCert, certPath);

        StartClient(MakeParams({}, certPath));

        const ui64 expired = GetNotAfter(expiredCert);
        UNIT_ASSERT_LT(expired, TInstant::Now().Seconds());

        UNIT_ASSERT_VALUES_EQUAL(expired, GetExpireTs(certPath));
        auto error = GenerateKey();
        UNIT_ASSERT_VALUES_EQUAL_C(E_GRPC_UNAVAILABLE, error.GetCode(), error);

        // The file is renewed, but the client is not restarted
        NFs::Copy(validCert, certPath);

        error = GenerateKey();
        UNIT_ASSERT_VALUES_EQUAL_C(E_GRPC_UNAVAILABLE, error.GetCode(), error);
        UNIT_ASSERT_VALUES_EQUAL(expired, GetExpireTs(certPath));

        Client->Stop();
        StartClient(MakeParams({}, certPath));

        error = GenerateKey();
        UNIT_ASSERT_VALUES_EQUAL_C(S_OK, error.GetCode(), error);
        UNIT_ASSERT_VALUES_EQUAL(GetNotAfter(validCert), GetExpireTs(certPath));
    }

    Y_UNIT_TEST_F(ShouldNotReportExpirationWithoutCertificate, TFixture)
    {
        auto params = MakeParams();
        params.CertChainFile = {};
        params.PrivateKeyFile = {};
        StartClient(std::move(params));

        UNIT_ASSERT(!GetExpireTs({}));
    }

    Y_UNIT_TEST_F(ShouldNotReportExpirationWithoutPrivateKey, TFixture)
    {
        auto params = MakeParams();
        params.PrivateKeyFile = {};
        StartClient(std::move(params));

        UNIT_ASSERT(!GetExpireTs(GetEnv("FAKE_ROOT_KMS_CLIENT_CRT")));
    }

    Y_UNIT_TEST_F(ShouldNotReportExpirationOfInvalidCertificate, TFixture)
    {
        TTempDir dir;
        const TString certPath = dir.Path() / "client.crt";
        TFileOutput(certPath).Write("not a certificate");

        StartClient(MakeParams({}, certPath));

        UNIT_ASSERT(!GetExpireTs(certPath));
    }
}

}   // namespace NCloud
