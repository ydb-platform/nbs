#include "bootstrap.h"

#include <cloud/filestore/libs/storage/testlib/test_env.h>
#include <cloud/filestore/libs/vfs_fuse/loop.h>

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/daemon/app.h>

#include <contrib/ydb/core/driver_lib/run/factories.h>
#include <contrib/ydb/core/mind/lease_holder.h>
#include <contrib/ydb/public/api/protos/ydb_discovery.pb.h>
#include <contrib/ydb/public/api/grpc/ydb_discovery_v1.grpc.pb.h>

#include <contrib/libs/grpc/include/grpc/grpc.h>
#include <contrib/libs/grpc/include/grpcpp/security/server_credentials.h>

#include <library/cpp/http/simple/http_client.h>
#include <library/cpp/testing/common/network.h>
#include <library/cpp/testing/unittest/tests_data.h>

#include <util/folder/tempdir.h>
#include <util/generic/cast.h>
#include <util/generic/scope.h>
#include <util/generic/string.h>
#include <util/generic/yexception.h>
#include <util/stream/file.h>
#include <util/stream/str.h>
#include <util/string/printf.h>
#include <util/system/datetime.h>
#include <util/system/tempfile.h>

#include <memory>
#include <string>

namespace NCloud::NFileStore::NDaemon {

using namespace NActors;
using namespace NKikimr;

namespace {

////////////////////////////////////////////////////////////////////////////////

const TString SysConfigStr = R"(
    Executor {
        Type: BASIC
        Threads: 1
        Name: "System"
    }
    Executor {
        Type: BASIC
        Threads: 1
        Name: "User"
    }
    Executor {
        Type: BASIC
        Threads: 1
        Name: "Batch"
    }
    Executor {
        Type: IO
        Threads: 1
        Name: "IO"
    }
    Executor {
        Type: BASIC
        Threads: 1
        Name: "IC"
    }
    Scheduler {
        Resolution: 64
        SpinThreshold: 0
        ProgressThreshold: 10000
    }
    SysExecutor: 0
    UserExecutor: 1
    IoExecutor: 3
    BatchExecutor: 2
    ServiceExecutor {
        ServiceName: "User"
        ExecutorId: 1
    }
    ServiceExecutor {
        ServiceName: "Batch"
        ExecutorId: 2
    }
    ServiceExecutor {
        ServiceName: "IO"
        ExecutorId: 3
    }
    ServiceExecutor {
        ServiceName: "Interconnect"
        ExecutorId: 4
    }
)";

const TString StorageConfigTemplateStr = R"(
    SchemeShardDir: "local"
    NodeType: "nfs"
    NodeRegistrationRootCertsFile: "%s"
    NodeRegistrationCert {
        CertFile: "%s"
        CertPrivateKeyFile: "%s"
    }
)";

const TString NamingConfigTemplateStr = R"(
    Node {
        NodeId: 1
        Address: "localhost"
        Host: "localhost"
        Port: %d
        InterconnectHost: "localhost"
    }
)";

const TString DomainsConfigStr = R"(
    Domain {
        DomainId: 1
        SchemeRoot: 72057594046678944
        SSId: 1
        HiveUid: 1
        Name: "local"
        StoragePoolTypes {
            Kind: "ssd"
            PoolConfig {
                BoxId: 1
                ErasureSpecies: "block-4-2"
                VDiskKind: "Default"
                Kind: "ssd"
                PDiskFilter {
                    Property {
                        Type: SSD
                    }
                }
            }
        }
        ExplicitMediators: 72057594046382081
        ExplicitCoordinators: 72057594046316545
        ExplicitAllocators: 72057594046447617
    }
    StateStorage {
        SSId: 1
        Ring {
            NToSelect: 1
            Node: 1
        }
    }
    HiveConfig {
        HiveUid: 1
        Hive: 72057594037968897
    }
)";

////////////////////////////////////////////////////////////////////////////////

TString GetTestFilePath(const TString& fileName)
{
    return JoinFsPaths(ArcadiaSourceRoot(), "cloud/filestore/tests", fileName);
}

TString GetCertFile()
{
    return GetTestFilePath("certs/server.crt");
}

TString GetCertKeyFile()
{
    return GetTestFilePath("certs/server.key");
}

TString ReadFile(const TString& fileName)
{
    TFileInput in(fileName);
    return in.ReadAll();
}

////////////////////////////////////////////////////////////////////////////////

auto MakeSslServerCredentials()
{
    grpc::SslServerCredentialsOptions opts;
    opts.client_certificate_request =
        GRPC_SSL_REQUEST_AND_REQUIRE_CLIENT_CERTIFICATE_AND_VERIFY;

    const auto certFile = GetCertFile();
    const auto certKeyFile = GetCertKeyFile();

    opts.pem_root_certs = ReadFile(certFile);

    grpc::SslServerCredentialsOptions::PemKeyCertPair keyCert;
    keyCert.cert_chain = ReadFile(certFile);
    keyCert.private_key = ReadFile(certKeyFile);
    opts.pem_key_cert_pairs.push_back(keyCert);

    return grpc::SslServerCredentials(opts);
}

////////////////////////////////////////////////////////////////////////////////

// Needed to mock NodeBroker to allow our dynamic node to register
class TFakeYdbDiscoveryService final
    : public Ydb::Discovery::V1::DiscoveryService::Service
{
private:
    ui64 StaticNodeIcPort;
    ui64 DynamicNodeIcPort;

public:
    TFakeYdbDiscoveryService(ui64 staticNodeIcPort, ui64 dynamicNodeIcPort)
        : StaticNodeIcPort(staticNodeIcPort)
        , DynamicNodeIcPort(dynamicNodeIcPort)
    {}

    grpc::Status NodeRegistration(
        grpc::ServerContext* ctx,
        const Ydb::Discovery::NodeRegistrationRequest* req,
        Ydb::Discovery::NodeRegistrationResponse* resp) override
    {
        Y_UNUSED(ctx);
        Y_UNUSED(req);

        auto* operation = resp->mutable_operation();
        operation->set_ready(true);
        operation->set_status(Ydb::StatusIds::SUCCESS);

        Ydb::Discovery::NodeRegistrationResult result;
        result.set_node_id(1001);
        result.set_expire(Max<ui64>());
        result.set_scope_tablet_id(72057594037968897);
        result.set_scope_path_id(1);

        auto* staticNode = result.add_nodes();
        staticNode->set_node_id(1);
        staticNode->set_address("localhost");
        staticNode->set_host("localhost");
        staticNode->set_port(StaticNodeIcPort);
        staticNode->set_resolve_host("localhost");
        staticNode->set_address("localhost");

        auto* selfNode = result.add_nodes();
        selfNode->set_node_id(1001);
        selfNode->set_address("localhost");
        selfNode->set_host("localhost");
        selfNode->set_port(DynamicNodeIcPort);
        selfNode->set_resolve_host("localhost");
        selfNode->set_address("localhost");

        operation->mutable_result()->PackFrom(result);

        return grpc::Status::OK;
    }
};

// Grpc server for TFakeYdbDiscoveryService.
// Needed to mock NodeBroker to allow our dynamic node to register
class TestYdbDiscoveryServer
{
private:
    TFakeYdbDiscoveryService Service;
    std::unique_ptr<grpc::Server> Server;

    TPortManager PortManager;
    ui16 Port = 0;

public:
    TestYdbDiscoveryServer(ui64 staticNodeIcPort, ui64 dynamicNodeIcPort)
        : Service(staticNodeIcPort, dynamicNodeIcPort)
    {}

    ~TestYdbDiscoveryServer()
    {
        Stop();
    }

    void Start()
    {
        grpc::ServerBuilder builder;
        builder.RegisterService(&Service);

        Port = PortManager.GetPort();
        const auto endpoint = "[::]:" + IntToString<10>(Port);
        builder.AddListeningPort(endpoint, MakeSslServerCredentials());

        Server = builder.BuildAndStart();
        UNIT_ASSERT(Server);
    }

    void Stop()
    {
        if (Server) {
            Server->Shutdown();
            Server.reset();
        }
    }

    ui16 GetPort() const
    {
        return Port;
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TBootstrapVhostTest)
{
    Y_UNIT_TEST(ShouldExposeCountersBeforeNodeRegistration)
    {
        TPortManager portManager;
        const auto monPort = portManager.GetPort();
        TTempFileHandle emptyConfig;

        TBootstrapVhost bootstrap({}, {});
        TVector<TString> args = {
            "./program",
            "--service", "kikimr",
            "--sys-file", emptyConfig.Name(),
            "--domains-file", emptyConfig.Name(),
            "--domain", "local",
            "--ic-port", ToString(portManager.GetPort()),
            "--mon-address", "127.0.0.1",
            "--mon-port", ToString(monPort),
        };
        TVector<char*> argv;
        for (auto& arg: args) {
            argv.push_back(arg.begin());
        }
        bootstrap.ParseOptions(argv.size(), argv.data());

        // Omit broker configuration to stop Init before registration succeeds.
        UNIT_ASSERT_EXCEPTION_CONTAINS(
            bootstrap.Init(),
            TServiceError,
            "neither NodeBrokerAddress nor NodeBrokerPort specified");

        const auto timeout = TDuration::Seconds(2);
        TSimpleHttpClient client("127.0.0.1", monPort, timeout, timeout);
        TStringStream response;
        client.DoGet(
            "/counters/counters=filestore/component=bootstrap/prometheus",
            &response);
        UNIT_ASSERT_STRING_CONTAINS(response.Str(), "\nInitializing 1\n");
    }

    void WithStartedBootstrap(bool enableMonitoring, auto check)
    {
        TPortManager PortManager;
        const auto staticNodeIcPort = PortManager.GetPort();
        const auto dynamicNodeIcPort = PortManager.GetPort();
        const ui16 monPort = enableMonitoring ? PortManager.GetPort() : 0;

        TestYdbDiscoveryServer ydbDiscoveryServer(staticNodeIcPort, dynamicNodeIcPort);
        ydbDiscoveryServer.Start();

        auto moduleFactories = std::make_shared<NKikimr::TModuleFactories>();

        auto vhostFactories =
            std::make_shared<NDaemon::TVhostModuleFactories>();
        vhostFactories->LoopFactory = NFuse::CreateFuseLoopFactory;

        TBootstrapVhost bootstrap(
            std::move(moduleFactories),
            std::move(vhostFactories));

        TTempDir dir;

        auto sysConfigPath = dir.Path() / "nfs-sys.txt";
        TOFStream(sysConfigPath.GetPath()).Write(SysConfigStr);

        auto storageConfigPath = dir.Path() / "nfs-storage.txt";
        auto storageConfigStr = Sprintf(
            StorageConfigTemplateStr.c_str(),
            GetCertFile().c_str(),      // NodeRegistrationRootCertsFile
            GetCertFile().c_str(),      // NodeRegistrationCert.CertFile
            GetCertKeyFile().c_str()    // NodeRegistrationCert.CertPrivateKeyFile
        );
        TOFStream(storageConfigPath.GetPath()).Write(storageConfigStr);

        auto namingConfigPath = dir.Path() / "nfs-names.txt";
        auto namingConfigStr = Sprintf(
            NamingConfigTemplateStr.c_str(),
            staticNodeIcPort);
        TOFStream(namingConfigPath.GetPath()).Write(namingConfigStr);

        auto domainsConfigPath = dir.Path() / "nfs-domains.txt";
        TOFStream(domainsConfigPath.GetPath()).Write(DomainsConfigStr);

        TVector<TString> args = {
            "./program",

            "--service", "kikimr",

            "--sys-file", sysConfigPath,
            "--storage-file", storageConfigPath,
            "--naming-file", namingConfigPath,
            "--domains-file", domainsConfigPath,

            "--ic-port", IntToString<10>(dynamicNodeIcPort),

            "--domain", "local",

            "--node-broker", "localhost",
            "--node-broker-port", IntToString<10>(ydbDiscoveryServer.GetPort()),

            "--use-secure-registration",
            "--mon-address", "127.0.0.1",
            "--mon-port", ToString(monPort),
        };

        TVector<char*> argv;
        argv.reserve(args.size());

        for (auto& arg : args) {
            argv.push_back(arg.begin());
        }

        bootstrap.ParseOptions(argv.size(), argv.data());

        bootstrap.Init();
        Y_DEFER
        {
            // Clear simulated lease expiration so Stop() joins the actors.
            bootstrap.GetShouldContinue().ShouldStop(0);
            bootstrap.Stop();
        };
        bootstrap.Start();
        check(bootstrap, monPort);
    }

    void CheckNodeLeaseExpiration(TBootstrapVhost& bootstrap, ui16)
    {
        // Emulate NodeBroker lease expiration - it is simpler than creating real
        // conditions for it
        //
        // The correspondence between node lease expiration and
        // |NodeLeaseExpirationExitCode| is verified in the
        // ShouldObserveSpecificReturnCodeWhenNodeLeaseIsExpired test
        bootstrap.GetShouldContinue().ShouldStop(NodeLeaseExpirationExitCode);

        UNIT_ASSERT_EXCEPTION(
            bootstrap.Stop(),
            TAppShouldExitWithoutShutdownException);
    }

    Y_UNIT_TEST(ShouldNotWaitForRequestsWhenNodeLeaseIsExpired)
    {
        WithStartedBootstrap(false, CheckNodeLeaseExpiration);
    }

    Y_UNIT_TEST(ShouldHandOverMonitoringToKikimr)
    {
        WithStartedBootstrap(true, [](TBootstrapVhost&, ui16 monPort) {
            const auto timeout = TDuration::Seconds(1);
            TSimpleHttpClient client("127.0.0.1", monPort, timeout, timeout);
            const auto deadline = TMonotonic::Now() + TDuration::Seconds(5);

            // /ping identifies Kikimr, whose listener binds asynchronously.
            for (;;) {
                try {
                    client.DoGet("/ping", nullptr);
                    break;
                } catch (const yexception&) {
                    if (TMonotonic::Now() >= deadline) {
                        throw;
                    }
                    Sleep(TDuration::MilliSeconds(10));
                }
            }

            TStringStream counters;
            client.DoGet(
                "/counters/counters=filestore/component=bootstrap/prometheus",
                &counters);
            UNIT_ASSERT_STRING_CONTAINS(counters.Str(), "\nInitializing 0\n");
        });
    }

    // This test asserts that |NodeLeaseExpirationExitCode| has the expected
    // value and correctly corresponds to NodeBroker lease expiration
    Y_UNIT_TEST(ShouldObserveSpecificReturnCodeWhenNodeLeaseIsExpired)
    {
        NStorage::TTestEnv env({});
        auto& runtime = env.GetRuntime();

        ui32 nodeIdx = env.AddDynamicNode();

        auto& appData = runtime.GetAppData(nodeIdx);

        // If KikimrShouldContinue is not nullptr, this code is not needed and
        // can be removed
        UNIT_ASSERT(!appData.KikimrShouldContinue);
        TProgramShouldContinue shouldContinue;
        // HACK(svartmetal): KikimrShouldContinue is a const pointer, so
        // const_cast is needed to modify it
        const_cast<TProgramShouldContinue*&>(appData.KikimrShouldContinue) =
            &shouldContinue;
        Y_DEFER {
            const_cast<TProgramShouldContinue*&>(appData.KikimrShouldContinue) =
                nullptr;
        };

        const TDuration leaseExpirationTimeout = TDuration::Hours(2);

        IActorPtr leaseHolder(NNodeBroker::CreateLeaseHolder(
            runtime.GetCurrentTime() + leaseExpirationTimeout));
        auto leaseHolderId = runtime.Register(
            leaseHolder.release(),
            nodeIdx,
            appData.UserPoolId,
            TMailboxType::Simple,
            0);
        runtime.EnableScheduleForActor(leaseHolderId);
        runtime.RegisterService(TActorId(), leaseHolderId, 0);

        // Advance time to trigger NodeBroker lease expiration
        runtime.AdvanceCurrentTime(leaseExpirationTimeout);
        runtime.DispatchEvents({}, TDuration::Seconds(1));

        // Expect that lease is expired
        UNIT_ASSERT(
            TProgramShouldContinue::Stop == shouldContinue.PollState());
        UNIT_ASSERT_VALUES_EQUAL(
            NodeLeaseExpirationExitCode,
            shouldContinue.GetReturnCode());
    }

    Y_UNIT_TEST(ShouldInitSecureClientEndpointsWithoutLocalService)
    {
        auto moduleFactories = std::make_shared<NKikimr::TModuleFactories>();
        auto vhostFactories =
            std::make_shared<NDaemon::TVhostModuleFactories>();
        vhostFactories->LoopFactory = NFuse::CreateFuseLoopFactory;

        TBootstrapVhost bootstrap(
            std::move(moduleFactories),
            std::move(vhostFactories));

        TTempDir dir;
        auto vhostConfigPath = dir.Path() / "nfs-vhost.txt";
        auto vhostConfigStr = Sprintf(
            R"(
                VhostServiceConfig {
                    EndpointStorageType: ENDPOINT_STORAGE_FILE
                    EndpointStorageDir: "%s"
                    ServiceEndpoints {
                        Name: "secure"
                        ClientConfig {
                            Host: "localhost"
                            SecurePort: 9766
                            RootCertsFile: "%s"
                            CertFile: "%s"
                            CertPrivateKeyFile: "%s"
                        }
                    }
                }
            )",
            dir.Path().GetPath().c_str(),
            GetCertFile().c_str(),
            GetCertFile().c_str(),
            GetCertKeyFile().c_str());
        TOFStream(vhostConfigPath.GetPath()).Write(vhostConfigStr);

        TVector<TString> args = {
            "./program",
            "--service", "local",
            "--vhost-file", vhostConfigPath,
        };

        TVector<char*> argv;
        argv.reserve(args.size());
        for (auto& arg: args) {
            argv.push_back(arg.begin());
        }

        bootstrap.ParseOptions(argv.size(), argv.data());

        // The secure endpoint's certificate provider is created inside Init
        // and needs the process-wide certificate watcher to exist by then.
        bootstrap.Init();
        bootstrap.Start();
        bootstrap.Stop();
    }
};

}   // namespace NCloud::NFileStore::NDaemon
