package nbs

import (
	"context"
	stderrors "errors"
	"slices"
	"time"

	"github.com/ydb-platform/nbs/cloud/blockstore/public/api/protos"
	nbs_client "github.com/ydb-platform/nbs/cloud/blockstore/public/sdk/go/client"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/auth"
	client_metrics "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/metrics"
	nbs_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	coreprotos "github.com/ydb-platform/nbs/cloud/storage/core/protos"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
	"github.com/ydb-platform/nbs/cloud/tasks/tracing"
	"golang.org/x/exp/maps"
	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"
)

////////////////////////////////////////////////////////////////////////////////

// ListVolumes returns all volume IDs in one response, without pagination.
// Override the Go SDK's 8 MiB receive limit with the server's default
// MaxMessageSize (64 MiB): cloud/blockstore/libs/server/config.cpp.
// TServer::Start applies this value to the gRPC send/receive limits.
const listVolumesMaxResponseSize = 64 * 1024 * 1024

type factory struct {
	config                 *nbs_config.ClientConfig
	credentials            auth.Credentials
	tlsProvider            TlsConfigProvider
	sessionMetricsRegistry metrics.Registry
	metrics                client_metrics.Metrics
	clients                map[string]client
	multiZoneClients       map[[2]string]multiZoneClient
}

type TlsConfigProvider = nbs_client.TlsConfigProvider

func limitListVolumesResponseSize(
	ctx context.Context,
	method string,
	req interface{},
	reply interface{},
	conn *grpc.ClientConn,
	invoker grpc.UnaryInvoker,
	opts ...grpc.CallOption,
) error {

	if _, isListVolumes := req.(*protos.TListVolumesRequest); isListVolumes {
		opts = append(
			slices.Clone(opts),
			grpc.MaxCallRecvMsgSize(listVolumesMaxResponseSize),
		)
	}

	return invoker(ctx, method, req, reply, conn, opts...)
}

func (f *factory) initClients(
	ctx context.Context,
) error {

	f.clients = make(map[string]client)

	dialer := grpc.DialContext

	if f.config.GetGrpcKeepAlive() != nil {
		keepAliveTime, err := time.ParseDuration(
			f.config.GetGrpcKeepAlive().GetTime(),
		)
		if err != nil {
			return err
		}

		keepAliveTimeout, err := time.ParseDuration(
			f.config.GetGrpcKeepAlive().GetTimeout(),
		)
		if err != nil {
			return err
		}

		dialer = func(
			ctx context.Context,
			target string,
			opts ...grpc.DialOption,
		) (conn *grpc.ClientConn, err error) {
			ka := keepalive.ClientParameters{
				Time:                keepAliveTime,
				Timeout:             keepAliveTimeout,
				PermitWithoutStream: f.config.GetGrpcKeepAlive().GetPermitWithoutStream(),
			}
			opts = append(opts, grpc.WithKeepaliveParams(ka))
			return grpc.DialContext(ctx, target, opts...)
		}
	}

	grpcClientTimeout, err := time.ParseDuration(
		f.config.GetGrpcClientTimeout(),
	)
	if err != nil {
		return err
	}

	durableClientTimeout, err := time.ParseDuration(
		f.config.GetDurableClientTimeout(),
	)
	if err != nil {
		return err
	}

	discoveryClientHardTimeout, err := time.ParseDuration(
		f.config.GetDiscoveryClientHardTimeout(),
	)
	if err != nil {
		return err
	}

	discoveryClientSoftTimeout, err := time.ParseDuration(
		f.config.GetDiscoveryClientSoftTimeout(),
	)
	if err != nil {
		return err
	}

	discoveryClientRetryDelay, err := time.ParseDuration(
		f.config.GetDiscoveryClientRetryDelay(),
	)
	if err != nil {
		return err
	}

	sessionRediscoverPeriodMin, err := time.ParseDuration(
		f.config.GetSessionRediscoverPeriodMin(),
	)
	if err != nil {
		return err
	}

	sessionRediscoverPeriodMax, err := time.ParseDuration(
		f.config.GetSessionRediscoverPeriodMax(),
	)
	if err != nil {
		return err
	}

	requestTimeout, err := time.ParseDuration(
		f.config.GetServerRequestTimeout(),
	)
	if err != nil {
		return err
	}

	for zoneID, zone := range f.config.GetZones() {
		clientCreds := &nbs_client.ClientCredentials{
			RootCertsFile: f.config.GetRootCertsFile(),
			TlsProvider:   f.tlsProvider,
			IAMClient:     f.credentials,
		}

		if f.config.GetInsecure() {
			clientCreds = nil
		}

		nbs, err := nbs_client.NewDiscoveryClient(
			zone.Endpoints,
			&nbs_client.GrpcClientOpts{
				Credentials: clientCreds,
				Timeout:     &grpcClientTimeout,
				DialContext: dialer,
				DialOptions: []grpc.DialOption{
					grpc.WithChainUnaryInterceptor(
						limitListVolumesResponseSize,
					),
				},
				UseGZIPCompression: f.config.GetUseGZIPCompression(),
			},
			&nbs_client.DurableClientOpts{
				Timeout: &durableClientTimeout,
				OnError: func(ctx context.Context, err nbs_client.ClientError) {
					tracing.SpanFromContext(ctx).AddEvent(
						"Retriable error in blockstore SDK",
						tracing.WithAttributes(
							tracing.AttributeError(&err),
						),
					)
					f.metrics.OnError(&err)
				},
			},
			&nbs_client.DiscoveryClientOpts{
				HardTimeout:       discoveryClientHardTimeout,
				SoftTimeout:       discoveryClientSoftTimeout,
				RetryDelay:        discoveryClientRetryDelay,
				UseRand2Balancing: f.config.GetDiscoveryClientUseRand2Balancing(),
			},
			logging.GetLogger(ctx),
		)
		if err != nil {
			return err
		}

		var enableThrottlingForMediaKinds []coreprotos.EStorageMediaKind
		for _, mediaKindStr := range f.config.EnableThrottlingForMediaKinds {
			mediaKind, ok := coreprotos.EStorageMediaKind_value[mediaKindStr]
			if !ok {
				return errors.NewNonRetriableErrorf(
					"non existent media kind %q in EnableThrottlingForMediaKinds config",
					mediaKindStr,
				)
			}

			enableThrottlingForMediaKinds = append(
				enableThrottlingForMediaKinds,
				coreprotos.EStorageMediaKind(mediaKind),
			)
		}

		f.clients[zoneID] = client{
			nbs: nbs,
			closeState: &clientCloseState{
				clients: []*nbs_client.DiscoveryClient{nbs},
			},
			sessionMetricsRegistry:        f.sessionMetricsRegistry,
			metrics:                       f.metrics,
			enableThrottlingForMediaKinds: enableThrottlingForMediaKinds,
			proxyOverlayDiskMediaKind:     f.config.GetProxyOverlayDiskMediaKind(),
			sessionRediscoverPeriodMin:    sessionRediscoverPeriodMin,
			sessionRediscoverPeriodMax:    sessionRediscoverPeriodMax,
			serverRequestTimeout:          requestTimeout,
			zoneID:                        zoneID,
		}
	}

	f.initMultiZoneClients()

	return nil
}

func (f *factory) initMultiZoneClients() {
	f.multiZoneClients = make(map[[2]string]multiZoneClient)

	for srcZoneID := range f.config.GetZones() {
		for dstZoneID := range f.config.GetZones() {
			srcClient := f.clients[srcZoneID]
			dstClient := f.clients[dstZoneID]

			f.multiZoneClients[[2]string{srcZoneID, dstZoneID}] = multiZoneClient{
				srcZoneClient: &srcClient,
				dstZoneClient: &dstClient,
				metrics:       f.metrics,
			}
		}
	}
}

func (f *factory) getClient(
	ctx context.Context,
	zoneID string,
) (*client, error) {

	client, ok := f.clients[zoneID]
	if !ok {
		return nil, errors.NewNonRetriableErrorf(
			"unknown zone %q, available zones: %q",
			zoneID,
			f.GetZones(),
		)
	}

	return &client, nil
}

func (f *factory) GetZones() []string {
	return maps.Keys(f.clients)
}

func (f *factory) HasClient(zoneID string) bool {
	_, ok := f.clients[zoneID]
	return ok
}

func (f *factory) GetClient(
	ctx context.Context,
	zoneID string,
) (Client, error) {

	return f.getClient(ctx, zoneID)
}

func (f *factory) GetClientFromDefaultZone(
	ctx context.Context,
) (Client, error) {

	var zoneID string

	for id := range f.config.GetZones() {
		zoneID = id
		// It's OK to use first known zone.
		break
	}

	return f.GetClient(ctx, zoneID)
}

func (f *factory) GetMultiZoneClient(
	srcZoneID string,
	dstZoneID string,
) (MultiZoneClient, error) {

	multiZoneClient, ok := f.multiZoneClients[[2]string{srcZoneID, dstZoneID}]
	if !ok {
		if _, ok := f.clients[srcZoneID]; !ok {
			return nil, errors.NewNonRetriableErrorf(
				"unknown zone %q, available zones: %q",
				srcZoneID,
				f.GetZones(),
			)
		}
		if _, ok := f.clients[dstZoneID]; !ok {
			return nil, errors.NewNonRetriableErrorf(
				"unknown zone %q, available zones: %q",
				dstZoneID,
				f.GetZones(),
			)
		}
		return nil, errors.NewNonRetriableErrorf("undefined error")
	}

	return &multiZoneClient, nil
}

////////////////////////////////////////////////////////////////////////////////

func newFactoryWithCreds(
	ctx context.Context,
	config *nbs_config.ClientConfig,
	creds auth.Credentials,
	clientMetricsRegistry metrics.Registry,
	sessionMetricsRegistry metrics.Registry,
	tlsProvider TlsConfigProvider,
) (*factory, error) {

	if config.GetDisableAuthentication() {
		creds = nil
	}

	f := &factory{
		config:                 config,
		credentials:            creds,
		tlsProvider:            tlsProvider,
		sessionMetricsRegistry: sessionMetricsRegistry,
		metrics:                client_metrics.NewClientMetrics(clientMetricsRegistry),
	}
	err := f.initClients(ctx)
	if err != nil {
		return nil, err
	}

	return f, nil
}

func newFactory(
	ctx context.Context,
	config *nbs_config.ClientConfig,
) (*factory, error) {

	return newFactoryWithCreds(
		ctx,
		config,
		nil, // creds
		metrics.NewEmptyRegistry(),
		metrics.NewEmptyRegistry(),
		nil, // tlsProvider
	)
}

func newClient(
	ctx context.Context,
	zoneID string,
	config *nbs_config.ClientConfig,
) (*client, error) {

	factory, err := newFactory(ctx, config)
	if err != nil {
		return nil, err
	}

	closeState := &clientCloseState{}
	for _, zoneClient := range factory.clients {
		closeState.clients = append(closeState.clients, zoneClient.nbs)
	}

	c, err := factory.getClient(ctx, zoneID)
	if err != nil {
		return nil, stderrors.Join(err, closeState.close())
	}

	c.closeState = closeState
	return c, nil
}

// Creates a standalone client that owns SDK clients for all configured zones.
func NewClient(
	ctx context.Context,
	zoneID string,
	config *nbs_config.ClientConfig,
) (Client, error) {

	c, err := newClient(ctx, zoneID, config)
	if err != nil {
		return nil, err
	}

	return c, nil
}

func NewFactoryWithCreds(
	ctx context.Context,
	config *nbs_config.ClientConfig,
	creds auth.Credentials,
	clientMetricsRegistry metrics.Registry,
	sessionMetricsRegistry metrics.Registry,
	tlsProvider TlsConfigProvider,
) (Factory, error) {

	return newFactoryWithCreds(
		ctx,
		config,
		creds,
		clientMetricsRegistry,
		sessionMetricsRegistry,
		tlsProvider,
	)
}

func NewFactory(
	ctx context.Context,
	config *nbs_config.ClientConfig,
	clientMetricsRegistry metrics.Registry,
	sessionMetricsRegistry metrics.Registry,
	tlsProvider TlsConfigProvider,
) (Factory, error) {

	return NewFactoryWithCreds(
		ctx,
		config,
		nil,
		clientMetricsRegistry,
		sessionMetricsRegistry,
		tlsProvider,
	)
}
