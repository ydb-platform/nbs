package nbs

import (
	"context"
	"time"

	nbs_client "github.com/ydb-platform/nbs/cloud/blockstore/public/sdk/go/client"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/auth"
	client_metrics "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/metrics"
	nbs_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/zones"
	coreprotos "github.com/ydb-platform/nbs/cloud/storage/core/protos"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
	"github.com/ydb-platform/nbs/cloud/tasks/tracing"
	"golang.org/x/exp/maps"
	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"
)

////////////////////////////////////////////////////////////////////////////////

type factory struct {
	config                 *nbs_config.ClientConfig
	zonePolicy             *zones.Policy
	deletionQueue          zones.DeletionQueue
	credentials            auth.Credentials
	tlsProvider            TlsConfigProvider
	sessionMetricsRegistry metrics.Registry
	metrics                client_metrics.Metrics
	clients                map[string]client
	multiZoneClients       map[[2]string]multiZoneClient
}

type TlsConfigProvider = nbs_client.TlsConfigProvider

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
				Credentials:        clientCreds,
				Timeout:            &grpcClientTimeout,
				DialContext:        dialer,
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
			nbs:                           nbs,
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

	state := f.zonePolicy.State(zoneID)
	if state != zones.Available {
		return nil, zones.NewZoneError(zoneID, state)
	}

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
	if !f.zonePolicy.IsAvailable(zoneID) {
		return false
	}

	_, ok := f.clients[zoneID]
	return ok
}

func (f *factory) GetClient(
	ctx context.Context,
	zoneID string,
) (Client, error) {

	return f.getClient(ctx, zoneID)
}

func (f *factory) GetDeleter(
	ctx context.Context,
	zoneID string,
) (Deleter, error) {

	switch f.zonePolicy.State(zoneID) {
	case zones.Disabled:
		return &disabledZoneDeleter{zoneID: zoneID}, nil
	case zones.Unavailable:
		return &unavailableZoneDeleter{
			zoneID: zoneID,
			queue:  f.deletionQueue,
		}, nil
	}

	client, err := f.getClient(ctx, zoneID)
	if err != nil {
		return nil, err
	}

	return &zoneDeleter{client: client}, nil
}

func (f *factory) GetClientFromDefaultZone(
	ctx context.Context,
) (Client, error) {

	var zoneID string

	for id := range f.config.GetZones() {
		if !f.zonePolicy.IsAvailable(id) {
			continue
		}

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

	for _, zoneID := range []string{srcZoneID, dstZoneID} {
		state := f.zonePolicy.State(zoneID)
		if state != zones.Available {
			return nil, zones.NewZoneError(zoneID, state)
		}
	}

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
	zonePolicy *zones.Policy,
	deletionQueue zones.DeletionQueue,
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
		zonePolicy:             zonePolicy,
		deletionQueue:          deletionQueue,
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

func NewFactoryWithCreds(
	ctx context.Context,
	config *nbs_config.ClientConfig,
	zonePolicy *zones.Policy,
	deletionQueue zones.DeletionQueue,
	creds auth.Credentials,
	clientMetricsRegistry metrics.Registry,
	sessionMetricsRegistry metrics.Registry,
	tlsProvider TlsConfigProvider,
) (Factory, error) {

	return newFactoryWithCreds(
		ctx,
		config,
		zonePolicy,
		deletionQueue,
		creds,
		clientMetricsRegistry,
		sessionMetricsRegistry,
		tlsProvider,
	)
}

func NewFactory(
	ctx context.Context,
	config *nbs_config.ClientConfig,
	zonePolicy *zones.Policy,
	deletionQueue zones.DeletionQueue,
	clientMetricsRegistry metrics.Registry,
	sessionMetricsRegistry metrics.Registry,
	tlsProvider TlsConfigProvider,
) (Factory, error) {

	return NewFactoryWithCreds(
		ctx,
		config,
		zonePolicy,
		deletionQueue,
		nil,
		clientMetricsRegistry,
		sessionMetricsRegistry,
		tlsProvider,
	)
}
