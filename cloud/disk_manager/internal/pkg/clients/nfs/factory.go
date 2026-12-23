package nfs

import (
	"context"
	"fmt"
	"time"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/auth"
	client_metrics "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/metrics"
	nfs_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nfs/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/zones"
	nfs_client "github.com/ydb-platform/nbs/cloud/filestore/public/sdk/go/client"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
	"golang.org/x/exp/maps"
)

////////////////////////////////////////////////////////////////////////////////

type factory struct {
	config                 *nfs_config.ClientConfig
	zonePolicy             *zones.Policy
	deletionQueue          zones.DeletionQueue
	clientCredentials      *nfs_client.ClientCredentials
	metrics                client_metrics.Metrics
	sessionMetricsRegistry metrics.Registry
	// map from zone
	endpointPickers map[string]*endpointPicker
}

type TlsConfigProvider = nfs_client.TlsConfigProvider

func (f *factory) HasZone(zoneID string) bool {
	_, ok := f.config.GetZones()[zoneID]
	return ok
}

func parseNonNegativeTimeout(name string, value string) (time.Duration, error) {
	timeout, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("invalid %s %q: %w", name, value, err)
	}

	if timeout < 0 {
		return 0, fmt.Errorf("%s %q must be non-negative", name, value)
	}

	return timeout, nil
}

func ValidateClientTimeouts(config *nfs_config.ClientConfig) error {
	_, err := parseNonNegativeTimeout(
		"DurableClientTimeout",
		config.GetDurableClientTimeout(),
	)
	if err != nil {
		return err
	}

	_, err = parseNonNegativeTimeout(
		"GrpcClientTimeout",
		config.GetGrpcClientTimeout(),
	)
	if err != nil {
		return err
	}

	_, err = parseNonNegativeTimeout(
		"FilestoreControlRequestsTimeout",
		config.GetFilestoreControlRequestsTimeout(),
	)
	return err
}

func (f *factory) NewClient(
	ctx context.Context,
	zoneID string,
) (Client, error) {

	return f.newClient(ctx, zoneID)
}

func (f *factory) NewDeleter(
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

	client, err := f.newClient(ctx, zoneID)
	if err != nil {
		return nil, err
	}

	return &zoneDeleter{client: client}, nil
}

func (f *factory) NewClientFromDefaultZone(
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

	return f.NewClient(ctx, zoneID)
}

////////////////////////////////////////////////////////////////////////////////

func (f *factory) newClient(
	ctx context.Context,
	zoneID string,
) (*client, error) {

	state := f.zonePolicy.State(zoneID)
	if state != zones.Available {
		return nil, zones.NewZoneError(zoneID, state)
	}

	zone, ok := f.config.GetZones()[zoneID]
	if !ok {
		return nil, errors.NewNonRetriableErrorf(
			"unknown zone %q, available zones: %q",
			zoneID,
			maps.Keys(f.config.GetZones()),
		)
	}

	if len(zone.Endpoints) == 0 {
		return nil, errors.NewNonRetriableErrorf(
			"no endpoints for zone %q",
			zoneID,
		)
	}

	durableClientTimeout, err := parseNonNegativeTimeout(
		"DurableClientTimeout",
		f.config.GetDurableClientTimeout(),
	)
	if err != nil {
		return nil, err
	}

	grpcClientTimeout, err := parseNonNegativeTimeout(
		"GrpcClientTimeout",
		f.config.GetGrpcClientTimeout(),
	)
	if err != nil {
		return nil, err
	}

	filestoreControlRequestsTimeout, err := parseNonNegativeTimeout(
		"FilestoreControlRequestsTimeout",
		f.config.GetFilestoreControlRequestsTimeout(),
	)
	if err != nil {
		return nil, err
	}

	endpoint, err := f.endpointPickers[zoneID].pickEndpoint(ctx)
	if err != nil {
		return nil, err
	}

	nfs, err := nfs_client.NewClient(
		&nfs_client.GrpcClientOpts{
			Endpoint:    endpoint,
			Credentials: f.clientCredentials,
			Timeout:     &grpcClientTimeout,
		},
		&nfs_client.DurableClientOpts{
			Timeout: &durableClientTimeout,
			OnError: func(err nfs_client.ClientError) {
				f.metrics.OnError(&err)
			},
		},
		logging.GetLogger(ctx),
	)
	if err != nil {
		return nil, errors.NewRetriableError(err)
	}

	return &client{
		nfs:                             nfs,
		filestoreControlRequestsTimeout: filestoreControlRequestsTimeout,
		metrics:                         f.metrics,
		sessionMetricsRegistry:          f.sessionMetricsRegistry,
		zoneID:                          zoneID,
	}, nil
}

////////////////////////////////////////////////////////////////////////////////

func NewFactoryWithCreds(
	ctx context.Context,
	config *nfs_config.ClientConfig,
	zonePolicy *zones.Policy,
	deletionQueue zones.DeletionQueue,
	credentials auth.Credentials,
	clientMetricsRegistry metrics.Registry,
	sessionMetricsRegistry metrics.Registry,
	tlsProvider TlsConfigProvider,
) Factory {

	clientMetrics := client_metrics.NewClientMetrics(clientMetricsRegistry)
	if config.GetDisableAuthentication() {
		credentials = nil
	}
	clientCredentials := &nfs_client.ClientCredentials{
		RootCertsFile: config.GetRootCertsFile(),
		TlsProvider:   tlsProvider,
		IAMClient:     credentials,
	}
	if config.GetInsecure() {
		clientCredentials = nil
	}

	endpointPickers := make(map[string]*endpointPicker)
	for zoneID, zone := range config.GetZones() {
		endpointPickers[zoneID] = newEndpointPicker(
			ctx,
			clientCredentials,
			zone.GetEndpoints(),
		)
	}

	return &factory{
		config:                 config,
		zonePolicy:             zonePolicy,
		deletionQueue:          deletionQueue,
		clientCredentials:      clientCredentials,
		metrics:                clientMetrics,
		sessionMetricsRegistry: sessionMetricsRegistry,
		endpointPickers:        endpointPickers,
	}
}

func NewFactory(
	ctx context.Context,
	config *nfs_config.ClientConfig,
	zonePolicy *zones.Policy,
	deletionQueue zones.DeletionQueue,
	clientMetricsRegistry metrics.Registry,
	sessionMetricsRegistry metrics.Registry,
	tlsProvider TlsConfigProvider,
) Factory {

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
