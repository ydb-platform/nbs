package client

import (
	protos "github.com/ydb-platform/nbs/cloud/blockstore/public/api/protos"
	"golang.org/x/net/context"
)

////////////////////////////////////////////////////////////////////////////////

// ClientIface of the discovery client: every request is executed on one of
// the discovered instances by the balancing algorithm (see discovery.go).

func (client *discoveryClient) executeRequest(
	ctx context.Context,
	op operation,
) (response, error) {

	r := client.tryExecuteWithHedging(ctx, op)
	return r.resp, wrapError(r.err)
}

// execute runs `method` of ClientIface on a discovered instance.
func execute[Req any, Resp response](
	ctx context.Context,
	client *discoveryClient,
	method func(ClientIface, context.Context, Req) (Resp, error),
	req Req,
) (Resp, error) {

	resp, err := client.executeRequest(
		ctx,
		func(ctx context.Context, impl ClientIface) (response, error) {
			return method(impl, ctx, req)
		},
	)
	if err != nil {
		var none Resp
		return none, err
	}

	return resp.(Resp), nil
}

////////////////////////////////////////////////////////////////////////////////

func (client *discoveryClient) Ping(
	ctx context.Context,
	req *protos.TPingRequest,
) (*protos.TPingResponse, error) {

	return execute(ctx, client, ClientIface.Ping, req)
}

func (client *discoveryClient) DiscoverInstances(
	ctx context.Context,
	req *protos.TDiscoverInstancesRequest,
) (*protos.TDiscoverInstancesResponse, error) {

	resp, err := client.discoverViaChosenBalancer(ctx, req)
	if err != nil {
		return nil, err
	}

	return resp, nil
}

func (client *discoveryClient) CreateVolume(
	ctx context.Context,
	req *protos.TCreateVolumeRequest,
) (*protos.TCreateVolumeResponse, error) {

	return execute(ctx, client, ClientIface.CreateVolume, req)
}

func (client *discoveryClient) DestroyVolume(
	ctx context.Context,
	req *protos.TDestroyVolumeRequest,
) (*protos.TDestroyVolumeResponse, error) {

	return execute(ctx, client, ClientIface.DestroyVolume, req)
}

func (client *discoveryClient) CreateVolumeLink(
	ctx context.Context,
	req *protos.TCreateVolumeLinkRequest,
) (*protos.TCreateVolumeLinkResponse, error) {

	return execute(ctx, client, ClientIface.CreateVolumeLink, req)
}

func (client *discoveryClient) DestroyVolumeLink(
	ctx context.Context,
	req *protos.TDestroyVolumeLinkRequest,
) (*protos.TDestroyVolumeLinkResponse, error) {

	return execute(ctx, client, ClientIface.DestroyVolumeLink, req)
}

func (client *discoveryClient) ResizeVolume(
	ctx context.Context,
	req *protos.TResizeVolumeRequest,
) (*protos.TResizeVolumeResponse, error) {

	return execute(ctx, client, ClientIface.ResizeVolume, req)
}

func (client *discoveryClient) AlterVolume(
	ctx context.Context,
	req *protos.TAlterVolumeRequest,
) (*protos.TAlterVolumeResponse, error) {

	return execute(ctx, client, ClientIface.AlterVolume, req)
}

func (client *discoveryClient) AssignVolume(
	ctx context.Context,
	req *protos.TAssignVolumeRequest,
) (*protos.TAssignVolumeResponse, error) {

	return execute(ctx, client, ClientIface.AssignVolume, req)
}

func (client *discoveryClient) StatVolume(
	ctx context.Context,
	req *protos.TStatVolumeRequest,
) (*protos.TStatVolumeResponse, error) {

	return execute(ctx, client, ClientIface.StatVolume, req)
}

func (client *discoveryClient) QueryAvailableStorage(
	ctx context.Context,
	req *protos.TQueryAvailableStorageRequest,
) (*protos.TQueryAvailableStorageResponse, error) {

	return execute(ctx, client, ClientIface.QueryAvailableStorage, req)
}

func (client *discoveryClient) ResumeDevice(
	ctx context.Context,
	req *protos.TResumeDeviceRequest,
) (*protos.TResumeDeviceResponse, error) {

	return execute(ctx, client, ClientIface.ResumeDevice, req)
}

func (client *discoveryClient) CreateVolumeFromDevice(
	ctx context.Context,
	req *protos.TCreateVolumeFromDeviceRequest,
) (*protos.TCreateVolumeFromDeviceResponse, error) {

	return execute(ctx, client, ClientIface.CreateVolumeFromDevice, req)
}

func (client *discoveryClient) MountVolume(
	ctx context.Context,
	req *protos.TMountVolumeRequest,
) (*protos.TMountVolumeResponse, error) {

	panic("not implemented")
}

func (client *discoveryClient) UnmountVolume(
	ctx context.Context,
	req *protos.TUnmountVolumeRequest,
) (*protos.TUnmountVolumeResponse, error) {

	panic("not implemented")
}

func (client *discoveryClient) ReadBlocks(
	ctx context.Context,
	req *protos.TReadBlocksRequest,
) (*protos.TReadBlocksResponse, error) {

	panic("not implemented")
}

func (client *discoveryClient) WriteBlocks(
	ctx context.Context,
	req *protos.TWriteBlocksRequest,
) (*protos.TWriteBlocksResponse, error) {

	panic("not implemented")
}

func (client *discoveryClient) ZeroBlocks(
	ctx context.Context,
	req *protos.TZeroBlocksRequest,
) (*protos.TZeroBlocksResponse, error) {

	panic("not implemented")
}

func (client *discoveryClient) StartEndpoint(
	ctx context.Context,
	req *protos.TStartEndpointRequest,
) (*protos.TStartEndpointResponse, error) {

	panic("not implemented")
}

func (client *discoveryClient) StopEndpoint(
	ctx context.Context,
	req *protos.TStopEndpointRequest,
) (*protos.TStopEndpointResponse, error) {

	panic("not implemented")
}

func (client *discoveryClient) ListEndpoints(
	ctx context.Context,
	req *protos.TListEndpointsRequest,
) (*protos.TListEndpointsResponse, error) {

	panic("not implemented")
}

func (client *discoveryClient) KickEndpoint(
	ctx context.Context,
	req *protos.TKickEndpointRequest,
) (*protos.TKickEndpointResponse, error) {

	panic("not implemented")
}

func (client *discoveryClient) ListKeyrings(
	ctx context.Context,
	req *protos.TListKeyringsRequest,
) (*protos.TListKeyringsResponse, error) {

	panic("not implemented")
}

func (client *discoveryClient) DescribeEndpoint(
	ctx context.Context,
	req *protos.TDescribeEndpointRequest,
) (*protos.TDescribeEndpointResponse, error) {

	panic("not implemented")
}

func (client *discoveryClient) RefreshEndpoint(
	ctx context.Context,
	req *protos.TRefreshEndpointRequest,
) (*protos.TRefreshEndpointResponse, error) {

	panic("not implemented")
}

func (client *discoveryClient) CreateCheckpoint(
	ctx context.Context,
	req *protos.TCreateCheckpointRequest,
) (*protos.TCreateCheckpointResponse, error) {

	return execute(ctx, client, ClientIface.CreateCheckpoint, req)
}

func (client *discoveryClient) GetCheckpointStatus(
	ctx context.Context,
	req *protos.TGetCheckpointStatusRequest,
) (*protos.TGetCheckpointStatusResponse, error) {

	return execute(ctx, client, ClientIface.GetCheckpointStatus, req)
}

func (client *discoveryClient) DeleteCheckpoint(
	ctx context.Context,
	req *protos.TDeleteCheckpointRequest,
) (*protos.TDeleteCheckpointResponse, error) {

	return execute(ctx, client, ClientIface.DeleteCheckpoint, req)
}

func (client *discoveryClient) GetChangedBlocks(
	ctx context.Context,
	req *protos.TGetChangedBlocksRequest,
) (*protos.TGetChangedBlocksResponse, error) {

	return execute(ctx, client, ClientIface.GetChangedBlocks, req)
}

func (client *discoveryClient) DescribeVolume(
	ctx context.Context,
	req *protos.TDescribeVolumeRequest,
) (*protos.TDescribeVolumeResponse, error) {

	return execute(ctx, client, ClientIface.DescribeVolume, req)
}

func (client *discoveryClient) DescribeVolumeModel(
	ctx context.Context,
	req *protos.TDescribeVolumeModelRequest,
) (*protos.TDescribeVolumeModelResponse, error) {

	return execute(ctx, client, ClientIface.DescribeVolumeModel, req)
}

func (client *discoveryClient) ListVolumes(
	ctx context.Context,
	req *protos.TListVolumesRequest,
) (*protos.TListVolumesResponse, error) {

	return execute(ctx, client, ClientIface.ListVolumes, req)
}

func (client *discoveryClient) ListDiskStates(
	ctx context.Context,
	req *protos.TListDiskStatesRequest,
) (*protos.TListDiskStatesResponse, error) {

	return execute(ctx, client, ClientIface.ListDiskStates, req)
}

func (client *discoveryClient) ExecuteAction(
	ctx context.Context,
	req *protos.TExecuteActionRequest,
) (*protos.TExecuteActionResponse, error) {

	return execute(ctx, client, ClientIface.ExecuteAction, req)
}

func (client *discoveryClient) CreatePlacementGroup(
	ctx context.Context,
	req *protos.TCreatePlacementGroupRequest,
) (*protos.TCreatePlacementGroupResponse, error) {

	return execute(ctx, client, ClientIface.CreatePlacementGroup, req)
}

func (client *discoveryClient) DestroyPlacementGroup(
	ctx context.Context,
	req *protos.TDestroyPlacementGroupRequest,
) (*protos.TDestroyPlacementGroupResponse, error) {

	return execute(ctx, client, ClientIface.DestroyPlacementGroup, req)
}

func (client *discoveryClient) DescribePlacementGroup(
	ctx context.Context,
	req *protos.TDescribePlacementGroupRequest,
) (*protos.TDescribePlacementGroupResponse, error) {

	return execute(ctx, client, ClientIface.DescribePlacementGroup, req)
}

func (client *discoveryClient) AlterPlacementGroupMembership(
	ctx context.Context,
	req *protos.TAlterPlacementGroupMembershipRequest,
) (*protos.TAlterPlacementGroupMembershipResponse, error) {

	return execute(ctx, client, ClientIface.AlterPlacementGroupMembership, req)
}

func (client *discoveryClient) ListPlacementGroups(
	ctx context.Context,
	req *protos.TListPlacementGroupsRequest,
) (*protos.TListPlacementGroupsResponse, error) {

	return execute(ctx, client, ClientIface.ListPlacementGroups, req)
}

func (client *discoveryClient) CmsAction(
	ctx context.Context,
	req *protos.TCmsActionRequest,
) (*protos.TCmsActionResponse, error) {

	return execute(ctx, client, ClientIface.CmsAction, req)
}

func (client *discoveryClient) QueryAgentsInfo(
	ctx context.Context,
	req *protos.TQueryAgentsInfoRequest,
) (*protos.TQueryAgentsInfoResponse, error) {

	return execute(ctx, client, ClientIface.QueryAgentsInfo, req)
}

func (client *discoveryClient) ListNVMeDevices(
	ctx context.Context,
	req *protos.TListNVMeDevicesRequest,
) (*protos.TListNVMeDevicesResponse, error) {

	panic("not implemented")
}

func (client *discoveryClient) AcquireNVMeDevice(
	ctx context.Context,
	req *protos.TAcquireNVMeDeviceRequest,
) (*protos.TAcquireNVMeDeviceResponse, error) {

	panic("not implemented")
}

func (client *discoveryClient) ReleaseNVMeDevice(
	ctx context.Context,
	req *protos.TReleaseNVMeDeviceRequest,
) (*protos.TReleaseNVMeDeviceResponse, error) {

	panic("not implemented")
}
