import grpc

from contrib.ydb.public.api.client.yc_private.accessservice import (
    access_service_pb2 as v2,
    access_service_pb2_grpc as v2_grpc,
)
from contrib.ydb.public.api.client.yc_private.servicecontrol import (
    access_service_pb2 as v1,
    access_service_pb2_grpc as v1_grpc,
)

_INVALID_CREDENTIALS = "The provided credentials are invalid or may have expired"


class AccessServiceMockState(object):
    def __init__(self):
        self._authenticate_subject = None
        self._authorize_subject = None

    @staticmethod
    def _check_anonymous_account(anonymous_account):
        if anonymous_account is not None and anonymous_account != dict():
            raise ValueError("anonymous_account must be either null or {}")

    @staticmethod
    def _check_user_account(user_account):
        if not isinstance(user_account, dict) or set(user_account.keys()) != {"id"}:
            raise ValueError('user_account must be {"id": "..."}')

    @staticmethod
    def _check_service_account(service_account):
        if not isinstance(service_account, dict) or set(service_account.keys()) != {"id", "folder_id"}:
            raise ValueError('service_account must be {"id": "...", "folder_id": "..."}')

    @staticmethod
    def _check_subject(subject):
        if subject is not None and not isinstance(subject, (v1.Subject, v2.Subject)):
            if not isinstance(subject, dict) or len(subject.keys()) != 1:
                raise ValueError(
                    'subject must be either {"anonymous_account": ...}, {"user_account": ...} or {"service_account": ...}'
                )

            if "anonymous_account" in subject:
                AccessServiceMockState._check_anonymous_account(subject["anonymous_account"])
            elif "user_account" in subject:
                AccessServiceMockState._check_user_account(subject["user_account"])
            elif "service_account" in subject:
                AccessServiceMockState._check_service_account(subject["service_account"])
            else:
                raise ValueError(
                    'subject must be either {"anonymous_account": ...}, {"user_account": ...} or {"service_account": ...}'
                )

    @property
    def authenticate_subject(self):
        return self._authenticate_subject

    @authenticate_subject.setter
    def authenticate_subject(self, value):
        AccessServiceMockState._check_subject(value)
        self._authenticate_subject = value

    @property
    def authorize_subject(self):
        return self._authorize_subject

    @authorize_subject.setter
    def authorize_subject(self, value):
        AccessServiceMockState._check_subject(value)
        self._authorize_subject = value


class _AccessServiceMockServicer:
    def __init__(self, state):
        self._state = state

    @staticmethod
    def _copy_subject(src, dst):
        if isinstance(src, (v1.Subject, v2.Subject)):
            # The two Subject types have the same wire format but cannot use CopyFrom across versions.
            dst.ParseFromString(src.SerializeToString())
        elif "anonymous_account" in src:
            dst.anonymous_account.SetInParent()
        elif "user_account" in src:
            dst.user_account.id = src["user_account"]["id"]
        elif "service_account" in src:
            dst.service_account.id = src["service_account"]["id"]
            dst.service_account.folder_id = src["service_account"]["folder_id"]

    def Authenticate(self, request, context):
        subject = self._state.authenticate_subject
        if subject is None:
            context.abort(grpc.StatusCode.UNAUTHENTICATED, _INVALID_CREDENTIALS)

        response = self.proto.AuthenticateResponse()
        self._copy_subject(subject, response.subject)

        return response

    def Authorize(self, request, context):
        subject = self._state.authorize_subject
        if subject is None:
            context.abort(
                grpc.StatusCode.PERMISSION_DENIED, "You do not currenly have permissions to access the resource"
            )

        response = self.proto.AuthorizeResponse()
        self._copy_subject(subject, response.subject)

        return response


class AccessServiceMockServicer(_AccessServiceMockServicer, v1_grpc.AccessServiceServicer):
    proto = v1


class AccessServiceMockServicerV2(_AccessServiceMockServicer, v2_grpc.AccessServiceServicer):
    proto = v2

    @staticmethod
    def _actions(request):
        for action in request.actions.items:
            yield action.permission, action.resource_path
        for path in request.action_matrix.resource_paths:
            for permission in request.action_matrix.permissions:
                yield permission, path.path

    def BulkAuthorize(self, request, context):
        response = v2.BulkAuthorizeResponse()
        subject = self._state.authorize_subject
        if subject is not None:
            self._copy_subject(subject, response.subject)
            return response

        # BulkAuthorize reports authentication and permission errors in the response.
        subject = self._state.authenticate_subject
        if subject is None:
            response.unauthenticated_error.message = _INVALID_CREDENTIALS
            return response

        self._copy_subject(subject, response.subject)
        for permission, resource_path in self._actions(request):
            result = v2.BulkAuthorizeResponse.Result(permission=permission, resource_path=resource_path)
            result.permission_denied_error.message = "Access Denied"
            if request.result_mask.paths:
                request.result_mask.MergeMessage(result, response.results.items.add())
            else:
                response.results.items.append(result)
            if request.result_filter != v2.BulkAuthorizeRequest.ALL_FAILED:
                break
        return response


def register_access_services(server, state):
    v1_grpc.add_AccessServiceServicer_to_server(AccessServiceMockServicer(state), server)
    v2_grpc.add_AccessServiceServicer_to_server(AccessServiceMockServicerV2(state), server)
