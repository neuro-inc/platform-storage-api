import abc
import logging
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from enum import StrEnum
from pathlib import PurePath

from aiohttp import ClientError, ClientResponseError, web
from aiohttp_security import check_authorized, check_permission
from neuro_admin_client import Action, AdminClient
from neuro_admin_client import Permission as AdminPermission
from neuro_auth_client import AuthClient, Permission
from neuro_auth_client.client import ClientAccessSubTreeView
from yarl import URL

from .config import Config

logger = logging.getLogger(__name__)

AUTH_CLIENT_KEY = web.AppKey("auth_client", AuthClient)
ADMIN_CLIENT_KEY = web.AppKey("admin_client", AdminClient)


class AuthAction(StrEnum):
    DENY = "deny"
    LIST = "list"
    READ = "read"
    WRITE = "write"


class AbstractPermissionChecker:
    @abc.abstractmethod
    async def get_user_permissions_tree(
        self, request: web.Request, target_path: PurePath
    ) -> ClientAccessSubTreeView:
        pass

    async def get_user_permissions(
        self, request: web.Request, target_path: PurePath
    ) -> str:
        tree = await self.get_user_permissions_tree(request, target_path)
        return tree.action

    @abc.abstractmethod
    async def check_user_permissions(
        self, request: web.Request, target_path: PurePath, action: str
    ) -> None:
        pass


class PermissionChecker(AbstractPermissionChecker):
    def __init__(self, app: web.Application, config: Config) -> None:
        self._app = app
        self._config = config

    def _path_to_uri(self, target_path: PurePath) -> str:
        assert str(target_path)[0] == "/"
        assert self._config.platform.cluster_name
        return str(
            URL.build(
                scheme="storage",
                host=self._config.platform.cluster_name,
                path=str(target_path),
            )
        )

    async def get_user_permissions_tree(
        self, request: web.Request, target_path: PurePath
    ) -> ClientAccessSubTreeView:
        username = await self._get_username_from_request(request)
        target_path_uri = self._path_to_uri(target_path)
        if admin_client := self._app.get(ADMIN_CLIENT_KEY):
            with _admin_evaluation():
                grants = await admin_client.get_user_permissions(username)
                tree = _storage_permission_tree(URL(target_path_uri), grants)
        else:
            auth_client = self._app[AUTH_CLIENT_KEY]
            result = await auth_client.get_permissions_tree(username, target_path_uri)
            tree = result.sub_tree
        if tree.action == AuthAction.DENY.value:
            raise web.HTTPNotFound
        return tree

    async def check_user_permissions(
        self, request: web.Request, target_path: PurePath, action: str
    ) -> None:
        uri = self._path_to_uri(target_path)
        permission = Permission(uri=uri, action=action)
        logger.info("Checking %s", permission)
        if admin_client := self._app.get(ADMIN_CLIENT_KEY):
            username = await self._get_username_from_request(request)
            with _admin_evaluation():
                missing = await admin_client.get_missing_user_permissions(
                    username, [AdminPermission(uri, action)]
                )
            if missing:
                raise web.HTTPNotFound
            return
        # TODO (Rafa Zubairov): test if user accessing his own data,
        # then use JWT token claims
        try:
            await check_permission(request, action, [permission])
        except web.HTTPUnauthorized:
            # TODO (Rafa Zubairov): Use tree based approach here
            self._raise_unauthorized()
        except web.HTTPForbidden as e:
            raise web.HTTPNotFound from e

    def _raise_unauthorized(self) -> None:
        raise web.HTTPUnauthorized(
            headers={"WWW-Authenticate": f'Bearer realm="{self._config.server.name}"'}
        )

    async def _get_username_from_request(self, request: web.Request) -> str:
        try:
            user_name = await check_authorized(request)
        except web.HTTPUnauthorized:
            self._raise_unauthorized()
        return user_name


@contextmanager
def _admin_evaluation() -> Iterator[None]:
    try:
        yield
    except (ClientError, TimeoutError, ValueError, KeyError, TypeError) as exc:
        status = exc.status if isinstance(exc, ClientResponseError) else None
        logger.warning(
            "Admin could not evaluate permissions (%s, HTTP status %s)",
            type(exc).__name__,
            status,
        )
        raise web.HTTPBadGateway() from exc


def _storage_permission_tree(
    target: URL, grants: Sequence[AdminPermission]
) -> ClientAccessSubTreeView:
    target_parts = _storage_uri_parts(target)
    inherited = Action.DENY
    descendants: list[tuple[tuple[str, ...], Action]] = []
    for grant in grants:
        if grant.uri.scheme != target.scheme or grant.action < Action.READ:
            continue
        parts = _storage_uri_parts(grant.uri)
        if target_parts[: len(parts)] == parts:
            inherited = max(inherited, grant.action)
        elif parts[: len(target_parts)] == target_parts:
            descendants.append((parts[len(target_parts) :], grant.action))

    if descendants:
        inherited = max(inherited, Action.LIST)
    root = ClientAccessSubTreeView(action=inherited.value, children={})
    # Apply parent grants first so each new node inherits its parent's action.
    for parts, action in sorted(descendants, key=lambda grant: len(grant[0])):
        node = root
        for part in parts:
            if node.check_action_allowed(action.value):
                break
            node = node.children.setdefault(
                part, ClientAccessSubTreeView(action=node.action, children={})
            )
        else:
            if not node.check_action_allowed(action.value):
                node.action = action.value
    return root


def _storage_uri_parts(uri: URL) -> tuple[str, ...]:
    if uri.host is None:
        if uri.path:
            msg = "A storage grant without a host cannot contain a path."
            raise ValueError(msg)
        return ()
    return (uri.host, *filter(None, uri.path.split("/")))
