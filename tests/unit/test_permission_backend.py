import json
from pathlib import Path
from typing import cast

import pytest
from aiohttp import web
from aiohttp.test_utils import BaseTestServer, TestClient, TestServer
from jose import jwt

from platform_storage_api.api import create_app
from platform_storage_api.config import Config

USER_TOKEN = cast(str, jwt.encode({"identity": "alice"}, "test-signing-key"))
REJECTED_TOKEN = cast(str, jwt.encode({"identity": "alice"}, "other-test-key"))
USER_HEADERS = {"Authorization": f"Bearer {USER_TOKEN}"}
SERVICE_HEADER = "Bearer test-service-token"


async def authenticate(request: web.Request) -> web.Response:
    if request.headers.get("Authorization") != USER_HEADERS["Authorization"]:
        raise web.HTTPUnauthorized
    return web.json_response({"name": "alice"})


async def storage_client(
    upstream: BaseTestServer, path: Path, *, use_admin: bool | None
) -> TestClient[web.Request, web.Application]:
    url = str(upstream.make_url("/"))
    environ = {
        "NP_STORAGE_LOCAL_BASE_PATH": str(path),
        "NP_PLATFORM_AUTH_URL": url,
        "NP_PLATFORM_ADMIN_URL": url,
        "NP_PLATFORM_TOKEN": "test-service-token",
        "NP_PLATFORM_CLUSTER_NAME": "test-cluster",
        "NP_PERMISSION_EXPIRATION_INTERVAL": "0",
        "NP_STORAGE_ADMISSION_CONTROLLER_CERT_SECRET_NAME": "test-cert",
        "S3_REGION": "us-east-1",
        "S3_ENDPOINT_URL": "http://s3.example",
        "S3_BUCKET_NAME": "test-bucket",
    }
    if use_admin is not None:
        environ["NP_STORAGE_USE_ADMIN_PERMISSIONS"] = str(use_admin).lower()
    app = await create_app(Config.from_environ(environ))
    return TestClient(TestServer(app))


@pytest.mark.parametrize(
    ("use_admin", "upstream_status", "expected_status"),
    [
        (None, 200, 200),
        (False, 403, 404),
        (True, 200, 200),
        (True, 403, 404),
        (True, 502, 502),
    ],
)
async def test_storage_check_uses_selected_backend(
    tmp_path: Path,
    *,
    use_admin: bool | None,
    upstream_status: int,
    expected_status: int,
) -> None:
    filename = "data #?.txt"
    (tmp_path / filename).touch()
    checks = []

    async def check(request: web.Request) -> web.Response:
        assert request.headers["Authorization"] == SERVICE_HEADER
        permissions = await request.json()
        checks.append(permissions)
        return web.json_response(
            {"missing": permissions if upstream_status == 403 else []},
            status=upstream_status,
            headers={"X-Apolo-Permissions-Evaluated": "true"},
        )

    app = web.Application()
    app.router.add_get("/api/v1/users/alice", authenticate)
    if use_admin:
        app.router.add_post("/apis/admin/v1/users/alice/permissions/check", check)
    else:
        app.router.add_post("/api/v1/users/alice/permissions/check", check)

    async with (
        TestServer(app) as upstream,
        await storage_client(upstream, tmp_path, use_admin=use_admin) as client,
    ):
        path = "/api/v1/storage/data%20%23%3F.txt"
        async with client.head(
            path, headers={"Authorization": f"Bearer {REJECTED_TOKEN}"}
        ) as response:
            assert response.status == 401
            assert response.headers["WWW-Authenticate"] == 'Bearer realm="Storage API"'
        assert not checks
        async with client.head(path, headers=USER_HEADERS) as response:
            assert response.status == expected_status
    assert checks == [
        [{"uri": "storage://test-cluster/data%20%23%3F.txt", "action": "read"}]
    ]


async def test_admin_lists_only_shared_paths(tmp_path: Path) -> None:
    shared = tmp_path / "shared"
    shared.mkdir()
    for name in ("hidden", "subfolder", "write #?.txt"):
        (shared / name).mkdir()
    (shared / "subfolder" / "data").touch()
    (shared / "subfolder" / "other").touch()

    async def list_grants(request: web.Request) -> web.Response:
        assert request.headers["Authorization"] == SERVICE_HEADER
        return web.json_response(
            {
                "permissions": [
                    {
                        "uri": "storage://test-cluster/shared/write%20%23%3F.txt",
                        "action": "write",
                    },
                    {
                        "uri": "storage://test-cluster/shared/subfolder/data",
                        "action": "write",
                    },
                    {
                        "uri": "storage://test-cluster/shared/subfolder/",
                        "action": "read",
                    },
                    {
                        "uri": "storage://test-cluster/shared/subfolder/data",
                        "action": "read",
                    },
                    {"uri": "storage://test-cluster/shared-other", "action": "manage"},
                    {"uri": "storage://other/shared", "action": "manage"},
                    {"uri": "job://test-cluster/shared", "action": "manage"},
                ]
            }
        )

    app = web.Application()
    app.router.add_get("/api/v1/users/alice", authenticate)
    app.router.add_get("/apis/admin/v1/users/alice/permissions", list_grants)
    async with (
        TestServer(app) as upstream,
        await storage_client(upstream, tmp_path, use_admin=True) as client,
    ):
        prefix = "/api/v1/storage/shared"
        async with client.get(
            prefix, params={"op": "LISTSTATUS"}, headers=USER_HEADERS
        ) as response:
            assert response.status == 200
            statuses = (await response.json())["FileStatuses"]["FileStatus"]
            assert {item["path"]: item["permission"] for item in statuses} == {
                "subfolder": "read",
                "write #?.txt": "write",
            }
        async with client.get(
            prefix,
            params={"op": "LISTSTATUS"},
            headers={**USER_HEADERS, "Accept": "application/x-ndjson"},
        ) as response:
            assert response.status == 200
            lines = (await response.text()).splitlines()
            assert {json.loads(line)["FileStatus"]["path"] for line in lines} == {
                "subfolder",
                "write #?.txt",
            }
        async with client.get(
            f"{prefix}/subfolder/data",
            params={"op": "GETFILESTATUS"},
            headers=USER_HEADERS,
        ) as response:
            assert response.status == 200
            assert (await response.json())["FileStatus"]["permission"] == "write"
        async with client.get(
            f"{prefix}/subfolder/other",
            params={"op": "GETFILESTATUS"},
            headers=USER_HEADERS,
        ) as response:
            assert response.status == 200
            assert (await response.json())["FileStatus"]["permission"] == "read"
        async with client.get(
            f"{prefix}/hidden", params={"op": "GETFILESTATUS"}, headers=USER_HEADERS
        ) as response:
            assert response.status == 404


async def test_admin_listing_failure_is_not_an_empty_listing(tmp_path: Path) -> None:
    async def broken_listing(request: web.Request) -> web.Response:
        return web.json_response({"permissions": None})

    app = web.Application()
    app.router.add_get("/api/v1/users/alice", authenticate)
    app.router.add_get("/apis/admin/v1/users/alice/permissions", broken_listing)
    async with (
        TestServer(app) as upstream,
        await storage_client(upstream, tmp_path, use_admin=True) as client,
    ):
        async with client.get(
            "/api/v1/storage/", params={"op": "LISTSTATUS"}, headers=USER_HEADERS
        ) as response:
            assert response.status == 502
