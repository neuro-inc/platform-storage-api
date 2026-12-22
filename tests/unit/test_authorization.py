import base64
import json
import struct
from collections.abc import AsyncIterator
from dataclasses import replace
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import cbor2
import pytest
from aiohttp import WSMessage, WSMsgType, web
from aiohttp.test_utils import make_mocked_request
from aioresponses import CallbackResult, aioresponses
from yarl import URL

from platform_storage_api import metrics
from platform_storage_api.admission_controller import app as admission
from platform_storage_api.admission_controller.api import (
    ANNOTATION_APOLO_INJECT_STORAGE,
    LABEL_APOLO_ORG_NAME,
    LABEL_APOLO_PROJECT_NAME,
)
from platform_storage_api.admission_controller.volume_resolver import KubeVolumeResolver
from platform_storage_api.api import create_app
from platform_storage_api.config import Config, MetricsConfig
from platform_storage_api.storage import Storage
from tests.unit.test_permission_backend import USER_HEADERS

BASE = "/api/v1/storage"
ROOT = "storage://test-cluster"
OWN = "/org/a"
FOREIGN = ["/org/b", "/other/a"]
WRITES = [
    ("PUT", "CREATE"),
    ("PUT", "MKDIRS"),
    ("PATCH", "WRITE"),
    ("POST", "RENAME"),
    ("DELETE", "DELETE"),
    ("GET", "WEBSOCKET_WRITE"),
]
READS = [
    ("HEAD", ""),
    ("GET", "OPEN"),
    ("GET", "LISTSTATUS"),
    ("GET", "GETFILESTATUS"),
    ("GET", "GETDISKUSAGE"),
    ("GET", "WEBSOCKET"),
    ("GET", "WEBSOCKET_READ"),
]


@pytest.fixture
def config(local_tmp_dir_path: Path) -> Config:
    return Config.from_environ(
        {
            "NP_STORAGE_LOCAL_BASE_PATH": str(local_tmp_dir_path),
            "NP_PLATFORM_AUTH_URL": "https://auth.example",
            "NP_PLATFORM_ADMIN_URL": "-",
            "NP_PLATFORM_TOKEN": "test-service-token",
            "NP_PLATFORM_CLUSTER_NAME": "test-cluster",
            "NP_PERMISSION_EXPIRATION_INTERVAL": "0",
            "NP_STORAGE_ADMISSION_CONTROLLER_CERT_SECRET_NAME": "test-cert",
            "S3_REGION": "us-east-1",
            "S3_ENDPOINT_URL": "http://s3.example",
            "S3_BUCKET_NAME": "test-bucket",
        }
    )


@pytest.fixture(params=["auth", "admin"])
async def app(
    request: pytest.FixtureRequest,
    config: Config,
    local_tmp_dir_path: Path,
    aiohttp_mock: aioresponses,
) -> AsyncIterator[web.Application]:
    for project in [OWN, *FOREIGN]:
        directory = local_tmp_dir_path / project.lstrip("/")
        directory.mkdir(parents=True)
        (directory / "file").write_bytes(b"original")
    aiohttp_mock.get(
        "https://auth.example/api/v1/users/alice",
        payload={"name": "alice"},
        repeat=True,
    )
    if request.param == "admin":
        config = replace(
            config,
            platform=replace(
                config.platform,
                admin_url=URL("https://admin.example/apis/admin/v1"),
                use_admin_permissions=True,
            ),
        )
    application = await create_app(config)
    application.on_startup.freeze()
    await application.startup()
    application.freeze()
    try:
        yield application
    finally:
        await application.cleanup()


def grant(
    mock: aioresponses, target: str, uri: str = ROOT + OWN, action: str = "write"
) -> list[dict[str, str]]:
    checks: list[dict[str, str]] = []
    user = "https://auth.example/api/v1/users/alice/permissions"

    def check(url: URL, **kwargs: Any) -> CallbackResult:
        permissions = kwargs["json"]
        checks.extend(permissions)
        missing = [
            p
            for p in permissions
            if not (
                (p["uri"] == uri or p["uri"].startswith(uri + "/"))
                and (action == "write" or p["action"] == action)
            )
        ]
        return CallbackResult(
            status=403 if missing else 200,
            payload={"missing": missing},
            headers={"X-Apolo-Permissions-Evaluated": "true"},
        )

    admin = "https://admin.example/apis/admin/v1/users/alice/permissions"
    mock.post(admin + "/check", callback=check, repeat=True)
    mock.get(
        admin, payload={"permissions": [{"uri": uri, "action": action}] if uri else []}
    )
    mock.post(user + "/check", callback=check, repeat=True)
    resource = ROOT + target
    allowed = resource == uri or resource.startswith(uri + "/")
    children = {}
    if uri.startswith(resource + "/"):
        children[uri.removeprefix(resource + "/")] = {"action": action, "children": {}}
    mock.get(
        URL(user + "/tree").with_query(uri=resource),
        payload={
            "path": target,
            "action": action if allowed else "list" if children else "deny",
            "children": children,
        },
    )
    return checks


async def dispatch(
    app: web.Application, method: str, path: str, headers: dict[str, str]
) -> web.StreamResponse:
    payload = AsyncMock()
    payload.read.side_effect = [b"x", b""]
    request = make_mocked_request(method, path, headers=headers, payload=payload)
    try:
        return await app._handle(request)
    except web.HTTPException as exc:
        return exc


@pytest.mark.parametrize(
    ("method", "op", "accept"),
    [
        *((method, op, "application/json") for method, op in READS + WRITES),
        ("GET", "LISTSTATUS", "application/x-ndjson"),
        ("DELETE", "DELETE", "application/x-ndjson"),
    ],
)
@pytest.mark.parametrize(
    ("project", "uri"),
    [
        (OWN, None),
        (OWN, ""),
        (FOREIGN[0], ROOT + OWN),
        (FOREIGN[1], ROOT + OWN),
        (OWN, "storage://other-cluster/org/a"),
    ],
)
async def test_denied(
    app: web.Application,
    aiohttp_mock: aioresponses,
    local_tmp_dir_path: Path,
    method: str,
    op: str,
    accept: str,
    project: str,
    uri: str | None,
) -> None:
    target = project + (
        ""
        if op in {"LISTSTATUS", "GETDISKUSAGE"}
        else "/new"
        if op == "MKDIRS"
        else "/file"
    )
    checks = grant(aiohttp_mock, target, uri or "")
    query = f"?op={op}" if op else ""
    if op == "RENAME":
        query += "&destination=/org/a/moved"
    headers = dict(USER_HEADERS) if uri is not None else {}
    headers["Accept"] = accept
    if method == "PATCH":
        headers.update(
            {"Content-Type": "application/octet-stream", "Content-Range": "bytes 0-0/*"}
        )
    response = await dispatch(app, method, BASE + target + query, headers)
    assert response.status == (401 if uri is None else 404)
    if uri is not None and op not in {"WEBSOCKET", "LISTSTATUS", "GETFILESTATUS"}:
        action = "write" if (method, op) in WRITES else "read"
        assert checks == [{"uri": ROOT + target, "action": action}]
    directory = local_tmp_dir_path / project.lstrip("/")
    assert (directory / "file").read_bytes() == b"original"
    assert not (directory / "new").exists()
    assert not (local_tmp_dir_path / "org/a/moved").exists()


@pytest.mark.parametrize(("method", "op"), WRITES)
async def test_read_only(
    app: web.Application,
    aiohttp_mock: aioresponses,
    local_tmp_dir_path: Path,
    method: str,
    op: str,
) -> None:
    target = OWN + ("/new" if op == "MKDIRS" else "/file")
    grant(aiohttp_mock, target, action="read")
    headers = dict(USER_HEADERS)
    if method == "PATCH":
        headers.update(
            {"Content-Type": "application/octet-stream", "Content-Range": "bytes 0-0/*"}
        )
    query = f"?op={op}" + ("&destination=/org/a/moved" if op == "RENAME" else "")
    response = await dispatch(app, method, BASE + target + query, headers)
    assert response.status == 404
    assert (local_tmp_dir_path / "org/a/file").read_bytes() == b"original"
    assert not (local_tmp_dir_path / "org/a/new").exists()


@pytest.mark.parametrize(
    "destination", ["/org/b/file", "/other/a/file", "../b/file", "..%2Fb%2Ffile"]
)
async def test_rename_destination(
    app: web.Application,
    aiohttp_mock: aioresponses,
    local_tmp_dir_path: Path,
    destination: str,
) -> None:
    checks = grant(aiohttp_mock, OWN + "/file")
    response = await dispatch(
        app, "POST", BASE + OWN + "/file?destination=" + destination, USER_HEADERS
    )
    assert response.status == 404
    expected = "/other/a/file" if destination.startswith("/other") else "/org/b/file"
    assert checks == [
        {"uri": ROOT + path, "action": "write"} for path in (OWN + "/file", expected)
    ]
    assert (local_tmp_dir_path / "org/a/file").read_bytes() == b"original"


async def test_write_target(
    app: web.Application, aiohttp_mock: aioresponses, local_tmp_dir_path: Path
) -> None:
    checks = grant(aiohttp_mock, OWN + "/file", ROOT + OWN + "/file")
    response = await dispatch(
        app, "PUT", BASE + OWN + "//./file?path=/org/b/file", USER_HEADERS
    )
    assert response.status == 201
    assert checks == [{"uri": ROOT + OWN + "/file", "action": "write"}]
    assert (local_tmp_dir_path / "org/a/file").read_bytes() == b"x"
    assert (local_tmp_dir_path / "org/b/file").read_bytes() == b"original"


async def test_dot_segment_resolves_before_check(
    app: web.Application, aiohttp_mock: aioresponses, local_tmp_dir_path: Path
) -> None:
    checks = grant(aiohttp_mock, OWN + "/file")
    response = await dispatch(app, "PUT", BASE + OWN + "/x/%2E%2E%2Ffile", USER_HEADERS)
    assert response.status == 201
    assert checks == [{"uri": ROOT + OWN + "/file", "action": "write"}]
    assert (local_tmp_dir_path / "org/a/file").read_bytes() == b"x"
    assert not (local_tmp_dir_path / "org/a/x").exists()


LINK_STATUS = {"GET": 404, "PUT": 400, "DELETE": 400}


@pytest.mark.parametrize(
    ("path", "checked"),
    [
        ("/org/a/../b/file", "/org/b/file"),
        ("/org/a/%2E%2E%2Fb/file", "/org/b/file"),
        ("/org//b/file", "/org/b/file"),
        ("/org/./b/file", "/org/b/file"),
        ("//other/a/file", "/other/a/file"),
        ("/org/a/link/file", "/org/a/link/file"),
    ],
)
@pytest.mark.parametrize("method", ["GET", "PUT", "DELETE"])
async def test_path_scope(
    method: str,
    app: web.Application,
    aiohttp_mock: aioresponses,
    local_tmp_dir_path: Path,
    path: str,
    checked: str,
) -> None:
    (local_tmp_dir_path / "org/a/link").symlink_to(local_tmp_dir_path / "org/b")
    checks = grant(aiohttp_mock, checked)
    response = await dispatch(app, method, BASE + path, USER_HEADERS)
    link = checked.startswith(OWN + "/")
    assert response.status == (LINK_STATUS[method] if link else 404)
    action = "read" if method == "GET" else "write"
    assert checks == [{"uri": ROOT + checked, "action": action}]
    for project in FOREIGN:
        assert (
            local_tmp_dir_path / project.lstrip("/") / "file"
        ).read_bytes() == b"original"


@pytest.mark.parametrize("accept", ["application/json", "application/x-ndjson"])
async def test_listing(
    app: web.Application, aiohttp_mock: aioresponses, accept: str
) -> None:
    grant(aiohttp_mock, "/org")
    writer = MagicMock()
    writer.write = AsyncMock()
    writer.write_headers = AsyncMock()
    writer.write_eof = AsyncMock()
    request = make_mocked_request(
        "GET",
        BASE + "/org?op=LISTSTATUS",
        headers={**USER_HEADERS, "Accept": accept},
        writer=writer,
    )
    response = await app._handle(request)
    assert response.status == 200
    if accept == "application/json":
        assert isinstance(response, web.Response)
        statuses = json.loads(response.text or "")["FileStatuses"]["FileStatus"]
    else:
        statuses = [
            json.loads(call.args[0])["FileStatus"]
            for call in writer.write.await_args_list
        ]
    assert [item["path"] for item in statuses] == ["a"]


async def test_list_only_socket(
    app: web.Application, aiohttp_mock: aioresponses
) -> None:
    grant(aiohttp_mock, "/org")
    response = await dispatch(app, "GET", BASE + "/org?op=WEBSOCKET", USER_HEADERS)
    assert response.status == 403


@pytest.mark.parametrize(
    ("mode", "action", "op", "path", "error"),
    [
        *(
            (
                mode,
                "read",
                op,
                "new" if op == "MKDIRS" else "file",
                "Requires writing permission",
            )
            for mode in ("WEBSOCKET", "WEBSOCKET_READ")
            for op in ("WRITE", "CREATE", "MKDIRS")
        ),
        *(
            (mode, "write", op, path, error)
            for mode in ("WEBSOCKET", "WEBSOCKET_WRITE")
            for op in ("READ", "STAT", "LIST", "WRITE", "CREATE", "MKDIRS")
            for path, error in (
                ("../b", "path should not contain '..' components"),
                ("/other/a", "path should be relative"),
                ("./", "path should not contain '.' components"),
                (
                    "link",
                    "File exists"
                    if op in ("READ", "WRITE", "CREATE")
                    else "No such file or directory",
                ),
            )
        ),
    ],
)
async def test_socket_scope(
    app: web.Application,
    aiohttp_mock: aioresponses,
    local_tmp_dir_path: Path,
    mode: str,
    action: str,
    op: str,
    path: str,
    error: str,
) -> None:
    grant(aiohttp_mock, OWN, action=action)
    (local_tmp_dir_path / "org/a/link").symlink_to(local_tmp_dir_path / "org/b")
    if action == "write" and op != "LIST":
        path = path.rstrip("/") + ("/new" if op == "MKDIRS" else "/file")
    header = cbor2.dumps({"op": op, "id": 1, "path": path, "size": 1, "offset": 0})
    frame = struct.pack("!I", len(header) + 4) + header + b"x"
    ws = MagicMock(spec=web.WebSocketResponse)
    ws.__aiter__.return_value = [WSMessage(WSMsgType.BINARY, frame, "")]
    with patch.object(web, "WebSocketResponse", return_value=ws):
        await dispatch(app, "GET", BASE + OWN + "?op=" + mode, USER_HEADERS)
    ws.send_bytes.assert_awaited_once()
    data = ws.send_bytes.await_args.args[0]
    reply = cbor2.loads(data[4:])
    assert (reply["op"], reply["rop"], reply["rid"]) == ("ERROR", op, 1)
    assert reply["error"].startswith(error)
    for project in [OWN, *FOREIGN]:
        directory = local_tmp_dir_path / project.lstrip("/")
        assert (directory / "file").read_bytes() == b"original"
        assert not (directory / "new").exists()


@pytest.mark.parametrize("path", ["/ping", "/api/v1/ping"])
async def test_public_ping(app: web.Application, path: str) -> None:
    assert (await dispatch(app, "GET", path, {})).status == 200


@pytest.fixture
async def webhook(
    config: Config, local_mount_path: str, volume_resolver_with_nfs: KubeVolumeResolver
) -> AsyncIterator[web.Application]:
    config = replace(
        config,
        kube=MagicMock(),
        storage=replace(config.storage, fs_local_base_path=Path(local_mount_path)),
    )
    app = await admission.create_app(config)
    with (
        patch.object(admission, "KubeClient"),
        patch.object(
            admission, "KubeVolumeResolver", return_value=volume_resolver_with_nfs
        ),
    ):
        app.on_startup.freeze()
        await app.startup()
        app.freeze()
        try:
            yield app
        finally:
            await app.cleanup()


async def test_admission_ping(webhook: web.Application) -> None:
    assert (await dispatch(webhook, "GET", "/ping", {})).status == 200


async def mutate(
    webhook: web.Application, uri: str, headers: dict[str, str]
) -> web.Response:
    mounts = [{"storage_uri": uri, "mount_path": "/data", "mount_mode": "r"}]
    pod = {
        "kind": "Pod",
        "metadata": {
            "labels": {LABEL_APOLO_ORG_NAME: "org", LABEL_APOLO_PROJECT_NAME: "a"},
            "annotations": {ANNOTATION_APOLO_INJECT_STORAGE: json.dumps(mounts)},
        },
        "spec": {"containers": [{"name": "main"}]},
    }
    request = make_mocked_request(
        "POST", "/admission-controller/mutate", headers=headers
    )
    with patch.object(
        web.Request, "json", return_value={"request": {"uid": "123", "object": pod}}
    ):
        try:
            response = await webhook._handle(request)
        except web.HTTPException as exc:
            return exc
    assert isinstance(response, web.Response)
    return response


@pytest.mark.parametrize(
    "uri",
    [
        ROOT + "/org/b/new",
        ROOT + "/other/a/new",
        ROOT + "/org/a/../b/new",
        ROOT + "/org/a/link/new",
    ],
)
async def test_mount_scope(
    webhook: web.Application, local_mount_path: str, uri: str
) -> None:
    base = Path(local_mount_path)
    (base / "org/a").mkdir(parents=True)
    (base / "org/b").mkdir()
    (base / "org/a/link").symlink_to(base / "org/b")
    response = await mutate(webhook, uri, USER_HEADERS)
    review = json.loads(response.text or "")["response"]
    assert review["allowed"] is False
    assert review["status"]["code"] == 403
    assert "patch" not in review
    assert not list(base.rglob("new"))


async def test_mount_target_checked_after_mkdir(
    webhook: web.Application, local_mount_path: str
) -> None:
    base = Path(local_mount_path)
    (base / "org/a").mkdir(parents=True)
    (base / "org/b").mkdir()

    async def swap(path: str) -> None:
        (base / "org/a/new").symlink_to(base / "org/b")

    with patch.object(Storage, "mkdir", AsyncMock(side_effect=swap)):
        response = await mutate(webhook, ROOT + "/org/a/new", USER_HEADERS)
    review = json.loads(response.text or "")["response"]
    assert review["allowed"] is False
    assert review["status"]["code"] == 403
    assert "patch" not in review


async def test_read_only_mount(webhook: web.Application) -> None:
    response = await mutate(webhook, ROOT + "/org/a//./data", USER_HEADERS)
    review = json.loads(response.text or "")["response"]
    assert review["allowed"]
    changes = json.loads(base64.b64decode(review["patch"]))
    mount = next(
        item["value"] for item in changes if item["path"].endswith("/volumeMounts/-")
    )
    assert mount["readOnly"] is True
    assert mount["subPath"] == "data"


async def test_metrics_ping(config: Config) -> None:
    send = AsyncMock()
    with (
        patch.object(metrics, "create_s3_client"),
        metrics.create_app(MetricsConfig(s3=config.s3)) as app,
    ):
        await app(
            {
                "type": "http",
                "method": "GET",
                "path": "/ping",
                "query_string": b"",
                "headers": [],
            },
            AsyncMock(),
            send,
        )
    start, body = [call.args[0] for call in send.await_args_list]
    assert start["status"] == 200
    assert body["body"] == b"Pong"
