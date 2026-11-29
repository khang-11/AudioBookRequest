"""Transmission RPC client.

Only what is needed to answer "is this torrent still downloading, and how far
along": a torrent-get for a known info hash. Session handling follows the RPC
spec (409 + X-Transmission-Session-Id handshake).
"""

from typing import Literal, cast

from aiohttp import BasicAuth, ClientSession
from pydantic import BaseModel

from app.internal.env_settings import Settings
from app.util.log import logger

DownloadState = Literal["queued", "downloading", "complete", "error"]

# https://github.com/transmission/transmission/blob/main/docs/rpc-spec.md
_STATUS_STOPPED = 0
_STATUS_CHECK_WAIT = 1
_STATUS_CHECK = 2
_STATUS_DOWNLOAD_WAIT = 3
_STATUS_DOWNLOAD = 4
_STATUS_SEED_WAIT = 5
_STATUS_SEED = 6

_FIELDS = [
    "hashString",
    "name",
    "percentDone",
    "status",
    "rateDownload",
    "eta",
    "errorString",
    "isFinished",
]


class TorrentStatus(BaseModel):
    hash: str
    name: str
    progress: float
    state: DownloadState
    rate_download: int
    eta_seconds: int
    error: str | None = None


def _map_state(
    status: int, percent: float, is_finished: bool, error: str
) -> DownloadState:
    if error:
        return "error"

    if is_finished or percent >= 1.0:
        return "complete"

    if status in (_STATUS_DOWNLOAD, _STATUS_CHECK):
        return "downloading"

    if status in (_STATUS_SEED, _STATUS_SEED_WAIT):
        return "complete"

    return "queued"


def _as_float(data: dict[str, object], key: str, default: float = 0.0) -> float:
    value = data.get(key)
    return float(value) if isinstance(value, int | float) else default


def _as_int(data: dict[str, object], key: str, default: int = 0) -> int:
    value = data.get(key)
    return int(value) if isinstance(value, int | float) else default


def _as_str(data: dict[str, object], key: str, default: str = "") -> str:
    value = data.get(key)
    return value if isinstance(value, str) else default


def _as_bool(data: dict[str, object], key: str) -> bool:
    return data.get(key) is True


class TransmissionClient:
    url: str
    auth: BasicAuth | None
    session_id: str | None

    def __init__(self, url: str, username: str = "", password: str = ""):
        self.url = url.rstrip("/")

        if not self.url.endswith("/rpc"):
            self.url = f"{self.url}/transmission/rpc"

        self.auth = BasicAuth(username, password) if username else None
        self.session_id = None

    @classmethod
    def from_settings(cls) -> TransmissionClient | None:
        settings = Settings().download_client

        if not settings.is_enabled:
            return None

        return cls(settings.url, settings.username, settings.password)

    async def _rpc(
        self, client_session: ClientSession, body: dict[str, object]
    ) -> dict[str, object] | None:
        headers: dict[str, str] = {}

        if self.session_id:
            headers["X-Transmission-Session-Id"] = self.session_id

        for _ in range(2):
            try:
                async with client_session.post(
                    self.url, json=body, headers=headers, auth=self.auth
                ) as response:
                    if response.status == 409:
                        session_id = response.headers.get(
                            "X-Transmission-Session-Id", ""
                        )
                        if not session_id:
                            logger.error(
                                "Transmission did not return a session id",
                            )
                            return None
                        self.session_id = session_id
                        headers["X-Transmission-Session-Id"] = session_id
                        continue

                    if not response.ok:
                        logger.error(
                            "Transmission RPC failed",
                            status=response.status,
                            body=(await response.text())[:200],
                        )
                        return None

                    parsed = cast(object, await response.json(content_type=None))

                    if not isinstance(parsed, dict):
                        logger.error("Transmission RPC returned a non-object")
                        return None

                    payload = cast(dict[str, object], parsed)

                    if payload.get("result") != "success":
                        logger.error(
                            "Transmission RPC returned an error",
                            result=str(payload.get("result")),
                        )
                        return None

                    arguments = payload.get("arguments")
                    return (
                        cast(dict[str, object], arguments)
                        if isinstance(arguments, dict)
                        else {}
                    )
            except Exception as e:
                logger.error("Transmission RPC request failed", error=str(e))
                return None

        return None

    async def get_torrent(
        self, client_session: ClientSession, info_hash: str
    ) -> TorrentStatus | None:
        arguments = await self._rpc(
            client_session,
            {
                "method": "torrent-get",
                "arguments": {"ids": [info_hash], "fields": _FIELDS},
            },
        )

        if not arguments:
            return None

        raw_torrents = arguments.get("torrents")

        if not isinstance(raw_torrents, list) or not raw_torrents:
            return None

        first = cast(list[object], raw_torrents)[0]

        if not isinstance(first, dict):
            return None

        torrent = cast(dict[str, object], first)
        percent = _as_float(torrent, "percentDone")
        error = _as_str(torrent, "errorString")

        return TorrentStatus(
            hash=_as_str(torrent, "hashString", info_hash),
            name=_as_str(torrent, "name"),
            progress=max(0.0, min(1.0, percent)),
            state=_map_state(
                _as_int(torrent, "status"),
                percent,
                _as_bool(torrent, "isFinished"),
                error,
            ),
            rate_download=_as_int(torrent, "rateDownload"),
            eta_seconds=_as_int(torrent, "eta", -1),
            error=error or None,
        )
