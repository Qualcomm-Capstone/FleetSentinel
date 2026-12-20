import asyncio
from urllib.parse import urlsplit


def signaling_origin(url):
    uri = urlsplit(url)
    if (
        uri.scheme not in ("http", "https")
        or not uri.hostname
        or uri.username
        or uri.query
        or uri.fragment
        or (uri.scheme == "http" and uri.hostname not in ("127.0.0.1", "localhost", "::1"))
    ):
        raise ValueError("remote signaling requires HTTPS")
    return url.rstrip("/")


async def fetch_offer(http, url, peer):
    # MQTT 명령이 SDP 등록보다 먼저 도착할 수 있어 아직 없는 제안만 잠시 재시도한다.
    for _ in range(20):
        async with http.get(
            url + "/offers", headers={"Authorization": "Bearer " + peer}, allow_redirects=False
        ) as response:
            if response.status == 200:
                return await response.json()
            if response.status != 404:
                break
        await asyncio.sleep(0.1)
    raise ConnectionError("peer offer unavailable")
