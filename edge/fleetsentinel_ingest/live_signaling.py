"""Short-lived ICE credentials and one-shot, non-trickle WebRTC negotiations."""
import asyncio
import base64
import hmac
import secrets
import time
from urllib.parse import urlsplit

from aiohttp import ClientSession, ClientTimeout


def signaling_origin(url):
    uri = urlsplit(url)
    if (uri.scheme not in ("http", "https") or not uri.hostname or uri.username or uri.query or uri.fragment
            or (uri.scheme == "http" and uri.hostname not in ("127.0.0.1", "localhost", "::1"))):
        raise ValueError("remote signaling requires HTTPS")
    return url.rstrip("/")


class Signaling:
    def __init__(self, url, secret, *, stun=None, turn=None, turn_secret=None):
        self.url = signaling_origin(url)
        if not secret or len(secret) < 32:
            raise ValueError("SIGNALING_SECRET must contain at least 32 characters")
        if turn and (not turn_secret or not turn.startswith(("turn:", "turns:"))):
            raise ValueError("a TURN URL requires TURN_SHARED_SECRET")
        self.secret = secret
        self.stun, self.turn, self.turn_secret = stun, turn, turn_secret

    def ice_servers(self):
        servers = [{"urls": self.stun}] if self.stun else []
        if self.turn:
            username = f"{int(time.time()) + 900}:{secrets.token_hex(8)}"
            password = hmac.digest(self.turn_secret.encode(), username.encode(), "sha1")
            servers.append(dict(urls=self.turn, username=username, credential=base64.b64encode(password).decode()))
        return servers

    async def exchange(self, peer, sdp):
        async with ClientSession(timeout=ClientTimeout(total=17)) as client:
            async with client.post(self.url + "/offers", allow_redirects=False,
                    headers={"Authorization": "Bearer " + self.secret, "X-Exchange": peer},
                    json={"sdp": sdp, "ice_servers": self.ice_servers()}) as response:
                if response.status != 200:
                    raise ConnectionError("SDP exchange failed")
                return await response.text()


async def fetch_offer(http, url, peer):
    # MQTT and the HTTP offer registration race. Only retry a missing offer
    # briefly. A reconnect gets a different capability and a fresh ICE session.
    for _ in range(20):
        async with http.get(url + "/offers", headers={"Authorization": "Bearer " + peer},
                            allow_redirects=False) as response:
            if response.status == 200:
                return await response.json()
            if response.status != 404:
                break
        await asyncio.sleep(.1)
    raise ConnectionError("peer offer unavailable")
