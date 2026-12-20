"""Operator-side ICE credentials and SDP exchange."""

import base64
import hmac
import secrets
import time
from aiohttp import ClientSession, ClientTimeout


from fleetsentinel_ingest.live.signaling import signaling_origin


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
            servers.append(
                dict(urls=self.turn, username=username, credential=base64.b64encode(password).decode())
            )
        return servers

    async def exchange(self, peer, sdp):
        async with ClientSession(timeout=ClientTimeout(total=17)) as client:
            async with client.post(
                self.url + "/offers",
                allow_redirects=False,
                headers={"Authorization": "Bearer " + self.secret, "X-Exchange": peer},
                json={"sdp": sdp, "ice_servers": self.ice_servers()},
            ) as response:
                if response.status != 200:
                    raise ConnectionError("SDP exchange failed")
                return await response.text()
