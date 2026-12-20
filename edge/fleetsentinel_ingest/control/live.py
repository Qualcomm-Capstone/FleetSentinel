"""Loopback HTTP console control -> existing durable MQTT command dispatcher.

Video bytes bypass this service. Remote deployments must put authenticated TLS
operator routing in front; the CLI deliberately does not offer a public bind.
"""
import asyncio
import json
import secrets
import time
from urllib.parse import urlsplit

from aiohttp import ClientError, ClientSession, ClientTimeout, web

from fleetsentinel_ingest.control.commands import CommandStore
from fleetsentinel_ingest.live.signals import LiveSignals
from fleetsentinel_ingest.live.sessions import LiveSessions
from fleetsentinel_ingest.mqtt_contract import Batch, canonical

LIVE_TOPICS = ("fleet/v1/+/reported", "fleet/v1/+/up/status", "fleet/v1/+/up/event",
               "fleet/v1/+/live/congestion")
ROUTE_CHECK = object()


class LiveControl:
    def __init__(self, path, connection, media_url, *, media_api_url=None, signaling=None,
                 uplink_bps=6_000_000, stream_bps=2_000_000):
        self.signaling = signaling
        self.sessions = LiveSessions(path, direct=signaling is not None, uplink_bps=uplink_bps, stream_bps=stream_bps)
        self.commands = CommandStore(path)
        self.commands.db.execute("CREATE TABLE IF NOT EXISTS completed_exports (request_id TEXT PRIMARY KEY, result BLOB NOT NULL)")
        self.connection = connection
        self.media_url = media_url.rstrip("/")
        self.media_api_url = media_api_url
        self.media_clients = {}
        self.reports = {}
        self.signals = LiveSignals()
        self.signal_listeners = {}
        self.sent_active = {}
        self.latest_sync = {}
        for vehicle, desired in self.commands.db.execute("SELECT vehicle,desired FROM commands WHERE json_extract(desired,'$.type')='live_sync' ORDER BY json_extract(desired,'$.version')"):
            self.sent_active[vehicle] = bool(json.loads(desired)["channels"])
        self.task = None

    def sync(self, vehicle):
        command = self.sessions.command(vehicle)
        self.commands.submit(command, self.sessions.clock())
        self.latest_sync[vehicle] = (command["command_id"], self.sessions.clock())
        self.sent_active[vehicle] = bool(command["channels"])
        self.dispatch()
        if any(c.get("media") and c.get("peers") for c in command["channels"]):
            for queue in self.signal_listeners.get(vehicle, ()):
                if not queue.full():
                    queue.put_nowait(ROUTE_CHECK)

    def dispatch(self):
        for command in self.commands.pending(self.sessions.clock()):
            try:
                self.connection.publish(f"fleet/v1/{command['vehicle_id']}/command", canonical(command))
            except ConnectionError:
                break

    def receive(self, topic, payload):
        if topic.endswith("/live/congestion"):
            parts = topic.split("/")
            if len(parts) != 5 or parts[:2] != ["fleet", "v1"]:
                return
            vehicle = parts[2]
            latest, sent = self.latest_sync.get(vehicle, (None, 0))
            # The current command bounds freshness without relying on vehicle clock sync.
            if not latest or not 0 <= self.sessions.clock() - sent <= 5000:
                return
            try:
                alert = json.loads(payload)
            except ValueError:
                return
            if (isinstance(alert, dict) and alert.get("command_id") == latest
                    and isinstance(alert.get("stream"), str)
                    and self.sessions.relieve_congestion(vehicle, alert.get("congested_peers"),
                                                        stream=alert["stream"])):
                self.sync(vehicle)
            return
        if topic.endswith(("/up/status", "/up/event")):
            try:
                batch = Batch.parse(payload, topic)
                changes = self.signals.observe(batch)
                if changes:
                    for queue in self.signal_listeners.get(batch.vehicle_id, ()):
                        if queue.full():
                            # A slow reader recovers from the bounded history.
                            while not queue.empty():
                                queue.get_nowait()
                            queue.put_nowait(None)
                        else:
                            queue.put_nowait(changes)
            except (KeyError, TypeError, ValueError):
                pass  # Reject malformed telemetry without interrupting operator commands.
            return
        result = json.loads(payload)
        if not self.commands.report(topic, result):
            return
        if isinstance(result.get("live"), dict) and result["status"] == "applied":
            vehicle, live = result["vehicle_id"], result["live"]
            latest, sent = self.latest_sync.get(vehicle, (None, 0))
            if latest == result["command_id"] and 0 <= self.sessions.clock() - sent <= 5000:
                self.reports[vehicle] = result
                if not live.get("source_ended") and self.sessions.relieve_congestion(vehicle, live.get("congested_peers")):
                    self.sync(vehicle)
        exported = result.get("export")
        if result.get("status") == "applied" and isinstance(exported, dict) and exported.get("state") == "COMPLETED":
            command = json.loads(self.commands.db.execute("SELECT desired FROM commands WHERE id=?",
                (result["command_id"],)).fetchone()[0])
            expected = command.get("request_id") if command["type"] == "raw_export_status" else command["command_id"]
            if exported.get("request_id") == expected:
                with self.commands.db:
                    self.commands.db.execute("INSERT OR REPLACE INTO completed_exports VALUES (?,?)", (expected, canonical(exported)))

    def view(self, sid):
        value = self.sessions.get(sid)
        value["cameras"] = self.sessions.cameras
        if value.get("route") == "peer":
            value["ice_servers"] = self.signaling.ice_servers()
            value["shared_camera"] = any(
                c["stream"] == value["stream"] and c["viewers"] >= 2
                for c in self.sessions.desired(value["vehicle"]))
        elif value.get("stream"):
            value["whep_url"] = self.media_url + "/" + value["stream"] + "/whep"
        value["edge"] = self.reports.get(value["vehicle"], {}).get("live")
        return value

    async def offer(self, request):
        if not self.signaling:
            raise web.HTTPNotFound()
        sid = request.match_info["sid"]
        body = await request.json()
        sdp = body["sdp"]
        if not isinstance(sdp, str) or len(sdp) > 32768 or not sdp.startswith("v=0"):
            raise web.HTTPBadRequest()
        peer = self.sessions.negotiate(sid, body["stream"])
        self.sync(self.sessions.get(sid)["vehicle"])
        try:
            answer = await self.signaling.exchange(peer, sdp)
        except (ClientError, OSError, asyncio.TimeoutError):
            raise web.HTTPServiceUnavailable() from None
        if not self.sessions.owns_exchange(sid, peer):
            raise web.HTTPConflict()
        return web.Response(text=answer, content_type="application/sdp")

    async def start_view(self, request):
        body = await request.json()
        value = self.sessions.start(body["vehicle"], body.get("camera", "CAM_FRONT"))
        self.sync(value["vehicle"])
        return web.json_response(self.view(value["id"]), status=201)

    async def get_view(self, request):
        return web.json_response(self.view(request.match_info["sid"]))

    async def view_signals(self, request):
        viewer = self.sessions.get(request.match_info["sid"])
        if viewer["ended"]:
            raise web.HTTPGone()
        return web.json_response(self.signals.snapshot(viewer["vehicle"]))

    async def stream_signals(self, request):
        sid = request.match_info["sid"]
        viewer = self.sessions.get(sid)
        if viewer["ended"]:
            raise web.HTTPGone()
        vehicle = viewer["vehicle"]
        response = web.StreamResponse(headers={"Content-Type": "text/event-stream",
                                              "Cache-Control": "no-store", "X-Accel-Buffering": "no"})
        await response.prepare(request)
        queue = asyncio.Queue(maxsize=16)
        listeners = self.signal_listeners.setdefault(vehicle, set())
        listeners.add(queue)
        update = None
        notified = None
        try:
            while not (viewer := self.sessions.get(sid))["ended"]:
                if viewer["route"] == "mediamtx" and notified != viewer["stream"]:
                    notified = viewer["stream"]
                    route = dict(stream=notified, whep_url=self.media_url + "/" + notified + "/whep")
                    await response.write(b"event: route_changed\ndata: " + canonical(route) + b"\n\n")
                if update is None:
                    event, update = "snapshot", self.signals.snapshot(vehicle)
                else:
                    event = "samples"
                if update is not ROUTE_CHECK:
                    await response.write(b"event: " + event.encode() + b"\ndata: " + canonical(update) + b"\n\n")
                try:
                    update = await asyncio.wait_for(queue.get(), timeout=5)
                except asyncio.TimeoutError:
                    # Also detects disconnected browsers while the vehicle is silent.
                    update = {}
        except ConnectionResetError:
            pass
        finally:
            listeners.remove(queue)
            if not listeners:
                del self.signal_listeners[vehicle]
        return response

    async def change_view(self, request):
        body = await request.json()
        if type(body.get("renew", False)) is not bool:
            raise ValueError("renew must be a boolean")
        if type(body.get("frame_received", False)) is not bool:
            raise ValueError("frame_received must be a boolean")
        sid = request.match_info["sid"]
        before = self.sessions.get(sid)
        if before["ended"]:
            return web.json_response(self.view(sid))
        value = self.sessions.change(sid, camera=body.get("camera"), renew=body.get("renew", False),
                                     mutation_version=body.get("mutation_version"),
                                     frame_received=body.get("frame_received", False)
                                     and body.get("frame_stream") == before.get("stream"))
        handover = (body.get("frame_received") and body.get("frame_route") == "mediamtx"
                    and self.sessions.switched_to_relay(sid, body.get("frame_stream")))
        if handover or before["camera"] != value["camera"]:
            self.sync(value["vehicle"])
        return web.json_response(self.view(sid))

    async def stop_view(self, request):
        value = self.sessions.stop(request.match_info["sid"])
        self.sync(value["vehicle"])
        return web.json_response(value)

    async def authorize_media(self, request):
        body = await request.json()
        allowed = self.sessions.authorize_media(body.get("action"), body.get("path"), body.get("token"))
        if not allowed:
            raise web.HTTPUnauthorized()
        if body.get("id"):
            self.media_clients[body["id"]] = (body.get("action"), body.get("path"), body.get("token"))
        return web.Response(status=204)

    async def request_export(self, request):
        viewer = self.sessions.get(request.match_info["sid"])
        body = await request.json()
        # A ended viewer may still save the last observed scene; possession of
        # this viewer capability never permits changing its vehicle identity.
        command = dict(type="raw_export_request", command_id=body["request_id"],
                       vehicle_id=viewer["vehicle"], expires_at_ms=self.sessions.clock() + 300_000,
                       start_us=body["start_us"], end_us=body["end_us"], mode=body["mode"],
                       camera=body.get("camera", viewer["camera"]))
        if body.get("previous_request_id"):
            origin = self.commands.db.execute("""SELECT c.desired FROM commands c
                JOIN command_owners o ON o.command_id=c.id WHERE c.id=? AND o.owner=?""",
                (body["previous_request_id"], viewer["id"])).fetchone()
            if not origin:
                raise web.HTTPNotFound()
            original = json.loads(origin[0])
            if any(original.get(k) != command[k] for k in ("type", "vehicle_id", "start_us", "end_us", "mode", "camera")):
                raise ValueError("manual re-request must preserve the original interval and camera")
            command["previous_request_id"] = body["previous_request_id"]
        previous = self.commands.db.execute("""SELECT c.desired,o.owner FROM commands c
            LEFT JOIN command_owners o ON o.command_id=c.id WHERE c.id=?""", (command["command_id"],)).fetchone()
        if previous:
            if previous[1] != viewer["id"]:
                raise web.HTTPNotFound()
            saved = json.loads(previous[0])
            if any(saved.get(k) != command.get(k) for k in ("type", "vehicle_id", "start_us", "end_us", "mode", "camera", "previous_request_id")):
                raise ValueError("export request id reused")
            command = saved
        else:
            if command["camera"] != viewer["camera"] and not command.get("previous_request_id"):
                raise ValueError("export camera must match the viewed camera")
            self.commands.submit(command, self.sessions.clock(), owner=viewer["id"])
        self.dispatch()
        return web.json_response(dict(request_id=command["command_id"], state="REQUESTED"), status=202)

    async def retry_export(self, request):
        sid, request_id = request.match_info["sid"], request.match_info["request_id"]
        viewer = self.sessions.get(sid)
        original = self.commands.db.execute("""SELECT c.id FROM commands c JOIN command_owners o ON o.command_id=c.id
            WHERE c.id=? AND o.owner=? AND json_extract(c.desired,'$.type')='raw_export_request'""", (request_id, sid)).fetchone()
        if not original:
            raise web.HTTPNotFound()
        body = await request.json()
        command = dict(type="raw_export_retry", command_id=body["command_id"], request_id=request_id,
                       vehicle_id=viewer["vehicle"], expires_at_ms=self.sessions.clock() + 300_000)
        previous = self.commands.db.execute("""SELECT c.desired,o.owner FROM commands c
            LEFT JOIN command_owners o ON o.command_id=c.id WHERE c.id=?""", (command["command_id"],)).fetchone()
        if previous:
            if previous[1] != sid:
                raise web.HTTPNotFound()
            saved = json.loads(previous[0])
            if any(saved.get(k) != command[k] for k in ("type", "request_id", "vehicle_id")):
                raise ValueError("retry command id reused")
            command = saved
        else:
            self.commands.submit(command, self.sessions.clock(), owner=sid)
        self.dispatch()
        return web.json_response(dict(request_id=request_id, state="REQUESTED"), status=202)

    async def export_status(self, request):
        sid, request_id = request.match_info["sid"], request.match_info["request_id"]
        viewer = self.sessions.get(sid)
        row = self.commands.db.execute("""SELECT c.reported,c.expires FROM commands c
            JOIN command_owners o ON o.command_id=c.id WHERE c.id=? AND o.owner=?""", (request_id, sid)).fetchone()
        if not row:
            raise web.HTTPNotFound()
        completed = self.commands.db.execute("SELECT result FROM completed_exports WHERE request_id=?", (request_id,)).fetchone()
        if completed:
            return web.json_response(json.loads(completed[0]))
        retry = self.commands.db.execute("""SELECT c.reported,c.expires FROM commands c
            JOIN command_owners o ON o.command_id=c.id WHERE o.owner=?
            AND json_extract(c.desired,'$.type')='raw_export_retry'
            AND json_extract(c.desired,'$.request_id')=? ORDER BY c.rowid DESC LIMIT 1""", (sid, request_id)).fetchone()
        if retry:
            result = json.loads(retry[0]) if retry[0] else None
            if result is None:
                expired = retry[1] <= self.sessions.clock()
                return web.json_response(dict(request_id=request_id, state="FAILED" if expired else "REQUESTED",
                    error="retry command expired; protected original retained" if expired else None))
            if result["status"] != "applied":
                return web.json_response(dict(request_id=request_id, state="FAILED", error=result.get("reason", "retry rejected")))
        if row[0] is None:
            return web.json_response(dict(request_id=request_id,
                                          state="EXPIRED" if row[1] <= self.sessions.clock() else "REQUESTED"))
        result = json.loads(row[0])
        if result["status"] != "applied":
            return web.json_response(dict(request_id=request_id, state=result["status"].upper(), error=result.get("reason")))
        command = dict(type="raw_export_status", command_id=secrets.token_hex(16), vehicle_id=viewer["vehicle"],
                       expires_at_ms=self.sessions.clock() + 10_000, request_id=request_id)
        self.commands.submit(command, self.sessions.clock(), owner=sid)
        self.dispatch()
        deadline = time.monotonic() + 2
        while time.monotonic() < deadline:
            row = self.commands.db.execute("SELECT reported FROM commands WHERE id=?", (command["command_id"],)).fetchone()
            if row[0]:
                result = json.loads(row[0])
                return web.json_response(result.get("export") or dict(request_id=request_id, state="REJECTED", error=result.get("reason")))
            await asyncio.sleep(.05)
        return web.json_response(dict(request_id=request_id, state="AWAITING_VEHICLE"), status=202)

    async def _revoke_media(self):
        if not self.media_api_url:
            return
        async with ClientSession(timeout=ClientTimeout(total=2)) as http:
            for client_id, credentials in list(self.media_clients.items()):
                if not self.sessions.authorize_media(*credentials):
                    try:
                        async with http.post(self.media_api_url.rstrip("/") + "/v3/webrtcsessions/kick/" + client_id) as response:
                            if response.status in (200, 404):
                                self.media_clients.pop(client_id, None)
                    except (OSError, asyncio.TimeoutError):
                        pass

    def refresh_views(self):
        for vehicle in self.sessions.vehicles():
            if self.sessions.desired(vehicle) or self.sent_active.get(vehicle):
                self.sync(vehicle)

    async def pump(self):
        next_sync = 0
        while True:
            self.connection.drain(self.receive)
            if time.monotonic() >= next_sync:
                self.refresh_views()
                await self._revoke_media()
                next_sync = time.monotonic() + 5
            self.dispatch()
            await asyncio.sleep(.1)

    async def lifecycle(self, app):
        self.task = asyncio.create_task(self.pump())
        yield
        self.task.cancel()
        await asyncio.gather(self.task, return_exceptions=True)
        self.commands.close()
        self.sessions.close()

    def app(self):
        @web.middleware
        async def errors(request, handler):
            # Only explicitly allowed local browser origins. An arbitrary website
            # must not be able to start streams through a localhost CSRF request.
            origin = request.headers.get("Origin")
            if origin and urlsplit(origin).hostname not in ("localhost", "127.0.0.1", "::1"):
                raise web.HTTPForbidden()
            try:
                response = await handler(request)
                response.headers["Cache-Control"] = "no-store"
                return response
            except (ValueError, KeyError, TypeError) as exc:
                return web.json_response({"error": str(exc)}, status=400)
        app = web.Application(middlewares=[errors], client_max_size=49152)
        app.router.add_post("/api/live/views", self.start_view)
        app.router.add_post("/api/live/views/{sid}/offer", self.offer)
        app.router.add_get("/api/live/views/{sid}", self.get_view)
        app.router.add_patch("/api/live/views/{sid}", self.change_view)
        app.router.add_get("/api/live/views/{sid}/signals", self.view_signals)
        app.router.add_get("/api/live/views/{sid}/signals/stream", self.stream_signals)
        app.router.add_delete("/api/live/views/{sid}", self.stop_view)
        app.router.add_post("/api/live/views/{sid}/exports", self.request_export)
        app.router.add_get("/api/live/views/{sid}/exports/{request_id}", self.export_status)
        app.router.add_post("/api/live/views/{sid}/exports/{request_id}/retry", self.retry_export)
        app.router.add_post("/internal/live/media-auth", self.authorize_media)
        app.cleanup_ctx.append(self.lifecycle)
        return app
