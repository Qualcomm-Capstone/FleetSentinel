export interface LiveView {
  mutation_version?: number;
  id: string;
  vehicle: string;
  camera: string;
  stream?: string;
  whep_url?: string;
  ended: string | null;
  expires_ms: number;
  first_frame_ms: number | null;
  connect_until_ms: number;
  server_ms: number;
  clock_offset_ms?: number;
  cameras: string[];
  edge?: { source_ended: boolean; source_clock?: "wall" | "simulation"; cameras: Record<string, { state: string; capture_us?: number }> };
}

export async function liveRequest(path: string, method = "GET", body?: unknown): Promise<LiveView> {
  const sentMs = Date.now();
  const response = await fetch(`/api/live/views${path}`, {
    method, headers: { "Content-Type": "application/json" },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  if (!response.ok) throw new Error(`관제 요청 실패 (${response.status})`);
  const view: LiveView = await response.json();
  // Estimate once at receipt, using the request midpoint. Reusing a view for
  // reconnect must never reinterpret an old server timestamp as a fresh clock
  // sample (which made displayed latency negative after an outage).
  view.clock_offset_ms = view.server_ms - (sentMs + Date.now()) / 2;
  return view;
}

/** Read the timestamp from the actual decoded picture, never a network poll. */
export function captureTimestamp(video: HTMLVideoElement, canvas: HTMLCanvasElement): number | null {
  return captureTiming(video, canvas)?.captureUs ?? null;
}

export function captureTiming(video: HTMLVideoElement, canvas: HTMLCanvasElement):
  { captureUs: number; capturedWallUs: number | null } | null {
  if (video.videoWidth < 576 || video.videoHeight < 16) return null;
  const width = Math.min(640, video.videoWidth);
  canvas.width = width;
  canvas.height = 16;
  const ctx = canvas.getContext("2d", { willReadFrequently: true });
  if (!ctx) return null;
  ctx.drawImage(video, 0, 0, width, 16, 0, 0, width, 16);
  const pixels = ctx.getImageData(0, 0, width, 16).data;
  for (const [cell, size, prefix] of [[4, 20, 84], [6, 12, 83]]) {
    if (width < cell! * size! * 8) continue;
    const bytes = new Uint8Array(size!);
    for (let bit = 0; bit < size! * 8; bit++) {
      const p = (8 * width + bit * cell! + cell! / 2) * 4;
      bytes[bit >> 3] = bytes[bit >> 3]! | Number(pixels[p]! + pixels[p+1]! + pixels[p+2]! > 384) << (7 - bit % 8);
    }
    let crc = 0xffff;
    for (const value of bytes.slice(0, -2)) {
      crc ^= value << 8;
      for (let n = 0; n < 8; n++) crc = ((crc << 1) ^ ((crc & 0x8000) ? 0x1021 : 0)) & 0xffff;
    }
    if (bytes[0] !== 70 || bytes[1] !== prefix || crc !== (bytes[size!-2]! << 8 | bytes[size!-1]!)) continue;
    const integer = (start: number) => bytes.slice(start, start + 8).reduce((n, v) => n * 256 + v, 0);
    const captureUs = integer(2), capturedWallUs = size === 20 ? integer(10) : null;
    if (Number.isSafeInteger(captureUs) && (capturedWallUs === null || Number.isSafeInteger(capturedWallUs)))
      return { captureUs, capturedWallUs };
  }
  return null;
}

export interface FrameMeasurement {
  captureUs: number;
  capturedWallUs?: number | null;
  shownMs: number;
  requestElapsedMs: number;
  ageMs: number;
  gapMs: number;
  setupMs: Record<string, number>;
}

export class UnsupportedLiveCodec extends Error {}

export class LiveReceiver {
  private pc: RTCPeerConnection | null = null;
  private resource: string | null = null;
  private stopped = false;
  private callbackId = 0;
  private controller = new AbortController();
  private token: string;

  constructor(private video: HTMLVideoElement, private view: LiveView,
    private onFrame: (value: FrameMeasurement) => void,
    private onState: (state: string) => void,
    private requestedAt = performance.now(), private clockOffsetMs = 0,
    private onMissingTiming?: () => void) {
    this.token = view.id;
  }

  async start() {
    if (!this.view.whep_url) return;
    if (!RTCRtpReceiver.getCapabilities("video")?.codecs.some((c) => c.mimeType === "video/H264")) {
      throw new UnsupportedLiveCodec("이 브라우저는 H.264 라이브 영상을 지원하지 않습니다. Chrome에서 열어 주세요.");
    }
    const pc = new RTCPeerConnection({ iceServers: [] });
    const setupMs: Record<string, number> = { api: performance.now() - this.requestedAt };
    this.pc = pc;
    const transceiver = pc.addTransceiver("video", { direction: "recvonly" });
    // Prefer the freshest picture over retaining a larger recovery buffer.
    // This is a browser hint, not a guaranteed latency bound.
    if ("jitterBufferTarget" in transceiver.receiver) transceiver.receiver.jitterBufferTarget = 0;
    pc.ontrack = ({ track }) => {
      this.video.srcObject = new MediaStream([track]);
      void this.video.play().catch(() => this.onState("화면을 눌러 재생하세요"));
    };
    pc.onconnectionstatechange = () => {
      if (pc.connectionState === "connected") setupMs.connected = performance.now() - this.requestedAt;
      if (!this.stopped && ["failed", "disconnected", "closed"].includes(pc.connectionState)) {
        this.onState("연결 끊김");
      }
    };
    await pc.setLocalDescription(await pc.createOffer());
    setupMs.offer = performance.now() - this.requestedAt;
    if (pc.iceGatheringState !== "complete" && !pc.localDescription?.sdp.includes("a=candidate:")) {
      await new Promise<void>((resolve) => {
        // Local host candidates arrive before ICE's gathering-complete timeout.
        // Wait for a candidate, not for every interface to finish probing.
        const timer = window.setTimeout(resolve, 1000);
        pc.onicecandidate = (event) => {
          if (event.candidate) { clearTimeout(timer); resolve(); }
        };
        pc.onicegatheringstatechange = () => {
          if (pc.iceGatheringState === "complete") { clearTimeout(timer); resolve(); }
        };
      });
    }
    setupMs.candidates = performance.now() - this.requestedAt;
    const until = performance.now() + 10_000;
    while (!this.stopped) {
      const response = await fetch(this.view.whep_url, {
        method: "POST", signal: this.controller.signal,
        headers: { "Content-Type": "application/sdp", Authorization: `Bearer ${this.token}` },
        body: pc.localDescription?.sdp,
      });
      if (response.ok) {
        setupMs.answer = performance.now() - this.requestedAt;
        const location = response.headers.get("Location");
        if (!location) throw new Error("미디어 세션 주소가 없습니다");
        const resource = new URL(location, this.view.whep_url);
        if (resource.origin !== new URL(this.view.whep_url).origin) throw new Error("미디어 주소 불일치");
        this.resource = resource.href;
        const canvas = document.createElement("canvas");
        let previous = 0;
        const callback: VideoFrameRequestCallback = (_callbackNow, metadata) => {
          const now = metadata.expectedDisplayTime;
          if (this.stopped) return;
          const timing = captureTiming(this.video, canvas);
          if (timing !== null) {
            const { captureUs, capturedWallUs } = timing;
            this.onFrame({ captureUs, capturedWallUs, shownMs: now, requestElapsedMs: now - this.requestedAt,
              // FT carries the vehicle wall clock; a control server clock offset
              // must not be applied to a timestamp produced by another host.
              // Cross-host measurements require synchronized vehicle/browser clocks.
              ageMs: performance.timeOrigin + now + (capturedWallUs === null ? this.clockOffsetMs : 0) - (capturedWallUs ?? captureUs) / 1000,
              gapMs: previous ? now - previous : 0, setupMs });
            previous = now;
          } else {
            this.onMissingTiming?.();
          }
          this.callbackId = this.video.requestVideoFrameCallback(callback);
        };
        this.callbackId = this.video.requestVideoFrameCallback(callback);
        await pc.setRemoteDescription({ type: "answer", sdp: await response.text() });
        return;
      }
      if (![404, 503].includes(response.status) || performance.now() >= until) {
        throw new Error(`영상 연결 실패 (${response.status})`);
      }
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
  }

  close() {
    this.stopped = true;
    this.controller.abort();
    this.video.cancelVideoFrameCallback(this.callbackId);
    this.pc?.close();
    if (this.resource) void fetch(this.resource, {
      method: "DELETE", headers: { Authorization: `Bearer ${this.token}` }, keepalive: true,
    }).catch(() => {});
  }
}
