import { afterEach, expect, it, vi } from "vitest";
import { captureTiming, liveRequest } from "../live";

afterEach(() => { vi.restoreAllMocks(); vi.unstubAllGlobals(); });

it("keeps the server clock sample stable when a view is reused later", async () => {
  // Client request spans 10,000..10,200; server clock is 200ms ahead.
  const now = vi.spyOn(Date, "now").mockReturnValue(10_000);
  vi.stubGlobal("fetch", vi.fn().mockImplementation(async () => {
    now.mockReturnValue(10_200);
    return { ok: true, json: async () => ({ server_ms: 10_300 }) };
  }));
  const view = await liveRequest("/viewer");
  expect(view.clock_offset_ms).toBe(200);
  now.mockReturnValue(15_200); // Reconnect five seconds later with this same view.
  expect(view.clock_offset_ms).toBe(200);
  expect(15_200 + view.clock_offset_ms! - 15_350).toBe(50);
});


function markerCanvas(sim: number, wall: number | null, corrupt = false) {
  const bytes: number[] = [70, wall === null ? 83 : 84];
  for (const stamp of wall === null ? [sim] : [sim, wall]) {
    for (let shift = 56n; shift >= 0n; shift -= 8n) bytes.push(Number(BigInt(stamp) >> shift & 255n));
  }
  let crc = 0xffff;
  for (const v of bytes) {
    crc ^= v << 8;
    for (let n = 0; n < 8; n++) crc = ((crc << 1) ^ ((crc & 0x8000) ? 0x1021 : 0)) & 0xffff;
  }
  bytes.push(crc >> 8, crc & 255);
  if (corrupt) bytes[4] = bytes[4]! ^ 1;
  const cell = wall === null ? 6 : 4, pixels = new Uint8ClampedArray(640 * 16 * 4);
  for (let bit = 0; bit < bytes.length * 8; bit++) {
    if (!(bytes[bit >> 3]! >> (7 - bit % 8) & 1)) continue;
    for (let y = 0; y < 16; y++) for (let x = bit * cell; x < (bit+1)*cell; x++) {
      const p = (y*640+x)*4; pixels[p]=pixels[p+1]=pixels[p+2]=255;
    }
  }
  return { getContext: () => ({ drawImage() {}, getImageData: () => ({ data: pixels }) }) } as unknown as HTMLCanvasElement;
}

it("preserves the simulation save anchor separately from vehicle wall acquisition time", () => {
  const video = {videoWidth:960,videoHeight:556} as HTMLVideoElement;
  const sim=1794234567000000, wall=sim+12_345_678;
  expect(captureTiming(video,markerCanvas(sim,wall))).toEqual({captureUs:sim,capturedWallUs:wall});
  expect(captureTiming(video,markerCanvas(sim,null))).toEqual({captureUs:sim,capturedWallUs:null});
  expect(captureTiming(video,markerCanvas(sim,wall,true))).toBeNull();
});
