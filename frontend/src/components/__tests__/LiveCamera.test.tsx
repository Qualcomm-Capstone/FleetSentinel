import { beforeEach, expect, it, vi } from "vitest";

const harness = vi.hoisted(() => ({ cells: [] as any[], cursor: 0,
  requests: [] as { body: any; resolve: (value: any) => void }[], streams: [] as string[],
  frame: (_stamp: any) => {}, missing: () => {} }));

vi.mock("react", () => ({
  useRef: (value: unknown) => {
    const i = harness.cursor++;
    return harness.cells[i] ??= { current: value };
  },
  useState: (initial: unknown) => {
    const i = harness.cursor++;
    if (!(i in harness.cells)) harness.cells[i] = initial === 600 ? 59 : initial;
    return [harness.cells[i], (value: unknown) => { harness.cells[i] = value; }];
  },
  useEffect: () => {},
}));

vi.mock("../../lib/live", () => ({
  UnsupportedLiveCodec: class extends Error {},
  LiveReceiver: class {
    constructor(_video: unknown, view: { stream: string }, onFrame: typeof harness.frame,
      _onState: unknown, _start: number, _offset: number, onMissing: () => void) {
      harness.streams.push(view.stream);
      harness.frame = onFrame;
      harness.missing = onMissing;
    }
    async start() {}
    close() {}
  },
  liveRequest: async (_path: string, method: string, body: unknown) => {
    if (method === "POST") return view("CAM_FRONT", 0);
    return new Promise((resolve) => harness.requests.push({ body, resolve }));
  },
}));

import { LiveCamera } from "../LiveCamera";

function view(camera: string, revision: number) {
  return { id: "viewer", vehicle: "v1", camera, stream: `${camera}-${revision}`,
    cameras: ["CAM_FRONT", "CAM_BACK"], ended: null, mutation_version: revision };
}

function elements(node: any): any[] {
  if (!node || typeof node !== "object") return [];
  if (Array.isArray(node)) return node.flatMap(elements);
  return [node, ...elements(node.props?.children)];
}

function render() {
  harness.cursor = 0;
  const nodes = elements(LiveCamera({ vehicle: "v1" }));
  nodes.find((n) => n.type === "video").props.ref.current = {};
  return nodes;
}

const flush = async () => { for (let i = 0; i < 8; i++) await Promise.resolve(); };
const button = (name: string) => render().find((n) => n.type === "button" && n.props.children === name);
const select = () => render().find((n) => n.type === "select");

beforeEach(async () => {
  harness.cells = []; harness.cursor = 0; harness.requests = []; harness.streams = [];
  button("라이브 시작").props.onClick();
  await flush();
});

it("does not render or reconnect an obsolete camera response", async () => {
  select().props.onChange({ target: { value: "CAM_BACK" } });
  select().props.onChange({ target: { value: "CAM_FRONT" } });
  expect(harness.requests.map((r) => r.body.mutation_version)).toEqual([1, 2]);
  harness.requests[1]!.resolve(view("CAM_FRONT", 2));
  await flush();
  harness.requests[0]!.resolve(view("CAM_BACK", 1));
  await flush();
  expect(select().props.value).toBe("CAM_FRONT");
  expect(harness.streams.at(-1)).toBe("CAM_FRONT-2");
  expect(harness.streams).not.toContain("CAM_BACK-1");
});

it.each([true, false])("keeps camera and renewal intent together when renewal first=%s", async (renewFirst) => {
  const camera = () => select().props.onChange({ target: { value: "CAM_BACK" } });
  const renew = () => button("10분 연장").props.onClick();
  if (renewFirst) { renew(); camera(); } else { camera(); renew(); }
  expect(harness.requests[1]!.body).toEqual({ camera: "CAM_BACK", renew: true, mutation_version: 2 });
  harness.requests[1]!.resolve(view("CAM_BACK", 2));
  await flush();
  harness.requests[0]!.resolve(view("CAM_FRONT", 1));
  await flush();
  expect(select().props.value).toBe("CAM_BACK");
  expect(harness.streams.at(-1)).toBe("CAM_BACK-2");
});


it("updates the anchor for adjacent frames and clears it when the next timing strip is unreadable", () => {
  const stamp = (captureUs: number) => ({ captureUs, capturedWallUs: 2_000_000,
    shownMs: 100, ageMs: 10, requestElapsedMs: 50, gapMs: 16, setupMs: {} });
  const panel = () => render().find(n => n.props["aria-label"] === "영상 시점 차량 신호");
  harness.frame(stamp(1_010_000));
  harness.frame(stamp(1_026_000));
  expect(panel().props["data-capture-us"]).toBe(1_026_000);
  harness.missing();
  expect(panel().props["data-capture-us"]).toBeUndefined();
  expect(button("영상 구간 저장").props.disabled).toBe(true);
});

it("switches the live stream from the camera rail and reflects the confirmed selection", async () => {
  const rearButton = () => render().find(n => n.type === "button" && n.props["aria-label"] === "후방 카메라");
  expect(rearButton()?.props["aria-pressed"]).toBe(false);
  rearButton().props.onClick();
  expect(harness.requests[0]!.body.camera).toBe("CAM_BACK");
  harness.requests[0]!.resolve(view("CAM_BACK", 1));
  await flush();
  expect(rearButton().props["aria-pressed"]).toBe(true);
  expect(select().props.value).toBe("CAM_BACK");
  expect(harness.streams.at(-1)).toBe("CAM_BACK-1");
});
