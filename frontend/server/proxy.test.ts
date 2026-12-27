import { afterEach, expect, it, vi } from "vitest";

afterEach(() => {
  vi.unstubAllEnvs();
  vi.resetModules();
});

it("routes all API requests to Spring even with an old live server configured", async () => {
  vi.stubEnv("VITE_API", "http://localhost:8080");
  vi.stubEnv("VITE_LIVE_API", "http://localhost:8095");
  const { default: config } = await import("../vite.config");
  expect(Object.keys(config.server!.proxy!)).toEqual(["/api"]);
  expect(config.server!.proxy!["/api"]).toMatchObject({ target: "http://localhost:8080" });
});

it("routes only live traffic to the temporary API in mock dashboard mode", async () => {
  vi.stubEnv("VITE_API", undefined);
  vi.stubEnv("VITE_LIVE_API", "http://127.0.0.1:43210");
  const { default: config } = await import("../vite.config");
  expect(config.server!.proxy).toEqual({
    "/api/live": { target: "http://127.0.0.1:43210", changeOrigin: true },
    "/api/fleet": { target: "http://127.0.0.1:43210", changeOrigin: true },
  });
});
