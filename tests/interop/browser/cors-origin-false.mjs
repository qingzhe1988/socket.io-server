import {
  assertFixtureHandshake,
  assertFixturePreflight,
  assertHeaderMapEqual,
  assertNoCorsHeaders,
} from "./assertions.mjs";
import { browserFetch, captureWebSocket } from "./browser-actions.mjs";
import {
  captureApiHandshake,
  captureApiPreflight,
  POLLING_PATH,
} from "./cors-support.mjs";
import { captureResponse } from "./scenario-support.mjs";

export async function runOriginFalseCors(env) {
  const { host, api, fixture, runScenario } = env;
  const expected = fixture.originFalse;

  await runScenario("cors.originFalse.preflight.api", async (ctx) => {
    const response = await captureApiPreflight(api, "https://client.example");
    assertFixturePreflight(expected.preflight, response);
    captureResponse(ctx, {
      label: "origin-false preflight",
      source: "playwright-api",
      request: {
        method: "OPTIONS",
        url: `${host.url}${POLLING_PATH}`,
        origin: "https://client.example",
        requestHeaders: "x-custom",
      },
      status: response.status,
      headers: response.headers,
      body: response.body,
    });
  });

  await runScenario("cors.originFalse.handshake.api", async (ctx) => {
    const response = await captureApiHandshake(api, "https://client.example");
    assertFixtureHandshake(expected.handshake, response);
    assertNoCorsHeaders(response.headers, "origin-false handshake");
    captureResponse(ctx, {
      label: "origin-false polling handshake",
      source: "playwright-api",
      request: {
        method: "GET",
        url: `${host.url}${POLLING_PATH}`,
        origin: "https://client.example",
      },
      status: response.status,
      headers: response.headers,
      body: response.body,
    });
  });

  await runScenario("cors.originFalse.preflight.browser", async (ctx) => {
    const result = await env.withPage(env.allowedServer, async ({ page, network }) =>
      browserFetch(page, network, {
        targetUrl: `${host.url}${POLLING_PATH}`,
        credentials: "include",
      }),
    );
    ctx.check(
      result.result.ok === false,
      "origin-false browser fetch unexpectedly succeeded",
    );
    ctx.check(
      result.preflight !== null,
      "origin-false browser preflight response was not observed",
    );
    const actual = result.preflight;
    ctx.check(
      actual.status === expected.preflight.status,
      `origin-false browser preflight status expected ${expected.preflight.status}, got ${actual.status}`,
    );
    assertHeaderMapEqual(
      expected.preflight.headers,
      actual.headers,
      "origin-false browser preflight",
    );
    assertNoCorsHeaders(actual.headers, "origin-false browser preflight");
    captureResponse(ctx, {
      label: "origin-false preflight",
      source: "chromium-cdp",
      request: {
        method: actual.method,
        url: actual.url,
        origin: env.allowedServer.origin,
        requestHeaders: "x-custom",
      },
      status: actual.status,
      headers: actual.headers,
    });
  });

  await runScenario("cors.originFalse.websocket.cdp", async (ctx) => {
    const captured = await env.withPage(env.allowedServer, async ({ page, network }) =>
      captureWebSocket(
        page,
        network,
        `ws://127.0.0.1:${host.port}/socket/?EIO=4&transport=websocket`,
      ),
    );
    ctx.check(
      captured.result.ok === true,
      `origin-false browser WebSocket failed: ${captured.result.error}`,
    );
    ctx.check(
      captured.result.openPacket.startsWith("0"),
      `origin-false WebSocket open packet: ${captured.result.openPacket}`,
    );
    ctx.check(
      captured.handshake !== null,
      "origin-false WebSocket handshake not captured",
    );
    ctx.check(
      captured.handshake.status === 101,
      `origin-false WebSocket status expected 101, got ${captured.handshake.status}`,
    );
    assertNoCorsHeaders(
      captured.handshake.headers,
      "origin-false WebSocket handshake",
    );
    captureResponse(ctx, {
      label: "origin-false websocket handshake",
      source: "chromium-cdp",
      request: {
        method: "GET",
        url: captured.handshake.url,
        origin: env.allowedServer.origin,
        upgrade: "websocket",
      },
      status: captured.handshake.status,
      headers: captured.handshake.headers,
    });
  });
}
