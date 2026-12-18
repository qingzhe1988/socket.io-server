import { assertHeaderMapEqual } from "./assertions.mjs";
import { browserFetch } from "./browser-actions.mjs";
import {
  captureApiHandshake,
  captureApiPreflight,
  POLLING_PATH,
} from "./cors-support.mjs";
import { captureResponse } from "./scenario-support.mjs";

export async function runCustomCors(env) {
  const { host, api, runScenario } = env;
  const expectedPreflight = {
    "access-control-allow-headers": "x-one,x-two",
    "access-control-allow-methods": "GET,POST",
    "access-control-allow-origin": "*",
  };
  const expectedHandshake = {
    "access-control-allow-origin": "*",
    "content-type": "text/plain; charset=UTF-8",
  };

  await runScenario("cors.customMethodsHeaders.preflight.api", async (ctx) => {
    const response = await captureApiPreflight(api, "https://client.example");
    ctx.check(
      response.status === 204,
      `custom preflight status expected 204, got ${response.status}`,
    );
    ctx.check(
      response.body.length === 0,
      `custom preflight expected empty body, got ${JSON.stringify(response.body)}`,
    );
    assertHeaderMapEqual(expectedPreflight, response.headers, "custom preflight");
    captureResponse(ctx, {
      label: "custom methods/headers preflight",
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

  await runScenario("cors.customMethodsHeaders.handshake.api", async (ctx) => {
    const response = await captureApiHandshake(api, "https://client.example");
    ctx.check(
      response.status === 200,
      `custom handshake status expected 200, got ${response.status}`,
    );
    assertHeaderMapEqual(expectedHandshake, response.headers, "custom handshake");
    captureResponse(ctx, {
      label: "custom methods/headers handshake",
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

  await runScenario("cors.customMethodsHeaders.preflight.browser", async (ctx) => {
    const outcome = await env.withPage(env.allowedServer, async ({ page, network }) =>
      browserFetch(page, network, {
        targetUrl: `${host.url}${POLLING_PATH}`,
        credentials: "omit",
        requestHeaderName: "x-one",
      }),
    );
    ctx.check(
      outcome.result.ok === true,
      `custom browser fetch failed: ${outcome.result.error}`,
    );
    ctx.check(outcome.preflight !== null, "custom browser preflight not observed");
    ctx.check(
      outcome.preflight.status === 204,
      `custom browser preflight status expected 204, got ${outcome.preflight.status}`,
    );
    assertHeaderMapEqual(
      expectedPreflight,
      outcome.preflight.headers,
      "custom browser preflight",
    );
    captureResponse(ctx, {
      label: "custom methods/headers preflight",
      source: "chromium-cdp",
      request: {
        method: outcome.preflight.method,
        url: outcome.preflight.url,
        origin: env.allowedServer.origin,
        requestHeaders: "x-one",
      },
      status: outcome.preflight.status,
      headers: outcome.preflight.headers,
    });
  });
}
