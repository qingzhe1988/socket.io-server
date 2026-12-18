import { apiCapture } from "./harness.mjs";

export const POLLING_PATH = "/socket/?EIO=4&transport=polling";

export function preflightHeaders(origin) {
  return {
    Origin: origin,
    "Access-Control-Request-Method": "GET",
    "Access-Control-Request-Headers": "x-custom",
  };
}

export function adaptOrigin(responseFixture, origin) {
  const headers = {};
  for (const [key, value] of Object.entries(responseFixture.headers)) {
    headers[key] = value.replaceAll("https://a.example", origin);
  }
  return { ...responseFixture, headers };
}

export async function captureApiPreflight(api, origin) {
  return apiCapture(api, POLLING_PATH, {
    method: "OPTIONS",
    headers: preflightHeaders(origin),
  });
}

export async function captureApiHandshake(api, origin) {
  return apiCapture(api, POLLING_PATH, {
    method: "GET",
    headers: { Origin: origin },
  });
}
