export function normalizeHeaders(headers) {
  const result = {};
  for (const [name, value] of Object.entries(headers || {})) {
    result[name.toLowerCase()] = Array.isArray(value) ? value.join(", ") : String(value);
  }
  return result;
}

export function scopedHeaders(headers) {
  const normalized = normalizeHeaders(headers);
  const result = {};
  for (const key of Object.keys(normalized).sort()) {
    if (
      key === "content-type" ||
      key === "vary" ||
      key.startsWith("access-control-")
    ) {
      result[key] = normalized[key];
    }
  }
  return result;
}

export function pickCorsHeaders(headers) {
  const normalized = normalizeHeaders(headers);
  const result = {};
  for (const key of Object.keys(normalized).sort()) {
    if (key.startsWith("access-control-")) {
      result[key] = normalized[key];
    }
  }
  return result;
}

function canonicalJson(value) {
  if (value === null || typeof value !== "object") {
    return value;
  }
  if (Array.isArray(value)) {
    return value.map(canonicalJson);
  }
  return Object.fromEntries(
    Object.keys(value)
      .sort()
      .map((key) => [key, canonicalJson(value[key])]),
  );
}

export function assertHeaderMapEqual(expected, actual, label) {
  const left = canonicalJson(scopedHeaders(expected));
  const right = canonicalJson(scopedHeaders(actual));
  if (JSON.stringify(left) !== JSON.stringify(right)) {
    throw new Error(
      `${label}: header mismatch\n  expected ${JSON.stringify(left)}\n  actual   ${JSON.stringify(right)}`,
    );
  }
}

export function assertCorsHeaderMapEqual(expected, actual, label) {
  const left = canonicalJson(pickCorsHeaders(expected));
  const right = canonicalJson(pickCorsHeaders(actual));
  if (JSON.stringify(left) !== JSON.stringify(right)) {
    throw new Error(
      `${label}: CORS header mismatch\n  expected ${JSON.stringify(left)}\n  actual   ${JSON.stringify(right)}`,
    );
  }
}

export function assertNoCorsHeaders(headers, label) {
  const cors = pickCorsHeaders(headers);
  if (Object.keys(cors).length > 0) {
    throw new Error(`${label}: expected no CORS headers, got ${JSON.stringify(cors)}`);
  }
}

export function assertFixturePreflight(expected, actual) {
  const label = "preflight";
  if (actual.status !== expected.status) {
    throw new Error(
      `${label}: status expected ${expected.status}, got ${actual.status}`,
    );
  }
  assertHeaderMapEqual(expected.headers, actual.headers, label);
  if (!Object.keys(normalizeHeaders(expected.headers)).some((key) =>
    key.startsWith("access-control-"),
  )) {
    assertNoCorsHeaders(actual.headers, label);
  }
  const body = actual.body ?? "";
  if (expected.body === null) {
    if (body.length !== 0) {
      throw new Error(`${label}: expected empty body, got ${JSON.stringify(body)}`);
    }
    return;
  }
  let parsed;
  try {
    parsed = JSON.parse(body);
  } catch (error) {
    throw new Error(`${label}: expected JSON body, got ${JSON.stringify(body)}: ${error.message}`);
  }
  if (
    parsed.code !== expected.body.code ||
    parsed.message !== expected.body.message
  ) {
    throw new Error(
      `${label}: body expected ${JSON.stringify(expected.body)}, got ${JSON.stringify(parsed)}`,
    );
  }
}

export function assertFixtureHandshake(expected, actual) {
  if (actual.status !== expected.status) {
    throw new Error(
      `handshake: status expected ${expected.status}, got ${actual.status}`,
    );
  }
  assertHeaderMapEqual(expected.headers, actual.headers, "handshake");
  if (!Object.keys(normalizeHeaders(expected.headers)).some((key) =>
    key.startsWith("access-control-"),
  )) {
    assertNoCorsHeaders(actual.headers, "handshake");
  }
}
