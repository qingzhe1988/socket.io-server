import { normalizeHeaders } from "./assertions.mjs";

export function captureResponse(ctx, { label, source, request, status, headers, body }) {
  const entry = {
    label,
    source,
    request,
    response: {
      status,
      headers: normalizeHeaders(headers),
    },
  };
  if (typeof body === "string") {
    entry.response.body = body.slice(0, 240);
  }
  ctx.capture(entry);
}

export function ackArgs(ctx, ack, label) {
  ctx.check(ack && ack.timedOut === false, `${label}: ack timed out`);
  ctx.check(
    ack.error === null || ack.error === undefined,
    `${label}: ack returned error ${ack.error}`,
  );
  return ack.args || [];
}

export function assertSubscribeAck(ctx, ack, label, token) {
  const args = ackArgs(ctx, ack, label);
  const response = args[1];
  ctx.check(
    response?.result === true,
    `${label}: expected result true, got ${JSON.stringify(response)}`,
  );
  ctx.check(
    response?.data?.res === true,
    `${label}: expected data.res true, got ${JSON.stringify(response)}`,
  );
  const rooms = response?.data?.data;
  const expectedRoom = `MESSAGE&message&${token}-uid`;
  ctx.check(
    Array.isArray(rooms) && rooms.includes(expectedRoom),
    `${label}: expected room ${expectedRoom}, got ${JSON.stringify(rooms)}`,
  );
  return response;
}

export function assertUnsubscribeAck(ctx, ack, label) {
  const args = ackArgs(ctx, ack, label);
  ctx.check(
    args[1] === true,
    `${label}: expected unsubscribe true, got ${JSON.stringify(args)}`,
  );
}

export function assertPingAck(ctx, ack, label) {
  const args = ackArgs(ctx, ack, label);
  ctx.check(
    args[0]?.pong === true,
    `${label}: expected pong true, got ${JSON.stringify(args)}`,
  );
}

export function assertGatewayFlow(
  ctx,
  result,
  { label, transports, token = "valid-token", expectUpgrade = false },
) {
  ctx.check(result.ok === true, `${label}: socket connect failed: ${JSON.stringify(result.connectResult || result.error)}`);
  ctx.check(result.connectResult?.ok === true, `${label}: connectResult not ok`);
  ctx.check(
    Array.isArray(result.connectErrors) && result.connectErrors.length === 0,
    `${label}: unexpected connect_error ${JSON.stringify(result.connectErrors)}`,
  );
  const expectedInitial = transports[0] === "websocket" ? "websocket" : "polling";
  ctx.check(
    result.initialTransport === expectedInitial,
    `${label}: initial transport expected ${expectedInitial}, got ${result.initialTransport}`,
  );
  if (expectUpgrade) {
    ctx.check(
      result.upgradedTransport === "websocket",
      `${label}: expected upgrade to websocket, got ${result.upgradedTransport}`,
    );
    ctx.check(
      result.initialTransport === "polling",
      `${label}: expected polling-first upgrade, initial was ${result.initialTransport}`,
    );
  } else if (transports.length === 1 && transports[0] === "polling") {
    ctx.check(
      result.upgradedTransport === "polling",
      `${label}: polling-only must not upgrade, got ${result.upgradedTransport}`,
    );
  }
  assertSubscribeAck(ctx, result.subscribe, `${label}.subscribe`, token);
  assertUnsubscribeAck(ctx, result.unsubscribe, `${label}.unsubscribe`);
  assertPingAck(ctx, result.ping, `${label}.ping`);
  const localArgs = ackArgs(ctx, result.localEmit, `${label}.localEmit`);
  ctx.check(
    localArgs[0]?.ok === true && localArgs[0]?.emitted === true,
    `${label}.localEmit: unexpected ack ${JSON.stringify(localArgs)}`,
  );
  ctx.check(result.localEvent?.timedOut === false, `${label}: local event timed out`);
  const expectedPayload = {
    from: "browser",
    transports: transports.join("+"),
  };
  ctx.check(
    JSON.stringify(result.localEvent.payload) === JSON.stringify(expectedPayload),
    `${label}: local event payload expected ${JSON.stringify(expectedPayload)}, got ${JSON.stringify(result.localEvent.payload)}`,
  );
  ctx.check(
    result.events.some((entry) => entry.event === "local-check"),
    `${label}: onAny did not observe local-check`,
  );
}

export function assertConnectError(ctx, result, { label, expectedMessage }) {
  ctx.check(result.ok !== true, `${label}: socket unexpectedly connected`);
  ctx.check(
    result.connectResult?.ok === false &&
      result.connectResult?.reason === "connect_error",
    `${label}: expected connect_error, got ${JSON.stringify(result.connectResult)}`,
  );
  ctx.check(
    Array.isArray(result.connectErrors) && result.connectErrors.length > 0,
    `${label}: no connect_error payload captured`,
  );
  const message = result.connectErrors[0].message || "";
  ctx.check(message.length > 0, `${label}: empty connect_error message`);
  if (expectedMessage) {
    ctx.check(
      message.includes(expectedMessage),
      `${label}: expected connect_error containing ${JSON.stringify(expectedMessage)}, got ${JSON.stringify(message)}`,
    );
  }
  ctx.check(
    !result.events.some((entry) => entry.event === "connect"),
    `${label}: unexpected connect event`,
  );
}
