import { runOriginFalseCors } from "./cors-origin-false.mjs";
import { runWildcardCors } from "./cors-wildcard.mjs";
import { runOriginArrayCors } from "./cors-origin-array.mjs";
import { runCustomCors } from "./cors-custom.mjs";
import {
  runDisallowedOriginConnectScenario,
  runOriginArrayGatewayScenarios,
  runWildcardWsFirstScenario,
} from "./gateway-behavior.mjs";

export async function runAllGatewayConfigs(runtime, corsFixture, allowedServer) {
  const defaultMethods = "GET,HEAD,PUT,PATCH,POST,DELETE";

  await runtime.runConfig(
    "originFalse",
    [
      "--cors-origin",
      "false",
      "--cors-credentials",
      "true",
      "--cors-methods",
      defaultMethods,
    ],
    async (env) => {
      await runOriginFalseCors(env);
      await runDisallowedOriginConnectScenario(env, {
        scenarioName: "browser.gatewayApi.originFalse.pollingBlocked",
        expectedHandshake: corsFixture.originFalse.handshake,
        site: allowedServer,
      });
    },
  );

  await runtime.runConfig(
    "wildcardWithCredentials",
    [
      "--cors-origin",
      "*",
      "--cors-credentials",
      "true",
      "--cors-methods",
      defaultMethods,
    ],
    async (env) => {
      await runWildcardCors(env);
      await runWildcardWsFirstScenario(env);
      await runDisallowedOriginConnectScenario(env, {
        scenarioName: "browser.gatewayApi.wildcardWithCredentials.pollingBlocked",
        expectedHandshake: corsFixture.wildcardWithCredentials.handshake,
        site: allowedServer,
      });
    },
  );

  await runtime.runConfig(
    "originArrayWithCredentials",
    [
      "--cors-origin",
      `${allowedServer.origin},https://a.example,https://b.example`,
      "--cors-credentials",
      "true",
      "--cors-methods",
      defaultMethods,
    ],
    async (env) => {
      await runOriginArrayCors(env);
      await runOriginArrayGatewayScenarios(env);
    },
  );

  await runtime.runConfig(
    "customMethodsHeaders",
    [
      "--cors-origin",
      "*",
      "--cors-credentials",
      "false",
      "--cors-methods",
      "GET,POST",
      "--cors-headers",
      "x-one,x-two",
    ],
    async (env) => {
      await runCustomCors(env);
    },
  );
}
