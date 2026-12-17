import assert from "node:assert/strict";
import { existsSync } from "node:fs";
import test from "node:test";
import { createRailwayContext, project } from "railway/iac";
import definition, { partial } from "./railway.ts";

const config = await definition(createRailwayContext({ environment: "production" }), project);
const services = Object.fromEntries(config.resources.map(resource => [resource.name, resource]));

test("the production partial leaves data services and variables unmanaged", () => {
  assert.equal(partial, "application");
  assert.equal(config.id, "44e9925b-ac61-4590-be8c-e4a5e4d49cc4");
  assert.deepEqual(config.variables, { managed: false });
  assert.deepEqual(config.resources.map(r => r.address).sort(), [
    "service.backend", "service.worker", "service.worker-fast",
  ]);
  for (const service of config.resources) {
    assert.equal(service.source.rootDirectory, "/backend");
    assert.equal(service.configFile, undefined);
    assert.deepEqual(service.deploy.multiRegionConfig, { sfo: { numReplicas: 1 } });
    assert.equal(service.deploy.restartPolicyType, "ON_FAILURE");
    assert.equal(service.deploy.restartPolicyMaxRetries, 10);
  }
  for (const root of ["..", "../backend"]) {
    for (const filename of ["railway.json", "railway.toml"]) {
      assert.equal(existsSync(new URL(`${root}/${filename}`, import.meta.url)), false,
        `Railway auto-detects ${root}/${filename} and overrides IaC`);
    }
  }
});

test("only the compact backend follows main after CI", () => {
  const { source, deploy, networking } = services.backend;
  assert.equal(source.branch, "main");
  assert.equal(source.checkSuites, true);
  assert.ok(networking.customDomains["api.thought2build.com"]);
  assert.deepEqual(deploy.preDeployCommand, ["sh entrypoint.sh --prepare-only"]);
  assert.equal(deploy.startCommand, "sh entrypoint.sh --compact");
  assert.equal(deploy.sleepApplication, false);
  assert.equal(deploy.healthcheckPath, "/health");
  assert.equal(deploy.healthcheckTimeout, 45);
});

test("standby workers have separate commands and no push triggers", () => {
  for (const [name, settings] of [["worker", "WorkerSettings"], ["worker-fast", "FastWorkerSettings"]]) {
    const { source, deploy } = services[name];
    assert.equal(source.branch, undefined);
    assert.equal(deploy.startCommand, `uv run --no-sync arq worker.${settings}`);
    assert.equal(deploy.preDeployCommand, undefined);
  }
});
