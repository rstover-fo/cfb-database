// Run with: node --test infra/scheduler/worker.test.mjs
// fetch is always mocked; nothing here touches the network.
import assert from "node:assert/strict";
import { test } from "node:test";

import worker from "./worker.mjs";

const TOKEN = "test-token-value";
const ENV = {
  GITHUB_DISPATCH_TOKEN: TOKEN,
  GITHUB_OWNER: "example-owner",
  GITHUB_REPO: "example-repo",
  WORKFLOW_FILE: "daily-load.yml",
  GIT_REF: "main",
};

function mockRuntime(t, fetchImpl) {
  return {
    fetch: t.mock.method(globalThis, "fetch", fetchImpl),
    log: t.mock.method(console, "log", () => {}),
  };
}

const logged = (log) => log.mock.calls.flatMap((call) => call.arguments).join("\n");

test("exposes only a scheduled handler", () => {
  assert.deepEqual(Object.keys(worker), ["scheduled"]);
});

test("sends exactly one dispatch request and succeeds on 204", async (t) => {
  const { fetch, log } = mockRuntime(t, async () => new Response(null, { status: 204 }));

  await worker.scheduled({}, ENV);

  assert.equal(fetch.mock.callCount(), 1);
  const [url, init] = fetch.mock.calls[0].arguments;
  assert.equal(
    url,
    "https://api.github.com/repos/example-owner/example-repo/actions/workflows/daily-load.yml/dispatches",
  );
  assert.equal(init.method, "POST");
  assert.deepEqual(init.headers, {
    Authorization: `Bearer ${TOKEN}`,
    Accept: "application/vnd.github+json",
    "Content-Type": "application/json",
    "X-GitHub-Api-Version": "2022-11-28",
    "User-Agent": "daily-load-scheduler",
  });
  assert.deepEqual(JSON.parse(init.body), { ref: "main" });
  assert.ok(init.signal instanceof AbortSignal);
  assert.match(logged(log), /HTTP 204/);
  assert.ok(!logged(log).includes(TOKEN));
});

for (const status of [200, 401, 403, 404, 422, 500]) {
  test(`rejects HTTP ${status} without retrying or leaking the token`, async (t) => {
    const { fetch, log } = mockRuntime(t, async () => new Response("x".repeat(900), { status }));

    await assert.rejects(worker.scheduled({}, ENV), (error) => {
      assert.match(error.message, new RegExp(`HTTP ${status}`));
      assert.ok(error.message.includes("x".repeat(500)));
      assert.ok(!error.message.includes("x".repeat(501)));
      assert.ok(!error.message.includes(TOKEN));
      return true;
    });
    assert.equal(fetch.mock.callCount(), 1);
    assert.ok(!logged(log).includes(TOKEN));
  });
}

test("fails before any request when the secret is missing", async (t) => {
  const { fetch } = mockRuntime(t, async () => new Response(null, { status: 204 }));

  await assert.rejects(
    worker.scheduled({}, { ...ENV, GITHUB_DISPATCH_TOKEN: undefined }),
    /GITHUB_DISPATCH_TOKEN is not set/,
  );
  assert.equal(fetch.mock.callCount(), 0);
});

test("propagates a network error without retrying or leaking the token", async (t) => {
  const { fetch, log } = mockRuntime(t, async () => {
    throw new TypeError("network unreachable");
  });

  await assert.rejects(worker.scheduled({}, ENV), (error) => {
    assert.match(error.message, /network unreachable/);
    assert.ok(!error.message.includes(TOKEN));
    return true;
  });
  assert.equal(fetch.mock.callCount(), 1);
  assert.ok(!logged(log).includes(TOKEN));
});
