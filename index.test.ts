import { describe, expect, it } from "bun:test";
import {
  chmodSync,
  mkdirSync,
  mkdtempSync,
  renameSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from "fs";
import { tmpdir } from "os";
import { join } from "path";

const ENTRY_PATH = join(import.meta.dir, "index.ts");

function getFreePort(): number {
  const probe = Bun.serve({ port: 0, fetch: () => new Response() });
  const port = probe.port;
  probe.stop(true);
  if (port === undefined) {
    throw new Error("Failed to allocate ephemeral port");
  }
  return port;
}

async function waitUntil(
  predicate: () => boolean,
  timeoutMs = 5_000,
  intervalMs = 15
): Promise<boolean> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return true;
    await Bun.sleep(intervalMs);
  }
  return predicate();
}

function collectStream(stream: ReadableStream<Uint8Array>): {
  getText: () => string;
  done: Promise<void>;
} {
  const decoder = new TextDecoder();
  let text = "";
  const done = (async () => {
    const reader = stream.getReader();
    try {
      while (true) {
        const { done: finished, value } = await reader.read();
        if (finished) break;
        if (value) {
          text += decoder.decode(value, { stream: true });
        }
      }
      text += decoder.decode();
    } finally {
      reader.releaseLock();
    }
  })();
  return {
    getText: () => text,
    done,
  };
}

interface StartedBroadcaster {
  dir: string;
  routesPath: string;
  port: number;
  getStdout: () => string;
  getStderr: () => string;
  stopAndCollect: () => Promise<{ stdout: string; stderr: string }>;
}

interface StartBroadcasterOptions {
  beforeStart?: (dir: string) => void;
}

function cleanupTempDir(dir: string) {
  chmodSync(dir, 0o755);
  rmSync(dir, { recursive: true, force: true });
}

async function startBroadcaster(
  routes: Record<string, Array<string>> | null,
  extraEnv: Record<string, string | undefined> = {},
  options: StartBroadcasterOptions = {}
): Promise<StartedBroadcaster> {
  const dir = mkdtempSync(join(tmpdir(), "whb-test-"));
  const routesPath = join(dir, "routes.json");
  const port = getFreePort();
  if (routes !== null) {
    writeFileSync(routesPath, JSON.stringify(routes));
  }
  options.beforeStart?.(dir);

  const env: Record<string, string | undefined> = {
    ...process.env,
    PORT: String(port),
    LOG_SUCCESS: undefined,
    ...extraEnv,
  };
  for (const [key, value] of Object.entries(env)) {
    if (value === undefined) {
      delete env[key];
    }
  }

  const proc = Bun.spawn([process.execPath, "run", ENTRY_PATH], {
    cwd: dir,
    env: env as Record<string, string>,
    stdout: "pipe",
    stderr: "pipe",
  });

  const stdoutCollector = collectStream(proc.stdout);
  const stderrCollector = collectStream(proc.stderr);

  let ready = false;
  for (let i = 0; i < 100; i++) {
    try {
      const res = await fetch(`http://127.0.0.1:${port}/__ready_probe__`);
      await res.body?.cancel();
      if (res.status === 404) {
        ready = true;
        break;
      }
    } catch {
      // Server still booting.
    }
    await Bun.sleep(20);
  }

  if (!ready) {
    proc.kill("SIGKILL");
    await proc.exited;
    await Promise.all([stdoutCollector.done, stderrCollector.done]);
    cleanupTempDir(dir);
    throw new Error(`Broadcaster failed to start on :${port}: ${stderrCollector.getText()}`);
  }

  return {
    dir,
    routesPath,
    port,
    getStdout: stdoutCollector.getText,
    getStderr: stderrCollector.getText,
    async stopAndCollect() {
      proc.kill("SIGTERM");
      await proc.exited;
      await Promise.all([stdoutCollector.done, stderrCollector.done]);
      cleanupTempDir(dir);
      return {
        stdout: stdoutCollector.getText(),
        stderr: stderrCollector.getText(),
      };
    },
  };
}

describe("webhook-broadcaster fan-out and logging", () => {
  it("keeps Connection: close on the client hop while forwarding the webhook signature", async () => {
    const received = new Map<string, Headers>();
    const target = Bun.serve({
      port: 0,
      fetch(req) {
        received.set(new URL(req.url).pathname, req.headers);
        return new Response("ok", {
          headers: { Connection: "keep-alive", "Keep-Alive": "timeout=5" },
        });
      },
    });
    let broadcaster: StartedBroadcaster | undefined;
    try {
      const origin = `http://127.0.0.1:${target.port}`;
      broadcaster = await startBroadcaster({
        "/hook": [`${origin}/primary`, `${origin}/secondary`],
      });
      const res = await fetch(`http://127.0.0.1:${broadcaster.port}/hook`, {
        method: "POST",
        headers: { Connection: "close", "Keep-Alive": "timeout=10", "X-Hook-Signature": "demo" },
        body: "ping",
      });
      expect(await res.text()).toBe("ok");
      expect(res.headers.get("connection")).toBe("close");
      expect(res.headers.has("keep-alive")).toBe(false);
      expect(await waitUntil(() => received.size === 2)).toBe(true);
      for (const headers of received.values()) {
        expect(headers.get("connection")?.toLowerCase()).not.toBe("close");
        expect(headers.has("keep-alive")).toBe(false);
        expect(headers.get("x-hook-signature")).toBe("demo");
      }
    } finally {
      await broadcaster?.stopAndCollect();
      target.stop(true);
    }
  });

  it("strips only the fields named by Connection on each hop", async () => {
    const target = Bun.serve({
      port: 0,
      fetch(req) {
        return new Response(req.headers.get("x-request-only") ?? "removed", {
          headers: {
            Connection: "keep-alive, , bad name, X-Ack:invalid, X-RePly-Only",
            "X-Reply-Only": "local",
            "X-Ack": req.headers.get("x-hook-signature") ?? "missing",
          },
        });
      },
    });
    let broadcaster: StartedBroadcaster | undefined;
    try {
      broadcaster = await startBroadcaster({ "/hook": [`http://127.0.0.1:${target.port}/`] });
      const res = await fetch(`http://127.0.0.1:${broadcaster.port}/hook`, {
        headers: {
          Connection: "keep-alive, X-Request-Only \t, , bad name, X-Hook-Signature:invalid",
          "X-Request-Only": "local",
          "X-Hook-Signature": "demo",
        },
      });
      expect(await res.text()).toBe("removed");
      expect(res.headers.has("x-reply-only")).toBe(false);
      expect(res.headers.get("x-ack")).toBe("demo");
    } finally {
      await broadcaster?.stopAndCollect();
      target.stop(true);
    }
  });

  it("suppresses routine success logs across 1,000 POST webhooks to 1 primary + 2 secondary 4 KB targets", async () => {
    const TOTAL = 1_000;
    const CONCURRENCY = 20;
    const secondaryBody = "x".repeat(4_096);

    let primaryHits = 0;
    let sec1Hits = 0;
    let sec2Hits = 0;

    const primary = Bun.serve({
      port: 0,
      fetch: async (req) => {
        primaryHits++;
        const payload = await req.text();
        return new Response(`ack:${payload.length}`, { status: 200 });
      },
    });
    const sec1 = Bun.serve({
      port: 0,
      fetch: () => {
        sec1Hits++;
        return new Response(secondaryBody, { status: 200 });
      },
    });
    const sec2 = Bun.serve({
      port: 0,
      fetch: () => {
        sec2Hits++;
        return new Response(secondaryBody, { status: 200 });
      },
    });

    let broadcaster: StartedBroadcaster | undefined;
    let capturedStdout = "";
    let capturedStderr = "";
    try {
      broadcaster = await startBroadcaster({
        "/webhook/meta": [
          `http://127.0.0.1:${primary.port}/hook`,
          `http://127.0.0.1:${sec1.port}/hook`,
          `http://127.0.0.1:${sec2.port}/hook`,
        ],
      });

      let nextIndex = 0;
      const worker = async () => {
        while (true) {
          const i = nextIndex++;
          if (i >= TOTAL) break;
          const payload = JSON.stringify({ event: "message", seq: i });
          const res = await fetch(`http://127.0.0.1:${broadcaster!.port}/webhook/meta`, {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: payload,
          });
          expect(res.status).toBe(200);
          expect(await res.text()).toBe(`ack:${payload.length}`);
        }
      };

      await Promise.all(Array.from({ length: CONCURRENCY }, () => worker()));

      const fanoutFinished = await waitUntil(
        () => sec1Hits === TOTAL && sec2Hits === TOTAL,
        10_000
      );
      expect(fanoutFinished).toBe(true);
      expect(primaryHits).toBe(TOTAL);
      expect(sec1Hits).toBe(TOTAL);
      expect(sec2Hits).toBe(TOTAL);
    } finally {
      if (broadcaster) {
        const output = await broadcaster.stopAndCollect();
        capturedStdout = output.stdout;
        capturedStderr = output.stderr;
      }
      primary.stop(true);
      sec1.stop(true);
      sec2.stop(true);
    }

    const forwardedLines = capturedStdout
      .split("\n")
      .filter((line) => line.startsWith("Forwarded "));
    expect(forwardedLines).toHaveLength(0);
    expect(capturedStderr.trim()).toBe("");
  });

  it("cancels unused secondary response bodies on both OK and non-OK responses while preserving non-OK error logs", async () => {
    const COUNT = 20;
    const chunk4k = new Uint8Array(4_096).fill(65);
    const openTimers: Array<ReturnType<typeof setTimeout>> = [];

    let secOkHits = 0;
    let secOkCancelled = 0;
    let secErrHits = 0;
    let secErrCancelled = 0;

    const primary = Bun.serve({
      port: 0,
      fetch: () => new Response("primary-ok", { status: 200 }),
    });

    const makeStreamingSecondary = (
      status: number,
      onHit: () => void,
      onCancel: () => void
    ) =>
      Bun.serve({
        port: 0,
        fetch: () => {
          onHit();
          let timer: ReturnType<typeof setTimeout> | undefined;
          const stream = new ReadableStream<Uint8Array>({
            start(controller) {
              controller.enqueue(chunk4k);
              timer = setTimeout(() => {
                try {
                  controller.close();
                } catch {
                  // Stream already cancelled.
                }
              }, 5_000);
              openTimers.push(timer);
            },
            cancel() {
              if (timer) clearTimeout(timer);
              onCancel();
            },
          });
          return new Response(stream, { status });
        },
      });

    const secOk = makeStreamingSecondary(
      200,
      () => secOkHits++,
      () => secOkCancelled++
    );
    const secErr = makeStreamingSecondary(
      503,
      () => secErrHits++,
      () => secErrCancelled++
    );

    let broadcaster: StartedBroadcaster | undefined;
    let capturedStdout = "";
    let capturedStderr = "";
    try {
      broadcaster = await startBroadcaster({
        "/webhook/meta": [
          `http://127.0.0.1:${primary.port}/hook`,
          `http://127.0.0.1:${secOk.port}/hook`,
          `http://127.0.0.1:${secErr.port}/hook`,
        ],
      });

      for (let i = 0; i < COUNT; i++) {
        const res = await fetch(`http://127.0.0.1:${broadcaster.port}/webhook/meta`, {
          method: "POST",
          body: JSON.stringify({ i }),
        });
        expect(res.status).toBe(200);
        expect(await res.text()).toBe("primary-ok");
      }

      // Assert cancellations BEFORE stopping the broadcaster process so we prove
      // active res.body.cancel() rather than process-exit socket teardown.
      const allCancelled = await waitUntil(
        () => secOkCancelled === COUNT && secErrCancelled === COUNT,
        2_000
      );
      expect(secOkHits).toBe(COUNT);
      expect(secErrHits).toBe(COUNT);
      expect(allCancelled).toBe(true);
      expect(secOkCancelled).toBe(COUNT);
      expect(secErrCancelled).toBe(COUNT);
    } finally {
      if (broadcaster) {
        const output = await broadcaster.stopAndCollect();
        capturedStdout = output.stdout;
        capturedStderr = output.stderr;
      }
      for (const timer of openTimers) clearTimeout(timer);
      primary.stop(true);
      secOk.stop(true);
      secErr.stop(true);
    }

    const forwardedLines = capturedStdout
      .split("\n")
      .filter((line) => line.startsWith("Forwarded "));
    expect(forwardedLines).toHaveLength(0);

    const nonOkErrors = capturedStderr
      .split("\n")
      .filter((line) => line.includes("answered 503 to POST /webhook/meta"));
    expect(nonOkErrors).toHaveLength(COUNT);
  });

  it("enables routine success logs when LOG_SUCCESS=1 and always logs primary non-OK and network errors", async () => {
    const primaryOk = Bun.serve({
      port: 0,
      fetch: () => new Response("ok", { status: 200 }),
    });
    const primaryFail = Bun.serve({
      port: 0,
      fetch: () => new Response("boom", { status: 500 }),
    });
    const deadPort = getFreePort();

    let optIn: StartedBroadcaster | undefined;
    let errorsOnly: StartedBroadcaster | undefined;
    let optInOut = { stdout: "", stderr: "" };
    let errOut = { stdout: "", stderr: "" };
    try {
      optIn = await startBroadcaster(
        {
          "/webhook/ok": [`http://127.0.0.1:${primaryOk.port}/hook`],
        },
        { LOG_SUCCESS: "1" }
      );
      errorsOnly = await startBroadcaster({
        "/webhook/fail": [
          `http://127.0.0.1:${primaryFail.port}/hook`,
          `http://127.0.0.1:${deadPort}/hook`,
        ],
        "/webhook/down": [`http://127.0.0.1:${deadPort}/hook`],
      });

      for (let i = 0; i < 5; i++) {
        const res = await fetch(`http://127.0.0.1:${optIn.port}/webhook/ok`, {
          method: "POST",
          body: "ping",
        });
        expect(res.status).toBe(200);
        await res.text();
      }

      const failRes = await fetch(`http://127.0.0.1:${errorsOnly.port}/webhook/fail`, {
        method: "POST",
        body: "payload",
      });
      expect(failRes.status).toBe(500);
      expect(await failRes.text()).toBe("boom");

      const downRes = await fetch(`http://127.0.0.1:${errorsOnly.port}/webhook/down`, {
        method: "POST",
        body: "payload",
      });
      expect(downRes.status).toBe(502);
      expect(await downRes.text()).toBe("Main target down");

      const secondaryFailureLine = `Failed to send to target http://127.0.0.1:${deadPort}/hook:`;
      const loggedSecondaryFailure = await waitUntil(
        () => errorsOnly!.getStderr().includes(secondaryFailureLine),
        2_000
      );
      expect(loggedSecondaryFailure).toBe(true);
    } finally {
      if (optIn) {
        optInOut = await optIn.stopAndCollect();
      }
      if (errorsOnly) {
        errOut = await errorsOnly.stopAndCollect();
      }
      primaryOk.stop(true);
      primaryFail.stop(true);
    }

    const optInForwarded = optInOut.stdout
      .split("\n")
      .filter((line) => line.startsWith("Forwarded POST /webhook/ok "));
    expect(optInForwarded).toHaveLength(5);
    expect(optInOut.stderr.trim()).toBe("");

    expect(errOut.stderr).toContain("answered 500 to POST /webhook/fail");
    expect(errOut.stderr).toContain(`Failed to send to target http://127.0.0.1:${deadPort}/hook:`);
    expect(errOut.stderr).toContain("Main target request failed:");
  });
});

describe("webhook-broadcaster config hot-reload and startup resilience", () => {
  it("preserves last known good routes on malformed reload and recovers on valid reload", async () => {
    const targetV1 = Bun.serve({
      port: 0,
      fetch: () => new Response("from-v1", { status: 200 }),
    });
    const targetV2 = Bun.serve({
      port: 0,
      fetch: () => new Response("from-v2", { status: 200 }),
    });

    let broadcaster: StartedBroadcaster | undefined;
    try {
      broadcaster = await startBroadcaster({
        "/webhook/reload": [`http://127.0.0.1:${targetV1.port}/hook`],
      });

      const initialRes = await fetch(`http://127.0.0.1:${broadcaster.port}/webhook/reload`, {
        method: "POST",
        body: "ping",
      });
      expect(initialRes.status).toBe(200);
      expect(await initialRes.text()).toBe("from-v1");

      // Overwrite with invalid JSON: must log error and keep serving targetV1.
      writeFileSync(broadcaster.routesPath, "{ malformed json");
      const loggedMalformed = await waitUntil(
        () =>
          broadcaster!
            .getStderr()
            .includes("Failed to reload routes.json → keeping previous config"),
        3_000
      );
      expect(loggedMalformed).toBe(true);

      const afterMalformedRes = await fetch(
        `http://127.0.0.1:${broadcaster.port}/webhook/reload`,
        {
          method: "POST",
          body: "ping",
        }
      );
      expect(afterMalformedRes.status).toBe(200);
      expect(await afterMalformedRes.text()).toBe("from-v1");

      // Overwrite with syntactically valid JSON but invalid schema: must still keep targetV1.
      const prevErrCount = broadcaster
        .getStderr()
        .split("Failed to reload routes.json → keeping previous config").length;
      writeFileSync(
        broadcaster.routesPath,
        JSON.stringify({ "/webhook/reload": "not-an-array" })
      );
      const loggedInvalidSchema = await waitUntil(
        () =>
          broadcaster!
            .getStderr()
            .split("Failed to reload routes.json → keeping previous config").length > prevErrCount,
        3_000
      );
      expect(loggedInvalidSchema).toBe(true);

      const afterInvalidSchemaRes = await fetch(
        `http://127.0.0.1:${broadcaster.port}/webhook/reload`,
        {
          method: "POST",
          body: "ping",
        }
      );
      expect(afterInvalidSchemaRes.status).toBe(200);
      expect(await afterInvalidSchemaRes.text()).toBe("from-v1");

      // Valid reload must switch traffic to targetV2.
      writeFileSync(
        broadcaster.routesPath,
        JSON.stringify({
          "/webhook/reload": [`http://127.0.0.1:${targetV2.port}/hook`],
        })
      );

      let switched = false;
      for (let i = 0; i < 100; i++) {
        const res = await fetch(`http://127.0.0.1:${broadcaster.port}/webhook/reload`, {
          method: "POST",
          body: "ping",
        });
        const text = await res.text();
        if (res.status === 200 && text === "from-v2") {
          switched = true;
          break;
        }
        await Bun.sleep(25);
      }
      expect(switched).toBe(true);
    } finally {
      if (broadcaster) {
        await broadcaster.stopAndCollect();
      }
      targetV1.stop(true);
      targetV2.stop(true);
    }
  });

  it("reloads config across repeated atomic renames and Kubernetes ConfigMap symlink swaps", async () => {
    const targetA = Bun.serve({
      port: 0,
      fetch: () => new Response("target-a", { status: 200 }),
    });
    const targetB = Bun.serve({
      port: 0,
      fetch: () => new Response("target-b", { status: 200 }),
    });
    const targetC = Bun.serve({
      port: 0,
      fetch: () => new Response("target-c", { status: 200 }),
    });

    const waitForRouteBody = async (port: number, path: string, expected: string) => {
      for (let i = 0; i < 100; i++) {
        const res = await fetch(`http://127.0.0.1:${port}${path}`, {
          method: "POST",
          body: "probe",
        });
        const text = await res.text();
        if (res.status === 200 && text === expected) {
          return true;
        }
        await Bun.sleep(25);
      }
      return false;
    };

    let atomicBroadcaster: StartedBroadcaster | undefined;
    let k8sBroadcaster: StartedBroadcaster | undefined;
    try {
      // 1. Repeated atomic renames (tmp file + renameSync over routes.json).
      atomicBroadcaster = await startBroadcaster({
        "/webhook/atomic": [`http://127.0.0.1:${targetA.port}/hook`],
      });
      expect(await waitForRouteBody(atomicBroadcaster.port, "/webhook/atomic", "target-a")).toBe(
        true
      );

      const tmp1 = join(atomicBroadcaster.dir, "routes.json.tmp1");
      writeFileSync(
        tmp1,
        JSON.stringify({ "/webhook/atomic": [`http://127.0.0.1:${targetB.port}/hook`] })
      );
      renameSync(tmp1, atomicBroadcaster.routesPath);
      expect(await waitForRouteBody(atomicBroadcaster.port, "/webhook/atomic", "target-b")).toBe(
        true
      );

      const tmp2 = join(atomicBroadcaster.dir, "routes.json.tmp2");
      writeFileSync(
        tmp2,
        JSON.stringify({ "/webhook/atomic": [`http://127.0.0.1:${targetC.port}/hook`] })
      );
      renameSync(tmp2, atomicBroadcaster.routesPath);
      expect(await waitForRouteBody(atomicBroadcaster.port, "/webhook/atomic", "target-c")).toBe(
        true
      );

      // 2. Kubernetes ConfigMap symlink swap (routes.json -> ..data/routes.json, swap ..data).
      k8sBroadcaster = await startBroadcaster(null, {}, {
        beforeStart(dir) {
          const v1Dir = join(dir, "..2026_01_01_00_00_01");
          mkdirSync(v1Dir);
          writeFileSync(
            join(v1Dir, "routes.json"),
            JSON.stringify({ "/webhook/k8s": [`http://127.0.0.1:${targetA.port}/hook`] })
          );
          symlinkSync("..2026_01_01_00_00_01", join(dir, "..data"));
          symlinkSync("..data/routes.json", join(dir, "routes.json"));
        },
      });
      expect(await waitForRouteBody(k8sBroadcaster.port, "/webhook/k8s", "target-a")).toBe(true);

      const v2Dir = join(k8sBroadcaster.dir, "..2026_01_01_00_00_02");
      mkdirSync(v2Dir);
      writeFileSync(
        join(v2Dir, "routes.json"),
        JSON.stringify({ "/webhook/k8s": [`http://127.0.0.1:${targetB.port}/hook`] })
      );
      symlinkSync("..2026_01_01_00_00_02", join(k8sBroadcaster.dir, "..data_tmp"));
      renameSync(join(k8sBroadcaster.dir, "..data_tmp"), join(k8sBroadcaster.dir, "..data"));
      rmSync(join(k8sBroadcaster.dir, "..2026_01_01_00_00_01"), {
        recursive: true,
        force: true,
      });

      expect(await waitForRouteBody(k8sBroadcaster.port, "/webhook/k8s", "target-b")).toBe(true);
    } finally {
      if (atomicBroadcaster) {
        await atomicBroadcaster.stopAndCollect();
      }
      if (k8sBroadcaster) {
        await k8sBroadcaster.stopAndCollect();
      }
      targetA.stop(true);
      targetB.stop(true);
      targetC.stop(true);
    }
  });

  // Root bypasses directory mode bits, so chmod cannot reproduce a denied write.
  it.skipIf(process.getuid?.() === 0)("starts cleanly without unhandled ENOENT when routes.json is missing on a read-only directory", async () => {
    let broadcaster: StartedBroadcaster | undefined;
    let output = { stdout: "", stderr: "" };
    try {
      broadcaster = await startBroadcaster(null, {}, {
        beforeStart(dir) {
          chmodSync(dir, 0o555);
        },
      });

      const res = await fetch(`http://127.0.0.1:${broadcaster.port}/webhook/meta`, {
        method: "POST",
        body: "{}",
      });
      expect(res.status).toBe(404);
      expect(await res.text()).toBe("Not Found");
    } finally {
      if (broadcaster) {
        output = await broadcaster.stopAndCollect();
      }
    }

    expect(output.stderr).toContain(
      "Failed to create default routes.json → starting with empty config"
    );
    expect(output.stderr).not.toMatch(/ENOENT:|code: ["']ENOENT["']|unhandled/i);
  });
});

describe("webhook-broadcaster response headers and broadcasting", () => {
  it("strips content-encoding and stale content-length on gzipped upstream responses", async () => {
    const payload = JSON.stringify({
      ok: true,
      message: "compressed-upstream-response-".repeat(20),
    });
    const compressed = Bun.gzipSync(Buffer.from(payload));
    expect(compressed.byteLength).toBeLessThan(Buffer.byteLength(payload));

    const upstream = Bun.serve({
      port: 0,
      fetch: () =>
        new Response(compressed, {
          status: 200,
          headers: {
            "content-encoding": "gzip",
            "content-length": String(compressed.byteLength),
            "content-type": "application/json",
            "x-upstream-id": "req-42",
          },
        }),
    });

    let broadcaster: StartedBroadcaster | undefined;
    try {
      broadcaster = await startBroadcaster({
        "/webhook/gzip": [`http://127.0.0.1:${upstream.port}/hook`],
      });

      const res = await fetch(`http://127.0.0.1:${broadcaster.port}/webhook/gzip`, {
        method: "POST",
        headers: { "accept-encoding": "gzip" },
        body: JSON.stringify({ event: "ping" }),
      });

      expect(res.status).toBe(200);
      expect(res.headers.get("content-encoding")).toBeNull();
      const contentLength = res.headers.get("content-length");
      expect(
        contentLength === null || contentLength === String(Buffer.byteLength(payload))
      ).toBe(true);
      expect(res.headers.get("content-type")).toBe("application/json");
      expect(res.headers.get("x-upstream-id")).toBe("req-42");
      expect(await res.text()).toBe(payload);
    } finally {
      if (broadcaster) {
        await broadcaster.stopAndCollect();
      }
      upstream.stop(true);
    }
  });

  it("broadcasts method, query string, body, and headers to primary and secondaries while stripping host and x-forwarded-host", async () => {
    interface CapturedRequest {
      method: string;
      pathAndQuery: string;
      body: string;
      customSig: string | null;
      xForwardedHost: string | null;
      host: string | null;
    }

    const received: Record<string, CapturedRequest | undefined> = {};

    const makeRecorder = (name: string, status: number, reply: string) =>
      Bun.serve({
        port: 0,
        fetch: async (req) => {
          const url = new URL(req.url);
          received[name] = {
            method: req.method,
            pathAndQuery: url.pathname + url.search,
            body: await req.text(),
            customSig: req.headers.get("x-custom-sig"),
            xForwardedHost: req.headers.get("x-forwarded-host"),
            host: req.headers.get("host"),
          };
          return new Response(reply, {
            status,
            headers: { "x-primary-reply": "yes" },
          });
        },
      });

    const primary = makeRecorder("primary", 201, "created-primary");
    const sec1 = makeRecorder("sec1", 200, "ignored-sec1");
    const sec2 = makeRecorder("sec2", 202, "ignored-sec2");

    let broadcaster: StartedBroadcaster | undefined;
    try {
      broadcaster = await startBroadcaster({
        "/webhook/events": [
          `http://127.0.0.1:${primary.port}/hook`,
          `http://127.0.0.1:${sec1.port}/hook`,
          `http://127.0.0.1:${sec2.port}/hook`,
        ],
      });

      const payload = JSON.stringify({ event: "payment.paid", id: "evt_123" });
      const res = await fetch(
        `http://127.0.0.1:${broadcaster.port}/webhook/events?hub.mode=subscribe&token=abc`,
        {
          method: "POST",
          headers: {
            "content-type": "application/json",
            "x-custom-sig": "sha256=deadbeef",
            "x-forwarded-host": "broadcaster.internal",
          },
          body: payload,
        }
      );

      expect(res.status).toBe(201);
      expect(res.headers.get("x-primary-reply")).toBe("yes");
      expect(await res.text()).toBe("created-primary");

      const allDelivered = await waitUntil(
        () => Boolean(received.primary && received.sec1 && received.sec2),
        3_000
      );
      expect(allDelivered).toBe(true);

      for (const [name, server] of [
        ["primary", primary],
        ["sec1", sec1],
        ["sec2", sec2],
      ] as const) {
        const cap = received[name];
        expect(cap).toBeDefined();
        expect(cap!.method).toBe("POST");
        expect(cap!.pathAndQuery).toBe("/hook?hub.mode=subscribe&token=abc");
        expect(cap!.body).toBe(payload);
        expect(cap!.customSig).toBe("sha256=deadbeef");
        expect(cap!.xForwardedHost).toBeNull();
        expect(cap!.host).toBe(`127.0.0.1:${server.port}`);
      }
    } finally {
      if (broadcaster) {
        await broadcaster.stopAndCollect();
      }
      primary.stop(true);
      sec1.stop(true);
      sec2.stop(true);
    }
  });
});
