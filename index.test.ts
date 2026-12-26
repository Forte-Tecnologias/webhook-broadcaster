import { describe, expect, it } from "bun:test";
import { mkdtempSync, rmSync, writeFileSync } from "fs";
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
  port: number;
  getStderr: () => string;
  stopAndCollect: () => Promise<{ stdout: string; stderr: string }>;
}

async function startBroadcaster(
  routes: Record<string, Array<string>>,
  extraEnv: Record<string, string | undefined> = {}
): Promise<StartedBroadcaster> {
  const dir = mkdtempSync(join(tmpdir(), "whb-test-"));
  const port = getFreePort();
  writeFileSync(join(dir, "routes.json"), JSON.stringify(routes));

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
    rmSync(dir, { recursive: true, force: true });
    throw new Error(`Broadcaster failed to start on :${port}: ${stderrCollector.getText()}`);
  }

  return {
    port,
    getStderr: stderrCollector.getText,
    async stopAndCollect() {
      proc.kill("SIGTERM");
      await proc.exited;
      await Promise.all([stdoutCollector.done, stderrCollector.done]);
      rmSync(dir, { recursive: true, force: true });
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
