import { serve } from "bun";
import { existsSync, watch, type FSWatcher } from "fs";
import { readFile } from "fs/promises";
import { basename, dirname, resolve } from "path";

const PORT = Number(process.env.PORT) || 3000;
const LOG_SUCCESS = process.env.LOG_SUCCESS === "1";

type Routes = Record<string, Array<string>>;

const routesPath = resolve("./routes.json");
const routesDir = dirname(routesPath);
const routesName = basename(routesPath);

let routes: Routes = {};

function isValidRoutes(value: unknown): value is Routes {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    return false;
  }
  for (const targets of Object.values(value)) {
    if (!Array.isArray(targets) || !targets.every((t) => typeof t === "string")) {
      return false;
    }
  }
  return true;
}

function logLoadedRoutes(loaded: Routes) {
  console.log(`Loaded config with ${Object.keys(loaded).length} route(s)`);
  for (const [path, targets] of Object.entries(loaded)) {
    console.log(`  ${path} → ${targets.length} target(s)`);
  }
}

async function loadConfig(isInitial = false) {
  try {
    const raw = await readFile(routesPath, "utf8");
    const data: unknown = JSON.parse(raw);
    if (!isValidRoutes(data)) {
      throw new Error("Invalid routes.json format: expected Record<string, string[]>");
    }
    routes = data;
    logLoadedRoutes(routes);
  } catch (e) {
    const code = (e as NodeJS.ErrnoException)?.code;
    if (isInitial && code === "ENOENT") {
      const defaultRoutes: Routes = { "/webhook/meta": [] };
      try {
        await Bun.write(routesPath, JSON.stringify(defaultRoutes, null, 2));
        routes = defaultRoutes;
        console.log("Created empty routes.json");
      } catch (writeErr) {
        console.error(
          "Failed to create default routes.json → starting with empty config",
          writeErr
        );
      }
      return;
    }

    console.error(
      isInitial
        ? "Failed to load routes.json → starting with empty config"
        : "Failed to reload routes.json → keeping previous config",
      e
    );
  }
}

await loadConfig(true);

let dirWatcher: FSWatcher | null = null;
let fileWatcher: FSWatcher | null = null;
let reloadTimer: ReturnType<typeof setTimeout> | null = null;
let reloadInFlight = false;
let reloadQueued = false;

const RELOAD_DEBOUNCE_MS = 25;

async function runReload() {
  if (reloadInFlight) {
    reloadQueued = true;
    return;
  }
  reloadInFlight = true;
  try {
    console.log("routes.json changed → reloading…");
    await loadConfig(false);
    if (!fileWatcher && existsSync(routesPath)) {
      attachFileWatcher();
    }
  } finally {
    reloadInFlight = false;
    if (reloadQueued) {
      reloadQueued = false;
      void runReload();
    }
  }
}

function scheduleReload() {
  if (reloadTimer) {
    clearTimeout(reloadTimer);
  }
  reloadTimer = setTimeout(() => {
    reloadTimer = null;
    void runReload();
  }, RELOAD_DEBOUNCE_MS);
}

function closeFileWatcher() {
  if (fileWatcher) {
    try {
      fileWatcher.close();
    } catch {
      // Ignore close errors on already-closed watcher.
    }
    fileWatcher = null;
  }
}

function attachFileWatcher() {
  closeFileWatcher();
  if (!existsSync(routesPath)) {
    return;
  }
  try {
    fileWatcher = watch(routesPath, (eventType) => {
      if (eventType === "rename") {
        attachFileWatcher();
      }
      if (eventType === "change" || eventType === "rename") {
        scheduleReload();
      }
    });
    fileWatcher.on("error", (e) => {
      console.error("File watcher error on routes.json:", e);
      closeFileWatcher();
    });
  } catch (e) {
    const code = (e as NodeJS.ErrnoException)?.code;
    if (code !== "ENOENT") {
      console.error("Failed to watch routes.json:", e);
    }
  }
}

function startWatchers() {
  try {
    dirWatcher = watch(routesDir, (eventType, filename) => {
      if (eventType !== "change" && eventType !== "rename") {
        return;
      }
      if (filename && filename !== routesName && filename !== "..data") {
        return;
      }
      if (eventType === "rename") {
        attachFileWatcher();
      }
      scheduleReload();
    });
    dirWatcher.on("error", (e) => {
      console.error("Directory watcher error for routes.json:", e);
    });
  } catch (e) {
    console.error("Failed to watch routes.json directory:", e);
  }

  attachFileWatcher();
}

startWatchers();

const defaultConnectionFields = new Set(["connection", "keep-alive"]);
const closeConnectionFields = new Set([...defaultConnectionFields, "close"]);

function connectionFields(headers: Headers): ReadonlySet<string> {
  const value = headers.get("connection");
  if (!value || value === "keep-alive") return defaultConnectionFields;
  if (value === "close") return closeConnectionFields;

  const names = new Set(defaultConnectionFields);
  for (const option of value.split(",")) {
    // Only HTTP tokens surrounded by optional spaces or tabs are field names.
    const name = /^[ \t]*([!#$%&'*+.^_`|~0-9A-Za-z-]+)[ \t]*$/.exec(option)?.[1];
    if (name) names.add(name.toLowerCase());
  }
  return names;
}

serve({
  port: PORT,
  async fetch(req) {
    const url = new URL(req.url);
    const pathname = url.pathname;

    const targets = Object.hasOwn(routes, pathname) ? routes[pathname] : undefined;
    if (!targets || targets.length === 0) {
      return new Response("Not Found", { status: 404 });
    }

    const mainTarget = targets[0];
    if (!mainTarget) {
      return new Response("No main target", { status: 500 });
    }

    const mainTargetUrl = mainTarget + url.search;

    // host and x-forwarded-host name this service; targets that route by domain would answer 404
    // Connection applies only to the client hop. Let fetch manage each target connection.
    const headersObj: Record<string, string> = {};
    const requestFields = connectionFields(req.headers);

    for (const [key, value] of req.headers.entries()) {
      const name = key.toLowerCase();
      if (name !== "host" && name !== "x-forwarded-host" && !requestFields.has(name)) {
        headersObj[key] = value;
      }
    }

    const body = req.body ? await req.blob() : undefined;

    const mainPromise = fetch(mainTargetUrl, {
      method: req.method,
      headers: headersObj,
      body,
      signal: AbortSignal.timeout(10_000),
    });

    for (const target of targets.slice(1)) {
      try {
        const targetUrl = target + url.search;

        fetch(targetUrl, {
          method: req.method,
          headers: headersObj,
          body,
          signal: AbortSignal.timeout(10_000),
        })
          .then((res) => {
            if (!res.ok) {
              console.error(`Target ${target} answered ${res.status} to ${req.method} ${pathname}`);
            }
            return res.body?.cancel();
          })
          .catch((e) => {
            console.error(`Failed to send to target ${target}:`, e);
          });
      } catch (err) {
        console.error(`Error processing target ${target}:`, err);
      }
    }

    try {
      const mainResponse = await mainPromise;

      // Let Bun honor the client's close even when the target keeps its socket open.
      for (const name of connectionFields(mainResponse.headers)) {
        mainResponse.headers.delete(name);
      }

      if (!mainResponse.ok) {
        console.error(
          `Main target ${mainTarget} answered ${mainResponse.status} to ${req.method} ${pathname}`
        );
      } else if (LOG_SUCCESS) {
        console.log(
          `Forwarded ${req.method} ${pathname} to ${mainTarget} → ${mainResponse.status}`
        );
      }

      const responseHeaders = new Headers(mainResponse.headers);
      responseHeaders.delete("content-encoding");
      responseHeaders.delete("content-length");

      return new Response(mainResponse.body, {
        status: mainResponse.status,
        statusText: mainResponse.statusText,
        headers: responseHeaders,
      });
    } catch (e) {
      console.error("Main target request failed:", e);
      return new Response("Main target down", { status: 502 });
    }
  },
});

console.log(`Dynamic webhook broadcaster ready on :${PORT}`);
console.log(`Edit routes.json → changes apply instantly (via fs.watch)`);

function shutdown() {
  if (reloadTimer) {
    clearTimeout(reloadTimer);
    reloadTimer = null;
  }
  dirWatcher?.close();
  closeFileWatcher();
  process.exit();
}

process.on("SIGINT", shutdown);
process.on("SIGTERM", shutdown);
