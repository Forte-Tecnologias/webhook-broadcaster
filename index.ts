import { serve } from "bun";
import { watch } from "fs";

const PORT = Number(process.env.PORT) || 3000;
const LOG_SUCCESS = process.env.LOG_SUCCESS === "1";

type Routes = Record<string, Array<string>>;

const routesFile = "./routes.json";

let routes: Routes = {};

async function loadConfig() {
  try {
    const file = Bun.file(routesFile);
    if (await file.exists()) {
      const data = await file.json();
      routes = data;
      console.log(`Loaded config with ${Object.keys(routes).length} route(s)`);
      for (const [path, targets] of Object.entries(routes)) {
        console.log(`  ${path} → ${targets.length} target(s)`);
      }
    } else {
      routes = { "/webhook/meta": [] };
      await Bun.write(routesFile, JSON.stringify(routes, null, 2));
      console.log("Created empty routes.json");
    }
  } catch (e) {
    console.error("Failed to load routes.json → using empty config", e);
    routes = {};
  }
}

await loadConfig();

const watcher = watch(routesFile, async (eventType, filename) => {
  if (eventType === "change") {
    console.log("routes.json changed → reloading…");
    await loadConfig();
  }
});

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

    const targets = routes[pathname];
    if (!targets || targets.length === 0) {
      return new Response("Not Found", { status: 404 });
    }

    const mainTarget = targets[0];
    if (!mainTarget) {
      return new Response("No main target", { status: 500 });
    }

    const mainPromise = Promise.withResolvers<Response>();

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

    fetch(mainTargetUrl, {
      method: req.method,
      headers: headersObj,
      body,
      signal: AbortSignal.timeout(10_000),
    })
      .then((res) => mainPromise.resolve(res))
      .catch((e) => mainPromise.reject(e));

    targets.slice(1).forEach(async (target) => {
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
    });

    try {
      const mainResponse = await mainPromise.promise;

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

      return new Response(mainResponse.body, {
        status: mainResponse.status,
        statusText: mainResponse.statusText,
        headers: mainResponse.headers,
      });
    } catch (e) {
      console.error("Main target request failed:", e);
      return new Response("Main target down", { status: 502 });
    }
  },
});

console.log(`Dynamic webhook broadcaster ready on :${PORT}`);
console.log(`Edit routes.json → changes apply instantly (via fs.watch)`);

process.on("SIGINT", () => {
  watcher.close();
  process.exit();
});

process.on("SIGTERM", () => {
  watcher.close();
  process.exit();
});
