// Shared storage over the Firebase Realtime Database REST API.
// The group key arrives in the link (?k=...) and is remembered on the device.
// store.patch(path, {field: value}) writes; null removes. store.swap(path, seen, value) writes
// only if the stored value is still the one the person saw, and returns what was there.
window.ridesStore = onChange => {
  let tree = null;
  // Firebase drops nulls and empty objects, so null means "remove".
  const put = (path, value) => {
    const parts = path.split("/").filter(Boolean);
    if (!parts.length) { tree = value; return; }
    const nodes = [(tree ??= {})];
    for (const p of parts.slice(0, -1)) nodes.push(nodes.at(-1)[p] ??= {});
    if (value !== null) { nodes.at(-1)[parts.at(-1)] = value; return; }
    // Like the database, drop parents left empty, so nothing blank stays on screen.
    for (let i = parts.length - 1; i >= 0; i--) {
      delete nodes[i][parts[i]];
      if (Object.keys(nodes[i]).length) break;
    }
  };
  const putAll = (path, data) => { for (const [k, v] of Object.entries(data)) put(path + "/" + k, v); };
  const emit = state => onChange(tree, state);

  // Preview: works on a copy in memory, nothing is sent anywhere.
  if (window.RIDES_PREVIEW) {
    tree = structuredClone(window.RIDES_PREVIEW);
    setTimeout(() => emit("preview"));
    return {
      link: "",
      swap: async (path, seen, value) => {
        const now = path.split("/").reduce((n, p) => n?.[p], tree) ?? null;
        if (now === seen) { put(path, value); emit("preview"); }
        return now;
      },
      patch: async (path, data) => { putAll(path, data); emit("preview"); },
    };
  }

  let key = new URLSearchParams(location.search).get("k");
  try { key ||= localStorage.getItem("rides-key"); } catch {}
  if (!/^[A-Za-z0-9_-]{20,}$/.test(key || "")) return null;
  const root = window.RIDES_DB + "/" + key;
  const timeout = ms => AbortSignal.timeout?.(ms);

  let source, last = 0, live = false, loaded = false, pulling = false, wait = 0;
  const good = () => {
    if (!loaded) try { localStorage.setItem("rides-key", key); } catch {}
    loaded = true; emit("on");
  };
  const bad = code => emit(code === 401 ? "denied" : "off");

  // Plain read, used whenever the live stream is refused or silent.
  const pull = async () => {
    if (live || pulling || document.hidden || Date.now() < wait) return;
    pulling = true;
    try {
      const res = await fetch(root + ".json", { cache: "no-store", signal: timeout(8000) });
      if (!res.ok) throw res.status;
      const data = await res.json();
      if (!live) { tree = data; good(); }
    } catch (e) {
      // A refused key will not start working in seconds, so ask only once a minute.
      if (e === 401) wait = Date.now() + 60000;
      if (!live) bad(e);
    }
    finally { pulling = false; }
  };
  const connect = () => {
    source?.close();
    live = false;
    source = new EventSource(root + ".json");
    source.onerror = () => { live = false; pull(); };
    source.addEventListener("put", e => { live = true; last = Date.now(); const m = JSON.parse(e.data); put(m.path, m.data); good(); });
    source.addEventListener("patch", e => { last = Date.now(); const m = JSON.parse(e.data); putAll(m.path, m.data); good(); });
    source.addEventListener("keep-alive", () => { last = Date.now(); });
  };
  // Firebase sends a sign of life every 30 seconds; a longer silence means a dead stream.
  setInterval(() => { if (live && Date.now() - last > 75000) connect(); pull(); }, 5000);
  // Phones drop the stream while the screen is off.
  document.addEventListener("visibilitychange", () => { if (!document.hidden) connect(); });
  addEventListener("online", connect);
  addEventListener("offline", () => { live = false; bad(); });
  setTimeout(connect);

  return {
    link: location.origin + location.pathname + "?k=" + key,
    swap: async (path, seen, value) => {
      const url = root + "/" + path + ".json";
      // The database refuses the write (412) if someone saved in between; then look again.
      for (let i = 0; i < 3; i++) {
        const res = await fetch(url, { cache: "no-store", headers: { "X-Firebase-ETag": "true" }, signal: timeout(10000) });
        if (!res.ok) throw Error(res.status);
        const now = await res.json();
        if (now !== seen) { put(path, now); emit("on"); return now; }
        const saved = await fetch(url, { method: "PUT", body: JSON.stringify(value), headers: { "if-match": res.headers.get("ETag") }, signal: timeout(10000) });
        if (saved.ok) { put(path, value); emit("on"); return now; }
        if (saved.status !== 412) throw Error(saved.status);
      }
      throw Error("busy");
    },
    patch: async (path, data) => {
      const res = await fetch(root + "/" + path + ".json", { method: "PATCH", body: JSON.stringify(data), signal: timeout(10000) });
      if (!res.ok) throw Error(res.status);
      putAll(path, data); emit("on");
    },
  };
};
