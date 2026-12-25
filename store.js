// Shared storage over the Firebase Realtime Database REST API.
// The group key arrives in the link (?k=...) and is remembered on the device.
// store.patch(path, {field: value}) writes; null removes. store.read(path) reads fresh.
window.ridesStore = onChange => {
  let tree = null;
  // Firebase drops nulls and empty objects, so null means "remove".
  const put = (path, value) => {
    const parts = path.split("/").filter(Boolean);
    if (!parts.length) { tree = value; return; }
    let node = (tree ??= {});
    for (const p of parts.slice(0, -1)) node = node[p] ??= {};
    if (value === null) delete node[parts.at(-1)];
    else node[parts.at(-1)] = value;
  };
  const putAll = (path, data) => { for (const [k, v] of Object.entries(data)) put(path + "/" + k, v); };
  const emit = state => onChange(tree, state);

  // Preview: works on a copy in memory, nothing is sent anywhere.
  if (window.RIDES_PREVIEW) {
    tree = structuredClone(window.RIDES_PREVIEW);
    setTimeout(() => emit("preview"));
    return {
      link: "", read: async path => path.split("/").reduce((n, p) => n?.[p], tree) ?? null,
      patch: async (path, data) => { putAll(path, data); emit("preview"); },
    };
  }

  let key = new URLSearchParams(location.search).get("k");
  try { key ||= localStorage.getItem("rides-key"); } catch {}
  if (!/^[A-Za-z0-9_-]{20,}$/.test(key || "")) return null;
  const root = window.RIDES_DB + "/" + key;
  const timeout = ms => AbortSignal.timeout?.(ms);

  let source, last = 0, live = false, loaded = false, pulling = false;
  const good = () => {
    if (!loaded) try { localStorage.setItem("rides-key", key); } catch {}
    loaded = true; emit("on");
  };
  const bad = code => emit(code === 401 ? "denied" : "off");

  // Plain read, used whenever the live stream is refused or silent.
  const pull = async () => {
    if (live || pulling || document.hidden) return;
    pulling = true;
    try {
      const res = await fetch(root + ".json", { cache: "no-store", signal: timeout(8000) });
      if (!res.ok) throw res.status;
      const data = await res.json();
      if (!live) { tree = data; good(); }
    } catch (e) { if (!live) bad(e); }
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
    read: async path => {
      const res = await fetch(root + "/" + path + ".json", { cache: "no-store", signal: timeout(10000) });
      if (!res.ok) throw Error(res.status);
      return res.json();
    },
    patch: async (path, data) => {
      const res = await fetch(root + "/" + path + ".json", { method: "PATCH", body: JSON.stringify(data), signal: timeout(10000) });
      if (!res.ok) throw Error(res.status);
      putAll(path, data); emit("on");
    },
  };
};
