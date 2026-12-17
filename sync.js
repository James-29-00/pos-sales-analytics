/* Embedded sync.js */
/* sync.js - cross-device sync, step 4 (upload).
   Reads the signed-in session from the login code (window.__posAuth), watches
   DB.save, queues new or edited customers, sales, utang entries, payments,
   sale state (returns, voids, exchanges), logs and settings, and sends them to
   Supabase (kept on this device while offline). Step 5: pulls rows changed by
   the other device (open, login, focus, reconnect, every 30 s), merges them
   into the app data (latest server time wins) and refreshes the screen.
   Step 6: voids, returns, exchanges and removed utang travel as changes to
   existing rows (soft delete), sent right after they happen.
   Load order: after the main app script and receipt.js. */
(function () {
  "use strict";
  var QK = "pos-sync-queue", MK = "pos-sync-meta";
  var state = { s: "local", msg: "Not signed in", at: 0 };
  var running = false;

  function lsGet(k) { try { return JSON.parse(localStorage.getItem(k)); } catch (e) { return null; } }
  function lsPut(k, v) { try { localStorage.setItem(k, JSON.stringify(v)); } catch (e) {} }

  /* status: local | waiting | syncing | ready | error */
  function setStatus(s, msg) {
    state = { s: s, msg: msg || "", at: Date.now() };
    try { window.dispatchEvent(new CustomEvent("pos-sync-status", { detail: state })); } catch (e) {}
  }

  /* signed-in session: { url, key, token, uid, sid } or null */
  async function ctx(force) {
    if (typeof window.__posAuth !== "function") return null;
    try { return await window.__posAuth(!!force); } catch (e) { return null; }
  }

  /* REST call to Supabase with one automatic token refresh on 401 */
  async function api(method, path, body, headers) {
    var a = await ctx(false);
    if (!a) throw new Error("Not signed in");
    function go(c) {
      var h = { apikey: c.key, Authorization: "Bearer " + c.token };
      if (body !== undefined) h["Content-Type"] = "application/json";
      if (headers) for (var k in headers) h[k] = headers[k];
      return fetch(c.url + "/rest/v1/" + path, {
        method: method, headers: h, cache: "no-store",
        body: body === undefined ? undefined : JSON.stringify(body)
      });
    }
    var r = await go(a);
    if (r.status === 401) {
      a = await ctx(true);
      if (!a) throw new Error("Session expired");
      r = await go(a);
    }
    return r;
  }

  /* local store id (the app uses "store-1"); the online store id is ctx().sid */
  function localStoreId() {
    var d = window.__DB;
    return d && d.store && d.store.id ? d.store.id : "";
  }

  /* waiting-to-upload list, kept on this device (used from step 4) */
  var queue = {
    get: function () { var q = lsGet(QK); return Array.isArray(q) ? q : []; },
    set: function (q) { lsPut(QK, q); },
    clear: function () { lsPut(QK, []); }
  };
  var meta = {
    get: function () { var m = lsGet(MK); return m && typeof m === "object" ? m : {}; },
    set: function (m) { lsPut(MK, m); }
  };

  /* ---------- step 7: one set of local data per online store ---------- */
  var OK = "pos-db-owner", leaving = false;
  function own(sid) {
    var D = window.__DB;
    if (!D || leaving) return false;
    var old = localStorage.getItem(OK) || meta.get().sid || sid;
    try {
      if (old === sid) { localStorage.setItem(OK, sid); return true; }
      var lid = (D.store && D.store.id) || "store-1";
      var keys = ["pos-db-v1", QK, MK, "pos-sync-h", "pos-sync-stk", "pos-sync-srv", "pos-sync-ret", "pos-sync-pbase", "pos-sync-ppatch", "pos-sync-rm", "pos-sync-svc", "pos-sync-neg", "pos-sync-lbase", "ps-cat-hidden", "pos_store_photo_" + lid, "pos-owner-pins-" + lid];
      if (D.__syncSave) D.__syncSave();
      var keep = {}, next = lsGet("pos-store::" + sid);
      keys.forEach(function (k) { var v = localStorage.getItem(k); if (v !== null) keep[k] = v; });
      /* put the previous store's data aside first; if this fails, nothing is changed */
      localStorage.setItem("pos-store::" + old, JSON.stringify(keep));
      if (!next) {
        var st = Object.assign({}, D.store);
        delete st.photo;
        next = { "pos-db-v1": JSON.stringify([st, [], [], [], {}]) };
      }
      D.noSave = 1;
      leaving = true;
      localStorage.removeItem("pos-store::" + sid);
      keys.forEach(function (k) { localStorage.removeItem(k); });
      keys.forEach(function (k) { if (next[k] !== undefined) localStorage.setItem(k, next[k]); });
      localStorage.setItem(OK, sid);
      location.reload();
    } catch (e) {
      setStatus("error", "Could not switch store data on this device");
    }
    return false;
  }
  /* another tab switched stores: reload before this one saves old data */
  window.addEventListener("storage", function (e) {
    if (e.key === OK && e.oldValue && e.newValue !== e.oldValue && window.__DB) {
      window.__DB.noSave = 1;
      leaving = true;
      location.reload();
    }
  });

  /* ---------- step 4: upload ---------- */
  var HK = "pos-sync-h", MAXTRY = 5, CHUNK = 100, CHUNK_BYTES = 250000;
  var SETKEYS = ["ps-utang-manual", "ps-utang-due", "ps-utang-term"];
  var ORDER = ["pos_customers", "pos_sales", "pos_utang_entries", "pos_utang_payments", "pos_sale_state", "pos_log", "pos_settings", "pos_products", "pos_stock_moves"];
  var CONF = { pos_sale_state: "store_id,sale_id", pos_settings: "store_id,key" };
  var timer = null, flushing = false, ticking = false, again = false, fresh = true, lastSig = null, lastErr = "";

  function hash(s) {
    var h1 = 0xdeadbeef, h2 = 0x41c6ce57, i, c;
    for (i = 0; i < s.length; i++) {
      c = s.charCodeAt(i);
      h1 = Math.imul(h1 ^ c, 2654435761);
      h2 = Math.imul(h2 ^ c, 1597334677);
    }
    h1 = Math.imul(h1 ^ (h1 >>> 16), 2246822507) ^ Math.imul(h2 ^ (h2 >>> 13), 3266489909);
    h2 = Math.imul(h2 ^ (h2 >>> 16), 2246822507) ^ Math.imul(h1 ^ (h1 >>> 13), 3266489909);
    return (h2 >>> 0).toString(36) + (h1 >>> 0).toString(36) + s.length.toString(36);
  }
  function pj(v, d) { try { var o = JSON.parse(v); return o == null ? d : o; } catch (e) { return d; } }
  function obj(o) { return o && typeof o === "object" ? o : {}; }

  /* ---------- step 9: products and stock ---------- */
  var STK = "pos-sync-stk", SRV = "pos-sync-srv";
  function r2(n) { return Math.round((Number(n) || 0) * 100) / 100; }
  function vkey(v) { return v.color + "|" + v.size; }
  /* stock places of a product: one per variant, or one for the product itself */
  function slots(p) {
    if (Array.isArray(p.variants) && p.variants.length) return p.variants.map(function (v) { return { k: p.id + "|" + vkey(v), v: vkey(v), o: v }; });
    return [{ k: p.id + "|", v: "", o: p }];
  }
  /* product details without the counts: stock is synced as changes, never overwritten */
  function bare(p) {
    var d = Object.assign({}, p);
    delete d.stock;
    if (Array.isArray(d.variants)) d.variants = d.variants.map(function (v) { var c = Object.assign({}, v); delete c.stock; return c; });
    return d;
  }
  /* returns, voids and exchanges get an id made from the sale itself, so the same
     action done on two devices is counted only once */
  var RET = "pos-sync-ret";
  function saleState() {
    var D = window.__DB, x = obj(D.x), lid = (D.store && D.store.id) || "";
    var R = obj(pj(x["ps-returns-" + lid], {})), A = obj(obj(pj(x["ps-exchanges-" + lid], {})).added), out = {}, ids = {};
    Object.keys(R).concat(Object.keys(A)).forEach(function (i) { ids[i] = 1; });
    Object.keys(ids).forEach(function (i) { out[i] = { r: R[i] || [], a: (A[i] || []).length }; });
    return { map: out, added: A, rev: pj(x["ps-return-reversals-" + lid], []) };
  }
  function saleDiff(put, last) {
    var seen = lsGet(RET), now = saleState(), D = window.__DB, ch = false;
    if (!seen) { lsPut(RET, now.map); return false; }
    Object.keys(now.map).forEach(function (sid) {
      var s = (D.sales || []).find(function (z) { return z.id === sid; });
      if (!s) return;
      var cur = now.map[sid], old = seen[sid] || { r: [], a: 0 }, tag = [];
      var added = now.added[sid] || [], all = (s.items || []).concat(added);
      var n = (Array.isArray(now.rev) ? now.rev : []).filter(function (v) { return v.sale_id === sid; }).length;
      var money = 0, moved = false, before = 0, after = 0;
      function move(id, key, delta) {
        var at = key.indexOf("|");
        put({ k: "pos_stock_moves|" + id, t: "pos_stock_moves", row: { id: id, product_id: key.slice(0, at), variant: key.slice(at + 1), delta: delta }, v: id, n: 0 });
        last[key] = r2(last[key] + delta); ch = true;
      }
      function slot(it) {
        var p = (D.products || []).find(function (z) { return z.id === it.product_id; });
        return p ? p.id + "|" + (Array.isArray(p.variants) && p.variants.length ? it.variant || "" : "") : "";
      }
      all.forEach(function (it, i) {
        var was = Number(old.r[i]) || 0, is = Number(cur.r[i]) || 0, k = slot(it);
        before += was; after += is;
        if (is !== was) {
          money += (is - was) * it.price; moved = true; tag.push(i + "." + was + "." + is);
          if (k && last[k] !== undefined) move("sr:" + sid + ":" + i + ":" + was + ":" + is + ":" + n, k, r2(is - was));
        }
        if (i >= s.items.length + old.a) {
          money -= it.qty * it.price; moved = true; tag.push(i + "+" + it.product_id + "x" + it.qty);
          if (k && last[k] !== undefined) move("se:" + sid + ":" + i + ":" + it.product_id + ":" + it.qty + ":" + n, k, r2(-it.qty));
        }
      });
      var uk = "utang:" + s.customer_id + "|";
      if (moved && s.method === "Utang" && !s.paid && last[uk] !== undefined) {
        if (s.voided && !added.length && before === 0) money = s.total;
        var cut = r2(Math.min(money, last[uk]));
        if (cut) move("su:" + sid + ":" + tag.join(",") + ":" + n, uk, -cut);
      }
    });
    lsPut(RET, now.map);
    return ch;
  }
  var RM = "pos-sync-rm";
  function removalState() {
    var x = obj(window.__DB.x), led = pj(x["ps-utang-ledger"], []), log = pj(x["ps-utang-removals"], []);
    return {
      e: (Array.isArray(led) ? led : []).map(function (e) { return [e.id, String(e.cid)]; }),
      l: (Array.isArray(log) ? log : []).map(function (v) { return { k: v.cid + ":" + v.at + ":" + v.amt, cid: String(v.cid), amt: Number(v.amt) || 0 }; })
    };
  }
  function removalDiff(put, last) {
    var seen = lsGet(RM), now = removalState(), ch = false, had = {}, have = {};
    if (seen) {
      seen.l.forEach(function (v) { had[v.k] = 1; });
      now.e.forEach(function (e) { have[e[0]] = 1; });
      now.l.forEach(function (v) {
        var slot = "utang:" + v.cid + "|";
        if (had[v.k] || last[slot] === undefined) return;
        var gone = seen.e.filter(function (e) { return e[1] === v.cid && !have[e[0]]; })[0];
        if (gone) have[gone[0]] = 1;
        var cut = r2(Math.min(v.amt, last[slot]));
        if (!cut) return;
        var id = gone ? "rm:" + gone[0] : "rm:" + v.cid + ":" + last[slot] + ":" + v.amt;
        put({ k: "pos_stock_moves|" + id, t: "pos_stock_moves", row: { id: id, product_id: "utang:" + v.cid, variant: "", delta: -cut }, v: id, n: 0 });
        last[slot] = r2(last[slot] - cut); ch = true;
      });
    }
    lsPut(RM, now);
    return ch;
  }

  /* two devices edited the same product or returned on the same sale: combine before sending */
  var PB = "pos-sync-pbase", PP = "pos-sync-ppatch";
  function cloneData(v) { return v === undefined ? undefined : JSON.parse(JSON.stringify(v)); }
  function productChanges(before, after) {
    var a = bare(before), b = bare(after), out = {}, keys = Object.assign({}, a, b);
    Object.keys(keys).forEach(function (f) {
      var ah = Object.prototype.hasOwnProperty.call(a, f), bh = Object.prototype.hasOwnProperty.call(b, f);
      if (ah === bh && cj(a[f]) === cj(b[f])) return;
      out[f] = bh ? { v: cloneData(b[f]), d: false } : { d: true };
    });
    return out;
  }
  function trackProductChanges(before, after) {
    var patches = obj(lsGet(PP)), old = {}, next = Array.isArray(after) ? after : [];
    (Array.isArray(before) ? before : []).forEach(function (p) { if (p && p.id) old[p.id] = p; });
    next.forEach(function (p) {
      if (!p || !p.id || !old[p.id]) return;
      var changes = productChanges(old[p.id], p), fields = Object.keys(changes);
      if (!fields.length) return;
      var k = "pos_products|" + p.id, saved = obj(patches[k]);
      fields.forEach(function (f) { saved[f] = changes[f]; });
      patches[k] = saved;
    });
    lsPut(PP, patches);
  }
  function applyProductPatch(data, patch) {
    var out = cloneData(data || {});
    Object.keys(patch || {}).forEach(function (f) {
      var change = patch[f];
      if (!change || change.d) delete out[f];
      else out[f] = cloneData(change.v);
    });
    return out;
  }
  function productPatchMatches(data, patch) {
    return Object.keys(patch || {}).every(function (f) {
      var change = patch[f], has = Object.prototype.hasOwnProperty.call(data || {}, f);
      return change && change.d ? !has : !!change && has && cj(data[f]) === cj(change.v);
    });
  }
  function mergeFields(base, mine, theirs) {
    var out = Object.assign({}, theirs);
    Object.keys(Object.assign({}, base, mine)).forEach(function (f) {
      if (cj(mine[f]) === cj(base[f])) return;
      if (mine[f] === undefined) delete out[f]; else out[f] = mine[f];
    });
    return out;
  }
  function mergeQty(base, mine, theirs) {
    var out = [], n = Math.max((base || []).length, (mine || []).length, (theirs || []).length);
    for (var i = 0; i < n; i++) {
      var b = Number((base || [])[i]) || 0, m = Number((mine || [])[i]) || 0, t = Number((theirs || [])[i]) || 0;
      out.push(m === t ? m : m === b ? t : t === b ? m : r2(t + m - b));
    }
    return out;
  }
  function mergeState(base, mine, theirs, sid) {
    var out = mergeFields(base, mine, theirs), D = window.__DB;
    if (mine.returns || theirs.returns) out.returns = mergeQty(base.returns, mine.returns, theirs.returns);
    if (mine.out || theirs.out) out.out = mergeQty(base.out, mine.out, theirs.out);
    ["events", "added"].forEach(function (f) {
      if (!mine[f] && !theirs[f]) return;
      var list = (theirs[f] || []).slice(), had = {};
      list.concat(base[f] || []).forEach(function (v) { had[v.id || cj(v)] = 1; });
      (mine[f] || []).forEach(function (v) { if (!had[v.id || cj(v)]) list.push(v); });
      out[f] = list;
    });
    /* never return more than was sold: take the extra back out of stock and utang */
    var s = (D.sales || []).find(function (z) { return z.id === sid; });
    if (s && out.returns) {
      var all = (s.items || []).concat(out.added || []), q = queue.get();
      out.returns.forEach(function (v, i) {
        var it = all[i], extra = it ? r2(v - it.qty) : 0;
        if (!(extra > 0)) return;
        out.returns[i] = it.qty;
        function fix(id, pid, variant, delta) {
          if (!q.some(function (e) { return e.row.id === id; })) q.push({ k: "pos_stock_moves|" + id, t: "pos_stock_moves", row: { id: id, product_id: pid, variant: variant, delta: delta }, v: id, n: 0 });
        }
        fix("cap:" + sid + ":" + i + ":" + v, it.product_id, it.variant || "", -extra);
        if (s.method === "Utang" && !s.paid) fix("capu:" + sid + ":" + i + ":" + v, "utang:" + s.customer_id, "", r2(extra * it.price));
      });
      queue.set(q);
    }
    return out;
  }
  async function premerge(a) {
    await premergeBalance(a);
    await premergeLists(a);
    var tables = ["pos_products", "pos_sale_state"];
    for (var n = 0; n < tables.length; n++) {
      var t = tables[n], pk = PKC[t] || "id";
      var ids = queue.get().filter(function (it) { return it.t === t && !it.row.deleted; }).map(function (it) { return it.row[pk]; }).slice(0, CHUNK);
      if (!ids.length) continue;
      var r = await api("GET", t + "?select=*&store_id=eq." + encodeURIComponent(a.sid) + "&" + pk + "=in.(" + ids.map(function (i) { return encodeURIComponent('"' + i + '"'); }).join(",") + ")");
      if (!r.ok) throw new Error(await errText(r));
      var rows = await r.json();
      diffIfChanged();
      var base = obj(lsGet(PB)), mergedRows = [];
      rows.forEach(function (row) {
        var id = row[pk], k = t + "|" + id;
        var it = queue.get().filter(function (e) { return e.k === k; })[0];
        if (!it || it.row.deleted || row.deleted || !row.data) return;
        var b = base[k], patch = t === "pos_products" ? obj(obj(lsGet(PP))[k]) : null;
        if (!b && t === "pos_products" && !Object.keys(patch).length) return;
        var data;
        if (t === "pos_products") {
          data = b ? mergeFields(b, it.row.data, row.data) : Object.assign({}, row.data);
          if (Object.keys(patch).length) data = applyProductPatch(data, patch);
        } else data = mergeState(b || {}, it.row.data, row.data, id);
        if (cj(data) === cj(it.row.data)) return;
        var q = queue.get();
        q.forEach(function (e) { if (e.k === k) e.row.data = data; });
        queue.set(q);
        var out = { data: data, deleted: false };
        out[pk] = id;
        mergedRows.push(out);
      });
      if (mergedRows.length) {
        var got = {};
        got[t] = mergedRows;
        var mine = queue.get();
        queue.set(mine.filter(function (e) { return e.t !== t; }));
        try { applyRows(got); } finally {
          var added = queue.get();
          queue.set(mine.concat(added.filter(function (e) { return !mine.some(function (m) { return m.k === e.k; }); })));
        }
        lastSig = null;
        try { window.__DB.__syncSave(); } catch (e) {}
        refreshWant = true; rtries = 0;
        tryRefresh();
      }
    }
  }
  /* what both sides agree on, used as the starting point of the next combine */
  function keepBase() {
    var base = obj(lsGet(PB)), pend = {};
    queue.get().forEach(function (it) { pend[it.k] = 1; });
    snapshot().forEach(function (s) { if (!pend[s.k] && (s.t === "pos_products" || s.t === "pos_sale_state")) base[s.k] = s.row.data; });
    lsPut(PB, base);
  }

  /* ---------- Load, Cash In, Cash Out ---------- */
  var SVK = "pos-sync-svc", SVSET = "svc-prices", WALLETS = ["load", "gcash"];
  function svcGet() { var s = obj(window.__DB.x).svc; return s && Array.isArray(s.tx) ? s : null; }
  function svcMake() {
    var x = window.__DB.x || (window.__DB.x = {});
    if (!svcGet()) {
      var t = function () { return [{ up: 100, earn: 5 }, { up: 200, earn: 10 }, { up: 500, earn: 15 }]; };
      x.svc = { load: 1000, gcash: 500, prices: { same: true, load: t(), cashIn: t(), cashOut: t() }, tx: [] };
    }
    return x.svc;
  }
  /* a device that never used this keeps quiet, so its starting numbers do not win */
  function svcReal(s) {
    var srv = obj(lsGet(SRV));
    return !!(s.tx.length || (s.voided || []).length || s.load !== 1000 || s.gcash !== 500 || srv["svc:load|"] !== undefined);
  }
  function svcEffect(t) {
    var a = Number(t.amount) || 0;
    if (t.mode === "load") return { load: -a, gcash: t.method === "GCash" ? a : 0 };
    return { load: 0, gcash: t.mode === "cashIn" ? -a : a };
  }
  function svcDiff(put, last) {
    var s = meta.get().sv && svcGet();
    if (!s) return false;
    var seen = lsGet(SVK), voided = s.voided || [], ch = false;
    function move(id, w, delta, extra) {
      put(Object.assign({ k: "pos_stock_moves|" + id, t: "pos_stock_moves", row: { id: id, product_id: "svc:" + w, variant: "", delta: delta }, v: id, n: 0 }, extra));
      ch = true;
    }
    if (!seen) {
      if (!svcReal(s)) return false;
      seen = { t: {}, v: {} };
      s.tx.forEach(function (t) { seen.t[t.at] = 1; });
      voided.forEach(function (t) { seen.t[t.at] = 1; seen.v[t.at] = 1; });
      if (obj(lsGet(SRV))["svc:load|"] === undefined) WALLETS.forEach(function (w) {
        last["svc:" + w + "|"] = r2(s[w]);
        move("base:svc:" + w + "|", w, r2(s[w]));
      });
    }
    /* fixed ids per transaction, so a void done on two devices counts once */
    function count(t, sign, pre) {
      var e = svcEffect(t);
      WALLETS.forEach(function (w) {
        var k = "svc:" + w + "|", d = r2(sign * e[w]);
        if (!d || last[k] === undefined) return;
        move(pre + t.at + ":" + w, w, d, { when: pre === "svc:" ? t.at : t.voidedAt });
        last[k] = r2(last[k] + d);
      });
    }
    s.tx.concat(voided).forEach(function (t) { if (!seen.t[t.at]) { seen.t[t.at] = 1; count(t, 1, "svc:"); ch = true; } });
    voided.forEach(function (t) { if (!seen.v[t.at]) { seen.v[t.at] = 1; count(t, -1, "svcv:"); ch = true; } });
    /* anything else that changed a balance (top up or correction) */
    WALLETS.forEach(function (w) {
      var k = "svc:" + w + "|", now = r2(s[w]);
      if (last[k] === undefined) return;
      var log = balLog().filter(function (v) { return v.wallet === w; });
      var mine = log.filter(function (v) { return !seen.a || !seen.a[w + ":" + v.at]; }).sort(byAt).pop();
      /* a correction counts even when the number ends up unchanged */
      if (last[k] === now && !(mine && seen.a)) return;
      var id = mine ? "adj:" + w + ":" + mine.at : "m:" + Date.now().toString(36) + Math.random().toString(36).slice(2, 8);
      move(id, w, r2(now - last[k]), mine ? { adj: { w: w, at: mine.at, to: mine.to } } : null);
      if (mine) { seen.own = seen.own || {}; seen.own[w + ":" + mine.at] = 1; }
      last[k] = now;
    });
    seen.a = seen.a || {};
    balLog().forEach(function (v) { seen.a[v.wallet + ":" + v.at] = 1; });
    lsPut(SVK, seen);
    return ch;
  }
  function balLog() {
    var D = window.__DB, a = pj(obj(D.x)["ps-svc-balance-log-" + ((D.store && D.store.id) || "")], []);
    return Array.isArray(a) ? a : [];
  }
  /* A corrected balance already counts everything made before it, on either device.
     So older transactions that sync late add nothing, and a correction lands on
     "the counted amount plus whatever happened after it". Needs correct device clocks. */
  async function premergeBalance(a) {
    function mine(it) { return it.t === "pos_stock_moves" && String(it.row.product_id).indexOf("svc:") === 0 && String(it.row.id).indexOf("base:") !== 0; }
    if (!queue.get().some(mine)) return;
    async function get(path) {
      var res = await api("GET", path);
      if (!res.ok) throw new Error(await errText(res));
      return res.json();
    }
    var at = "&store_id=eq." + encodeURIComponent(a.sid);
    var bal = (await get("pos_log?select=*" + at + "&kind=eq.svcbal&order=created_at.desc&limit=500"))
      .filter(function (r) { return r.kind === "svcbal" && r.data; }).map(function (r) { return r.data; });
    var own = obj(obj(lsGet(SVK)).own), q = queue.get(), ms = function (v) { return Date.parse(v) || 0; };
    q.forEach(function (it) {
      if (!mine(it) || !it.when) return;
      var w = it.row.product_id.slice(4);
      if (bal.some(function (v) { return v.wallet === w && !own[w + ":" + v.at] && ms(v.at) > ms(it.when); })) it.row.delta = 0;
    });
    for (var n = 0; n < WALLETS.length; n++) {
      var w = WALLETS[n];
      var adj = q.filter(function (it) { return mine(it) && it.adj && it.adj.w === w; }).sort(function (x, y) { return ms(x.adj.at) - ms(y.adj.at); });
      if (!adj.length) continue;
      var last = adj.pop(), m = last.adj;
      adj.forEach(function (it) { it.row.delta = 0; });
      if (bal.some(function (v) { return v.wallet === w && v.at !== m.at && ms(v.at) > ms(m.at); })) { last.row.delta = 0; continue; }
      var stock = (await get("pos_stock?select=*" + at + "&product_id=eq." + encodeURIComponent("svc:" + w)))
        .filter(function (r) { return r.product_id === "svc:" + w; })[0];
      if (!stock) continue;
      var since = new Date(ms(m.at) - 86400000).toISOString();
      var rows = await get("pos_log?select=*" + at + "&kind=in.(svc,svcvoid)&created_at=gte." + encodeURIComponent(since) + "&order=created_at.desc&limit=1000");
      var s = svcMake(), events = {};
      function add(t, isVoid) {
        var when = isVoid ? t.voidedAt : t.at;
        if (ms(when) > ms(m.at)) events[(isVoid ? "v" : "t") + t.at] = (isVoid ? -1 : 1) * svcEffect(t)[w];
      }
      rows.forEach(function (r) { if (r.data && (r.kind === "svc" || r.kind === "svcvoid")) add(r.data, r.kind === "svcvoid"); });
      s.tx.concat(s.voided || []).forEach(function (t) { add(t, false); });
      (s.voided || []).forEach(function (t) { add(t, true); });
      var want = Number(m.to) + Object.keys(events).reduce(function (sum, k) { return sum + events[k]; }, 0);
      var pending = q.reduce(function (sum, it) { return mine(it) && it !== last && it.row.product_id === "svc:" + w ? sum + it.row.delta : sum; }, 0);
      last.row.delta = r2(want - Number(stock.qty) - pending);
    }
    queue.set(q);
  }

  /* same list changed on two devices: keep both sets of changes */
  var LB = "pos-sync-lbase";
  function mergeItems(base, mine, theirs) {
    function key(v) { return v && typeof v === "object" ? String(v.name !== undefined ? v.name : v.up) : String(v); }
    function map(a) { var m = {}; (a || []).forEach(function (v) { m[key(v)] = v; }); return m; }
    var b = map(base), m = map(mine), t = map(theirs), out = [];
    (theirs || []).forEach(function (v) {
      var k = key(v);
      if (b[k] !== undefined && m[k] === undefined) return;
      out.push(m[k] !== undefined && cj(m[k]) !== cj(b[k]) ? m[k] : v);
    });
    (mine || []).forEach(function (v) { var k = key(v); if (t[k] === undefined && (b[k] === undefined || cj(v) !== cj(b[k]))) out.push(v); });
    return out;
  }
  /* the starting price list, the common starting point before any was synced */
  function defPrices() {
    var t = function () { return [{ up: 100, earn: 5 }, { up: 200, earn: 10 }, { up: 500, earn: 15 }]; };
    return { same: true, load: t(), cashIn: t(), cashOut: t() };
  }
  /* price rows: a changed "up to" amount is still the same row */
  function mergeTiers(base, mine, theirs) {
    var b = (base || []).slice().sort(function (x, y) { return x.up - y.up; });
    function side(list) {
      var left = (list || []).slice(), at = {};
      function take(i, fits) { for (var j = 0; j < left.length; j++) if (fits(left[j].up)) { at[i] = left.splice(j, 1)[0]; return; } }
      b.forEach(function (r, i) { take(i, function (u) { return u === r.up; }); });
      b.forEach(function (r, i) {
        if (!at[i]) take(i, function (u) { return (!i || u > b[i - 1].up) && (i === b.length - 1 || u < b[i + 1].up); });
      });
      return { at: at, added: left };
    }
    var m = side(mine), t = side(theirs), out = {};
    function put(r) { if (r) out[r.up] = r; }
    t.added.forEach(put);
    b.forEach(function (r, i) { put(cj(m.at[i]) !== cj(r) ? m.at[i] : t.at[i]); });
    m.added.forEach(put);
    return Object.keys(out).map(function (k) { return out[k]; }).sort(function (x, y) { return x.up - y.up; });
  }
  function mergePrices(base, mine, theirs) {
    var b = base || defPrices(), out = mergeFields(b, mine, theirs);
    ["load", "cashIn", "cashOut"].forEach(function (f) {
      out[f] = mergeTiers(b[f], mine[f], theirs[f]);
    });
    return out;
  }
  /* every closed day, by date; ps-eod keeps the newest one */
  function keepDay(x, lid, v) {
    var k = "ps-eod-days-" + lid, days = obj(pj(x[k], {}));
    if (cj(days[v.date]) === cj(v)) return false;
    days[v.date] = v; x[k] = JSON.stringify(days);
    return true;
  }
  function mergeEod(base, mine, theirs) {
    var out = mergeFields(base || { cash0: "", g0: "", cashN: "", gN: "" }, mine, theirs);
    var b = base || { cash0: "", g0: "" };
    [["cash0", "cashN", "cash"], ["g0", "gN", "gcash"]].forEach(function (k) {
      /* only the other device entered the opening amount: keep its expected total */
      if (!out[k[1]] && mine[k[0]] === b[k[0]] && theirs[k[0]] !== b[k[0]] && theirs[k[2]] !== undefined) out[k[2]] = theirs[k[2]];
    });
    if (out.cashN !== "" && out.cashN !== undefined) out.cash = out.cashN;
    if (out.gN !== "" && out.gN !== undefined) out.gcash = out.gN;
    return out;
  }
  async function premergeLists(a) {
    var lid = localStoreId(), keys = setupKeys(lid);
    function waiting(it) { return it.t === "pos_settings" && (keys.indexOf(it.row.key) >= 0 || it.row.key === SVSET || it.row.key.indexOf("eod:") === 0); }
    if (!queue.get().some(waiting)) return;
    var rows = await fetchRows("pos_settings", a, null), q = queue.get(), x = window.__DB.x, base = obj(lsGet(LB)), ch = false;
    q.forEach(function (it) {
      if (!waiting(it)) return;
      var k = it.row.key, srv = rows.filter(function (r) { return r.key === k; })[0];
      if (!srv || !srv.value || typeof srv.value !== "object") return;
      var now, out;
      if (k === SVSET) {
        var sv = svcMake();
        now = cloneData(sv.prices);
        out = mergePrices(base[k], now, srv.value);
      } else if (k.indexOf("eod:") === 0) {
        now = it.row.value;
        out = mergeEod(base[k], now, srv.value);
      } else {
        if (!Array.isArray(srv.value)) return;
        now = pj(setupRead(x, k), it.row.value);
        out = mergeItems(base[k], now, srv.value);
      }
      it.row.value = out;
      base[k] = srv.value;
      if (cj(out) === cj(now)) return;
      if (k === SVSET) Object.assign(svcMake().prices, out);
      else if (k === HID) localStorage.setItem(HID, JSON.stringify(out));
      else if (k.indexOf("eod:") === 0) {
        var ek = "ps-eod-" + lid;
        keepDay(x, lid, out);
        if (obj(pj(x[ek], {})).date === out.date) x[ek] = JSON.stringify(out);
      } else x[k] = JSON.stringify(out);
      ch = true;
    });
    queue.set(q);
    lsPut(LB, base);
    if (ch) {
      try { window.__DB.__syncSave(); } catch (e) {}
      lastSig = null; refreshWant = true; rtries = 0;
      tryRefresh();
    }
  }

  /* transactions and voids made on the other device */
  function svcMerge(rows) {
    var list = rows.filter(function (r) { return (r.kind === "svc" || r.kind === "svcvoid") && r.data && r.data.at; });
    if (!list.length) return false;
    var s = svcMake(), seen = lsGet(SVK), ch = false;
    var voided = s.voided || (s.voided = []);
    function find(a, at) { for (var i = 0; i < a.length; i++) if (a[i].at === at) return i; return -1; }
    function numbered(d) {
      var t = Object.assign({}, d), used = s.tx.concat(voided);
      var max = used.reduce(function (m, z) { return Math.max(m, z.n || 0); }, s.seq || 0);
      if (!t.d && used.some(function (z) { return !z.d && z.n === t.n; })) t.n = max + 1;
      s.seq = Math.max(max, t.n || 0);
      return t;
    }
    list.sort(function (a, b) { return (a.kind === "svc" ? 0 : 1) - (b.kind === "svc" ? 0 : 1); });
    list.forEach(function (r) {
      var at = r.data.at;
      if (r.kind === "svc") {
        if (find(s.tx, at) < 0 && find(voided, at) < 0) { s.tx.push(numbered(r.data)); ch = true; }
        if (seen) seen.t[at] = 1;
      } else {
        if (find(voided, at) < 0) {
          var i = find(s.tx, at), t = i >= 0 ? s.tx.splice(i, 1)[0] : numbered(r.data);
          t.voidedAt = r.data.voidedAt;
          voided.push(t); ch = true;
        }
        if (seen) { seen.t[at] = 1; seen.v[at] = 1; }
      }
    });
    if (ch) s.tx.sort(byAt);
    if (seen) lsPut(SVK, seen);
    return ch;
  }

  function stockDiff(put) {
    var last = obj(lsGet(STK)), ch = saleDiff(put, last);
    if (removalDiff(put, last)) ch = true;
    if (svcDiff(put, last)) ch = true;
    (window.__DB.products || []).forEach(function (p) {
      if (!p || !p.id) return;
      slots(p).forEach(function (z) {
        var now = r2(z.o.stock), first = last[z.k] === undefined;
        if (!first && last[z.k] === now) return;
        /* the first count uses a fixed id, so only one device's starting stock is kept */
        var id = first ? "base:" + z.k : "m:" + Date.now().toString(36) + Math.random().toString(36).slice(2, 8);
        put({ k: "pos_stock_moves|" + id, t: "pos_stock_moves", row: { id: id, product_id: String(p.id), variant: z.v, delta: first ? now : r2(now - last[z.k]) }, v: id, n: 0 });
        last[z.k] = now; ch = true;
      });
    });
    /* utang balances travel as changes too, so two devices never overwrite each other */
    (window.__DB.customers || []).forEach(function (c) {
      if (!c || !c.id) return;
      var k = "utang:" + c.id + "|", now = r2(c.utang), first = last[k] === undefined;
      if (!first && last[k] === now) return;
      var id = first ? "base:" + k : "m:" + Date.now().toString(36) + Math.random().toString(36).slice(2, 8);
      put({ k: "pos_stock_moves|" + id, t: "pos_stock_moves", row: { id: id, product_id: "utang:" + c.id, variant: "", delta: first ? now : r2(now - last[k]) }, v: id, n: 0 });
      last[k] = now; ch = true;
    });
    if (ch) lsPut(STK, last);
    return ch;
  }
  /* server count + changes still waiting to be sent */
  function applyStock(rows) {
    var srv = obj(lsGet(SRV)), last = obj(lsGet(STK)), pend = {}, ch = false;
    rows.forEach(function (r) { srv[r.product_id + "|" + r.variant] = Number(r.qty); });
    queue.get().forEach(function (it) {
      if (it.t !== "pos_stock_moves" || String(it.row.id).indexOf("base:") === 0) return;
      var k = it.row.product_id + "|" + it.row.variant;
      pend[k] = (pend[k] || 0) + it.row.delta;
    });
    (window.__DB.products || []).forEach(function (p) {
      var hit = false;
      slots(p).forEach(function (z) {
        if (srv[z.k] === undefined) return;
        var n = r2(srv[z.k] + (pend[z.k] || 0));
        hit = true; last[z.k] = n;
        if (z.o.stock !== n) { z.o.stock = n; ch = true; }
      });
      if (hit && Array.isArray(p.variants) && p.variants.length) p.stock = r2(p.variants.reduce(function (a, v) { return a + (Number(v.stock) || 0); }, 0));
    });
    (window.__DB.customers || []).forEach(function (c) {
      var k = "utang:" + c.id + "|";
      if (srv[k] === undefined) return;
      var n = Math.max(0, r2(srv[k] + (pend[k] || 0)));
      last[k] = n;
      if (c.utang !== n) { c.utang = n; ch = true; }
    });
    WALLETS.forEach(function (w) {
      var k = "svc:" + w + "|";
      if (srv[k] === undefined) return;
      var n = r2(srv[k] + (pend[k] || 0)), s = svcMake();
      last[k] = n;
      if (s[w] !== n) { s[w] = n; ch = true; }
    });
    /* both devices collected the same utang: bring a balance below zero back to zero, once */
    rows.forEach(function (r) {
      if (String(r.product_id).indexOf("utang:") !== 0 || !(Number(r.qty) < 0) || pend[r.product_id + "|"]) return;
      var id = "fix:" + r.product_id + ":" + r.updated_at, q = queue.get();
      if (q.some(function (it) { return it.row.id === id; })) return;
      q.push({ k: "pos_stock_moves|" + id, t: "pos_stock_moves", row: { id: id, product_id: r.product_id, variant: "", delta: r2(-r.qty) }, v: id, n: 0 });
      queue.set(q);
      schedule();
    });
    lsPut(SRV, srv); lsPut(STK, last);
    /* what is on screen now is already counted */
    lsPut(RET, saleState().map);
    lsPut(RM, removalState());
    return ch;
  }
  function mergeProducts(list, pend, touched) {
    var arr = window.__DB.products, ch = false, patches = obj(lsGet(PP));
    list.forEach(function (r) {
      var k = "pos_products|" + r.id;
      if (pend[k]) return;
      touched[k] = 1;
      var i = arr.findIndex(function (p) { return p && p.id === r.id; });
      if (r.deleted) { if (i >= 0) { arr.splice(i, 1); ch = true; } return; }
      if (!r.data || !r.data.id) return;
      var cur = i >= 0 ? arr[i] : null, patch = obj(patches[k]);
      if (Object.keys(patch).length && productPatchMatches(r.data, patch)) {
        delete patches[k]; lsPut(PP, patches); patch = {};
      }
      var incoming = Object.keys(patch).length ? applyProductPatch(r.data, patch) : r.data;
      if (cur && cj(bare(cur)) === cj(incoming)) return;
      var n = JSON.parse(JSON.stringify(incoming)), old = {};
      if (cur && Array.isArray(cur.variants)) cur.variants.forEach(function (v) { old[vkey(v)] = v.stock; });
      if (Array.isArray(n.variants)) n.variants.forEach(function (v) { v.stock = old[vkey(v)] || 0; });
      n.stock = cur ? cur.stock : 0;
      if (!cur) {
        /* came from another device: its starting count is not ours to send */
        var last = obj(lsGet(STK));
        slots(n).forEach(function (z) { z.o.stock = z.o.stock || 0; last[z.k] = z.o.stock; });
        lsPut(STK, last);
      }
      if (cur) { Object.keys(cur).forEach(function (f) { if (!(f in n)) delete cur[f]; }); Object.assign(cur, n); }
      else arr.push(n);
      ch = true;
    });
    return ch;
  }

  /* a device syncing for the first time must not upload the app's untouched sample records */
  function dropSamples() {
    var D = window.__DB, S = window.__posSeed, n = 0;
    if (!S) return false;
    function drop(arr, seed, same) {
      for (var i = arr.length - 1; i >= 0; i--) {
        var o = arr[i];
        if (seed.some(function (s) { return s.id === o.id && same(o, s); })) { arr.splice(i, 1); n++; }
      }
    }
    var real = D.sales.some(function (o) { return !S.sales.some(function (s) { return s.id === o.id; }); });
    drop(D.sales, S.sales, function (o, s) { return o.ref === s.ref && o.total === s.total; });
    if (!real) {
      drop(D.products, S.products, function (o, s) { return o.name === s.name && o.price === s.price && o.cost === s.cost; });
      drop(D.customers, S.customers, function (o, s) { return o.name === s.name && o.utang === s.utang; });
    }
    return n > 0;
  }

  /* everything that must exist online, as rows without store_id (added when sending) */
  function snapshot() {
    var D = window.__DB, out = [];
    if (!D) return out;
    function add(t, id, row) { out.push({ k: t + "|" + id, t: t, row: row }); }
    (D.customers || []).forEach(function (c) {
      if (c && c.id) add("pos_customers", c.id, { id: c.id, data: c, deleted: false });
    });
    (D.sales || []).forEach(function (s) {
      if (s && s.id) add("pos_sales", s.id, { id: s.id, data: s, deleted: false });
    });
    if (meta.get().p9) (D.products || []).forEach(function (p) {
      if (p && p.id) add("pos_products", p.id, { id: p.id, data: bare(p), deleted: false });
    });
    var x = obj(D.x), lid = (D.store && D.store.id) || "";
    var led = pj(x["ps-utang-ledger"], []);
    if (!Array.isArray(led)) led = [];
    led.forEach(function (e) {
      if (!e || !e.id) return;
      var d = {}, k;
      for (k in e) if (k !== "payments" && k !== "waivers") d[k] = e[k];
      add("pos_utang_entries", e.id, { id: e.id, customer_id: e.cid == null ? null : String(e.cid), data: d, deleted: false });
      (Array.isArray(e.payments) ? e.payments : []).forEach(function (p) {
        if (!p) return;
        var id = e.id + ":p:" + p.at + ":" + p.amount + ":" + (p.fee_paid || 0);
        add("pos_utang_payments", id, { id: id, entry_id: e.id, kind: "payment", data: p, deleted: false });
      });
      (Array.isArray(e.waivers) ? e.waivers : []).forEach(function (w) {
        if (!w) return;
        var id = e.id + ":w:" + w.periodIndex + ":" + w.at;
        add("pos_utang_payments", id, { id: id, entry_id: e.id, kind: "waiver", data: w, deleted: false });
      });
    });
    var R = obj(pj(x["ps-returns-" + lid], {})), EV = obj(pj(x["ps-return-events-" + lid], {})),
        V = obj(pj(x["ps-voids-" + lid], {})), X = obj(pj(x["ps-exchanges-" + lid], {})), ids = {};
    [R, EV, V, X.added, X.out, X.reasons].forEach(function (m) {
      if (m && typeof m === "object") Object.keys(m).forEach(function (i) { ids[i] = 1; });
    });
    Object.keys(ids).forEach(function (i) {
      var d = {};
      if (R[i] !== undefined) d.returns = R[i];
      if (EV[i] !== undefined) d.events = EV[i];
      if (V[i] !== undefined) d.voids = V[i];
      if (obj(X.added)[i] !== undefined) d.added = X.added[i];
      if (obj(X.out)[i] !== undefined) d.out = X.out[i];
      if (obj(X.reasons)[i] !== undefined) d.reasons = X.reasons[i];
      add("pos_sale_state", i, { sale_id: i, data: d, deleted: false });
    });
    function logs(key, pre, kind, mk) {
      var a = pj(x[key], []);
      if (!Array.isArray(a)) return;
      a.forEach(function (v) {
        if (!v || typeof v !== "object") return;
        var id = pre + ":" + mk(v);
        add("pos_log", id, { id: id, kind: kind, data: v });
      });
    }
    logs("ps-collect-log", "cl", "collect", function (v) { return v.cid + ":" + v.at + ":" + v.amt + ":" + (v.feeAmt || 0); });
    logs("ps-utang-removals", "rm", "removal", function (v) { return v.cid + ":" + v.at + ":" + v.amt; });
    logs("ps-return-reversals-" + lid, "rv", "reversal", function (v) { return v.sale_id + ":" + v.return_id + ":" + v.at; });
    var sv = meta.get().sv && svcGet();
    if (sv) {
      sv.tx.concat(sv.voided || []).forEach(function (t) {
        var d = Object.assign({}, t);
        delete d.voidedAt;
        add("pos_log", "svc:" + t.at, { id: "svc:" + t.at, kind: "svc", data: d });
      });
      (sv.voided || []).forEach(function (t) {
        add("pos_log", "svcv:" + t.at, { id: "svcv:" + t.at, kind: "svcvoid", data: t });
      });
      if (sv.prices && (svcReal(sv) || cj(sv.prices) !== cj(defPrices()))) add("pos_settings", SVSET, { key: SVSET, value: sv.prices });
    }
    if (meta.get().v2) {
      logs("ps-expenses-" + lid, "ex", "expense", function (v) { return String(v.id); });
      logs("ps-svc-balance-log-" + lid, "sb", "svcbal", function (v) { return v.wallet + ":" + v.at; });
      var eod = pj(x["ps-eod-" + lid], null);
      var days = obj(pj(x["ps-eod-days-" + lid], {}));
      if (eod && eod.date) days[eod.date] = eod;
      Object.keys(days).forEach(function (d) { add("pos_settings", "eod:" + d, { key: "eod:" + d, value: days[d] }); });
    }
    if (meta.get().v3) setupKeys(lid).forEach(function (k) {
      var v = pj(setupRead(x, k), null);
      if (Array.isArray(v)) add("pos_settings", k, { key: k, value: v });
    });
    SETKEYS.forEach(function (k) {
      if (x[k] === undefined) return;
      var v = pj(x[k], x[k]);
      if (v === null || v === undefined) return;
      add("pos_settings", k, { key: k, value: v });
    });
    return out;
  }

  /* categories and favorites (hidden categories are kept outside the app data) */
  var HID = "ps-cat-hidden";
  function setupKeys(lid) { return ["ps-categories", "ps-cat-extra", HID, "ps-favs-" + lid]; }
  function setupRead(x, k) { return k === HID ? localStorage.getItem(k) : x[k]; }

  /* row that marks a removed record (soft delete) */
  function tomb(t, id) {
    if (t === "pos_sale_state") return { sale_id: id, data: {}, deleted: true };
    if (t === "pos_utang_entries") return { id: id, customer_id: null, data: {}, deleted: true };
    if (t === "pos_utang_payments") {
      var p = id.split(":");
      return { id: id, entry_id: p[0], kind: p[1] === "w" ? "waiver" : "payment", data: {}, deleted: true };
    }
    return { id: id, data: {}, deleted: true };
  }

  /* compare with what was already queued or sent; queue only what changed */
  function diff() {
    var snap = snapshot(), h = lsGet(HK) || {}, seen = {}, q = queue.get(), qi = {}, ch = false;
    q.forEach(function (it, i) { qi[it.k] = i; });
    function put(it) {
      if (qi[it.k] !== undefined) q[qi[it.k]] = it; else { qi[it.k] = q.length; q.push(it); }
    }
    snap.forEach(function (s) {
      var v = hash(JSON.stringify(s.row));
      seen[s.k] = 1;
      if (h[s.k] === v) return;
      h[s.k] = v; ch = true;
      put({ k: s.k, t: s.t, row: s.row, v: v, n: 0 });
    });
    Object.keys(h).forEach(function (k) {
      if (seen[k]) return;
      var i = k.indexOf("|"), t = k.slice(0, i), id = k.slice(i + 1);
      delete h[k]; ch = true;
      if (t === "pos_log" || t === "pos_settings") return;
      put({ k: k, t: t, row: tomb(t, id), v: "del", n: 0 });
    });
    if (meta.get().p9 && stockDiff(put)) ch = true;
    if (ch) { lsPut(HK, h); queue.set(q); }
  }

  function sig() {
    var D = window.__DB;
    try { return D.sig ? D.sig() : JSON.stringify([D.products, D.customers, D.sales, D.x]); } catch (e) { return String(Date.now()); }
  }
  function diffIfChanged() {
    var s = sig();
    if (s === lastSig) return;
    diff();
    lastSig = s;
  }

  function ack(items) {
    var m = {};
    items.forEach(function (it) { m[it.k] = it.v; });
    queue.set(queue.get().filter(function (it) { return m[it.k] !== it.v; }));
  }
  function ackAndClearPatches(items) {
    ack(items);
    var pending = {}, patches = obj(lsGet(PP)), products = window.__DB && window.__DB.products || [];
    queue.get().forEach(function (it) { pending[it.k] = 1; });
    items.forEach(function (it) {
      if (it.t !== "pos_products" || pending[it.k]) return;
      var cur = products.find(function (p) { return p && p.id === it.row.id; });
      if (it.row.deleted ? !cur : cur && cj(bare(cur)) === cj(it.row.data)) delete patches[it.k];
    });
    lsPut(PP, patches);
  }
  function bump(items) {
    var m = {};
    items.forEach(function (it) { m[it.k] = it.v; });
    queue.set(queue.get().map(function (it) {
      if (m[it.k] === it.v) it.n = (it.n || 0) + 1;
      return it;
    }));
  }
  function chunks(list) {
    var out = [], cur = [], bytes = 0;
    list.forEach(function (it) {
      var b = JSON.stringify(it.row).length;
      if (cur.length && (cur.length >= CHUNK || bytes + b > CHUNK_BYTES)) { out.push(cur); cur = []; bytes = 0; }
      cur.push(it); bytes += b;
    });
    if (cur.length) out.push(cur);
    return out;
  }
  function send(t, items, sid) {
    var body = items.map(function (it) {
      var r = { store_id: sid }, k;
      for (k in it.row) r[k] = it.row[k];
      return r;
    });
    var mode = t === "pos_log" || t === "pos_stock_moves" ? "resolution=ignore-duplicates" : "resolution=merge-duplicates";
    return api("POST", t + "?on_conflict=" + (CONF[t] || "store_id,id"), body, { Prefer: mode + ",return=minimal" });
  }
  async function errText(r) {
    var j = {};
    try { j = await r.json(); } catch (e) {}
    return String(j.message || r.status);
  }

  function report(e) {
    var q = queue.get(), stuck = q.filter(function (it) { return (it.n || 0) >= MAXTRY; }).length, wait = q.length - stuck;
    if (e) {
      if (e instanceof TypeError || !navigator.onLine) setStatus("waiting", "Waiting for internet" + (wait ? " (" + wait + " to send)" : ""));
      else setStatus("error", (e && e.message) || "Sync failed");
    } else if (stuck) setStatus("error", stuck + " change" + (stuck > 1 ? "s" : "") + " not sent" + (lastErr ? ": " + lastErr : ""));
    else if (wait) setStatus("waiting", wait + " to send");
    else setStatus("ready", "Synced");
  }

  /* send everything waiting in the queue, parents before children */
  async function flush(a) {
    if (flushing || !a) return;
    if (fresh) {
      fresh = false;
      var z = queue.get();
      z.forEach(function (it) { it.n = 0; });
      queue.set(z);
    }
    var todo = queue.get().filter(function (it) { return (it.n || 0) < MAXTRY; });
    if (!todo.length) { report(); return; }
    if (!navigator.onLine) { report(new Error("offline")); return; }
    flushing = true;
    setStatus("syncing", "Sending " + todo.length + " change" + (todo.length > 1 ? "s" : ""));
    var err = null;
    try {
      await premerge(a);
      todo = queue.get().filter(function (it) { return (it.n || 0) < MAXTRY; });
      var by = {};
      todo.forEach(function (it) { (by[it.t] = by[it.t] || []).push(it); });
      for (var i = 0; i < ORDER.length; i++) {
        var list = by[ORDER[i]];
        if (!list) continue;
        var parts = chunks(list);
        for (var j = 0; j < parts.length; j++) {
          var r = await send(ORDER[i], parts[j], a.sid);
          if (r.ok) {
            ackAndClearPatches(parts[j]);
            if (ORDER[i] === "pos_settings") {
              var lb = obj(lsGet(LB));
              parts[j].forEach(function (it) { if (it.row.value && typeof it.row.value === "object") lb[it.row.key] = it.row.value; });
              lsPut(LB, lb);
            }
            if (ORDER[i] === "pos_products" || ORDER[i] === "pos_sale_state") {
              var pb = obj(lsGet(PB));
              parts[j].forEach(function (it) { if (!it.row.deleted) pb[it.k] = it.row.data; });
              lsPut(PB, pb);
            }
            continue;
          }
          var msg = await errText(r);
          if (r.status === 401 || r.status === 403 || r.status >= 500 || r.status === 429 || r.status === 408) throw new Error(msg);
          lastErr = msg;
          if (parts[j].length > 1) {
            for (var k = 0; k < parts[j].length; k++) {
              var r2 = await send(ORDER[i], [parts[j][k]], a.sid);
              if (r2.ok) ackAndClearPatches([parts[j][k]]);
              else { lastErr = await errText(r2); bump([parts[j][k]]); }
            }
          } else bump(parts[j]);
        }
      }
    } catch (e) {
      err = e;
    } finally {
      flushing = false;
    }
    report(err);
    if (!err && queue.get().some(function (it) { return (it.n || 0) < MAXTRY; })) schedule(400);
  }

  /* one upload cycle: notice changes, then send */
  async function tick() {
    if (ticking) { again = true; return; }
    ticking = true;
    try {
      var a = await ctx(false), m = meta.get();
      if (a) {
        if (!own(a.sid)) return;
        if (m.sid !== a.sid || !m.on) { m.sid = a.sid; m.on = 1; meta.set(m); }
        if (!meta.get().pulled) { await pull(a); if (!meta.get().pulled) return; }
      } else if (!m.on) return;
      try { if (window.__DB && window.__DB.__syncSave) window.__DB.__syncSave(); } catch (e) {}
      diffIfChanged();
      await flush(a);
      if (a && pullDue) { pullDue = false; await pull(a); }
    } catch (e) {
    } finally {
      ticking = false;
      if (again) { again = false; schedule(); }
    }
  }
  function schedule(ms) {
    clearTimeout(timer);
    timer = setTimeout(tick, ms == null ? 700 : ms);
  }

  /* before this device's data is replaced: keep what is still unsent, then download again */
  function startOver() {
    var m = meta.get();
    if (m.pulled && window.__DB) diff();
    leaving = true;
    [HK, "pos-sync-stk", "pos-sync-srv", "pos-sync-ret", "pos-sync-pbase", "pos-sync-ppatch", "pos-sync-rm", "pos-sync-svc", "pos-sync-lbase", OV].forEach(function (x) { localStorage.removeItem(x); });
    m.over = 1;
    delete m.pulled; delete m.c; delete m.p9; delete m.sv; delete m.v2; delete m.v3;
    meta.set(m);
  }

  /* sales made after a reset or restore, before the first download: remember the
     starting numbers, so those changes are sent instead of being overwritten */
  var OV = "pos-sync-over";
  function keepStart() {
    var D = window.__DB, m = meta.get();
    if (!D || !m.over || m.pulled || lsGet(OV)) return;
    var stk = {}, svk = { t: {}, v: {}, a: {} }, s = svcGet();
    (D.products || []).forEach(function (p) { slots(p).forEach(function (z) { stk[z.k] = r2(z.o.stock); }); });
    (D.customers || []).forEach(function (c) { stk["utang:" + c.id + "|"] = r2(c.utang); });
    WALLETS.forEach(function (w) { stk["svc:" + w + "|"] = s ? r2(s[w]) : w === "load" ? 1000 : 500; });
    if (s) s.tx.concat(s.voided || []).forEach(function (t) { svk.t[t.at] = 1; });
    if (s) (s.voided || []).forEach(function (t) { svk.v[t.at] = 1; });
    balLog().forEach(function (v) { svk.a[v.wallet + ":" + v.at] = 1; });
    lsPut(OV, { stk: stk, svk: svk });
  }
  function countOffline() {
    var o = lsGet(OV);
    if (!o) return;
    var q = queue.get();
    lsPut(STK, o.stk); lsPut(SVK, o.svk);
    stockDiff(function (it) { q.push(it); });
    queue.set(q);
    localStorage.removeItem(OV);
  }

  /* run an upload cycle after every DB.save, without changing DB.save itself */
  function hook() {
    var D = window.__DB;
    if (!D || typeof D.save !== "function") return false;
    if (D.__syncHooked) return true;
    if (typeof D.setProducts === "function" && !D.__syncProductsHooked) {
      var setProducts = D.setProducts;
      D.setProducts = function (next) {
        try { trackProductChanges(D.products || [], next || []); } catch (e) {}
        return setProducts.apply(this, arguments);
      };
      D.__syncProductsHooked = true;
    }
    var orig = D.save;
    D.__syncSave = orig;
    D.save = function () {
      var r = orig.apply(this, arguments);
      schedule();
      return r;
    };
    /* Reset data and Restore demo data clear this device only, then download the store again */
    var reset = D.reset;
    if (typeof reset === "function") D.reset = function (k) {
      if (k === "data" || k === "demo") startOver();
      return reset.apply(this, arguments);
    };
    D.__syncHooked = true;
    return true;
  }
  if (!hook()) {
    var hi = setInterval(function () { if (hook()) clearInterval(hi); }, 500);
  }
  /* voids, returns and exchanges are written to storage without DB.save: notice them too */
  var XKEYS = /^ps-(returns|return-events|return-reversals|voids|exchanges|utang-|collect-log|expenses-|eod-|svc-balance-log-|categories|cat-|favs-)/;
  try {
    var SPr = Storage.prototype, si0 = SPr.setItem, ri0 = SPr.removeItem;
    SPr.setItem = function (k) {
      var r = si0.apply(this, arguments);
      if (this === localStorage && XKEYS.test(String(k))) schedule();
      return r;
    };
    SPr.removeItem = function (k) {
      var r = ri0.apply(this, arguments);
      if (this === localStorage && XKEYS.test(String(k))) schedule();
      return r;
    };
  } catch (e) {}
  setInterval(function () { if (!document.hidden) { pullDue = true; schedule(0); } }, 30000);
  window.addEventListener("focus", function () { pullDue = true; schedule(0); });

  /* ---------- step 5: download ---------- */
  var PAGE = 1000, OVERLAP = 10000;
  var pullDue = true, pulling = false, refreshWant = false, rtimer = null, rtries = 0, lastAct = 0;
  var TCOL = { pos_log: "created_at" }, PKC = { pos_stock: "product_id", pos_sale_state: "sale_id", pos_settings: "key" };
  ["pointerdown", "keydown", "touchstart", "input", "wheel"].forEach(function (ev) {
    document.addEventListener(ev, function () { lastAct = Date.now(); }, true);
  });

  /* same value, whatever the key order (the server stores keys in its own order) */
  function cj(v) {
    if (v === undefined) return "null";
    if (v === null || typeof v !== "object") return JSON.stringify(v);
    if (Array.isArray(v)) return "[" + v.map(cj).join(",") + "]";
    return "{" + Object.keys(v).filter(function (k) { return v[k] !== undefined; }).sort().map(function (k) {
      return JSON.stringify(k) + ":" + cj(v[k]);
    }).join(",") + "}";
  }
  function payId(e, p, kind) {
    return kind === "waiver" ? e.id + ":w:" + p.periodIndex + ":" + p.at : e.id + ":p:" + p.at + ":" + p.amount + ":" + (p.fee_paid || 0);
  }
  function logDefs(lid) {
    return {
      collect: { key: "ps-collect-log", pre: "cl", mk: function (v) { return v.cid + ":" + v.at + ":" + v.amt + ":" + (v.feeAmt || 0); } },
      removal: { key: "ps-utang-removals", pre: "rm", mk: function (v) { return v.cid + ":" + v.at + ":" + v.amt; } },
      reversal: { key: "ps-return-reversals-" + lid, pre: "rv", mk: function (v) { return v.sale_id + ":" + v.return_id + ":" + v.at; } },
      expense: { key: "ps-expenses-" + lid, pre: "ex", mk: function (v) { return String(v.id); } },
      svcbal: { key: "ps-svc-balance-log-" + lid, pre: "sb", mk: function (v) { return v.wallet + ":" + v.at; } }
    };
  }
  function byAt(a, b) { var x = String(a && a.at), y = String(b && b.at); return x < y ? -1 : x > y ? 1 : 0; }

  async function fetchRows(t, a, from) {
    var col = TCOL[t] || "updated_at", rows = [];
    for (var g = 0; g < 200; g++) {
      var path = t + "?select=*&store_id=eq." + encodeURIComponent(a.sid) +
        (from ? "&" + col + "=gte." + encodeURIComponent(from) : "") +
        "&order=" + col + ".asc," + (PKC[t] || "id") + ".asc&limit=" + PAGE;
      var r = await api("GET", path);
      if (!r.ok) throw new Error(await errText(r));
      var page = await r.json();
      rows = rows.concat(page);
      if (page.length < PAGE) break;
      var last = page[page.length - 1][col];
      if (!last || last === from) break;
      from = last;
    }
    return rows;
  }

  /* merge downloaded rows into the app data; returns what changed */
  function applyRows(got) {
    var D = window.__DB, x = D.x || (D.x = {}), lid = (D.store && D.store.id) || "";
    var pend = {}, touched = {}, any = false, xch = false;
    queue.get().forEach(function (it) { pend[it.k] = 1; });

    function mergeList(arr, t, list) {
      var idx = {}, dels = {}, nd = 0, ch = false, added = false;
      arr.forEach(function (o, i) { if (o && o.id !== undefined) idx[o.id] = i; });
      list.forEach(function (r) {
        var k = t + "|" + r.id;
        if (pend[k]) return;
        touched[k] = 1;
        var i = idx[r.id];
        if (r.deleted) { if (i !== undefined && !dels[r.id]) { dels[r.id] = 1; nd++; ch = true; } return; }
        if (!r.data || typeof r.data !== "object") return;
        if (t === "pos_customers" && meta.get().p9) {
          r.data = Object.assign({}, r.data);
          if (i !== undefined) r.data.utang = arr[i].utang;
          else { var last = obj(lsGet(STK)); r.data.utang = r2(r.data.utang); last["utang:" + r.id + "|"] = r.data.utang; lsPut(STK, last); }
        }
        if (i === undefined) { idx[r.id] = arr.length; arr.push(r.data); ch = true; added = true; }
        else if (dels[r.id]) { delete dels[r.id]; nd--; arr[i] = r.data; ch = true; }
        else if (cj(arr[i]) !== cj(r.data)) { arr[i] = r.data; ch = true; }
      });
      if (nd) {
        var keep = arr.filter(function (o) { return !(o && dels[o.id]); });
        arr.length = 0;
        keep.forEach(function (o) { arr.push(o); });
      }
      return { ch: ch, added: added };
    }

    if (got.pos_customers && got.pos_customers.length) {
      if (mergeList(D.customers, "pos_customers", got.pos_customers).ch) any = true;
    }
    if (got.pos_sales && got.pos_sales.length) {
      var rs = mergeList(D.sales, "pos_sales", got.pos_sales);
      if (rs.ch) any = true;
      if (rs.added) D.sales.sort(byAt);
    }

    if (mergeProducts(got.pos_products || [], pend, touched)) any = true;
    if (got.pos_stock && applyStock(got.pos_stock)) any = true;

    /* utang entries + their payments and waived fees */
    var ge = got.pos_utang_entries || [], gp = got.pos_utang_payments || [];
    if (ge.length || gp.length) {
      var led = pj(x["ps-utang-ledger"], []), lch = false, li = {};
      if (!Array.isArray(led)) led = [];
      led.forEach(function (e) { if (e && e.id) li[e.id] = e; });
      ge.forEach(function (r) {
        var k = "pos_utang_entries|" + r.id;
        if (pend[k]) return;
        touched[k] = 1;
        var cur = li[r.id], ne, k2, base = {};
        if (r.deleted) {
          if (cur) { led.splice(led.indexOf(cur), 1); delete li[r.id]; lch = true; }
          return;
        }
        if (!r.data || typeof r.data !== "object") return;
        if (!cur) {
          ne = Object.assign({}, r.data); ne.payments = []; ne.waivers = [];
          led.push(ne); li[r.id] = ne; lch = true; return;
        }
        for (k2 in cur) if (k2 !== "payments" && k2 !== "waivers") base[k2] = cur[k2];
        if (cj(base) !== cj(r.data)) {
          ne = Object.assign({}, r.data);
          ne.payments = cur.payments || []; ne.waivers = cur.waivers || [];
          led[led.indexOf(cur)] = ne; li[r.id] = ne; lch = true;
        }
      });
      gp.forEach(function (r) {
        var k = "pos_utang_payments|" + r.id;
        if (pend[k]) return;
        touched[k] = 1;
        var e = li[r.entry_id];
        if (!e) return;
        var key = r.kind === "waiver" ? "waivers" : "payments", arr = Array.isArray(e[key]) ? e[key] : (e[key] = []), at = -1, j;
        for (j = 0; j < arr.length; j++) if (arr[j] && payId(e, arr[j], r.kind) === r.id) { at = j; break; }
        if (r.deleted) { if (at >= 0) { arr.splice(at, 1); lch = true; } return; }
        if (at < 0 && r.data && typeof r.data === "object") { arr.push(r.data); lch = true; }
      });
      if (lch) {
        x["ps-utang-ledger"] = JSON.stringify(led);
        if (led.length) x["ps-utang-ledger-v2"] = "1";
        xch = true;
      }
    }

    /* returns, voids, exchanges per sale */
    var gs = got.pos_sale_state || [];
    if (gs.length && lid) {
      var kR = "ps-returns-" + lid, kE = "ps-return-events-" + lid, kV = "ps-voids-" + lid, kX = "ps-exchanges-" + lid;
      var R = obj(pj(x[kR], {})), EV = obj(pj(x[kE], {})), V = obj(pj(x[kV], {})), X = obj(pj(x[kX], {}));
      X.added = obj(X.added); X.out = obj(X.out); X.reasons = obj(X.reasons);
      var cR = 0, cE = 0, cV = 0, cX = 0;
      var put = function (m, id, v) {
        var has = m[id] !== undefined;
        if (v === undefined) { if (has) { delete m[id]; return true; } return false; }
        if (!has || cj(m[id]) !== cj(v)) { m[id] = v; return true; }
        return false;
      };
      gs.forEach(function (r) {
        var k = "pos_sale_state|" + r.sale_id;
        if (pend[k]) return;
        touched[k] = 1;
        var d = r.deleted ? {} : obj(r.data), id = r.sale_id;
        if (put(R, id, d.returns)) cR = 1;
        if (put(EV, id, d.events)) cE = 1;
        if (put(V, id, d.voids)) cV = 1;
        if (put(X.added, id, d.added)) cX = 1;
        if (put(X.out, id, d.out)) cX = 1;
        if (put(X.reasons, id, d.reasons)) cX = 1;
      });
      if (cR) x[kR] = JSON.stringify(R);
      if (cE) x[kE] = JSON.stringify(EV);
      if (cV) x[kV] = JSON.stringify(V);
      if (cX) x[kX] = JSON.stringify(X);
      if (cR || cE || cV || cX) xch = true;
    }

    /* append-only logs */
    var gl = got.pos_log || [];
    if (gl.length) {
      var defs = logDefs(lid), arrs = {}, seen = {};
      gl.forEach(function (r) {
        var L = defs[r.kind];
        if (!L || !r.data || typeof r.data !== "object") return;
        touched["pos_log|" + r.id] = 1;
        if (!arrs[r.kind]) {
          var a0 = pj(x[L.key], []);
          if (!Array.isArray(a0)) a0 = [];
          arrs[r.kind] = { a: a0, ch: false };
          a0.forEach(function (v) { if (v && typeof v === "object") seen[L.pre + ":" + L.mk(v)] = 1; });
        }
        if (seen[r.id]) return;
        seen[r.id] = 1;
        arrs[r.kind].a.push(r.data); arrs[r.kind].ch = true;
        /* the other device's correction is not ours to send again */
        var sk = r.kind === "svcbal" && lsGet(SVK);
        if (sk) { sk.a = obj(sk.a); sk.a[r.data.wallet + ":" + r.data.at] = 1; lsPut(SVK, sk); }
      });
      Object.keys(arrs).forEach(function (kind) {
        if (!arrs[kind].ch) return;
        /* expenses are listed newest first */
        arrs[kind].a.sort(kind === "expense" ? function (a, b) { return Number(b.id) - Number(a.id); } : byAt);
        x[defs[kind].key] = JSON.stringify(arrs[kind].a);
        xch = true;
      });
    }

    if (svcMerge(gl)) any = true;
    gl.forEach(function (r) { if (r.kind === "svc" || r.kind === "svcvoid") touched["pos_log|" + r.id] = 1; });
    (got.pos_settings || []).forEach(function (r) {
      if (r.key !== SVSET || !r.value) return;
      var k = "pos_settings|" + r.key;
      if (pend[k]) return;
      touched[k] = 1;
      var pb = obj(lsGet(LB)); pb[r.key] = r.value; lsPut(LB, pb);
      var s = svcMake();
      if (cj(s.prices) === cj(r.value)) return;
      Object.assign(s.prices, r.value);
      any = true;
    });

    /* End of Day counts: keep the newest date */
    (got.pos_settings || []).forEach(function (r) {
      var v = r.value;
      if (String(r.key).indexOf("eod:") !== 0 || !v || !v.date) return;
      var k = "pos_settings|" + r.key;
      if (pend[k]) return;
      touched[k] = 1;
      var eb = obj(lsGet(LB)); eb[r.key] = v; lsPut(LB, eb);
      xch = keepDay(x, lid, v) || xch;
      var key = "ps-eod-" + lid, cur = obj(pj(x[key], {}));
      if ((cur.date && v.date < cur.date) || cj(cur) === cj(v)) return;
      x[key] = JSON.stringify(v);
      xch = true;
    });

    (got.pos_settings || []).forEach(function (r) {
      if (setupKeys(lid).indexOf(r.key) < 0 || !Array.isArray(r.value)) return;
      var k = "pos_settings|" + r.key;
      if (pend[k]) return;
      touched[k] = 1;
      var lb = obj(lsGet(LB)); lb[r.key] = r.value; lsPut(LB, lb);
      if (cj(pj(setupRead(x, r.key), null)) === cj(r.value)) return;
      if (r.key === HID) localStorage.setItem(HID, JSON.stringify(r.value));
      else x[r.key] = JSON.stringify(r.value);
      xch = true;
    });

    /* small settings */
    (got.pos_settings || []).forEach(function (r) {
      if (SETKEYS.indexOf(r.key) < 0 || r.value === null || r.value === undefined) return;
      var k = "pos_settings|" + r.key;
      if (pend[k]) return;
      touched[k] = 1;
      if (x[r.key] !== undefined && cj(pj(x[r.key], x[r.key])) === cj(r.value)) return;
      x[r.key] = typeof r.value === "string" ? r.value : JSON.stringify(r.value);
      xch = true;
    });

    /* remember what was just received, so it is not sent back */
    var tk = Object.keys(touched);
    if (tk.length) {
      var h = lsGet(HK) || {}, now = {}, patches = obj(lsGet(PP));
      snapshot().forEach(function (s) { now[s.k] = s; });
      tk.forEach(function (k) {
        if (k.indexOf("pos_products|") === 0 && patches[k]) delete h[k];
        else if (now[k]) h[k] = hash(JSON.stringify(now[k].row));
        else delete h[k];
      });
      lsPut(HK, h);
    }
    return any || xch;
  }

  /* is the user typing right now? (do not redraw under their fingers) */
  function editing() {
    var e = document.activeElement;
    while (e && e.shadowRoot && e.shadowRoot.activeElement) e = e.shadowRoot.activeElement;
    return !!(e && (/^(INPUT|TEXTAREA|SELECT)$/.test(e.tagName) || e.isContentEditable));
  }
  function tryRefresh() {
    clearTimeout(rtimer);
    if (!refreshWant) return;
    if (typeof window.__posRefresh !== "function") { refreshWant = false; return; }
    if (Date.now() - lastAct < 5000 || editing()) { rtimer = setTimeout(tryRefresh, 2000); return; }
    var r = 0;
    try { r = window.__posRefresh(); } catch (e) { r = 2; }
    try { if (typeof window.__utBadge === "function") window.__utBadge(); } catch (e) {}
    if (r === 0 && ++rtries < 30) { rtimer = setTimeout(tryRefresh, 2000); return; }
    refreshWant = false; rtries = 0;
  }

  /* two devices spent the same Load or GCash while offline: say so once per amount */
  function svcWarn() {
    var s = svcGet();
    if (!s) return;
    var low = WALLETS.filter(function (w) { return s[w] < 0; });
    var key = low.map(function (w) { return w + ":" + s[w]; }).join(",");
    if (key === (localStorage.getItem("pos-sync-neg") || "")) return;
    var show = window.__say || window.__toast;
    if (low.length && (typeof show !== "function" || editing())) return;
    localStorage.setItem("pos-sync-neg", key);
    if (!low.length) return;
    show(low.map(function (w) { return (w === "load" ? "Load" : "GCash") + " balance is below zero (\u2212\u20B1" + Math.abs(s[w]) + ")"; }).join(". ") +
      ". This can happen when two devices use it while offline. Check the real balance and correct it.");
  }

  /* download rows changed since the last pull (server time), then merge */
  async function pull(a) {
    if (pulling || !a || !navigator.onLine) return;
    pulling = true;
    try {
      var m0 = meta.get(), cur = obj(m0.c), got = {}, ncur = {}, i;
      setStatus("syncing", "Checking for updates");
      if (!m0.v2) { delete cur.pos_log; delete cur.pos_settings; }
      if (!m0.v3) delete cur.pos_settings;
      /* first run with Load and Cash sync: read these again from the start */
      if (!m0.sv) { delete cur.pos_log; delete cur.pos_stock; delete cur.pos_settings; }
      for (i = 0; i < ORDER.length; i++) {
        var t = ORDER[i] === "pos_stock_moves" ? "pos_stock" : ORDER[i], from = null;
        if (cur[t]) { var ms = Date.parse(cur[t]); if (!isNaN(ms)) from = new Date(ms - OVERLAP).toISOString(); }
        var rows;
        try { rows = await fetchRows(t, a, from); }
        catch (e) {
          /* script 2 not run yet: keep syncing everything else */
          if ((t === "pos_products" || t === "pos_stock") && /pos_products|pos_stock/.test(e.message)) continue;
          throw e;
        }
        got[t] = rows;
        if (rows.length) ncur[t] = rows[rows.length - 1][TCOL[t] || "updated_at"];
      }
      /* local edits made while downloading are queued first, so they are not overwritten */
      if (m0.pulled) diffIfChanged();
      var m1 = meta.get(), first = !!(got.pos_products && got.pos_stock && !m1.p9);
      if (first) { m1.p9 = 1; meta.set(m1); }
      var firstSvc = !m1.sv;
      if (firstSvc) { m1.sv = 1; meta.set(m1); }
      var firstV2 = !m1.v2;
      if (firstV2) { m1.v2 = 1; meta.set(m1); }
      var firstV3 = !m1.v3;
      if (firstV3) { m1.v3 = 1; meta.set(m1); }
      var dropped = !m0.pulled && dropSamples();
      countOffline();
      var D = window.__DB, changed = applyRows(got) || dropped, m = meta.get();
      delete m.over;
      m.c = obj(m.c);
      Object.keys(ncur).forEach(function (t) { m.c[t] = ncur[t]; });
      m.pulled = 1;
      meta.set(m);
      keepBase();
      if (changed) {
        lastSig = null;
        try { D.save(); } catch (e) {}
        refreshWant = true; rtries = 0;
        tryRefresh();
      }
      report();
      svcWarn();
      if (first || firstSvc || firstV2 || firstV3) { lastSig = null; schedule(); }
    } catch (e) {
      report(e);
    } finally {
      pulling = false;
    }
  }

  /* connection check: can this device reach the sync tables for its store? */
  async function run() {
    if (running) return state;
    running = true;
    try {
      var a = await ctx(false);
      if (!a) { setStatus("local", "Not signed in"); return state; }
      if (!navigator.onLine) { setStatus("waiting", "Waiting for internet"); return state; }
      setStatus("syncing", "Checking connection");
      var r = await api("GET", "pos_customers?select=id&store_id=eq." + encodeURIComponent(a.sid) + "&limit=1");
      if (r.ok) { setStatus("ready", "Connected"); pullDue = true; await tick(); }
      else {
        var j = {};
        try { j = await r.json(); } catch (e) {}
        setStatus("error", String(j.message || r.status));
      }
    } catch (e) {
      setStatus("error", (e && e.message) || "Request failed");
    } finally {
      running = false;
    }
    return state;
  }

  window.__sync = {
    status: function () { return state; },
    run: run, api: api, ctx: ctx,
    localStoreId: localStoreId, queue: queue, meta: meta,
    upload: tick, diff: diff, download: pull, startOver: startOver
  };

  keepStart();
  setTimeout(run, 2500);
  window.addEventListener("online", run);
  document.addEventListener("visibilitychange", function () { if (!document.hidden) run(); else schedule(0); });
})();
