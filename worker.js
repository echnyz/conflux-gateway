// ============================================================================
// CONFLUX（汇流）
//
// 把多家提供商的免费 AI API 池化到一个 OpenAI 兼容端点后面的自托管网关：
// 一个 Cloudflare Worker + 一个 D1 数据库，带网页管理面板。
//
// Copyright (c) 2026 echnyz
// SPDX-License-Identifier: MIT
// 本项目以 MIT 许可证开源，完整文本见仓库根目录 LICENSE 文件。
// 部署与使用说明见 README.md。
// ============================================================================

// ---------- 内置提供商（谷歌走原生接口，其余为 OpenAI 兼容接口） ----------
const PROVIDERS = {
  google: {
    name: "Google AI Studio (Gemini)",
    base: "https://generativelanguage.googleapis.com/v1beta",
    hint: "在 aistudio.google.com/apikey 领取；AIza 老 key 与 AQ. 开头的新 key 都支持（走谷歌原生接口）",
    native: "gemini",
  },
  groq: {
    name: "Groq",
    base: "https://api.groq.com/openai/v1",
    hint: "gsk_ 开头的 key",
  },
  cerebras: {
    name: "Cerebras",
    base: "https://api.cerebras.ai/v1",
    hint: "csk- 开头的 key",
  },
  openrouter: {
    name: "OpenRouter",
    base: "https://openrouter.ai/api/v1",
    hint: "sk-or- 开头的 key",
  },
  workersai: {
    name: "Cloudflare Workers AI",
    base: "https://api.cloudflare.com/client/v4/accounts/{account}/ai/v1",
    hint: "key 填成 账号ID:API令牌 两段，中间用英文冒号隔开",
    accountKey: true,
  },
};

const COOLDOWN_BASE_S = 120; // 没给 Retry-After 时的冷却起步秒数
const COOLDOWN_MAX_S = 1800; // 冷却最长 30 分钟（日额度耗尽另按复位时间处理）
const UPSTREAM_TIMEOUT_MS = 120000;
// 流式看门狗的两个期限：上游超时只管「等响应头」，响应头回来后流再卡住没人管。
// 首块期限：回了头却迟迟不吐第一个数据块 → 当作本支失败、自动换下一支；
// 空闲期限：已出数据后连续无新块 → 掐断并落日志，不再无限陪挂。默认各 60 秒，
// 可用变量 GW_STREAM_FIRST_TIMEOUT_MS / GW_STREAM_IDLE_TIMEOUT_MS 覆盖（测试用小值）。
function streamFirstTimeoutMs(env) { const v = parseInt((env && env.GW_STREAM_FIRST_TIMEOUT_MS) || "", 10); return v > 0 ? v : 60000; }
function streamIdleTimeoutMs(env) { const v = parseInt((env && env.GW_STREAM_IDLE_TIMEOUT_MS) || "", 10); return v > 0 ? v : 60000; }
// 带超时的流读取：超时不抛错、回 { timeout: true }，由调用方决定掐断还是换支
function readChunkWithTimeout(reader, ms) {
  return new Promise((resolve) => {
    let settled = false;
    const timer = setTimeout(() => { if (!settled) { settled = true; resolve({ timeout: true }); } }, ms);
    reader.read().then(
      (r) => { if (!settled) { settled = true; clearTimeout(timer); resolve({ timeout: false, done: !!r.done, value: r.value }); } },
      (e) => { if (!settled) { settled = true; clearTimeout(timer); resolve({ timeout: false, done: true, error: e }); } }
    );
  });
}

// ---------- 小工具 ----------
function nowMs() { return Date.now(); }

function jsonResp(obj, status) {
  return new Response(JSON.stringify(obj), {
    status: status || 200,
    headers: { "content-type": "application/json; charset=utf-8" },
  });
}

function errResp(message, status, type) {
  return jsonResp({ error: { message: message, type: type || "gateway_error" } }, status || 500);
}

function dayString(ts, tz) {
  try {
    return new Intl.DateTimeFormat("en-CA", {
      timeZone: tz || "Asia/Shanghai", year: "numeric", month: "2-digit", day: "2-digit",
    }).format(new Date(ts));
  } catch (e) {
    return new Date(ts).toISOString().slice(0, 10);
  }
}

function b64encode(bytes) {
  let s = "";
  for (let i = 0; i < bytes.length; i++) s += String.fromCharCode(bytes[i]);
  return btoa(s);
}
function b64decode(str) {
  const s = atob(str);
  const out = new Uint8Array(s.length);
  for (let i = 0; i < s.length; i++) out[i] = s.charCodeAt(i);
  return out;
}
function randomHex(nBytes) {
  const b = new Uint8Array(nBytes);
  crypto.getRandomValues(b);
  return Array.from(b, (x) => x.toString(16).padStart(2, "0")).join("");
}

// 解析 Retry-After / ratelimit reset 的时长表达："120"、"2m5s"、"1h30m"、HTTP 日期
function parseDurationSeconds(v, now) {
  if (!v) return null;
  v = String(v).trim();
  if (/^\d+(\.\d+)?$/.test(v)) return Math.ceil(parseFloat(v));
  const dateMs = Date.parse(v);
  if (!isNaN(dateMs) && /[A-Za-z]{3}/.test(v)) {
    const s = Math.ceil((dateMs - (now || nowMs())) / 1000);
    return s > 0 ? s : 1;
  }
  const m = v.match(/^(?:(\d+(?:\.\d+)?)h)?(?:(\d+(?:\.\d+)?)m)?(?:(\d+(?:\.\d+)?)s)?(?:(\d+)ms)?$/);
  if (m && (m[1] || m[2] || m[3] || m[4])) {
    return Math.ceil((parseFloat(m[1] || 0) * 3600) + (parseFloat(m[2] || 0) * 60) +
      parseFloat(m[3] || 0) + (parseFloat(m[4] || 0) / 1000));
  }
  return null;
}

// 解析谷歌 429 回文（RESOURCE_EXHAUSTED）：error.details 里的 QuotaFailure 带
// quotaId（限额名，含 PerMinute / PerDay 与模型维度），RetryInfo 带建议等待秒数；
// message 里常有一句 "Please retry in 34.07s" 作兜底。解析不出就返回空，调用方走旧逻辑
function parseGoogle429(bodyText) {
  const out = { quotaId: "", retryDelayS: null };
  if (!bodyText) return out;
  let j = null;
  try { j = JSON.parse(bodyText); } catch (e) { return out; }
  const err = j && j.error ? j.error : null;
  if (!err) return out;
  const details = Array.isArray(err.details) ? err.details : [];
  for (const d of details) {
    const t = d && d["@type"] ? String(d["@type"]) : "";
    if (t.indexOf("QuotaFailure") >= 0 && Array.isArray(d.violations)) {
      for (const v of d.violations) {
        if (v && v.quotaId) { out.quotaId = String(v.quotaId); break; }
      }
    }
    if (t.indexOf("RetryInfo") >= 0 && d.retryDelay !== undefined && d.retryDelay !== null) {
      const s = parseDurationSeconds(String(d.retryDelay), 0);
      if (s && s > 0) out.retryDelayS = s;
    }
  }
  if (out.retryDelayS === null && err.message) {
    const m = String(err.message).match(/retry in ([\d.]+)s/i);
    if (m) out.retryDelayS = Math.ceil(parseFloat(m[1]));
  }
  return out;
}

// 距下一次太平洋时间午夜的秒数（谷歌日配额的官方重置点）
function secondsUntilPacificMidnight(now) {
  try {
    const parts = {};
    const ps = new Intl.DateTimeFormat("en-US", { timeZone: "America/Los_Angeles", hourCycle: "h23",
      hour: "2-digit", minute: "2-digit", second: "2-digit" }).formatToParts(new Date(now));
    for (const p of ps) parts[p.type] = p.value;
    const elapsed = (parseInt(parts.hour, 10) || 0) * 3600 + (parseInt(parts.minute, 10) || 0) * 60 + (parseInt(parts.second, 10) || 0);
    // 夏令时切换日全天不是 86400 秒，误差至多 1 小时，冷却用途可接受；上下限兜底
    return Math.max(300, Math.min(86400 - elapsed + 120, 86400));
  } catch (e) {
    return 3600;
  }
}

// 某时区当天零点的 epoch 毫秒（用 Intl 取当地时分秒回推；夏令时切换日误差至多
// 1 小时，额度统计用途可接受）
function dayStartMs(now, tz) {
  try {
    const ps = new Intl.DateTimeFormat("en-US", { timeZone: tz, hourCycle: "h23", hour: "2-digit", minute: "2-digit", second: "2-digit" }).formatToParts(new Date(now));
    const parts = {};
    for (const p of ps) parts[p.type] = p.value;
    const elapsed = (parseInt(parts.hour, 10) || 0) * 3600 + (parseInt(parts.minute, 10) || 0) * 60 + (parseInt(parts.second, 10) || 0);
    return now - elapsed * 1000 - (now % 1000);
  } catch (e) { return now - 86400000; }
}

// 某时区相对 UTC 的偏移毫秒（Intl 格式化回推；给 SQL 按本地时间分桶用）
function tzOffsetMs(now, tz) {
  try {
    const loc = new Date(new Date(now).toLocaleString("en-US", { timeZone: tz }));
    const utc = new Date(new Date(now).toLocaleString("en-US", { timeZone: "UTC" }));
    return loc.getTime() - utc.getTime();
  } catch (e) { return 0; }
}

// 每日限额输入解析：空/非法/非正数一律当不限（NULL）
function parseDailyLimit(v) {
  const n = parseInt(v, 10);
  return isNaN(n) || n <= 0 ? null : n;
}

// ---------- 加密（D1 里存的 key 全部 AES-GCM 加密） ----------
let _encKeyPromise = null;
function getEncKey(env) {
  if (!_encKeyPromise) {
    const seed = (env.ENCRYPTION_SECRET || env.ADMIN_PASSWORD || "") + "::cf-gw-enc";
    _encKeyPromise = (async () => {
      const digest = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(seed));
      return crypto.subtle.importKey("raw", digest, { name: "AES-GCM" }, false, ["encrypt", "decrypt"]);
    })();
  }
  return _encKeyPromise;
}
async function encryptSecret(env, plain) {
  const key = await getEncKey(env);
  const iv = new Uint8Array(12);
  crypto.getRandomValues(iv);
  const ct = await crypto.subtle.encrypt({ name: "AES-GCM", iv: iv }, key, new TextEncoder().encode(plain));
  const buf = new Uint8Array(iv.length + ct.byteLength);
  buf.set(iv, 0); buf.set(new Uint8Array(ct), iv.length);
  return b64encode(buf);
}
async function decryptSecret(env, stored) {
  const key = await getEncKey(env);
  const buf = b64decode(stored);
  const iv = buf.slice(0, 12);
  const pt = await crypto.subtle.decrypt({ name: "AES-GCM", iv: iv }, key, buf.slice(12));
  return new TextDecoder().decode(pt);
}
async function sha256hex(text) {
  const d = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(text));
  return Array.from(new Uint8Array(d), (x) => x.toString(16).padStart(2, "0")).join("");
}
async function hmacHex(secret, text) {
  const k = await crypto.subtle.importKey("raw", new TextEncoder().encode(secret),
    { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
  const sig = await crypto.subtle.sign("HMAC", k, new TextEncoder().encode(text));
  return Array.from(new Uint8Array(sig), (x) => x.toString(16).padStart(2, "0")).join("");
}
function maskSecret(plain) {
  if (!plain) return "";
  if (plain.length <= 8) return "••••";
  return plain.slice(0, 4) + "••••" + plain.slice(-4);
}

// ---------- 数据库 ----------
const _schemaDone = new WeakSet();
async function ensureSchema(env) {
  if (_schemaDone.has(env.DB)) return;
  const stmts = [
        "CREATE TABLE IF NOT EXISTS api_keys (id INTEGER PRIMARY KEY AUTOINCREMENT, provider TEXT NOT NULL, label TEXT NOT NULL DEFAULT '', secret_enc TEXT NOT NULL, priority INTEGER NOT NULL DEFAULT 100, daily_req_limit INTEGER, daily_tok_limit INTEGER, disabled INTEGER NOT NULL DEFAULT 0, invalid INTEGER NOT NULL DEFAULT 0, created_at INTEGER NOT NULL DEFAULT 0, models TEXT)",
        "CREATE TABLE IF NOT EXISTS key_state (key_id INTEGER PRIMARY KEY, cooldown_until INTEGER NOT NULL DEFAULT 0, fail_429_streak INTEGER NOT NULL DEFAULT 0, minute_bucket INTEGER NOT NULL DEFAULT 0, minute_used INTEGER NOT NULL DEFAULT 0, day_bucket TEXT NOT NULL DEFAULT '', day_req_used INTEGER NOT NULL DEFAULT 0, day_tok_used INTEGER NOT NULL DEFAULT 0, learned_rpm INTEGER, learned_tpm INTEGER, learned_rpd INTEGER, learned_tpd INTEGER, rem_rpm INTEGER, rem_tpm INTEGER, rem_day_req INTEGER, rem_bucket INTEGER NOT NULL DEFAULT 0, last_used_at INTEGER NOT NULL DEFAULT 0, last_error TEXT, updated_at INTEGER NOT NULL DEFAULT 0)",
        "CREATE TABLE IF NOT EXISTS custom_providers (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL, base_url TEXT NOT NULL, created_at INTEGER NOT NULL DEFAULT 0)",
        "CREATE TABLE IF NOT EXISTS presets (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL UNIQUE, mode TEXT NOT NULL DEFAULT 'fallback', kind TEXT NOT NULL DEFAULT 'chat', branches TEXT NOT NULL DEFAULT '[]', created_at INTEGER NOT NULL DEFAULT 0)",
        "CREATE TABLE IF NOT EXISTS gw_keys (id INTEGER PRIMARY KEY AUTOINCREMENT, label TEXT NOT NULL DEFAULT '', key_hash TEXT NOT NULL, created_at INTEGER NOT NULL DEFAULT 0, revoked INTEGER NOT NULL DEFAULT 0, daily_req_limit INTEGER, daily_tok_limit INTEGER, total_req INTEGER NOT NULL DEFAULT 0, total_tok INTEGER NOT NULL DEFAULT 0, key_prefix TEXT, presets TEXT, expires_at INTEGER)",
        "CREATE TABLE IF NOT EXISTS logs (id INTEGER PRIMARY KEY AUTOINCREMENT, ts INTEGER NOT NULL DEFAULT 0, preset TEXT, provider TEXT, key_label TEXT, model TEXT, ok INTEGER NOT NULL DEFAULT 0, http_status INTEGER, latency_ms INTEGER, total_tokens INTEGER, note TEXT, gw_key_id INTEGER, gw_label TEXT, prompt_tokens INTEGER, completion_tokens INTEGER)",
        "CREATE TABLE IF NOT EXISTS login_guard (ip TEXT PRIMARY KEY, fails INTEGER NOT NULL DEFAULT 0, window_start INTEGER NOT NULL DEFAULT 0, locked_until INTEGER NOT NULL DEFAULT 0)",
        "CREATE TABLE IF NOT EXISTS model_cooldown (key_id INTEGER NOT NULL, model TEXT NOT NULL, until INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (key_id, model))",
      ];
  for (const sql of stmts) await env.DB.prepare(sql).run();
  // 列迁移：CREATE TABLE IF NOT EXISTS 不会给已存在的表加列，靠 PRAGMA 检查后
  // ALTER 补齐（幂等）。以后给现有表加列，往这个清单追加即可
  const colMigrations = [
    ["api_keys", "models", "TEXT"],
    ["gw_keys", "daily_req_limit", "INTEGER"], ["gw_keys", "daily_tok_limit", "INTEGER"],
    ["gw_keys", "total_req", "INTEGER"], ["gw_keys", "total_tok", "INTEGER"], ["gw_keys", "key_prefix", "TEXT"], ["gw_keys", "presets", "TEXT"], ["gw_keys", "expires_at", "INTEGER"],
    ["logs", "gw_key_id", "INTEGER"], ["logs", "gw_label", "TEXT"],
    ["logs", "prompt_tokens", "INTEGER"], ["logs", "completion_tokens", "INTEGER"],
  ];
  for (const mig of colMigrations) {
    const info = await env.DB.prepare("PRAGMA table_info(" + mig[0] + ")").all();
    const has = (info.results || []).some((r) => r.name === mig[1]);
    if (!has) {
      // 多个实例同时冷启动可能同时补同一列，后到的会报 duplicate column，吞掉即可
      try { await env.DB.prepare("ALTER TABLE " + mig[0] + " ADD COLUMN " + mig[1] + " " + mig[2]).run(); }
      catch (e) { if (!/duplicate column/i.test(String((e && e.message) || e))) throw e; }
    }
  }
  // 索引建在迁移之后：旧 logs 表还没有 gw_key_id 列，放进上面的 CREATE 批里会先炸
  const indexStmts = [
    "CREATE INDEX IF NOT EXISTS idx_gw_keys_hash ON gw_keys (key_hash)",
    "CREATE INDEX IF NOT EXISTS idx_logs_gwkey_ts ON logs (gw_key_id, ts)",
    "CREATE INDEX IF NOT EXISTS idx_logs_ts ON logs (ts)",
  ];
  for (const sql of indexStmts) await env.DB.prepare(sql).run();
  _schemaDone.add(env.DB);
}

async function getKeyRow(env, keyId) {
  return env.DB.prepare(
    "SELECT k.*, s.cooldown_until, s.fail_429_streak, s.minute_bucket, s.minute_used, s.day_bucket, s.day_req_used, s.day_tok_used, s.learned_rpm, s.learned_tpm, s.learned_rpd, s.learned_tpd, s.rem_rpm, s.rem_tpm, s.rem_day_req, s.rem_bucket, s.last_used_at, s.last_error " +
    "FROM api_keys k LEFT JOIN key_state s ON s.key_id = k.id WHERE k.id = ?").bind(keyId).first();
}

async function listKeyRows(env, provider) {
  const sql = "SELECT k.*, s.cooldown_until, s.fail_429_streak, s.minute_bucket, s.minute_used, s.day_bucket, s.day_req_used, s.day_tok_used, s.learned_rpm, s.learned_tpm, s.learned_rpd, s.learned_tpd, s.rem_rpm, s.rem_tpm, s.rem_day_req, s.rem_bucket, s.last_used_at, s.last_error " +
    "FROM api_keys k LEFT JOIN key_state s ON s.key_id = k.id WHERE k.provider = ? ORDER BY k.priority ASC, k.id ASC";
  const res = await env.DB.prepare(sql).bind(provider).all();
  return res.results || [];
}

// 保证 key_state 行存在，并把跨分钟/跨天的计数滚动归零。
// 调用方手里已有 JOIN 出的 bucket：没跨桶时直接返回、不写库——选 key、诊断、
// 列表都是高频读路径，无条件写会白白放大 D1 写配额
// 跨天时还要清 rem_day_req：它是上游报的「今日剩余次数」，keyHealth 判用满时没有
// 日期守卫，不清就会跨天死锁（key 永久不被选、也就永远没机会刷新这个值）
async function touchState(env, row, now, tz) {
  const day = dayString(now, tz);
  const minute = Math.floor(now / 60000);
  if (row && row.minute_bucket === minute && row.day_bucket === day) return;
  const keyId = row.id;
  await env.DB.prepare("INSERT OR IGNORE INTO key_state (key_id) VALUES (?)").bind(keyId).run();
  await env.DB.prepare(
    "UPDATE key_state SET minute_used = CASE WHEN minute_bucket = ? THEN minute_used ELSE 0 END, minute_bucket = ?, " +
    "day_req_used = CASE WHEN day_bucket = ? THEN day_req_used ELSE 0 END, " +
    "day_tok_used = CASE WHEN day_bucket = ? THEN day_tok_used ELSE 0 END, " +
    "rem_day_req = CASE WHEN day_bucket = ? THEN rem_day_req ELSE NULL END, day_bucket = ? WHERE key_id = ?")
    .bind(minute, minute, day, day, day, day, keyId).run();
}

// 计算一把 key 现在能不能用
function keyHealth(row, now) {
  if (row.disabled) return { ok: false, status: "disabled", label: "已停用" };
  if (row.invalid) return { ok: false, status: "invalid", label: "已失效" };
  const cooldownUntil = row.cooldown_until || 0;
  if (cooldownUntil > now) {
    return { ok: false, status: "cooldown", label: "冷却中", secondsLeft: Math.ceil((cooldownUntil - now) / 1000) };
  }
  const minute = Math.floor(now / 60000);
  if (row.rem_bucket === minute && row.rem_rpm !== null && row.rem_rpm !== undefined && row.rem_rpm <= 0) {
    return { ok: false, status: "cooldown", label: "本分钟额度已满", secondsLeft: Math.max(1, Math.ceil(((minute + 1) * 60000 - now) / 1000)) };
  }
  if (row.daily_req_limit && (row.day_req_used || 0) >= row.daily_req_limit) {
    return { ok: false, status: "exhausted", label: "今日请求数已用满" };
  }
  if (row.daily_tok_limit && (row.day_tok_used || 0) >= row.daily_tok_limit) {
    return { ok: false, status: "exhausted", label: "今日 token 已用满" };
  }
  if (row.rem_day_req !== null && row.rem_day_req !== undefined && row.rem_day_req <= 0) {
    return { ok: false, status: "exhausted", label: "上游显示今日已用满" };
  }
  return { ok: true, status: "healthy", label: "可用" };
}

// 渠道（key）的支持模型清单：逗号/换行分隔，空 = 全部模型可用
function parseModelList(s) {
  if (!s) return [];
  return String(s).split(/[,\n]/).map((x) => x.trim()).filter(Boolean);
}
function keyServesModel(row, model) {
  if (!model) return true;
  const list = parseModelList(row && row.models);
  if (!list.length) return true;
  return list.indexOf(model) >= 0;
}
function normalizeModels(s) {
  const seen = [];
  for (const m of parseModelList(s)) if (seen.indexOf(m) < 0) seen.push(m);
  return seen.join(", ");
}

// 某个「key+模型」是否正处于 5xx 短冷却中（只挡这个模型，不挡同 key 的其他模型）
async function modelCoolingUntil(env, keyId, model) {
  if (!model) return 0;
  const row = await env.DB.prepare("SELECT until FROM model_cooldown WHERE key_id = ? AND model = ?").bind(keyId, model).first();
  return row ? (row.until || 0) : 0;
}

// 从一个提供商的池子里挑当前最合适的一把 key（排除已试过的；给了 model 时还要避开该模型的短冷却）
async function pickKey(env, provider, excludeIds, now, tz, model) {
  const rows = await listKeyRows(env, provider);
  let best = null;
  for (const row of rows) {
    if (excludeIds && excludeIds.indexOf(row.id) >= 0) continue;
    await touchState(env, row, now, tz);
    const fresh = await getKeyRow(env, row.id);
    const h = keyHealth(fresh, now);
    if (!h.ok) continue;
    if (model && !keyServesModel(fresh, model)) continue;
    if (model && (await modelCoolingUntil(env, row.id, model)) > now) continue;
    // 排序：手动优先级（添加顺序/优先级值）-> 今日用得少 -> 最久没用过
    const score = [
      fresh.priority || 100,
      fresh.day_req_used || 0,
      fresh.last_used_at || 0,
    ];
    if (!best || score[0] < best.score[0] ||
      (score[0] === best.score[0] && score[1] < best.score[1]) ||
      (score[0] === best.score[0] && score[1] === best.score[1] && score[2] < best.score[2])) {
      best = { row: fresh, score: score };
    }
  }
  return best ? best.row : null;
}

// 某个分支整支无可用 key 时，说明每把 key 为什么不能用（只读诊断，供 429 尝试记录用；
// 不参与选择，真正的选择仍由 pickKey 做）
async function unavailableReason(env, provider, model, now, tz) {
  const rows = await listKeyRows(env, provider);
  if (!rows.length) return "提供商下没有 key";
  const parts = [];
  for (const row of rows) {
    await touchState(env, row, now, tz);
    const fresh = await getKeyRow(env, row.id);
    const h = keyHealth(fresh, now);
    const label = row.label || row.id;
    if (!h.ok) {
      parts.push("key " + label + "：" + h.label + (h.secondsLeft ? "（剩 " + h.secondsLeft + "s）" : ""));
      continue;
    }
    if (model) {
      const mc = await modelCoolingUntil(env, row.id, model);
      if (mc > now) {
        parts.push("key " + label + "：模型 " + model + " 冷却中（剩 " + Math.ceil((mc - now) / 1000) + "s）");
        continue;
      }
    }
    if (model && !keyServesModel(fresh, model)) {
      parts.push("key " + label + "：不支持模型 " + model);
      continue;
    }
    parts.push("key " + label + "：可用");
  }
  return parts.join("；");
}

// 某个分支现在能不能用（只读诊断，供管理页预设列表显示分支状态；口径与 pickKey 一致：
// 任一 key 健康且该模型不在短冷却中即「可用」，否则按 冷却>用满>失效>停用 汇总）
async function branchStatusFor(env, provider, model, now, tz) {
  const rows = await listKeyRows(env, provider);
  if (!rows.length) return { status: "nokey", label: "无 key", secondsLeft: 0 };
  let cdMin = 0, hasExhausted = false, hasInvalid = false, hasDisabled = false, hasModelSkip = false;
  for (const row of rows) {
    await touchState(env, row, now, tz);
    const fresh = await getKeyRow(env, row.id);
    const h = keyHealth(fresh, now);
    if (h.ok) {
      if (model && !keyServesModel(fresh, model)) { hasModelSkip = true; continue; }
      const mc = model ? await modelCoolingUntil(env, row.id, model) : 0;
      if (mc > now) {
        const s = Math.ceil((mc - now) / 1000);
        if (!cdMin || s < cdMin) cdMin = s;
        continue;
      }
      return { status: "healthy", label: "可用", secondsLeft: 0 };
    }
    if (h.status === "cooldown") { if (!cdMin || h.secondsLeft < cdMin) cdMin = h.secondsLeft; }
    else if (h.status === "exhausted") hasExhausted = true;
    else if (h.status === "invalid") hasInvalid = true;
    else if (h.status === "disabled") hasDisabled = true;
  }
  if (cdMin) return { status: "cooldown", label: "冷却中", secondsLeft: cdMin };
  if (hasExhausted) return { status: "exhausted", label: "今日用满", secondsLeft: 0 };
  if (hasInvalid) return { status: "invalid", label: "已失效", secondsLeft: 0 };
  if (hasDisabled) return { status: "disabled", label: "已停用", secondsLeft: 0 };
  if (hasModelSkip) return { status: "disabled", label: "模型不匹配", secondsLeft: 0 };
  return { status: "invalid", label: "不可用", secondsLeft: 0 };
}

// 记一次调用尝试（分钟/日计数先行，上游就是这么算的）
async function countAttempt(env, keyId, now) {
  await env.DB.prepare(
    "UPDATE key_state SET minute_used = minute_used + 1, day_req_used = day_req_used + 1, last_used_at = ?, updated_at = ? WHERE key_id = ?")
    .bind(now, now, keyId).run();
}

async function addTokens(env, keyId, tokens, now) {
  if (!tokens || tokens <= 0) return;
  await env.DB.prepare("UPDATE key_state SET day_tok_used = day_tok_used + ? WHERE key_id = ?")
    .bind(tokens, keyId).run();
}

// 从上游响应头学习限额（Groq / Cerebras 等会带 x-ratelimit-* 头）
async function learnFromHeaders(env, keyId, headers, now) {
  const g = (names) => {
    for (const n of names) {
      const v = headers.get(n);
      if (v !== null && v !== undefined && v !== "") {
        const num = parseInt(v, 10);
        if (!isNaN(num)) return num;
      }
    }
    return undefined;
  };
  const minute = Math.floor(now / 60000);
  const sets = [];
  const binds = [];
  const upd = (col, val) => { if (val !== undefined) { sets.push(col + " = ?"); binds.push(val); } };
  upd("learned_rpm", g(["x-ratelimit-limit-requests", "x-ratelimit-limit-requests-minute"]));
  upd("learned_tpm", g(["x-ratelimit-limit-tokens", "x-ratelimit-limit-tokens-minute"]));
  upd("learned_rpd", g(["x-ratelimit-limit-requests-day", "x-ratelimit-limit-day-requests"]));
  upd("learned_tpd", g(["x-ratelimit-limit-tokens-day", "x-ratelimit-limit-day-tokens"]));
  upd("rem_rpm", g(["x-ratelimit-remaining-requests", "x-ratelimit-remaining-requests-minute"]));
  upd("rem_tpm", g(["x-ratelimit-remaining-tokens", "x-ratelimit-remaining-tokens-minute"]));
  upd("rem_day_req", g(["x-ratelimit-remaining-requests-day", "x-ratelimit-remaining-day-requests"]));
  if (sets.length) {
    sets.push("rem_bucket = ?"); binds.push(minute);
    const stmt = env.DB.prepare("UPDATE key_state SET " + sets.join(", ") + " WHERE key_id = ?");
    await stmt.bind(...binds, keyId).run();
  }
}

async function markSuccess(env, keyId) {
  await env.DB.prepare(
    "UPDATE key_state SET cooldown_until = 0, fail_429_streak = 0, last_error = NULL WHERE key_id = ?")
    .bind(keyId).run();
}

async function mark429(env, keyId, headers, now, model, g429) {
  // 谷歌的限额按「项目 × 模型」算（官方文档原话：per project, not per API key）：
  // 回文带 quotaId 时，冷却只落在出事的那个模型上，同 key 的其他模型分支照常跑；
  // 秒数按配额种类定，日配额回文里那个 ~40 秒的 retryDelay 是假象，不能信
  if (g429 && g429.quotaId && model) {
    let waitS, kind;
    if (/perday/i.test(g429.quotaId)) {
      waitS = secondsUntilPacificMidnight(now); // 日配额：直接冷到官方重置点
      kind = "日配额";
    } else {
      // 分钟配额（PerMinute 的请求数 / 输入 token）：按谷歌给的 retryDelay 冷，
      // 没给默认 60 秒；不再走 120 秒起步的翻倍阶梯
      waitS = g429.retryDelayS && g429.retryDelayS > 0 ? Math.ceil(g429.retryDelayS) : 60;
      waitS = Math.max(5, Math.min(waitS, 3600));
      kind = "分钟配额";
    }
    await env.DB.prepare(
      "INSERT INTO model_cooldown (key_id, model, until) VALUES (?, ?, ?) " +
      "ON CONFLICT(key_id, model) DO UPDATE SET until = excluded.until")
      .bind(keyId, model, now + waitS * 1000).run();
    await env.DB.prepare("UPDATE key_state SET last_error = ? WHERE key_id = ?")
      .bind("429 限流（" + model + " " + kind + "）", keyId).run();
    return { waitS: waitS, modelScoped: true, quotaId: g429.quotaId };
  }
  const row = await getKeyRow(env, keyId);
  const streak = (row && row.fail_429_streak ? row.fail_429_streak : 0) + 1;
  let waitS = null;
  const ra = headers ? (headers.get("retry-after") || headers.get("x-ratelimit-reset-requests") || headers.get("x-ratelimit-reset")) : null;
  if (ra) waitS = parseDurationSeconds(ra, now);
  // 如果响应头显示今日请求已归零，等久一点（按 reset 或至少 30 分钟，上限 24 小时）
  let dailyGone = false;
  if (headers) {
    const remDay = headers.get("x-ratelimit-remaining-requests-day") || headers.get("x-ratelimit-remaining-day-requests");
    if (remDay !== null && parseInt(remDay, 10) <= 0) dailyGone = true;
    const resetDay = headers.get("x-ratelimit-reset-requests-day") || headers.get("x-ratelimit-reset-day-requests");
    if (resetDay) {
      const s = parseDurationSeconds(resetDay, now);
      if (s && s > 3600) { waitS = Math.min(s, 86400); dailyGone = true; }
    }
  }
  if (waitS === null || waitS === undefined) {
    waitS = Math.min(COOLDOWN_MAX_S, COOLDOWN_BASE_S * Math.pow(2, Math.min(streak - 1, 4)));
    if (dailyGone) waitS = Math.max(waitS, 1800);
  }
  await env.DB.prepare(
    "UPDATE key_state SET cooldown_until = ?, fail_429_streak = ?, last_error = ? WHERE key_id = ?")
    .bind(now + waitS * 1000, streak, "429 限流", keyId).run();
  return { waitS: waitS, modelScoped: false, quotaId: "" };
}

async function markFailure(env, keyId, httpStatus, note, now, model) {
  if (httpStatus === 401 || httpStatus === 403) {
    await env.DB.prepare("UPDATE api_keys SET invalid = 1 WHERE id = ?").bind(keyId).run();
    await env.DB.prepare("UPDATE key_state SET last_error = ? WHERE key_id = ?")
      .bind("HTTP " + httpStatus + "（key 被上游拒绝，已标记失效）", keyId).run();
  } else if (model) {
    // 5xx / 网络错误多半是某个模型在过载：只冷却「这把 key + 这个模型」30 秒，
    // 同一把 key 上的其他模型分支照常可用（否则主力过载会把备胎一起堵死）
    await env.DB.prepare(
      "INSERT INTO model_cooldown (key_id, model, until) VALUES (?, ?, ?) " +
      "ON CONFLICT(key_id, model) DO UPDATE SET until = excluded.until")
      .bind(keyId, model, now + 30000).run();
    await env.DB.prepare("UPDATE key_state SET last_error = ? WHERE key_id = ?")
      .bind("HTTP " + httpStatus + "（模型 " + model + " 短冷却 30 秒，同 key 其他模型不受影响）", keyId).run();
  } else {
    await env.DB.prepare(
      "UPDATE key_state SET cooldown_until = ?, last_error = ? WHERE key_id = ?")
      .bind(now + 30000, "HTTP " + httpStatus + " " + (note || ""), keyId).run();
  }
}

// ---------- 提供商解析 ----------
async function resolveProvider(env, providerCode) {
  if (PROVIDERS[providerCode]) {
    return { code: providerCode, name: PROVIDERS[providerCode].name, base: PROVIDERS[providerCode].base, accountKey: !!PROVIDERS[providerCode].accountKey, native: PROVIDERS[providerCode].native || null };
  }
  if (providerCode && providerCode.indexOf("c") === 0) {
    const id = parseInt(providerCode.slice(1), 10);
    if (!isNaN(id)) {
      const row = await env.DB.prepare("SELECT * FROM custom_providers WHERE id = ?").bind(id).first();
      if (row) return { code: providerCode, name: row.name, base: row.base_url, accountKey: false };
    }
  }
  return null;
}

async function listAllProviders(env) {
  const out = [];
  for (const code of Object.keys(PROVIDERS)) {
    out.push({ code: code, name: PROVIDERS[code].name, base: PROVIDERS[code].base, hint: PROVIDERS[code].hint, custom: false });
  }
  const res = await env.DB.prepare("SELECT * FROM custom_providers ORDER BY id ASC").all();
  for (const row of (res.results || [])) {
    out.push({ code: "c" + row.id, name: row.name + "（自定义）", base: row.base_url, hint: "", custom: true, id: row.id });
  }
  return out;
}

// 网关密钥的预设名单规范化：数组或逗号分隔字符串 -> 去重后的逗号串（空 = 不限）
// 注意：只能按逗号切——预设名可以含空格（如「OR-Flint 1.1」），按空白切会把名字拆断
function normalizePresetList(v) {
  const arr = Array.isArray(v) ? v : String(v == null ? "" : v).split(/[,，]+/);
  const seen = new Set();
  const out = [];
  for (const x of arr) { const s = String(x || "").trim(); if (s && !seen.has(s)) { seen.add(s); out.push(s); } }
  return out.join(",");
}

// ---------- 网关鉴权 ----------
// 认出调用者是谁：管理员（ADMIN_PASSWORD）或一把具体的网关密钥；认不出返回 null。
// 归属与限额都挂在这个身份上
async function gatewayCaller(env, req) {
  const auth = req.headers.get("authorization") || "";
  let token = auth.replace(/^Bearer\s+/i, "").trim();
  // 有些客户端不用 Authorization 头，改用 api-key / x-api-key 传 key
  if (!token) token = (req.headers.get("api-key") || req.headers.get("x-api-key") || "").trim();
  if (!token) return null;
  if (env.ADMIN_PASSWORD && token === env.ADMIN_PASSWORD) return { id: 0, label: "管理员", admin: true, dailyReqLimit: null, dailyTokLimit: null };
  const hash = await sha256hex(token);
  const row = await env.DB.prepare("SELECT id, label, daily_req_limit, daily_tok_limit, presets, expires_at FROM gw_keys WHERE key_hash = ? AND revoked = 0").bind(hash).first();
  if (!row) return null;
  if (row.expires_at && row.expires_at <= nowMs()) return { id: row.id, label: row.label || "", admin: false, expired: true };
  return { id: row.id, label: row.label || "", admin: false, dailyReqLimit: row.daily_req_limit, dailyTokLimit: row.daily_tok_limit, presets: row.presets || "" };
}
async function checkGatewayAuth(env, req) { const c = await gatewayCaller(env, req); return !!c && !c.expired; }

// ---------- 上游调用 ----------
async function callUpstream(env, prov, keyRow, upstreamModel, kind, bodyObj, isStream) {
  let plain;
  try { plain = await decryptSecret(env, keyRow.secret_enc); }
  catch (e) { throw new Error("key 解密失败：ENCRYPTION_SECRET（没设时是 ADMIN_PASSWORD）可能被改过，这把 key 已不可用，请删掉重新添加"); }
  let base = prov.base;
  let authToken = plain;
  if (prov.accountKey) {
    const idx = plain.indexOf(":");
    if (idx < 0) throw new Error("Workers AI 的 key 格式应为 账号ID:API令牌");
    base = base.replace("{account}", plain.slice(0, idx));
    authToken = plain.slice(idx + 1);
  }
  if (prov.native === "gemini") {
    return callGeminiNative(plain, upstreamModel, kind, bodyObj, isStream);
  }
  const path = kind === "embedding" ? "/embeddings" : "/chat/completions";
  const url = base.replace(/\/+$/, "") + path;
  const payload = Object.assign({}, bodyObj, { model: upstreamModel });
  if (isStream && kind === "chat") {
    // 流式默认要 usage：OpenAI 兼容上游只在 stream_options.include_usage 时才在末块
    // 回 usage，否则日志 token 记 0；客户端已传 stream_options 时只补这一项
    const so = (payload.stream_options && typeof payload.stream_options === "object") ? payload.stream_options : {};
    if (so.include_usage === undefined) payload.stream_options = Object.assign({}, so, { include_usage: true });
  }
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), UPSTREAM_TIMEOUT_MS);
  const started = nowMs();
  try {
    const resp = await fetch(url, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        "authorization": "Bearer " + authToken,
      },
      body: JSON.stringify(payload),
      signal: controller.signal,
    });
    return { resp: resp, latency: nowMs() - started };
  } finally {
    clearTimeout(timer);
  }
}


// ---------- 谷歌原生接口（Gemini） ----------
// AI Studio 现在只发 AQ. 开头的授权 key，这类 key 在 OpenAI 兼容端点（/v1beta/openai）
// 会被拒（400 Invalid Auth key），只有原生接口认它（x-goog-api-key 头）。所以谷歌走
// 原生驱动：请求翻译成 Gemini 格式、响应翻译回 OpenAI 格式，AIza 老 key 同样适用。
const GEMINI_NATIVE_BASE = "https://generativelanguage.googleapis.com/v1beta";

// Gemini 3 的 thought_signature 往返：模型返回工具调用时，会在 functionCall 所在的
// part 上附一个加密签名；客户端下一轮把历史发回来时，这个签名必须原样附在那一步
// 的第一个 functionCall part 上，缺失直接 400（2.5 只是警告，3 起是硬错误）。
// OpenAI 格式没有这个概念，翻译层三管齐下保存它：①谷歌自家兼容层用的字段
// extra_content.google.thought_signature；②编码进 tool_call 的 id（客户端可以剥
// 附加字段，但 id 必须原样保留才能对上工具结果）；③实在都没有（老对话、被重建
// 过的消息），用官方文档给的 dummy 值 skip_thought_signature_validator 跳过校验
// （官方定位是 last resort，会略降效果，但好过整轮 400）。
const GEMINI_THOUGHT_DUMMY = "skip_thought_signature_validator";
const THOUGHT_ID_SEP = "__thought__";
function sigToIdSuffix(sig) {
  const bytes = new TextEncoder().encode(String(sig));
  let bin = "";
  for (const b of bytes) bin += String.fromCharCode(b);
  return btoa(bin).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}
function sigFromIdSuffix(enc) {
  try {
    const bin = atob(String(enc).replace(/-/g, "+").replace(/_/g, "/"));
    const bytes = new Uint8Array(bin.length);
    for (let i = 0; i < bin.length; i++) bytes[i] = bin.charCodeAt(i);
    return new TextDecoder().decode(bytes);
  } catch (e) { return ""; }
}
function splitClientCallId(id) {
  const s = String(id || "");
  const i = s.indexOf(THOUGHT_ID_SEP);
  if (i < 0) return { base: s, sig: "" };
  return { base: s.slice(0, i), sig: sigFromIdSuffix(s.slice(i + THOUGHT_ID_SEP.length)) };
}

function geminiTextParts(content) {
  if (typeof content === "string") return content ? [{ text: content }] : [];
  if (!Array.isArray(content)) return [];
  const parts = [];
  for (const p of content) {
    if (!p || typeof p !== "object") continue;
    if (p.type === "text" && p.text) parts.push({ text: String(p.text) });
    else if (p.type === "image_url" && p.image_url && p.image_url.url) {
      const u = String(p.image_url.url);
      const m = u.match(/^data:([^;]+);base64,(.+)$/);
      if (m) parts.push({ inline_data: { mime_type: m[1], data: m[2] } });
      else parts.push({ file_data: { file_uri: u } });
    }
  }
  return parts;
}

// Gemini 的函数声明只认一个 OpenAPI 子集。客户端（尤其挂了 MCP 工具时）的参数
// schema 里常见的 exclusiveMinimum / oneOf / $ref / 类型数组等，都会让谷歌直接
// 回 400 "Invalid JSON payload received. Unknown name ..."。所以按白名单清洗：
// 只留谷歌支持的字段，其余剥掉或做等价转换（oneOf→anyOf、const→enum、
// type:["string","null"]→type+nullable、exclusiveMin/Max→min/max 近似）。
const GEMINI_SCHEMA_KEYS = ["type", "format", "description", "title", "nullable", "enum", "default", "example", "properties", "required", "propertyOrdering", "items", "anyOf", "allOf", "minimum", "maximum", "minLength", "maxLength", "minItems", "maxItems", "minProperties", "maxProperties", "pattern"];
const GEMINI_FORMATS = ["int32", "int64", "float", "double", "date-time", "password", "byte"];
function sanitizeGeminiSchema(s) {
  if (Array.isArray(s)) return s.map(sanitizeGeminiSchema);
  if (!s || typeof s !== "object") return s;
  const out = {};
  for (const k of GEMINI_SCHEMA_KEYS) {
    if (!(k in s)) continue;
    const v = s[k];
    if (k === "properties" && v && typeof v === "object") {
      const props = {};
      for (const name of Object.keys(v)) props[name] = sanitizeGeminiSchema(v[name]);
      out.properties = props;
    } else if (k === "items" || k === "anyOf" || k === "allOf") {
      out[k] = sanitizeGeminiSchema(v);
    } else if (k === "type") {
      if (Array.isArray(v)) {
        const nonNull = v.filter((t) => t !== "null");
        if (nonNull.length) out.type = nonNull[0];
        if (nonNull.length !== v.length) out.nullable = true;
      } else {
        out.type = v;
      }
    } else if (k === "format") {
      if (GEMINI_FORMATS.indexOf(v) >= 0) out.format = v;
    } else if (k === "enum" || k === "required" || k === "propertyOrdering") {
      out[k] = Array.isArray(v) ? v.slice() : v;
    } else {
      out[k] = v;
    }
  }
  if (!out.anyOf && Array.isArray(s.oneOf)) out.anyOf = sanitizeGeminiSchema(s.oneOf);
  if (s.const !== undefined && !out.enum) out.enum = [s.const];
  if (typeof s.exclusiveMinimum === "number" && out.minimum === undefined) out.minimum = s.exclusiveMinimum;
  if (typeof s.exclusiveMaximum === "number" && out.maximum === undefined) out.maximum = s.exclusiveMaximum;
  return out;
}

function toGeminiBody(bodyObj) {
  const out = { contents: [] };
  const sysTexts = [];
  const idToName = {};
  const msgs = Array.isArray(bodyObj.messages) ? bodyObj.messages : [];
  let pendingFR = null;
  const flushFR = () => { if (pendingFR && pendingFR.length) out.contents.push({ role: "user", parts: pendingFR }); pendingFR = null; };
  for (const m of msgs) {
    if (!m || typeof m !== "object") continue;
    if (m.role !== "tool" && m.role !== "function") flushFR();
    if (m.role === "system") {
      for (const p of geminiTextParts(m.content)) sysTexts.push(p.text);
      continue;
    }
    if (m.role === "assistant") {
      const parts = geminiTextParts(m.content);
      if (Array.isArray(m.tool_calls)) {
        let firstCall = true;
        for (const tc of m.tool_calls) {
          const fn = (tc && tc.function) || {};
          if (tc && tc.id && fn.name) {
            idToName[tc.id] = fn.name;
            const baseId = splitClientCallId(tc.id).base;
            if (baseId && baseId !== tc.id) idToName[baseId] = fn.name;
          }
          let args = {};
          try { args = JSON.parse(fn.arguments || "{}"); } catch (e) { args = { arguments: String(fn.arguments || "") }; }
          const part = { functionCall: { name: fn.name || "tool", args: args } };
          if (firstCall) {
            firstCall = false;
            // Gemini 3 严格校验那一步的第一个 functionCall 必须带 thoughtSignature：
            // 优先用客户端带回的真签名（extra_content 或编码在 id 里的），都没有用官方 dummy 兜底
            let sig = "";
            const ec = tc && tc.extra_content && tc.extra_content.google && tc.extra_content.google.thought_signature;
            if (typeof ec === "string" && ec) sig = ec;
            if (!sig && tc && tc.id) sig = splitClientCallId(tc.id).sig;
            part.thoughtSignature = sig || GEMINI_THOUGHT_DUMMY;
          }
          parts.push(part);
        }
      }
      out.contents.push({ role: "model", parts: parts.length ? parts : [{ text: "" }] });
      continue;
    }
    if (m.role === "tool" || m.role === "function") {
      let val = m.content;
      if (typeof val === "string") { try { val = JSON.parse(val); } catch (e) { /* 保持字符串 */ } }
      const respObj = (val && typeof val === "object" && !Array.isArray(val)) ? val : { result: val == null ? "" : String(val) };
      // 并行工具的结果先攒着，合并成一个 user 轮发出（谷歌要求先全部 functionCall、再全部 functionResponse，交错会 400）
      (pendingFR = pendingFR || []).push({ functionResponse: { name: m.name || idToName[m.tool_call_id] || "tool", response: respObj } });
      continue;
    }
    const parts = geminiTextParts(m.content);
    out.contents.push({ role: "user", parts: parts.length ? parts : [{ text: "" }] });
  }
  flushFR();
  if (sysTexts.length) out.systemInstruction = { parts: [{ text: sysTexts.join("\n") }] };
  const gc = {};
  if (typeof bodyObj.temperature === "number") gc.temperature = bodyObj.temperature;
  if (typeof bodyObj.top_p === "number") gc.topP = bodyObj.top_p;
  if (typeof bodyObj.top_k === "number") gc.topK = bodyObj.top_k;
  const maxTok = bodyObj.max_tokens != null ? bodyObj.max_tokens : bodyObj.max_completion_tokens;
  if (typeof maxTok === "number" && maxTok > 0) gc.maxOutputTokens = maxTok;
  if (bodyObj.stop != null) gc.stopSequences = Array.isArray(bodyObj.stop) ? bodyObj.stop.map(String) : [String(bodyObj.stop)];
  if (bodyObj.response_format && bodyObj.response_format.type === "json_object") gc.responseMimeType = "application/json";
  if (Object.keys(gc).length) out.generationConfig = gc;
  if (Array.isArray(bodyObj.tools) && bodyObj.tools.length) {
    const decls = [];
    for (const t of bodyObj.tools) {
      if (!t) continue;
      if (t.type === "function" && t.function && t.function.name) {
        decls.push({ name: t.function.name, description: t.function.description || "", parameters: sanitizeGeminiSchema(t.function.parameters || { type: "object", properties: {} }) });
      } else if (t.functionDeclarations) {
        for (const d of t.functionDeclarations) decls.push(d);
      }
    }
    if (decls.length) {
      out.tools = [{ functionDeclarations: decls }];
      const tc = bodyObj.tool_choice;
      if (tc === "none") out.toolConfig = { functionCallingConfig: { mode: "NONE" } };
      else if (tc === "required") out.toolConfig = { functionCallingConfig: { mode: "ANY" } };
      else if (tc && typeof tc === "object" && tc.function && tc.function.name) out.toolConfig = { functionCallingConfig: { mode: "ANY", allowedFunctionNames: [tc.function.name] } };
    }
  }
  return out;
}

function geminiUsage(u) {
  if (!u) return null;
  const prompt = u.promptTokenCount || 0;
  const completion = (u.candidatesTokenCount || 0) + (u.thoughtsTokenCount || 0);
  const total = typeof u.totalTokenCount === "number" ? u.totalTokenCount : prompt + completion;
  return { prompt_tokens: prompt, completion_tokens: completion, total_tokens: total };
}

function geminiFinish(fr) {
  if (!fr) return null;
  if (fr === "STOP") return "stop";
  if (fr === "MAX_TOKENS") return "length";
  if (fr === "SAFETY" || fr === "RECITATION" || fr === "PROHIBITED_CONTENT" || fr === "BLOCKLIST" || fr === "SPII") return "content_filter";
  return "stop";
}

let geminiCallSeq = 0;
function geminiPartsToDelta(parts, counters) {
  let text = "";
  const toolCalls = [];
  for (const p of parts || []) {
    if (!p || typeof p !== "object") continue;
    if (typeof p.text === "string") { if (!p.thought) text += p.text; } // thought:true 是思考过程，不进正文
    else if (p.functionCall) {
      const fc = p.functionCall;
      const sig = typeof p.thoughtSignature === "string" && p.thoughtSignature ? p.thoughtSignature : "";
      const tcOut = {
        index: counters.tc++,
        id: "call_" + (fc.name || "tool") + "_" + (++geminiCallSeq) + (sig ? THOUGHT_ID_SEP + sigToIdSuffix(sig) : ""),
        type: "function",
        "function": { name: fc.name || "", arguments: JSON.stringify(fc.args || {}) },
      };
      if (sig) tcOut.extra_content = { google: { thought_signature: sig } };
      toolCalls.push(tcOut);
    }
  }
  return { text: text, toolCalls: toolCalls };
}

function geminiToOpenAICompletion(g, model) {
  const cand = (g.candidates && g.candidates[0]) || {};
  const parts = (cand.content && cand.content.parts) || [];
  const d = geminiPartsToDelta(parts, { tc: 0 });
  const msg = { role: "assistant", content: d.toolCalls.length ? (d.text || null) : d.text };
  if (d.toolCalls.length) msg.tool_calls = d.toolCalls;
  const out = {
    id: "chatcmpl-gemini",
    object: "chat.completion",
    created: Math.floor(Date.now() / 1000),
    model: model,
    choices: [{ index: 0, message: msg, finish_reason: d.toolCalls.length ? "tool_calls" : (geminiFinish(cand.finishReason) || "stop") }],
  };
  const u = geminiUsage(g.usageMetadata);
  if (u) out.usage = u;
  return out;
}

function translateGeminiStream(upstreamBody, model) {
  const reader = upstreamBody.getReader();
  const decoder = new TextDecoder();
  const encoder = new TextEncoder();
  const created = Math.floor(Date.now() / 1000);
  let buf = "";
  let sentRole = false;
  const counters = { tc: 0 };
  function chunkFrom(g) {
    const cand = (g.candidates && g.candidates[0]) || {};
    const parts = (cand.content && cand.content.parts) || [];
    const d = geminiPartsToDelta(parts, counters);
    const delta = {};
    if (!sentRole) { delta.role = "assistant"; sentRole = true; }
    if (d.text) delta.content = d.text;
    if (d.toolCalls.length) delta.tool_calls = d.toolCalls;
    const ch = { id: "chatcmpl-gemini", object: "chat.completion.chunk", created: created, model: model, choices: [{ index: 0, delta: delta, finish_reason: (cand.finishReason && d.toolCalls.length) ? "tool_calls" : geminiFinish(cand.finishReason) }] };
    const u = geminiUsage(g.usageMetadata);
    if (u) ch.usage = u;
    return "data: " + JSON.stringify(ch) + "\n\n";
  }
  return new ReadableStream({
    async pull(controller) {
      try {
        while (true) {
          const rd = await reader.read();
          if (rd.done) {
            controller.enqueue(encoder.encode("data: [DONE]\n\n"));
            controller.close();
            return;
          }
          buf += decoder.decode(rd.value, { stream: true });
          let out = "";
          let idx;
          while ((idx = buf.indexOf("\n")) >= 0) {
            const line = buf.slice(0, idx).trim(); buf = buf.slice(idx + 1);
            if (line.indexOf("data:") !== 0) continue;
            const dataStr = line.slice(5).trim();
            if (!dataStr || dataStr === "[DONE]") continue;
            try { out += chunkFrom(JSON.parse(dataStr)); } catch (e) {}
          }
          if (out) { controller.enqueue(encoder.encode(out)); return; }
        }
      } catch (e) {
        try { controller.enqueue(encoder.encode("data: [DONE]\n\n")); } catch (e2) {}
        try { controller.close(); } catch (e2) {}
      }
    },
    cancel() { try { reader.cancel(); } catch (e) {} },
  });
}

function copyUpstreamHeaders(resp, contentType) {
  const h = new Headers();
  try {
    resp.headers.forEach((v, k) => {
      const lk = k.toLowerCase();
      // 白名单透传：只带限流/重试/请求号类头；set-cookie、server 等不再给客户端
      if (lk === "retry-after" || lk === "x-request-id" || lk.indexOf("x-ratelimit") === 0) h.set(k, v);
    });
  } catch (e) {}
  h.set("content-type", contentType);
  return h;
}

async function callGeminiNative(apiKey, model, kind, bodyObj, isStream) {
  const started = nowMs();
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), UPSTREAM_TIMEOUT_MS);
  try {
    if (kind === "embedding") {
      const rawInput = bodyObj.input;
      const inputs = Array.isArray(rawInput) ? rawInput : [rawInput == null ? "" : rawInput];
      const payload = { requests: inputs.map((t) => ({ model: "models/" + model, content: { parts: [{ text: String(t) }] } })) };
      const resp = await fetch(GEMINI_NATIVE_BASE + "/models/" + encodeURIComponent(model) + ":batchEmbedContents", {
        method: "POST",
        headers: { "content-type": "application/json", "x-goog-api-key": apiKey },
        body: JSON.stringify(payload),
        signal: controller.signal,
      });
      const latency = nowMs() - started;
      if (!resp.ok) return { resp: resp, latency: latency };
      const g = await resp.json();
      const out = {
        object: "list",
        data: (g.embeddings || []).map((e, i) => ({ object: "embedding", index: i, embedding: e.values || [] })),
        model: model,
        usage: { prompt_tokens: 0, total_tokens: 0 },
      };
      return { resp: new Response(JSON.stringify(out), { status: 200, headers: copyUpstreamHeaders(resp, "application/json") }), latency: latency };
    }
    const action = isStream ? "streamGenerateContent?alt=sse" : "generateContent";
    const resp = await fetch(GEMINI_NATIVE_BASE + "/models/" + encodeURIComponent(model) + ":" + action, {
      method: "POST",
      headers: { "content-type": "application/json", "x-goog-api-key": apiKey },
      body: JSON.stringify(toGeminiBody(bodyObj)),
      signal: controller.signal,
    });
    const latency = nowMs() - started;
    if (!resp.ok) return { resp: resp, latency: latency };
    if (isStream) {
      return { resp: new Response(translateGeminiStream(resp.body, model), { status: 200, headers: copyUpstreamHeaders(resp, "text/event-stream") }), latency: latency };
    }
    const g = await resp.json();
    return { resp: new Response(JSON.stringify(geminiToOpenAICompletion(g, model)), { status: 200, headers: copyUpstreamHeaders(resp, "application/json") }), latency: latency };
  } finally {
    clearTimeout(timer);
  }
}

function extractUsage(json) {
  if (!json) return null;
  if (json.usage && typeof json.usage.total_tokens === "number") {
    return { total: json.usage.total_tokens, prompt: json.usage.prompt_tokens || 0, completion: json.usage.completion_tokens || 0 };
  }
  if (json.usageMetadata && typeof json.usageMetadata.totalTokenCount === "number") {
    return { total: json.usageMetadata.totalTokenCount, prompt: json.usageMetadata.promptTokenCount || 0, completion: json.usageMetadata.candidatesTokenCount || 0 };
  }
  return null;
}

async function logRequest(env, entry) {
  try {
    await env.DB.prepare(
      "INSERT INTO logs (ts, preset, provider, key_label, model, ok, http_status, latency_ms, total_tokens, note, gw_key_id, gw_label, prompt_tokens, completion_tokens) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)")
      .bind(entry.ts, entry.preset || null, entry.provider || null, entry.keyLabel || null, entry.model || null,
        entry.ok ? 1 : 0, entry.httpStatus || null, entry.latency || null, entry.totalTokens || null, entry.note || null,
        entry.gwKeyId === undefined ? null : entry.gwKeyId, entry.gwLabel || null,
        entry.promptTokens || null, entry.completionTokens || null).run();
    // 日志按时间保留 7 天。不按条数删：每日限额是数今天日志算的，按条数会在
    // 多用户冲刷下删掉某人今天的记录、让限额失准
    await env.DB.prepare("DELETE FROM logs WHERE ts < ?").bind(entry.ts - 7 * 24 * 3600 * 1000).run();
    // 累计计数落在 gw_keys 本行：日志只留 7 天，累计调用/Token 不能靠数日志
    if (entry.gwKeyId) {
      await env.DB.prepare("UPDATE gw_keys SET total_req = COALESCE(total_req, 0) + 1, total_tok = COALESCE(total_tok, 0) + ? WHERE id = ?")
        .bind(entry.totalTokens || 0, entry.gwKeyId).run();
    }
  } catch (e) { /* 日志失败不影响主流程 */ }
}

// 门口拦截记录：鉴权/预设校验没过的请求也落一条日志（否则直接返回、
// 面板里完全无痕，排查时看不到任何线索）。
// 只记原因与来源（IP/UA），绝不记 key 值；gw_key_id 留空——不进 gw_keys
// 累计计数、也不占每日限额（限额按 gw_key_id 数日志）。带内存节流（每
// 10 分钟最多 30 条/isolate），防未授权流量把日志表刷爆。
let _doorWin = { start: 0, count: 0 };
async function logDoor(env, req, info) {
  const t = nowMs();
  if (t - _doorWin.start > 600000) _doorWin = { start: t, count: 0 };
  if (_doorWin.count >= 30) return;
  _doorWin.count++;
  const ip = req.headers.get("cf-connecting-ip") || req.headers.get("x-forwarded-for") || "";
  const ua = (req.headers.get("user-agent") || "").slice(0, 80);
  const note = "门口拦截：" + info.reason + (info.where ? " · " + info.where : "") + (ip ? " · 来源 " + ip : "") + (ua ? " · UA " + ua : "");
  await logRequest(env, { ts: t, preset: info.preset || null, provider: null, keyLabel: null, model: null, ok: false, httpStatus: info.status, latency: null, totalTokens: null, note: note, gwKeyId: null, gwLabel: info.label || null, promptTokens: null, completionTokens: null });
}

// 网关主流程：/v1/chat/completions 与 /v1/embeddings 共用
async function handleInference(env, req, kind, ctx) {
  const caller = await gatewayCaller(env, req);
  if (!caller) {
    await logDoor(env, req, { status: 401, reason: "密钥无效或未提供" });
    return errResp("Unauthorized", 401, "authentication_error");
  }
  if (caller.expired) {
    await logDoor(env, req, { status: 401, reason: "密钥已过期", label: caller.label });
    return errResp("这把网关密钥（" + (caller.label || "未命名") + "）已过期，请联系管理员续期或换一把新密钥", 401, "gw_key_expired");
  }
  let bodyObj;
  try { bodyObj = await req.json(); } catch (e) { return errResp("请求体不是合法 JSON", 400); }
  const modelField = bodyObj.model || "";
  const presetName = modelField.indexOf("@presets/") === 0 ? modelField.slice("@presets/".length) : modelField;
  const preset = await env.DB.prepare("SELECT * FROM presets WHERE name = ?").bind(presetName).first();
  if (!preset) {
    await logDoor(env, req, { status: 404, reason: "预设不存在", preset: presetName, label: caller.label });
    return errResp("找不到预设「" + presetName + "」。先在管理页 /admin 里建一个预设，调用时 model 填预设名。", 404, "not_found");
  }
  if ((preset.kind || "chat") !== kind) {
    return errResp("预设「" + presetName + "」是 " + (preset.kind === "embedding" ? "向量" : "对话") + " 类型，不能用在这个端点上", 400, "preset_kind_mismatch");
  }
  // 网关密钥的预设权限：名单为空 = 全部可用；不在名单直接 403
  // （同时落一条门口拦截记录）
  if (!caller.admin && caller.presets) {
    const allowedPresets = caller.presets.split(",").map((s) => s.trim()).filter(Boolean);
    if (allowedPresets.length && allowedPresets.indexOf(presetName) < 0) {
      await logDoor(env, req, { status: 403, reason: "密钥无此预设权限", preset: presetName, label: caller.label });
      return errResp("这把网关密钥（" + (caller.label || "未命名") + "）只能使用预设：" + allowedPresets.join("、") + "，不能使用「" + presetName + "」。请改用允许的预设，或联系管理员调整这把密钥的预设权限", 403, "gw_key_preset_forbidden");
    }
  }
  let branches = [];
  try { branches = JSON.parse(preset.branches || "[]"); } catch (e) { branches = []; }
  if (!branches.length) return errResp("预设「" + presetName + "」还没有分支（提供商+模型）", 400);

  // 分支顺序：fallback 按原序；weighted 按权重随机排序后再依次回退
  let ordered = branches.slice();
  if (preset.mode === "weighted") {
    ordered = ordered.map((b) => ({ b: b, r: Math.random() * (b.weight || 1) }))
      .sort((a, b2) => b2.r - a.r).map((x) => x.b);
  }

  const now = nowMs();
  const tz = env.TZ || "Asia/Shanghai";
  const isStream = !!bodyObj.stream;
  const attempts = [];
  const log2 = (entry) => logRequest(env, Object.assign({ gwKeyId: caller.id, gwLabel: caller.label }, entry));
  // 每把网关密钥的每日限额（管理员不限）：按今天已落日志的笔数 / 总 token 判断；
  // 超限直接拒绝且不落日志，免得失控的客户端把日志和计数一起刷爆
  if (!caller.admin && (caller.dailyReqLimit || caller.dailyTokLimit)) {
    const uRow = await env.DB.prepare("SELECT COUNT(*) AS c, COALESCE(SUM(total_tokens), 0) AS t FROM logs WHERE gw_key_id = ? AND ts >= ?").bind(caller.id, dayStartMs(now, tz)).first();
    const usedReq = uRow ? uRow.c || 0 : 0;
    const usedTok = uRow ? uRow.t || 0 : 0;
    if ((caller.dailyReqLimit && usedReq >= caller.dailyReqLimit) || (caller.dailyTokLimit && usedTok >= caller.dailyTokLimit)) {
      const limTxt = [caller.dailyReqLimit ? caller.dailyReqLimit + " 次/日" : "", caller.dailyTokLimit ? caller.dailyTokLimit + " token/日" : ""].filter(Boolean).join("、");
      return errResp("这把网关密钥（" + (caller.label || "未命名") + "）今日额度已用完（上限：" + limTxt + "），请明天再试，或联系管理员调整上限", 429, "gw_key_quota_exceeded");
    }
  }
  let totalLatency = 0;
  // 全失败汇总日志的归属：最后真正试过的分支；一次都没试成时退到第一个分支
  let lastTryProv = null, lastTryModel = null, firstProv = null, firstModel = null;

  for (const branch of ordered) {
    const prov = await resolveProvider(env, branch.provider);
    if (!prov) { attempts.push(branch.provider + ": 提供商不存在"); continue; }
    if (!firstProv) { firstProv = prov.name; firstModel = branch.model; }
    const triedKeyIds = [];
    // 每个分支内最多把健康的 key 都试一遍（上限 5 把）
    for (let attempt = 0; attempt < 5; attempt++) {
      const keyRow = await pickKey(env, branch.provider, triedKeyIds, nowMs(), tz, branch.model);
      if (!keyRow) {
        // 整支分支一次都没试上：把原因写进尝试记录，否则 429 里看不出这支为什么没接上
        if (attempt === 0) attempts.push(prov.name + "/" + branch.model + "：无可用 key（" + (await unavailableReason(env, branch.provider, branch.model, nowMs(), tz)) + "）");
        break;
      }
      triedKeyIds.push(keyRow.id);
      lastTryProv = prov.name; lastTryModel = branch.model;
      await countAttempt(env, keyRow.id, nowMs());
      let outcome;
      try {
        outcome = await callUpstream(env, prov, keyRow, branch.model, kind, bodyObj, isStream);
      } catch (e) {
        const emsg = e && e.message ? e.message : String(e);
        if (emsg.indexOf("key 解密失败") === 0) {
          // 解密失败是整把 key 的永久错误（与模型无关）：标失效、不再重试
          attempts.push(prov.name + "/" + (keyRow.label || keyRow.id) + ": " + emsg);
          await env.DB.prepare("UPDATE api_keys SET invalid = 1 WHERE id = ?").bind(keyRow.id).run();
          await env.DB.prepare("UPDATE key_state SET last_error = ? WHERE key_id = ?").bind("key 解密失败（ENCRYPTION_SECRET/ADMIN_PASSWORD 可能被改过），已标记失效", keyRow.id).run();
          continue;
        }
        attempts.push(prov.name + "/" + (keyRow.label || keyRow.id) + ": 网络错误 " + emsg);
        await markFailure(env, keyRow.id, 0, "网络错误", nowMs(), branch.model);
        continue;
      }
      totalLatency += outcome.latency;
      const resp = outcome.resp;
      await learnFromHeaders(env, keyRow.id, resp.headers, nowMs());

      if (resp.status === 429) {
        let bodyText = "";
        try { bodyText = await resp.text(); } catch (e) {}
        const g429 = parseGoogle429(bodyText);
        const r429 = await mark429(env, keyRow.id, resp.headers, nowMs(), branch.model, g429);
        attempts.push(prov.name + "/" + (keyRow.label || keyRow.id) + ": 429 已冷却 " + r429.waitS + "s" +
          (r429.modelScoped ? "（仅模型 " + branch.model + "，" + r429.quotaId + "）" : ""));
        continue;
      }
      if (resp.status === 401 || resp.status === 403) {
        attempts.push(prov.name + "/" + (keyRow.label || keyRow.id) + ": " + resp.status + " key 被拒");
        await markFailure(env, keyRow.id, resp.status, "", nowMs());
        try { await resp.text(); } catch (e) {}
        continue;
      }
      if (resp.status >= 500) {
        attempts.push(prov.name + "/" + (keyRow.label || keyRow.id) + ": " + resp.status + " 上游错误");
        await markFailure(env, keyRow.id, resp.status, "", nowMs(), branch.model);
        try { await resp.text(); } catch (e) {}
        continue;
      }
      if (resp.status >= 400) {
        // 请求本身的问题（参数/模型名错等）：原样返回，不换 key
        const text = await resp.text();
        // 把上游错误原文的摘要记进日志备注，同类 400 下次看日志就能定性
        let snippet = "";
        try {
          const j = JSON.parse(text);
          snippet = (j && j.error && (j.error.message || (typeof j.error === "string" ? j.error : ""))) || "";
        } catch (e) { snippet = text; }
        snippet = String(snippet || "").replace(/\s+/g, " ").slice(0, 180);
        // Google 的位置拒绝：400 但错不在请求——是 Worker 出口
        // 位置被 Google 按地区拒（同一个 key 换个出口常能成）。
        // 不原样回客户端：
        // 记进尝试记录后跳过本支剩下的 key、落下一分支；全支皆然才走
        // 全失败汇总。不标 key 失效、也不冷却——key 本身没病。
        if (resp.status === 400 && /location is not supported/i.test(snippet)) {
          attempts.push(prov.name + "/" + (keyRow.label || keyRow.id) + ": 400 位置不支持（上游按出口位置拒绝），跳过本支");
          break;
        }
        await log2({ ts: now, preset: presetName, provider: prov.name, keyLabel: keyRow.label, model: branch.model, ok: false, httpStatus: resp.status, latency: totalLatency, note: attempts.concat(["上游返回 " + resp.status + (snippet ? "：" + snippet : "")]).join(" → ") });
        const h4 = copyUpstreamHeaders(resp, resp.headers.get("content-type") || "application/json");
        h4.set("x-gateway-provider", prov.code);
        h4.set("x-gateway-key", encodeURIComponent(keyRow.label || ""));
        h4.set("x-gateway-preset", encodeURIComponent(presetName));
        return new Response(text, { status: resp.status, headers: h4 });
      }

      // 成功
      await markSuccess(env, keyRow.id);
      const respHeaders = copyUpstreamHeaders(resp, resp.headers.get("content-type") || (isStream ? "text/event-stream" : "application/json"));
      respHeaders.set("x-gateway-provider", prov.code);
      respHeaders.set("x-gateway-key", encodeURIComponent(keyRow.label || ""));
      respHeaders.set("x-gateway-preset", encodeURIComponent(presetName));
      if (isStream && resp.body) {
        // 流式：先过「首块门」再透传。上游超时只覆盖等响应头，
        // 回了响应头之后流若卡住没人管（kilo 免费模型实测能挂数分钟）：
        // ① 首块门：第一个数据块在期限内没到（或上游直接空流）→ 当作本支
        //    失败，按模型短冷却后 continue 换下一把 key / 下一支，客户端无感；
        // ② 透传带空闲看门狗：连续无新块超期限 → 掐断报错并落失败日志；
        // ③ usage 统计在透传时顺手扫（不走 tee 旁路），口径不变。
        const firstMs = streamFirstTimeoutMs(env);
        const idleMs = streamIdleTimeoutMs(env);
        const reader = resp.body.getReader();
        const first = await readChunkWithTimeout(reader, firstMs);
        if (first.timeout || (first.done && !first.value)) {
          try { await reader.cancel(); } catch (e) {}
          const why = first.timeout
            ? "流式 " + Math.round(firstMs / 1000) + " 秒未出数据（疑上游卡死）"
            : "上游流式空响应";
          attempts.push(prov.name + "/" + (keyRow.label || keyRow.id) + ": " + why);
          await markFailure(env, keyRow.id, 0, why, nowMs(), branch.model);
          continue;
        }
        const decoder = new TextDecoder();
        let buf = "", sTotal = null, sPrompt = null, sCompletion = null;
        let finished = false, stallNote = "", clientGone = false;
        const scanChunk = (value) => {
          buf += decoder.decode(value, { stream: true });
          if (buf.length > 2000000) buf = buf.slice(-1000000);
          let idx;
          while ((idx = buf.indexOf("\n")) >= 0) {
            const line = buf.slice(0, idx); buf = buf.slice(idx + 1);
            if (line.indexOf("data:") === 0 && line.indexOf("usage") >= 0) {
              try {
                const j = JSON.parse(line.slice(5).trim());
                const u = extractUsage(j);
                if (u) { sTotal = u.total; sPrompt = u.prompt; sCompletion = u.completion; }
              } catch (e) {}
            }
          }
        };
        scanChunk(first.value);
        const finalize = async () => {
          if (finished) return; finished = true;
          await addTokens(env, keyRow.id, sTotal || 0, nowMs());
          const base = attempts.length ? attempts.join(" → ") : "";
          if (stallNote) {
            await log2({ ts: now, preset: presetName, provider: prov.name, keyLabel: keyRow.label, model: branch.model, ok: false, httpStatus: resp.status, latency: totalLatency, totalTokens: sTotal, promptTokens: sPrompt, completionTokens: sCompletion, note: (base ? base + " → " : "") + stallNote });
          } else {
            await log2({ ts: now, preset: presetName, provider: prov.name, keyLabel: keyRow.label, model: branch.model, ok: true, httpStatus: resp.status, latency: totalLatency, totalTokens: sTotal, promptTokens: sPrompt, completionTokens: sCompletion, note: base ? base + " → 成功" : (clientGone ? "客户端中途断开" : "") });
          }
        };
        const gated = new ReadableStream({
          start(controller) { controller.enqueue(first.value); },
          async pull(controller) {
            const r = await readChunkWithTimeout(reader, idleMs);
            if (r.timeout) {
              stallNote = "流式中断：" + Math.round(idleMs / 1000) + " 秒无新数据（疑上游卡死）";
              try { await reader.cancel(); } catch (e) {}
              await finalize();
              controller.error(new Error(stallNote));
              return;
            }
            if (r.error) { await finalize(); controller.error(r.error); return; }
            if (r.done) { await finalize(); controller.close(); return; }
            scanChunk(r.value);
            controller.enqueue(r.value);
          },
          async cancel() {
            clientGone = true;
            try { await reader.cancel(); } catch (e) {}
            const p = finalize();
            if (ctx && ctx.waitUntil) ctx.waitUntil(p);
            await p;
          },
        });
        return new Response(gated, { status: resp.status, headers: respHeaders });
      }
      const text = await resp.text();
      let usage = null;
      try { usage = extractUsage(JSON.parse(text)); } catch (e) {}
      await addTokens(env, keyRow.id, usage ? usage.total : 0, nowMs());
      await log2({ ts: now, preset: presetName, provider: prov.name, keyLabel: keyRow.label, model: branch.model, ok: true, httpStatus: resp.status, latency: totalLatency, totalTokens: usage ? usage.total : null, promptTokens: usage ? usage.prompt : null, completionTokens: usage ? usage.completion : null, note: attempts.length ? attempts.join(" → ") + " → 成功" : "" });
      return new Response(text, { status: resp.status, headers: respHeaders });
    }
  }

  await log2({ ts: now, preset: presetName, provider: lastTryProv || firstProv, keyLabel: null, model: lastTryModel || firstModel, ok: false, httpStatus: 429, latency: totalLatency, note: attempts.join(" → ") });
  return errResp("所有分支的 key 都不可用（冷却中/已用满/已失效）。尝试记录：" + attempts.join("；"), 429, "all_keys_exhausted");
}

async function handleModels(env, req) {
  const caller = await gatewayCaller(env, req);
  if (!caller) { await logDoor(env, req, { status: 401, reason: "密钥无效或未提供", where: "/v1/models" }); return errResp("Unauthorized", 401, "authentication_error"); }
  if (caller.expired) { await logDoor(env, req, { status: 401, reason: "密钥已过期", label: caller.label, where: "/v1/models" }); return errResp("这把网关密钥（" + (caller.label || "未命名") + "）已过期，请联系管理员续期或换一把新密钥", 401, "gw_key_expired"); }
  const res = await env.DB.prepare("SELECT name, kind FROM presets ORDER BY id ASC").all();
  let rows = res.results || [];
  if (!caller.admin && caller.presets) {
    const allowedPresets = caller.presets.split(",").map((s) => s.trim()).filter(Boolean);
    if (allowedPresets.length) rows = rows.filter((p) => allowedPresets.indexOf(p.name) >= 0);
  }
  const data = rows.map((p) => ({ id: p.name, object: "model", created: 0, owned_by: "cf-gateway", kind: p.kind }));
  return jsonResp({ object: "list", data: data });
}

// ---------- 管理页会话 ----------
async function makeSession(env) {
  const exp = Math.floor(nowMs() / 1000) + 7 * 24 * 3600;
  const sig = await hmacHex(env.ADMIN_PASSWORD, "session:" + exp);
  return exp + "." + sig;
}
async function checkSession(env, req) {
  const auth = req.headers.get("authorization") || "";
  if (env.ADMIN_PASSWORD && auth === "Bearer " + env.ADMIN_PASSWORD) return true;
  const cookie = req.headers.get("cookie") || "";
  const m = cookie.match(/gw_admin=([^;]+)/);
  if (!m) return false;
  const parts = decodeURIComponent(m[1]).split(".");
  if (parts.length !== 2) return false;
  const exp = parseInt(parts[0], 10);
  if (isNaN(exp) || exp < Math.floor(nowMs() / 1000)) return false;
  const sig = await hmacHex(env.ADMIN_PASSWORD, "session:" + exp);
  return sig === parts[1];
}

// 登录防爆破：同一 IP 10 分钟内错 5 次，锁定 15 分钟
async function loginLockedSeconds(env, ip, now) {
  const row = await env.DB.prepare("SELECT locked_until FROM login_guard WHERE ip = ?").bind(ip).first();
  if (row && row.locked_until && row.locked_until > now) return Math.ceil((row.locked_until - now) / 1000);
  return 0;
}
async function loginRegisterFail(env, ip, now) {
  const row = await env.DB.prepare("SELECT * FROM login_guard WHERE ip = ?").bind(ip).first();
  let fails = 1, windowStart = now;
  if (row && now - (row.window_start || 0) < 600000) { fails = (row.fails || 0) + 1; windowStart = row.window_start; }
  let lockedUntil = 0;
  if (fails >= 5) { lockedUntil = now + 900000; fails = 0; windowStart = now; }
  await env.DB.prepare(
    "INSERT INTO login_guard (ip, fails, window_start, locked_until) VALUES (?, ?, ?, ?) " +
    "ON CONFLICT(ip) DO UPDATE SET fails = excluded.fails, window_start = excluded.window_start, locked_until = excluded.locked_until")
    .bind(ip, fails, windowStart, lockedUntil).run();
  return lockedUntil ? Math.ceil((lockedUntil - now) / 1000) : 0;
}
async function loginClearFails(env, ip) {
  await env.DB.prepare("DELETE FROM login_guard WHERE ip = ?").bind(ip).run();
}
function clientIp(req) {
  return req.headers.get("cf-connecting-ip") || "unknown";
}

async function adminKeyView(env, row, now, tz) {
  await touchState(env, row, now, tz);
  const fresh = await getKeyRow(env, row.id);
  const h = keyHealth(fresh, now);
  let masked = "";
  try { masked = maskSecret(await decryptSecret(env, fresh.secret_enc)); } catch (e) { masked = "（解密失败）"; }
  let mcs = [];
  try {
    const mcRes = await env.DB.prepare("SELECT model, until FROM model_cooldown WHERE key_id = ? AND until > ? ORDER BY until ASC").bind(fresh.id, now).all();
    mcs = (mcRes.results || []).map(function (r) { return { model: r.model, secondsLeft: Math.max(1, Math.round((r.until - now) / 1000)) }; });
  } catch (e) {}
  return {
    id: fresh.id, provider: fresh.provider, label: fresh.label, masked: masked, models: fresh.models || "",
    priority: fresh.priority, daily_req_limit: fresh.daily_req_limit, daily_tok_limit: fresh.daily_tok_limit,
    disabled: !!fresh.disabled, invalid: !!fresh.invalid,
    status: h.status, statusLabel: h.label, secondsLeft: h.secondsLeft || 0,
    day_req_used: fresh.day_req_used || 0, day_tok_used: fresh.day_tok_used || 0,
    learned_rpm: fresh.learned_rpm, learned_tpm: fresh.learned_tpm, learned_rpd: fresh.learned_rpd, learned_tpd: fresh.learned_tpd,
    rem_rpm: (fresh.rem_bucket === Math.floor(now / 60000)) ? fresh.rem_rpm : null,
    rem_day_req: fresh.rem_day_req,
    last_error: fresh.last_error, last_used_at: fresh.last_used_at || 0, modelCooldowns: mcs,
  };
}

async function handleAdminApi(env, req, path, adminBase, ctx) {
  const now = nowMs();
  const tz = env.TZ || "Asia/Shanghai";

  if (path === "/api/login" && req.method === "POST") {
    let body = {};
    try { body = await req.json(); } catch (e) {}
    if (!env.ADMIN_PASSWORD) return errResp("服务端还没设置 ADMIN_PASSWORD 机密变量", 500);
    const ip = clientIp(req);
    const lockedS = await loginLockedSeconds(env, ip, now);
    if (lockedS) return errResp("尝试次数过多，请 " + Math.ceil(lockedS / 60) + " 分钟后再试", 429);
    if (body.password !== env.ADMIN_PASSWORD) {
      const lockNow = await loginRegisterFail(env, ip, now);
      if (lockNow) return errResp("尝试次数过多，已锁定约 " + Math.ceil(lockNow / 60) + " 分钟", 429);
      return errResp("密码不对", 401);
    }
    await loginClearFails(env, ip);
    const token = await makeSession(env);
    return new Response(JSON.stringify({ ok: true }), {
      headers: {
        "content-type": "application/json",
        "set-cookie": "gw_admin=" + encodeURIComponent(token) + "; Path=" + adminBase + "; HttpOnly; Secure; SameSite=Lax; Max-Age=604800",
      },
    });
  }
  if (path === "/api/login-form" && req.method === "POST") {
    // 无 JS 时的表单登录兜底：校验后种 cookie 并跳回 /admin
    let pw = "";
    try { const fd = await req.formData(); pw = fd.get("password") || ""; } catch (e) {}
    if (!env.ADMIN_PASSWORD) return errResp("服务端还没设置 ADMIN_PASSWORD 机密变量", 500);
    const ip2 = clientIp(req);
    if (await loginLockedSeconds(env, ip2, now)) {
      return new Response(null, { status: 302, headers: { location: adminBase + "?login_error=locked" } });
    }
    if (pw !== env.ADMIN_PASSWORD) {
      const lockNow2 = await loginRegisterFail(env, ip2, now);
      return new Response(null, { status: 302, headers: { location: adminBase + (lockNow2 ? "?login_error=locked" : "?login_error=1") } });
    }
    await loginClearFails(env, ip2);
    const token = await makeSession(env);
    return new Response(null, {
      status: 302,
      headers: {
        location: adminBase,
        "set-cookie": "gw_admin=" + encodeURIComponent(token) + "; Path=" + adminBase + "; HttpOnly; Secure; SameSite=Lax; Max-Age=604800",
      },
    });
  }
  if (path === "/api/logout" && req.method === "POST") {
    return new Response(JSON.stringify({ ok: true }), {
      headers: { "content-type": "application/json", "set-cookie": "gw_admin=; Path=" + adminBase + "; HttpOnly; Secure; SameSite=Lax; Max-Age=0" },
    });
  }
  if (!(await checkSession(env, req))) return errResp("未登录", 401, "authentication_error");

  if (path === "/api/providers" && req.method === "GET") {
    return jsonResp({ providers: await listAllProviders(env) });
  }
  if (path === "/api/providers" && req.method === "POST") {
    let body = {};
    try { body = await req.json(); } catch (e) {}
    if (!body.name || !body.base_url) return errResp("名称和接口地址都要填", 400);
    const url = String(body.base_url).trim();
    if (!/^https:\/\//.test(url)) return errResp("接口地址要以 https:// 开头", 400);
    const r = await env.DB.prepare("INSERT INTO custom_providers (name, base_url, created_at) VALUES (?, ?, ?)")
      .bind(String(body.name).trim(), url.replace(/\/+$/, ""), now).run();
    return jsonResp({ ok: true, id: r.meta && r.meta.last_row_id });
  }
  const cpDel = path.match(/^\/api\/providers\/c(\d+)$/);
  if (cpDel && req.method === "DELETE") {
    const code = "c" + cpDel[1];
    const used = await env.DB.prepare("SELECT COUNT(*) AS n FROM api_keys WHERE provider = ?").bind(code).first();
    if (used && used.n > 0) return errResp("这个提供商下面还有 key，先删 key 再删提供商", 400);
    const pRes = await env.DB.prepare("SELECT name, branches FROM presets").all();
    const usedBy = [];
    for (const p of (pRes.results || [])) {
      let brs = [];
      try { brs = JSON.parse(p.branches || "[]"); } catch (e) {}
      if (Array.isArray(brs) && brs.some(function (b) { return b && b.provider === code; })) usedBy.push(p.name);
    }
    if (usedBy.length) return errResp("预设「" + usedBy.join("」、「") + "」还在用这个提供商，先去预设里删掉对应分支，再删提供商", 400);
    await env.DB.prepare("DELETE FROM custom_providers WHERE id = ?").bind(parseInt(cpDel[1], 10)).run();
    return jsonResp({ ok: true });
  }

  const cpUpd = path.match(/^\/api\/providers\/c(\d+)\/update$/);
  if (cpUpd && req.method === "POST") {
    let body = {};
    try { body = await req.json(); } catch (e) {}
    const url = String(body.base_url || "").trim();
    if (!/^https:\/\//.test(url)) return errResp("接口地址要以 https:// 开头", 400);
    await env.DB.prepare("UPDATE custom_providers SET base_url = ? WHERE id = ?").bind(url.replace(/\/+$/, ""), parseInt(cpUpd[1], 10)).run();
    return jsonResp({ ok: true });
  }

  if (path === "/api/keys" && req.method === "GET") {
    const res = await env.DB.prepare("SELECT id FROM api_keys ORDER BY provider ASC, priority ASC, id ASC").all();
    const views = [];
    for (const r of (res.results || [])) {
      const row = await getKeyRow(env, r.id);
      views.push(await adminKeyView(env, row, now, tz));
    }
    // 近 7 天平均延迟：按 provider + 备注名对日志聚合（改名前的历史归不到新名下，可接受）
    try {
      const latRes = await env.DB.prepare("SELECT provider, key_label, AVG(latency_ms) AS a FROM logs WHERE ts >= ? AND latency_ms IS NOT NULL GROUP BY provider, key_label").bind(now - 7 * 24 * 3600 * 1000).all();
      const latMap = {};
      for (const r of (latRes.results || [])) latMap[(r.provider || "") + "|" + (r.key_label || "")] = Math.round(r.a);
      for (const v of views) v.avg_latency_ms = latMap[(v.provider || "") + "|" + (v.label || "")] || null;
    } catch (e) {}
    return jsonResp({ keys: views });
  }
  if (path === "/api/keys" && req.method === "POST") {
    let body = {};
    try { body = await req.json(); } catch (e) {}
    if (!body.provider || !body.secret) return errResp("提供商和 key 都要填", 400);
    const prov = await resolveProvider(env, body.provider);
    if (!prov) return errResp("提供商不存在", 400);
    if (prov.accountKey && String(body.secret).indexOf(":") < 0) {
      return errResp("Workers AI 的 key 要填成 账号ID:API令牌（中间英文冒号）", 400);
    }
    const enc = await encryptSecret(env, String(body.secret).trim());
    const r = await env.DB.prepare(
      "INSERT INTO api_keys (provider, label, secret_enc, priority, daily_req_limit, daily_tok_limit, created_at, models) VALUES (?, ?, ?, ?, ?, ?, ?, ?)")
      .bind(body.provider, String(body.label || "").trim(), enc,
        body.priority ? parseInt(body.priority, 10) : 100,
        body.daily_req_limit ? parseInt(body.daily_req_limit, 10) : null,
        body.daily_tok_limit ? parseInt(body.daily_tok_limit, 10) : null, now,
        normalizeModels(body.models || "")).run();
    const newId = r.meta && r.meta.last_row_id;
    if (newId) await env.DB.prepare("INSERT OR IGNORE INTO key_state (key_id) VALUES (?)").bind(newId).run();
    return jsonResp({ ok: true, id: newId });
  }
  const keyAction = path.match(/^\/api\/keys\/(\d+)\/(update|delete|reset|probe)$/);
  if (keyAction && req.method === "POST") {
    const keyId = parseInt(keyAction[1], 10);
    const action = keyAction[2];
    const row = await getKeyRow(env, keyId);
    if (!row) return errResp("key 不存在", 404);
    if (action === "delete") {
      await env.DB.prepare("DELETE FROM api_keys WHERE id = ?").bind(keyId).run();
      await env.DB.prepare("DELETE FROM key_state WHERE key_id = ?").bind(keyId).run();
      await env.DB.prepare("DELETE FROM model_cooldown WHERE key_id = ?").bind(keyId).run();
      return jsonResp({ ok: true });
    }
    if (action === "reset") {
      await env.DB.prepare("UPDATE api_keys SET invalid = 0 WHERE id = ?").bind(keyId).run();
      await env.DB.prepare("UPDATE key_state SET cooldown_until = 0, fail_429_streak = 0, last_error = NULL, rem_rpm = NULL, rem_tpm = NULL, rem_day_req = NULL, rem_bucket = 0 WHERE key_id = ?").bind(keyId).run();
      await env.DB.prepare("DELETE FROM model_cooldown WHERE key_id = ?").bind(keyId).run();
      return jsonResp({ ok: true });
    }
    if (action === "update") {
      let body = {};
      try { body = await req.json(); } catch (e) {}
      let provider = row.provider;
      if (body.provider !== undefined && body.provider !== row.provider) {
        const np = await resolveProvider(env, body.provider);
        if (!np) return errResp("提供商不存在", 400);
        provider = body.provider;
      }
      let secretEnc = row.secret_enc, invalid = row.invalid;
      if (body.secret !== undefined && String(body.secret).trim()) {
        const prov = await resolveProvider(env, provider);
        if (prov && prov.accountKey && String(body.secret).indexOf(":") < 0) {
          return errResp("Workers AI 的 key 要填成 账号ID:API令牌（中间英文冒号）", 400);
        }
        secretEnc = await encryptSecret(env, String(body.secret).trim());
        invalid = 0; // 换了新 key，旧的失效标记一并清掉
      } else if (provider !== row.provider) {
        const prov = await resolveProvider(env, provider);
        if (prov && prov.accountKey) {
          const plain = await decryptSecret(env, row.secret_enc);
          if (plain.indexOf(":") < 0) return errResp("这把 key 不是 账号ID:令牌 格式，不能换到 Workers AI", 400);
        }
      }
      await env.DB.prepare(
        "UPDATE api_keys SET provider = ?, label = ?, secret_enc = ?, invalid = ?, priority = ?, daily_req_limit = ?, daily_tok_limit = ?, disabled = ?, models = ? WHERE id = ?")
        .bind(
          provider,
          body.label !== undefined ? String(body.label) : row.label,
          secretEnc, invalid,
          body.priority !== undefined ? parseInt(body.priority, 10) : row.priority,
          body.daily_req_limit !== undefined ? (body.daily_req_limit ? parseInt(body.daily_req_limit, 10) : null) : row.daily_req_limit,
          body.daily_tok_limit !== undefined ? (body.daily_tok_limit ? parseInt(body.daily_tok_limit, 10) : null) : row.daily_tok_limit,
          body.disabled !== undefined ? (body.disabled ? 1 : 0) : row.disabled,
          body.models !== undefined ? normalizeModels(body.models) : (row.models || ""),
          keyId).run();
      if (secretEnc !== row.secret_enc) {
        await env.DB.prepare("UPDATE key_state SET last_error = NULL WHERE key_id = ?").bind(keyId).run();
      }
      return jsonResp({ ok: true });
    }
    if (action === "probe") {
      // 探活：GET 上游 /models（不花 token），只看 key 是否被接受
      const prov = await resolveProvider(env, row.provider);
      if (!prov) return errResp("提供商不存在", 400);
      const plain = await decryptSecret(env, row.secret_enc);
      let base = prov.base, authToken = plain;
      if (prov.accountKey) {
        const idx = plain.indexOf(":");
        if (idx < 0) return errResp("这把 key 的格式不对（应为 账号ID:令牌）", 400);
        base = base.replace("{account}", plain.slice(0, idx));
        authToken = plain.slice(idx + 1);
      }
      let probeUrl = base.replace(/\/+$/, "") + "/models";
      let probeHeaders = { "authorization": "Bearer " + authToken };
      if (prov.native === "gemini") {
        probeUrl = GEMINI_NATIVE_BASE + "/models";
        probeHeaders = { "x-goog-api-key": plain };
      }
      try {
        const pT0 = Date.now();
        const resp = await fetch(probeUrl, { headers: probeHeaders });
        const probeMs = Date.now() - pT0;
        const okStatus = resp.status === 200;
        let snippet = "";
        try {
          const t = await resp.text();
          if (!okStatus && t) {
            try {
              const j = JSON.parse(t);
              snippet = (j && j.error && (j.error.message || (typeof j.error === "string" ? j.error : ""))) || "";
            } catch (e) { snippet = t; }
            snippet = String(snippet).replace(/\s+/g, " ").slice(0, 220);
          }
        } catch (e) {}
        if (resp.status === 401 || resp.status === 403) {
          await env.DB.prepare("UPDATE api_keys SET invalid = 1 WHERE id = ?").bind(keyId).run();
        } else if (okStatus) {
          await env.DB.prepare("UPDATE api_keys SET invalid = 0 WHERE id = ?").bind(keyId).run();
          await env.DB.prepare("UPDATE key_state SET last_error = NULL WHERE key_id = ?").bind(keyId).run();
        }
        const tail = snippet ? "：" + snippet : "";
        return jsonResp({ ok: true, httpStatus: resp.status, ms: probeMs, verdict: okStatus ? "上游接受这把 key" : (resp.status === 401 || resp.status === 403 ? "上游拒绝（" + resp.status + "），已标记失效" + tail : "上游返回 " + resp.status + "（探活只供参考，未改状态）" + tail) });
      } catch (e) {
        return jsonResp({ ok: false, verdict: "网络错误：" + (e && e.message ? e.message : e) });
      }
    }
  }

  if (path === "/api/presets" && req.method === "GET") {
    const res = await env.DB.prepare("SELECT * FROM presets ORDER BY id ASC").all();
    const presets = [];
    for (const p of (res.results || [])) {
      const branches = JSON.parse(p.branches || "[]");
      const branchStatus = [];
      for (const b of branches) branchStatus.push(await branchStatusFor(env, b.provider, b.model, now, tz));
      presets.push({ id: p.id, name: p.name, mode: p.mode, kind: p.kind, branches: branches, branchStatus: branchStatus });
    }
    return jsonResp({ presets: presets });
  }
  if (path === "/api/presets" && req.method === "POST") {
    let body = {};
    try { body = await req.json(); } catch (e) {}
    if (!body.name) return errResp("预设名要填", 400);
    const name = String(body.name).trim().replace(/^@presets\//, "");
    const branches = Array.isArray(body.branches) ? body.branches.filter((b) => b && b.provider && b.model) : [];
    if (!branches.length) return errResp("至少加一条分支（提供商+模型）", 400);
    for (const b of branches) {
      if (!(await resolveProvider(env, b.provider))) return errResp("分支里的提供商不存在：" + b.provider, 400);
    }
    const branchesJson = JSON.stringify(branches.map((b) => ({ provider: b.provider, model: String(b.model), weight: b.weight ? parseFloat(b.weight) : 1 })));
    if (body.id) {
      await env.DB.prepare("UPDATE presets SET name = ?, mode = ?, kind = ?, branches = ? WHERE id = ?")
        .bind(name, body.mode === "weighted" ? "weighted" : "fallback", body.kind === "embedding" ? "embedding" : "chat", branchesJson, parseInt(body.id, 10)).run();
    } else {
      const exist = await env.DB.prepare("SELECT id FROM presets WHERE name = ?").bind(name).first();
      if (exist) return errResp("已经有同名预设了，换个名字或编辑原有的", 400);
      await env.DB.prepare("INSERT INTO presets (name, mode, kind, branches, created_at) VALUES (?, ?, ?, ?, ?)")
        .bind(name, body.mode === "weighted" ? "weighted" : "fallback", body.kind === "embedding" ? "embedding" : "chat", branchesJson, now).run();
    }
    return jsonResp({ ok: true });
  }
  const presetDel = path.match(/^\/api\/presets\/(\d+)$/);
  if (presetDel && req.method === "DELETE") {
    await env.DB.prepare("DELETE FROM presets WHERE id = ?").bind(parseInt(presetDel[1], 10)).run();
    return jsonResp({ ok: true });
  }

  if (path === "/api/logs" && req.method === "GET") {
    const u = new URL(req.url);
    if (u.searchParams.get("all") === "1") {
      const since = dayStartMs(now, tz) - 6 * 86400000;
      const res = await env.DB.prepare("SELECT * FROM logs WHERE ts >= ? ORDER BY id DESC LIMIT 5000").bind(since).all();
      return jsonResp({ logs: res.results || [] });
    }
    const res = await env.DB.prepare("SELECT * FROM logs ORDER BY id DESC LIMIT 60").all();
    return jsonResp({ logs: res.results || [] });
  }

  if (path === "/api/playground" && req.method === "POST") {
    let body = {};
    try { body = await req.json(); } catch (e) {}
    const preset = String(body.preset || "").trim();
    if (!preset) return errResp("先选一个预设", 400);
    const pRow = await env.DB.prepare("SELECT id FROM presets WHERE name = ?").bind(preset).first();
    if (!pRow) return errResp("预设不存在", 404);
    const msgs = Array.isArray(body.messages) ? body.messages : [];
    if (!msgs.length) return errResp("消息不能为空", 400);
    const synth = new Request(new URL("/v1/chat/completions", req.url).toString(), {
      method: "POST",
      headers: { "content-type": "application/json", "authorization": "Bearer " + (env.ADMIN_PASSWORD || "") },
      body: JSON.stringify({ model: preset, messages: msgs, stream: !!body.stream,
        temperature: typeof body.temperature === "number" ? body.temperature : undefined,
        top_p: typeof body.top_p === "number" ? body.top_p : undefined,
        max_tokens: typeof body.max_tokens === "number" && body.max_tokens > 0 ? body.max_tokens : undefined }),
    });
    return handleInference(env, synth, "chat", ctx);
  }

  if (path === "/api/gwkeys" && req.method === "GET") {
    const res = await env.DB.prepare("SELECT id, label, created_at, revoked, daily_req_limit, daily_tok_limit, total_req, total_tok, key_prefix, presets, expires_at, substr(key_hash, 1, 10) AS prefix FROM gw_keys ORDER BY id ASC").all();
    const gwList = res.results || [];
    const uRes = await env.DB.prepare("SELECT gw_key_id AS gid, COUNT(*) AS c, COALESCE(SUM(total_tokens), 0) AS t FROM logs WHERE gw_key_id IS NOT NULL AND ts >= ? GROUP BY gw_key_id").bind(dayStartMs(now, env.TZ || "Asia/Shanghai")).all();
    const usageMap = {};
    for (const r of (uRes.results || [])) usageMap[r.gid] = { req: r.c, tok: r.t };
    for (const k of gwList) { const u = usageMap[k.id] || { req: 0, tok: 0 }; k.today_req = u.req; k.today_tok = u.tok; }
    return jsonResp({ gwkeys: gwList });
  }
  if (path === "/api/gwkeys" && req.method === "POST") {
    let body = {};
    try { body = await req.json(); } catch (e) {}
    const plain = "sk-gw-" + randomHex(18);
    const hash = await sha256hex(plain);
    await env.DB.prepare("INSERT INTO gw_keys (label, key_hash, created_at, daily_req_limit, daily_tok_limit, key_prefix, presets, expires_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)")
      .bind(String(body.label || ""), hash, now, parseDailyLimit(body.dailyReqLimit), parseDailyLimit(body.dailyTokLimit), plain.slice(0, 10), normalizePresetList(body.presets), (typeof body.expiresAt === "number" && body.expiresAt > 0) ? Math.floor(body.expiresAt) : null).run();
    return jsonResp({ ok: true, key: plain });
  }
  const gwRevoke = path.match(/^\/api\/gwkeys\/(\d+)\/revoke$/);
  if (gwRevoke && req.method === "POST") {
    await env.DB.prepare("UPDATE gw_keys SET revoked = 1 WHERE id = ?").bind(parseInt(gwRevoke[1], 10)).run();
    return jsonResp({ ok: true });
  }
  const gwLimits = path.match(/^\/api\/gwkeys\/(\d+)\/limits$/);
  if (gwLimits && req.method === "POST") {
    let body = {};
    try { body = await req.json(); } catch (e) {}
    await env.DB.prepare("UPDATE gw_keys SET daily_req_limit = ?, daily_tok_limit = ? WHERE id = ?")
      .bind(parseDailyLimit(body.dailyReqLimit), parseDailyLimit(body.dailyTokLimit), parseInt(gwLimits[1], 10)).run();
    if (body.presets !== undefined) {
      await env.DB.prepare("UPDATE gw_keys SET presets = ? WHERE id = ?").bind(normalizePresetList(body.presets), parseInt(gwLimits[1], 10)).run();
    }
    if (body.expiresAt !== undefined) {
      await env.DB.prepare("UPDATE gw_keys SET expires_at = ? WHERE id = ?").bind((typeof body.expiresAt === "number" && body.expiresAt > 0) ? Math.floor(body.expiresAt) : null, parseInt(gwLimits[1], 10)).run();
    }
    return jsonResp({ ok: true });
  }

  const gwDisabled = path.match(/^\/api\/gwkeys\/(\d+)\/disabled$/);
  if (gwDisabled && req.method === "POST") {
    let body = {};
    try { body = await req.json(); } catch (e) {}
    await env.DB.prepare("UPDATE gw_keys SET revoked = ? WHERE id = ?").bind(body.disabled ? 1 : 0, parseInt(gwDisabled[1], 10)).run();
    return jsonResp({ ok: true });
  }
  const gwDelete = path.match(/^\/api\/gwkeys\/(\d+)\/delete$/);
  if (gwDelete && req.method === "POST") {
    await env.DB.prepare("DELETE FROM gw_keys WHERE id = ?").bind(parseInt(gwDelete[1], 10)).run();
    return jsonResp({ ok: true });
  }

  if (path === "/api/overview" && req.method === "GET") {
    const res = await env.DB.prepare("SELECT id FROM api_keys").all();
    let healthy = 0, cooldown = 0, exhausted = 0, invalid = 0, disabled = 0, todayReq = 0, todayTok = 0;
    const keysList = [];
    for (const r of (res.results || [])) {
      const row = await getKeyRow(env, r.id);
      await touchState(env, row, now, tz);
      const fresh = await getKeyRow(env, r.id);
      const h = keyHealth(fresh, now);
      if (h.status === "healthy") healthy++;
      else if (h.status === "cooldown") cooldown++;
      else if (h.status === "exhausted") exhausted++;
      else if (h.status === "invalid") invalid++;
      else if (h.status === "disabled") disabled++;
      todayReq += fresh.day_req_used || 0;
      todayTok += fresh.day_tok_used || 0;
      keysList.push({ provider: fresh.provider, label: fresh.label, status: h.status, secondsLeft: h.secondsLeft || 0 });
    }
    const presetCount = await env.DB.prepare("SELECT COUNT(*) AS n FROM presets").first();
    // 总览图表数据：全部从日志按本地时区分桶聚合，与 KPI 同一口径
    const off = tzOffsetMs(now, tz);
    const dayStart = dayStartMs(now, tz);
    const hRes = await env.DB.prepare("SELECT CAST(((ts + ?) / 3600000) % 24 AS INTEGER) AS h, COUNT(*) AS c, COALESCE(SUM(prompt_tokens), 0) AS pin, COALESCE(SUM(completion_tokens), 0) AS pout, COALESCE(SUM(total_tokens), 0) AS tt, COALESCE(AVG(latency_ms), 0) AS lat FROM logs WHERE ts >= ? GROUP BY h").bind(off, dayStart).all();
    const hourly = [];
    for (let i = 0; i < 24; i++) hourly.push({ h: i, req: 0, tokIn: 0, tokOut: 0, tok: 0, lat: 0 });
    for (const r of (hRes.results || [])) { const b = hourly[r.h]; if (b) { b.req = r.c; b.tokIn = r.pin; b.tokOut = r.pout; b.tok = r.tt; b.lat = Math.round(r.lat); } }
    const dRes = await env.DB.prepare("SELECT date((ts + ?) / 1000, 'unixepoch') AS d, COUNT(*) AS c, COALESCE(SUM(total_tokens), 0) AS t FROM logs WHERE ts >= ? GROUP BY d").bind(off, dayStart - 6 * 86400000).all();
    const dayMap = {};
    for (const r of (dRes.results || [])) dayMap[r.d] = { req: r.c, tok: r.t };
    const days = [];
    for (let i = 6; i >= 0; i--) {
      const dstr = new Date(dayStart - i * 86400000 + off).toISOString().slice(0, 10);
      const v = dayMap[dstr] || { req: 0, tok: 0 };
      days.push({ d: dstr.slice(5), req: v.req, tok: v.tok });
    }
    const oRes = await env.DB.prepare("SELECT ok, http_status, COUNT(*) AS c FROM logs WHERE ts >= ? GROUP BY ok, http_status").bind(dayStart).all();
    const outcomes = { ok: 0, e429: 0, e5xx: 0, other: 0 };
    for (const r of (oRes.results || [])) {
      if (r.ok) outcomes.ok += r.c;
      else if (r.http_status === 429) outcomes.e429 += r.c;
      else if (r.http_status >= 500) outcomes.e5xx += r.c;
      else outcomes.other += r.c;
    }
    const cRes = await env.DB.prepare("SELECT gw_key_id AS gid, COUNT(*) AS c, COALESCE(SUM(total_tokens), 0) AS t FROM logs WHERE ts >= ? AND gw_key_id IS NOT NULL GROUP BY gw_key_id").bind(dayStart).all();
    const gwRes = await env.DB.prepare("SELECT id, label, daily_req_limit, daily_tok_limit FROM gw_keys").all();
    const gwMap = {};
    for (const g of (gwRes.results || [])) gwMap[g.id] = g;
    const callers = [];
    for (const r of (cRes.results || [])) {
      if (r.gid === 0) callers.push({ id: 0, label: "管理员", req: r.c, tok: r.t, reqLimit: null, tokLimit: null });
      else { const g = gwMap[r.gid]; callers.push({ id: r.gid, label: g ? (g.label || "") : "(已删除的密钥)", req: r.c, tok: r.t, reqLimit: g ? g.daily_req_limit : null, tokLimit: g ? g.daily_tok_limit : null }); }
    }
    callers.sort((a, b) => b.tok - a.tok);
    const bpRes = await env.DB.prepare("SELECT preset, COUNT(*) AS c, COALESCE(SUM(total_tokens), 0) AS t FROM logs WHERE ts >= ? GROUP BY preset ORDER BY t DESC, c DESC LIMIT 8").bind(dayStart).all();
    const byPreset = (bpRes.results || []).map(function (r) { return { name: r.preset || "(无预设)", req: r.c, tok: r.t }; });
    const bmRes = await env.DB.prepare("SELECT provider, model, COUNT(*) AS c, COALESCE(SUM(total_tokens), 0) AS t FROM logs WHERE ts >= ? GROUP BY provider, model ORDER BY t DESC, c DESC LIMIT 8").bind(dayStart).all();
    const byModel = (bmRes.results || []).map(function (r) { return { name: (r.provider || "") + (r.model ? " / " + r.model : ""), req: r.c, tok: r.t }; });
    const pvRes = await env.DB.prepare("SELECT provider, COUNT(*) AS c, COALESCE(AVG(latency_ms), 0) AS lat FROM logs WHERE ts >= ? AND ok = 1 AND latency_ms IS NOT NULL GROUP BY provider").bind(dayStart).all();
    const provLat = {};
    for (const r of (pvRes.results || [])) { if (r.provider) provLat[r.provider] = { req: r.c, lat: Math.round(r.lat) }; }
    const lRes = await env.DB.prepare("SELECT latency_ms FROM logs WHERE ts >= ? AND ok = 1 AND latency_ms IS NOT NULL ORDER BY latency_ms ASC").bind(dayStart).all();
    const lats = (lRes.results || []).map((r) => r.latency_ms);
    const latAvg = lats.length ? Math.round(lats.reduce((a, b) => a + b, 0) / lats.length) : 0;
    const latP95 = lats.length ? lats[Math.min(lats.length - 1, Math.floor(lats.length * 0.95))] : 0;
    return jsonResp({
      keys: { total: (res.results || []).length, healthy: healthy, cooldown: cooldown, exhausted: exhausted, invalid: invalid, disabled: disabled },
      keysList: keysList,
      today: { requests: todayReq, tokens: todayTok },
      todayLog: { requests: hourly.reduce((a, b) => a + b.req, 0), tokens: hourly.reduce((a, b) => a + b.tok, 0) },
      presets: presetCount ? presetCount.n : 0,
      hourly: hourly, days: days, outcomes: outcomes, callers: callers,
      latency: { avg: latAvg, p95: latP95 }, byPreset: byPreset, byModel: byModel, provLat: provLat,
    });
  }

  return errResp("没有这个管理接口", 404);
}

// ---------- 登录页（未登录时只下发这个，页面里不含任何系统信息） ----------
const LOGIN_HTML = String.raw`<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>登录</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link href="https://fonts.googleapis.com/css2?family=Orbitron:wght@600;800&family=JetBrains+Mono:wght@400;600;700&display=swap" rel="stylesheet">
<style>
  * { box-sizing: border-box; }
  body { margin: 0; min-height: 100vh; display: flex; align-items: center; justify-content: center;
    font-family: -apple-system, "Segoe UI", "PingFang SC", "Microsoft YaHei", sans-serif;
    background-color: #05050a;
    background-image: linear-gradient(rgba(255,255,255,.032) 1px, transparent 1px), linear-gradient(90deg, rgba(255,255,255,.032) 1px, transparent 1px),
      radial-gradient(900px 500px at 15% -10%, rgba(139,92,255,.35), transparent 60%), radial-gradient(800px 480px at 110% 110%, rgba(34,211,238,.22), transparent 60%);
    background-size: 44px 44px, 44px 44px, auto, auto;
    color: #e7eaf3; overflow: hidden; }
  .box { width: min(92vw, 340px); background: rgba(255,255,255,.045); border: 1px solid rgba(255,255,255,.1);
    border-radius: 18px; padding: 30px 26px 26px; backdrop-filter: blur(8px); box-shadow: 0 24px 60px rgba(0,0,0,.5);
    position: relative; z-index: 30; }
  .mark { width: 46px; height: 46px; border-radius: 13px; margin-bottom: 16px;
    background: linear-gradient(135deg, #8b5cff, #22d3ee); display: flex; align-items: center; justify-content: center;
    font-weight: 800; font-size: 19px; color: #fff; letter-spacing: .5px; box-shadow: 0 8px 24px rgba(139,92,255,.45); }
  h1 { font-size: 19px; margin: 0 0 4px; }
  p { margin: 0 0 18px; color: #8b93a7; font-size: 13px; }
  input { width: 100%; font-size: 15px; padding: 11px 13px; border-radius: 10px; border: 1px solid rgba(255,255,255,.14);
    background: rgba(7,11,22,.7); color: #e7eaf3; outline: none; margin-bottom: 12px; }
  input:focus { border-color: #8b5cff; box-shadow: 0 0 0 3px rgba(139,92,255,.3); }
  button { width: 100%; font-size: 15px; padding: 11px; border: none; border-radius: 10px; cursor: pointer; color: #fff;
    background: linear-gradient(135deg, #8b5cff, #0891b2); font-weight: 600; }
  button:hover { filter: brightness(1.12); }
  .err { color: #ff8a8a; font-size: 13px; min-height: 18px; margin-top: 10px; text-align: center; }
  /* 开机引导 + 数字汇聚（六角标 / 逐行日志 / 渐变进度条 / 点击跳过；
     进度走完后数字字符自四边汇聚到登录框位置，框体由模糊到清晰「拼」出来。
     动画只在 JS 启用且无登录错误、无减动效偏好时播放（html.anim），否则登录框直接可用） */
  html.anim .box { opacity: 0; transform: scale(.94) translateY(12px); filter: blur(14px); pointer-events: none;
    transition: opacity .9s cubic-bezier(.2,.8,.2,1), transform .9s cubic-bezier(.2,.8,.2,1), filter .9s cubic-bezier(.2,.8,.2,1); }
  html.anim .box.in { opacity: 1; transform: none; filter: blur(0); pointer-events: auto; }
  #boot { display: none; }
  html.anim #boot { display: grid; place-items: center; position: fixed; inset: 0; z-index: 50; cursor: pointer; }
  #bootInner { width: min(520px, 88vw); transition: opacity .45s ease, filter .45s ease; }
  #boot.out #bootInner { opacity: 0; filter: blur(8px); }
  .boot-head { display: flex; align-items: center; gap: 16px; margin-bottom: 30px; }
  .boot-hex { filter: drop-shadow(0 0 12px rgba(139,92,255,.55)); }
  .boot-title { font-family: Orbitron, sans-serif; font-size: 30px; font-weight: 800; letter-spacing: .35em; color: #fff; white-space: nowrap;
    text-shadow: 0 0 18px rgba(139,92,255,.65), 0 0 46px rgba(139,92,255,.35); }
  .boot-sub { margin-top: 5px; font-family: "JetBrains Mono", monospace; font-size: 10px; letter-spacing: .5em; color: #71717a; white-space: nowrap; }
  #bootLines { font-family: "JetBrains Mono", monospace; font-size: 12px; color: #a1a1aa; height: 160px; }
  #bootLines .term-line { margin: 7px 0; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; animation: termIn .35s ease-out; }
  #bootLines .acc { color: #8b5cff; }
  #bootLines .ok { color: #34ffaa; }
  @keyframes termIn { from { opacity: 0; transform: translateX(-8px); color: #fff; } to { opacity: 1; transform: none; } }
  .boot-barwrap { margin-top: 16px; height: 3px; background: rgba(255,255,255,.05); border-radius: 99px; overflow: hidden; }
  #bootBar { height: 100%; width: 0; background: linear-gradient(90deg, #8b5cff, #22d3ee); box-shadow: 0 0 16px rgba(139,92,255,.8); transition: width .22s; }
  .boot-meta { margin-top: 8px; display: flex; justify-content: space-between; font-family: "JetBrains Mono", monospace; font-size: 10px; color: #52525b; }
  .boot-skip { margin-top: 32px; text-align: center; font-family: "JetBrains Mono", monospace; font-size: 10px; color: #3f3f46; animation: bootPulse 1.6s ease-in-out infinite; }
  @keyframes bootPulse { 50% { opacity: .35; } }
  #cv { position: fixed; inset: 0; z-index: 60; pointer-events: none; }
</style>
</head>
<body>
  <div id="boot"><div id="bootInner">
    <div class="boot-head">
      <svg viewBox="0 0 40 40" class="boot-hex" width="56" height="56"><polygon points="20,2 36,11 36,29 20,38 4,29 4,11" fill="none" stroke="#8b5cff" stroke-width="1.5"/><polygon points="20,9 30,14.5 30,25.5 20,31 10,25.5 10,14.5" fill="rgba(139,92,255,.12)" stroke="#22d3ee" stroke-width="1"/><circle cx="20" cy="20" r="3.5" fill="#8b5cff"/></svg>
      <div><div class="boot-title">CONFLUX</div><div class="boot-sub">UNIFIED AI GATEWAY</div></div>
    </div>
    <div id="bootLines"></div>
    <div class="boot-barwrap"><div id="bootBar"></div></div>
    <div class="boot-meta"><span>BOOT SEQUENCE · CONFLUX</span><span id="bootPct">0%</span></div>
    <div class="boot-skip">[ 点击任意位置跳过 ]</div>
  </div></div>
  <canvas id="cv" width="0" height="0"></canvas>
  <form class="box" id="loginBox" method="POST" action="__ADMIN_BASE__/api/login-form">
    <div class="mark">AI</div>
    <h1>登录</h1>
    <p>请输入管理密码</p>
    <input type="password" name="password" placeholder="密码" autocomplete="current-password">
    <button type="submit">进入</button>
    <div class="err" id="e"></div>
  </form>
<script>
(function () {
  var eEl = document.getElementById("e");
  var locked = /login_error=locked/.test(location.search);
  var err = locked || /login_error=1/.test(location.search);
  if (locked) eEl.textContent = "尝试次数过多，已锁定一段时间，请稍后再试";
  else if (err) eEl.textContent = "密码不对，请重试";
  var box = document.getElementById("loginBox");
  var inp = box.querySelector("input[name=password]");
  var reduce = false;
  try { reduce = window.matchMedia("(prefers-reduced-motion: reduce)").matches; } catch (e2) {}
  if (err || reduce) { if (inp) inp.focus(); return; }
  document.documentElement.className += " anim";
  var boot = document.getElementById("boot");
  var linesEl = document.getElementById("bootLines");
  var bar = document.getElementById("bootBar");
  var pct = document.getElementById("bootPct");
  var LINES = [
    "INITIALIZING CONFLUX GATEWAY CORE",
    "LOADING CHANNELS ........... [__BOOT_C1__]",
    "SYNCING MODEL REGISTRY ..... [__BOOT_C2__]",
    "DECRYPTING ACCESS KEYS ..... [__BOOT_C3__]",
    "REPLAYING TELEMETRY ........ [__BOOT_C4__]",
    "ESTABLISHING SECURE LINK ... OK"
  ];
  var i = 0, finished = false, timers = [];
  function later(fn, ms) { timers.push(setTimeout(fn, ms)); }
  function finish() {
    if (finished) return; finished = true;
    for (var k = 0; k < timers.length; k++) clearTimeout(timers[k]);
    if (boot) boot.remove();
    var cv = document.getElementById("cv"); if (cv) cv.remove();
    box.classList.add("in");
    if (inp) inp.focus();
  }
  function tick() {
    if (finished) return;
    if (i < LINES.length) {
      var d = document.createElement("div");
      d.className = "term-line";
      d.innerHTML = "<span class='acc'>▸</span> " + LINES[i] + " <span class='ok'>✓</span>";
      linesEl.appendChild(d);
      i++;
      var p = Math.round(i / LINES.length * 100);
      bar.style.width = p + "%"; pct.textContent = p + "%";
      later(tick, 210);
    } else later(converge, 340);
  }
  function converge() {
    if (finished) return;
    boot.classList.add("out");
    startDigits();
    later(function () { box.classList.add("in"); }, 220);
    later(finish, 1560);
  }
  function startDigits() {
    var cv = document.getElementById("cv");
    if (!cv || !cv.getContext) return;
    var ctx = cv.getContext("2d");
    cv.width = window.innerWidth; cv.height = window.innerHeight;
    var r = box.getBoundingClientRect();
    var CH = "0123456789ABCDEF";
    var COLS = ["139,92,255", "34,211,238", "231,234,243"];
    var ps = [];
    for (var n = 0; n < 230; n++) {
      var edge = (Math.random() * 4) | 0, x, y;
      if (edge === 0) { x = Math.random() * cv.width; y = -24; }
      else if (edge === 1) { x = cv.width + 24; y = Math.random() * cv.height; }
      else if (edge === 2) { x = Math.random() * cv.width; y = cv.height + 24; }
      else { x = -24; y = Math.random() * cv.height; }
      var tx, ty;
      if (Math.random() < 0.55) {
        if (Math.random() < 0.5) { tx = r.left + Math.random() * r.width; ty = Math.random() < 0.5 ? r.top : r.bottom; }
        else { tx = Math.random() < 0.5 ? r.left : r.right; ty = r.top + Math.random() * r.height; }
      } else { tx = r.left + Math.random() * r.width; ty = r.top + Math.random() * r.height; }
      ps.push({ x: x, y: y, tx: tx, ty: ty, ch: CH[(Math.random() * 16) | 0], s: 10 + Math.random() * 7, d: Math.random() * 260, c: COLS[(Math.random() * 3) | 0] });
    }
    var t0 = performance.now(), DUR = 1100;
    (function frame(now) {
      if (finished) return;
      var t = now - t0;
      ctx.clearRect(0, 0, cv.width, cv.height);
      for (var k = 0; k < ps.length; k++) {
        var p = ps[k], lt = (t - p.d) / (DUR - p.d);
        if (lt < 0 || lt >= 1) continue;
        var e = 1 - Math.pow(1 - lt, 3);
        ctx.globalAlpha = lt < 0.72 ? 0.95 : 0.95 * (1 - (lt - 0.72) / 0.28);
        ctx.font = "600 " + p.s + "px 'JetBrains Mono', monospace";
        ctx.fillStyle = "rgb(" + p.c + ")";
        ctx.fillText(p.ch, p.x + (p.tx - p.x) * e, p.y + (p.ty - p.y) * e);
      }
      if (t < DUR + 60) requestAnimationFrame(frame);
      else ctx.clearRect(0, 0, cv.width, cv.height);
    })(t0);
  }
  document.addEventListener("click", finish);
  document.addEventListener("keydown", finish);
  later(finish, 6000);
  tick();
})();
</script>
</body>
</html>`;

// ---------- 管理应用页（只有校验过会话才下发） ----------
const APP_HTML = String.raw`<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>AI API 网关 · 管理控制台</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link href="https://fonts.googleapis.com/css2?family=Orbitron:wght@600;800&family=JetBrains+Mono:wght@400;600;700&display=swap" rel="stylesheet">
<script>
var GW_JS_URL = "__ADMIN_BASE__/app.js";
window.__gwTry = 0;
function __gwCheck() {
  if (window.__gwBooted) return;
  window.__gwTry++;
  if (window.__gwTry <= 2) {
    var s = document.createElement("script");
    s.src = GW_JS_URL + "?retry=" + window.__gwTry + "&t=" + new Date().getTime();
    document.head.appendChild(s);
    setTimeout(__gwCheck, 2500);
  } else {
    var w = document.getElementById("loadWarn");
    if (w) w.style.display = "block";
  }
}
setTimeout(__gwCheck, 2500);
</script>
<script src="__ADMIN_BASE__/app.js" defer></script>
<style>
  * { box-sizing: border-box; }
  body { margin: 0; color: #e4e4e7; min-height: 100vh;
    font-family: -apple-system, "Segoe UI", "PingFang SC", "Microsoft YaHei", sans-serif;
    background-color: #05050a;
    background-image: radial-gradient(900px 480px at 12% -10%, rgba(139,92,255,.22), transparent 60%), radial-gradient(800px 460px at 110% 0%, rgba(34,211,238,.12), transparent 55%), linear-gradient(rgba(139,92,255,.05) 1px, transparent 1px), linear-gradient(90deg, rgba(139,92,255,.05) 1px, transparent 1px);
    background-size: auto, auto, 26px 26px, 26px 26px;
    background-attachment: fixed; }
  .wrap { max-width: 1680px; margin: 0 auto; padding: 22px 22px 70px; }
  .topbar { display: flex; align-items: center; gap: 12px; margin-bottom: 6px; flex-wrap: wrap; }
  .logo { width: 44px; height: 44px; border-radius: 11px; flex: none;
    background: linear-gradient(135deg, #8b5cff, #0891b2); display: flex; align-items: center; justify-content: center;
    font-weight: 700; font-size: 17px; color: #fff; box-shadow: 0 8px 22px rgba(34,211,238,.35);
    font-family: "JetBrains Mono", ui-monospace, Menlo, Consolas, monospace; }
  h1 { font-size: 20px; margin: 0; color: #fafafa; letter-spacing: .4px; }
  .tag { font-family: "JetBrains Mono", ui-monospace, Menlo, Consolas, monospace; font-size: 10px; color: #22d3ee;
    border: 1px solid rgba(34,211,238,.4); border-radius: 5px; padding: 2px 6px; margin-left: 8px; vertical-align: 3px; letter-spacing: 1px; }
  .sub { color: #a1a1aa; font-size: 11.5px; margin-top: 3px; font-family: "JetBrains Mono", ui-monospace, Menlo, Consolas, monospace; }
  .topbar .sp { flex: 1; }
  .gwstat { display: flex; align-items: center; gap: 7px; font-family: "JetBrains Mono", ui-monospace, Menlo, Consolas, monospace; font-size: 11.5px; color: #a1a1aa; }
  .led { width: 8px; height: 8px; border-radius: 50%; background: #34ffaa; box-shadow: 0 0 8px #34ffaa; animation: gwPulse 1.8s infinite; flex: none; display: inline-block; }
  .led.am { background: #ffc400; box-shadow: 0 0 8px #ffc400; }
  .led.rd { background: #ff3d71; box-shadow: 0 0 8px #ff3d71; }
  @keyframes gwPulse { 0%, 100% { opacity: 1; } 50% { opacity: .35; } }
  .clock { font-family: "JetBrains Mono", ui-monospace, Menlo, Consolas, monospace; font-size: 13px; color: #e4e4e7;
    border: 1px solid rgba(255,255,255,.25); border-radius: 8px; padding: 5px 10px; background: rgba(13,13,23,.7); }
  .card { background: rgba(15,15,26,.55); backdrop-filter: blur(14px); -webkit-backdrop-filter: blur(14px);
    border: 1px solid rgba(139,92,255,.3); border-radius: 13px; padding: 16px; margin-bottom: 14px;
    box-shadow: 0 12px 32px rgba(0,0,0,.3), 0 0 22px rgba(139,92,255,.15), 0 0 48px rgba(139,92,255,.09);
    animation: gwBreatheB 5.5s ease-in-out infinite;
    transition: transform .35s ease, box-shadow .35s ease; }
  .card:hover { animation: none; transform: scale(1.008); border-color: rgba(167,139,250,.75);
    box-shadow: 0 16px 40px rgba(0,0,0,.38), 0 0 32px rgba(139,92,255,.3), 0 0 60px rgba(139,92,255,.14); }
  @keyframes gwBreatheB { 0%, 100% { border-color: rgba(139,92,255,.4); } 50% { border-color: rgba(167,139,250,.68); } }
  @media (prefers-reduced-motion: reduce) { .card { animation: none; } .card:hover { transform: none; } }
  .card h3 { margin: 0 0 12px; font-size: 16px; font-weight: 600; color: #e4e4e7; }
  .card h4 { margin: 16px 0 8px; font-size: 14px; color: #d4d4d8; }
  .tabs { display: flex; gap: 5px; flex-wrap: wrap; margin: 14px 0; padding: 7px;
    background: rgba(11,11,19,.82); backdrop-filter: blur(16px); -webkit-backdrop-filter: blur(16px);
    border: 1px solid rgba(139,92,255,.35); border-radius: 999px; width: 100%;
    box-shadow: 0 12px 30px rgba(0,0,0,.45), 0 0 14px rgba(139,92,255,.1);
    position: sticky; top: 10px; z-index: 50; }
  .tabs button { border: 1px solid transparent; background: transparent; color: #a1a1aa; padding: 10px 6px; border-radius: 999px; cursor: pointer; font-size: 16px; position: relative; flex: 1; text-align: center;
    font-family: "JetBrains Mono", ui-monospace, Menlo, Consolas, monospace; }
  .tabs button:hover { color: #fff; }
  .tabs button.on { background: linear-gradient(135deg, rgba(139,92,255,.85), rgba(8,145,178,.85)); color: #fff; border-color: rgba(167,139,250,.6); font-weight: 600;
    box-shadow: 0 0 16px rgba(139,92,255,.45); }
  .tabs button.on::after { content: ""; position: absolute; left: 34%; right: 34%; bottom: -2px; height: 2px; border-radius: 2px;
    background: #a78bfa; box-shadow: 0 0 8px #8b5cff, 0 0 14px #8b5cff; }
  table { width: 100%; border-collapse: collapse; font-size: 12.5px; min-width: 540px; }
  .tbl { overflow-x: auto; }
  th, td { text-align: left; padding: 8px 7px; border-bottom: 1px solid rgba(255,255,255,.1); vertical-align: top; }
  th { color: #a1a1aa; font-weight: 600; font-size: 11px; font-family: "JetBrains Mono", ui-monospace, Menlo, Consolas, monospace; letter-spacing: .8px; }
  tbody tr:hover td, tr:hover td { background: rgba(139,92,255,.04); }
  input, select, textarea { font-size: 14px; padding: 8px 10px; border: 1px solid rgba(255,255,255,.25); border-radius: 8px;
    background: rgba(9,9,16,.7); color: #e4e4e7; outline: none; }
  input:focus, select:focus, textarea:focus { border-color: #22d3ee; box-shadow: 0 0 0 3px rgba(34,211,238,.22); }
  #pgInput:focus { box-shadow: 0 0 0 3px rgba(34,211,238,.28), 0 0 18px rgba(34,211,238,.16); }
  input[type=text], input[type=password], input[type=number], select { width: 100%; }
  select option { background: #0b0b15; }
  .row { display: grid; grid-template-columns: repeat(auto-fit, minmax(150px, 1fr)); gap: 10px; margin-bottom: 10px; }
  label { font-size: 12px; color: #a1a1aa; display: block; margin-bottom: 4px; }
  .btn { background: linear-gradient(135deg, #8b5cff, #0891b2); color: #fff; border: none; padding: 8px 17px; border-radius: 8px; cursor: pointer; font-size: 14px; font-weight: 600; }
  .btn:hover { filter: brightness(1.14); }
  .btn.ghost { background: rgba(255,255,255,.04); color: #c4b5fd; border: 1px solid rgba(139,92,255,.5); font-weight: 500; }
  .btn.danger { background: rgba(255,255,255,.03); color: #ff8a8a; border: 1px solid rgba(255,61,113,.45); font-weight: 500; }
  .btn.sm { padding: 4px 10px; font-size: 12px; margin-right: 4px; border-radius: 7px; }
  .chip { display: inline-block; padding: 2px 9px; border-radius: 6px; font-size: 11.5px; white-space: nowrap; border: 1px solid rgba(255,255,255,.25);
    font-family: "JetBrains Mono", ui-monospace, Menlo, Consolas, monospace; }
  .chip::before { content: ""; display: inline-block; width: 6px; height: 6px; border-radius: 50%; background: currentColor; margin-right: 5px; vertical-align: 1px; box-shadow: 0 0 6px currentColor; }
  .chip.healthy { background: rgba(52,255,170,.1); color: #34ffaa; border-color: rgba(52,255,170,.4); }
  .chip.cooldown { background: rgba(255,196,0,.09); color: #ffc400; border-color: rgba(255,196,0,.42); }
  .chip.exhausted { background: rgba(249,115,22,.11); color: #fb923c; border-color: rgba(249,115,22,.42); }
  .chip.invalid { background: rgba(255,61,113,.1); color: #ff3d71; border-color: rgba(255,61,113,.42); }
  .chip.disabled { background: rgba(255,255,255,.1); color: #71717a; border-color: rgba(255,255,255,.35); }
  .chip.mcd { background: rgba(255,196,0,.08); color: #ffc400; border-color: rgba(255,196,0,.4); font-size: 10.5px; }
  .muted { color: #a1a1aa; font-size: 12px; }
  .hint { color: #a1a1aa; font-size: 12px; }
  .err { color: #ff8a8a; font-size: 12px; }
  pre { background: rgba(4,4,10,.85); border: 1px solid rgba(255,255,255,.14); color: #a5f3fc; padding: 12px; border-radius: 10px; overflow-x: auto; font-size: 12px;
    font-family: "JetBrains Mono", ui-monospace, Menlo, Consolas, monospace; }
  .tiles { display: grid; grid-template-columns: repeat(auto-fit, minmax(118px, 1fr)); gap: 10px; }
  .tile { background: rgba(15,15,26,.65); border: 1px solid rgba(255,255,255,.14); border-radius: 11px; padding: 12px 13px; }
  .tile b { font-size: 23px; display: block; line-height: 1.15; color: #fff; font-family: "JetBrains Mono", ui-monospace, Menlo, Consolas, monospace; font-weight: 700; }
  .tile span { color: #a1a1aa; font-size: 11px; font-family: "JetBrains Mono", ui-monospace, Menlo, Consolas, monospace; letter-spacing: .6px; }
  .chart-grid { display: grid; grid-template-columns: 1.65fr 1fr; gap: 10px; margin-top: 12px; }
  @media (max-width: 640px) { .chart-grid { grid-template-columns: 1fr; } }
  .panel { background: rgba(15,15,26,.65); border: 1px solid rgba(255,255,255,.14); border-radius: 11px; padding: 12px; margin-top: 12px; }
  .chart-grid .panel { margin-top: 0; }
  .ph { font-family: "JetBrains Mono", ui-monospace, Menlo, Consolas, monospace; font-size: 16px; font-weight: 600; letter-spacing: .5px; color: #e4e4e7; margin-bottom: 9px; }
  #ovTrend { width: 100%; height: 148px; display: block; }
  .donut-wrap { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; }
  .dleg { font-family: "JetBrains Mono", ui-monospace, Menlo, Consolas, monospace; font-size: 11px; color: #a1a1aa; line-height: 2; }
  .dleg b { color: #e4e4e7; }
  .dot { display: inline-block; width: 7px; height: 7px; border-radius: 2px; margin-right: 6px; }
  .brow { display: flex; align-items: center; gap: 9px; margin: 7px 0; font-family: "JetBrains Mono", ui-monospace, Menlo, Consolas, monospace; font-size: 11.5px; }
  .brow .bl { width: 170px; color: #a1a1aa; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; flex: none; }
  .brow .tr { flex: 1; height: 9px; background: rgba(255,255,255,.12); border-radius: 5px; overflow: hidden; }
  .brow .fl { height: 100%; border-radius: 5px; background: linear-gradient(90deg, #0891b2, #22d3ee); }
  .brow .fl.p { background: linear-gradient(90deg, #8b5cff, #a78bfa); }
  .brow .bv { width: 58px; text-align: right; color: #e4e4e7; flex: none; }
  .hide { display: none; }
  .modal-overlay { position: fixed; inset: 0; background: rgba(4,4,10,.68); backdrop-filter: blur(3px); z-index: 60;
    display: flex; padding: 14px; overflow-y: auto; }
  .modal-overlay.hide { display: none; }
  .modal { width: 100%; max-width: 620px; margin: auto; background: #0b0b15; border: 1px solid rgba(255,255,255,.28); border-radius: 14px;
    box-shadow: 0 24px 60px rgba(0,0,0,.55); animation: gwModalIn .16s ease-out; }
  .modal.wide { max-width: 760px; }
  @keyframes gwModalIn { from { opacity: 0; transform: translateY(8px) scale(.99); } to { opacity: 1; transform: none; } }
  .modal-head { display: flex; align-items: center; justify-content: space-between; padding: 14px 16px 0; }
  .modal-head span { font-size: 15.5px; font-weight: 600; color: #fafafa; }
  .modal-x { background: transparent; border: none; color: #a1a1aa; font-size: 20px; cursor: pointer; line-height: 1; padding: 2px 6px; }
  .modal-x:hover { color: #fff; }
  .modal-body { padding: 14px 16px 4px; }
  .modal-foot { display: flex; justify-content: flex-end; gap: 8px; padding: 12px 16px 16px; }
  .warnline { color: #ffc400; font-size: 12px; margin-top: 5px; min-height: 15px; }
  .endpoint-bar { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; margin-top: 12px;
    background: linear-gradient(90deg, rgba(139,92,255,.16), rgba(34,211,238,.10));
    border: 1px solid rgba(34,211,238,.42); border-radius: 11px; padding: 9px 13px; }
  .endpoint-bar .ep-label { font-weight: 700; color: #fafafa; font-size: 13px; }
  .endpoint-bar code { font-family: "JetBrains Mono", ui-monospace, Menlo, Consolas, monospace; color: #22d3ee;
    font-size: 13.5px; background: rgba(9,9,16,.65); padding: 3px 8px; border-radius: 6px; }
  .endpoint-bar .ep-note { color: #a1a1aa; font-size: 12px; }
  .branch-row { display: grid; grid-template-columns: 1.2fr 2fr 0.6fr auto; gap: 8px; margin-bottom: 8px; }
  @media (max-width: 640px) { .branch-row { grid-template-columns: 1fr 1fr; } }
  /* —— 总览组件 —— */
  .ov-kpis { display: grid; grid-template-columns: repeat(auto-fit, minmax(218px, 1fr)); gap: 12px; margin-bottom: 14px; }
  .kpi { background: rgba(15,15,26,.55); backdrop-filter: blur(14px); -webkit-backdrop-filter: blur(14px);
    border: 1px solid rgba(139,92,255,.3); border-radius: 13px; padding: 14px 15px 0;
    box-shadow: 0 12px 32px rgba(0,0,0,.3), 0 0 22px rgba(139,92,255,.15), 0 0 48px rgba(139,92,255,.09); position: relative;
    display: flex; flex-direction: column; overflow: hidden;
    animation: gwBreatheB 5.5s ease-in-out infinite; transition: transform .35s ease, box-shadow .35s ease; }
  .kpi:hover { animation: none; transform: scale(1.02); border-color: rgba(167,139,250,.75);
    box-shadow: 0 16px 40px rgba(0,0,0,.38), 0 0 32px rgba(139,92,255,.3), 0 0 60px rgba(139,92,255,.14); }
  @media (prefers-reduced-motion: reduce) { .kpi { animation: none; } .kpi:hover { transform: none; } }
  .kpi .kl { display: flex; align-items: center; color: #e4e4e7; font-size: 16px; font-weight: 600; font-family: "JetBrains Mono", ui-monospace, Menlo, Consolas, monospace; letter-spacing: .5px; }
  .kpi .kn { font-size: 31px; font-weight: 700; color: #fff; line-height: 1.2; margin: 2px 0 4px;
    font-family: "JetBrains Mono", ui-monospace, Menlo, Consolas, monospace;
    text-shadow: 0 0 14px rgba(34,211,238,.55), 0 0 36px rgba(139,92,255,.35); }
  .kpi .kn small { font-size: 14px; color: #a1a1aa; text-shadow: none; }
  .kpi .kc { height: 58px; margin-top: auto; }
  .kpi .kc svg { display: block; }
  .kpi .knote { position: absolute; top: 18px; right: 15px; max-width: 58%; text-align: right; color: #a1a1aa; font-size: 11px; line-height: 1.55;
    font-family: "JetBrains Mono", ui-monospace, Menlo, Consolas, monospace; }
  .kpi .knote span { display: block; white-space: nowrap; }
  .kpi .kd { color: #a1a1aa; font-size: 11px; margin-top: 6px; font-family: "JetBrains Mono", ui-monospace, Menlo, Consolas, monospace; }
  .ov-grid { display: grid; grid-template-columns: 2.3fr 1fr; gap: 12px; margin-bottom: 14px; align-items: start; }
  .ov-main { display: flex; flex-direction: column; gap: 12px; min-width: 0; }
  .ov-main .ov-card { margin-bottom: 0; }
  .ov-rail { display: flex; flex-direction: column; gap: 12px; }
  .ov-rail .ov-card { height: auto; margin-bottom: 0; }
  @media (max-width: 1150px) { .ov-grid { grid-template-columns: 1fr; } }
  .kpi .kic { display: inline-flex; align-items: center; justify-content: center; flex-shrink: 0; width: 22px; height: 22px; border-radius: 6px; margin-right: 7px;
    background: rgba(139,92,255,.13); border: 1px solid rgba(167,139,250,.4); color: #a78bfa; font-size: 14px;
    box-shadow: 0 0 9px rgba(139,92,255,.35); }
  .kpi .ks { color: #a1a1aa; font-size: 11.5px; margin-top: 1px; font-family: "JetBrains Mono", ui-monospace, Menlo, Consolas, monospace; }
  .kpi .ks b { color: #34ffaa; font-weight: 600; }
  .prow { display: flex; align-items: center; gap: 8px; padding: 7px 0; border-bottom: 1px solid rgba(255,255,255,.08); font-size: 12.5px; }
  .prow:last-child { border-bottom: none; }
  .prow .pn { font-weight: 600; color: #fafafa; }
  .prow .pc { color: #a1a1aa; flex: 1; font-size: 11.5px; font-family: "JetBrains Mono", ui-monospace, Menlo, Consolas, monospace; }
  .prow .pst { font-weight: 600; font-size: 12px; }
  .prow .pst.healthy { color: #34ffaa; } .prow .pst.cooldown { color: #ffc400; } .prow .pst.exhausted { color: #fb923c; } .prow .pst.invalid { color: #ff3d71; } .prow .pst.disabled { color: #71717a; }
  .chart-flex { display: flex; flex-direction: column; }
  .chart-flex .ov-chart { display: flex; }
  .chart-flex #ovMainBox { flex: 1; height: 290px; }
  .chart-flex #ovMainBox svg { height: 100%; }
  .ck-box { border: 1px solid rgba(139,92,255,.25); border-radius: 10px; padding: 10px 12px 4px; background: rgba(12,12,22,.45); }
  .exp-custom { width: 100%; margin-top: 8px; }
  /* ---------- 告警铃铛 / 日志抽屉 / Playground / 拆分榜 ---------- */
  .bellwrap { position: relative; }
  .bellbadge { position: absolute; top: -5px; right: -5px; min-width: 16px; height: 16px; padding: 0 4px; border-radius: 999px; background: #ff3d71; color: #fff; font-size: 10px; line-height: 16px; text-align: center; font-weight: 700; box-shadow: 0 0 9px rgba(255,61,113,.85); pointer-events: none; }
  .alertpop { position: absolute; right: 0; top: calc(100% + 10px); width: 330px; max-width: 86vw; z-index: 95; padding: 13px 15px; margin: 0; }
  .alertpop .aitem { display: flex; gap: 8px; padding: 7px 0; border-bottom: 1px dashed rgba(255,255,255,.15); font-size: 12.5px; color: #d4d4d8; line-height: 1.5; }
  .alertpop .aitem:last-child { border-bottom: none; padding-bottom: 1px; }
  .drawer-mask { position: fixed; inset: 0; background: rgba(4,4,10,.55); z-index: 200; opacity: 0; pointer-events: none; transition: opacity .22s; }
  .drawer-mask.open { opacity: 1; pointer-events: auto; }
  .drawer { position: fixed; top: 0; right: 0; bottom: 0; width: min(490px, 94vw); z-index: 201; transform: translateX(106%); transition: transform .27s cubic-bezier(.2,.9,.25,1); display: flex; flex-direction: column; background: linear-gradient(180deg, #12121f, #0a0a13); border-left: 1px solid rgba(139,92,255,.35); box-shadow: -24px 0 60px rgba(0,0,0,.5); }
  .drawer.open { transform: none; }
  .dr-head { display: flex; align-items: center; gap: 10px; padding: 16px 18px 8px; }
  .dr-tabs { display: flex; align-items: center; gap: 8px; padding: 2px 18px 10px; border-bottom: 1px solid rgba(255,255,255,.13); }
  .dr-body { flex: 1; overflow-y: auto; padding: 14px 18px 22px; }
  .kv { display: grid; grid-template-columns: 84px 1fr; gap: 8px 12px; font-size: 13px; margin: 0; }
  .kv dt { color: #a1a1aa; }
  .kv dd { margin: 0; color: #e4e4e7; word-break: break-word; }
  .codeblk { background: rgba(6,6,12,.78); border: 1px solid rgba(139,92,255,.22); border-radius: 10px; padding: 12px 13px; font-family: "JetBrains Mono", ui-monospace, Menlo, Consolas, monospace; font-size: 12px; line-height: 1.65; color: #c9e4ff; white-space: pre; overflow-x: auto; margin: 0; }
  .logrow { cursor: pointer; }
  .logrow:hover td { background: rgba(139,92,255,.08); }
  .log-tbl { min-width: 880px; }
  .log-tbl th, .log-tbl td { white-space: nowrap; }
  .log-tbl td.note { white-space: normal; min-width: 170px; width: 100%; word-break: break-word; }
  .pg-chat { display: flex; flex-direction: column; gap: 10px; min-height: 400px; max-height: min(72vh, 840px); overflow-y: auto; padding: 8px 2px; margin-top: 10px; }
  .pg-msg { max-width: 88%; padding: 9px 13px; border-radius: 14px; font-size: 13.5px; line-height: 1.65; white-space: pre-wrap; word-break: break-word; }
  .pg-msg.u { align-self: flex-end; background: linear-gradient(135deg, rgba(139,92,255,.35), rgba(34,211,238,.22)); border: 1px solid rgba(129,140,248,.4); color: #eef4ff; }
  .pg-msg.a { align-self: flex-start; background: rgba(14,14,24,.85); border: 1px solid rgba(139,92,255,.25); color: #e4e4e7; }
  .pg-msg.a.err { border-color: rgba(255,61,113,.5); color: #fecaca; }
  .pg-cur::after { content: "▍"; color: #22d3ee; animation: pgblink 1s steps(1) infinite; }
  @keyframes pgblink { 50% { opacity: 0; } }
  .ov-grid2 { display: grid; grid-template-columns: 1fr 1fr; gap: 14px; margin-top: 14px; }
  @media (max-width: 900px) { .ov-grid2 { grid-template-columns: 1fr; } }
  .bd-row { margin: 10px 0; }
  .bd-name { display: flex; justify-content: space-between; gap: 10px; font-size: 12.5px; color: #d4d4d8; margin-bottom: 4px; }
  .bd-name .bn { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .bd-track { height: 8px; border-radius: 99px; background: rgba(255,255,255,.14); overflow: hidden; }
  .bd-fill { height: 100%; border-radius: 99px; background: linear-gradient(90deg, #8b5cff, #22d3ee); box-shadow: 0 0 8px rgba(34,211,238,.45); }
  #pgInput { width: 100%; resize: vertical; }
  .pg-title { font-size: 21px; font-weight: 700; color: #fafafa; letter-spacing: .2px; }
  .pg-head { display: flex; align-items: flex-end; gap: 10px; margin: 2px 0 12px; flex-wrap: wrap; }
  .pg-grid { display: grid; grid-template-columns: minmax(0, 1fr) 330px; gap: 14px; align-items: start; }
  @media (max-width: 980px) { .pg-grid { grid-template-columns: 1fr; } }
  .pg-chathead { display: flex; align-items: center; gap: 8px; padding-bottom: 10px; border-bottom: 1px solid rgba(255,255,255,.13); }
  .pg-empty { text-align: center; padding: 36px 8px 30px; }
  .pg-eic { width: 58px; height: 58px; margin: 0 auto 14px; border-radius: 16px; display: flex; align-items: center; justify-content: center; font-size: 26px; color: #22d3ee; background: linear-gradient(135deg, rgba(139,92,255,.3), rgba(34,211,238,.18)); border: 1px solid rgba(139,92,255,.4); box-shadow: 0 0 22px rgba(139,92,255,.25); }
  .pg-et { font-size: 16.5px; font-weight: 700; color: #fafafa; }
  .pg-chips { display: flex; flex-wrap: wrap; gap: 8px; justify-content: center; }
  .pg-chip { border: 1px solid rgba(139,92,255,.32); background: rgba(14,14,24,.7); color: #d4d4d8; border-radius: 999px; padding: 7px 13px; font-size: 12.5px; cursor: pointer; font-family: inherit; }
  .pg-chip:hover { border-color: rgba(34,211,238,.65); color: #fff; box-shadow: 0 0 12px rgba(34,211,238,.25); }
  .pg-metaline { border-top: 1px solid rgba(255,255,255,.13); padding-top: 9px; margin-top: 8px; font-size: 12px; color: #a1a1aa; font-family: "JetBrains Mono", ui-monospace, Menlo, Consolas, monospace; min-height: 16px; }
  .pg-inputrow { display: flex; gap: 9px; align-items: flex-end; margin-top: 10px; }
  .pg-inputrow textarea { flex: 1; }
  .pg-inputrow .btn { padding: 10px 22px; }
  #tab-playground textarea { width: 100%; }
  .pg-prow { margin-top: 13px; }
  .pg-prow label, .pg-swrow { display: flex; justify-content: space-between; align-items: center; font-size: 12.5px; color: #a1a1aa; margin-bottom: 5px; }
  .pg-val { color: #22d3ee; font-family: "JetBrains Mono", ui-monospace, Menlo, Consolas, monospace; font-size: 12.5px; }
  .pg-range { width: 100%; accent-color: #22d3ee; background: transparent; border: none; padding: 0; height: 22px; cursor: pointer; }
  .pg-swrow { margin-top: 15px; }
  .pg-switch { appearance: none; -webkit-appearance: none; width: 42px; height: 23px; border-radius: 999px; background: rgba(255,255,255,.3); position: relative; cursor: pointer; outline: none; transition: background .2s; flex: none; padding: 0; border: 1px solid rgba(255,255,255,.35); }
  .pg-switch::after { content: ""; position: absolute; top: 2px; left: 2px; width: 17px; height: 17px; border-radius: 50%; background: #e4e4e7; transition: left .2s; }
  .pg-switch:checked { background: linear-gradient(135deg, #8b5cff, #0891b2); border-color: rgba(34,211,238,.5); }
  .pg-switch:checked::after { left: 21px; }
  .pg-row { display: flex; gap: 9px; align-items: flex-start; }
  .pg-row.u { flex-direction: row-reverse; }
  .pg-av { width: 30px; height: 30px; flex: none; display: flex; align-items: center; justify-content: center; font-size: 14px; margin-top: 2px; }
  .pg-row.a .pg-av { border-radius: 10px; color: #22d3ee; background: linear-gradient(135deg, rgba(139,92,255,.35), rgba(34,211,238,.2)); border: 1px solid rgba(139,92,255,.4); }
  .pg-row.u .pg-av { border-radius: 50%; color: #fff; font-size: 12.5px; background: linear-gradient(135deg, #f59e0b, #f43f5e); }
  .pg-col { display: flex; flex-direction: column; max-width: 88%; min-width: 0; }
  .pg-row.u .pg-col { align-items: flex-end; }
  .pg-row .pg-msg { max-width: 100%; }
  .pg-acts { display: flex; gap: 2px; margin-top: 4px; }
  .pg-row.a .pg-acts { align-self: flex-end; }
  .pg-acts button { width: 26px; height: 26px; display: inline-flex; align-items: center; justify-content: center; background: transparent; border: none; border-radius: 8px; color: #a1a1aa; cursor: pointer; opacity: .55; padding: 0; }
  .pg-acts button:hover { opacity: 1; color: #fff; background: rgba(139,92,255,.14); }
  .pg-msg.rich { white-space: normal; }
  .pg-ic { background: rgba(139,92,255,.14); border: 1px solid rgba(139,92,255,.25); border-radius: 5px; padding: 0 5px; font-family: "JetBrains Mono", ui-monospace, Menlo, Consolas, monospace; font-size: 12.5px; color: #a5f3fc; }
  .pg-code { background: rgba(4,4,10,.85); border: 1px solid rgba(139,92,255,.25); border-radius: 10px; margin: 8px 0; overflow: hidden; text-align: left; }
  .pg-code-h { display: flex; justify-content: space-between; align-items: center; padding: 5px 10px; background: rgba(139,92,255,.1); font-size: 11px; color: #a1a1aa; font-family: "JetBrains Mono", ui-monospace, Menlo, Consolas, monospace; }
  .pg-code-copy { background: transparent; border: none; color: #a1a1aa; font-size: 11px; cursor: pointer; font-family: inherit; }
  .pg-code-copy:hover { color: #fff; }
  .pg-code pre { margin: 0; padding: 10px 12px; overflow-x: auto; font-family: "JetBrains Mono", ui-monospace, Menlo, Consolas, monospace; font-size: 12.5px; line-height: 1.6; color: #e4e4e7; white-space: pre; }
  .gw-head { display: flex; justify-content: space-between; align-items: flex-start; gap: 12px; flex-wrap: wrap; margin-bottom: 14px; }
  .gw-stats { display: grid; grid-template-columns: repeat(auto-fit, minmax(170px, 1fr)); gap: 12px; margin-bottom: 14px; }
  .gw-stat { display: flex; align-items: center; gap: 12px; padding: 15px 16px; border-radius: 16px; background: rgba(15,15,26,.55); border: 1px solid rgba(139,92,255,.16); }
  .gw-stat .ic { width: 38px; height: 38px; border-radius: 11px; display: flex; align-items: center; justify-content: center; font-size: 17px; flex: none; }
  .gw-stat .lb { font-size: 12px; color: #a1a1aa; }
  .gw-stat .vl { font-size: 19px; font-weight: 700; color: #eef4ff; line-height: 1.25; }
  .gw-key { font-family: "JetBrains Mono", ui-monospace, Menlo, Consolas, monospace; font-size: 12px; background: rgba(139,92,255,.12); border: 1px solid rgba(139,92,255,.2); padding: 2.5px 8px; border-radius: 7px; white-space: nowrap; }
  .gw-bar { height: 5px; border-radius: 3px; background: rgba(255,255,255,.18); margin-top: 5px; min-width: 110px; overflow: hidden; }
  .gw-bar i { display: block; height: 100%; border-radius: 3px; background: linear-gradient(90deg, #8b5cff, #22d3ee); }
  .gw-bar i.hot { background: linear-gradient(90deg, #f59e0b, #f43f5e); }
  .gw-switch { position: relative; width: 36px; height: 20px; -webkit-appearance: none; appearance: none; background: rgba(255,255,255,.3); border: none; border-radius: 999px; cursor: pointer; outline: none; transition: background .18s; vertical-align: middle; flex: none; padding: 0; }
  .gw-switch:checked { background: linear-gradient(90deg, #8b5cff, #a78bfa); }
  .gw-switch::after { content: ""; position: absolute; top: 2px; left: 2px; width: 16px; height: 16px; border-radius: 50%; background: #fff; transition: left .18s; }
  .gw-switch:checked::after { left: 18px; }
  .log-filters { background: rgba(15,15,26,.5); border: 1px solid rgba(139,92,255,.18); border-radius: 12px; padding: 12px; margin: 10px 0 12px; display: flex; flex-direction: column; gap: 10px; }
  .log-frow { display: flex; gap: 10px; flex-wrap: wrap; }
  .log-frow select { flex: 1 1 150px; }
  .ch-grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(330px, 1fr)); gap: 14px; margin-bottom: 14px; }
  .ch-card { background: rgba(15,15,26,.55); border: 1px solid rgba(139,92,255,.16); border-radius: 16px; padding: 16px; display: flex; flex-direction: column; gap: 11px; }
  .ch-top { display: flex; align-items: center; gap: 11px; }
  .ch-av { width: 40px; height: 40px; border-radius: 12px; background: linear-gradient(135deg, rgba(139,92,255,.5), rgba(34,211,238,.3)); display: flex; align-items: center; justify-content: center; font-weight: 700; font-size: 17px; color: #fff; flex: none; }
  .ch-rows { display: flex; flex-direction: column; gap: 6px; font-size: 13px; }
  .ch-rows > div { display: flex; justify-content: space-between; gap: 12px; }
  .ch-rows > div > span:first-child { color: #a1a1aa; flex: none; }
  .ch-v { text-align: right; word-break: break-all; }
  .mono { font-family: "JetBrains Mono", ui-monospace, Menlo, Consolas, monospace; font-size: 12px; }
  .ch-models { display: flex; flex-wrap: wrap; gap: 6px; }
  .ch-chip { font-size: 11.5px; background: rgba(255,255,255,.14); border: 1px solid rgba(255,255,255,.18); padding: 2.5px 9px; border-radius: 7px; font-family: "JetBrains Mono", ui-monospace, Menlo, Consolas, monospace; }
  .ch-btns { display: flex; gap: 8px; margin-top: auto; }
  .ch-btns .btn { flex: 1; }
  #gwModal textarea { width: 100%; background: rgba(8,8,16,.55); border: 1px solid rgba(139,92,255,.25); border-radius: 10px; color: #e6eefc; padding: 8px 11px; font-family: inherit; font-size: 13.5px; box-sizing: border-box; }





  .ov-card { margin-bottom: 0; height: 100%; }
  .ov-head { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; margin-bottom: 10px; }
  .ov-head .ph { margin: 0; }
  .ov-head .sp { flex: 1; }
  .seg { display: inline-flex; gap: 2px; background: rgba(9,9,16,.6); border: 1px solid rgba(255,255,255,.2); border-radius: 999px; padding: 2px; }
  .seg button { border: none; background: transparent; color: #a1a1aa; font-size: 11.5px; padding: 3px 11px; border-radius: 999px; cursor: pointer;
    font-family: "JetBrains Mono", ui-monospace, Menlo, Consolas, monospace; }
  .seg button.on { background: linear-gradient(135deg, rgba(139,92,255,.85), rgba(8,145,178,.85)); color: #fff; box-shadow: 0 0 10px rgba(139,92,255,.4); }
  .ov-chart { position: relative; }
  .ov-tip { position: absolute; pointer-events: none; background: rgba(5,10,20,.94); border: 1px solid rgba(167,139,250,.5); border-radius: 8px;
    padding: 6px 9px; font-size: 11.5px; color: #e4e4e7; display: none; z-index: 5; white-space: nowrap;
    font-family: "JetBrains Mono", ui-monospace, Menlo, Consolas, monospace; box-shadow: 0 8px 22px rgba(0,0,0,.5); }
  .crow { margin: 10px 0; }
  .crow .cl { display: flex; justify-content: space-between; font-size: 12px; color: #a1a1aa; margin-bottom: 4px;
    font-family: "JetBrains Mono", ui-monospace, Menlo, Consolas, monospace; }
  .crow .cl b { color: #fafafa; }
  .cbar { height: 9px; background: rgba(255,255,255,.13); border-radius: 5px; overflow: hidden; position: relative; }
  .cfill { height: 100%; border-radius: 5px; background: linear-gradient(90deg, #0891b2, #22d3ee); position: relative;
    box-shadow: 0 0 10px rgba(34,211,238,.45); transition: width 1s cubic-bezier(.2,.8,.25,1); }
  .cfill::after { content: ""; position: absolute; inset: 0; border-radius: 5px;
    background: linear-gradient(110deg, transparent 20%, rgba(255,255,255,.45) 50%, transparent 80%);
    background-size: 220% 100%; animation: gwShine 2.6s linear infinite; }
  .cfill.over { background: linear-gradient(90deg, #e11d48, #ff3d71); box-shadow: 0 0 10px rgba(255,61,113,.5); }
  @keyframes gwShine { from { background-position: 180% 0; } to { background-position: -80% 0; } }
  @media (prefers-reduced-motion: reduce) { .cfill::after { animation: none; } }
  .kdots { display: flex; flex-wrap: wrap; gap: 5px; margin: 8px 0; }
  .kdot { width: 12px; height: 12px; border-radius: 3.5px; background: #34ffaa; box-shadow: 0 0 7px rgba(52,255,170,.55); }
  .kdot.cooldown { background: #ffc400; box-shadow: 0 0 7px rgba(255,196,0,.55); }
  .kdot.exhausted { background: #fb923c; box-shadow: 0 0 7px rgba(251,146,60,.55); }
  .kdot.invalid { background: #ff3d71; box-shadow: 0 0 7px rgba(255,61,113,.55); }
  .kdot.disabled { background: #475569; box-shadow: none; }
  .ov-logs table { min-width: 0; font-size: 12px; }
  .gauge-num { font-family: "JetBrains Mono", ui-monospace, Menlo, Consolas, monospace; }
  .gdet { margin-top: 8px; }
  .grow { display: flex; align-items: center; gap: 9px; padding: 4px 2px; font-size: 13px; color: #a1a1aa;
    font-family: "JetBrains Mono", ui-monospace, Menlo, Consolas, monospace; border-bottom: 1px solid rgba(255,255,255,.07); }
  .grow:last-child { border-bottom: none; }
  .grow .dot { width: 9px; height: 9px; border-radius: 3px; box-shadow: 0 0 7px currentColor; }
  .grow .gl { flex: 1; }
  .grow .gv { color: #e4e4e7; }
  .grow .gp { font-weight: 700; color: #fafafa; min-width: 56px; text-align: right; }
  ::-webkit-scrollbar { height: 8px; width: 10px; } ::-webkit-scrollbar-thumb { background: rgba(255,255,255,.2); border-radius: 8px; }


  /* ================= 视觉层（电光紫 / 方格光迹 / tile 卡） ================= */
  :root { --acc: 139 92 255; --acc2: 34 211 238; }
  html { color-scheme: dark; }
  ::selection { background: rgba(139,92,255,.45); color: #fff; }
  body { background-color: #05050a; background-image: none; color: #e4e4e7; }
  .nx-grid { position: fixed; inset: 0; z-index: 0; pointer-events: none;
    background-image: linear-gradient(rgba(255,255,255,.032) 1px, transparent 1px), linear-gradient(90deg, rgba(255,255,255,.032) 1px, transparent 1px);
    background-size: 44px 44px; }
  .nx-glow { position: fixed; inset: 0; z-index: 0; pointer-events: none;
    background: radial-gradient(760px 480px at 0% 0%, rgba(139,92,255,.15), transparent 60%), radial-gradient(720px 500px at 100% 100%, rgba(34,211,238,.10), transparent 60%); }
  #nxBg { position: fixed; inset: 0; z-index: 0; pointer-events: none; }
  .nx-scan { position: fixed; left: 0; right: 0; top: -18%; height: 130px; z-index: 1; pointer-events: none;
    background: linear-gradient(180deg, transparent, rgba(139,92,255,.055), transparent); animation: nxScanMove 8s linear infinite; }
  @keyframes nxScanMove { from { top: -18%; } to { top: 108%; } }
  @media (prefers-reduced-motion: reduce) { .nx-scan { animation: none; display: none; } }

  /* —— 外壳：左侧栏 + 主区 —— */
  /* 外壳为全高 flex 布局——侧栏贴左占满窗口高度、随窗口缩放，主区独立滚动 */
  .wrap { position: relative; z-index: 2; display: flex; align-items: stretch; height: 100vh; height: 100dvh;
    max-width: none; margin: 0; padding: 0; }
  /* 侧栏自带一层不透明面板底，菜单不直接浮在动画背景上，鼠标划过不眼花 */
  .nx-side { flex: none; width: 256px; height: 100vh; height: 100dvh; display: flex; flex-direction: column; gap: 15px;
    background: linear-gradient(180deg, rgba(12,12,22,.94), rgba(7,7,13,.96));
    border-right: 1px solid rgba(255,255,255,.07); padding: 18px 14px 14px;
    backdrop-filter: blur(16px); -webkit-backdrop-filter: blur(16px);
    box-shadow: inset 0 1px 0 rgba(255,255,255,.05); }
  .nx-brand { display: flex; gap: 12px; align-items: flex-start; padding: 2px 4px 14px; border-bottom: 1px solid rgba(255,255,255,.06); }
  .nx-brand h1 { font-size: 19px; }
  .logo { background: linear-gradient(135deg, #8b5cff, #0891b2); border-radius: 10px;
    font-family: Orbitron, "JetBrains Mono", monospace; box-shadow: 0 8px 24px rgba(139,92,255,.45), 0 0 18px rgba(139,92,255,.3); }
  .tag { color: #a78bfa; border-color: rgba(139,92,255,.5); }
  .nx-navgroup { font-family: "JetBrains Mono", ui-monospace, monospace; font-size: 10px; letter-spacing: .32em; color: #52525b; padding: 13px 5px 3px; }
  .nx-navgroup:first-child { padding-top: 1px; }
  .nx-main { flex: 1; min-width: 0; height: 100vh; height: 100dvh; overflow-y: auto; padding: 20px 22px 64px; }
  .nx-main .endpoint-bar { margin-top: 0; margin-bottom: 16px; }
  .nx-foot { margin-top: auto; display: flex; flex-direction: column; gap: 9px; padding: 13px 12px;
    border: 1px solid rgba(255,255,255,.06); border-radius: 12px; background: rgba(255,255,255,.03); }
  .nx-frow { display: flex; align-items: center; gap: 8px; }
  .nx-frow .sp { flex: 1; }
  .nx-frow .btn { white-space: nowrap; }
  .nx-foot .clock { padding: 5px 8px; font-size: 12.5px; }
  .nx-foot .alertpop { top: auto; bottom: calc(100% + 10px); left: 0; right: auto; }

  /* —— 侧栏导航（原 .tabs 结构不变） —— */
  .tabs { flex-direction: column; flex-wrap: nowrap; align-items: stretch; gap: 4px; margin: 0; padding: 0;
    background: transparent; border: none; border-radius: 0; box-shadow: none; position: static; width: auto; backdrop-filter: none;
    flex: 1 1 auto; min-height: 0; overflow-y: auto; }
  .tabs::-webkit-scrollbar { width: 5px; }
  .tabs::-webkit-scrollbar-thumb { background: rgba(139,92,255,.25); }
  .tabs button { flex: none; display: flex; align-items: center; gap: 11px; text-align: left; padding: 10px 13px; border-radius: 9px; font-size: 14.5px; color: #a1a1aa; border: 1px solid transparent; }
  .tabs button svg { width: 17px; height: 17px; flex: none; opacity: .8; }
  .tabs button:hover { color: #e4e4e7; background: rgba(255,255,255,.05); }
  .tabs button.on svg { color: #a78bfa; opacity: 1; filter: drop-shadow(0 0 6px rgba(139,92,255,.75)); }
  .tabs button.on { background: linear-gradient(90deg, rgba(139,92,255,.24), rgba(139,92,255,.05)); color: #fff;
    border-color: rgba(139,92,255,.38); box-shadow: inset 0 0 18px rgba(139,92,255,.12); font-weight: 600; }
  .tabs button.on::after { left: 0; right: auto; top: 22%; bottom: 22%; width: 3px; height: auto;
    background: #8b5cff; box-shadow: 0 0 9px #8b5cff, 0 0 15px #8b5cff; }

  /* —— tile 卡：聚光 + 边框光束 + 外角标 —— */
  .card, .kpi, .ch-card { position: relative; animation: none; border-radius: 12px;
    border: 1px solid rgba(255,255,255,.09);
    background: radial-gradient(380px at var(--mx, 50%) var(--my, 50%), rgba(139,92,255,.11), transparent 45%),
      linear-gradient(165deg, rgba(20,20,34,.78), rgba(9,9,16,.86));
    backdrop-filter: blur(10px); -webkit-backdrop-filter: blur(10px);
    box-shadow: 0 14px 34px rgba(0,0,0,.42);
    transition: border-color .25s ease, box-shadow .25s ease; }
  .card:hover, .kpi:hover, .ch-card:hover { animation: none; transform: none; border-color: rgba(139,92,255,.45);
    box-shadow: 0 16px 40px rgba(0,0,0,.5), 0 0 26px rgba(139,92,255,.14); }
  .card::before, .kpi::before, .ch-card::before { content: ""; position: absolute; inset: 0; border-radius: inherit; padding: 1px;
    background: radial-gradient(240px circle at var(--mx, 50%) var(--my, 50%), rgba(139,92,255,.95), rgba(34,211,238,.35) 48%, transparent 72%);
    -webkit-mask: linear-gradient(#000 0 0) content-box, linear-gradient(#000 0 0); -webkit-mask-composite: xor;
    mask: linear-gradient(#000 0 0) content-box, linear-gradient(#000 0 0); mask-composite: exclude;
    opacity: 0; transition: opacity .3s; pointer-events: none; z-index: 1; }
  .card:hover::before, .kpi:hover::before, .ch-card:hover::before { opacity: 1; }
  .card::after, .kpi::after, .ch-card::after { content: ""; position: absolute; inset: -5px; pointer-events: none; opacity: .55; transition: opacity .25s;
    background:
      linear-gradient(rgb(139 92 255 / .9), rgb(139 92 255 / .9)) left 0 top 0 / 11px 1px,
      linear-gradient(rgb(139 92 255 / .9), rgb(139 92 255 / .9)) left 0 top 0 / 1px 11px,
      linear-gradient(rgb(139 92 255 / .9), rgb(139 92 255 / .9)) right 0 top 0 / 11px 1px,
      linear-gradient(rgb(139 92 255 / .9), rgb(139 92 255 / .9)) right 0 top 0 / 1px 11px,
      linear-gradient(rgb(139 92 255 / .9), rgb(139 92 255 / .9)) left 0 bottom 0 / 11px 1px,
      linear-gradient(rgb(139 92 255 / .9), rgb(139 92 255 / .9)) left 0 bottom 0 / 1px 11px,
      linear-gradient(rgb(139 92 255 / .9), rgb(139 92 255 / .9)) right 0 bottom 0 / 11px 1px,
      linear-gradient(rgb(139 92 255 / .9), rgb(139 92 255 / .9)) right 0 bottom 0 / 1px 11px;
    background-repeat: no-repeat; }
  .card:hover::after, .kpi:hover::after, .ch-card:hover::after { opacity: 1; }
  .kpi::after { inset: 4px; opacity: .3; }
  .gw-stat, .tile, .panel, .log-filters { border: 1px solid rgba(255,255,255,.08);
    background: linear-gradient(165deg, rgba(20,20,34,.72), rgba(9,9,16,.82)); }
  .kpi .kn { font-family: Orbitron, "JetBrains Mono", monospace; text-shadow: 0 0 16px rgba(139,92,255,.5), 0 0 38px rgba(34,211,238,.25); }
  .kpi .kic { background: rgba(139,92,255,.14); border-color: rgba(139,92,255,.45); color: #a78bfa; box-shadow: 0 0 9px rgba(139,92,255,.35); }
  .ph { color: #fafafa; letter-spacing: .06em; }

  /* —— 按钮：切角主按钮 —— */
  .btn { background: linear-gradient(135deg, #8b5cff, #7c3aed 48%, #0891b2); border-radius: 2px;
    clip-path: polygon(9px 0, 100% 0, 100% calc(100% - 9px), calc(100% - 9px) 100%, 0 100%, 0 9px); }
  .btn.ghost { clip-path: none; border-radius: 8px; background: rgba(139,92,255,.06); color: #c4b5fd; border: 1px solid rgba(139,92,255,.45); }
  .btn.danger { clip-path: none; border-radius: 8px; }
  .btn.sm { border-radius: 2px; }
  .btn.ghost.sm, .btn.danger.sm { border-radius: 7px; }

  /* —— 表单 / 弹窗 / 抽屉 / 顶栏件 —— */
  input:focus, select:focus, textarea:focus { border-color: #8b5cff; box-shadow: 0 0 0 3px rgba(139,92,255,.25); }
  #pgInput:focus { box-shadow: 0 0 0 3px rgba(139,92,255,.3), 0 0 18px rgba(139,92,255,.18); }
  .modal { background: #0b0b15; border: 1px solid rgba(139,92,255,.4); box-shadow: 0 24px 60px rgba(0,0,0,.6), 0 0 34px rgba(139,92,255,.12); }
  .drawer { background: linear-gradient(180deg, #12121f, #0a0a13); border-left: 1px solid rgba(139,92,255,.4); }
  .endpoint-bar { background: linear-gradient(90deg, rgba(139,92,255,.17), rgba(34,211,238,.08)); border: 1px solid rgba(139,92,255,.42); }
  .clock { font-family: Orbitron, "JetBrains Mono", monospace; background: rgba(10,10,18,.72); border-color: rgba(255,255,255,.14); }
  .gw-stat .vl, .tile b { font-family: Orbitron, "JetBrains Mono", monospace; }
  ::-webkit-scrollbar-thumb { background: rgba(139,92,255,.32); }
  ::-webkit-scrollbar-thumb:hover { background: rgba(139,92,255,.5); }

  /* —— 光弧地球卡 —— */
  /* 首屏为左右分栏——地球卡在左通高，右侧 2×2 KPI + 图表卡 */
  .ov-top { display: grid; grid-template-columns: minmax(0, 1fr) minmax(0, 1.08fr); gap: 12px; margin-bottom: 14px; align-items: stretch; }
  .ov-top-globe { min-width: 0; display: flex; }
  .ov-top-globe .nx-globe-card { flex: 1; }
  .ov-top-side { display: flex; flex-direction: column; gap: 12px; min-width: 0; }
  .ov-kpis-side { grid-template-columns: repeat(2, 1fr); margin-bottom: 0; }
  .ov-top-side .chart-flex { flex: 1; }
  @media (max-width: 1150px) { .ov-top { grid-template-columns: 1fr; } }
  @media (max-width: 640px) { .ov-kpis-side { grid-template-columns: 1fr; } }
  .nx-globe-card { display: flex; flex-direction: column; }
  .nx-globe-wrap { position: relative; height: 384px; margin: -2px -4px -6px; }
  .nx-globe-card .nx-globe-wrap { flex: 1 1 auto; height: auto; min-height: 330px; }
  #nxGlobe { width: 100%; height: 100%; display: block; cursor: grab; touch-action: none; }
  #nxGlobe:active { cursor: grabbing; }
  .nx-ovlab { font-family: "JetBrains Mono", ui-monospace, monospace; font-size: 9.5px; letter-spacing: .34em; color: #a78bfa; margin-bottom: 3px; }
  .nx-live { display: inline-flex; align-items: center; gap: 6px; font-family: "JetBrains Mono", ui-monospace, monospace; font-size: 10.5px; letter-spacing: .18em; color: #c4b5fd; border: 1px solid rgba(139,92,255,.45); background: rgba(139,92,255,.1); padding: 4px 9px; border-radius: 999px; }
  .nx-livedot { width: 6px; height: 6px; border-radius: 50%; background: #34ffaa; box-shadow: 0 0 8px #34ffaa; animation: nxPulse 1.6s ease-in-out infinite; }
  @keyframes nxPulse { 50% { opacity: .35; } }
  @media (prefers-reduced-motion: reduce) { .nx-livedot { animation: none; } }
  .nx-gstats { display: grid; grid-template-columns: repeat(3, 1fr); gap: 10px; margin-top: 12px; }
  .nx-gstat { border: 1px solid rgba(255,255,255,.07); background: rgba(255,255,255,.03); border-radius: 10px; padding: 9px 12px; text-align: center; }
  .nx-gslab { font-family: "JetBrains Mono", ui-monospace, monospace; font-size: 9.5px; letter-spacing: .26em; color: #71717a; }
  .nx-gsval { font-family: Orbitron, "JetBrains Mono", monospace; font-size: 19px; color: #fafafa; margin-top: 3px; }
  /* 反应堆仪表（结果分布） */
  .nx-gauge { position: relative; width: 208px; max-width: 100%; margin: 2px auto 0; aspect-ratio: 1 / 1; }
  .nx-gauge svg { display: block; width: 100%; height: 100%; }
  .nx-gauge-c { position: absolute; inset: 0; display: flex; flex-direction: column; align-items: center; justify-content: center; pointer-events: none; }
  .nx-glab { font-family: "JetBrains Mono", ui-monospace, monospace; font-size: 9px; letter-spacing: .34em; color: #71717a; }
  .nx-gnum { font-family: Orbitron, "JetBrains Mono", monospace; font-size: 31px; font-weight: 700; color: #fff; line-height: 1.15; text-shadow: 0 0 18px rgba(139,92,255,.55); }
  .nx-gstate { font-family: "JetBrains Mono", ui-monospace, monospace; font-size: 10px; margin-top: 2px; }
  .nx-rc { transform-box: view-box; transform-origin: 110px 110px; }
  .nx-spin-a { animation: nxSpin 22s linear infinite; }
  .nx-spin-b { animation: nxSpin 14s linear infinite reverse; }
  .nx-spin-c { animation: nxSpin 5s linear infinite; }
  .nx-spin-d { animation: nxSpin 40s linear infinite reverse; }
  @keyframes nxSpin { to { transform: rotate(360deg); } }
  .nx-glow { filter: drop-shadow(0 0 6px rgba(139,92,255,.85)); }
  @media (prefers-reduced-motion: reduce) { .nx-spin-a, .nx-spin-b, .nx-spin-c, .nx-spin-d { animation: none; } }
  /* 提供商节点矩阵小格 */
  .nx-pgrid { display: grid; grid-template-columns: 1fr 1fr; gap: 10px; }
  .nx-ptile { background: rgba(0,0,0,.35); border: 1px solid rgba(255,255,255,.06); border-radius: 10px; padding: 11px 12px; min-width: 0; transition: transform .18s ease; }
  .nx-ptile:hover { transform: translateY(-2px); }
  .nx-ptop { display: flex; align-items: flex-start; justify-content: space-between; }
  .nx-pava { width: 28px; height: 28px; border-radius: 7px; display: grid; place-items: center; color: #fff; font-family: Orbitron, "JetBrains Mono", monospace; font-size: 12px; font-weight: 700; }
  .nx-sig { display: inline-flex; align-items: flex-end; gap: 2px; height: 14px; }
  .nx-sig i { width: 3.5px; background: rgba(255,255,255,.14); border-radius: 1px; display: block; }
  .nx-pname { color: #fff; font-size: 13px; font-weight: 500; margin-top: 8px; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
  .nx-pbot { display: flex; align-items: baseline; justify-content: space-between; gap: 6px; margin-top: 2px; }
  .nx-pmeta { font-family: "JetBrains Mono", ui-monospace, monospace; font-size: 9.5px; color: #71717a; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
  .nx-pstat { font-family: Orbitron, "JetBrains Mono", monospace; font-size: 11px; font-weight: 700; white-space: nowrap; }
  @media (max-width: 480px) { .nx-pgrid { grid-template-columns: 1fr; } }
  /* 总览下半区 bento 布局 + 可变高卡片内部滚动 */
  .ov-bento { display: grid; grid-template-columns: repeat(3, minmax(0, 1fr)); gap: 12px; margin-bottom: 14px; align-items: stretch; }
  .ov-bento > .ov-card { height: 100%; display: flex; flex-direction: column; }
  .ov-bento-mid { display: flex; flex-direction: column; gap: 12px; min-width: 0; }
  .ov-bento-mid .ov-card { flex: 1 1 0; min-height: 0; display: flex; flex-direction: column; }
  .ov-bento .nx-scroll { flex: 1 1 auto; min-height: 0; }
  .ov-bento2 { display: grid; grid-template-columns: minmax(0, 2fr) minmax(0, 1fr); gap: 12px; align-items: start; }
  .ov-bento2-main { display: flex; flex-direction: column; gap: 12px; min-width: 0; }
  .ov-bento2-side { display: flex; flex-direction: column; gap: 12px; min-width: 0; }
  .ov-bento2 .ov-card { height: auto; }
  @media (max-width: 1150px) { .ov-bento, .ov-bento2 { grid-template-columns: 1fr; } .ov-bento > .ov-card { height: auto; } .ov-bento-mid .ov-card { flex: none; } }
  .nx-scroll { overflow-y: auto; scrollbar-width: thin; scrollbar-color: rgba(139,92,255,.35) transparent; padding-right: 2px; }
  .nx-scroll::-webkit-scrollbar { width: 5px; }
  .nx-scroll::-webkit-scrollbar-thumb { background: rgba(139,92,255,.35); border-radius: 3px; }
  .ov-logs { max-height: 330px; overflow-y: auto; scrollbar-width: thin; scrollbar-color: rgba(139,92,255,.35) transparent; }
  .ov-logs::-webkit-scrollbar { width: 5px; }
  .ov-logs::-webkit-scrollbar-thumb { background: rgba(139,92,255,.35); border-radius: 3px; }
  /* 预设列表为卡片式（一预设一卡） */
  .nx-list-title { font-size: 16px; font-weight: 700; color: #fff; margin: 20px 0 12px; }
  .nx-preset-head { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
  .nx-preset-name { font-family: Orbitron, "JetBrains Mono", monospace; font-size: 17px; font-weight: 700; color: #fff; }
  .nx-preset-badge { font-size: 10.5px; color: #a78bfa; border: 1px solid rgba(139,92,255,.4); border-radius: 99px; padding: 2px 8px; font-family: "JetBrains Mono", ui-monospace, monospace; }
  .nx-preset-branches { margin-top: 11px; display: flex; flex-direction: column; gap: 7px; }
  .nx-preset-foot { margin-top: auto; padding-top: 12px; border-top: 1px solid rgba(139,92,255,.12); display: flex; gap: 8px; justify-content: flex-end; }
  .nx-branch { display: flex; align-items: center; gap: 7px; background: rgba(0,0,0,.3); border: 1px solid rgba(255,255,255,.05); border-radius: 8px; padding: 7px 10px; font-size: 12.5px; flex-wrap: wrap; }
  .nx-bseq { width: 17px; height: 17px; border-radius: 5px; background: rgba(139,92,255,.25); color: #c4b5fd; font-family: "JetBrains Mono", ui-monospace, monospace; font-size: 10px; display: grid; place-items: center; flex: none; }
  .nx-bprov { color: #e4e4e7; font-weight: 500; }
  .nx-barrow { color: #52525b; }
  .nx-bmodel { color: #a1a1aa; font-family: "JetBrains Mono", ui-monospace, monospace; font-size: 11.5px; word-break: break-all; }
  .nx-bw { color: #71717a; font-size: 11px; }
  .nx-branch .chip { margin-left: auto; }
  /* 神经终端两卡满屏自适应（首帧近似 = 视口 − 顶栏偏移 83 − 底部 10；精确值由 pgFit 实测写 inline） */
  #tab-playground:not(.hide) { display: flex; flex-direction: column; height: calc(100vh - 93px); height: calc(100dvh - 93px); min-height: 480px; }
  #tab-playground .pg-grid { flex: 1; min-height: 0; align-items: stretch; }
  #tab-playground .pg-grid > .card { display: flex; flex-direction: column; min-height: 0; }
  #tab-playground .pg-chat { flex: 1; min-height: 0; max-height: none; }
  #tab-playground .pg-param { overflow-y: auto; }
  #tab-playground .pg-empty { margin: auto 0; }
  @media (max-width: 980px) {
    #tab-playground:not(.hide) { height: auto; min-height: 0; }
    #tab-playground .pg-grid { flex: none; }
    #tab-playground .pg-chat { flex: none; min-height: 400px; max-height: min(72vh, 840px); }
    #tab-playground .pg-param { overflow: visible; }
  }

  @media (max-width: 1150px) {
    .wrap { flex-direction: column; height: auto; }
    .nx-side { width: auto; height: auto; border-right: none; border-bottom: 1px solid rgba(255,255,255,.07); }
    .nx-main { height: auto; overflow: visible; padding: 16px 14px 48px; }
    .tabs { flex: none; overflow: visible; }
    .tabs { flex-direction: row; flex-wrap: wrap; }
    .nx-navgroup { display: none; }
    .tabs button { flex: 1; text-align: center; justify-content: center; }
    .tabs button.on::after { left: 34%; right: 34%; top: auto; bottom: -2px; width: auto; height: 2px; }
    .nx-foot .alertpop { top: calc(100% + 10px); bottom: auto; left: auto; right: 0; }
  }
</style>
</head>
<body>
<canvas id="nxBg"></canvas>
<div class="nx-grid"></div>
<div class="nx-glow"></div>
<div class="nx-scan"></div>
<div class="wrap">
  <aside class="nx-side">
    <div class="nx-brand">
      <div class="logo">NX</div>
      <div>
        <h1>AI API 网关<span class="tag">CONFLUX</span></h1>
        <div class="sub">跑在你自己的 Cloudflare 账号里 · key 只存在你的 D1 数据库中（加密存储）</div>
      </div>
    </div>
    <div class="tabs">
      <div class="nx-navgroup">CORE</div>
      <button data-tab="overview" class="on"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect x="3" y="3" width="7" height="7" rx="1.5"/><rect x="14" y="3" width="7" height="7" rx="1.5"/><rect x="3" y="14" width="7" height="7" rx="1.5"/><rect x="14" y="14" width="7" height="7" rx="1.5"/></svg>概览</button>
      <div class="nx-navgroup">RESOURCES</div>
      <button data-tab="keys"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><circle cx="6" cy="12" r="2.6"/><circle cx="17.5" cy="5.5" r="2.6"/><circle cx="17.5" cy="18.5" r="2.6"/><path d="M8.3 10.8l6.9-4M8.3 13.2l6.9 4"/></svg>渠道节点</button>
      <button data-tab="presets"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M12 3l9 5-9 5-9-5 9-5z"/><path d="M3 13l9 5 9-5"/></svg>模型矩阵</button>
      <div class="nx-navgroup">TOOLS</div>
      <button data-tab="playground"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect x="3" y="4" width="18" height="16" rx="2"/><path d="M7 9l3 3-3 3M12.5 15H17"/></svg>神经终端</button>
      <button data-tab="logs"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M14 3H7a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2V8z"/><path d="M14 3v5h5M9 13h6M9 17h6"/></svg>日志</button>
      <div class="nx-navgroup">SYSTEM</div>
      <button data-tab="gwkeys"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><circle cx="8" cy="15.5" r="4.5"/><path d="M11.2 12.3L20 3.5M16.8 6.7l2.7 2.7M14 9.5l2.2 2.2"/></svg>网关密钥</button>
    </div>
    <div class="nx-foot">
      <div class="gwstat"><span class="led" id="gwLed"></span><span id="gwSysTxt">系统状态</span></div>
      <div class="gwstat"><span class="led"></span><span>D1 已连接</span></div>
      <div class="nx-frow">
        <div class="clock" id="gwClock">--:--:--</div>
        <span class="sp"></span>
        <div class="bellwrap"><button class="btn ghost sm" id="alertBtn" title="告警">🔔<span class="bellbadge hide" id="alertBadge"></span></button><div class="alertpop card hide" id="alertPop"><div class="ph" style="margin-bottom:2px">告警</div><div id="alertList"><span class="muted">暂无告警</span></div></div></div>
        <button class="btn ghost sm" id="logoutBtn">退出登录</button>
      </div>
    </div>
  </aside>

  <div class="nx-main">
  <div id="loadWarn" style="display:none; background:rgba(239,68,68,.15); border:1px solid rgba(239,68,68,.5); color:#fca5a5; border-radius:12px; padding:12px 14px; margin-bottom:14px; font-size:13.5px">
    页面没有加载完整（脚本没下全，常见于代理路径不稳）。请按 Ctrl+F5 强制刷新本页；还是不行的话，先关掉代理软件、用直连打开本页。
  </div>

  <div class="endpoint-bar">
    <span class="ep-label">客户端调用</span>
    <code id="gwEndpoint">…</code>
    <span class="ep-note">密钥填网关密钥，模型填模型矩阵名</span>
    <button class="btn ghost sm" id="copyEpBtn">复制地址</button>
  </div>

  <div id="tab-overview"></div>

  <div id="tab-keys" class="hide">
    <div class="gw-head">
      <div>
        <h3 style="margin:0">渠道节点管理</h3>
        <p class="muted" style="margin:5px 0 0">一个渠道节点 = 一家提供商 + 一把 key。点「添加渠道节点」一次填完：提供商、接口地址、Key、支持模型，不用再分两步。key 只保存在你自己的 D1 里（加密存储）。</p>
      </div>
      <div style="display:flex;gap:8px;flex:none">
        <button class="btn ghost" id="probeAllBtn">全部测试</button>
        <button class="btn" id="openAddKeyBtn">＋ 添加渠道节点</button>
      </div>
    </div>
    <div class="gw-stats" id="chStats"></div>
    <div id="keyList">加载中…</div>
  </div>

  <div id="tab-presets" class="hide">
    <div class="card">
      <h3>模型矩阵</h3>
      <p class="muted">模型矩阵 = 一个对外模型名，背后挂一条或多条分支（提供商 + 模型）；调用时按顺序回退或按权重分流。列表里每条分支后面有实时状态。</p>
      <button class="btn" id="openAddPresetBtn">＋ 新建模型矩阵</button>
    </div>
    <h3 class="nx-list-title">已有模型矩阵</h3>
    <div id="presetList">加载中…</div>
  </div>

  <div id="tab-playground" class="hide">
    <div class="pg-head">
      <div><div class="pg-title">神经终端</div><div class="muted" style="margin-top:3px">在线调试 · 走网关真实模型矩阵链，请求记入日志 · 支持流式输出</div></div>
      <span class="sp"></span>
      <button class="btn ghost" id="pgClear">🗑 清空对话</button>
      <button class="btn ghost" id="pgExport">⬇ 导出 Markdown</button>
    </div>
    <div class="pg-grid">
      <div class="card">
        <div class="pg-chathead"><span class="kdot healthy"></span><b id="pgModelName">—</b><span class="sp"></span><span class="muted" id="pgCount">0 条消息</span></div>
        <div class="pg-chat" id="pgChat">
          <div class="pg-empty" id="pgEmpty">
            <div class="pg-eic">✦</div>
            <div class="pg-et">向当前模型矩阵发起一次调用</div>
            <div class="muted" style="margin:7px 0 15px;line-height:1.7">真实走网关模型矩阵链，Token 计费与耗时统计，并同步写入调用日志。</div>
            <div class="pg-chips">
              <button class="pg-chip" data-q="用 Python 实现快速排序并解释思路">⚡ 用 Python 实现快速排序并解释思路</button>
              <button class="pg-chip" data-q="把「知识就是力量」翻译成英文并润色">⚡ 把「知识就是力量」翻译成英文并润色</button>
              <button class="pg-chip" data-q="解释 Transformer 的注意力机制">⚡ 解释 Transformer 的注意力机制</button>
            </div>
          </div>
        </div>
        <div class="pg-metaline" id="pgMeta">尚未发起调用 — 发送消息后这里会显示性能指标</div>
        <div class="pg-inputrow">
          <textarea id="pgInput" rows="2" placeholder="输入消息，Enter 发送，Shift+Enter 换行…"></textarea>
          <button class="btn" id="pgSend">发送</button>
        </div>
      </div>
      <div class="card pg-param">
        <div class="ov-head"><span class="ph">请求参数</span><span class="sp"></span><span class="muted">实时生效</span></div>
        <label>模型矩阵（模型）</label>
        <select id="pgPreset"></select>
        <div class="pg-prow"><label><span>Temperature</span><span class="pg-val" id="pgTempV">0.7</span></label><input type="range" class="pg-range" id="pgTemp" min="0" max="2" step="0.05" value="0.7"></div>
        <div class="pg-prow"><label><span>Top P</span><span class="pg-val" id="pgTopPV">0.90</span></label><input type="range" class="pg-range" id="pgTopP" min="0" max="1" step="0.05" value="0.9"></div>
        <div class="pg-prow"><label><span>最大输出 Tokens</span><span class="pg-val" id="pgMaxTokV">2,048</span></label><input type="range" class="pg-range" id="pgMaxTok" min="256" max="8192" step="256" value="2048"></div>
        <div class="pg-swrow"><span>流式输出 stream</span><input type="checkbox" id="pgStream" class="pg-switch" checked></div>
        <div class="pg-prow"><label><span>System Prompt</span></label><textarea id="pgSys" rows="3" placeholder="例如：你是一个简洁的助手，默认使用中文。"></textarea></div>
        <button class="btn ghost" id="pgRegen" style="width:100%;margin-top:13px">↻ 重新生成上一条</button>
      </div>
    </div>
  </div>

  <div id="tab-logs" class="hide">
    <div class="card">
      <h3>最近请求 <button class="btn ghost sm" id="refreshLogs">刷新</button> <button class="btn ghost sm" id="exportLogsBtn">导出 CSV</button></h3>
      <div class="log-filters">
        <input type="text" id="logQ" placeholder="搜索模型矩阵 / 模型 / 提供商 / 调用者 / 错误信息…">
        <div class="log-frow">
          <select id="logFModel"><option value="">全部模型</option></select>
          <select id="logFStatus"><option value="">全部状态</option><option value="ok">成功</option><option value="fail">全部失败</option><option value="e429">限流 429</option><option value="e5xx">服务端 5xx</option><option value="e4xx">其他 4xx 失败</option></select>
          <select id="logFTime"><option value="">全部时间</option><option value="today">今天</option><option value="24h">近 24 小时</option></select>
        </div>
      </div>
      <div id="logList" class="tbl">加载中…</div>
    </div>
  </div>

  <div id="tab-gwkeys" class="hide">
    <div class="gw-head">
      <div>
        <h3 style="margin:0">网关密钥</h3>
        <p class="muted" style="margin:5px 0 0">给朋友或不同软件各发一把：单独统计用量、可设每日上限、可随时停用。主密钥就是 ADMIN_PASSWORD 本身，可以直接用，但不要发给任何人。</p>
      </div>
      <button class="btn" id="openAddGwBtn">＋ 创建密钥</button>
    </div>
    <div class="gw-stats" id="gwStats"></div>
    <div class="card"><div id="gwList" class="tbl">加载中…</div></div>
  </div>
  </div>
</div>

<div id="drMask" class="drawer-mask"></div>
<aside id="logDrawer" class="drawer">
  <div class="dr-head"><span class="ph">请求详情</span><span class="sp"></span><button class="btn ghost sm" id="drClose">关闭 ✕</button></div>
  <div class="dr-tabs"><span class="seg" id="drTabs"><button data-dt="detail" class="on">详情</button><button data-dt="curl">cURL</button><button data-dt="python">Python</button><button data-dt="node">Node.js</button></span><span class="sp"></span><button class="btn ghost sm hide" id="drCopy">复制代码</button></div>
  <div class="dr-body" id="drBody"></div>
</aside>

<div id="gwModal" class="modal-overlay hide">
  <div class="modal" id="gwModalBox">
    <div class="modal-head"><span id="gwModalTitle"></span><button class="modal-x" id="gwModalX" title="关闭">×</button></div>
    <div class="modal-body" id="gwModalBody"></div>
    <div class="modal-foot" id="gwModalFoot"></div>
  </div>
</div>
</body>
</html>`;

// ---------- 管理页主脚本（独立文件下发：主文档就算被截断，脚本也能单独取到） ----------
const APP_JS = String.raw`
window.__gwBooted = true;
try { sessionStorage.removeItem("gw_reload"); } catch (e) {}
var API_BASE = location.pathname.replace(/\/+$/, "") + "/api";
var PROVIDERS = [];
var KEYS = [];
var PRESETS = [];
var editingKeyId = null;
var editingPresetId = null;

var currentTab = "overview";

// ---------- 页面内弹窗（替代浏览器原生 confirm / alert） ----------
function openModal(opts) {
  var ov = document.getElementById("gwModal");
  var box = document.getElementById("gwModalBox");
  document.getElementById("gwModalTitle").textContent = opts.title || "";
  document.getElementById("gwModalBody").innerHTML = opts.bodyHtml || "";
  box.classList.toggle("wide", !!opts.wide);
  var foot = document.getElementById("gwModalFoot");
  foot.innerHTML = "";
  (opts.buttons || []).forEach(function (b, i) {
    var btn = document.createElement("button");
    btn.className = "btn " + (b.cls || "");
    btn.textContent = b.label;
    btn.id = "gwModalBtn" + i;
    btn.addEventListener("click", function () { if (b.handler) b.handler(); });
    foot.appendChild(btn);
  });
  ov.classList.remove("hide");
  if (opts.onOpen) opts.onOpen();
}
function closeModal() { document.getElementById("gwModal").classList.add("hide"); }
function gwConfirm(opts) {
  return new Promise(function (resolve) {
    openModal({
      title: opts.title || "确认",
      bodyHtml: "<p style='margin:2px 0 6px; line-height:1.65'>" + esc(opts.text || "") + "</p>",
      buttons: [
        { label: opts.cancelLabel || "取消", cls: "ghost", handler: function () { closeModal(); resolve(false); } },
        { label: opts.okLabel || "确定", cls: opts.danger === false ? "" : "danger", handler: function () { closeModal(); resolve(true); } }
      ]
    });
  });
}
function gwAlert(text) {
  return new Promise(function (resolve) {
    openModal({
      title: "提示",
      bodyHtml: "<p style='margin:2px 0 6px; line-height:1.65'>" + esc(text) + "</p>",
      buttons: [{ label: "知道了", handler: function () { closeModal(); resolve(); } }]
    });
  });
}
document.addEventListener("keydown", function (e) {
  if (e.key !== "Escape") return;
  var ov = document.getElementById("gwModal");
  if (ov && !ov.classList.contains("hide")) closeModal();
});

// ---------- key 粘贴体检（防填错） ----------
function secretProblem(secret, providerCode) {
  if (!secret) return "";
  if (/authorization/i.test(secret)) return "key 里包含 Authorization 字样——这通常是把接口页面上 curl 示例里的请求头整行粘进来了，正确的只有令牌本身";
  if (/bearer/i.test(secret)) return "key 里包含 Bearer 字样——只需要填令牌本身，不要带 Bearer 前缀";
  if (/\s/.test(secret)) return "key 里包含空格或换行——多半是把示例文本或多余内容一起粘进来了";
  if (/^["']|["']$/.test(secret)) return "key 的首尾带引号——引号不要一起粘进来";
  if (providerCode === "workersai" && secret.indexOf(":") < 0) return "Workers AI 的 key 格式是「账号ID:API令牌」，中间要有一个英文冒号";
  return "";
}

// ---------- 常用模型（预设分支模型框的可选下拉，可自由打字） ----------
var MODEL_SUGGESTIONS = {
  google: ["gemini-3.5-flash-lite", "gemini-3.8-flash", "gemini-3.7-flash", "gemini-3.6-flash"],
  groq: ["openai/gpt-oss-120b", "openai/gpt-oss-20b"],
  workersai: ["@cf/meta/llama-3.3-70b-instruct-fp8-fast", "@cf/openai/gpt-oss-120b"]
};
function suggestionsFor(code) {
  if (MODEL_SUGGESTIONS[code]) return MODEL_SUGGESTIONS[code];
  var p = null;
  PROVIDERS.forEach(function (x) { if (x.code === code) p = x; });
  if (p && /kilo/i.test(p.name || "")) return ["kilo-auto/free"];
  return [];
}
function renderModelLists() {
  var host = document.getElementById("modelLists");
  if (!host) return;
  var html = "";
  PROVIDERS.forEach(function (p) {
    var list = suggestionsFor(p.code);
    if (!list.length) return;
    html += "<datalist id='ms-" + p.code + "'>" + list.map(function (m) { return "<option value='" + esc(m) + "'></option>"; }).join("") + "</datalist>";
  });
  host.innerHTML = html;
}
function branchChip(bs) {
  if (!bs) return "";
  var cls = bs.status === "nokey" ? "disabled" : bs.status;
  if (bs.status === "cooldown" && bs.secondsLeft) {
    return " <span class='chip cooldown' data-until='" + (Date.now() + bs.secondsLeft * 1000) + "'>" + esc(bs.label) + "（<span class='cd-left'>" + bs.secondsLeft + "</span>s）</span>";
  }
  return " <span class='chip " + cls + "'>" + esc(bs.label) + "</span>";
}

// ---------- 添加 key 弹窗 ----------
function keyFormHtml() {
  return "<div class='row'>" +
    "<div><label>提供商</label><select id='kProvider'></select></div>" +
    "<div><label>备注名（随便起，如 Groq-1）</label><input type='text' id='kLabel'></div>" +
    "<div><label>优先级（数字小先用，可空）</label><input type='number' id='kPriority' placeholder='100'></div></div>" +
    "<div class='row'>" +
    "<div style='grid-column: span 2'><label>API key</label><input type='text' id='kSecret' autocomplete='off'><div class='warnline' id='kSecretWarn'></div></div>" +
    "<div><label>每日请求上限（可空，读不到限额时靠它）</label><input type='number' id='kDailyReq' placeholder='不限'></div>" +
    "<div><label>每日 token 上限（可空）</label><input type='number' id='kDailyTok' placeholder='不限'></div></div>" +
    "<div class='muted' id='kHint' style='margin-bottom:8px'></div>" +
    "<span class='err' id='keyErr'></span>";
}
function fillProviderSelect(sel, preselect) {
  sel.innerHTML = "";
  PROVIDERS.forEach(function (p) {
    var o = document.createElement("option");
    o.value = p.code; o.textContent = p.name;
    sel.appendChild(o);
  });
  if (preselect) sel.value = preselect;
}
function keyHintText(code) {
  var p = null;
  PROVIDERS.forEach(function (x) { if (x.code === code) p = x; });
  return p ? (p.hint || "") : "";
}
function refreshSecretWarn() {
  var s = document.getElementById("kSecret");
  var w = document.getElementById("kSecretWarn");
  var sel = document.getElementById("kProvider");
  if (!s || !w || !sel) return;
  var prob = secretProblem(s.value.trim(), sel.value);
  w.textContent = prob ? "⚠ " + prob : "";
}
function openKeyModal(preselect, prefillLabel, refill) {
  openModal({
    title: "添加 key", wide: true,
    bodyHtml: keyFormHtml(),
    buttons: [
      { label: "取消", cls: "ghost", handler: closeModal },
      { label: "添加", handler: submitKey }
    ],
    onOpen: function () {
      var sel = document.getElementById("kProvider");
      fillProviderSelect(sel, (refill && refill.provider) || preselect || null);
      if (prefillLabel) document.getElementById("kLabel").value = prefillLabel;
      if (refill) {
        document.getElementById("kLabel").value = refill.label || "";
        document.getElementById("kPriority").value = refill.priority || "";
        document.getElementById("kDailyReq").value = refill.daily_req_limit || "";
        document.getElementById("kDailyTok").value = refill.daily_tok_limit || "";
        document.getElementById("kSecret").value = refill.secret || "";
      }
      document.getElementById("kHint").textContent = keyHintText(sel.value);
      sel.addEventListener("change", function () {
        document.getElementById("kHint").textContent = keyHintText(sel.value);
        refreshSecretWarn();
      });
      document.getElementById("kSecret").addEventListener("input", refreshSecretWarn);
      refreshSecretWarn();
      setTimeout(function () { var s = document.getElementById("kSecret"); if (s) s.focus(); }, 30);
    }
  });
}
function submitKey() {
  var snap = {
    provider: document.getElementById("kProvider").value,
    label: document.getElementById("kLabel").value,
    secret: document.getElementById("kSecret").value.trim(),
    priority: document.getElementById("kPriority").value,
    daily_req_limit: document.getElementById("kDailyReq").value,
    daily_tok_limit: document.getElementById("kDailyTok").value
  };
  var doPost = function () {
    api("/keys", "POST", snap).then(function () { closeModal(); loadKeys(); })
      .catch(function (e) {
        var el = document.getElementById("keyErr");
        if (el) el.textContent = e.message; else gwAlert(e.message);
      });
  };
  var prob = secretProblem(snap.secret, snap.provider);
  if (prob) {
    gwConfirm({ title: "这把 key 看起来不对", text: prob + "。仍要按原样保存吗？", okLabel: "仍要保存", danger: false }).then(function (yes) {
      if (yes) doPost();
      else openKeyModal(null, null, snap);
    });
    return;
  }
  doPost();
}

// ---------- 添加自定义提供商弹窗 ----------
function openCpModal() {
  openModal({
    title: "添加自定义提供商",
    bodyHtml: "<div class='row'><div><label>名称</label><input type='text' id='cpName' placeholder='如 Mistral'></div>" +
      "<div style='grid-column: span 2'><label>接口地址 base URL</label><input type='text' id='cpBase' placeholder='https://api.mistral.ai/v1'></div></div>" +
      "<span class='err' id='cpErr'></span>",
    buttons: [
      { label: "取消", cls: "ghost", handler: closeModal },
      { label: "添加提供商", handler: function () {
        var name = document.getElementById("cpName").value;
        api("/providers", "POST", { name: name, base_url: document.getElementById("cpBase").value })
          .then(function (d) {
            loadProviders().then(function () {
              var code = d && d.id ? "c" + d.id : null;
              openKeyModal(code, name);
            });
          })
          .catch(function (e) { document.getElementById("cpErr").textContent = e.message; });
      } }
    ]
  });
}

// ---------- 新建 / 编辑预设弹窗 ----------
function presetFormHtml() {
  return "<div class='row'>" +
    "<div><label>模型矩阵名（调用时 model 就填它）</label><input type='text' id='pName' placeholder='如 日常聊天'></div>" +
    "<div><label>模式</label><select id='pMode'><option value='fallback'>顺序回退（第一家不行才换下一家）</option><option value='weighted'>按权重分流</option></select></div>" +
    "<div><label>类型</label><select id='pKind'><option value='chat'>对话 chat</option><option value='embedding'>向量 embedding</option></select></div></div>" +
    "<label>分支（每条 = 一家提供商 + 它那边的模型名；模型框可以打字，也可以从常用模型里选）</label>" +
    "<div id='branchRows'></div>" +
    "<button class='btn ghost sm' id='addBranchBtn' type='button'>+ 加一条分支</button>" +
    "<div id='modelLists'></div>" +
    "<div style='margin-top:10px'><span class='err' id='presetErr'></span></div>";
}
function openPresetModal(p) {
  editingPresetId = p ? p.id : null;
  openModal({
    title: p ? "编辑模型矩阵" : "新建模型矩阵", wide: true,
    bodyHtml: presetFormHtml(),
    buttons: [
      { label: "取消", cls: "ghost", handler: function () { editingPresetId = null; closeModal(); } },
      { label: "保存模型矩阵", handler: submitPreset }
    ],
    onOpen: function () {
      renderModelLists();
      document.getElementById("addBranchBtn").addEventListener("click", function () { addBranchRow(null); });
      if (p) {
        document.getElementById("pName").value = p.name;
        document.getElementById("pMode").value = p.mode;
        document.getElementById("pKind").value = p.kind;
        p.branches.forEach(function (b) { addBranchRow(b); });
      } else {
        addBranchRow(null);
      }
    }
  });
}
function submitPreset() {
  var body = {
    id: editingPresetId || undefined,
    name: document.getElementById("pName").value,
    mode: document.getElementById("pMode").value,
    kind: document.getElementById("pKind").value,
    branches: collectBranches()
  };
  api("/presets", "POST", body).then(function () { editingPresetId = null; closeModal(); loadPresets(); })
    .catch(function (e) { document.getElementById("presetErr").textContent = e.message; });
}

// ---------- 添加 / 编辑渠道弹窗（提供商 + 地址 + key + 模型一次填完） ----------
function parseModels(s) { return String(s || "").split(/[,\n]/).map(function (x) { return x.trim(); }).filter(Boolean); }
function channelFormHtml() {
  return "<div class='row'>" +
    "<div><label>渠道节点名称（备注名）</label><input type='text' id='chLabel' placeholder='如 Groq-1'></div>" +
    "<div><label>服务商类型</label><select id='chProvider'></select></div></div>" +
    "<div id='chNewCp' class='hide'><div class='row'>" +
    "<div><label>新提供商名称</label><input type='text' id='chCpName' placeholder='如 Mistral'></div>" +
    "<div style='grid-column: span 2'><label>新提供商接口地址 base URL</label><input type='text' id='chCpBase' placeholder='https://api.mistral.ai/v1'></div></div></div>" +
    "<div id='chBaseWrap'><label>接口地址 base URL</label><input type='text' id='chBase'><div class='muted' id='chBaseHint' style='font-size:12px'></div></div>" +
    "<div><label>API Key</label><input type='text' id='chSecret' autocomplete='off'><div class='warnline' id='chSecretWarn'></div><div class='muted' id='chSecretHint' style='font-size:12px'></div></div>" +
    "<div><label>支持模型（逗号或换行分隔，留空 = 全部模型）</label><textarea id='chModels' rows='3' placeholder='openai/gpt-oss-120b, llama-3.3-70b-versatile'></textarea></div>" +
    "<div class='muted' style='font-size:12px;margin:2px 0 8px'>快速添加：<span id='chQuick'></span></div>" +
    "<div class='row'>" +
    "<div><label>优先级（数字小先用）</label><input type='number' id='chPriority' placeholder='100'></div>" +
    "<div><label>每日请求上限（空=不限）</label><input type='number' id='chDailyReq'></div>" +
    "<div><label>每日 Token 上限（空=不限）</label><input type='number' id='chDailyTok'></div></div>" +
    "<div class='muted' id='chHint' style='margin-bottom:8px'></div>" +
    "<span class='err' id='chErr'></span>";
}
var editingChannelId = null;
function openChannelModal(k) {
  editingChannelId = k ? k.id : null;
  openModal({
    title: k ? "编辑渠道节点" : "添加渠道节点", wide: true,
    bodyHtml: channelFormHtml(),
    buttons: [
      { label: "取消", cls: "ghost", handler: function () { editingChannelId = null; closeModal(); } },
      { label: "保存", handler: submitChannel }
    ],
    onOpen: function () {
      var sel = document.getElementById("chProvider");
      sel.innerHTML = "";
      PROVIDERS.forEach(function (p) {
        var o = document.createElement("option");
        o.value = p.code; o.textContent = p.name;
        sel.appendChild(o);
      });
      if (!k) {
        var o2 = document.createElement("option");
        o2.value = "__new__"; o2.textContent = "＋ 新建自定义提供商…";
        sel.appendChild(o2);
      }
      if (k) sel.value = k.provider;
      document.getElementById("chLabel").value = k ? (k.label || "") : "";
      document.getElementById("chPriority").value = k ? (k.priority || 100) : "";
      document.getElementById("chDailyReq").value = k ? (k.daily_req_limit || "") : "";
      document.getElementById("chDailyTok").value = k ? (k.daily_tok_limit || "") : "";
      document.getElementById("chModels").value = k ? (k.models || "") : "";
      document.getElementById("chSecretHint").textContent = k ? ("当前：" + k.masked + "，留空 = 不修改") : "";
      if (k) document.getElementById("chSecret").placeholder = "留空 = 不修改";
      chSyncProvider();
      sel.addEventListener("change", chSyncProvider);
      document.getElementById("chSecret").addEventListener("input", chSecretWarnRefresh);
      document.getElementById("chModels").addEventListener("input", chQuickRender);
    }
  });
}
function chProviderObj() {
  var code = document.getElementById("chProvider").value, found = null;
  PROVIDERS.forEach(function (p) { if (p.code === code) found = p; });
  return found;
}
function chSyncProvider() {
  var sel = document.getElementById("chProvider");
  var isNew = sel.value === "__new__";
  document.getElementById("chNewCp").classList.toggle("hide", !isNew);
  var base = document.getElementById("chBase");
  var p = chProviderObj();
  document.getElementById("chBaseWrap").classList.toggle("hide", isNew);
  if (isNew) {
    base.value = ""; base.readOnly = true;
  } else if (p) {
    base.value = p.base || "";
    base.readOnly = !p.custom;
    document.getElementById("chBaseHint").textContent = p.custom ? "自定义提供商的地址，改了对它名下所有渠道节点生效" : "内置提供商地址固定，不用改";
  }
  document.getElementById("chHint").textContent = isNew ? "" : keyHintText(sel.value);
  chSecretWarnRefresh();
  chQuickRender();
}
function chSecretWarnRefresh() {
  var s = document.getElementById("chSecret"), w = document.getElementById("chSecretWarn"), sel = document.getElementById("chProvider");
  if (!s || !w || !sel) return;
  var prob = s.value.trim() ? secretProblem(s.value.trim(), sel.value) : "";
  w.textContent = prob ? "⚠ " + prob : "";
}
function chQuickRender() {
  var host = document.getElementById("chQuick");
  if (!host) return;
  var list = suggestionsFor(document.getElementById("chProvider").value) || [];
  var cur = parseModels(document.getElementById("chModels").value);
  host.innerHTML = list.length ? list.map(function (m) {
    return "<button type='button' class='btn ghost sm' data-qm='" + esc(m) + "'>" + (cur.indexOf(m) >= 0 ? "✓ " : "+ ") + esc(m) + "</button>";
  }).join(" ") : "<span class='muted'>（这家没有常用清单，手填即可）</span>";
  host.querySelectorAll("[data-qm]").forEach(function (b) {
    b.addEventListener("click", function () {
      var m = b.getAttribute("data-qm");
      var arr = parseModels(document.getElementById("chModels").value);
      var i = arr.indexOf(m);
      if (i >= 0) arr.splice(i, 1); else arr.push(m);
      document.getElementById("chModels").value = arr.join(", ");
      chQuickRender();
    });
  });
}
function submitChannel() {
  var err = document.getElementById("chErr");
  var sel = document.getElementById("chProvider");
  var isNew = sel.value === "__new__";
  var secret = document.getElementById("chSecret").value.trim();
  var pri = document.getElementById("chPriority").value;
  var body = {
    label: document.getElementById("chLabel").value,
    priority: pri === "" ? "100" : pri,
    daily_req_limit: document.getElementById("chDailyReq").value,
    daily_tok_limit: document.getElementById("chDailyTok").value,
    models: document.getElementById("chModels").value
  };
  var prob = secret ? secretProblem(secret, isNew ? "" : sel.value) : "";
  function doSave(providerCode) {
    if (editingChannelId) {
      var upd = { label: body.label, priority: body.priority, daily_req_limit: body.daily_req_limit, daily_tok_limit: body.daily_tok_limit, models: body.models, provider: providerCode };
      if (secret) upd.secret = secret;
      var p = chProviderObj();
      var baseVal = document.getElementById("chBase").value.trim();
      var chain = api("/keys/" + editingChannelId + "/update", "POST", upd);
      if (p && p.custom && baseVal && baseVal !== p.base) {
        chain = chain.then(function () { return api("/providers/c" + p.id + "/update", "POST", { base_url: baseVal }); });
      }
      chain.then(function () { editingChannelId = null; closeModal(); loadProviders(); loadKeys(); })
        .catch(function (e) { err.textContent = e.message; });
    } else {
      if (!secret) { err.textContent = "API Key 要填"; return; }
      api("/keys", "POST", { provider: providerCode, label: body.label, secret: secret, priority: body.priority, daily_req_limit: body.daily_req_limit, daily_tok_limit: body.daily_tok_limit, models: body.models })
        .then(function () { closeModal(); loadKeys(); })
        .catch(function (e) { err.textContent = e.message; });
    }
  }
  function proceed() {
    if (isNew) {
      var nm = document.getElementById("chCpName").value.trim();
      var bs = document.getElementById("chCpBase").value.trim();
      if (!nm || !bs) { err.textContent = "新提供商的名称和接口地址都要填"; return; }
      api("/providers", "POST", { name: nm, base_url: bs }).then(function (d) {
        loadProviders().then(function () { doSave("c" + d.id); });
      }).catch(function (e) { err.textContent = e.message; });
    } else doSave(sel.value);
  }
  if (prob) {
    gwConfirm({ title: "这把 key 看起来不对", text: prob + "。仍要按原样保存吗？", okLabel: "仍要保存", danger: false }).then(function (yes) { if (yes) proceed(); });
    return;
  }
  proceed();
}

// ---------- 网关密钥的预设权限勾选 ----------
function gwPresetChecksHtml(selectedCsv) {
  var sel = (selectedCsv || "").split(",").map(function (s) { return s.trim(); }).filter(Boolean);
  if (!PRESETS.length) return "<span class='muted'>还没有模型矩阵（先去「模型矩阵」页建）</span>";
  return PRESETS.map(function (p) {
    return "<label style='display:inline-flex;align-items:center;gap:6px;margin:0 14px 6px 0;font-size:13px;color:#c6d4ea;cursor:pointer'><input type='checkbox' class='gw-preset-ck' value='" + esc(p.name) + "'" + (sel.indexOf(p.name) >= 0 ? " checked" : "") + ">" + esc(p.name) + "</label>";
  }).join("");
}
function gwCollectPresets() {
  var out = [];
  document.querySelectorAll(".gw-preset-ck").forEach(function (c) { if (c.checked) out.push(c.value); });
  return out.join(",");
}
function ensurePresets() {
  if (PRESETS.length) return Promise.resolve();
  return api("/presets").then(function (j) { PRESETS = j.presets || []; }).catch(function () {});
}
function gwExpiryHtml(idp, currentMs) {
  var mode = currentMs ? "custom" : "never";
  var val = "";
  if (currentMs) { var d = new Date(currentMs - new Date().getTimezoneOffset() * 60000); val = d.toISOString().slice(0, 16); }
  return "<select id='" + idp + "ExpMode'><option value='never'" + (mode === "never" ? " selected" : "") + ">永不过期</option><option value='1'>1 天后过期</option><option value='2'>2 天后过期</option><option value='7'>7 天后过期</option><option value='30'>30 天后过期</option><option value='custom'" + (mode === "custom" ? " selected" : "") + ">自定义时间</option></select>" +
    "<input type='datetime-local' id='" + idp + "ExpCustom' class='exp-custom" + (mode === "custom" ? "" : " hide") + "' value='" + val + "'>";
}
function gwWireExpiry(idp) {
  var sel = document.getElementById(idp + "ExpMode"), inp = document.getElementById(idp + "ExpCustom");
  if (!sel || !inp) return;
  sel.addEventListener("change", function () { inp.classList.toggle("hide", sel.value !== "custom"); });
}
function gwCollectExpiry(idp) {
  var sel = document.getElementById(idp + "ExpMode");
  if (!sel || sel.value === "never") return null;
  if (sel.value === "custom") {
    var v = document.getElementById(idp + "ExpCustom").value;
    var t = v ? new Date(v).getTime() : NaN;
    return isNaN(t) ? null : t;
  }
  return Date.now() + parseInt(sel.value, 10) * 86400000;
}
function gwExpiryCell(g) {
  if (!g.expires_at) return "<span class='muted'>永不过期</span>";
  var d = new Date(g.expires_at);
  var when = d.toLocaleDateString("zh-CN", { month: "2-digit", day: "2-digit" }).replace(/\//g, "-") + " " + ("0" + d.getHours()).slice(-2) + ":" + ("0" + d.getMinutes()).slice(-2);
  var left = g.expires_at - Date.now();
  if (left <= 0) return "<span class='chip invalid'>已过期</span><div class='muted' style='font-size:11.5px'>" + when + "</div>";
  var txt = left >= 86400000 ? Math.ceil(left / 86400000) + " 天后" : Math.max(1, Math.round(left / 3600000)) + " 小时后";
  return "<span style='color:#c6d4ea'>" + when + "</span><div class='muted' style='font-size:11.5px'>" + txt + "到期</div>";
}

// 复制回退：clipboard API 不可用时用临时 textarea + execCommand
function gwFallbackCopy(text, done) {
  try {
    var ta = document.createElement("textarea");
    ta.value = text;
    ta.style.position = "fixed"; ta.style.opacity = "0";
    document.body.appendChild(ta);
    ta.select();
    if (document.execCommand("copy")) done();
    document.body.removeChild(ta);
  } catch (e) {}
}

// ---------- 生成网关密钥弹窗 ----------
function openGwModal() {
  openModal({
    title: "生成网关密钥",
    bodyHtml: "<div class='row'><div><label>备注名（发给谁）</label><input type='text' id='gLabel' placeholder='如 朋友小王'></div><div><label>每日请求上限（空=不限）</label><input type='number' id='gDailyReq' placeholder='如 200'></div><div><label>每日 Token 上限（空=不限）</label><input type='number' id='gDailyTok' placeholder='如 500000'></div></div>" +
      "<div style='margin-top:10px'><label>可用模型矩阵（不勾 = 全部模型矩阵都能用）</label><div id='gPresets' class='ck-box'>" + (PRESETS.length ? gwPresetChecksHtml("") : "<span class='muted'>加载中…</span>") + "</div></div>" +
      "<div style='margin-top:10px'><label>过期时间（给朋友临时测试可设 1~2 天，到期自动停用，不用回来删）</label>" + gwExpiryHtml("g", null) + "</div><span class='err' id='gwErr'></span>",
    buttons: [
      { label: "取消", cls: "ghost", handler: closeModal },
      { label: "生成", handler: function () {
        api("/gwkeys", "POST", { label: document.getElementById("gLabel").value, dailyReqLimit: document.getElementById("gDailyReq").value, dailyTokLimit: document.getElementById("gDailyTok").value, presets: gwCollectPresets(), expiresAt: gwCollectExpiry("g") }).then(function (j) {
          openModal({
            title: "新网关密钥（只显示这一次）",
            bodyHtml: "<label>记好它，关掉这个窗口就再也看不到了（点右侧图标一键复制）：</label><div style='display:flex;gap:8px;align-items:center'><input type='text' readonly value='" + esc(j.key) + "' onclick='this.select()' style='flex:1;min-width:0'><button type='button' id='gwCopyKeyBtn' title='复制密钥' style='flex:none;display:inline-flex;align-items:center;justify-content:center;width:34px;height:34px;border-radius:8px;border:1px solid rgba(96,165,250,.35);background:rgba(56,120,246,.12);color:#9fc1ee;cursor:pointer'><svg viewBox='0 0 24 24' width='15' height='15' fill='none' stroke='currentColor' stroke-width='2' stroke-linecap='round' stroke-linejoin='round'><rect x='9' y='9' width='12' height='12' rx='2'/><path d='M5 15H4a2 2 0 0 1-2-2V4a2 2 0 0 1 2-2h9a2 2 0 0 1 2 2v1'/></svg></button></div>",
            buttons: [{ label: "完成", handler: closeModal }],
            onOpen: function () {
              var btn = document.getElementById("gwCopyKeyBtn");
              if (!btn) return;
              btn.addEventListener("click", function () {
                var done = function () {
                  var old = btn.innerHTML;
                  btn.innerHTML = "<svg viewBox='0 0 24 24' width='15' height='15' fill='none' stroke='#34d399' stroke-width='2.4' stroke-linecap='round' stroke-linejoin='round'><polyline points='20 6 9 17 4 12'/></svg>";
                  btn.title = "已复制";
                  setTimeout(function () { btn.innerHTML = old; btn.title = "复制密钥"; }, 1500);
                };
                if (navigator.clipboard && navigator.clipboard.writeText) navigator.clipboard.writeText(j.key).then(done).catch(function () { gwFallbackCopy(j.key, done); });
                else gwFallbackCopy(j.key, done);
              });
            }
          });
          loadGwKeys();
        }).catch(function (e) { document.getElementById("gwErr").textContent = e.message; });
      } }
    ]
  });
  if (!PRESETS.length) ensurePresets().then(function () { var d = document.getElementById("gPresets"); if (d) d.innerHTML = gwPresetChecksHtml(""); });
  gwWireExpiry("g");
}

// ---------- 编辑 key 弹窗（密钥本身不能改，只能改备注/限额/停用） ----------
function openEditKeyModal(k) {
  editingKeyId = k.id;
  openModal({
    title: "编辑 key：" + providerName(k.provider) + " / " + (k.label || ""),
    bodyHtml: "<div class='row'>" +
      "<div><label>备注名</label><input type='text' id='eLabel'></div>" +
      "<div><label>优先级</label><input type='number' id='ePriority'></div>" +
      "<div><label>每日请求上限（空=不限）</label><input type='number' id='eDailyReq'></div>" +
      "<div><label>每日 token 上限（空=不限）</label><input type='number' id='eDailyTok'></div>" +
      "<div><label>停用</label><select id='eDisabled'><option value='0'>启用中</option><option value='1'>已停用</option></select></div></div>" +
      "<p class='muted'>密钥本身在这里改不了——填错了只能删掉重新添加。</p>" +
      "<span class='err' id='editKeyErr'></span>",
    buttons: [
      { label: "取消", cls: "ghost", handler: function () { editingKeyId = null; closeModal(); } },
      { label: "保存", handler: function () {
        var body = {
          label: document.getElementById("eLabel").value,
          priority: document.getElementById("ePriority").value,
          daily_req_limit: document.getElementById("eDailyReq").value,
          daily_tok_limit: document.getElementById("eDailyTok").value,
          disabled: document.getElementById("eDisabled").value === "1"
        };
        api("/keys/" + editingKeyId + "/update", "POST", body).then(function () { editingKeyId = null; closeModal(); loadKeys(); })
          .catch(function (e) { document.getElementById("editKeyErr").textContent = e.message; });
      } }
    ],
    onOpen: function () {
      document.getElementById("eLabel").value = k.label || "";
      document.getElementById("ePriority").value = k.priority || 100;
      document.getElementById("eDailyReq").value = k.daily_req_limit || "";
      document.getElementById("eDailyTok").value = k.daily_tok_limit || "";
      document.getElementById("eDisabled").value = k.disabled ? "1" : "0";
    }
  });
}

function esc(s) {
  if (s === null || s === undefined) return "";
  return String(s).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;").replace(/'/g, "&#39;");
}
function api(path, method, body) {
  var opt = { method: method || "GET", headers: { "content-type": "application/json" } };
  if (body) opt.body = JSON.stringify(body);
  return fetch(API_BASE + path, opt).then(function (r) {
    if (r.status === 401) { location.href = location.pathname; throw new Error("登录已过期，正在跳转登录页"); }
    return r.json().then(function (j) { if (!r.ok) throw new Error((j.error && j.error.message) || ("HTTP " + r.status)); return j; });
  });
}
function fmtTime(ts) {
  if (!ts) return "-";
  var d = new Date(ts);
  return (d.getMonth() + 1) + "/" + d.getDate() + " " + ("0" + d.getHours()).slice(-2) + ":" + ("0" + d.getMinutes()).slice(-2) + ":" + ("0" + d.getSeconds()).slice(-2);
}
function providerName(code) {
  for (var i = 0; i < PROVIDERS.length; i++) if (PROVIDERS[i].code === code) return PROVIDERS[i].name;
  return code;
}
function showTab(name) {
  currentTab = name;
  var tabs = ["overview", "keys", "presets", "playground", "logs", "gwkeys"];
  for (var i = 0; i < tabs.length; i++) {
    document.getElementById("tab-" + tabs[i]).classList.toggle("hide", tabs[i] !== name);
  }
  var btns = document.querySelectorAll(".tabs button[data-tab]");
  btns.forEach(function (b) { b.classList.toggle("on", b.getAttribute("data-tab") === name); });
  if (name === "overview") loadOverview();
  if (name === "keys") loadKeys();
  if (name === "presets") loadPresets();
  if (name === "logs") loadLogs();
  if (name === "playground") { loadPlayground(); setTimeout(pgFit, 0); setTimeout(pgFit, 350); }
  if (name === "gwkeys") loadGwKeys();
}
function fmtNum(n) { try { return Number(n).toLocaleString("en-US"); } catch (e) { return String(n); } }
function tile(num, label) {
  var isNum = typeof num === "number";
  return "<div class='tile'><b" + (isNum ? " data-n='" + num + "'" : "") + ">" + (isNum ? fmtNum(num) : esc(num)) + "</b><span>" + label + "</span></div>";
}
function animateTiles() {
  if (!window.requestAnimationFrame) return;
  document.querySelectorAll("#tab-overview [data-n]").forEach(function (el) {
    var to = parseFloat(el.getAttribute("data-n")), t0 = null;
    function step(ts) {
      if (!t0) t0 = ts;
      var p = Math.min(1, (ts - t0) / 900), e = 1 - Math.pow(1 - p, 3);
      el.textContent = fmtNum(Math.round(to * e));
      if (p < 1) requestAnimationFrame(step);
    }
    requestAnimationFrame(step);
  });
}
function setSysStat(k) {
  var led = document.getElementById("gwLed"), txt = document.getElementById("gwSysTxt");
  if (!led || !txt) return;
  var cls = "", msg = "系统正常";
  if (k.invalid > 0) { cls = "rd"; msg = "有 key 已失效"; }
  else if (k.exhausted > 0) { cls = "am"; msg = "有 key 今日用满"; }
  else if (k.cooldown > 0) { cls = "am"; msg = "有 key 冷却中"; }
  led.className = "led " + cls;
  txt.textContent = msg;
}
// 只更新顶栏状态灯与告警铃（不重绘总览页）：渠道页的测试/复位/编辑/删除都会
// 改变 key 状态，这些动作完成后统一经 loadKeys 调用本函数，避免顶栏停在旧状态
function refreshSysStat() {
  api("/overview").then(function (j) { setSysStat(j.keys); computeAlerts(j); }).catch(function () {});
}
// ---------- 总览 ----------
var ovState = { mode: "today", metric: "token", data: null };

function ovStatusText(s) { return { healthy: "可用", cooldown: "冷却中", exhausted: "今日用满", invalid: "已失效", disabled: "已停用" }[s] || s; }

function ovSparkBars(values, color) {
  var max = Math.max.apply(null, values.concat([1]));
  var w = 264, h = 58, bw = w / values.length;
  var s = "<svg width='100%' height='58' viewBox='0 0 " + w + " " + h + "' preserveAspectRatio='none'>";
  values.forEach(function (v, i) {
    var bh = Math.max(1.5, v / max * (h - 4));
    s += "<rect x='" + (i * bw + 1).toFixed(1) + "' y='" + (h - bh).toFixed(1) + "' width='" + (bw - 2).toFixed(1) + "' height='" + bh.toFixed(1) + "' rx='1.5' fill='" + color + "' opacity='.85'/>";
  });
  return s + "</svg>";
}
function ovSparkStack(hourly) {
  var max = 1;
  hourly.forEach(function (b) { var m = Math.max(b.tokIn + b.tokOut, b.tok || 0); if (m > max) max = m; });
  var w = 264, h = 58, bw = w / 24;
  var s = "<svg width='100%' height='58' viewBox='0 0 " + w + " " + h + "' preserveAspectRatio='none'>";
  hourly.forEach(function (b, i) {
    var hIn = (b.tokIn / max) * (h - 4), hOut = (b.tokOut / max) * (h - 4);
    if (hIn > 0) s += "<rect x='" + (i * bw + 1).toFixed(1) + "' y='" + (h - hIn).toFixed(1) + "' width='" + (bw - 2).toFixed(1) + "' height='" + hIn.toFixed(1) + "' fill='#818cf8' opacity='.9'/>";
    if (hOut > 0) s += "<rect x='" + (i * bw + 1).toFixed(1) + "' y='" + (h - hIn - hOut).toFixed(1) + "' width='" + (bw - 2).toFixed(1) + "' height='" + hOut.toFixed(1) + "' fill='#22d3ee' opacity='.9'/>";
    if (hIn + hOut === 0 && b.tok > 0) { var hT = (b.tok / max) * (h - 4); s += "<rect x='" + (i * bw + 1).toFixed(1) + "' y='" + (h - hT).toFixed(1) + "' width='" + (bw - 2).toFixed(1) + "' height='" + hT.toFixed(1) + "' fill='#22d3ee' opacity='.5'/>"; }
  });
  return s + "</svg>";
}
function ovDistBar(o) {
  var t = o.ok + o.e429 + o.e5xx + o.other;
  if (!t) return "<div class='muted' style='padding-top:16px'>今日暂无请求</div>";
  function seg(v, c) { return v ? "<div style='width:" + (v / t * 100).toFixed(1) + "%;background:" + c + ";box-shadow:0 0 8px " + c + "'></div>" : ""; }
  return "<div style='display:flex;height:16px;border-radius:6px;overflow:hidden;gap:2px;margin-top:12px'>" + seg(o.ok, "#34d399") + seg(o.e429, "#fbbf24") + seg(o.e5xx, "#fb7185") + seg(o.other, "#94a3b8") + "</div>" +
    "<div class='kd'>成功 " + o.ok + " · 429 " + o.e429 + " · 5xx " + o.e5xx + (o.other ? " · 其他 " + o.other : "") + "</div>";
}
function ovSparkArea(values, p95) {
  var max = Math.max.apply(null, values.concat([p95 || 0, 1]));
  var w = 264, h = 58;
  var pts = values.map(function (v, i) { return (i / Math.max(1, values.length - 1) * w).toFixed(1) + "," + (h - 4 - (v / max) * (h - 10)).toFixed(1); });
  var y95 = (h - 4 - (p95 / max) * (h - 10)).toFixed(1);
  return "<svg width='100%' height='58' viewBox='0 0 " + w + " " + h + "' preserveAspectRatio='none'>" +
    "<polygon points='0," + h + " " + pts.join(" ") + " " + w + "," + h + "' fill='rgba(251,191,36,.18)'/>" +
    "<polyline points='" + pts.join(" ") + "' fill='none' stroke='#fbbf24' stroke-width='2' style='filter:drop-shadow(0 0 5px rgba(251,191,36,.6))'/>" +
    (p95 ? "<line x1='0' y1='" + y95 + "' x2='" + w + "' y2='" + y95 + "' stroke='#fb7185' stroke-width='1' stroke-dasharray='4 3'/>" : "") + "</svg>";
}
function ovGauge(o) {
  var t = o.ok + o.e429 + o.e5xx + o.other;
  var C = 502.65; // 2π×80
  function pct(v) { return t ? Math.round(v / t * 1000) / 10 : 0; }
  function row(color, label, v) {
    return "<div class='grow'><span class='dot' style='background:" + color + "'></span><span class='gl'>" + label + "</span><span class='gv'>" + v + " 次</span><span class='gp'>" + pct(v) + "%</span></div>";
  }
  var details = "<div class='gdet'>" + row("#34d399", "成功", o.ok) + row("#fbbf24", "429 耗尽", o.e429) + row("#fb7185", "5xx 错误", o.e5xx) + (o.other ? row("#94a3b8", "其他失败", o.other) : "") + "</div>";
  /* 反应堆仪表：紫青渐变主弧 + 三层旋转刻度环 + 轨道光点，中心 SUCCESS/成功率/状态词；明细行保留 */
  var rate = t ? Math.round(o.ok / t * 1000) / 10 : 0;
  var RC = (2 * Math.PI * 78).toFixed(2);
  var off = (RC * (1 - rate / 100)).toFixed(2);
  var state = !t ? ["#7d8ea8", "● 暂无数据"] : rate >= 95 ? ["#34ffaa", "● 状态正常"] : rate >= 85 ? ["#fbbf24", "● 部分降级"] : ["#fb7185", "● 异常较多"];
  var svg = "<svg viewBox='0 0 220 220'>" +
    "<defs><linearGradient id='nxRgrad' x1='0' y1='0' x2='1' y2='1'><stop offset='0' stop-color='#8b5cff'/><stop offset='1' stop-color='#22d3ee'/></linearGradient></defs>" +
    "<circle class='nx-rc nx-spin-a' cx='110' cy='110' r='106' fill='none' stroke='rgba(139,92,255,.55)' stroke-width='1' stroke-dasharray='2 6'/>" +
    "<circle class='nx-rc nx-spin-b' cx='110' cy='110' r='96' fill='none' stroke='rgba(34,211,238,.35)' stroke-width='5' stroke-dasharray='70 26 12 26'/>" +
    "<circle cx='110' cy='110' r='78' fill='none' stroke='rgba(255,255,255,.07)' stroke-width='10'/>" +
    (t ? "<circle class='nx-glow' cx='110' cy='110' r='78' fill='none' stroke='url(#nxRgrad)' stroke-width='10' stroke-linecap='round' stroke-dasharray='" + RC + "' stroke-dashoffset='" + off + "' transform='rotate(-90 110 110)'/>" : "") +
    "<circle class='nx-rc nx-spin-d' cx='110' cy='110' r='64' fill='none' stroke='rgba(139,92,255,.5)' stroke-width='1' stroke-dasharray='1 4'/>" +
    "<g class='nx-rc nx-spin-c'><circle cx='110' cy='4' r='3.5' fill='#8b5cff' class='nx-glow'/></g>" +
    "<g class='nx-rc nx-spin-b'><circle cx='110' cy='14' r='2.5' fill='#22d3ee'/></g>" +
    "</svg>";
  return "<div class='nx-gauge'>" + svg +
    "<div class='nx-gauge-c'><div class='nx-glab'>SUCCESS</div><div class='nx-gnum'>" + (t ? rate + "%" : "—") + "</div><div class='nx-gstate' style='color:" + state[0] + "'>" + state[1] + "</div></div></div>" +
    (t ? "" : "<div class='muted' style='text-align:center;font-size:13px'>今日暂无请求</div>") + details;
}
function ovCallers(list) {
  if (!list.length) return "<span class='muted'>今日暂无调用</span>";
  var maxTok = 1;
  list.forEach(function (c) { if (c.tok > maxTok) maxTok = c.tok; });
  var s = "";
  list.forEach(function (c) {
    var pct, right;
    if (c.tokLimit) { pct = Math.min(100, Math.round(c.tok / c.tokLimit * 100)); right = fmtNum(c.tok) + " / " + fmtNum(c.tokLimit) + " tok"; }
    else { pct = Math.round(c.tok / maxTok * 100); right = fmtNum(c.tok) + " tok"; }
    var over = c.tokLimit && c.tok >= c.tokLimit;
    s += "<div class='crow'><div class='cl'><span><b>" + esc(c.label || "(未命名)") + "</b> · " + c.req + " 次</span><span>" + right + "</span></div>" +
      "<div class='cbar'><div class='cfill" + (over ? " over" : "") + "' style='width:" + Math.max(2, pct) + "%'></div></div></div>";
  });
  return s;
}
// ---------- 总览（续） ----------
function fmtTok(n) {
  if (n >= 1000000) return (n / 1000000).toFixed(2) + "M";
  if (n >= 1000) return (n / 1000).toFixed(1) + "K";
  return String(n);
}
function ovProviders(j) {
  var by = {};
  (j.keysList || []).forEach(function (x) { (by[x.provider] = by[x.provider] || []).push(x); });
  var names = Object.keys(by);
  if (!names.length) return "<span class='muted'>还没有 key</span>";
  /* 提供商节点矩阵：一格一提供商——彩色首字母块 + 信号格 + 名称 + key 数，右下今日平均延迟 */
  var palette = ["#8b5cff", "#22d3ee", "#34d399", "#f59e0b", "#fb7185", "#60a5fa", "#e879f9", "#facc15"];
  function pcolor(code) {
    if (code === "google") return "#4285f4";
    var h = 0; for (var i = 0; i < code.length; i++) h = (h * 31 + code.charCodeAt(i)) >>> 0;
    return palette[h % palette.length];
  }
  var s = "<div class='nx-pgrid'>";
  names.forEach(function (n) {
    var list = by[n], c = { healthy: 0, cooldown: 0, exhausted: 0, invalid: 0, disabled: 0 };
    list.forEach(function (x) { c[x.status] = (c[x.status] || 0) + 1; });
    var st, cls;
    if (c.invalid) { st = "失效 " + c.invalid; cls = "invalid"; }
    else if (c.exhausted) { st = "明日恢复"; cls = "exhausted"; }
    else if (c.cooldown) { st = "冷却 " + c.cooldown; cls = "cooldown"; }
    else if (c.disabled === list.length) { st = "停用"; cls = "disabled"; }
    else { st = "正常"; cls = "healthy"; }
    var col = pcolor(n), nm = providerName(n);
    var ratio = list.length ? c.healthy / list.length : 0;
    var bars = cls === "disabled" ? 0 : Math.max(1, Math.round(ratio * 4));
    var sigCol = cls === "healthy" ? "#34ffaa" : cls === "invalid" ? "#fb7185" : cls === "disabled" ? "#52525b" : "#fbbf24";
    var sig = "<span class='nx-sig'>";
    for (var b = 1; b <= 4; b++) sig += "<i style='height:" + (3 + b * 2.5) + "px" + (b <= bars ? ";background:" + sigCol : "") + "'></i>";
    sig += "</span>";
    var pl = (j.provLat || {})[n], stat, statCol;
    if (cls === "invalid") { stat = "失效"; statCol = "#fb7185"; }
    else if (cls === "disabled") { stat = "OFF"; statCol = "#71717a"; }
    else if (pl && pl.lat) { stat = pl.lat + "ms"; statCol = cls === "healthy" ? "#34ffaa" : "#fbbf24"; }
    else { stat = st; statCol = cls === "healthy" ? "#34ffaa" : "#fbbf24"; }
    var meta = list.length + " 把 key · " + c.healthy + " 可用";
    if (c.cooldown) meta += " · " + c.cooldown + " 冷却";
    if (c.exhausted) meta += " · " + c.exhausted + " 满额";
    var online = cls === "healthy" || cls === "cooldown" || cls === "exhausted";
    s += "<div class='nx-ptile'" + (online ? " style='border-color:" + col + "55;box-shadow:0 0 22px -10px " + col + "'" : "") + ">" +
      "<div class='nx-ptop'><span class='nx-pava' style='background:" + col + ";box-shadow:0 0 12px " + col + "88'>" + esc((nm || "?").slice(0, 1).toUpperCase()) + "</span>" + sig + "</div>" +
      "<div class='nx-pname' title='" + esc(nm) + "'>" + esc(nm) + "</div>" +
      "<div class='nx-pbot'><span class='nx-pmeta'>" + meta + "</span><span class='nx-pstat' style='color:" + statCol + "'>" + stat + "</span></div></div>";
  });
  return s + "</div>";
}
function ovMainChart() {
  var j = ovState.data; if (!j) return;
  var box = document.getElementById("ovMainBox"); if (!box) return;
  var isToday = ovState.mode === "today", isTok = ovState.metric === "token";
  var items = isToday
    ? j.hourly.map(function (b) { return { label: (b.h < 10 ? "0" : "") + b.h + ":00", req: b.req, tokIn: b.tokIn, tokOut: b.tokOut, tok: b.tok }; })
    : j.days.map(function (d) { return { label: d.d, req: d.req, tokIn: 0, tokOut: 0, tok: d.tok }; });
  var W = 720, H = 252, padL = 8, padR = 8, padT = 14, padB = 22, iw = W - padL - padR, ih = H - padT - padB;
  var series = [];
  if (isTok && isToday) {
    series.push({ key: "tokIn", color: "#818cf8", fill: "url(#ovA1)" });
    series.push({ key: "tokOut", color: "#22d3ee", fill: "url(#ovA2)" });
  } else if (isTok) {
    series.push({ key: "tok", color: "#22d3ee", fill: "url(#ovA2)" });
  } else {
    series.push({ key: "req", color: "#22d3ee", fill: "url(#ovA2)" });
  }
  var max = 1;
  items.forEach(function (it) { series.forEach(function (sr) { if (it[sr.key] > max) max = it[sr.key]; }); });
  var n = items.length, step = iw / n;
  function X(i) { return padL + step * i + step / 2; }
  function Y(v) { return padT + ih - v / max * ih; }
  function smooth(pts) {
    if (!pts.length) return "";
    var d = "M" + pts[0][0].toFixed(1) + "," + pts[0][1].toFixed(1);
    for (var i = 0; i < pts.length - 1; i++) {
      var p0 = pts[Math.max(0, i - 1)], p1 = pts[i], p2 = pts[i + 1], p3 = pts[Math.min(pts.length - 1, i + 2)];
      d += "C" + (p1[0] + (p2[0] - p0[0]) / 6).toFixed(1) + "," + (p1[1] + (p2[1] - p0[1]) / 6).toFixed(1) + " " + (p2[0] - (p3[0] - p1[0]) / 6).toFixed(1) + "," + (p2[1] - (p3[1] - p1[1]) / 6).toFixed(1) + " " + p2[0].toFixed(1) + "," + p2[1].toFixed(1);
    }
    return d;
  }
  var s = "<svg width='100%' height='100%' viewBox='0 0 " + W + " " + H + "' preserveAspectRatio='none' style='display:block'>";
  s += "<defs><linearGradient id='ovA1' x1='0' y1='0' x2='0' y2='1'><stop offset='0' stop-color='#818cf8' stop-opacity='.38'/><stop offset='1' stop-color='#818cf8' stop-opacity='.02'/></linearGradient>" +
    "<linearGradient id='ovA2' x1='0' y1='0' x2='0' y2='1'><stop offset='0' stop-color='#22d3ee' stop-opacity='.34'/><stop offset='1' stop-color='#22d3ee' stop-opacity='.02'/></linearGradient>" +
    "<filter id='ovGlow' x='-40%' y='-40%' width='180%' height='180%'><feGaussianBlur stdDeviation='3.2' result='b'/><feMerge><feMergeNode in='b'/><feMergeNode in='SourceGraphic'/></feMerge></filter></defs>";
  for (var g = 0; g < 4; g++) { var gy = padT + ih * g / 3; s += "<line x1='" + padL + "' y1='" + gy.toFixed(1) + "' x2='" + (W - padR) + "' y2='" + gy.toFixed(1) + "' stroke='rgba(148,163,184,.13)' stroke-dasharray='3 4'/>"; }
  series.forEach(function (sr) {
    var pts = items.map(function (it, i) { return [X(i), Y(it[sr.key])]; });
    var line = smooth(pts);
    if (!line) return;
    var area = line + "L" + pts[pts.length - 1][0].toFixed(1) + "," + (padT + ih).toFixed(1) + "L" + pts[0][0].toFixed(1) + "," + (padT + ih).toFixed(1) + "Z";
    s += "<path d='" + area + "' fill='" + sr.fill + "'/>";
    s += "<path d='" + line + "' fill='none' stroke='" + sr.color + "' stroke-width='2.2' stroke-linejoin='round' stroke-linecap='round' filter='url(#ovGlow)'/>";
  });
  items.forEach(function (it, i) {
    if (isToday ? (i % 4 === 0 || i === 23) : true) s += "<text x='" + X(i).toFixed(1) + "' y='" + (H - 6) + "' text-anchor='middle' fill='#7d8ea8' font-size='9.5' font-family='ui-monospace,Menlo,Consolas,monospace'>" + it.label + "</text>";
  });
  s += "<g id='ovHover' style='display:none'><line id='ovGuide' y1='" + padT + "' y2='" + (padT + ih) + "' stroke='rgba(148,163,184,.45)' stroke-dasharray='3 3'/>" +
    series.map(function (sr, si) { return "<circle id='ovDot" + si + "' r='4' fill='" + sr.color + "' stroke='#0a1122' stroke-width='1.6'/>"; }).join("") + "</g>";
  items.forEach(function (it, i) {
    s += "<rect class='ovbar' data-i='" + i + "' x='" + (padL + step * i).toFixed(1) + "' y='" + padT + "' width='" + step.toFixed(1) + "' height='" + ih + "' fill='transparent'/>";
  });
  s += "</svg>";
  box.innerHTML = s;
  var tip = document.getElementById("ovTip");
  var wrap = document.getElementById("ovChartWrap");
  var hover = document.getElementById("ovHover");
  box.querySelectorAll(".ovbar").forEach(function (r) {
    r.addEventListener("mousemove", function (ev) {
      var i = parseInt(r.getAttribute("data-i"), 10);
      var it = items[i];
      if (!it || !tip || !wrap) return;
      tip.innerHTML = "<b>" + it.label + "</b><br>请求 " + fmtNum(it.req) + " 次<br>Token " + fmtNum(it.tok) + (isToday && isTok ? "（入 " + fmtNum(it.tokIn) + " / 出 " + fmtNum(it.tokOut) + "）" : "");
      var rect = wrap.getBoundingClientRect();
      tip.style.display = "block";
      tip.style.left = Math.min(rect.width - 180, Math.max(0, ev.clientX - rect.left + 12)) + "px";
      tip.style.top = Math.max(0, ev.clientY - rect.top - 12) + "px";
      if (hover) {
        hover.setAttribute("style", "");
        var guide = document.getElementById("ovGuide");
        if (guide) { guide.setAttribute("x1", X(i)); guide.setAttribute("x2", X(i)); }
        series.forEach(function (sr, si) {
          var dot = document.getElementById("ovDot" + si);
          if (dot) { dot.setAttribute("cx", X(i)); dot.setAttribute("cy", Y(it[sr.key])); }
        });
      }
    });
    r.addEventListener("mouseleave", function () {
      if (tip) tip.style.display = "none";
      if (hover) hover.setAttribute("style", "display:none");
    });
  });
}
function ovWireSeg() {
  [["ovSegMode", "mode"], ["ovSegMetric", "metric"]].forEach(function (pair) {
    var seg = document.getElementById(pair[0]); if (!seg) return;
    seg.querySelectorAll("button").forEach(function (b) {
      b.addEventListener("click", function () {
        seg.querySelectorAll("button").forEach(function (x) { x.classList.remove("on"); });
        b.classList.add("on");
        ovState[pair[1]] = b.getAttribute("data-m");
        var t = document.getElementById("ovMainTitle");
        if (t) t.textContent = (ovState.mode === "today" ? (ovState.metric === "token" ? "今日 TOKEN · 按小时" : "今日请求 · 按小时") : (ovState.metric === "token" ? "近 7 天 TOKEN" : "近 7 天请求"));
        ovMainChart();
      });
    });
  });
}
function renderOverview(j) {
  var tl = j.todayLog, o = j.outcomes;
  var total = o.ok + o.e429 + o.e5xx + o.other;
  var rate = total ? Math.round(o.ok / total * 1000) / 10 : 0;
  var reqVals = j.hourly.map(function (b) { return b.req; });
  var latVals = j.hourly.map(function (b) { return b.lat; });
  var sumIn = 0, sumOut = 0;
  j.hourly.forEach(function (b) { sumIn += b.tokIn; sumOut += b.tokOut; });
  var yReq = j.days && j.days[5] ? j.days[5].req : 0;
  var chg = yReq > 0 ? (tl.requests - yReq) / yReq * 100 : null;
  var fail = total - o.ok;
  var keySub = "全部可用";
  if (!j.keys.total) keySub = "还没有 key";
  else if (j.keys.cooldown || j.keys.exhausted || j.keys.invalid) {
    keySub = [j.keys.cooldown ? j.keys.cooldown + " 把冷却中" : "", j.keys.exhausted ? j.keys.exhausted + " 把用满" : "", j.keys.invalid ? j.keys.invalid + " 把失效" : ""].filter(Boolean).join(" · ");
  }
  var dots = (j.keysList || []).map(function (x) { return "<span class='kdot " + x.status + "' title='" + esc(providerName(x.provider) + " / " + (x.label || "") + " · " + ovStatusText(x.status)) + "'></span>"; }).join("");
  var el = document.getElementById("tab-overview");
  el.innerHTML =
    "<div class='ov-top'>" +
    "<div class='ov-top-globe'>" +
    "<div class='card ov-card nx-globe-card'><div class='ov-head'><div><div class='nx-ovlab'>GLOBAL TRAFFIC</div><span class='ph'>全球流量拓扑</span></div><span class='sp'></span><span class='nx-live'><span class='nx-livedot'></span>LIVE</span><span class='kd' style='color:#71717a;font-size:11px'>真实日志驱动 · 青 = 成功 · 红 = 失败 · 拖动旋转</span></div><div class='nx-globe-wrap'><canvas id='nxGlobe'></canvas></div><div class='nx-gstats'><div class='nx-gstat'><div class='nx-gslab'>涉及提供商</div><div class='nx-gsval' id='gbProviders'>—</div></div><div class='nx-gstat'><div class='nx-gslab'>可用渠道节点</div><div class='nx-gsval' id='gbKeys'>—</div></div><div class='nx-gstat'><div class='nx-gslab'>近期成功率</div><div class='nx-gsval' id='gbRate'>—</div></div></div></div>" +
    "</div>" +
    "<div class='ov-top-side'>" +
    "<div class='ov-kpis ov-kpis-side'>" +
    "<div class='kpi'><div class='kl'><span class='kic'>↯</span>今日请求</div><div class='knote'>按小时柱状图</div><div class='kn' data-n='" + tl.requests + "'>0</div><div class='ks'>" + (chg === null ? "昨日无数据" : "较昨日 <b>" + (chg >= 0 ? "▲ " : "▼ ") + Math.abs(chg).toFixed(1) + "%</b>") + " · 失败 " + fail + " 次</div><div class='kc'>" + ovSparkBars(reqVals, "#22d3ee") + "</div></div>" +
    "<div class='kpi'><div class='kl'><span class='kic'>▦</span>今日 TOKEN</div><div class='knote'><span>紫=输入</span> <span>青=输出（堆叠）</span></div><div class='kn' data-n='" + tl.tokens + "'>0</div><div class='ks'>输入 " + fmtTok(sumIn) + " · 输出 " + fmtTok(sumOut) + "</div><div class='kc'>" + ovSparkStack(j.hourly) + "</div></div>" +
    "<div class='kpi'><div class='kl'><span class='kic'>⬢</span>KEY 健康</div><div class='knote'><span>绿=可用</span> <span>黄=冷却</span> <span>橙=用满</span> <span>红=失效</span></div><div class='kn'>" + j.keys.healthy + "<small> / " + j.keys.total + " 可用</small></div><div class='ks'>" + keySub + "</div><div class='kc'><div class='kdots' style='margin-top:12px'>" + (dots || "<span class='muted'>还没有 key</span>") + "</div></div></div>" +
    "<div class='kpi'><div class='kl'><span class='kic'>◔</span>平均延迟</div><div class='knote'><span>面积走势</span> <span>红虚线 = P95</span></div><div class='kn'>" + (j.latency.avg ? (j.latency.avg / 1000).toFixed(2) : "0") + "<small> s</small></div><div class='ks'>P95 " + (j.latency.p95 / 1000).toFixed(2) + "s</div><div class='kc'>" + ovSparkArea(latVals, j.latency.p95) + "</div></div>" +
    "</div>" +
    "<div class='card ov-card chart-flex'><div class='ov-head'><span class='ph' id='ovMainTitle'>" + (ovState.mode === "today" ? (ovState.metric === "token" ? "今日 TOKEN · 按小时" : "今日请求 · 按小时") : (ovState.metric === "token" ? "近 7 天 TOKEN" : "近 7 天请求")) + "</span><span class='sp'></span>" +
    "<span class='seg' id='ovSegMode'><button data-m='today'" + (ovState.mode === "today" ? " class='on'" : "") + ">今日</button><button data-m='days'" + (ovState.mode === "days" ? " class='on'" : "") + ">近 7 天</button></span>" +
    "<span class='seg' id='ovSegMetric'><button data-m='token'" + (ovState.metric === "token" ? " class='on'" : "") + ">Token</button><button data-m='req'" + (ovState.metric === "req" ? " class='on'" : "") + ">请求</button></span></div>" +
    "<div class='ov-chart' id='ovChartWrap'><div id='ovMainBox'></div><div class='ov-tip' id='ovTip'></div></div>" +
    "<div class='kd' style='color:#7d8ea8;font-size:11px;font-family:ui-monospace,Menlo,Consolas,monospace;margin-top:6px'>面积线（Token 模式：紫=输入 青=输出）· 悬停看明细</div></div>" +
    "</div>" +
    "</div>" +
    "<div class='ov-bento'>" +
    "<div class='card ov-card'><div class='ov-head'><span class='ph'>提供商状态</span></div><div class='nx-scroll'>" + ovProviders(j) + "</div></div>" +
    "<div class='ov-bento-mid'>" +
    "<div class='card ov-card'><div class='ov-head'><span class='ph'>按模型用量 · 今日</span></div><div class='nx-scroll'>" + ovBreakdown(j.byModel) + "</div></div>" +
    "<div class='card ov-card'><div class='ov-head'><span class='ph'>按模型矩阵用量 · 今日</span></div><div class='nx-scroll'>" + ovBreakdown(j.byPreset) + "</div></div>" +
    "</div>" +
    "<div class='card ov-card'><div class='ov-head'><span class='ph'>结果分布 · 今日</span></div><div id='ovGauge'>" + ovGauge(o) + "</div></div>" +
    "</div>" +
    "<div class='ov-bento2'>" +
    "<div class='ov-bento2-main'>" +
    "<div id='ovRecentSlot'></div>" +
    "</div>" +
    "<div class='ov-bento2-side'>" +
    "<div class='card ov-card'><div class='ov-head'><span class='ph'>调用者用量 · 今日</span></div><div class='nx-scroll' style='max-height:320px'>" + ovCallers(j.callers) + "</div></div>" +
    "<div class='card ov-card'><div class='ov-head'><span class='ph'>调用代码</span><span class='sp'></span><button class='btn ghost sm' id='ovCodeCopy'>复制代码</button></div>" +
    "<div class='muted' style='font-size:12px;margin-bottom:9px'>把示例里的网关密钥换成你自己的，即可调用本网关 · 模型矩阵 <b style='color:#c6d4ea' id='ovCodePresetName'>" + esc(ovCodePresetName) + "</b></div>" +
    "<span class='seg' id='ovCodeSeg'><button data-m='curl'" + (ovCodeLang === "curl" ? " class='on'" : "") + ">cURL</button><button data-m='python'" + (ovCodeLang === "python" ? " class='on'" : "") + ">Python</button><button data-m='node'" + (ovCodeLang === "node" ? " class='on'" : "") + ">Node.js</button></span>" +
    "<pre class='codeblk' id='ovCodePre' style='margin-top:10px;white-space:pre-wrap;word-break:break-all'>" + esc(logCode({ preset: ovCodePresetName }, ovCodeLang)) + "</pre></div>" +
    "</div>" +
    "</div>";
  /* 最近请求卡为常驻节点——总览每 30 秒重渲染时只把同一个卡片
     节点挪进新布局，不销毁重建，卡片本体不再闪；日志内容单独平滑刷新 */
  var rSlot = document.getElementById("ovRecentSlot");
  if (rSlot) {
    if (!window.__ovRecentCard) {
      var rc = document.createElement("div");
      rc.className = "card ov-card";
      rc.innerHTML = "<div class='ov-head'><span class='ph'>最近请求</span><span class='sp'></span><button class='btn ghost sm' onclick='showTab(\"logs\")'>全部日志</button></div><div class='ov-logs' id='ovLogs'><span class='muted'>加载中…</span></div>";
      window.__ovRecentCard = rc;
    }
    rSlot.replaceWith(window.__ovRecentCard);
  }
  computeAlerts(j);
  animateTiles();
  ovWireSeg();
  ovWireCode();
  ovMainChart();
  if (window.nxGlobeRender) nxGlobeRender(j);
  api("/logs").then(function (lj) {
    var box = document.getElementById("ovLogs"); if (!box) return;
    var rows = (lj.logs || []).slice(0, 8);
    var s;
    if (!rows.length) { s = "<span class='muted'>暂无日志</span>"; }
    else {
      s = "<table><tr><th>时间</th><th>调用者</th><th>走向</th><th>结果</th></tr>";
      rows.forEach(function (l) {
        var d = new Date(l.ts);
        var hh = ("0" + d.getHours()).slice(-2) + ":" + ("0" + d.getMinutes()).slice(-2) + ":" + ("0" + d.getSeconds()).slice(-2);
        s += "<tr><td>" + hh + "</td><td>" + esc(l.gw_label || "—") + "</td><td>" + esc((l.preset || "") + (l.model ? " → " + l.model : "")) + "</td><td>" + (l.ok ? "<span class='chip healthy'>成功</span>" : "<span class='chip invalid'>失败 " + (l.http_status || "") + "</span>") + (l.total_tokens ? " " + fmtNum(l.total_tokens) : "") + "</td></tr>";
      });
      s += "</table>";
    }
    if (s === box.__lastHtml) return; // 内容没变就完全不动，零闪烁
    box.__lastHtml = s;
    if (!box.__filled) { box.__filled = 1; box.innerHTML = s; return; }
    box.style.transition = "opacity .3s ease";
    box.style.opacity = "0.35";
    setTimeout(function () { if (box.isConnected) { box.innerHTML = s; box.style.opacity = "1"; } }, 170);
  }).catch(function () {});
}
var ovCodeLang = "curl", ovCodePresetName = "chat", ovCodePresetTried = false;
function ovWireCode() {
  var seg = document.getElementById("ovCodeSeg"); if (!seg) return;
  function applyPreset(nm) {
    if (!nm || nm === ovCodePresetName) return;
    ovCodePresetName = nm;
    var a = document.getElementById("ovCodePresetName"), b = document.getElementById("ovCodePre");
    if (a) a.textContent = nm;
    if (b) b.textContent = logCode({ preset: nm }, ovCodeLang);
  }
  seg.querySelectorAll("button").forEach(function (btn) {
    btn.onclick = function () {
      ovCodeLang = btn.getAttribute("data-m");
      seg.querySelectorAll("button").forEach(function (x) { x.classList.toggle("on", x === btn); });
      document.getElementById("ovCodePre").textContent = logCode({ preset: ovCodePresetName }, ovCodeLang);
    };
  });
  var cp = document.getElementById("ovCodeCopy");
  if (cp) cp.onclick = function () {
    var t = logCode({ preset: ovCodePresetName }, ovCodeLang);
    function done() { cp.textContent = "✓ 已复制"; setTimeout(function () { cp.textContent = "复制代码"; }, 1600); }
    function fallback() {
      var ta = document.createElement("textarea");
      ta.value = t; ta.style.position = "fixed"; ta.style.opacity = "0";
      document.body.appendChild(ta); ta.select();
      try { document.execCommand("copy"); done(); } catch (e) {}
      document.body.removeChild(ta);
    }
    if (navigator.clipboard && navigator.clipboard.writeText) navigator.clipboard.writeText(t).then(done).catch(fallback);
    else fallback();
  };
  if (!ovCodePresetTried) {
    ovCodePresetTried = true;
    if (PRESETS.length) applyPreset(PRESETS[0].name);
    else api("/presets").then(function (j) { if (j.presets && j.presets[0]) applyPreset(j.presets[0].name); }).catch(function () {});
  }
}
function loadOverview() {
  if (!window.__ovTimer) {
    window.__ovTimer = setInterval(function () {
      var el = document.getElementById("tab-overview");
      if (el && !el.classList.contains("hide")) loadOverview();
    }, 30000);
  }
  api("/overview").then(function (j) {
    ovState.data = j;
    setSysStat(j.keys);
    renderOverview(j);
  }).catch(function (e) { document.getElementById("tab-overview").textContent = "加载失败：" + e.message; });
}

function renderProviders() {
  var cp = document.getElementById("cpList");
  if (!cp) return;
  var customs = PROVIDERS.filter(function (p) { return p.custom; });
  if (!customs.length) { cp.innerHTML = "<span class='muted'>还没有自定义提供商</span>"; return; }
  var html = "<table><tr><th>名称</th><th>接口地址</th><th></th></tr>";
  customs.forEach(function (p) {
    html += "<tr><td>" + esc(p.name) + "</td><td>" + esc(p.base) + "</td><td><button class='btn danger sm' onclick='delCp(" + p.id + ")'>删除</button></td></tr>";
  });
  cp.innerHTML = html + "</table>";
}
function delCp(id) {
  var p = null;
  PROVIDERS.forEach(function (x) { if (x.custom && x.id === id) p = x; });
  gwConfirm({ title: "删除自定义提供商", text: "删除提供商「" + (p ? p.name : id) + "」？它名下如果还有 key，要先把 key 删光才能删掉它。", okLabel: "删除" }).then(function (yes) {
    if (!yes) return;
    api("/providers/c" + id, "DELETE").then(function () { loadProviders(); }).catch(function (e) { gwAlert(e.message); });
  });
}
function loadProviders() {
  return api("/providers").then(function (j) { PROVIDERS = j.providers; renderProviders(); }).catch(function () {});
}

function gwTickClock() {
  var el = document.getElementById("gwClock");
  if (!el) return;
  var d = new Date();
  el.textContent = ("0" + d.getHours()).slice(-2) + ":" + ("0" + d.getMinutes()).slice(-2) + ":" + ("0" + d.getSeconds()).slice(-2);
}
gwTickClock();
setInterval(gwTickClock, 1000);

// 冷却倒计时：每秒就地刷新徽章里的剩余秒数；归零后自动重拉一次列表拿最新状态
setInterval(function () {
  var nodes = document.querySelectorAll(".chip[data-until]");
  var anyExpired = false;
  nodes.forEach(function (el) {
    var left = Math.round((parseInt(el.getAttribute("data-until"), 10) - Date.now()) / 1000);
    var span = el.querySelector(".cd-left");
    if (left <= 0) { anyExpired = true; if (span) span.textContent = "0"; }
    else if (span) span.textContent = left;
  });
  if (anyExpired && !window.__cdReloading) {
    window.__cdReloading = true;
    setTimeout(function () { window.__cdReloading = false; if (currentTab === "keys") loadKeys(); else if (currentTab === "presets") loadPresets(); }, 1200);
  }
}, 1000);

function modelChipsHtml(k) {
  if (!k.modelCooldowns || !k.modelCooldowns.length) return "";
  var html = "";
  k.modelCooldowns.forEach(function (mc) {
    html += "<div style='margin-top:4px'><span class='chip mcd' data-until='" + (Date.now() + mc.secondsLeft * 1000) + "'>" + esc(mc.model) + " 冷却 <span class='cd-left'>" + mc.secondsLeft + "</span>s</span></div>";
  });
  return html;
}
function chCard(k) {
  var prov = null;
  PROVIDERS.forEach(function (p) { if (p.code === k.provider) prov = p; });
  var base = prov ? (prov.base || "") : "";
  if (base.indexOf("{account}") >= 0) base = base.replace("{account}", "…");
  var letter = (providerName(k.provider) || "?").replace(/（.*?）/g, "").charAt(0).toUpperCase();
  var models = parseModels(k.models || "");
  var chips = models.length ? models.map(function (m) { return "<span class='ch-chip'>" + esc(m) + "</span>"; }).join("") : "<span class='muted' style='font-size:12px'>全部模型（未限定）</span>";
  var lat = k.avg_latency_ms ? "<span style='color:" + (k.avg_latency_ms < 800 ? "#34d399" : "#fbbf24") + "'>" + k.avg_latency_ms + " ms</span>" : "<span class='muted'>暂无数据</span>";
  var statusChip = "<span class='chip " + k.status + "'" + (k.status === "cooldown" && k.secondsLeft ? " data-until='" + (Date.now() + k.secondsLeft * 1000) + "'" : "") + ">" + esc(k.statusLabel) + (k.status === "cooldown" && k.secondsLeft ? "（<span class='cd-left'>" + k.secondsLeft + "</span>s）" : "") + "</span>";
  return "<div class='ch-card'>" +
    "<div class='ch-top'><span class='ch-av'>" + esc(letter) + "</span>" +
    "<div><b>" + esc(k.label || providerName(k.provider)) + "</b><div class='muted' style='font-size:12px'>" + esc(providerName(k.provider)) + "</div></div>" +
    "<span style='margin-left:auto'><input type='checkbox' class='gw-switch ch-switch' data-kid='" + k.id + "'" + (k.disabled ? "" : " checked") + "></span></div>" +
    "<div class='ch-rows'>" +
    "<div><span>Base URL</span><span class='ch-v mono'>" + esc(base || "—") + "</span></div>" +
    "<div><span>API Key</span><span class='ch-v mono'>" + esc(k.masked) + "</span></div>" +
    "<div><span>优先级</span><span class='ch-v'>" + (k.priority || 100) + "</span></div>" +
    "<div><span>今日用量</span><span class='ch-v'>" + k.day_req_used + " 次 · " + fmtNum(k.day_tok_used) + " tok</span></div>" +
    "<div><span>响应延迟</span><span class='ch-v'>" + lat + "</span></div>" +
    "<div><span>状态</span><span class='ch-v'>" + statusChip + "</span></div>" +
    "</div>" +
    (k.last_error ? "<div class='err' style='font-size:12px'>" + esc(k.last_error) + "</div>" : "") +
    modelChipsHtml(k) +
    "<div class='ch-models'>" + chips + "</div>" +
    "<div class='ch-btns'><button class='btn ghost sm' data-act='probe' data-kid='" + k.id + "'>测试</button><button class='btn ghost sm' data-act='reset' data-kid='" + k.id + "'>复位</button><button class='btn ghost sm' data-act='edit' data-kid='" + k.id + "'>编辑</button><button class='btn danger sm' data-act='del' data-kid='" + k.id + "'>删除</button></div>" +
    "</div>";
}
function loadKeys() {
  api("/keys").then(function (j) {
    KEYS = j.keys;
    refreshSysStat();
    var enabled = KEYS.filter(function (x) { return !x.disabled; });
    var healthy = enabled.filter(function (x) { return x.status === "healthy"; }).length;
    var lats = [];
    KEYS.forEach(function (x) { if (x.avg_latency_ms) lats.push(x.avg_latency_ms); });
    var avgLat = lats.length ? Math.round(lats.reduce(function (a, b) { return a + b; }, 0) / lats.length) : null;
    document.getElementById("chStats").innerHTML =
      gwStat("🔌", "rgba(99,102,241,.18)", "渠道节点总数", KEYS.length) +
      gwStat("✅", "rgba(52,211,153,.15)", "已启用", enabled.length) +
      gwStat("💚", "rgba(244,114,182,.13)", "健康渠道节点", healthy + " / " + enabled.length) +
      gwStat("⏱", "rgba(245,158,11,.14)", "平均延迟", avgLat ? avgLat + " ms" : "—");
    var host = document.getElementById("keyList");
    if (!KEYS.length) { host.innerHTML = "<div class='card muted'>还没有渠道节点，点右上角「添加渠道节点」加第一个。</div>"; return; }
    host.innerHTML = "<div class='ch-grid'>" + KEYS.map(chCard).join("") + "</div>";
    host.querySelectorAll(".ch-switch").forEach(function (sw) {
      sw.addEventListener("change", function () {
        api("/keys/" + sw.getAttribute("data-kid") + "/update", "POST", { disabled: !sw.checked }).then(function () { loadKeys(); }).catch(function (e) { gwAlert(e.message); loadKeys(); });
      });
    });
    host.querySelectorAll("[data-act]").forEach(function (b) {
      b.addEventListener("click", function () {
        var id = parseInt(b.getAttribute("data-kid"), 10), act = b.getAttribute("data-act");
        if (act === "probe") probeKey(id);
        else if (act === "reset") resetKey(id);
        else if (act === "edit") editKey(id);
        else if (act === "del") delKey(id);
      });
    });
  }).catch(function (e) { document.getElementById("keyList").textContent = "加载失败：" + e.message; });
}
function probeAllKeys() {
  var btn = document.getElementById("probeAllBtn");
  var ids = KEYS.map(function (k) { return k.id; });
  if (!ids.length) { gwAlert("还没有渠道节点可测试"); return; }
  btn.disabled = true;
  var i = 0, okN = 0;
  function next() {
    if (i >= ids.length) { btn.disabled = false; btn.textContent = "全部测试"; gwAlert("全部测试完成：" + okN + " / " + ids.length + " 把 key 探活通过（HTTP 200）"); loadKeys(); return; }
    btn.textContent = "测试中 " + (i + 1) + " / " + ids.length + "…";
    api("/keys/" + ids[i] + "/probe", "POST", {}).then(function (j) { if (j.httpStatus === 200) okN++; i++; next(); }).catch(function () { i++; next(); });
  }
  next();
}
function probeKey(id) {
  api("/keys/" + id + "/probe", "POST", {}).then(function (j) { gwAlert((j.verdict || ("HTTP " + j.httpStatus)) + (j.ms !== undefined && j.ms !== null ? "（" + j.ms + " ms）" : "")); loadKeys(); }).catch(function (e) { gwAlert(e.message); });
}
function resetKey(id) {
  api("/keys/" + id + "/reset", "POST", {}).then(function () { loadKeys(); }).catch(function (e) { gwAlert(e.message); });
}
function delKey(id) {
  var k = null;
  KEYS.forEach(function (x) { if (x.id === id) k = x; });
  gwConfirm({ title: "删除 key", text: "删除这把 key（" + (k ? providerName(k.provider) + " / " + (k.label || "无备注") : id) + "）？删了就没了，用到它的模型矩阵分支会立刻少一条路。", okLabel: "删除" }).then(function (yes) {
    if (!yes) return;
    api("/keys/" + id + "/delete", "POST", {}).then(function () {
      // 自定义提供商的最后一个渠道删掉后，顺手清掉这个提供商（被预设用着时后端会拦下，那就留着）
      if (k && k.provider && k.provider.charAt(0) === "c" && !KEYS.some(function (x) { return x.id !== id && x.provider === k.provider; })) {
        api("/providers/" + k.provider, "DELETE").then(function () { loadProviders(); }).catch(function () {}).then(function () { loadKeys(); });
      } else loadKeys();
    }).catch(function (e) { gwAlert(e.message); });
  });
}
function editKey(id) {
  var k = null;
  KEYS.forEach(function (x) { if (x.id === id) k = x; });
  if (!k) return;
  openChannelModal(k);
}

function branchRowHtml(b) {
  var opts = "";
  PROVIDERS.forEach(function (p) {
    opts += "<option value='" + p.code + "'" + (b && b.provider === p.code ? " selected" : "") + ">" + esc(p.name) + "</option>";
  });
  var code = (b && b.provider) || (PROVIDERS.length ? PROVIDERS[0].code : "");
  return "<select class='bProvider'>" + opts + "</select>" +
    "<input type='text' class='bModel' list='ms-" + code + "' placeholder='上游模型名，可打字也可从常用里选' value='" + (b ? esc(b.model) : "") + "'>" +
    "<input type='number' class='bWeight' placeholder='权重' value='" + (b && b.weight ? b.weight : 1) + "'>" +
    "<span style='display:flex;gap:4px;white-space:nowrap'>" +
    "<button class='btn ghost sm' type='button' title='上移' onclick='branchMove(this,-1)'>↑</button>" +
    "<button class='btn ghost sm' type='button' title='下移' onclick='branchMove(this,1)'>↓</button>" +
    "<button class='btn danger sm' type='button' onclick='branchDel(this)'>删</button></span>";
}
function addBranchRow(b) {
  var div = document.createElement("div");
  div.className = "branch-row";
  div.innerHTML = branchRowHtml(b || null);
  document.getElementById("branchRows").appendChild(div);
  var sel = div.querySelector(".bProvider");
  var mi = div.querySelector(".bModel");
  if (sel && mi) sel.addEventListener("change", function () { mi.setAttribute("list", "ms-" + sel.value); });
}
function branchMove(btn, dir) {
  var row = btn.closest(".branch-row");
  if (!row || !row.parentNode) return;
  if (dir < 0) { var prev = row.previousElementSibling; if (prev) row.parentNode.insertBefore(row, prev); }
  else { var next = row.nextElementSibling; if (next) row.parentNode.insertBefore(next, row); }
}
function branchDel(btn) { var row = btn.closest(".branch-row"); if (row) row.remove(); }
function collectBranches() {
  var rows = document.querySelectorAll("#branchRows .branch-row");
  var out = [];
  rows.forEach(function (r) {
    var model = r.querySelector(".bModel").value.trim();
    if (!model) return;
    out.push({ provider: r.querySelector(".bProvider").value, model: model, weight: parseFloat(r.querySelector(".bWeight").value) || 1 });
  });
  return out;
}
function loadPresets() {
  api("/presets").then(function (j) {
    PRESETS = j.presets;
    var html;
    if (!PRESETS.length) html = "<div class='card muted'>还没有模型矩阵，先在上面建一个</div>";
    else {
      html = "<div class='ch-grid'>";
      PRESETS.forEach(function (p) {
        var brs = p.branches.map(function (b, bi) {
          return "<div class='nx-branch'><span class='nx-bseq'>" + (bi + 1) + "</span><span class='nx-bprov'>" + esc(providerName(b.provider)) + "</span><span class='nx-barrow'>→</span><span class='nx-bmodel'>" + esc(b.model) + "</span>" + (p.mode === "weighted" ? "<span class='nx-bw'>权重 " + (b.weight || 1) + "</span>" : "") + branchChip((p.branchStatus || [])[bi]) + "</div>";
        }).join("");
        html += "<div class='ch-card nx-preset'>" +
          "<div class='nx-preset-head'><span class='nx-preset-name'>" + esc(p.name) + "</span><span class='nx-preset-badge'>" + (p.mode === "weighted" ? "按权重分流" : "顺序回退") + " · " + (p.kind === "embedding" ? "向量" : "对话") + "</span></div>" +
          "<div class='nx-preset-branches'>" + brs + "</div>" +
          "<div class='nx-preset-foot'><button class='btn ghost sm' onclick='editPreset(" + p.id + ")'>编辑</button><button class='btn danger sm' onclick='delPreset(" + p.id + ")'>删除</button></div></div>";
      });
      html += "</div>";
    }
    document.getElementById("presetList").innerHTML = html;
  }).catch(function (e) { document.getElementById("presetList").textContent = "加载失败：" + e.message; });
}
function editPreset(id) {
  var p = null;
  PRESETS.forEach(function (x) { if (x.id === id) p = x; });
  if (!p) return;
  openPresetModal(p);
}
function delPreset(id) {
  var p = null;
  PRESETS.forEach(function (x) { if (x.id === id) p = x; });
  gwConfirm({ title: "删除模型矩阵", text: "删除模型矩阵「" + (p ? p.name : id) + "」？正在拿它当模型名的客户端会立刻调不通。", okLabel: "删除" }).then(function (yes) {
    if (!yes) return;
    api("/presets/" + id, "DELETE").then(function () { loadPresets(); }).catch(function (e) { gwAlert(e.message); });
  });
}
var logsCache = [];
function loadLogs() {
  api("/logs").then(function (j) {
    logsCache = j.logs || [];
    var sel = document.getElementById("logFModel");
    var cur = sel.value, seen = {};
    logsCache.forEach(function (l) { if (l.model) seen[l.model] = 1; });
    sel.innerHTML = "<option value=''>全部模型</option>" + Object.keys(seen).sort().map(function (m) { return "<option" + (m === cur ? " selected" : "") + ">" + esc(m) + "</option>"; }).join("");
    drawLogs();
  }).catch(function (e) { document.getElementById("logList").textContent = "加载失败：" + e.message; });
}
function drawLogs() {
  logRowMap = {};
  var q = (document.getElementById("logQ").value || "").trim().toLowerCase();
  var fm = document.getElementById("logFModel").value, fs = document.getElementById("logFStatus").value, ft = document.getElementById("logFTime").value;
  var dayStart = new Date(); dayStart.setHours(0, 0, 0, 0);
  var rows = logsCache.filter(function (l) {
    if (fm && l.model !== fm) return false;
    if (fs === "ok" && !l.ok) return false;
    if (fs === "fail" && l.ok) return false;
    if (fs === "e429" && !(!l.ok && l.http_status === 429)) return false;
    if (fs === "e5xx" && !(!l.ok && (l.http_status || 0) >= 500)) return false;
    if (fs === "e4xx" && !(!l.ok && (l.http_status || 0) >= 400 && (l.http_status || 0) < 500 && l.http_status !== 429)) return false;
    if (ft === "today" && l.ts < dayStart.getTime()) return false;
    if (ft === "24h" && l.ts < Date.now() - 86400000) return false;
    if (q) {
      var hay = [l.preset, l.model, l.provider, l.key_label, l.gw_label, l.note].join(" ").toLowerCase();
      if (hay.indexOf(q) < 0) return false;
    }
    return true;
  });
  var html = "<table class='log-tbl'><tr><th>时间</th><th>模型矩阵</th><th>调用者</th><th>走向</th><th>结果</th><th>延迟</th><th>备注</th></tr>";
  if (!rows.length) html += "<tr><td colspan='7' class='muted'>" + (logsCache.length ? "没有符合筛选条件的记录" : "还没有请求记录") + "</td></tr>";
  rows.forEach(function (l) {
    logRowMap[l.id] = l;
    html += "<tr class='logrow' data-lid='" + l.id + "'><td>" + fmtTime(l.ts) + "</td><td>" + esc(l.preset || "") + "</td><td>" + esc(l.gw_label || "—") + "</td><td>" + esc((l.provider || "") + (l.key_label ? " / " + l.key_label : "") + (l.model ? " → " + l.model : "")) + "</td>" +
      "<td>" + (l.ok ? "<span class='chip healthy'>成功 " + (l.http_status || "") + "</span>" : "<span class='chip invalid'>失败 " + (l.http_status || "") + "</span>") + (l.total_tokens ? " " + l.total_tokens + " tok" : "") + (l.prompt_tokens ? "（入" + l.prompt_tokens + "/出" + (l.completion_tokens || 0) + "）" : "") + "</td>" +
      "<td>" + (l.latency_ms || 0) + "ms</td><td class='muted note'>" + esc(l.note || "") + "</td></tr>";
  });
  html += "</table><div class='muted' style='margin-top:7px'>显示 " + rows.length + " / " + logsCache.length + " 条。点任意一行看详情，还能一键生成 cURL / Python / Node.js 调用代码。</div>";
  document.getElementById("logList").innerHTML = html;
  document.querySelectorAll("#logList .logrow").forEach(function (tr) {
    tr.addEventListener("click", function () { openLogDrawer(parseInt(tr.getAttribute("data-lid"), 10)); });
  });
}
var logRowMap = {};
var gwKeyRows = {};
function fmtDate(ts) { return ts ? new Date(ts).toLocaleDateString("zh-CN", { year: "numeric", month: "2-digit", day: "2-digit" }).replace(/\//g, "-") : "—"; }
function gwStat(icon, bg, label, val) {
  return "<div class='gw-stat'><span class='ic' style='background:" + bg + "'>" + icon + "</span><span><div class='lb'>" + label + "</div><div class='vl'>" + val + "</div></span></div>";
}
function loadGwKeys() {
  api("/gwkeys").then(function (j) {
    gwKeyRows = {};
    var enabled = 0, sumReq = 0, sumTok = 0;
    j.gwkeys.forEach(function (g) { if (!g.revoked && !(g.expires_at && g.expires_at <= Date.now())) enabled++; sumReq += g.total_req || 0; sumTok += g.total_tok || 0; });
    document.getElementById("gwStats").innerHTML =
      gwStat("🔑", "rgba(99,102,241,.18)", "密钥总数", j.gwkeys.length) +
      gwStat("✅", "rgba(52,211,153,.15)", "启用中", enabled) +
      gwStat("📞", "rgba(56,189,248,.14)", "累计调用", fmtNum(sumReq)) +
      gwStat("🪙", "rgba(245,158,11,.14)", "累计 Token", fmtNum(sumTok));
    var html = "<table><tr><th>名称</th><th>密钥</th><th>状态</th><th>今日额度</th><th>过期时间</th><th>累计调用</th><th>操作</th></tr>";
    if (!j.gwkeys.length) html += "<tr><td colspan='7' class='muted'>还没有额外密钥（主密钥 ADMIN_PASSWORD 一直可用）</td></tr>";
    j.gwkeys.forEach(function (g) {
      gwKeyRows[g.id] = g;
      var mask = g.key_prefix ? esc(g.key_prefix) + "••••••" : "sk-gw-••••••••";
      var quota;
      if (g.daily_req_limit) {
        var p1 = Math.min(100, Math.round((g.today_req || 0) / g.daily_req_limit * 100));
        quota = (g.today_req || 0) + " 次 / " + g.daily_req_limit + " 次<div class='gw-bar'><i class='" + (p1 >= 85 ? "hot" : "") + "' style='width:" + p1 + "%'></i></div>";
      } else if (g.daily_tok_limit) {
        var p2 = Math.min(100, Math.round((g.today_tok || 0) / g.daily_tok_limit * 100));
        quota = fmtNum(g.today_tok || 0) + " / " + fmtNum(g.daily_tok_limit) + " tok<div class='gw-bar'><i class='" + (p2 >= 85 ? "hot" : "") + "' style='width:" + p2 + "%'></i></div>";
      } else {
        quota = "<span class='muted'>不限</span><div class='muted' style='font-size:11.5px'>今日 " + (g.today_req || 0) + " 次 · " + fmtNum(g.today_tok || 0) + " tok</div>";
      }
      var expired = !!(g.expires_at && g.expires_at <= Date.now());
      var st = "<span style='display:inline-flex;align-items:center;gap:7px'><input type='checkbox' class='gw-switch' data-gid='" + g.id + "'" + (g.revoked ? "" : " checked") + ">" + (g.revoked ? "<span class='chip invalid'>已停用</span>" : (expired ? "<span class='chip invalid'>已过期</span>" : "<span class='chip healthy'>正常</span>")) + "</span>";
      html += "<tr><td><b>" + esc(g.label || "(未命名)") + "</b><div class='muted' style='font-size:11.5px'>创建于 " + fmtDate(g.created_at) + " · 模型矩阵 " + (g.presets ? esc(g.presets.replace(/,/g, "、")) : "全部") + "</div></td><td><span class='gw-key'>" + mask + "</span></td><td>" + st + "</td><td>" + quota + "</td><td>" + gwExpiryCell(g) + "</td><td>" + fmtNum(g.total_req || 0) + "<div class='muted' style='font-size:11.5px'>" + fmtNum(g.total_tok || 0) + " tok</div></td>" +
        "<td style='white-space:nowrap'><button class='btn ghost sm' onclick='openGwLimitsModal(" + g.id + ")'>设置</button> <button class='btn danger sm' onclick='delGw(" + g.id + ")'>删除</button></td></tr>";
    });
    document.getElementById("gwList").innerHTML = html + "</table>";
    document.querySelectorAll(".gw-switch").forEach(function (sw) {
      sw.addEventListener("change", function () {
        api("/gwkeys/" + sw.getAttribute("data-gid") + "/disabled", "POST", { disabled: !sw.checked }).then(function () { loadGwKeys(); }).catch(function (e) { gwAlert(e.message); loadGwKeys(); });
      });
    });
  }).catch(function (e) { document.getElementById("gwList").textContent = "加载失败：" + e.message; });
}
function delGw(id) {
  var g = gwKeyRows[id];
  gwConfirm({ title: "删除网关密钥", text: "彻底删除「" + (g ? (g.label || g.id) : id) + "」？用它的客户端会立刻不能用，累计统计也会一起清掉。只是暂时不用，可以关掉它的状态开关。", okLabel: "删除" }).then(function (yes) {
    if (!yes) return;
    api("/gwkeys/" + id + "/delete", "POST", {}).then(function () { loadGwKeys(); }).catch(function (e) { gwAlert(e.message); });
  });
}
function openGwLimitsModal(id) {
  var g = gwKeyRows[id];
  if (!g) return;
  openModal({
    title: "密钥设置：" + (g.label || (g.prefix + "…")),
    bodyHtml: "<div class='row'><div><label>每日请求上限（空=不限）</label><input type='number' id='glReq' value='" + (g.daily_req_limit || "") + "'></div><div><label>每日 Token 上限（空=不限）</label><input type='number' id='glTok' value='" + (g.daily_tok_limit || "") + "'></div></div>" +
      "<div style='margin-top:10px'><label>可用模型矩阵（不勾 = 全部模型矩阵都能用）</label><div id='glPresets' class='ck-box'>" + (PRESETS.length ? gwPresetChecksHtml(g.presets || "") : "<span class='muted'>加载中…</span>") + "</div></div>" +
      "<div style='margin-top:10px'><label>过期时间（到期自动停用；改回「永不过期」即续期）</label>" + gwExpiryHtml("gl", g.expires_at || null) + "</div><span class='err' id='glErr'></span>",
    buttons: [
      { label: "取消", cls: "ghost", handler: closeModal },
      { label: "保存", handler: function () {
        api("/gwkeys/" + id + "/limits", "POST", { dailyReqLimit: document.getElementById("glReq").value, dailyTokLimit: document.getElementById("glTok").value, presets: gwCollectPresets(), expiresAt: gwCollectExpiry("gl") }).then(function () { closeModal(); loadGwKeys(); }).catch(function (e) { document.getElementById("glErr").textContent = e.message; });
      } }
    ]
  });
  if (!PRESETS.length) ensurePresets().then(function () { var d = document.getElementById("glPresets"); if (d) d.innerHTML = gwPresetChecksHtml(g.presets || ""); });
  gwWireExpiry("gl");
}
function revokeGw(id) {
  gwConfirm({ title: "吊销网关密钥", text: "吊销这把网关密钥？用它的客户端会立刻不能用。", okLabel: "吊销" }).then(function (yes) {
    if (!yes) return;
    api("/gwkeys/" + id + "/revoke", "POST", {}).then(function () { loadGwKeys(); }).catch(function (e) { gwAlert(e.message); });
  });
}

// ---------- 用量拆分 / 告警 / 日志抽屉 / 代码生成 / CSV 导出 / Playground ----------
function ovBreakdown(list) {
  if (!list || !list.length) return "<span class='muted'>今日暂无数据</span>";
  var max = 1;
  list.forEach(function (x) { if (x.tok > max) max = x.tok; });
  return list.map(function (x) {
    var pct = Math.max(2, Math.round(x.tok / max * 100));
    return "<div class='bd-row'><div class='bd-name'><span class='bn'>" + esc(x.name) + "</span><span class='muted'>" + fmtNum(x.req) + " 次 · " + fmtNum(x.tok) + " tok</span></div><div class='bd-track'><div class='bd-fill' style='width:" + pct + "%'></div></div></div>";
  }).join("");
}
var alertItems = [];
function computeAlerts(j) {
  alertItems = [];
  (j.keysList || []).forEach(function (k) {
    var nm = esc(providerName(k.provider)) + (k.label ? " / " + esc(k.label) : "");
    if (k.status === "invalid") alertItems.push({ icon: "🔴", text: "<b>" + nm + "</b> 的 key 已失效，去「密钥」页处理" });
    else if (k.status === "exhausted") alertItems.push({ icon: "🟠", text: "<b>" + nm + "</b> 今日额度已用满" });
    else if (k.status === "cooldown" && k.secondsLeft >= 1800) alertItems.push({ icon: "🟡", text: "<b>" + nm + "</b> 冷却中，还剩约 " + Math.round(k.secondsLeft / 60) + " 分钟" });
  });
  renderAlerts();
}
function renderAlerts() {
  var badge = document.getElementById("alertBadge"), list = document.getElementById("alertList");
  if (!badge || !list) return;
  if (alertItems.length) { badge.textContent = alertItems.length; badge.classList.remove("hide"); }
  else badge.classList.add("hide");
  list.innerHTML = alertItems.length ? alertItems.map(function (a) { return "<div class='aitem'><span>" + a.icon + "</span><span>" + a.text + "</span></div>"; }).join("") : "<span class='muted'>暂无告警</span>";
}
var drLog = null, drTab = "detail", drCodeText = "";
function logCode(l, lang) {
  var base = location.origin + "/v1/chat/completions";
  var model = l.preset || "chat";
  var key = "sk-gw-你的网关密钥";
  var bodyObj = { model: model, messages: [{ role: "user", content: "你好" }] };
  var bodyJson = JSON.stringify(bodyObj);
  var bodyPretty = JSON.stringify(bodyObj, null, 2);
  if (lang === "curl") return "curl " + base + " \\\n  -H \"Content-Type: application/json\" \\\n  -H \"Authorization: Bearer " + key + "\" \\\n  -d '" + bodyJson + "'";
  if (lang === "python") return "import requests\n\nresp = requests.post(\n    \"" + base + "\",\n    headers={\"Authorization\": \"Bearer " + key + "\"},\n    json=" + bodyPretty.replace(/\n/g, "\n    ") + ",\n    timeout=120,\n)\nprint(resp.json()[\"choices\"][0][\"message\"][\"content\"])";
  return "const resp = await fetch(\"" + base + "\", {\n  method: \"POST\",\n  headers: {\n    \"Content-Type\": \"application/json\",\n    \"Authorization\": \"Bearer " + key + "\",\n  },\n  body: JSON.stringify(" + bodyPretty.replace(/\n/g, "\n  ") + "),\n});\nconst data = await resp.json();\nconsole.log(data.choices[0].message.content);";
}
function drRender() {
  var body = document.getElementById("drBody"), copyBtn = document.getElementById("drCopy");
  if (!drLog || !body) return;
  document.querySelectorAll("#drTabs button").forEach(function (b) { b.classList.toggle("on", b.getAttribute("data-dt") === drTab); });
  if (drTab === "detail") {
    copyBtn.classList.add("hide");
    var l = drLog;
    var rows = [
      ["时间", fmtTime(l.ts)], ["模型矩阵", l.preset || "—"], ["调用者", l.gw_label || "—"],
      ["提供商", providerName(l.provider || "")], ["key 备注", l.key_label || "—"], ["模型", l.model || "—"],
      ["结果", (l.ok ? "成功" : "失败") + " · HTTP " + (l.http_status || "—")], ["延迟", (l.latency_ms || 0) + " ms"],
      ["输入 token", l.prompt_tokens != null ? fmtNum(l.prompt_tokens) : "—"], ["输出 token", l.completion_tokens != null ? fmtNum(l.completion_tokens) : "—"],
      ["总 token", l.total_tokens != null ? fmtNum(l.total_tokens) : "—"], ["备注", l.note || "—"]
    ];
    body.innerHTML = "<dl class='kv'>" + rows.map(function (r) { return "<dt>" + r[0] + "</dt><dd>" + esc(String(r[1])) + "</dd>"; }).join("") + "</dl>" +
      "<p class='muted' style='margin-top:14px;line-height:1.7'>说明：网关只记录请求元数据，不保存请求/响应正文。上面页签可按这条记录的模型矩阵生成等价的调用代码（密钥是占位符，换成你自己的网关密钥）。</p>";
  } else {
    drCodeText = logCode(drLog, drTab);
    copyBtn.classList.remove("hide");
    body.innerHTML = "<pre class='codeblk'>" + esc(drCodeText) + "</pre>";
  }
}
function openLogDrawer(id) {
  drLog = logRowMap[id]; if (!drLog) return;
  drTab = "detail";
  drRender();
  document.getElementById("logDrawer").classList.add("open");
  document.getElementById("drMask").classList.add("open");
}
function closeLogDrawer() {
  var d = document.getElementById("logDrawer"), m = document.getElementById("drMask");
  if (d) d.classList.remove("open");
  if (m) m.classList.remove("open");
}
function exportLogsCsv() {
  api("/logs?all=1").then(function (j) {
    var rows = [["时间", "模型矩阵", "调用者", "提供商", "key备注", "模型", "结果", "HTTP状态", "延迟ms", "输入token", "输出token", "总token", "备注"]];
    (j.logs || []).forEach(function (l) {
      rows.push([fmtTime(l.ts), l.preset || "", l.gw_label || "", l.provider || "", l.key_label || "", l.model || "", l.ok ? "成功" : "失败", l.http_status || "", l.latency_ms || 0, l.prompt_tokens || "", l.completion_tokens || "", l.total_tokens || "", l.note || ""]);
    });
    var csv = "\ufeff" + rows.map(function (r) {
      return r.map(function (c) { c = String(c); return /[",\n]/.test(c) ? "\"" + c.replace(/"/g, "\"\"") + "\"" : c; }).join(",");
    }).join("\r\n");
    var a = document.createElement("a");
    a.href = URL.createObjectURL(new Blob([csv], { type: "text/csv;charset=utf-8" }));
    a.download = "gateway-logs.csv";
    document.body.appendChild(a);
    a.click();
    a.remove();
    setTimeout(function () { URL.revokeObjectURL(a.href); }, 4000);
  }).catch(function (e) { gwAlert("导出失败：" + e.message); });
}
var pgMsgs = [], pgBusy = false;
/* 终端页高度由运行时实测——量滚动容器可见高、tab 实际顶距与下边距，
   现场算出像素高写进 inline style。不再依赖写死的 147px 常量（顶栏换行、
   提示条出现、缩放比例不同都会让常量失准、卡片不满屏） */
function pgFit() {
  var tab = document.getElementById("tab-playground");
  if (!tab || tab.classList.contains("hide")) return;
  if (window.innerWidth <= 980) { tab.style.height = ""; tab.style.marginBottom = ""; return; }
  var sc = tab.parentElement; if (!sc) return;
  /* 高度目标：贴到滚动容器的可见底边只留 10px——不扣主区 64px 下边距
     （那是给可滚动页面留的呼吸区，终端是固定应用页、贴边才叫满屏）；另扣横向
     滚动条高度（Windows 经典滚动条约 17px），并用负 margin 抵掉溢出、免出纵向滚动 */
  var sbH = sc.offsetHeight - sc.clientHeight; if (sbH < 0) sbH = 0;
  var h = (sc.getBoundingClientRect().bottom - sbH) - tab.getBoundingClientRect().top - 10;
  tab.style.height = Math.max(480, Math.round(h)) + "px";
  tab.style.marginBottom = (sbH - 54) + "px";
}
window.addEventListener("resize", pgFit);
function loadPlayground() {
  api("/presets").then(function (j) {
    var sel = document.getElementById("pgPreset"); if (!sel) return;
    var cur = sel.value;
    sel.innerHTML = (j.presets || []).map(function (p) { return "<option value='" + esc(p.name) + "'>" + esc(p.name) + "</option>"; }).join("");
    if (cur) sel.value = cur;
    pgSyncHead();
  }).catch(function () {});
}
function pgSyncHead() {
  var sel = document.getElementById("pgPreset");
  var nm = document.getElementById("pgModelName");
  if (nm && sel) nm.textContent = sel.value || "—";
  var c = document.getElementById("pgCount");
  if (c) c.textContent = pgMsgs.length + " 条消息";
}
function pgBubble(role, text) {
  var chat = document.getElementById("pgChat");
  var empty = document.getElementById("pgEmpty");
  if (empty) empty.style.display = "none";
  var row = document.createElement("div");
  row.className = "pg-row " + (role === "user" ? "u" : "a");
  var av = document.createElement("div");
  av.className = "pg-av";
  av.textContent = role === "user" ? "我" : "✦";
  var col = document.createElement("div");
  col.className = "pg-col";
  var d = document.createElement("div");
  d.className = "pg-msg " + (role === "user" ? "u" : "a");
  d.textContent = text;
  col.appendChild(d);
  row.appendChild(av);
  row.appendChild(col);
  chat.appendChild(row);
  chat.scrollTop = chat.scrollHeight;
  d._row = row; d._col = col;
  return d;
}
function pgSendText(text) {
  if (pgBusy || !text) return;
  var preset = document.getElementById("pgPreset").value;
  if (!preset) { gwAlert("还没有模型矩阵，先去「模型矩阵」页建一个"); return; }
  var msgs = [];
  var sys = document.getElementById("pgSys").value.trim();
  if (sys) msgs.push({ role: "system", content: sys });
  msgs = msgs.concat(pgMsgs, [{ role: "user", content: text }]);
  pgMsgs.push({ role: "user", content: text });
  var ub = pgBubble("user", text);
  ub._row.setAttribute("data-mi", pgMsgs.length - 1);
  pgSyncHead();
  var stream = document.getElementById("pgStream").checked;
  var bubble = pgBubble("assistant", stream ? "" : "思考中…");
  if (stream) bubble.classList.add("pg-cur");
  var meta = document.getElementById("pgMeta");
  meta.textContent = "调用中…";
  pgBusy = true;
  document.getElementById("pgSend").disabled = true;
  var t0 = Date.now();
  function pgDone() { pgBusy = false; document.getElementById("pgSend").disabled = false; pgSyncHead(); }
  function pgFinish(content, usage) {
    pgMsgs.push({ role: "assistant", content: content });
    bubble._row.setAttribute("data-mi", pgMsgs.length - 1);
    pgRich(bubble, content);
    pgAddActions(bubble);
    meta.textContent = "耗时 " + (Date.now() - t0) + " ms" + (usage && usage.total_tokens ? " · Token " + fmtNum(usage.total_tokens) + "（入 " + fmtNum(usage.prompt_tokens || 0) + " / 出 " + fmtNum(usage.completion_tokens || 0) + "）" : "");
    pgDone();
  }
  var payload = { preset: preset, messages: msgs, stream: stream,
    temperature: parseFloat(document.getElementById("pgTemp").value),
    top_p: parseFloat(document.getElementById("pgTopP").value),
    max_tokens: parseInt(document.getElementById("pgMaxTok").value, 10) };
  fetch(API_BASE + "/playground", { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(payload) }).then(function (r) {
    if (!r.ok) return r.json().catch(function () { return null; }).then(function (ej) { throw new Error((ej && ej.error && ej.error.message) || ("HTTP " + r.status)); });
    if (stream) {
      var reader = r.body.getReader(), dec = new TextDecoder(), buf = "", content = "", usage = null;
      function pump() {
        return reader.read().then(function (rd) {
          if (rd.done) {
            bubble.classList.remove("pg-cur");
            if (!content) content = "(空回复)";
            pgFinish(content, usage);
            return;
          }
          buf += dec.decode(rd.value, { stream: true });
          var lines = buf.split("\n"); buf = lines.pop();
          lines.forEach(function (ln) {
            ln = ln.trim();
            if (ln.indexOf("data:") !== 0) return;
            var d = ln.slice(5).trim();
            if (d === "[DONE]") return;
            try {
              var o = JSON.parse(d);
              var delta = ((o.choices || [])[0] || {}).delta || {};
              if (delta.content) { content += delta.content; bubble.textContent = content; var chat = document.getElementById("pgChat"); chat.scrollTop = chat.scrollHeight; }
              if (o.usage) usage = o.usage;
            } catch (e) {}
          });
          return pump();
        });
      }
      return pump();
    }
    return r.json().then(function (j) {
      var content = (((j.choices || [])[0] || {}).message || {}).content || "(空回复)";
      pgFinish(content, j.usage || null);
    });
  }).catch(function (e) {
    bubble.classList.remove("pg-cur");
    bubble.classList.add("err");
    bubble.textContent = "调用失败：" + e.message;
    meta.textContent = "调用失败";
    pgDone();
  });
}
function pgInline(t) {
  var h = esc(t);
  h = h.replace(/\x60([^\x60\n]+)\x60/g, "<code class='pg-ic'>$1</code>");
  h = h.replace(/\*\*([^*\n]+)\*\*/g, "<b>$1</b>");
  return h.replace(/\n/g, "<br>");
}
function pgRich(el, content) {
  var parts = String(content).split(/\x60\x60\x60/);
  var html = "";
  parts.forEach(function (seg, i) {
    if (i % 2 === 1) {
      var nl = seg.indexOf("\n"), lang = "", code = seg;
      if (nl >= 0) {
        var first = seg.slice(0, nl).trim();
        if (/^[a-zA-Z0-9+#._-]{1,16}$/.test(first)) { lang = first; code = seg.slice(nl + 1); }
      }
      code = code.replace(/\n$/, "");
      html += "<div class='pg-code'><div class='pg-code-h'><span>" + esc(lang || "code") + "</span><button class='pg-code-copy' type='button'>复制</button></div><pre>" + esc(code) + "</pre></div>";
    } else {
      html += pgInline(seg);
    }
  });
  el.classList.add("rich");
  el.innerHTML = html;
  el.querySelectorAll(".pg-code-copy").forEach(function (b) {
    b.addEventListener("click", function () {
      var pre = b.parentElement.parentElement.querySelector("pre");
      if (pre && navigator.clipboard && navigator.clipboard.writeText) navigator.clipboard.writeText(pre.textContent).then(function () { b.textContent = "已复制"; setTimeout(function () { b.textContent = "复制"; }, 1500); }).catch(function () {});
    });
  });
  var chat = document.getElementById("pgChat");
  if (chat) chat.scrollTop = chat.scrollHeight;
}
function pgAddActions(bubble) {
  var ai = parseInt(bubble._row.getAttribute("data-mi"), 10);
  var acts = document.createElement("div");
  acts.className = "pg-acts";
  var cp = document.createElement("button");
  cp.type = "button";
  cp.title = "复制回答";
  cp.innerHTML = "<svg viewBox='0 0 24 24' width='14' height='14' fill='none' stroke='currentColor' stroke-width='2' stroke-linecap='round' stroke-linejoin='round'><rect x='9' y='9' width='12' height='12' rx='2'/><path d='M5 15H4a2 2 0 0 1-2-2V4a2 2 0 0 1 2-2h9a2 2 0 0 1 2 2v1'/></svg>";
  cp.addEventListener("click", function () {
    var m = pgMsgs[ai];
    if (m && navigator.clipboard && navigator.clipboard.writeText) navigator.clipboard.writeText(m.content).then(function () {
      var old = cp.innerHTML;
      cp.innerHTML = "<svg viewBox='0 0 24 24' width='14' height='14' fill='none' stroke='#34d399' stroke-width='2.4' stroke-linecap='round' stroke-linejoin='round'><polyline points='20 6 9 17 4 12'/></svg>";
      cp.title = "已复制";
      setTimeout(function () { cp.innerHTML = old; cp.title = "复制回答"; }, 1500);
    }).catch(function () {});
  });
  var rg = document.createElement("button");
  rg.type = "button";
  rg.title = "重新生成";
  rg.innerHTML = "<svg viewBox='0 0 24 24' width='14' height='14' fill='none' stroke='currentColor' stroke-width='2' stroke-linecap='round' stroke-linejoin='round'><polyline points='23 4 23 10 17 10'/><path d='M20.49 15a9 9 0 1 1-2.12-9.36L23 10'/></svg>";
  rg.addEventListener("click", function () { pgRegenAt(ai); });
  acts.appendChild(cp);
  acts.appendChild(rg);
  bubble._col.appendChild(acts);
}
function pgRegenAt(ai) {
  if (pgBusy) return;
  var userIdx = ai - 1;
  if (userIdx < 0 || !pgMsgs[userIdx] || pgMsgs[userIdx].role !== "user") return;
  var text = pgMsgs[userIdx].content;
  pgMsgs = pgMsgs.slice(0, userIdx);
  var rows = Array.prototype.slice.call(document.querySelectorAll("#pgChat .pg-row"));
  var pos = -1;
  rows.forEach(function (r, i) { if (r.getAttribute("data-mi") === String(userIdx)) pos = i; });
  if (pos >= 0) for (var k = pos; k < rows.length; k++) rows[k].remove();
  pgSyncHead();
  pgSendText(text);
}
function pgSend() {
  var input = document.getElementById("pgInput");
  var text = input.value.trim(); if (!text) return;
  input.value = "";
  pgSendText(text);
}
function pgClearAll() {
  if (pgBusy) return;
  pgMsgs = [];
  document.querySelectorAll("#pgChat .pg-row").forEach(function (el) { el.remove(); });
  var empty = document.getElementById("pgEmpty");
  if (empty) empty.style.display = "";
  document.getElementById("pgMeta").textContent = "尚未发起调用 — 发送消息后这里会显示性能指标";
  pgSyncHead();
}
function pgExportMd() {
  if (!pgMsgs.length) { gwAlert("还没有对话可导出"); return; }
  var preset = document.getElementById("pgPreset").value || "—";
  var lines = ["# 神经终端 对话记录", "", "- 模型矩阵：" + preset, "- 导出时间：" + new Date().toLocaleString(), ""];
  pgMsgs.forEach(function (m) {
    lines.push("## " + (m.role === "user" ? "用户" : "助手"), "", m.content, "");
  });
  var a = document.createElement("a");
  a.href = URL.createObjectURL(new Blob([lines.join("\n")], { type: "text/markdown;charset=utf-8" }));
  a.download = "playground-export.md";
  document.body.appendChild(a);
  a.click();
  a.remove();
  setTimeout(function () { URL.revokeObjectURL(a.href); }, 4000);
}
function pgRegen() {
  for (var i = pgMsgs.length - 1; i >= 0; i--) if (pgMsgs[i].role === "assistant") { pgRegenAt(i); return; }
  gwAlert("还没有可重新生成的回复");
}
function pgBindRange(id, vid, fmt) {
  var el = document.getElementById(id), v = document.getElementById(vid);
  if (!el || !v) return;
  el.addEventListener("input", function () { v.textContent = fmt(parseFloat(el.value)); });
}
document.getElementById("exportLogsBtn").addEventListener("click", exportLogsCsv);
document.getElementById("alertBtn").addEventListener("click", function (e) {
  e.stopPropagation();
  document.getElementById("alertPop").classList.toggle("hide");
});
document.addEventListener("click", function (e) {
  var pop = document.getElementById("alertPop");
  if (pop && !pop.classList.contains("hide") && !(e.target.closest && e.target.closest(".bellwrap"))) pop.classList.add("hide");
});
document.getElementById("drClose").addEventListener("click", closeLogDrawer);
document.getElementById("drMask").addEventListener("click", closeLogDrawer);
document.querySelectorAll("#drTabs button").forEach(function (b) {
  b.addEventListener("click", function () { drTab = b.getAttribute("data-dt"); drRender(); });
});
document.getElementById("drCopy").addEventListener("click", function () {
  var btn = this;
  if (navigator.clipboard && navigator.clipboard.writeText) navigator.clipboard.writeText(drCodeText).then(function () { btn.textContent = "已复制"; setTimeout(function () { btn.textContent = "复制代码"; }, 1500); }).catch(function () {});
});
document.addEventListener("keydown", function (e) { if (e.key === "Escape") closeLogDrawer(); });
document.getElementById("pgSend").addEventListener("click", pgSend);
document.getElementById("pgClear").addEventListener("click", pgClearAll);
document.getElementById("pgExport").addEventListener("click", pgExportMd);
document.getElementById("pgRegen").addEventListener("click", pgRegen);
document.getElementById("pgPreset").addEventListener("change", pgSyncHead);
document.querySelectorAll(".pg-chip").forEach(function (c) {
  c.addEventListener("click", function () { pgSendText(c.getAttribute("data-q")); });
});
pgBindRange("pgTemp", "pgTempV", function (x) { return String(Math.round(x * 100) / 100); });
pgBindRange("pgTopP", "pgTopPV", function (x) { return x.toFixed(2); });
pgBindRange("pgMaxTok", "pgMaxTokV", function (x) { return fmtNum(x); });
document.getElementById("pgInput").addEventListener("keydown", function (e) {
  if (e.key === "Enter" && !e.shiftKey) { e.preventDefault(); pgSend(); }
});

document.getElementById("logoutBtn").addEventListener("click", function () {
  api("/logout", "POST", {}).then(function () { location.href = location.pathname; })
    .catch(function () { location.href = location.pathname; });
});
document.querySelectorAll(".tabs button[data-tab]").forEach(function (b) {
  b.addEventListener("click", function () { showTab(b.getAttribute("data-tab")); });
});
document.getElementById("refreshLogs").addEventListener("click", loadLogs);
["logQ", "logFModel", "logFStatus", "logFTime"].forEach(function (fid) {
  var fel = document.getElementById(fid);
  if (fel) fel.addEventListener(fid === "logQ" ? "input" : "change", drawLogs);
});
document.getElementById("openAddKeyBtn").addEventListener("click", function () { openChannelModal(null); });
document.getElementById("probeAllBtn").addEventListener("click", probeAllKeys);
document.getElementById("openAddPresetBtn").addEventListener("click", function () { openPresetModal(null); });
document.getElementById("openAddGwBtn").addEventListener("click", function () { openGwModal(); });
document.getElementById("gwModalX").addEventListener("click", closeModal);
document.getElementById("gwModal").addEventListener("click", function (e) { if (e.target === this) closeModal(); });
var epEl = document.getElementById("gwEndpoint");
if (epEl) epEl.textContent = location.origin + "/v1";
document.getElementById("copyEpBtn").addEventListener("click", function () {
  var btn = this;
  if (navigator.clipboard && navigator.clipboard.writeText) {
    navigator.clipboard.writeText(location.origin + "/v1").then(function () {
      btn.textContent = "已复制";
      setTimeout(function () { btn.textContent = "复制地址"; }, 1500);
    }).catch(function () {});
  }
});
loadProviders().then(function () { showTab("overview"); });


// ================= 视觉层：方格光迹 / 卡片聚光 / 请求光弧地球 =================
(function () {
  var ACC = "139,92,255", ACC2 = "34,211,238", ERRC = "255,61,113";
  var reduced = !!(window.matchMedia && window.matchMedia("(prefers-reduced-motion: reduce)").matches);

  /* ---------- 卡片聚光坐标（.card::before 光束与背景光斑共用 --mx/--my） ---------- */
  document.addEventListener("pointermove", function (e) {
    var t = e.target;
    var c = t && t.closest ? t.closest(".card,.kpi,.ch-card") : null;
    if (!c) return;
    var r = c.getBoundingClientRect();
    c.style.setProperty("--mx", (e.clientX - r.left) + "px");
    c.style.setProperty("--my", (e.clientY - r.top) + "px");
  }, { passive: true });

  /* ---------- 背景方格光迹（44px 格：鼠标点亮 + 随机光迹，缓慢熄灭） ---------- */
  var bg = document.getElementById("nxBg");
  var bctx = null;
  if (bg && !reduced) { try { bctx = bg.getContext("2d"); } catch (e) { bctx = null; } }
  if (bg && !reduced && bctx) {
    var CELL = 44, cells = {}, bgW = 0, bgH = 0;
    function bgSize() { bgW = window.innerWidth; bgH = window.innerHeight; if (bg.width !== bgW) bg.width = bgW; if (bg.height !== bgH) bg.height = bgH; }
    bgSize();
    window.addEventListener("resize", bgSize);
    function light(cx, cy, v) { var k = cx + "," + cy; var nv = (cells[k] || 0) + v; cells[k] = nv > 1 ? 1 : nv; }
    document.addEventListener("pointermove", function (e) {
      var cx = Math.floor(e.clientX / CELL), cy = Math.floor(e.clientY / CELL);
      light(cx, cy, 0.85); light(cx + 1, cy, 0.26); light(cx - 1, cy, 0.26); light(cx, cy + 1, 0.26); light(cx, cy - 1, 0.26);
    }, { passive: true });
    setInterval(function () { light(Math.floor(Math.random() * Math.max(1, bgW / CELL)), Math.floor(Math.random() * Math.max(1, bgH / CELL)), 0.75); }, 650);
    setInterval(function () {
      var cx = Math.floor(Math.random() * Math.max(2, bgW / CELL - 10)), cy = Math.floor(Math.random() * Math.max(2, bgH / CELL - 6));
      var dirs = [[1, 0], [0, 1], [1, 1], [-1, 1]], d = dirs[Math.floor(Math.random() * dirs.length)], n = 5 + Math.floor(Math.random() * 5);
      for (var i = 0; i < n; i++) (function (x, y, dl) { setTimeout(function () { light(x, y, 0.8); }, dl); })(cx + d[0] * i, cy + d[1] * i, i * 70);
    }, 2800);
    (function bgLoop() {
      requestAnimationFrame(bgLoop);
      if (document.hidden) return;
      bctx.clearRect(0, 0, bgW, bgH);
      for (var k in cells) {
        var v = cells[k] - 0.014;
        if (v <= 0.01) { delete cells[k]; continue; }
        cells[k] = v;
        var pp = k.split(","), x = +pp[0] * CELL, y = +pp[1] * CELL;
        bctx.fillStyle = "rgba(" + ACC + "," + (0.13 * v) + ")";
        bctx.fillRect(x + 1, y + 1, CELL - 2, CELL - 2);
        bctx.strokeStyle = "rgba(" + ACC + "," + (0.5 * v) + ")";
        bctx.strokeRect(x + 0.5, y + 0.5, CELL - 1, CELL - 1);
      }
    })();
  }

  /* 地球卡的样式由脚本自带注入一份，不依赖页面样式表是否跟上（样式表没跟上时统计行会裸奔；脚本本身是送达的，样式跟着脚本走最稳） */
  try {
    if (!document.getElementById("nxGlobeCss")) {
      var nxst = document.createElement("style");
      nxst.id = "nxGlobeCss";
      nxst.textContent = ".ov-top{display:grid;grid-template-columns:minmax(0,1fr) minmax(0,1.08fr);gap:12px;margin-bottom:14px;align-items:stretch}"
        + ".ov-top-globe{min-width:0;display:flex}.ov-top-globe .nx-globe-card{flex:1}"
        + ".ov-top-side{display:flex;flex-direction:column;gap:12px;min-width:0}"
        + ".ov-kpis-side{grid-template-columns:repeat(2,1fr);margin-bottom:0}"
        + ".ov-top-side .chart-flex{flex:1}"
        + "@media (max-width:1150px){.ov-top{grid-template-columns:1fr}}"
        + "@media (max-width:640px){.ov-kpis-side{grid-template-columns:1fr}}"
        + ".nx-globe-card{display:flex;flex-direction:column}"
        + ".nx-globe-card .nx-globe-wrap{flex:1 1 auto;height:auto;min-height:330px}"
        + ".nx-ovlab{font-family:'JetBrains Mono',ui-monospace,monospace;font-size:9.5px;letter-spacing:.34em;color:#a78bfa;margin-bottom:3px}"
        + ".nx-live{display:inline-flex;align-items:center;gap:6px;font-family:'JetBrains Mono',ui-monospace,monospace;font-size:10.5px;letter-spacing:.18em;color:#c4b5fd;border:1px solid rgba(139,92,255,.45);background:rgba(139,92,255,.1);padding:4px 9px;border-radius:999px}"
        + ".nx-livedot{width:6px;height:6px;border-radius:50%;background:#34ffaa;box-shadow:0 0 8px #34ffaa;animation:nxPulse 1.6s ease-in-out infinite}"
        + "@keyframes nxPulse{50%{opacity:.35}}"
        + ".nx-gstats{display:grid;grid-template-columns:repeat(3,1fr);gap:10px;margin-top:12px}"
        + ".nx-gstat{border:1px solid rgba(255,255,255,.07);background:rgba(255,255,255,.03);border-radius:10px;padding:9px 12px;text-align:center}"
        + ".nx-gslab{font-family:'JetBrains Mono',ui-monospace,monospace;font-size:9.5px;letter-spacing:.26em;color:#71717a}"
        + ".nx-gsval{font-family:Orbitron,'JetBrains Mono',monospace;font-size:19px;color:#fafafa;margin-top:3px}"
        + ".nx-gauge{position:relative;width:208px;max-width:100%;margin:2px auto 0;aspect-ratio:1/1}"
        + ".nx-gauge svg{display:block;width:100%;height:100%}"
        + ".nx-gauge-c{position:absolute;inset:0;display:flex;flex-direction:column;align-items:center;justify-content:center;pointer-events:none}"
        + ".nx-glab{font-family:'JetBrains Mono',ui-monospace,monospace;font-size:9px;letter-spacing:.34em;color:#71717a}"
        + ".nx-gnum{font-family:Orbitron,'JetBrains Mono',monospace;font-size:31px;font-weight:700;color:#fff;line-height:1.15;text-shadow:0 0 18px rgba(139,92,255,.55)}"
        + ".nx-gstate{font-family:'JetBrains Mono',ui-monospace,monospace;font-size:10px;margin-top:2px}"
        + ".nx-rc{transform-box:view-box;transform-origin:110px 110px}"
        + ".nx-spin-a{animation:nxSpin 22s linear infinite}.nx-spin-b{animation:nxSpin 14s linear infinite reverse}.nx-spin-c{animation:nxSpin 5s linear infinite}.nx-spin-d{animation:nxSpin 40s linear infinite reverse}"
        + "@keyframes nxSpin{to{transform:rotate(360deg)}}"
        + ".nx-glow{filter:drop-shadow(0 0 6px rgba(139,92,255,.85))}"
        + ".nx-pgrid{display:grid;grid-template-columns:1fr 1fr;gap:10px}"
        + ".nx-ptile{background:rgba(0,0,0,.35);border:1px solid rgba(255,255,255,.06);border-radius:10px;padding:11px 12px;min-width:0}"
        + ".nx-ptop{display:flex;align-items:flex-start;justify-content:space-between}"
        + ".nx-pava{width:28px;height:28px;border-radius:7px;display:grid;place-items:center;color:#fff;font-family:Orbitron,'JetBrains Mono',monospace;font-size:12px;font-weight:700}"
        + ".nx-sig{display:inline-flex;align-items:flex-end;gap:2px;height:14px}"
        + ".nx-sig i{width:3.5px;background:rgba(255,255,255,.14);border-radius:1px;display:block}"
        + ".nx-pname{color:#fff;font-size:13px;font-weight:500;margin-top:8px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}"
        + ".nx-pbot{display:flex;align-items:baseline;justify-content:space-between;gap:6px;margin-top:2px}"
        + ".nx-pmeta{font-family:'JetBrains Mono',ui-monospace,monospace;font-size:9.5px;color:#71717a;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}"
        + ".nx-pstat{font-family:Orbitron,'JetBrains Mono',monospace;font-size:11px;font-weight:700;white-space:nowrap}"
        + ".ov-bento{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:12px;margin-bottom:14px;align-items:stretch}"
        + ".ov-bento>.ov-card{height:100%;display:flex;flex-direction:column}"
        + ".ov-bento-mid{display:flex;flex-direction:column;gap:12px;min-width:0}"
        + ".ov-bento-mid .ov-card{flex:1 1 0;min-height:0;display:flex;flex-direction:column}"
        + ".ov-bento .nx-scroll{flex:1 1 auto;min-height:0}"
        + ".ov-bento2{display:grid;grid-template-columns:minmax(0,2fr) minmax(0,1fr);gap:12px;align-items:start}"
        + ".ov-bento2-main{display:flex;flex-direction:column;gap:12px;min-width:0}"
        + ".ov-bento2-side{display:flex;flex-direction:column;gap:12px;min-width:0}"
        + ".ov-bento2 .ov-card{height:auto}"
        + "@media (max-width:1150px){.ov-bento,.ov-bento2{grid-template-columns:1fr}.ov-bento>.ov-card{height:auto}.ov-bento-mid .ov-card{flex:none}}"
        + ".nx-scroll{overflow-y:auto;scrollbar-width:thin;scrollbar-color:rgba(139,92,255,.35) transparent;padding-right:2px}"
        + ".ov-logs{max-height:330px;overflow-y:auto;scrollbar-width:thin;scrollbar-color:rgba(139,92,255,.35) transparent}"
        + ".nx-list-title{font-size:16px;font-weight:700;color:#fff;margin:20px 0 12px}"
        + ".nx-preset-head{display:flex;align-items:center;gap:8px;flex-wrap:wrap}"
        + ".nx-preset-name{font-family:Orbitron,'JetBrains Mono',monospace;font-size:17px;font-weight:700;color:#fff}"
        + ".nx-preset-badge{font-size:10.5px;color:#a78bfa;border:1px solid rgba(139,92,255,.4);border-radius:99px;padding:2px 8px;font-family:'JetBrains Mono',monospace}"
        + ".nx-preset-branches{margin-top:11px;display:flex;flex-direction:column;gap:7px}"
        + ".nx-preset-foot{margin-top:auto;padding-top:12px;border-top:1px solid rgba(139,92,255,.12);display:flex;gap:8px;justify-content:flex-end}"
        + ".nx-branch{display:flex;align-items:center;gap:7px;background:rgba(0,0,0,.3);border:1px solid rgba(255,255,255,.05);border-radius:8px;padding:7px 10px;font-size:12.5px;flex-wrap:wrap}"
        + ".nx-bseq{width:17px;height:17px;border-radius:5px;background:rgba(139,92,255,.25);color:#c4b5fd;font-family:'JetBrains Mono',monospace;font-size:10px;display:grid;place-items:center;flex:none}"
        + ".nx-bprov{color:#e4e4e7;font-weight:500}.nx-barrow{color:#52525b}"
        + ".nx-bmodel{color:#a1a1aa;font-family:'JetBrains Mono',monospace;font-size:11.5px;word-break:break-all}"
        + ".nx-bw{color:#71717a;font-size:11px}.nx-branch .chip{margin-left:auto}"
        + "#tab-playground:not(.hide){display:flex;flex-direction:column;height:calc(100vh - 93px);height:calc(100dvh - 93px);min-height:480px}"
        + "#tab-playground .pg-grid{flex:1;min-height:0;align-items:stretch}"
        + "#tab-playground .pg-grid>.card{display:flex;flex-direction:column;min-height:0}"
        + "#tab-playground .pg-chat{flex:1;min-height:0;max-height:none}"
        + "#tab-playground .pg-param{overflow-y:auto}"
        + "#tab-playground .pg-empty{margin:auto 0}"
        + "@media (max-width:980px){#tab-playground:not(.hide){height:auto;min-height:0}#tab-playground .pg-grid{flex:none}#tab-playground .pg-chat{flex:none;min-height:400px;max-height:min(72vh,840px)}#tab-playground .pg-param{overflow:visible}}";
      document.head.appendChild(nxst);
    }
  } catch (e) {}

  /* ---------- 请求光弧地球（真实日志驱动 · 陆地点阵离线预计算内嵌） ---------- */
  var GEO = { google: [42.0, -93.6], groq: [37.4, -122.1], cerebras: [37.4, -122.2], openrouter: [37.8, -122.4], kilo: [37.8, -122.4], cloudflare: [37.8, -122.4], sensenova: [31.2, 121.5], deepseek: [30.3, 120.2], zhipu: [39.9, 116.4], glm: [39.9, 116.4], moonshot: [39.9, 116.4], kimi: [39.9, 116.4], alibaba: [30.3, 120.2], qwen: [30.3, 120.2] };
  var CITIES = [[40.7, -74.0], [51.5, -0.1], [48.9, 2.4], [35.7, 139.7], [37.6, 127.0], [39.9, 116.4], [31.2, 121.5], [1.4, 104.0], [-33.9, 151.2], [34.1, -118.2], [50.1, 8.7], [55.8, 37.6], [19.1, 72.9], [-23.6, -46.6], [43.7, -79.4], [41.9, -87.6], [22.3, 114.2], [25.2, 55.3]];
  /* 陆地点阵：数据源为 world-atlas land-110m，离线用 even-odd 扫描线栅格化 + 斐波那契 6500 点采样得到 1881 个陆地点（扁平 [lat, lon, ...]，0.1° 精度），运行时不再依赖 CDN 拉取 */
  var LAND_LL = [82.5,-22.7,82.1,-75.2,81.5,-42.8,80.6,-62.8,80.4,22.2,80.1,-30.4,79.8,-82.9,79.3,-50.4,78.6,-70.5,78.4,14.5,78.1,-38,77.5,-58.1,77.1,-25.6,76.8,-78.2,76.4,-45.7,76.2,-98.2,75.6,104.2,75.5,-33.3,75.3,-85.8,74.9,-53.4,74.6,-20.9,74.2,96.5,74.1,-41,73.9,-93.5,73.3,108.9,73.3,-28.6,73.2,56.4,73.1,-81.1,73,141.4,72.9,88.9,72.8,-48.6,72.6,-101.1,72.6,121.3,72.4,68.8,72.1,-121.2,72.1,101.3,72,-36.2,71.9,-88.7,71.6,81.2,71.5,28.7,71.4,-108.8,71.4,113.7,71.1,-76.3,71.1,146.1,71,8.6,70.9,93.6,70.9,-43.9,70.7,-96.4,70.7,126.1,70.4,158.5,70.3,21,70.2,106,70.2,-31.5,70,-84,70,138.5,69.8,86,69.8,-51.6,69.7,170.9,69.6,-104.1,69.6,118.4,69.5,-156.6,69.4,65.9,69.4,-71.6,69.2,-124.1,69.1,-39.2,68.9,-6.7,68.7,-59.2,68.5,-26.8,68.3,-79.3,68.2,5.7,67.9,-14.4,67.4,-171.9,67.3,-2,67.1,-54.5,66.9,-22,66.8,-74.5,66.7,10.4,66.3,-9.6,66.2,-62.1,66,-29.7,65.8,-82.2,65.8,2.8,65.5,35.2,65.1,-37.3,65,47.6,65,-89.9,64.9,132.6,64.8,-142.4,64.8,80.1,64.7,165.1,64.7,27.6,64.6,-109.9,64.6,112.6,64.5,-162.4,64.5,60,64.4,-77.5,64.4,145,64.3,-130,64.3,92.5,64.2,-45,64.2,177.5,64.1,40,64.1,-97.5,64.1,125,64,-150.1,63.9,72.4,63.9,-65.1,63.9,157.4,63.8,19.9,63.8,-117.6,63.7,104.9,63.6,52.4,63.6,-85.1,63.5,137.4,63.5,-137.7,63.4,84.8,63.3,169.8,63.3,32.3,63.3,-105.2,63.2,117.3,63.1,-157.7,63.1,64.8,63,149.8,63,12.3,63,-125.3,62.9,97.2,62.8,44.7,62.8,-92.8,62.7,129.7,62.6,-145.3,62.6,77.2,62.5,162.2,62.5,24.7,62.5,-112.9,62.4,109.6,62.3,-165.4,62.3,57.1,62.3,-80.4,62.2,142.1,62.1,-132.9,62.1,89.6,62.1,-47.9,62,174.6,62,37.1,62,-100.5,61.9,122,61.8,-153,61.8,69.5,61.7,154.5,61.7,17,61.7,-120.5,61.6,102,61.5,49.5,61.4,134.4,61.4,-140.6,61.3,81.9,61.3,166.9,61.2,29.4,61.2,-108.1,61.1,114.4,61.1,-160.6,61,61.9,61,-75.7,61,146.8,60.9,9.3,60.9,-128.2,60.9,94.3,60.8,-43.2,60.7,41.8,60.7,-95.7,60.7,126.8,60.6,-148.2,60.6,74.3,60.4,-115.8,60.4,106.7,60.3,54.2,60.2,139.2,60.1,-135.8,60.1,86.7,60,34.1,60,-103.4,59.9,119.1,59.9,-155.9,59.8,66.6,59.8,-70.9,59.8,151.6,59.7,14.1,59.7,-123.4,59.6,99.1,59.5,46.5,59.5,131.5,59.4,79,59.3,26.5,59.2,-111,59.2,111.5,59.1,58.9,59,143.9,59,6.4,59,-131.1,58.9,91.4,58.8,38.9,58.8,-98.6,58.8,123.8,58.6,71.3,58.6,-66.2,58.5,-118.7,58.5,103.8,58.4,51.3,58.3,136.2,58.2,83.7,58.1,31.2,58.1,-106.3,58,116.2,57.9,63.7,57.9,-73.8,57.8,-126.4,57.8,96.1,57.7,43.6,57.6,-93.9,57.6,128.6,57.5,76.1,57.5,161,57.4,-114,57.4,108.5,57.3,56,57.1,88.5,57,35.9,57,-101.6,56.9,120.9,56.9,-154.1,56.8,68.4,56.8,-69.1,56.7,15.9,56.7,-121.6,56.7,100.9,56.6,48.3,56.5,-89.2,56.5,133.3,56.5,-4.2,56.4,80.8,56.3,28.3,56.3,-109.2,56.3,113.3,56.2,60.7,56.1,-76.8,56.1,8.2,56,-129.3,56,93.2,55.9,40.7,55.9,-96.8,55.8,125.7,55.8,73.1,55.7,-64.4,55.7,158.1,55.6,-116.9,55.6,105.6,55.5,53.1,55.5,-84.4,55.3,85.5,55.3,33,55.2,-104.5,55.2,118,55.1,65.5,55.1,-72,55,-124.6,54.9,97.9,54.9,45.4,54.8,-92.1,54.8,130.4,54.8,-7.1,54.7,77.9,54.7,-59.6,54.6,25.3,54.6,-112.2,54.5,110.3,54.5,57.8,54.4,142.8,54.3,90.3,54.2,37.7,54.2,-99.8,54.2,122.7,54.1,70.2,54,-67.3,54,17.7,53.9,-119.8,53.9,102.7,53.8,50.1,53.8,-87.4,53.8,135.1,53.7,-2.4,53.7,82.6,53.6,30.1,53.6,-107.4,53.5,115.1,53.4,62.5,53.4,-75,53.4,10,53.3,-127.5,53.3,95,53.2,42.5,53.2,-95,53.1,127.5,53.1,74.9,53,-62.6,53,22.4,52.9,-115.1,52.9,107.4,52.8,54.9,52.8,-82.6,52.8,139.9,52.7,87.3,52.6,34.8,52.6,-102.7,52.5,119.8,52.4,67.3,52.4,-70.2,52.4,14.8,52.3,-122.7,52.3,99.7,52.2,47.2,52.2,-90.3,52.2,132.2,52.1,79.7,52,-57.8,52,27.2,52,-110.3,51.9,112.1,51.8,59.6,51.8,-77.9,51.8,7.1,51.7,92.1,51.6,39.6,51.6,-97.9,51.6,124.5,51.5,72,51.4,-65.5,51.4,157,51.4,19.5,51.4,-118,51.3,104.5,51.2,52,51.2,-85.5,51.2,136.9,51.2,-0.6,51.1,84.4,51,31.9,51,-105.6,51,116.9,50.9,64.4,50.9,-73.2,50.8,11.8,50.8,-125.7,50.7,96.8,50.7,44.3,50.6,-93.2,50.6,129.3,50.5,76.8,50.5,-60.8,50.4,24.2,50.4,-113.3,50.4,109.2,50.3,56.7,50.3,-80.8,50.2,4.2,50.2,89.2,50.1,36.6,50.1,-100.9,50,121.6,49.9,69.1,49.9,-68.4,49.9,16.6,49.8,-120.9,49.8,101.6,49.7,49,49.7,-88.5,49.7,134,49.6,81.5,49.6,-56,49.5,29,49.5,-108.5,49.5,114,49.4,61.4,49.3,-76.1,49.3,8.9,49.2,93.9,49.2,41.4,49.1,-96.1,49.1,126.4,49,73.8,48.9,21.3,48.9,-116.2,48.9,106.3,48.8,53.8,48.8,-83.7,48.8,138.8,48.7,1.2,48.7,86.2,48.6,33.7,48.6,-103.8,48.5,118.7,48.5,66.2,48.4,-71.3,48.4,13.6,48.3,98.6,48.2,46.1,48.2,-91.4,48.2,131.1,48.1,78.6,48.1,-58.9,48,26,48,-111.5,48,111,47.9,58.5,47.9,-79,47.8,6,47.8,91,47.7,38.4,47.7,-99.1,47.6,123.4,47.6,70.9,47.5,-66.6,47.5,18.4,47.5,-119.1,47.4,103.4,47.4,50.8,47.3,-86.7,47.3,135.8,47.3,-1.7,47.2,83.3,47.2,-54.2,47.1,30.8,47.1,-106.7,47.1,115.8,47,63.2,47,-74.3,46.9,10.7,46.9,95.7,46.8,43.2,46.8,-94.3,46.8,128.2,46.7,75.6,46.6,23.1,46.6,-114.4,46.6,108.1,46.5,55.6,46.4,-81.9,46.4,3.1,46.3,88,46.2,-102,46.2,120.5,46.1,68,46.1,-69.5,46.1,15.5,46,-122.1,46,100.4,45.9,47.9,45.9,-89.6,45.9,132.9,45.8,80.4,45.7,27.9,45.7,-109.7,45.7,112.8,45.6,60.3,45.6,-77.2,45.5,7.8,45.5,92.8,45.4,40.3,45.4,-97.3,45.4,125.2,45.3,72.7,45.3,-64.8,45.2,20.2,45.2,-117.3,45.2,105.2,45.1,52.7,45.1,-84.9,45,0.1,45,85.1,44.9,-104.9,44.8,117.6,44.8,65.1,44.7,-72.5,44.6,97.5,44.6,45,44.5,-92.5,44.5,130,44.4,77.5,44.4,24.9,44.3,-112.6,44.3,109.9,44.2,57.4,44.2,-80.1,44.2,142.4,44.2,4.9,44.1,89.8,44,-100.2,44,122.3,43.9,69.8,43.8,17.3,43.8,-120.2,43.8,102.2,43.7,-87.8,43.7,134.7,43.6,82.2,43.5,-107.8,43.5,114.6,43.4,62.1,43.4,-75.4,43.3,94.6,43.2,42.1,43.2,-95.4,43.2,127,43.1,74.5,43,22,43,-115.5,43,107,42.9,54.5,42.9,-83,42.8,1.9,42.8,86.9,42.7,-103.1,42.7,119.4,42.6,66.9,42.6,-70.6,42.5,14.3,42.5,-123.2,42.5,99.3,42.4,46.8,42.4,-90.7,42.3,-5.7,42.3,79.3,42.2,26.7,42.2,-110.8,42.2,111.7,42.1,59.2,42.1,-78.3,42,91.7,41.9,-98.4,41.9,124.1,41.8,71.6,41.7,-118.4,41.7,104.1,41.6,-86,41.5,-1,41.5,84,41.4,31.5,41.4,-106,41.4,116.5,41.3,63.9,41.3,-73.6,41.2,96.4,41.1,43.9,41.1,-93.6,41.1,128.9,41,-8.6,41,76.3,40.9,23.8,40.9,-113.7,40.9,108.8,40.8,56.3,40.8,-81.2,40.8,141.3,40.7,88.7,40.6,36.2,40.6,-101.3,40.6,121.2,40.5,68.7,40.4,16.1,40.4,-121.4,40.4,101.1,40.3,48.6,40.3,-88.9,40.2,-3.9,40.2,81.1,40.1,28.5,40.1,-109,40.1,113.5,40,61,40,-76.5,39.9,8.5,39.9,93.5,39.8,40.9,39.8,-96.6,39.8,125.9,39.7,73.4,39.6,20.9,39.6,-116.6,39.6,105.9,39.5,53.3,39.5,-84.2,39.4,85.8,39.3,33.3,39.3,-104.2,39.3,118.3,39.2,65.7,39.1,98.2,39.1,45.7,39,-91.8,39,-6.8,38.9,78.1,38.8,-111.9,38.8,110.6,38.8,58.1,38.7,-79.4,38.6,90.5,38.6,38,38.6,-99.5,38.5,70.5,38.4,-119.5,38.3,102.9,38.3,-87.1,38.2,-2.1,38.2,82.9,38.1,30.4,38.1,-107.1,38.1,115.3,38,62.8,37.9,95.3,37.8,42.8,37.8,-94.8,37.8,127.7,37.7,75.2,37.6,22.7,37.6,-114.8,37.6,107.7,37.5,55.2,37.5,-82.4,37.5,140.1,37.4,87.6,37.3,35.1,37.3,-102.4,37.3,120.1,37.2,67.6,37.2,15,37.1,-122.5,37.1,100,37.1,47.5,37,-90,37,-5,36.9,80,36.9,-110.1,36.8,112.4,36.8,59.9,36.7,-77.6,36.7,7.4,36.7,92.4,36.6,39.8,36.6,-97.7,36.5,72.3,36.4,-117.7,36.4,104.8,36.3,52.2,36.3,-85.3,36.3,137.2,36.2,84.7,36.1,32.2,36.1,-105.3,36.1,117.2,36,64.6,35.9,97.1,35.9,44.6,35.8,-92.9,35.7,77,35.7,-113,35.6,109.5,35.6,57,35.5,-80.5,35.5,4.4,35.5,89.4,35.4,36.9,35.4,-100.6,35.3,69.4,35.2,-120.7,35.2,101.8,35.1,49.3,35.1,-88.2,35.1,134.3,35.1,-3.2,35,81.8,34.9,-108.3,34.9,114.2,34.8,61.7,34.8,9.2,34.7,94.2,34.7,41.6,34.6,-95.9,34.6,126.6,34.6,74.1,34.5,-115.9,34.5,106.6,34.4,54,34.4,-83.5,34.3,1.5,34.3,86.5,34.2,-103.5,34.2,119,34.1,66.4,34,98.9,33.9,46.4,33.9,-91.1,33.9,131.4,33.9,-6.1,33.8,78.8,33.7,-111.2,33.7,111.3,33.7,58.8,33.6,-78.7,33.6,6.3,33.6,91.2,33.5,38.7,33.5,-98.8,33.4,71.2,33.3,103.6,33.2,51.1,33.2,-86.4,33.2,-1.4,33.1,83.6,33,-106.5,33,116,32.9,63.5,32.9,11,32.8,96,32.8,43.5,32.8,-94.1,32.7,-9.1,32.7,75.9,32.6,-114.1,32.6,108.4,32.5,55.9,32.5,-81.7,32.4,3.3,32.4,88.3,32.3,35.8,32.3,-101.7,32.3,120.8,32.2,68.2,32.1,100.7,32.1,48.2,32,-89.3,32,-4.3,32,80.6,31.9,-109.4,31.9,113.1,31.8,60.6,31.7,8.1,31.7,93,31.6,40.5,31.6,-97,31.5,73,31.5,20.5,31.4,105.4,31.4,52.9,31.3,-84.6,31.3,0.4,31.3,85.4,31.2,-104.6,31.2,117.8,31.1,65.3,31,12.8,31,97.8,30.9,45.3,30.9,-92.2,30.9,-7.3,30.8,77.7,30.8,25.2,30.7,-112.3,30.7,110.2,30.7,57.7,30.6,5.1,30.6,90.1,30.5,37.6,30.5,-99.9,30.4,70.1,30.3,17.5,30.3,102.5,30.2,50,30.2,-2.5,30.1,82.5,30.1,29.9,30.1,-107.6,30,114.9,30,62.4,29.9,9.9,29.9,94.9,29.8,42.3,29.8,-95.2,29.7,74.8,29.6,22.3,29.6,-115.2,29.6,107.3,29.5,54.7,29.5,-82.8,29.5,2.2,29.4,87.2,29.4,34.7,29.4,-102.8,29.3,119.7,29.3,67.1,29.2,14.6,29.2,99.6,29.1,47.1,29.1,-90.4,29.1,-5.5,29,79.5,29,27,28.9,-110.5,28.9,112,28.9,59.5,28.8,6.9,28.8,91.9,28.7,39.4,28.7,-98.1,28.6,71.9,28.5,19.3,28.5,104.3,28.4,51.8,28.4,-0.7,28.3,84.3,28.3,31.7,28.3,-105.8,28.2,116.7,28.2,64.2,28.1,11.7,28.1,96.7,28,44.1,28,-8.4,27.9,76.6,27.9,24.1,27.8,-113.4,27.8,109.1,27.8,56.5,27.7,-81,27.7,4,27.7,89,27.6,36.5,27.6,-101,27.5,68.9,27.4,16.4,27.4,101.4,27.3,48.9,27.3,-3.6,27.2,81.3,27.2,28.8,27.2,-108.7,27.1,113.8,27.1,61.3,27,8.8,27,93.7,26.9,41.2,26.9,-11.3,26.8,73.7,26.8,21.2,26.7,106.1,26.7,53.6,26.6,1.1,26.6,86.1,26.5,33.6,26.5,-104,26.5,118.5,26.4,66,26.3,13.5,26.3,98.5,26.3,46,26.2,-6.6,26.2,78.4,26.1,25.9,26.1,-111.6,26.1,110.9,26,58.4,25.9,5.8,25.9,90.8,25.8,38.3,25.8,-99.2,25.8,-14.2,25.7,70.8,25.7,18.2,25.6,103.2,25.6,50.7,25.5,-1.8,25.5,83.2,25.4,30.6,25.4,-106.9,25.4,115.6,25.3,63.1,25.3,10.6,25.2,95.6,25.2,43,25.1,-9.5,25.1,75.5,25,23,25,108,24.9,55.4,24.9,2.9,24.8,87.9,24.8,35.4,24.7,-102.1,24.7,67.8,24.6,15.3,24.6,100.3,24.5,47.8,24.5,-4.8,24.4,80.2,24.4,27.7,24.3,112.7,24.2,7.6,24.2,92.6,24.1,40.1,24.1,-12.4,24,72.6,24,20,23.9,105,23.9,52.5,23.8,0,23.8,85,23.7,32.4,23.7,-105.1,23.7,117.4,23.5,12.4,23.5,97.4,23.5,44.8,23.4,-7.7,23.4,77.3,23.3,24.8,23.3,109.8,23.2,57.2,23.1,4.7,23.1,89.7,23,-100.3,23,-15.3,23,69.6,22.9,17.1,22.9,102.1,22.8,49.6,22.7,-2.9,22.7,82,22.6,29.5,22.6,114.5,22.5,9.5,22.5,94.4,22.4,41.9,22.3,-10.6,22.3,74.4,22.2,21.9,22.2,106.8,22.2,54.3,22.1,-83.2,22.1,1.8,22.1,86.8,22,34.3,22,-103.3,21.8,14.2,21.8,99.2,21.8,46.6,21.7,-5.9,21.7,79.1,21.6,26.6,21.6,111.6,21.5,59,21.5,-78.5,21.5,6.5,21.3,-98.5,21.3,-13.5,21.3,71.4,21.2,18.9,21.2,103.9,21.1,51.4,21.1,-1.1,21,83.8,21,31.3,20.8,11.3,20.8,96.2,20.7,43.7,20.7,-8.8,20.6,76.2,20.6,23.7,20.5,56.1,20.4,3.6,20.3,36.1,20.3,-101.4,20.3,-16.5,20.2,16,20.1,101,20.1,48.5,20.1,-89,20,-4.1,20,80.9,19.9,28.4,19.8,8.3,19.7,40.8,19.7,-96.7,19.6,-11.7,19.6,73.3,19.5,20.7,19.5,105.7,19.4,53.2,19.4,0.7,19.3,33.1,19.3,-104.4,19.2,-71.9,19.1,13.1,19.1,98.1,19,45.5,19,-7,19,78,18.9,25.5,18.9,110.5,18.7,5.4,18.6,-99.6,18.6,-14.7,18.5,17.8,18.5,102.8,18.4,50.3,18.4,-2.3,18.3,82.7,18.3,30.2,18.1,10.1,18.1,95.1,18,42.6,18,-94.9,18,-9.9,17.9,75.1,17.9,22.5,17.8,55,17.7,2.5,17.6,34.9,17.5,14.9,17.4,99.9,17.4,47.3,17.4,-90.2,17.3,-5.2,17.3,79.8,17.2,27.3,17.1,7.2,17,-97.8,17,-12.8,16.9,19.6,16.8,104.6,16.8,52.1,16.7,-0.4,16.6,32,16.5,12,16.4,44.4,16.4,-93.1,16.3,-8.1,16.3,76.9,16.2,24.4,16.1,4.3,16,36.8,16,121.7,15.9,-15.8,15.8,16.7,15.8,101.7,15.8,49.2,15.7,-88.4,15.7,-3.4,15.6,29.1,15.5,9,15.3,-11,15.2,21.4,15.2,106.4,15.1,-83.6,15.1,1.4,15,33.8,14.8,13.8,14.8,98.8,14.8,46.2,14.7,-91.3,14.7,-6.3,14.7,78.7,14.6,26.2,14.5,6.1,14.4,38.6,14.3,-14,14.2,18.5,14.2,103.5,14.1,-86.5,14.1,-1.6,14,30.9,13.8,10.8,13.8,43.3,13.7,-9.2,13.7,75.8,13.6,23.2,13.6,108.2,13.5,3.2,13.4,35.6,13.3,120.6,13.3,-16.9,13.2,15.6,13.2,100.6,13.1,-4.5,13,80.5,13,28,12.8,7.9,12.8,40.4,12.7,-12.1,12.6,20.3,12.6,105.3,12.5,-84.7,12.5,0.3,12.4,32.7,12.2,12.6,12.1,-7.4,12.1,77.6,12,25,11.9,5,11.8,37.4,11.7,122.4,11.7,-15.1,11.6,17.4,11.5,-2.7,11.4,29.8,11.2,9.7,11.2,42.2,11.1,-10.3,11,22.1,11,107.1,10.9,2.1,10.8,34.5,10.7,119.5,10.7,-70.5,10.6,14.5,10.6,99.4,10.5,46.9,10.5,-5.6,10.5,79.4,10.4,26.9,10.3,6.8,10.2,39.3,10.1,-13.3,10.1,-65.8,10,19.2,9.9,-0.9,9.8,31.6,9.7,-73.5,9.6,11.5,9.6,44,9.5,-8.5,9.5,76.5,9.4,-61.1,9.4,23.9,9.3,3.9,9.2,36.3,9.1,-68.7,9,16.3,8.9,48.7,8.9,-3.8,8.9,81.2,8.8,28.7,8.7,-76.4,8.7,8.6,8.6,41.1,8.5,126.1,8.5,-11.5,8.5,-64,8.4,21,8.3,0.9,8.2,33.4,8.1,-71.6,8.1,13.3,8,98.3,8,45.8,7.9,-6.7,7.9,-59.2,7.8,25.7,7.7,5.7,7.6,38.1,7.6,123.1,7.5,-66.9,7.5,18.1,7.3,-2,7.2,30.5,7.1,-74.6,7.1,10.4,7,42.9,6.9,-9.6,6.9,-62.2,6.8,22.8,6.7,2.8,6.6,35.2,6.5,-69.8,6.5,15.2,6.4,100.1,6.4,47.6,6.3,-4.9,6.3,80.1,6.3,-57.4,6.2,27.6,6.1,-77.5,6.1,7.5,6,40,5.9,-65.1,5.9,19.9,5.7,-0.2,5.6,32.3,5.6,117.3,5.5,-72.8,5.5,12.2,5.5,97.2,5.4,44.7,5.4,-7.8,5.3,-60.4,5.3,24.6,5,37,4.9,-68,4.9,17,4.9,101.9,4.7,-55.6,4.7,29.4,4.6,114.3,4.6,-75.7,4.5,9.3,4.4,41.8,4.3,-63.3,4.3,21.7,4.1,34.1,4,-70.9,3.9,14,3.8,46.5,3.7,-58.5,3.7,26.4,3.5,38.8,3.4,-66.2,3.3,18.8,3.1,-53.8,3.1,31.2,3.1,116.2,3,-73.9,3,11.1,2.9,43.6,2.8,-61.5,2.7,23.5,2.5,35.9,2.4,-69.1,2.4,15.8,2.3,100.8,2.2,-56.7,2.1,28.2,2.1,113.2,2,-76.8,1.9,40.6,1.8,-64.4,1.8,20.6,1.6,-52,1.5,33,1.5,118,1.4,-72.1,1.4,12.9,1.2,-59.7,1.2,25.3,1.1,110.3,0.9,37.7,0.9,122.7,0.8,-67.3,0.8,17.7,0.7,102.6,0.6,-54.9,0.6,30.1,0.5,115,0.4,-75,0.4,10,0.3,42.5,0.2,-62.6,0.2,22.4,0,-50.2,0,34.8,-0.1,119.8,-0.1,-70.3,-0.2,14.7,-0.2,99.7,-0.4,-57.9,-0.4,27.1,-0.4,112.1,-0.5,-77.9,-0.6,39.5,-0.7,-65.5,-0.8,19.5,-1,-53.1,-1,31.9,-1,116.9,-1.1,-73.2,-1.2,11.8,-1.3,-60.8,-1.4,24.2,-1.5,-80.8,-1.6,-48.4,-1.6,36.6,-1.6,121.6,-1.7,-68.4,-1.8,16.5,-1.8,101.5,-1.9,134,-1.9,-56,-2,28.9,-2,113.9,-2.1,-76.1,-2.3,-63.7,-2.4,21.3,-2.5,138.7,-2.5,-51.3,-2.6,33.7,-2.6,118.7,-2.7,-71.4,-2.7,151.1,-2.7,13.6,-2.9,-59,-3,26,-3,111,-3.1,-79,-3.1,-46.6,-3.2,38.4,-3.3,-66.6,-3.3,18.4,-3.4,103.3,-3.4,135.8,-3.5,-54.2,-3.6,30.8,-3.6,115.7,-3.7,-74.3,-3.7,10.7,-3.7,-41.8,-3.9,-61.9,-3.9,23.1,-4,140.5,-4.1,-49.5,-4.2,35.5,-4.2,120.5,-4.3,-69.6,-4.3,152.9,-4.3,15.4,-4.5,-57.2,-4.5,27.8,-4.6,-77.2,-4.7,145.3,-4.7,-44.8,-4.9,-64.8,-4.9,20.2,-4.9,105.1,-5,137.6,-5.1,-52.4,-5.1,32.6,-5.2,-72.5,-5.3,150,-5.3,12.5,-5.3,-40,-5.5,-60.1,-5.5,24.9,-5.6,-80.1,-5.6,142.3,-5.7,-47.7,-5.7,37.3,-5.8,-67.7,-5.9,154.7,-5.9,17.2,-5.9,-35.3,-6,134.7,-6.1,-55.3,-6.1,29.6,-6.2,-75.4,-6.2,147.1,-6.3,-42.9,-6.4,-63,-6.5,22,-6.5,107,-6.6,139.4,-6.7,-50.6,-6.7,34.4,-6.8,-70.7,-6.8,14.3,-6.9,-38.2,-7,-58.3,-7.1,26.7,-7.1,111.7,-7.2,-78.3,-7.2,144.2,-7.3,-45.9,-7.3,39.1,-7.4,-65.9,-7.5,19,-7.6,-53.5,-7.7,31.4,-7.8,-73.6,-7.9,-41.1,-8,-61.2,-8.1,23.8,-8.2,141.2,-8.3,-48.8,-8.3,36.2,-8.4,-68.9,-8.4,16.1,-8.5,-36.4,-8.6,-56.5,-8.7,28.5,-8.8,-76.5,-8.9,-44.1,-8.9,125.9,-9,-64.1,-9,20.9,-9.2,-51.7,-9.3,33.3,-9.4,-71.8,-9.4,13.2,-9.5,-39.3,-9.6,-59.4,-9.6,25.6,-9.8,-47,-9.9,38,-10,-67.1,-10,17.9,-10.2,-54.7,-10.3,30.3,-10.4,-74.7,-10.5,-42.3,-10.6,-62.3,-10.6,22.7,-10.8,-49.9,-10.9,35.1,-11,-70,-11,15,-11.1,-37.5,-11.1,132.4,-11.2,-57.6,-11.2,27.4,-11.3,-77.6,-11.4,-45.2,-11.5,39.8,-11.6,-65.2,-11.6,19.7,-11.8,-52.8,-11.9,32.1,-12,-72.9,-12.1,-40.4,-12.2,-60.5,-12.2,24.5,-12.4,141.9,-12.4,-48.1,-12.5,36.9,-12.6,-68.2,-12.6,16.8,-12.7,49.3,-12.7,134.3,-12.8,-55.8,-12.8,29.2,-13,-75.8,-13,-43.4,-13.2,-63.4,-13.2,21.6,-13.4,-51,-13.5,33.9,-13.6,-71.1,-13.6,13.9,-13.7,-38.6,-13.7,131.3,-13.8,-58.7,-13.8,26.3,-14,143.7,-14,-46.3,-14.1,38.7,-14.2,-66.4,-14.2,18.6,-14.4,-54,-14.5,31,-14.6,-74,-14.7,-41.6,-14.7,128.4,-14.8,-61.6,-14.8,23.4,-15,-49.2,-15.1,35.8,-15.2,-69.3,-15.2,15.7,-15.3,48.2,-15.4,133.1,-15.4,-56.9,-15.5,28.1,-15.7,-44.5,-15.7,40.5,-15.7,125.5,-15.8,-64.5,-15.8,20.4,-16,-137.1,-16.1,32.8,-16.1,-104.7,-16.1,-19.7,-16.2,-157.2,-16.3,-124.7,-16.3,-177.3,-16.3,45.2,-16.3,-92.3,-16.4,130.2,-16.4,-7.3,-16.4,-144.8,-16.5,-112.3,-16.5,110.2,-16.7,-47.4,-16.7,175.1,-16.7,37.6,-16.7,122.6,-16.8,-67.5,-16.8,155,-16.9,17.5,-17,50,-17.1,-55.1,-17.1,29.9,-17.3,-42.7,-17.4,127.3,-17.4,-62.7,-17.5,22.2,-17.6,139.7,-17.7,-50.3,-17.7,34.6,-17.8,-70.4,-17.9,14.6,-18,47,-18,132,-18.1,-58,-18.1,27,-18.2,144.4,-18.3,-45.6,-18.4,124.4,-18.5,-65.7,-18.5,19.3,-18.6,136.8,-18.7,-53.3,-18.7,31.7,-19,-40.9,-19,44.1,-19,129.1,-19.1,-60.9,-19.1,24.1,-19.3,141.5,-19.3,-48.5,-19.4,121.4,-19.5,-68.6,-19.5,16.4,-19.6,48.9,-19.7,133.8,-19.7,-56.2,-19.8,28.8,-19.9,146.2,-20,-43.8,-20.1,126.2,-20.1,-63.9,-20.2,21.1,-20.3,138.6,-20.4,-51.5,-20.4,33.5,-20.4,118.5,-20.6,13.5,-20.7,45.9,-20.7,130.9,-20.8,-59.1,-20.8,25.9,-20.9,143.3,-21,-46.7,-21.1,123.2,-21.2,-66.8,-21.2,18.2,-21.3,135.6,-21.4,-54.4,-21.5,30.6,-21.5,115.6,-21.6,148,-21.7,-42,-21.7,43,-21.7,128,-21.8,-62,-21.8,22.9,-22,140.4,-22.1,-49.6,-22.1,35.3,-22.1,120.3,-22.2,-69.7,-22.2,15.3,-22.3,47.7,-22.4,132.7,-22.5,-57.3,-22.5,27.7,-22.6,145.1,-22.7,-44.9,-22.8,125.1,-22.9,-65,-22.9,20,-23,137.5,-23.1,-52.6,-23.1,32.4,-23.2,117.4,-23.3,149.9,-23.4,44.8,-23.4,129.8,-23.5,-60.2,-23.5,24.7,-23.7,142.2,-23.8,-47.8,-23.8,122.1,-23.9,-67.9,-24,17.1,-24.1,134.5,-24.2,-55.5,-24.2,29.5,-24.2,114.5,-24.3,146.9,-24.5,126.9,-24.6,-63.2,-24.6,21.8,-24.7,139.3,-24.8,-50.8,-24.9,34.2,-24.9,119.2,-25,-70.8,-25,151.7,-25.2,131.6,-25.2,-58.4,-25.3,26.6,-25.4,144,-25.6,123.9,-25.6,-66.1,-25.7,18.9,-25.8,136.3,-25.9,-53.7,-25.9,31.3,-26,116.3,-26.1,148.7,-26.2,128.7,-26.3,-61.4,-26.3,23.6,-26.5,141.1,-26.6,-49,-26.6,121,-26.7,-69,-26.7,153.5,-26.8,16,-26.9,133.4,-27,-56.6,-27,28.4,-27.2,145.8,-27.3,125.8,-27.4,-64.3,-27.4,20.7,-27.6,138.2,-27.7,-51.9,-27.7,118.1,-27.8,150.6,-28,130.5,-28.1,-59.5,-28.1,25.4,-28.3,142.9,-28.4,122.8,-28.5,-67.2,-28.5,17.8,-28.7,135.2,-28.8,-54.8,-28.8,30.2,-28.8,115.2,-28.9,147.6,-29.1,127.6,-29.2,-62.5,-29.2,22.5,-29.4,140,-29.4,-50.1,-29.5,119.9,-29.6,-70.1,-29.6,152.4,-29.8,132.3,-29.9,-57.7,-29.9,27.3,-30.1,144.7,-30.2,124.6,-30.3,-65.4,-30.3,19.6,-30.5,137,-30.6,-53,-30.6,117,-30.7,149.4,-30.9,129.4,-31,-60.7,-31,24.3,-31.2,141.8,-31.3,121.7,-31.4,-68.3,-31.6,134.1,-31.7,-55.9,-31.7,29.1,-31.9,146.5,-32,126.4,-32.1,-63.6,-32.2,21.4,-32.3,138.8,-32.5,118.8,-32.6,-71.2,-32.6,151.2,-32.8,-58.8,-32.9,26.1,-33,143.6,-33.2,123.5,-33.3,-66.5,-33.3,18.5,-33.5,135.9,-33.6,-54.1,-33.6,115.9,-33.7,148.3,-34,-61.8,-34.2,140.7,-34.5,-69.4,-34.9,145.4,-35.2,-64.7,-35.6,-72.4,-35.7,150.1,-35.9,-60,-36.1,142.5,-36.2,174.9,-36.4,-67.6,-36.9,147.2,-37.1,-62.9,-37.3,139.5,-37.6,-70.6,-37.9,-58.2,-38.1,144.3,-38.2,176.7,-38.3,-65.8,-38.8,-73.5,-39.4,173.8,-39.6,-68.7,-40.4,-64,-40.9,-71.7,-41.5,175.6,-41.7,-66.9,-42.2,147.9,-42.8,172.7,-43,-69.9,-43.8,-65.1,-44.1,169.8,-44.3,-72.8,-45.2,-68,-45.5,166.8,-46.6,-71,-47.4,-66.2,-48,-73.9,-48.9,-69.2,-50.4,-72.1,-51.9,-75,-52.9,-70.3,-65.1,-63,-66.8,111.7,-67.1,91.6,-67.4,124.1,-67.5,-66,-67.7,104,-67.9,51.5,-68,136.5,-68.1,83.9,-68.3,116.4,-68.5,63.9,-68.6,148.9,-68.7,96.3,-68.9,43.8,-69,128.8,-69.4,108.7,-69.5,56.2,-69.6,141.2,-69.8,88.7,-69.9,36.2,-70,121.1,-70.2,-68.9,-70.3,153.6,-70.3,16.1,-70.4,101.1,-70.6,48.6,-70.7,133.5,-70.9,81,-71,28.5,-71.1,113.5,-71.3,61,-71.4,145.9,-71.5,8.4,-71.6,93.4,-71.7,40.9,-71.9,125.9,-72,73.4,-72.1,-64.2,-72.1,158.3,-72.2,20.8,-72.3,105.8,-72.5,53.3,-72.6,138.3,-72.7,0.8,-72.8,85.8,-73,33.2,-73.1,118.2,-73.3,65.7,-73.4,150.7,-73.5,13.2,-73.6,98.2,-73.8,45.6,-73.8,-91.9,-73.9,130.6,-74,-6.9,-74.1,78.1,-74.2,163.1,-74.3,25.6,-74.4,110.5,-74.6,58,-74.7,-79.5,-74.7,143,-74.8,5.5,-74.9,-132,-74.9,90.5,-75.2,38,-75.2,-99.5,-75.3,122.9,-75.4,-14.6,-75.5,70.4,-75.6,-67.1,-75.6,155.4,-75.7,17.9,-75.8,-119.6,-75.9,102.9,-76.1,50.4,-76.1,-87.1,-76.2,135.3,-76.3,-2.2,-76.4,-139.7,-76.4,82.8,-76.7,30.3,-76.8,-107.2,-76.8,115.3,-76.9,-22.2,-77.1,62.8,-77.2,147.7,-77.3,10.2,-77.4,-127.3,-77.5,95.2,-77.7,42.7,-77.8,-94.8,-77.9,127.7,-78,-9.8,-78,-147.3,-78.1,75.2,-78.3,160.1,-78.4,22.6,-78.5,-114.9,-78.6,107.6,-78.7,-29.9,-78.8,55.1,-78.9,-82.4,-79,140.1,-79.1,2.6,-79.2,-134.9,-79.3,87.6,-79.4,-49.9,-79.6,35,-79.7,-102.5,-79.8,120,-79.9,-17.5,-80.1,67.5,-80.3,152.5,-80.4,15,-80.5,-122.5,-80.6,100,-80.9,47.4,-81.1,-90.1,-81.2,132.4,-81.3,-5.1,-81.4,-142.6,-81.5,79.9,-81.9,27.4,-82,-110.1,-82.1,112.4,-82.3,-25.1,-82.5,59.8,-82.7,-77.7,-82.8,144.8,-83,7.3,-83.1,-130.2,-83.3,92.3,-83.4,-45.2,-83.7,39.8,-83.9,-97.7,-84.1,124.8,-84.2,-12.7,-84.4,-150.3];
  var G = { rot: 140, tilt: 16, arcs: [], rings: [], nodes: [], landV: null, uni: null, grat: null, drag: null };

  function geoFor(code, name) {
    if (code && GEO[code]) return GEO[code];
    var s = ((code || "") + " " + (name || "")).toLowerCase(), k;
    for (k in GEO) if (s.indexOf(k) >= 0) return GEO[k];
    return [50.1, 8.7];
  }
  function toVec(lat, lon) {
    var la = lat * Math.PI / 180, lo = lon * Math.PI / 180;
    return [Math.cos(la) * Math.sin(lo), Math.sin(la), Math.cos(la) * Math.cos(lo)];
  }
  function proj(v, R, cx, cy) {
    var ro = G.rot * Math.PI / 180, ti = G.tilt * Math.PI / 180;
    var x = v[0] * Math.cos(ro) - v[2] * Math.sin(ro), z = v[0] * Math.sin(ro) + v[2] * Math.cos(ro), y = v[1];
    var y2 = y * Math.cos(ti) - z * Math.sin(ti), z2 = y * Math.sin(ti) + z * Math.cos(ti);
    return { x: cx + x * R, y: cy - y2 * R, z: z2 };
  }
  function fibPts(n) {
    var pts = [], ga = Math.PI * (3 - Math.sqrt(5));
    for (var i = 0; i < n; i++) { var y = 1 - 2 * (i + 0.5) / n, r = Math.sqrt(Math.max(0, 1 - y * y)), th = ga * i; pts.push([Math.cos(th) * r, y, Math.sin(th) * r]); }
    return pts;
  }
  function buildGrat() {
    var L = [], la, lo, i, line;
    for (la = -60; la <= 60; la += 30) { line = []; for (lo = -180; lo <= 180; lo += 6) line.push(toVec(la, lo)); L.push(line); }
    for (lo = -180; lo < 180; lo += 30) { line = []; for (i = -90; i <= 90; i += 6) line.push(toVec(i, lo)); L.push(line); }
    return L;
  }
  function drawGlobe(cv) {
    var ctx = null;
    try { ctx = cv.getContext("2d"); } catch (e) { ctx = null; }
    if (!ctx) return;
    var w = cv.clientWidth, h = cv.clientHeight;
    if (!w || !h) return;
    var dpr = window.devicePixelRatio || 1;
    if (cv.width !== Math.round(w * dpr) || cv.height !== Math.round(h * dpr)) { cv.width = Math.round(w * dpr); cv.height = Math.round(h * dpr); }
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    ctx.clearRect(0, 0, w, h);
    if (!G.landV) { G.landV = []; for (var li = 0; li < LAND_LL.length; li += 2) G.landV.push(toVec(LAND_LL[li], LAND_LL[li + 1])); }
    if (!G.uni) G.uni = fibPts(900);
    if (!G.grat) G.grat = buildGrat();
    var cx = w / 2, cy = h / 2, R = Math.min(w, h) * 0.42;
    /* 大气光晕（球外一圈紫色辉光） */
    var halo = ctx.createRadialGradient(cx, cy, R * 0.92, cx, cy, R * 1.32);
    halo.addColorStop(0, "rgba(" + ACC + ",.34)"); halo.addColorStop(1, "rgba(" + ACC + ",0)");
    ctx.fillStyle = halo; ctx.beginPath(); ctx.arc(cx, cy, R * 1.32, 0, 6.2832); ctx.fill();
    /* 球体本体（左上高光的深紫渐变） */
    var body = ctx.createRadialGradient(cx - R * 0.35, cy - R * 0.4, R * 0.1, cx, cy, R);
    body.addColorStop(0, "rgba(36,30,80,.94)"); body.addColorStop(1, "rgba(4,4,12,.97)");
    ctx.fillStyle = body; ctx.beginPath(); ctx.arc(cx, cy, R, 0, 6.2832); ctx.fill();
    ctx.strokeStyle = "rgba(" + ACC + ",.55)"; ctx.lineWidth = 1.2; ctx.stroke();
    /* 经纬线 */
    ctx.lineWidth = 0.6; ctx.strokeStyle = "rgba(" + ACC + ",.13)";
    var gi, gj, p, started;
    for (gi = 0; gi < G.grat.length; gi++) {
      ctx.beginPath(); started = false;
      for (gj = 0; gj < G.grat[gi].length; gj++) { p = proj(G.grat[gi][gj], R, cx, cy); if (p.z > 0) { if (!started) { ctx.moveTo(p.x, p.y); started = true; } else ctx.lineTo(p.x, p.y); } else started = false; }
      ctx.stroke();
    }
    /* 球面底点（均匀点阵，衬在陆地点之下） */
    ctx.fillStyle = "rgb(" + ACC + ")";
    for (gi = 0; gi < G.uni.length; gi++) { p = proj(G.uni[gi], R, cx, cy); if (p.z > 0) { ctx.globalAlpha = 0.05 + 0.1 * p.z; ctx.fillRect(p.x - 0.6, p.y - 0.6, 1.2, 1.2); } }
    /* 陆地点阵（亮） */
    for (gi = 0; gi < G.landV.length; gi++) { p = proj(G.landV[gi], R, cx, cy); if (p.z > 0) { ctx.globalAlpha = 0.22 + 0.78 * p.z; ctx.fillRect(p.x - 1, p.y - 1, 2, 2); } }
    ctx.globalAlpha = 1;
    /* 光弧（真实日志） */
    var now = performance.now();
    G.arcs = G.arcs.filter(function (a) { return now - a.t0 < a.dur + 700; });
    G.arcs.forEach(function (a) {
      var pr = (now - a.t0) / a.dur; if (pr < 0) return; if (pr > 1) pr = 1;
      var va = toVec(a.from[0], a.from[1]), vb = toVec(a.to[0], a.to[1]);
      var dot = va[0] * vb[0] + va[1] * vb[1] + va[2] * vb[2]; if (dot > 1) dot = 1; if (dot < -1) dot = -1;
      var ang = Math.acos(dot), sinA = Math.sin(ang);
      var col = a.ok ? ACC2 : ERRC;
      var tail = Math.max(0, pr - 0.32), steps = 16, prev = null, t, s1, s2, v, alt, i;
      var sp = proj(va, R, cx, cy);
      if (sp.z > 0) { ctx.beginPath(); ctx.arc(sp.x, sp.y, 2, 0, 6.2832); ctx.fillStyle = "rgba(255,255,255," + (0.7 * (1 - pr)) + ")"; ctx.fill(); }
      ctx.lineWidth = 1.6;
      for (i = 0; i <= steps; i++) {
        t = tail + (pr - tail) * i / steps;
        if (sinA < 1e-4) v = va; else { s1 = Math.sin((1 - t) * ang) / sinA; s2 = Math.sin(t * ang) / sinA; v = [va[0] * s1 + vb[0] * s2, va[1] * s1 + vb[1] * s2, va[2] * s1 + vb[2] * s2]; }
        alt = 1 + 0.24 * ang * Math.sin(Math.PI * t);
        p = proj([v[0] * alt, v[1] * alt, v[2] * alt], R, cx, cy);
        if (prev && p.z > -0.25) { ctx.beginPath(); ctx.moveTo(prev.x, prev.y); ctx.lineTo(p.x, p.y); ctx.strokeStyle = "rgba(" + col + "," + (0.14 + 0.75 * (i / steps)) + ")"; ctx.stroke(); }
        prev = p;
        if (i === steps && p.z > 0) {
          ctx.save(); ctx.shadowColor = "rgb(" + col + ")"; ctx.shadowBlur = 12;
          ctx.beginPath(); ctx.arc(p.x, p.y, 2.4, 0, 6.2832); ctx.fillStyle = "rgba(" + col + ",.95)"; ctx.fill(); ctx.restore();
          ctx.beginPath(); ctx.arc(p.x, p.y, 6, 0, 6.2832); ctx.fillStyle = "rgba(" + col + ",.22)"; ctx.fill();
        }
      }
      if (pr >= 1 && !a.landed) { a.landed = true; G.rings.push({ at: a.to, t0: now, ok: a.ok }); }
    });
    /* 落点涟漪 */
    G.rings = G.rings.filter(function (r) { return now - r.t0 < 950; });
    G.rings.forEach(function (r) {
      var rp = (now - r.t0) / 950;
      p = proj(toVec(r.at[0], r.at[1]), R, cx, cy);
      if (p.z > 0) { ctx.beginPath(); ctx.arc(p.x, p.y, 3 + rp * 17, 0, 6.2832); ctx.strokeStyle = "rgba(" + (r.ok === false ? ERRC : ACC2) + "," + (0.55 * (1 - rp)) + ")"; ctx.lineWidth = 1.2; ctx.stroke(); }
    });
    /* 提供商节点：辉光点 + 脉冲环 + 标签 */
    G.nodes.forEach(function (n) {
      p = proj(toVec(n.geo[0], n.geo[1]), R, cx, cy);
      if (p.z <= 0) return;
      var pulse = (Math.sin(now / 500 + n.geo[0] * 9) + 1) / 2;
      ctx.save(); ctx.shadowColor = "rgb(" + ACC + ")"; ctx.shadowBlur = 14;
      ctx.beginPath(); ctx.arc(p.x, p.y, 3.4, 0, 6.2832); ctx.fillStyle = "rgba(196,181,253,.98)"; ctx.fill(); ctx.restore();
      ctx.beginPath(); ctx.arc(p.x, p.y, 4 + pulse * 10, 0, 6.2832); ctx.strokeStyle = "rgba(" + ACC + "," + (0.55 * (1 - pulse)) + ")"; ctx.lineWidth = 1; ctx.stroke();
      if (p.z > 0.22) { ctx.font = "10px 'JetBrains Mono', monospace"; ctx.fillStyle = "rgba(255,255,255," + Math.min(0.92, p.z + 0.1) + ")"; ctx.fillText(n.name, p.x + 8, p.y - 8); }
    });
  }
  function globeLoop() {
    requestAnimationFrame(globeLoop);
    if (document.hidden) return;
    var cv = document.getElementById("nxGlobe");
    if (!cv) return;
    var wrap = document.getElementById("tab-overview");
    if (!wrap || wrap.classList.contains("hide")) return;
    if (!G.drag && !reduced) G.rot += 0.05;
    drawGlobe(cv);
  }
  document.addEventListener("pointerdown", function (e) {
    if (e.target && e.target.id === "nxGlobe") { G.drag = { x: e.clientX, y: e.clientY, rot: G.rot, tilt: G.tilt }; if (e.target.setPointerCapture) { try { e.target.setPointerCapture(e.pointerId); } catch (err) {} } }
  });
  document.addEventListener("pointermove", function (e) { if (G.drag) { G.rot = G.drag.rot + (e.clientX - G.drag.x) * 0.25; G.tilt = Math.max(-8, Math.min(55, G.drag.tilt + (e.clientY - G.drag.y) * 0.15)); } });
  document.addEventListener("pointerup", function () { G.drag = null; });

  window.nxGlobeRender = function (j) {
    try { nxGlobeRenderInner(j); } catch (e) {}
  };
  function setGb(id, txt) { var e = document.getElementById(id); if (e) e.textContent = txt; }
  function nxGlobeRenderInner(j) {
    var seen = {}, nodes = [], healthy = 0, total = 0;
    (j.keysList || []).forEach(function (x) {
      total++;
      if (x.status === "healthy") healthy++;
      if (!seen[x.provider]) { seen[x.provider] = 1; var nm = providerName(x.provider); nodes.push({ code: x.provider, name: nm, geo: geoFor(x.provider, nm) }); }
    });
    G.nodes = nodes;
    setGb("gbProviders", String(nodes.length));
    setGb("gbKeys", total ? healthy + "/" + total : "—");
    if (typeof api !== "function") return;
    api("/logs").then(function (lj) {
      var rows = (lj.logs || []).slice(0, 22);
      if (rows.length) {
        var okN = rows.filter(function (l) { return l.ok; }).length;
        setGb("gbRate", (okN / rows.length * 100).toFixed(1) + "%");
      }
      rows.slice().reverse().forEach(function (l, idx) {
        if (!l.provider) return;
        var to = geoFor(l.provider, "");
        var from = CITIES[Math.floor(Math.random() * CITIES.length)];
        setTimeout(function () {
          G.arcs.push({ from: from, to: to, ok: !!l.ok, t0: performance.now(), dur: 1500 });
          if (G.arcs.length > 42) G.arcs.splice(0, G.arcs.length - 42);
        }, idx * 240);
      });
    }).catch(function () {});
  }
  requestAnimationFrame(globeLoop);
})();
`;


// ---------- 路由 ----------
function corsResp() {
  return new Response(null, { headers: { "access-control-allow-origin": "*", "access-control-allow-methods": "GET, POST, OPTIONS", "access-control-allow-headers": "authorization, content-type" } });
}

export default {
  async fetch(req, env, ctx) {
    const url = new URL(req.url);
    const path = url.pathname;
    try {
      await ensureSchema(env);
      if (path === "/v1/chat/completions" || path === "/v1/embeddings") {
        if (req.method === "OPTIONS") return corsResp();
        if (req.method === "POST") return handleInference(env, req, path === "/v1/embeddings" ? "embedding" : "chat", ctx);
      }
      if (path === "/v1/models" && req.method === "GET") return handleModels(env, req);

      const adminBase = (env.ADMIN_PATH || "/admin").replace(/\/+$/, "") || "/admin";
      if (path === adminBase + "/" && req.method === "GET") {
        return new Response(null, { status: 302, headers: { location: adminBase } });
      }
      if (path === adminBase && req.method === "GET") {
        const headers = { "content-type": "text/html; charset=utf-8", "cache-control": "no-store",
          "x-frame-options": "DENY", "referrer-policy": "no-referrer", "x-content-type-options": "nosniff",
          "content-security-policy": "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; frame-ancestors 'none'" };
        if (await checkSession(env, req)) return new Response(APP_HTML.split("__ADMIN_BASE__").join(adminBase), { headers: headers });
        // 登录页开机动画的计数用真实数据（渠道/预设/网关密钥/日志条数）；查失败用演示数兜底
        let loginHtml = LOGIN_HTML;
        try {
          const bc = await env.DB.prepare("SELECT (SELECT COUNT(*) FROM api_keys) c1, (SELECT COUNT(*) FROM presets) c2, (SELECT COUNT(*) FROM gw_keys) c3, (SELECT COUNT(*) FROM logs) c4").first();
          if (bc) loginHtml = loginHtml.split("__BOOT_C1__").join(String(bc.c1)).split("__BOOT_C2__").join(String(bc.c2)).split("__BOOT_C3__").join(String(bc.c3)).split("__BOOT_C4__").join(String(bc.c4));
        } catch (e) {}
        loginHtml = loginHtml.split("__BOOT_C1__").join("5").split("__BOOT_C2__").join("12").split("__BOOT_C3__").join("4").split("__BOOT_C4__").join("3000");
        return new Response(loginHtml.split("__ADMIN_BASE__").join(adminBase), { headers: headers });
      }
      if (path === adminBase + "/app.js" && req.method === "GET") {
        if (!(await checkSession(env, req))) {
          return new Response("404 Not Found", { status: 404, headers: { "content-type": "text/plain; charset=utf-8" } });
        }
        return new Response(APP_JS, { headers: { "content-type": "text/javascript; charset=utf-8", "cache-control": "no-store", "x-content-type-options": "nosniff" } });
      }
      if (path.indexOf(adminBase + "/api/") === 0) {
        return handleAdminApi(env, req, path.slice(adminBase.length), adminBase, ctx);
      }
      // 其余路径一律装作不存在：不暴露这是什么服务、部署在哪里
      return new Response("404 Not Found", { status: 404, headers: { "content-type": "text/plain; charset=utf-8" } });
    } catch (e) {
      return errResp("Internal Server Error", 500);
    }
  },
};
