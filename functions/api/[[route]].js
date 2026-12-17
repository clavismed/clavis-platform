// Clavis API - Zero-Dependency Cloudflare Pages Functions + Turso HTTP Pipeline
const TURSO_TIMEOUT_MS = 12000;

function jsonResp(data, status = 200, extraHeaders = {}) {
  return new Response(JSON.stringify(data), {
    status,
    headers: {
      "Content-Type": "application/json; charset=utf-8",
      "Cache-Control": "no-store",
      ...extraHeaders
    }
  });
}

function b64urlEncode(bytes) {
  let str = "";
  for (let i = 0; i < bytes.length; i++) str += String.fromCharCode(bytes[i]);
  return btoa(str).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}

function b64urlDecodeToBytes(str) {
  const pad = "=".repeat((4 - (str.length % 4)) % 4);
  const bin = atob(str.replace(/-/g, "+").replace(/_/g, "/") + pad);
  const out = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
  return out;
}

async function signJWT(payload, secret) {
  const enc = new TextEncoder();
  const header = b64urlEncode(enc.encode(JSON.stringify({ alg: "HS256", typ: "JWT" })));
  const body = b64urlEncode(enc.encode(JSON.stringify(payload)));
  const key = await crypto.subtle.importKey(
    "raw", enc.encode(secret), { name: "HMAC", hash: "SHA-256" }, false, ["sign"]
  );
  const sig = new Uint8Array(await crypto.subtle.sign("HMAC", key, enc.encode(`${header}.${body}`)));
  return `${header}.${body}.${b64urlEncode(sig)}`;
}

async function verifyJWT(token, secret) {
  if (!token || typeof token !== "string") return null;
  const parts = token.split(".");
  if (parts.length !== 3) return null;
  try {
    const enc = new TextEncoder();
    const key = await crypto.subtle.importKey(
      "raw", enc.encode(secret), { name: "HMAC", hash: "SHA-256" }, false, ["verify"]
    );
    const ok = await crypto.subtle.verify(
      "HMAC", key, b64urlDecodeToBytes(parts[2]), enc.encode(`${parts[0]}.${parts[1]}`)
    );
    if (!ok) return null;
    const payload = JSON.parse(new TextDecoder().decode(b64urlDecodeToBytes(parts[1])));
    if (payload.exp && Date.now() / 1000 > payload.exp) return null;
    return payload;
  } catch {
    return null;
  }
}

function parseCookies(req) {
  const raw = req.headers.get("Cookie") || "";
  const out = {};
  for (const part of raw.split(";")) {
    const idx = part.indexOf("=");
    if (idx > 0) out[part.slice(0, idx).trim()] = decodeURIComponent(part.slice(idx + 1).trim());
  }
  return out;
}

function toTursoArg(v) {
  if (v === null || v === undefined) return { type: "null" };
  if (typeof v === "boolean") return { type: "integer", value: v ? "1" : "0" };
  if (typeof v === "number") {
    return Number.isInteger(v)
      ? { type: "integer", value: String(v) }
      : { type: "float", value: v };
  }
  return { type: "text", value: String(v) };
}

function parseTursoResult(resItem) {
  if (!resItem || resItem.type === "error") {
    throw new Error(resItem?.error?.message || "Turso query failed");
  }
  const result = resItem.response?.result;
  if (!result) return [];
  const cols = (result.cols || []).map((c) => c.name);
  return (result.rows || []).map((row) => {
    const obj = {};
    for (let i = 0; i < cols.length; i++) {
      const cell = row[i];
      if (!cell || cell.type === "null") obj[cols[i]] = null;
      else if (cell.type === "integer") obj[cols[i]] = Number(cell.value);
      else if (cell.type === "float") obj[cols[i]] = Number(cell.value);
      else obj[cols[i]] = cell.value;
    }
    return obj;
  });
}

async function tursoPipeline(env, stmts) {
  const baseUrl = (env.TURSO_DATABASE_URL || "").replace(/^libsql:\/\//, "https://").replace(/\/$/, "");
  const requests = stmts.map((s) => ({
    type: "execute",
    stmt: { sql: s.sql, args: (s.args || []).map(toTursoArg) }
  }));
  requests.push({ type: "close" });

  const resp = await fetch(`${baseUrl}/v2/pipeline`, {
    method: "POST",
    headers: {
      Authorization: `Bearer ${env.TURSO_AUTH_TOKEN}`,
      "Content-Type": "application/json"
    },
    body: JSON.stringify({ requests })
  });
  if (!resp.ok) throw new Error(`Turso HTTP ${resp.status}`);
  const data = await resp.json();
  return stmts.map((_, idx) => parseTursoResult(data.results[idx]));
}

async function getAuthUser(request, env) {
  const cookies = parseCookies(request);
  const payload = await verifyJWT(cookies.clavis_session, env.JWT_SECRET);
  if (!payload || !payload.uid || !payload.sid) return null;
  const [rows] = await tursoPipeline(env, [{
    sql: "SELECT id, email, display_alias, exam_family, specialty_group, target_year, career_stage, whatsapp_optin, dpdp_consent_at, active_session_token, hourly_q_count, hourly_window_start FROM users WHERE id = ? LIMIT 1",
    args: [payload.uid]
  }]);
  const user = rows[0];
  if (!user || user.active_session_token !== payload.sid) return null;
  return user;
}

function stripQuestionSecret(q) {
  return {
    id: q.id,
    exam_family: q.exam_family,
    specialty_group: q.specialty_group,
    system_slug: q.system_slug,
    subtopic: q.subtopic,
    pool_type: q.pool_type,
    yield_tier: q.yield_tier,
    source_origin: q.source_origin,
    pyq_tag: q.pyq_tag,
    difficulty: q.difficulty,
    stem: q.stem,
    options: JSON.parse(q.options_json || "[]"),
    image_url: q.image_url,
    image_license: q.image_license,
    image_attribution: q.image_attribution,
    guideline_version: q.guideline_version
  };
}

export async function onRequest(context) {
  const { request, env } = context;
  const url = new URL(request.url);
  const path = url.pathname;
  const method = request.method.toUpperCase();

  try {
    // 1. HEALTH CHECK
    if (path === "/api/health" && method === "GET") {
      const [counts] = await tursoPipeline(env, [{
        sql: "SELECT (SELECT count(*) FROM questions) AS q_cnt, (SELECT count(*) FROM pearls_notes) AS p_cnt"
      }]);
      return jsonResp({ ok: true, brand: "Clavis", ...counts[0] });
    }

    // 2. GOOGLE OAUTH LOGIN
    if (path === "/api/auth/login" && method === "GET") {
      const state = crypto.randomUUID();
      const redirectUri = `${url.origin}/api/auth/callback`;
      const gUrl = new URL("https://accounts.google.com/o/oauth2/v2/auth");
      gUrl.searchParams.set("client_id", env.GOOGLE_CLIENT_ID);
      gUrl.searchParams.set("redirect_uri", redirectUri);
      gUrl.searchParams.set("response_type", "code");
      gUrl.searchParams.set("scope", "openid email profile");
      gUrl.searchParams.set("state", state);
      gUrl.searchParams.set("prompt", "select_account");
      return new Response(null, {
        status: 302,
        headers: {
          Location: gUrl.toString(),
          "Set-Cookie": `clavis_oauth_state=${state}; HttpOnly; Secure; SameSite=Lax; Path=/; Max-Age=600`
        }
      });
    }

    // 3. GOOGLE OAUTH CALLBACK (Rotates single-session token cleanly)
    if (path === "/api/auth/callback" && method === "GET") {
      const code = url.searchParams.get("code");
      const state = url.searchParams.get("state");
      const cookies = parseCookies(request);
      if (!code || !state || state !== cookies.clavis_oauth_state) {
        return new Response("OAuth state mismatch. Please retry login.", { status: 400 });
      }
      const tokenRes = await fetch("https://oauth2.googleapis.com/token", {
        method: "POST",
        headers: { "Content-Type": "application/x-www-form-urlencoded" },
        body: new URLSearchParams({
          code,
          client_id: env.GOOGLE_CLIENT_ID,
          client_secret: env.GOOGLE_CLIENT_SECRET,
          redirect_uri: `${url.origin}/api/auth/callback`,
          grant_type: "authorization_code"
        })
      });
      if (!tokenRes.ok) return new Response("Google token exchange failed.", { status: 400 });
      const tok = await tokenRes.json();

      const uRes = await fetch("https://openidconnect.googleapis.com/v1/userinfo", {
        headers: { Authorization: `Bearer ${tok.access_token}` }
      });
      if (!uRes.ok) return new Response("Failed to load Google profile.", { status: 400 });
      const gUser = await uRes.json();

      const [existing] = await tursoPipeline(env, [{
        sql: "SELECT id, display_alias FROM users WHERE google_sub = ? LIMIT 1",
        args: [gUser.sub]
      }]);

      const sid = crypto.randomUUID();
      let uid, alias;
      if (existing.length > 0) {
        uid = existing[0].id;
        alias = existing[0].display_alias;
        await tursoPipeline(env, [
          { sql: "UPDATE users SET active_session_token = ?, email = ? WHERE id = ?", args: [sid, gUser.email, uid] },
          { sql: "INSERT INTO audit_logs (user_id, event_type) VALUES (?, 'LOGIN')", args: [uid] }
        ]);
      } else {
        uid = "usr_" + crypto.randomUUID().replace(/-/g, "").slice(0, 16);
        alias = "Surgeon_" + Math.floor(1000 + Math.random() * 9000);
        await tursoPipeline(env, [
          {
            sql: "INSERT INTO users (id, google_sub, email, display_alias, dpdp_consent_at, active_session_token) VALUES (?, ?, ?, ?, '', ?)",
            args: [uid, gUser.sub, gUser.email, alias, sid]
          },
          { sql: "INSERT INTO audit_logs (user_id, event_type) VALUES (?, 'LOGIN')", args: [uid] }
        ]);
      }

      const jwt = await signJWT(
        { uid, sid, alias, exp: Math.floor(Date.now() / 1000) + 2592000 },
        env.JWT_SECRET
      );
      const headers = new Headers({ Location: "/" });
      headers.append("Set-Cookie", `clavis_session=${jwt}; HttpOnly; Secure; SameSite=Lax; Path=/; Max-Age=2592000`);
      headers.append("Set-Cookie", "clavis_oauth_state=; HttpOnly; Secure; SameSite=Lax; Path=/; Max-Age=0");
      return new Response(null, { status: 302, headers });
    }

    // 4. LOGOUT
    if (path === "/api/auth/logout" && method === "POST") {
      const user = await getAuthUser(request, env);
      if (user) {
        await tursoPipeline(env, [{ sql: "UPDATE users SET active_session_token = NULL WHERE id = ?", args: [user.id] }]);
      }
      return jsonResp({ ok: true }, 200, {
        "Set-Cookie": "clavis_session=; HttpOnly; Secure; SameSite=Lax; Path=/; Max-Age=0"
      });
    }

    // 5. CURRENT USER & DASHBOARD STATS
    if (path === "/api/me" && method === "GET") {
      const user = await getAuthUser(request, env);
      const [sysRows, totalRows, pearlRows] = await tursoPipeline(env, [
        { sql: "SELECT system_slug, count(*) AS cnt FROM questions WHERE pool_type = 'QBANK_CORE' GROUP BY system_slug ORDER BY system_slug" },
        { sql: "SELECT count(*) AS total_q FROM questions WHERE pool_type = 'QBANK_CORE'" },
        { sql: "SELECT count(*) AS total_p FROM pearls_notes" }
      ]);
      if (!user) {
        return jsonResp({
          authenticated: false,
          catalog: { systems: sysRows, total_questions: totalRows[0]?.total_q || 0, total_pearls: pearlRows[0]?.total_p || 0 }
        });
      }
      const [batches, fsrsRows] = await tursoPipeline(env, [
        { sql: "SELECT mode, ref_id, total_qs, correct_cnt, wrong_cnt, score, time_spent_sec, completed_at FROM session_batches WHERE user_id = ? ORDER BY completed_at DESC LIMIT 30", args: [user.id] },
        { sql: "SELECT system_slug, fsrs_cards_json FROM user_fsrs_buckets WHERE user_id = ?", args: [user.id] }
      ]);
      return jsonResp({
        authenticated: true,
        user: {
          id: user.id,
          alias: user.display_alias,
          email_masked: user.email.replace(/(.{2}).+(@.+)/, "$1***$2"),
          exam_family: user.exam_family,
          specialty_group: user.specialty_group,
          target_year: user.target_year,
          career_stage: user.career_stage,
          needs_consent: !user.dpdp_consent_at,
          whatsapp_saved: Boolean(user.whatsapp_optin)
        },
        catalog: { systems: sysRows, total_questions: totalRows[0]?.total_q || 0, total_pearls: pearlRows[0]?.total_p || 0 },
        recent_batches: batches,
        fsrs_buckets: fsrsRows
      });
    }

    // 6. SAVE DPDP CONSENT & PROFILE
    if (path === "/api/user/profile" && method === "POST") {
      const user = await getAuthUser(request, env);
      if (!user) return jsonResp({ error: "Login required" }, 401);
      const body = await request.json();
      if (!body.dpdp_confirmed) return jsonResp({ error: "18+ & DPDP consent required" }, 400);
      const consentTs = user.dpdp_consent_at || new Date().toISOString();
      const targetYear = Number(body.target_year) || 2027;
      const stage = String(body.career_stage || "MS_RESIDENT").slice(0, 30);
      const wa = body.whatsapp_optin ? String(body.whatsapp_optin).replace(/[^0-9+]/g, "").slice(0, 16) : user.whatsapp_optin;
      await tursoPipeline(env, [{
        sql: "UPDATE users SET dpdp_consent_at = ?, target_year = ?, career_stage = ?, whatsapp_optin = ? WHERE id = ?",
        args: [consentTs, targetYear, stage, wa, user.id]
      }]);
      return jsonResp({ ok: true });
    }

    // 7. DPDP DATA EXPORT
    if (path === "/api/user/export" && method === "GET") {
      const user = await getAuthUser(request, env);
      if (!user) return jsonResp({ error: "Login required" }, 401);
      const [batches, fsrs, mods] = await tursoPipeline(env, [
        { sql: "SELECT * FROM session_batches WHERE user_id = ?", args: [user.id] },
        { sql: "SELECT * FROM user_fsrs_buckets WHERE user_id = ?", args: [user.id] },
        { sql: "SELECT id, title, created_at FROM custom_modules WHERE creator_id = ?", args: [user.id] },
        { sql: "INSERT INTO audit_logs (user_id, event_type) VALUES (?, 'EXPORT_DATA')", args: [user.id] }
      ]);
      return jsonResp({
        exported_at: new Date().toISOString(),
        profile: { alias: user.display_alias, email: user.email, target_year: user.target_year, career_stage: user.career_stage, dpdp_consent_at: user.dpdp_consent_at },
        sessions: batches,
        fsrs_error_journal: fsrs,
        custom_modules: mods
      });
    }

    // 8. DPDP ACCOUNT DELETION (Right to Erasure)
    if (path === "/api/user/delete" && method === "POST") {
      const user = await getAuthUser(request, env);
      if (!user) return jsonResp({ error: "Login required" }, 401);
      await tursoPipeline(env, [
        { sql: "INSERT INTO audit_logs (user_id, event_type) VALUES (?, 'DELETE_ACCOUNT')", args: [user.id] },
        { sql: "DELETE FROM users WHERE id = ?", args: [user.id] }
      ]);
      return jsonResp({ ok: true, deleted: true }, 200, {
        "Set-Cookie": "clavis_session=; HttpOnly; Secure; SameSite=Lax; Path=/; Max-Age=0"
      });
    }

    // 9. PUBLIC SAMPLE SPRINT (3 Questions, Stems Only - Value-First Soft Gate)
    if (path === "/api/sample" && method === "GET") {
      const [qs] = await tursoPipeline(env, [{
        sql: "SELECT id, exam_family, specialty_group, system_slug, subtopic, pool_type, yield_tier, source_origin, pyq_tag, difficulty, stem, options_json, image_url, image_license, image_attribution, guideline_version FROM questions WHERE pool_type = 'QBANK_CORE' ORDER BY id LIMIT 3"
      }]);
      return jsonResp({ sample: true, questions: qs.map(stripQuestionSecret) });
    }

    // 10. AUTHENTICATED QUESTIONS FETCH (Answers Stripped + 250/hr Anti-Scraper Cap)
    if (path === "/api/questions" && method === "GET") {
      const user = await getAuthUser(request, env);
      if (!user) return jsonResp({ error: "Sign in with Google (100% Free) to access the full QBank." }, 401);

      // Hourly velocity check (anti-scraper)
      const now = Date.now();
      const winStart = user.hourly_window_start ? Date.parse(user.hourly_window_start) : 0;
      const inWindow = (now - winStart) < 3600000;
      const curCount = inWindow ? (user.hourly_q_count || 0) : 0;
      if (curCount >= 250) {
        await tursoPipeline(env, [{ sql: "INSERT INTO audit_logs (user_id, event_type) VALUES (?, 'RATE_LIMIT')", args: [user.id] }]);
        return jsonResp({ error: "Hourly study velocity limit (250 Qs/hr) reached. Please resume shortly." }, 429);
      }

      const system = url.searchParams.get("system") || "ALL";
      const tier = url.searchParams.get("tier") || "ALL";
      const customId = url.searchParams.get("custom_id");
      const limit = Math.min(Math.max(Number(url.searchParams.get("limit")) || 15, 1), 50);

      let rows = [];
      if (customId) {
        const [cm] = await tursoPipeline(env, [{ sql: "SELECT qids_json FROM custom_modules WHERE id = ? LIMIT 1", args: [customId] }]);
        if (!cm.length) return jsonResp({ error: "Custom module not found." }, 404);
        const qids = JSON.parse(cm[0].qids_json || "[]").slice(0, 50);
        if (qids.length) {
          const ph = qids.map(() => "?").join(",");
          const [qRows] = await tursoPipeline(env, [
            { sql: `SELECT id, exam_family, specialty_group, system_slug, subtopic, pool_type, yield_tier, source_origin, pyq_tag, difficulty, stem, options_json, image_url, image_license, image_attribution, guideline_version FROM questions WHERE id IN (${ph})`, args: qids },
            { sql: "UPDATE custom_modules SET plays_count = plays_count + 1 WHERE id = ?", args: [customId] }
          ]);
          rows = qRows;
        }
      } else {
        const conds = ["pool_type = 'QBANK_CORE'"];
        const args = [];
        if (system !== "ALL") { conds.push("system_slug = ?"); args.push(system); }
        if (tier !== "ALL") { conds.push("yield_tier = ?"); args.push(tier); }
        args.push(limit);
        const [qRows] = await tursoPipeline(env, [{
          sql: `SELECT id, exam_family, specialty_group, system_slug, subtopic, pool_type, yield_tier, source_origin, pyq_tag, difficulty, stem, options_json, image_url, image_license, image_attribution, guideline_version FROM questions WHERE ${conds.join(" AND ")} ORDER BY id LIMIT ?`,
          args
        }]);
        rows = qRows;
      }

      const newStart = inWindow ? user.hourly_window_start : new Date(now).toISOString();
      await tursoPipeline(env, [{
        sql: "UPDATE users SET hourly_q_count = ?, hourly_window_start = ? WHERE id = ?",
        args: [curCount + rows.length, newStart, user.id]
      }]);

      return jsonResp({
        watermark: `${user.display_alias} · ${user.id.slice(-6)}`,
        questions: rows.map(stripQuestionSecret)
      });
    }

    // 11. SERVER-SIDE GRADING & EXPLANATION REVEAL (Never Exposes Keys Before Submission)
    if (path === "/api/grade" && method === "POST") {
      const body = await request.json();
      const isSample = Boolean(body.sample);
      const user = await getAuthUser(request, env);
      if (!isSample && !user) return jsonResp({ error: "Login required" }, 401);

      const qid = String(body.qid || "");
      const sel = body.selected_key ? String(body.selected_key).toUpperCase() : null;
      const timedOut = Boolean(body.timed_out);

      const [qRows] = await tursoPipeline(env, [{
        sql: "SELECT * FROM questions WHERE id = ? LIMIT 1",
        args: [qid]
      }]);
      const q = qRows[0];
      if (!q) return jsonResp({ error: "Question not found" }, 404);

      const isCorrect = Boolean(!timedOut && sel && sel === q.correct_key);
      let optCounts = { A: 0, B: 0, C: 0, D: 0 };
      try { optCounts = JSON.parse(q.option_counts_json || '{"A":0,"B":0,"C":0,"D":0}'); } catch {}
      if (sel && optCounts[sel] !== undefined) optCounts[sel] += 1;
      const newTotal = (q.total_attempts || 0) + (sel ? 1 : 0);

      const stmts = [];
      if (sel) {
        stmts.push({
          sql: "UPDATE questions SET total_attempts = ?, option_counts_json = ? WHERE id = ?",
          args: [newTotal, JSON.stringify(optCounts), q.id]
        });
      }
      if (q.linked_pearl_id) {
        stmts.push({
          sql: "SELECT id, title, pearl_type, summary_md, big3_citations_json FROM pearls_notes WHERE id = ? LIMIT 1",
          args: [q.linked_pearl_id]
        });
      }
      let linkedPearl = null;
      if (stmts.length) {
        const res = await tursoPipeline(env, stmts);
        if (q.linked_pearl_id) {
          const pRows = sel ? res[1] : res[0];
          if (pRows && pRows[0]) {
            linkedPearl = {
              ...pRows[0],
              big3_citations: JSON.parse(pRows[0].big3_citations_json || "{}")
            };
          }
        }
      }

      const optionPcts = {};
      for (const k of ["A", "B", "C", "D"]) {
        optionPcts[k] = newTotal > 0 ? Math.round(((optCounts[k] || 0) / newTotal) * 100) : 0;
      }

      return jsonResp({
        qid: q.id,
        is_correct: isCorrect,
        timed_out: timedOut,
        correct_key: q.correct_key,
        pivot_clue: q.pivot_clue,
        verdict_1line: q.verdict_1line,
        distractor_flips: JSON.parse(q.distractor_flips_json || "{}"),
        visual_aid_md: q.visual_aid_md,
        big3_refs: JSON.parse(q.big3_refs_json || "{}"),
        textbook_nuance: q.textbook_nuance,
        total_attempts: newTotal,
        option_pcts: optionPcts,
        linked_pearl: linkedPearl
      });
    }

    // 12. BATCHED SESSION & FSRS SYNC (1 Row per Sprint / GT Section -> 95% Write Savings!)
    if (path === "/api/session/batch" && method === "POST") {
      const user = await getAuthUser(request, env);
      if (!user) return jsonResp({ error: "Login required" }, 401);
      const b = await request.json();
      const batchId = "bat_" + crypto.randomUUID().replace(/-/g, "").slice(0, 14);
      const stmts = [{
        sql: `INSERT INTO session_batches
          (id, user_id, mode, ref_id, section_num, total_qs, correct_cnt, wrong_cnt, skipped_cnt, score, time_spent_sec, answers_blob_json)
          VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        args: [
          batchId, user.id, String(b.mode || "TUTOR"), String(b.ref_id || "ALL"),
          Number(b.section_num || 1), Number(b.total_qs || 0), Number(b.correct_cnt || 0),
          Number(b.wrong_cnt || 0), Number(b.skipped_cnt || 0), Number(b.score || 0),
          Number(b.time_spent_sec || 0), JSON.stringify(b.answers || [])
        ]
      }];
      if (b.fsrs_updates && typeof b.fsrs_updates === "object") {
        for (const [sysSlug, cardsObj] of Object.entries(b.fsrs_updates)) {
          stmts.push({
            sql: `INSERT INTO user_fsrs_buckets (user_id, system_slug, fsrs_cards_json, updated_at)
                  VALUES (?, ?, ?, CURRENT_TIMESTAMP)
                  ON CONFLICT(user_id, system_slug) DO UPDATE SET fsrs_cards_json = excluded.fsrs_cards_json, updated_at = CURRENT_TIMESTAMP`,
            args: [user.id, sysSlug, JSON.stringify(cardsObj)]
          });
        }
      }
      await tursoPipeline(env, stmts);
      return jsonResp({ ok: true, batch_id: batchId });
    }

    // 13. PEARLS LIBRARY (2 Free Samples if Logged Out, Full Library When Logged In)
    if (path === "/api/pearls" && method === "GET") {
      const user = await getAuthUser(request, env);
      const lim = user ? 100 : 2;
      const [rows] = await tursoPipeline(env, [{
        sql: "SELECT id, system_slug, title, pearl_type, summary_md, big3_citations_json, guideline_version FROM pearls_notes ORDER BY system_slug, id LIMIT ?",
        args: [lim]
      }]);
      return jsonResp({
        authenticated: Boolean(user),
        pearls: rows.map((r) => ({ ...r, big3_citations: JSON.parse(r.big3_citations_json || "{}") }))
      });
    }

    // 14. SHAREABLE CUSTOM MODULES (Question IDs Only - Zero Public Text Leak)
    if (path === "/api/custom-module" && method === "POST") {
      const user = await getAuthUser(request, env);
      if (!user) return jsonResp({ error: "Login required" }, 401);
      const b = await request.json();
      const qids = Array.isArray(b.qids) ? b.qids.slice(0, 50) : [];
      if (!qids.length) return jsonResp({ error: "No questions selected" }, 400);
      const slug = "clv-" + crypto.randomUUID().slice(0, 6);
      const title = String(b.title || "Surgical High-Yield Sprint").slice(0, 80);
      await tursoPipeline(env, [{
        sql: "INSERT INTO custom_modules (id, creator_id, title, qids_json, creator_accuracy) VALUES (?, ?, ?, ?, ?)",
        args: [slug, user.id, title, JSON.stringify(qids), b.creator_accuracy ?? null]
      }]);
      return jsonResp({ ok: true, id: slug, share_url: `${url.origin}/?c=${slug}` });
    }

    if (path === "/api/custom-module" && method === "GET") {
      const id = url.searchParams.get("id");
      if (!id) return jsonResp({ error: "Missing id" }, 400);
      const [rows] = await tursoPipeline(env, [{
        sql: "SELECT id, title, qids_json, creator_accuracy, plays_count FROM custom_modules WHERE id = ? LIMIT 1",
        args: [id]
      }]);
      if (!rows.length) return jsonResp({ error: "Module not found" }, 404);
      const m = rows[0];
      return jsonResp({
        id: m.id,
        title: m.title,
        question_count: JSON.parse(m.qids_json || "[]").length,
        creator_accuracy: m.creator_accuracy,
        plays_count: m.plays_count
      });
    }

    // 15. REPORT QUESTION / GUIDELINE SUGGESTION
    if (path === "/api/report" && method === "POST") {
      const user = await getAuthUser(request, env);
      if (!user) return jsonResp({ error: "Login required" }, 401);
      const b = await request.json();
      await tursoPipeline(env, [{
        sql: "INSERT INTO question_reports (question_id, user_id, reason, comment) VALUES (?, ?, ?, ?)",
        args: [String(b.qid || ""), user.id, String(b.reason || "OTHER").slice(0, 40), String(b.comment || "").slice(0, 500)]
      }]);
      return jsonResp({ ok: true });
    }

    return jsonResp({ error: "Route not found" }, 404);
  } catch (err) {
    return jsonResp({ error: "Server error", detail: err.message }, 500);
  }
}