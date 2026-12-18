import os, re, sys, json, gzip, time, random, threading, requests
from concurrent.futures import ThreadPoolExecutor

sys.stdout.reconfigure(line_buffering=True)

START_TIME = time.time()
MAX_RUN_SECONDS = int(os.environ.get("MAX_RUN_SECONDS", "660"))  # 11m graceful cap inside 15m job

GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY", "").strip()
GROQ_API_KEY = os.environ.get("GROQ_API_KEY", "").strip()
OPENROUTER_API_KEY = os.environ.get("OPENROUTER_API_KEY", "").strip()

TURSO_DB_URL = os.environ["TURSO_DATABASE_URL"].strip()
TURSO_AUTH_TOKEN = os.environ["TURSO_AUTH_TOKEN"].strip()
HTTP_URL = TURSO_DB_URL.replace("libsql://", "https://").rstrip("/") + "/v2/pipeline"
TURSO_HEADERS = {"Authorization": f"Bearer {TURSO_AUTH_TOKEN}", "Content-Type": "application/json"}

MCQS_PER_RUN = int(os.environ.get("MCQS_PER_RUN", "36"))
PEARLS_PER_RUN = int(os.environ.get("PEARLS_PER_RUN", "4"))
MCQ_BATCH_SIZE = 2
PEARL_BATCH_SIZE = 2

# Build active multi-provider pool automatically from available secrets
PROVIDER_POOL = []
if GEMINI_API_KEY:
    PROVIDER_POOL.extend([
        {"key": "gem:3.8-flash", "provider": "gemini", "model": "gemini-3.8-flash", "family": "gemini", "gap": 12.5, "timeout": 75, "rank": 1},
        {"key": "gem:3.6-flash", "provider": "gemini", "model": "gemini-3.6-flash", "family": "gemini", "gap": 12.5, "timeout": 75, "rank": 2},
        {"key": "gem:3.5-lite",  "provider": "gemini", "model": "gemini-3.5-flash-lite", "family": "gemini", "gap": 4.5, "timeout": 65, "rank": 3},
        {"key": "gem:3.1-lite",  "provider": "gemini", "model": "gemini-3.1-flash-lite", "family": "gemini", "gap": 4.5, "timeout": 65, "rank": 4},
        {"key": "gem:2.5-lite",  "provider": "gemini", "model": "gemini-2.5-flash-lite", "family": "gemini", "gap": 4.5, "timeout": 65, "rank": 5},
        {"key": "gem:4-hydro",   "provider": "gemini", "model": "gemini-4-hydrogen", "family": "gemini", "gap": 13.0, "timeout": 75, "rank": 6},
    ])
if GROQ_API_KEY:
    PROVIDER_POOL.extend([
        {"key": "groq:gpt-oss-120b", "provider": "groq", "model": "openai/gpt-oss-120b", "family": "openai_oss", "gap": 3.5, "timeout": 45, "rank": 1},
        {"key": "groq:llama-3.3-70b", "provider": "groq", "model": "llama-3.3-70b-versatile", "family": "llama", "gap": 3.5, "timeout": 45, "rank": 2},
    ])
if OPENROUTER_API_KEY:
    PROVIDER_POOL.extend([
        {"key": "or:gemma-4-31b", "provider": "openrouter", "model": "google/gemma-4-31b-it:free", "family": "gemma", "gap": 4.0, "timeout": 70, "rank": 5},
        {"key": "or:nemotron-ultra", "provider": "openrouter", "model": "nvidia/nemotron-3-ultra-550b-a55b:free", "family": "nvidia", "gap": 4.0, "timeout": 70, "rank": 6},
    ])

if not PROVIDER_POOL:
    raise RuntimeError("No AI API keys configured! Add GEMINI_API_KEY, GROQ_API_KEY, or OPENROUTER_API_KEY.")

STATE_LOCK = threading.Lock()
MODEL_LOCKS = {m["key"]: threading.Lock() for m in PROVIDER_POOL}
EXHAUSTED = set()
FAIL_COUNTS = {}
LAST_CALL_TS = {}

STOP_WORDS = {
    "with","from","that","this","have","been","were","into","over","most","more","less","than",
    "only","also","when","what","which","after","before","acute","chronic","surgery","surgical",
    "patient","management","diagnosis","syndrome","disease","treatment","grade","stage","type",
    "class","table","rules","core","clinical","high","yield","notes","pearls","injury","trauma",
    "presents","year","years","male","female","history","following","next","step","most","likely"
}

def time_budget_exceeded():
    return (time.time() - START_TIME) >= MAX_RUN_SECONDS

def clean_no_emdash(obj):
    if isinstance(obj, str):
        return obj.replace("\u2014", " - ").replace("\u2013", "-")
    if isinstance(obj, list):
        return [clean_no_emdash(x) for x in obj]
    if isinstance(obj, dict):
        return {k: clean_no_emdash(v) for k, v in obj.items()}
    return obj

def to_arg(v):
    if v is None: return {"type": "null"}
    if isinstance(v, bool): return {"type": "integer", "value": "1" if v else "0"}
    if isinstance(v, int): return {"type": "integer", "value": str(v)}
    if isinstance(v, float): return {"type": "float", "value": v}
    return {"type": "text", "value": str(v)}

def turso_exec(stmts):
    reqs = [{"type": "execute", "stmt": {"sql": s[0], "args": [to_arg(a) for a in s[1]]}} for s in stmts]
    reqs.append({"type": "close"})
    r = requests.post(HTTP_URL, json={"requests": reqs}, headers=TURSO_HEADERS, timeout=30)
    r.raise_for_status()
    data = r.json()
    errs = [x for x in data.get("results", []) if x.get("type") == "error"]
    if errs:
        raise RuntimeError(f"Turso SQL Error: {errs[0]}")
    return data["results"]

def ensure_factory_table():
    turso_exec([(
        """CREATE TABLE IF NOT EXISTS factory_log (
            queue_key TEXT PRIMARY KEY,
            item_type TEXT NOT NULL,
            status TEXT NOT NULL,
            generated_id TEXT,
            model_used TEXT,
            reason TEXT,
            payload_json TEXT,
            created_at TEXT DEFAULT CURRENT_TIMESTAMP
        )""", []
    )])

def load_turso_state():
    res = turso_exec([
        ("SELECT queue_key FROM factory_log", []),
        ("SELECT id, system_slug, title FROM pearls_notes", []),
        ("SELECT system_slug, stem FROM questions", [])
    ])
    done_keys = {row[0]["value"] for row in res[0]["response"]["result"].get("rows", [])}
    pearls_catalog = [
        {"id": row[0]["value"], "system_slug": row[1]["value"], "title": row[2]["value"]}
        for row in res[1]["response"]["result"].get("rows", [])
    ]
    existing_stems = {}
    for row in res[2]["response"]["result"].get("rows", []):
        existing_stems.setdefault(row[0]["value"], []).append(row[1]["value"])
    return done_keys, pearls_catalog, existing_stems

def extract_json_obj(text):
    t = (text or "").strip()
    t = re.sub(r"^```(?:json)?\s*", "", t)
    t = re.sub(r"\s*```$", "", t)
    try:
        return json.loads(t)
    except Exception:
        s = t.find("{")
        e = t.rfind("}")
        if s >= 0 and e > s:
            return json.loads(t[s:e + 1])
        raise

def record_fail(mkey, reason, limit=3):
    with STATE_LOCK:
        FAIL_COUNTS[mkey] = FAIL_COUNTS.get(mkey, 0) + 1
        cnt = FAIL_COUNTS[mkey]
        print(f"  [WARN] {mkey} ({cnt}/{limit}): {reason}")
        if cnt >= limit:
            print(f"  [RETIRED] {mkey} retired for remainder of run.")
            EXHAUSTED.add(mkey)

def retire_model(mkey, msg):
    with STATE_LOCK:
        if mkey not in EXHAUSTED:
            print(msg)
            EXHAUSTED.add(mkey)

def all_exhausted():
    with STATE_LOCK:
        return len(EXHAUSTED) >= len(PROVIDER_POOL)

def pick_candidates(avoid_families=None, avoid_keys=None, prefer_groq=False):
    af = set(avoid_families or [])
    ak = set(avoid_keys or [])
    with STATE_LOCK:
        avail = [m for m in PROVIDER_POOL if m["key"] not in EXHAUSTED]
    def sort_key(m):
        fam_pen = 1 if m["family"] in af else 0
        key_pen = 1 if m["key"] in ak else 0
        prov_pri = 0 if (prefer_groq and m["provider"] == "groq") else (0 if (not prefer_groq and m["provider"] == "gemini") else 1)
        return (fam_pen, key_pen, prov_pri, m["rank"])
    avail.sort(key=sort_key)
    return avail

def call_single_provider(m, prompt, temp):
    prov = m["provider"]
    if prov == "gemini":
        url = f"https://generativelanguage.googleapis.com/v1beta/models/{m['model']}:generateContent"
        body = {
            "contents": [{"parts": [{"text": prompt}]}],
            "generationConfig": {
                "temperature": temp,
                "maxOutputTokens": 16384,
                "responseMimeType": "application/json"
            }
        }
        r = requests.post(
            url,
            headers={"x-goog-api-key": GEMINI_API_KEY, "Content-Type": "application/json"},
            json=body,
            timeout=m["timeout"]
        )
        if r.status_code != 200:
            return r.status_code, r.text
        cands = r.json().get("candidates") or []
        if not cands:
            return 500, "empty candidates"
        txt = cands[0].get("content", {}).get("parts", [{}])[0].get("text", "")
        return 200, txt

    elif prov == "groq":
        url = "https://api.groq.com/openai/v1/chat/completions"
        body = {
            "model": m["model"],
            "temperature": temp,
            "max_tokens": 4096,
            "response_format": {"type": "json_object"},
            "messages": [
                {"role": "system", "content": "You are a board-certified surgical faculty examiner. Return ONLY a strict valid JSON object."},
                {"role": "user", "content": prompt}
            ]
        }
        r = requests.post(
            url,
            headers={"Authorization": f"Bearer {GROQ_API_KEY}", "Content-Type": "application/json"},
            json=body,
            timeout=m["timeout"]
        )
        if r.status_code != 200:
            return r.status_code, r.text
        choices = r.json().get("choices") or []
        if not choices:
            return 500, "empty choices"
        return 200, choices[0].get("message", {}).get("content", "")

    elif prov == "openrouter":
        url = "https://openrouter.ai/api/v1/chat/completions"
        body = {
            "model": m["model"],
            "temperature": temp,
            "max_tokens": 4096,
            "messages": [
                {"role": "system", "content": "Return ONLY a strict valid JSON object with no markdown or extra commentary."},
                {"role": "user", "content": prompt}
            ]
        }
        r = requests.post(
            url,
            headers={
                "Authorization": f"Bearer {OPENROUTER_API_KEY}",
                "Content-Type": "application/json",
                "HTTP-Referer": "https://clavis-platform.pages.dev",
                "X-Title": "Clavis Surgery Factory"
            },
            json=body,
            timeout=m["timeout"]
        )
        if r.status_code != 200:
            return r.status_code, r.text
        choices = r.json().get("choices") or []
        if not choices:
            return 500, "empty choices"
        return 200, choices[0].get("message", {}).get("content", "")

    return 400, "unknown provider"

def call_llm_json(prompt, temp=0.25, avoid_families=None, avoid_keys=None, prefer_groq=False):
    candidates = pick_candidates(avoid_families=avoid_families, avoid_keys=avoid_keys, prefer_groq=prefer_groq)
    if not candidates:
        raise RuntimeError("ALL_PROVIDERS_EXHAUSTED")

    last_err = "No providers available"
    for m in candidates:
        if time_budget_exceeded():
            raise RuntimeError("TIME_BUDGET_REACHED")

        mkey = m["key"]
        with MODEL_LOCKS[mkey]:
            with STATE_LOCK:
                if mkey in EXHAUSTED:
                    continue
            elapsed = time.time() - LAST_CALL_TS.get(mkey, 0)
            if elapsed < m["gap"]:
                time.sleep(m["gap"] - elapsed)
            LAST_CALL_TS[mkey] = time.time()

        try:
            code, payload = call_single_provider(m, prompt, temp)
        except Exception as net_err:
            last_err = f"{mkey} timeout/net: {net_err}"
            record_fail(mkey, str(net_err)[:100], limit=3)
            continue

        if code == 200:
            try:
                parsed = clean_no_emdash(extract_json_obj(payload))
                return parsed, m
            except Exception as pe:
                last_err = f"{mkey} JSON parse: {pe}"
                record_fail(mkey, f"JSON parse: {str(pe)[:80]}", limit=3)
                continue

        elif code == 429:
            low = (payload or "").lower()
            if any(w in low for w in ("perday", "daily", "tokens per day", "tpd", "rpd")):
                retire_model(mkey, f"  [QUOTA 429] {mkey} hit daily limit -> rotating immediately.")
            else:
                record_fail(mkey, "HTTP 429 rate limit", limit=2)
            last_err = f"{mkey} 429"
            continue

        elif code == 503:
            # Transient overload: move straight to next model/provider (do not burn quota retrying 503)
            record_fail(mkey, "HTTP 503 high demand (switching provider)", limit=3)
            last_err = f"{mkey} 503"
            continue

        elif code in (400, 401, 402, 403, 404):
            retire_model(mkey, f"  [SKIP] {mkey} HTTP {code}: {(payload or '')[:140]}")
            last_err = f"{mkey} HTTP {code}"
            continue

        else:
            record_fail(mkey, f"HTTP {code}", limit=3)
            last_err = f"{mkey} HTTP {code}"
            continue

    if all_exhausted():
        raise RuntimeError("ALL_PROVIDERS_EXHAUSTED")
    raise RuntimeError(f"Batch call failed across active models: {last_err}")

def ngram_overlap(text_a, text_b, n=4):
    a_toks = re.findall(r"[a-z0-9]+", (text_a or "").lower())
    b_toks = re.findall(r"[a-z0-9]+", (text_b or "").lower())
    if len(a_toks) < n or len(b_toks) < n:
        return 0.0
    set_a = {tuple(a_toks[i:i+n]) for i in range(len(a_toks) - n + 1)}
    set_b = {tuple(b_toks[i:i+n]) for i in range(len(b_toks) - n + 1)}
    return len(set_a & set_b) / max(1, len(set_a))

def is_duplicate_in_system(stem, system_slug, existing_stems):
    s_words = {w for w in re.findall(r"[a-z]{5,}", stem.lower()) if w not in STOP_WORDS}
    for old in existing_stems.get(system_slug, []):
        if ngram_overlap(stem, old, n=4) >= 0.25:
            return True
        o_words = {w for w in re.findall(r"[a-z]{5,}", old.lower()) if w not in STOP_WORDS}
        if s_words and o_words:
            jacc = len(s_words & o_words) / len(s_words | o_words)
            if jacc >= 0.55:
                return True
    return False

def find_best_pearl_id(system_slug, subtopic, stem, pearls_catalog):
    q_words = {w for w in re.findall(r"[a-z]{4,}", f"{subtopic} {stem}".lower()) if w not in STOP_WORDS}
    if not q_words:
        return None
    best_id, best_score = None, 0
    for p in pearls_catalog:
        if p["system_slug"] != system_slug:
            continue
        p_words = {w for w in re.findall(r"[a-z]{4,}", p["title"].lower()) if w not in STOP_WORDS}
        score = len(q_words & p_words)
        if score > best_score:
            best_score, best_id = score, p["id"]
    return best_id if best_score >= 2 else None

def format_snippets(snippets):
    if not snippets:
        return "No textbook excerpt retrieved. Ground strictly in 2025-2026 international surgical guidelines (ATLS 11th, NCCN, WSES, EAU, Baveno VII, ATA, AJCC 8th/9th) and DO NOT invent textbook page numbers."
    out = []
    for s in snippets:
        p_str = f"p. {s['page']}" if s.get("page") else "page unverified"
        b_str = f" | Boxes/Tables: {s['boxes']}" if s.get("boxes") else ""
        out.append(f"[{s['book']} | {s['chapter']} | {p_str}{b_str}]\n{s['excerpt']}")
    return "\n\n".join(out)

def sanitize_big3_refs(refs_dict, snippets):
    snip_map = {}
    for s in (snippets or []):
        snip_map.setdefault(s["book"], s)
    clean = {}
    for k, v in (refs_dict or {}).items():
        val = str(v).strip()
        if k in ("Bailey_28th", "Sabiston_22nd", "Schwartz_11th"):
            if k not in snip_map:
                continue
            s = snip_map[k]
            verified_p = str(s.get("page") or "").strip()
            nums = re.findall(r"pp?\.?\s*(\d{1,4})", val, re.I)
            if not verified_p or not nums or not all(n == verified_p for n in nums):
                ch = s.get("chapter") or "Verified Section"
                box = f" ({s['boxes'][:60]})" if s.get("boxes") else ""
                val = f"{ch} | p. {verified_p}{box}" if verified_p else f"{ch}{box}"
            clean[k] = val
        elif k.lower() == "guidelines" and val:
            clean["Guidelines"] = val
    if not clean:
        for bk, s in snip_map.items():
            ch = s.get("chapter") or "Verified Section"
            p = s.get("page")
            clean[bk] = f"{ch} | p. {p}" if p else ch
    if not clean:
        clean["Guidelines"] = "Verified 2025-2026 Surgical Consensus Guidelines"
    return clean

def exact_key_map(records, expected_keys):
    # Strict exact queue_key match ONLY (never positional guessing!)
    key_set = set(expected_keys)
    out = {}
    for rec in (records or []):
        if not isinstance(rec, dict):
            continue
        qk = str(rec.get("queue_key", "")).strip()
        if qk in key_set and qk not in out:
            out[qk] = rec
    return out

def make_unique_qid(queue_key):
    return f"CLV-{queue_key.replace('MCQ_', '').replace('_', '-')}"

def process_mcq_batch(batch_items, pearls_catalog, existing_stems):
    blocks = []
    for idx, it in enumerate(batch_items, 1):
        blocks.append(
            f"--- ITEM {idx} (queue_key: {it['queue_key']}) ---\n"
            f"System: {it['system_title']} ({it['system_slug']})\n"
            f"Topic cue: {it['concept_clue']}\n"
            f"Key angle: {it['answer_clue']}\n"
            f"VERIFIED EXCERPTS:\n{format_snippets(it.get('big3_snippets', []))}"
        )

    author_prompt = f"""You are a senior Indian MCh Surgical Faculty examiner writing {len(batch_items)} completely original, exit-level NEET SS Surgical Group clinical vignette MCQs (one per item below).

{chr(10).join(blocks)}

STRICT RULES FOR EVERY ITEM:
1. Write a rich clinical vignette (50-105 words) testing surgical management, staging, or high-yield classification. NEVER write "All of the following are true EXCEPT" stems.
2. Engineer 4 plausible options (keys A, B, C, D) where every distractor is right in a slightly different clinical scenario.
3. Plain text ONLY (no markdown asterisks) inside stem, options, pivot_clue, verdict_1line, and distractor_flips.
4. Put ONLY the 3 WRONG option keys in distractor_flips (never include correct_key).
5. Use crisp Markdown tables/bullets and inline tags ([PYQ], [HIGH-REPEAT], [TRAP]) in visual_aid_md and also_tested. Include COMPLETE exam criteria in visual_aid_md.
6. In big3_refs, ONLY cite books and page numbers explicitly shown in that item's VERIFIED EXCERPTS (or "Guidelines"). Never invent page numbers.
7. Never use em dashes.

Return ONLY a valid JSON object with key "items" containing an array of {len(batch_items)} objects:
{{
  "items": [
    {{
      "queue_key": "exact queue_key from input",
      "subtopic": "Concise 2-5 word subtopic",
      "difficulty": "MODERATE | HARD | TRAP",
      "stem": "Original clinical vignette ending in a clear single-best-answer question",
      "options": [{{"key":"A","text":"..."}},{{"key":"B","text":"..."}},{{"key":"C","text":"..."}},{{"key":"D","text":"..."}}],
      "correct_key": "A | B | C | D",
      "pivot_clue": "1 concise sentence identifying the vignette cue deciding the answer",
      "verdict_1line": "1 concise sentence stating why the correct option is mandatory",
      "distractor_flips": {{"X":"Scenario where wrong option X becomes right", "Y":"...", "Z":"..."}},
      "visual_aid_md": "Compact markdown comparison table, flowchart, or complete criteria list",
      "also_tested": ["3 to 5 concise bullets of other high-yield exam triggers on this topic"],
      "big3_refs": {{"Bailey_28th": "Ch. ... | p. ...", "Guidelines": "..."}},
      "textbook_nuance": "Optional concise nuance or null"
    }}
  ]
}}"""

    resp_obj, author_meta = call_llm_json(author_prompt, temp=0.3, prefer_groq=False)
    drafts_raw = resp_obj.get("items") or resp_obj.get("questions") or ([] if not isinstance(resp_obj, list) else resp_obj)

    expected_keys = [it["queue_key"] for it in batch_items]
    draft_map = exact_key_map(drafts_raw, expected_keys)
    item_map = {it["queue_key"]: it for it in batch_items}

    gate1_passed = []
    db_stmts = []
    pub_cnt, quar_cnt = 0, 0

    for qk in expected_keys:
        if qk not in draft_map:
            continue
        d = draft_map[qk]
        it = item_map[qk]
        qid = make_unique_qid(qk)

        stem = str(d.get("stem", "")).strip()
        opts = d.get("options", [])
        ck = str(d.get("correct_key", "")).upper().strip()
        raw_flips = d.get("distractor_flips", {})
        flips = {str(k).upper().strip(): str(v).strip() for k, v in raw_flips.items() if str(k).upper().strip() != ck} if isinstance(raw_flips, dict) else {}
        d["distractor_flips"] = flips

        raw_ref = f"{it.get('concept_clue','')} {it.get('answer_clue','')} " + " ".join(s["excerpt"] for s in it.get("big3_snippets", []))

        fail_reason = None
        if len(stem.split()) < 30:
            fail_reason = "Stem too short (<30 words)"
        elif re.search(r"all of the following.*except", stem, re.I):
            fail_reason = "Generic EXCEPT stem rejected"
        elif not isinstance(opts, list) or len(opts) != 4 or {o.get("key") for o in opts} != {"A", "B", "C", "D"}:
            fail_reason = "Invalid options structure"
        elif ck not in {"A", "B", "C", "D"}:
            fail_reason = "Invalid correct_key"
        elif ngram_overlap(stem, raw_ref, n=4) >= 0.15:
            fail_reason = "4-gram overlap >= 15% vs source"
        elif is_duplicate_in_system(stem, it["system_slug"], existing_stems):
            fail_reason = "Near-duplicate of existing live question in same system"
        else:
            wrong_keys = [k for k in ["A", "B", "C", "D"] if k != ck]
            if not all(k in flips and len(flips[k]) > 10 for k in wrong_keys):
                fail_reason = "Missing distractor flips for 1+ wrong options"

        if fail_reason:
            db_stmts.append((
                "INSERT OR REPLACE INTO factory_log (queue_key, item_type, status, generated_id, model_used, reason, payload_json) VALUES (?,?,?,?,?,?,?)",
                [qk, "MCQ", "QUARANTINED", qid, author_meta["key"], f"Gate1: {fail_reason}", json.dumps(d)[:8000]]
            ))
            quar_cnt += 1
            print(f"  [QUARANTINED G1] {qk}: {fail_reason}")
        else:
            gate1_passed.append((it, d, qid))

    if db_stmts:
        turso_exec(db_stmts)
        db_stmts = []

    if gate1_passed:
        passed_keys = [it["queue_key"] for it, _, _ in gate1_passed]
        judge_blocks, fact_blocks = [], []

        for idx, (it, d, _) in enumerate(gate1_passed, 1):
            opts_str = "\n".join(f"{o['key']}. {o['text']}" for o in d["options"])
            ex_txt = format_snippets(it.get("big3_snippets", []))
            judge_blocks.append(
                f"--- CASE {idx} (queue_key: {it['queue_key']}) ---\n"
                f"STEM: {d['stem']}\nOPTIONS:\n{opts_str}\nEXCERPTS:\n{ex_txt}"
            )
            fact_blocks.append(
                f"--- AUDIT {idx} (queue_key: {it['queue_key']}) ---\n"
                f"CORRECT KEY: {d['correct_key']}\n"
                f"VERDICT: {d.get('verdict_1line','')}\n"
                f"DISTRACTOR FLIPS: {json.dumps(d.get('distractor_flips',{}))}\n"
                f"VISUAL AID / TABLE: {d.get('visual_aid_md','')}\n"
                f"ALSO TESTED: {json.dumps(d.get('also_tested',[]))}\n"
                f"REFERENCE EXCERPTS:\n{ex_txt}"
            )

        judge_prompt = f"""You are an independent, skeptical senior surgical board examiner auditing {len(gate1_passed)} newly written NEET SS MCQs.
Solve EACH question completely BLIND from first principles using the reference excerpts and 2025-2026 surgical standards.

{chr(10).join(judge_blocks)}

Return ONLY a valid JSON object with key "results":
{{
  "results": [
    {{
      "queue_key": "exact queue_key",
      "blind_answer": "A | B | C | D",
      "confidence": "HIGH | MEDIUM | LOW",
      "has_flaw": false,
      "grounded_ok": true,
      "flaw_note": "Brief reason if flawed or ungrounded, else empty string"
    }}
  ]
}}"""

        fact_prompt = f"""You are a meticulous surgical textbook fact-checker auditing the explanations, distractor flips, comparison tables, and Also-Tested bullets for {len(gate1_passed)} NEET SS MCQs.

{chr(10).join(fact_blocks)}

For EACH audit, verify that all numeric cutoffs, doses, staging grades, and classifications are clinically accurate per 2025-2026 standards (ATLS 11th, TG18, WSES, NCCN, AJCC 8th/9th, Bailey 28th, Sabiston 22nd, Schwartz 11th) and do not contradict the REFERENCE EXCERPTS.

Return ONLY a valid JSON object with key "audits":
{{
  "audits": [
    {{
      "queue_key": "exact queue_key",
      "explanation_accurate": true,
      "error_note": "Exact factual error if false, else empty string"
    }}
  ]
}}"""

        # Cross-family parallel verification: Gate 2 prefers Groq (OpenAI/Llama) when Gemini authored!
        with ThreadPoolExecutor(max_workers=2) as pool:
            f_judge = pool.submit(call_llm_json, judge_prompt, 0.1, [author_meta["family"]], [author_meta["key"]], True)
            f_fact = pool.submit(call_llm_json, fact_prompt, 0.1, [author_meta["family"]], [author_meta["key"]], False)
            verdicts_obj, judge_meta = f_judge.result()
            facts_obj, fact_meta = f_fact.result()

        verdicts_raw = verdicts_obj.get("results") or verdicts_obj.get("verdicts") or []
        facts_raw = facts_obj.get("audits") or facts_obj.get("results") or []

        v_map = exact_key_map(verdicts_raw, passed_keys)
        f_map = exact_key_map(facts_raw, passed_keys)

        q_cols = [
            "id","exam_family","specialty_group","system_slug","subtopic","pool_type","gt_id","gt_section",
            "yield_tier","source_origin","pyq_tag","difficulty","stem","options_json","correct_key",
            "pivot_clue","verdict_1line","distractor_flips_json","visual_aid_md","also_tested_json",
            "big3_refs_json","textbook_nuance","linked_pearl_id"
        ]

        for it, d, qid in gate1_passed:
            qk = it["queue_key"]
            v = v_map.get(qk)
            fc = f_map.get(qk)
            models_str = f"{author_meta['key']}+{judge_meta['key']}+{fact_meta['key']}"

            if not v or not fc:
                reason = f"Missing exact key match in G2/G3 response ({models_str})"
                db_stmts.append((
                    "INSERT OR REPLACE INTO factory_log (queue_key, item_type, status, generated_id, model_used, reason, payload_json) VALUES (?,?,?,?,?,?,?)",
                    [qk, "MCQ", "QUARANTINED", qid, models_str, reason, json.dumps(d)[:8000]]
                ))
                quar_cnt += 1
                print(f"  [QUARANTINED KEY] {qk}: {reason}")
                continue

            ck = str(d["correct_key"]).upper().strip()
            b_ans = str(v.get("blind_answer", "")).upper().strip()
            conf = str(v.get("confidence", "")).upper().strip()
            has_flaw = bool(v.get("has_flaw", True))
            grounded_ok = bool(v.get("grounded_ok", False))
            flaw_note = str(v.get("flaw_note", "")).strip()
            exp_ok = bool(fc.get("explanation_accurate", False))
            exp_err = str(fc.get("error_note", "")).strip()

            if b_ans == ck and conf == "HIGH" and not has_flaw and grounded_ok and exp_ok:
                clean_refs = sanitize_big3_refs(d.get("big3_refs", {}), it.get("big3_snippets", []))
                subtopic = str(d.get("subtopic", "Surgical Core"))[:80]
                linked_pid = find_best_pearl_id(it["system_slug"], subtopic, d["stem"], pearls_catalog)
                q_vals = [
                    qid, "NEET_SS", "SURGICAL", it["system_slug"],
                    subtopic, "QBANK_CORE", None, None,
                    it.get("yield_tier", "T2_CONSENSUS"), it.get("source_origin", "BIG_3_TEXTBOOK"),
                    "NEET SS PYQ Core" if it.get("is_pyq") else None,
                    str(d.get("difficulty", "MODERATE")).upper(),
                    d["stem"], json.dumps(d["options"]), ck,
                    d["pivot_clue"], d["verdict_1line"],
                    json.dumps(d["distractor_flips"]), d.get("visual_aid_md"),
                    json.dumps(d.get("also_tested", [])), json.dumps(clean_refs),
                    d.get("textbook_nuance"), linked_pid
                ]
                db_stmts.append((f"INSERT OR REPLACE INTO questions ({','.join(q_cols)}) VALUES ({','.join(['?']*len(q_cols))})", q_vals))
                db_stmts.append((
                    "INSERT OR REPLACE INTO factory_log (queue_key, item_type, status, generated_id, model_used, reason, payload_json) VALUES (?,?,?,?,?,?,?)",
                    [qk, "MCQ", "PUBLISHED", qid, models_str, "VERIFIED_CROSS_FAMILY_PASS", None]
                ))
                existing_stems.setdefault(it["system_slug"], []).append(d["stem"])
                pub_cnt += 1
                link_tag = f" [linked:{linked_pid}]" if linked_pid else ""
                print(f"  [PUBLISHED] {qid} ({it['system_slug']}){link_tag} via {models_str}")
            else:
                reason = (
                    f"G2(author={ck},blind={b_ans},conf={conf},flaw={has_flaw},grd={grounded_ok}:{flaw_note}) | "
                    f"G3(exp_ok={exp_ok}:{exp_err})"
                )
                db_stmts.append((
                    "INSERT OR REPLACE INTO factory_log (queue_key, item_type, status, generated_id, model_used, reason, payload_json) VALUES (?,?,?,?,?,?,?)",
                    [qk, "MCQ", "QUARANTINED", qid, models_str, reason[:450], json.dumps(d)[:8000]]
                ))
                quar_cnt += 1
                print(f"  [QUARANTINED G2/G3] {qk}: {reason[:135]}")

        if db_stmts:
            turso_exec(db_stmts)
    return pub_cnt, quar_cnt

def process_pearl_batch(batch_items, pearls_catalog):
    blocks = []
    for idx, it in enumerate(batch_items, 1):
        blocks.append(
            f"--- NOTE {idx} (queue_key: {it['queue_key']}) ---\n"
            f"System: {it['system_slug']}\nTopic: {it['title_seed']}\n"
            f"VERIFIED EXCERPTS:\n{format_snippets(it.get('big3_snippets', []))}"
        )

    prompt = f"""You are a senior surgical faculty editor authoring {len(batch_items)} ultra-high-yield Clavis Revision Notes & Comparison Tables for NEET SS Surgical Group.

{chr(10).join(blocks)}

RULES FOR EVERY NOTE:
1. 100% original clean-room wording (zero verbatim copying). Never use em dashes.
2. Include ### 1-Minute Core Rules (bullets), a crisp Markdown comparison table (| Col 1 | Col 2 | ...) or flowchart, and inline tags ([PYQ], [HIGH-REPEAT], [TRAP], [DEEP]).
3. Cite ONLY verified books/pages from that note's excerpts (or Guidelines).

Return ONLY a valid JSON object with key "notes":
{{
  "notes": [
    {{
      "queue_key": "exact queue_key",
      "title": "Concise title (max 85 chars)",
      "pearl_type": "COMPARISON_TABLE | FLOWCHART | PEARL",
      "summary_md": "Full formatted markdown note (200-360 words)",
      "big3_citations": {{"Bailey_28th": "...", "Guidelines": "..."}}
    }}
  ]
}}"""

    resp_obj, author_meta = call_llm_json(prompt, temp=0.25, prefer_groq=False)
    drafts_raw = resp_obj.get("notes") or resp_obj.get("pearls") or []

    expected_keys = [it["queue_key"] for it in batch_items]
    draft_map = exact_key_map(drafts_raw, expected_keys)
    item_map = {it["queue_key"]: it for it in batch_items}

    valid_notes = []
    db_stmts = []
    for qk in expected_keys:
        if qk not in draft_map:
            continue
        d = draft_map[qk]
        pid = f"pearl_auto_{qk.lower()}"
        if len(str(d.get("summary_md", "")).split()) < 60 or not str(d.get("title", "")).strip():
            db_stmts.append((
                "INSERT OR REPLACE INTO factory_log (queue_key, item_type, status, generated_id, model_used, reason, payload_json) VALUES (?,?,?,?,?,?,?)",
                [qk, "PEARL", "QUARANTINED", pid, author_meta["key"], "Note too short or missing title", json.dumps(d)[:8000]]
            ))
            continue
        valid_notes.append((item_map[qk], d, pid))

    pub_p = 0
    if valid_notes:
        audit_blocks = []
        for idx, (it, d, _) in enumerate(valid_notes, 1):
            audit_blocks.append(
                f"--- NOTE AUDIT {idx} (queue_key: {it['queue_key']}) ---\n"
                f"TITLE: {d['title']}\nCONTENT:\n{d['summary_md']}\n"
                f"EXCERPTS:\n{format_snippets(it.get('big3_snippets', []))}"
            )
        audit_prompt = f"""You are a senior surgical textbook fact-checker auditing {len(valid_notes)} NEET SS revision notes and tables.
Verify that all numeric cutoffs, classifications, staging rules, and clinical facts are accurate per 2025-2026 standards (ATLS 11th, TG18, WSES, NCCN, AJCC 8th/9th, Bailey 28th, Sabiston 22nd, Schwartz 11th) and do not contradict the excerpts.

{chr(10).join(audit_blocks)}

Return ONLY a valid JSON object with key "audits":
{{
  "audits": [
    {{
      "queue_key": "exact queue_key",
      "note_accurate": true,
      "error_note": "Brief reason if inaccurate, else empty string"
    }}
  ]
}}"""
        audits_obj, judge_meta = call_llm_json(audit_prompt, temp=0.1, avoid_families=[author_meta["family"]], avoid_keys=[author_meta["key"]], prefer_groq=True)
        audits_raw = audits_obj.get("audits") or audits_obj.get("results") or []
        a_map = exact_key_map(audits_raw, [it["queue_key"] for it, _, _ in valid_notes])

        for it, d, pid in valid_notes:
            qk = it["queue_key"]
            au = a_map.get(qk) or {}
            models_str = f"{author_meta['key']}+{judge_meta['key']}"
            if bool(au.get("note_accurate", False)):
                clean_refs = sanitize_big3_refs(d.get("big3_citations", {}), it.get("big3_snippets", []))
                title = str(d["title"]).strip()[:95]
                db_stmts.append((
                    """INSERT OR REPLACE INTO pearls_notes
                       (id, exam_family, specialty_group, system_slug, title, pearl_type, summary_md, svg_asset_path, big3_citations_json)
                       VALUES (?,?,?,?,?,?,?,?,?)""",
                    [pid, "NEET_SS", "SURGICAL", it["system_slug"], title,
                     d.get("pearl_type", "COMPARISON_TABLE"), d["summary_md"], None, json.dumps(clean_refs)]
                ))
                db_stmts.append((
                    "INSERT OR REPLACE INTO factory_log (queue_key, item_type, status, generated_id, model_used, reason, payload_json) VALUES (?,?,?,?,?,?,?)",
                    [qk, "PEARL", "PUBLISHED", pid, models_str, "VERIFIED_NOTE_PASS", None]
                ))
                pearls_catalog.append({"id": pid, "system_slug": it["system_slug"], "title": title})
                pub_p += 1
                print(f"  [PUBLISHED NOTE] {pid}: {title[:65]} via {models_str}")
            else:
                err = str(au.get("error_note", "Failed note fact audit or missing key"))
                db_stmts.append((
                    "INSERT OR REPLACE INTO factory_log (queue_key, item_type, status, generated_id, model_used, reason, payload_json) VALUES (?,?,?,?,?,?,?)",
                    [qk, "PEARL", "QUARANTINED", pid, models_str, f"NoteAudit: {err[:350]}", json.dumps(d)[:8000]]
                ))
                print(f"  [QUARANTINED NOTE] {qk}: {err[:120]}")

    if db_stmts:
        turso_exec(db_stmts)
    return pub_p

def main():
    ensure_factory_table()
    done_keys, pearls_catalog, existing_stems = load_turso_state()
    active_provs = sorted({m["provider"] for m in PROVIDER_POOL})
    print(f"[CLAVIS FACTORY v3.0 - MULTI-PROVIDER] Providers: {active_provs} ({len(PROVIDER_POOL)} models) | Done: {len(done_keys)} | Live Pearls: {len(pearls_catalog)}")

    with gzip.open("factory/queue_mcqs.json.gz", "rt", encoding="utf-8") as f:
        mcq_q = json.load(f)
    with gzip.open("factory/queue_pearls.json.gz", "rt", encoding="utf-8") as f:
        pearl_q = json.load(f)

    pending_pearls = [x for x in pearl_q if x["queue_key"] not in done_keys][:PEARLS_PER_RUN]
    pending_mcqs = [x for x in mcq_q if x["queue_key"] not in done_keys][:MCQS_PER_RUN]
    print(f"[QUEUE] Processing {len(pending_pearls)} Notes FIRST (batches of {PEARL_BATCH_SIZE}), then {len(pending_mcqs)} MCQs (batches of {MCQ_BATCH_SIZE}).")

    tot_pub_p, tot_pub_m, tot_quar_m = 0, 0, 0

    for i in range(0, len(pending_pearls), PEARL_BATCH_SIZE):
        if time_budget_exceeded() or all_exhausted():
            break
        chunk = pending_pearls[i:i + PEARL_BATCH_SIZE]
        print(f"\n[NOTE BATCH {i//PEARL_BATCH_SIZE + 1}] Processing & Cross-Family Auditing {len(chunk)} notes...")
        try:
            tot_pub_p += process_pearl_batch(chunk, pearls_catalog)
        except Exception as e:
            print(f"  [NOTE STOP] {str(e)[:180]}")
            if "ALL_PROVIDERS_EXHAUSTED" in str(e) or "TIME_BUDGET_REACHED" in str(e):
                break

    if not all_exhausted() and not time_budget_exceeded():
        for i in range(0, len(pending_mcqs), MCQ_BATCH_SIZE):
            if time_budget_exceeded() or all_exhausted():
                print("[GUARD] Soft time cap or provider exhaustion reached. Exiting cleanly.")
                break
            chunk = pending_mcqs[i:i + MCQ_BATCH_SIZE]
            print(f"\n[MCQ BATCH {i//MCQ_BATCH_SIZE + 1}] Authoring + Cross-Family Blind-Judge & Fact-Audit ({len(chunk)} items)...")
            try:
                p_c, q_c = process_mcq_batch(chunk, pearls_catalog, existing_stems)
                tot_pub_m += p_c
                tot_quar_m += q_c
            except Exception as e:
                print(f"  [BATCH STOP] {str(e)[:180]}")
                if "ALL_PROVIDERS_EXHAUSTED" in str(e) or "TIME_BUDGET_REACHED" in str(e):
                    break

    elapsed_min = (time.time() - START_TIME) / 60.0
    print(f"\n[RUN COMPLETE in {elapsed_min:.1f}m] Published Notes: {tot_pub_p} | Published MCQs: {tot_pub_m} | Quarantined: {tot_quar_m}")

if __name__ == "__main__":
    main()
