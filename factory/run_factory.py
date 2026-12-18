import os, re, sys, json, gzip, time, threading, requests
from concurrent.futures import ThreadPoolExecutor

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(line_buffering=True)

START_TIME = time.time()
MAX_RUN_SECONDS = int(os.environ.get("MAX_RUN_SECONDS", "300"))

GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY", "").strip()
GROQ_API_KEY = os.environ.get("GROQ_API_KEY", "").strip()
OPENROUTER_API_KEY = os.environ.get("OPENROUTER_API_KEY", "").strip()

TURSO_DB_URL = os.environ["TURSO_DATABASE_URL"].strip()
TURSO_AUTH_TOKEN = os.environ["TURSO_AUTH_TOKEN"].strip()
HTTP_URL = TURSO_DB_URL.replace("libsql://", "https://").rstrip("/") + "/v2/pipeline"
TURSO_HEADERS = {"Authorization": f"Bearer {TURSO_AUTH_TOKEN}", "Content-Type": "application/json"}

MCQS_PER_RUN = int(os.environ.get("MCQS_PER_RUN", "20"))
NOTES_PER_RUN = int(os.environ.get("NOTES_PER_RUN", "2"))
MCQ_BATCH_SIZE = 2

PROVIDER_POOL = []
if GEMINI_API_KEY:
    PROVIDER_POOL.extend([
        {"key": "gem:3.8-flash", "provider": "gemini", "model": "gemini-3.8-flash", "family": "gemini", "gap": 12.5, "timeout": 70, "rank": 1},
        {"key": "gem:3.6-flash", "provider": "gemini", "model": "gemini-3.6-flash", "family": "gemini", "gap": 12.5, "timeout": 70, "rank": 2},
        {"key": "gem:3.1-lite",  "provider": "gemini", "model": "gemini-3.1-flash-lite", "family": "gemini", "gap": 4.5, "timeout": 60, "rank": 3},
        {"key": "gem:3.5-lite",  "provider": "gemini", "model": "gemini-3.5-flash-lite", "family": "gemini", "gap": 4.5, "timeout": 60, "rank": 4},
        {"key": "gem:4-hydro",   "provider": "gemini", "model": "gemini-4-hydrogen", "family": "gemini", "gap": 13.0, "timeout": 70, "rank": 5},
    ])
if GROQ_API_KEY:
    PROVIDER_POOL.extend([
        {"key": "groq:gpt-oss-120b", "provider": "groq", "model": "openai/gpt-oss-120b", "family": "openai_oss", "gap": 4.0, "timeout": 45, "rank": 1},
        {"key": "groq:qwen3.8-27b",  "provider": "groq", "model": "qwen/qwen3.8-27b", "family": "qwen", "gap": 4.0, "timeout": 45, "rank": 2},
    ])
if OPENROUTER_API_KEY:
    PROVIDER_POOL.extend([
        {"key": "or:glm-5.3",        "provider": "openrouter", "model": "z-ai/glm-5.3:free", "family": "glm", "gap": 4.0, "timeout": 65, "rank": 2},
        {"key": "or:nemotron-ultra", "provider": "openrouter", "model": "nvidia/nemotron-3-ultra-550b-a55b:free", "family": "nvidia", "gap": 4.0, "timeout": 65, "rank": 3},
        {"key": "or:gemma-4-31b",    "provider": "openrouter", "model": "google/gemma-4-31b-it:free", "family": "gemma", "gap": 4.0, "timeout": 65, "rank": 4},
    ])

if not PROVIDER_POOL:
    raise RuntimeError("No AI API keys configured.")

GUIDELINE_ANCHOR = (
    "2025-2027 surgical standards: ATLS 11th Ed (xABCDE primary survey, first SBP drop in Class III shock), "
    "ATA 2025 DTC guidelines, AJCC 8th & Version 9 updates (2024-2027), TG18, WSES, NCCN, Baveno VII, EAU, "
    "Bailey & Love 28th, Sabiston 22nd, and Schwartz 11th."
)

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
    "presents","year","years","male","female","history","following","next","step","likely","option"
}

def time_budget_exceeded():
    return (time.time() - START_TIME) >= MAX_RUN_SECONDS

def clean_no_emdash(obj):
    if isinstance(obj, str): return obj.replace("\u2014", " - ").replace("\u2013", "-")
    if isinstance(obj, list): return [clean_no_emdash(x) for x in obj]
    if isinstance(obj, dict): return {k: clean_no_emdash(v) for k, v in obj.items()}
    return obj

def clean_note_title(title):
    t = re.sub(r"^(?:comprehensive\s+(?:study\s+)?note|study\s+note|clavis\s+note)\s*:\s*", "", str(title or "").strip(), flags=re.I)
    return t.strip()[:95]

def normalize_tier(tier_raw):
    t = str(tier_raw or "T2_CONSENSUS").strip().upper()
    if t == "T3_SINGLE_SOURCE": return "T3_DIFFERENTIATOR"
    return t if t in ("T1_PYQ_CORE", "T2_CONSENSUS", "T3_DIFFERENTIATOR") else "T2_CONSENSUS"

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
    if errs: raise RuntimeError(f"Turso SQL Error: {errs[0]}")
    return data["results"]

def ensure_schema():
    turso_exec([
        ("""CREATE TABLE IF NOT EXISTS factory_log (
            queue_key TEXT PRIMARY KEY, item_type TEXT NOT NULL, status TEXT NOT NULL,
            generated_id TEXT, model_used TEXT, reason TEXT, payload_json TEXT,
            created_at TEXT DEFAULT CURRENT_TIMESTAMP
        )""", []),
        ("CREATE INDEX IF NOT EXISTS idx_q_filter ON questions(pool_type, system_slug, yield_tier)", [])
    ])

def load_turso_state():
    res = turso_exec([
        ("SELECT queue_key FROM factory_log", []),
        ("SELECT id, system_slug, title, COALESCE(content_kind,'PEARL') FROM pearls_notes", []),
        ("SELECT system_slug, stem, subtopic, pivot_clue, verdict_1line FROM questions", [])
    ])
    done_keys = {row[0]["value"] for row in res[0]["response"]["result"].get("rows", [])}
    pearls_catalog = [
        {"id": row[0]["value"], "system_slug": row[1]["value"], "title": row[2]["value"], "content_kind": row[3]["value"]}
        for row in res[1]["response"]["result"].get("rows", [])
    ]
    existing_rules = {}
    for row in res[2]["response"]["result"].get("rows", []):
        existing_rules.setdefault(row[0]["value"], []).append({
            "stem": row[1]["value"] or "",
            "rule_txt": f"{row[2]['value'] or ''} {row[3]['value'] or ''} {row[4]['value'] or ''}"
        })
    return done_keys, pearls_catalog, existing_rules

def extract_json_obj(text):
    t = re.sub(r"\s*```$", "", re.sub(r"^```(?:json)?\s*", "", (text or "").strip()))
    parsed = None
    try:
        parsed = json.loads(t)
    except Exception:
        s, e = t.find("{"), t.rfind("}")
        if s >= 0 and e > s:
            parsed = json.loads(t[s:e + 1])
        else:
            raise
    if isinstance(parsed, list):
        if len(parsed) == 1 and isinstance(parsed[0], dict) and "queue_key" not in parsed[0]:
            return parsed[0]
        return {"items": parsed, "results": parsed, "audits": parsed}
    return parsed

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
            print(msg); EXHAUSTED.add(mkey)

def all_exhausted():
    with STATE_LOCK: return len(EXHAUSTED) >= len(PROVIDER_POOL)

def pick_candidates(avoid_families=None, avoid_keys=None, prefer_groq=False, gemini_only=False):
    af, ak = set(avoid_families or []), set(avoid_keys or [])
    with STATE_LOCK:
        avail = [m for m in PROVIDER_POOL if m["key"] not in EXHAUSTED]
    if gemini_only:
        avail = [m for m in avail if m["provider"] == "gemini"]
    avail.sort(key=lambda m: (
        1 if m["family"] in af else 0,
        1 if m["key"] in ak else 0,
        0 if (prefer_groq and m["provider"] == "groq") else (0 if (not prefer_groq and m["provider"] == "gemini") else 1),
        m["rank"]
    ))
    return avail

def call_single_provider(m, prompt, temp):
    prov = m["provider"]
    if prov == "gemini":
        r = requests.post(
            f"https://generativelanguage.googleapis.com/v1beta/models/{m['model']}:generateContent",
            headers={"x-goog-api-key": GEMINI_API_KEY, "Content-Type": "application/json"},
            json={"contents": [{"parts": [{"text": prompt}]}], "generationConfig": {"temperature": temp, "maxOutputTokens": 16384, "responseMimeType": "application/json"}},
            timeout=m["timeout"]
        )
        if r.status_code != 200: return r.status_code, r.text
        cands = r.json().get("candidates") or []
        return (200, cands[0].get("content", {}).get("parts", [{}])[0].get("text", "")) if cands else (500, "empty")
    elif prov == "groq":
        r = requests.post(
            "https://api.groq.com/openai/v1/chat/completions",
            headers={"Authorization": f"Bearer {GROQ_API_KEY}", "Content-Type": "application/json"},
            json={"model": m["model"], "temperature": temp, "max_tokens": 4096, "response_format": {"type": "json_object"}, "messages": [{"role": "system", "content": "Return ONLY a strict valid JSON object."}, {"role": "user", "content": prompt}]},
            timeout=m["timeout"]
        )
        if r.status_code != 200: return r.status_code, r.text
        ch = r.json().get("choices") or []
        return (200, ch[0].get("message", {}).get("content", "")) if ch else (500, "empty")
    elif prov == "openrouter":
        r = requests.post(
            "https://openrouter.ai/api/v1/chat/completions",
            headers={"Authorization": f"Bearer {OPENROUTER_API_KEY}", "Content-Type": "application/json", "HTTP-Referer": "https://clavis-platform.pages.dev", "X-Title": "Clavis MedEdu Factory"},
            json={"model": m["model"], "temperature": temp, "max_tokens": 4096, "messages": [{"role": "system", "content": "Return ONLY a strict valid JSON object."}, {"role": "user", "content": prompt}]},
            timeout=m["timeout"]
        )
        if r.status_code != 200: return r.status_code, r.text
        ch = r.json().get("choices") or []
        return (200, ch[0].get("message", {}).get("content", "")) if ch else (500, "empty")
    return 400, "unknown provider"

def call_llm_json(prompt, temp=0.25, avoid_families=None, avoid_keys=None, prefer_groq=False, gemini_only=False):
    candidates = pick_candidates(avoid_families=avoid_families, avoid_keys=avoid_keys, prefer_groq=prefer_groq, gemini_only=gemini_only)
    if not candidates:
        raise RuntimeError("GEMINI_EXHAUSTED" if gemini_only else "ALL_PROVIDERS_EXHAUSTED")
    last_err = "No providers"
    for m in candidates:
        if time_budget_exceeded(): raise RuntimeError("TIME_BUDGET_REACHED")
        mkey = m["key"]
        with MODEL_LOCKS[mkey]:
            with STATE_LOCK:
                if mkey in EXHAUSTED: continue
            elapsed = time.time() - LAST_CALL_TS.get(mkey, 0)
            if elapsed < m["gap"]: time.sleep(m["gap"] - elapsed)
            LAST_CALL_TS[mkey] = time.time()
        try: code, payload = call_single_provider(m, prompt, temp)
        except Exception as e: last_err = f"{mkey} net: {e}"; record_fail(mkey, str(e)[:90], 3); continue
        if code == 200:
            try: return clean_no_emdash(extract_json_obj(payload)), m
            except Exception as pe: last_err = f"{mkey} JSON: {pe}"; record_fail(mkey, str(pe)[:80], 3); continue
        elif code == 429:
            if any(w in (payload or "").lower() for w in ("perday", "daily", "tpd", "rpd")):
                retire_model(mkey, f"  [QUOTA 429] {mkey} hit daily limit -> rotating.")
            else: record_fail(mkey, "HTTP 429 rpm", 2)
            last_err = f"{mkey} 429"
        elif code == 503: record_fail(mkey, "HTTP 503 high demand", 3); last_err = f"{mkey} 503"
        elif code in (400, 401, 402, 403, 404): retire_model(mkey, f"  [SKIP] {mkey} HTTP {code}: {(payload or '')[:120]}"); last_err = f"{mkey} HTTP {code}"
        else: record_fail(mkey, f"HTTP {code}", 3); last_err = f"{mkey} HTTP {code}"
    if all_exhausted(): raise RuntimeError("ALL_PROVIDERS_EXHAUSTED")
    raise RuntimeError(f"Call failed: {last_err}")

def ngram_overlap(text_a, text_b, n=4):
    a_toks, b_toks = re.findall(r"[a-z0-9]+", (text_a or "").lower()), re.findall(r"[a-z0-9]+", (text_b or "").lower())
    if len(a_toks) < n or len(b_toks) < n: return 0.0
    sa = {tuple(a_toks[i:i+n]) for i in range(len(a_toks) - n + 1)}
    sb = {tuple(b_toks[i:i+n]) for i in range(len(b_toks) - n + 1)}
    return len(sa & sb) / max(1, len(sa))

def kw_set(text):
    return {w for w in re.findall(r"[a-z0-9]{4,}", (text or "").lower()) if w not in STOP_WORDS}

def is_duplicate_rule(stem, subtopic, pivot, verdict, system_slug, existing_rules):
    s_w = kw_set(stem)
    r_w = kw_set(f"{subtopic} {pivot} {verdict}")
    for old in existing_rules.get(system_slug, []):
        if ngram_overlap(stem, old["stem"], n=4) >= 0.25:
            return "Stem 4-gram overlap"
        o_sw = kw_set(old["stem"])
        if s_w and o_sw and (len(s_w & o_sw) / len(s_w | o_sw)) >= 0.55:
            return "Stem keyword duplicate"
        o_rw = kw_set(old["rule_txt"])
        shared = len(r_w & o_rw)
        if r_w and o_rw and shared >= 4 and (shared / len(r_w | o_rw)) >= 0.48:
            return "Rule-level (pivot/verdict) duplicate"
    return None

def find_best_pearl_id(system_slug, subtopic, stem, pearls_catalog):
    qw = kw_set(f"{subtopic} {stem}")
    best_id, best_score = None, 0
    for p in pearls_catalog:
        if p["system_slug"] != system_slug: continue
        sc = len(qw & kw_set(p["title"]))
        if sc > best_score: best_score, best_id = sc, p["id"]
    return best_id if best_score >= 2 else None

def format_snippets(snippets):
    if not snippets:
        return f"No textbook excerpt retrieved. Ground strictly in {GUIDELINE_ANCHOR} Do NOT invent page numbers."
    return "\n\n".join(
        f"[{s['book']} | {s['chapter']} | {'p. ' + str(s['page']) if s.get('page') else 'page unverified'}]\n{s['excerpt']}"
        for s in snippets
    )

def sanitize_big3_refs(refs_dict, snippets):
    snip_map = {s["book"]: s for s in (snippets or [])}
    clean = {}
    for k, v in (refs_dict or {}).items():
        val = str(v).strip()
        if k in ("Bailey_28th", "Sabiston_22nd", "Schwartz_11th"):
            if k not in snip_map: continue
            s = snip_map[k]
            vp = str(s.get("page") or "").strip()
            nums = re.findall(r"pp?\.?\s*(\d{1,4})", val, re.I)
            if not vp or not nums or not all(n == vp for n in nums):
                ch = s.get("chapter") or "Verified Section"
                val = f"{ch} | p. {vp}" if vp else ch
            clean[k] = val
        elif k.lower() == "guidelines" and val:
            clean["Guidelines"] = val
    if not clean:
        for bk, s in snip_map.items():
            clean[bk] = f"{s.get('chapter') or 'Verified Section'} | p. {s['page']}" if s.get("page") else (s.get("chapter") or "Verified Section")
    return clean or {"Guidelines": "Verified 2025-2027 Surgical Guidelines"}

def exact_key_map(records, expected_keys):
    ks = set(expected_keys)
    return {str(r.get("queue_key", "")).strip(): r for r in (records or []) if isinstance(r, dict) and str(r.get("queue_key", "")).strip() in ks}

def validate_also_tested(also_list):
    if not isinstance(also_list, list) or len(also_list) < 2: return False
    return len([x for x in also_list if isinstance(x, str) and ":" in x and len(x.split()) >= 10]) >= 2

def sanitize_flips(raw_flips, ck):
    if not isinstance(raw_flips, dict): return {}
    return {str(k).upper().strip(): str(v).strip() for k, v in raw_flips.items() if str(k).upper().strip() != ck}

# BOOK CHAPTER ENGINE (GEMINI 16K + MANDATORY CHECKLIST + 1-PASS REPAIR)
def process_book_chapters(pending_chapters, pearls_catalog):
    pub_n = 0
    for ch in pending_chapters:
        if time_budget_exceeded() or all_exhausted(): break
        qk, slug, title_seed = ch["queue_key"], ch["system_slug"], ch["title"]
        checklist = ch.get("mandatory_pyqs") or []
        chk_txt = "\n".join(f"- {c}" for c in checklist) if checklist else "- Cover all high-yield classifications, earliest/first clinical changes, numeric cutoffs, and surgical traps."
        snips_txt = format_snippets(ch.get("big3_snippets") or [])

        base_prompt = f"""You are a senior Indian MCh Surgical Professor authoring ONE EXHAUSTIVE, publication-grade chapter for a NEET SS & MS/DNB Surgery textbook.

CHAPTER TITLE (use cleanly without adding "Comprehensive Study Note:"):
{title_seed}
System: {slug}

MANDATORY PYQ & EXAM CHECKLIST (YOU MUST EXPLICITLY COVER EVERY SINGLE POINT BELOW):
{chk_txt}

VERIFIED TEXTBOOK EXCERPTS:
{snips_txt}

RULES:
1. No artificial word limit (target 1,200 to 2,200+ words). Be exhaustive so a resident needs no secondary note.
2. Structure cleanly:
   - ### 1-Minute High-Yield Anchor
   - ### Pathophysiology, Staging & Classifications (complete Markdown tables with >= 4 columns: Grade/Stage, Exact Criteria/Cutoffs, Key Clinical Change/Risk, Definitive Management)
   - ### Diagnostic Workup & Stepwise Management Algorithm
   - ### Operative Landmarks, Complications & Recent Advances ({GUIDELINE_ANCHOR})
   - ### Classic Exam Traps & Deep Pearls (tag niche facts with [DEEP], PYQs with [PYQ], high repeats with [HIGH-REPEAT], traps with [TRAP]).
3. Never use em dashes. Do NOT invent textbook page numbers beyond the excerpts.

Return ONLY valid JSON:
{{"title": "{title_seed[:90]}", "summary_md": "Full comprehensive markdown chapter", "big3_citations": {{"Bailey_28th": "...", "Sabiston_22nd": "...", "Guidelines": "..."}}}}"""

        try:
            draft, author_meta = call_llm_json(base_prompt, temp=0.25, gemini_only=True)
            md = str(draft.get("summary_md", "")).strip()
            pid = f"note_comp_{qk.lower()}"
            models_str = author_meta["key"]

            for repair_pass in range(2):
                audit_prompt = f"""You are a skeptical surgical board professor auditing this comprehensive chapter on "{title_seed}".
MANDATORY CHECKLIST TO VERIFY:
{chk_txt}
CHAPTER CONTENT:
{md}
Check strictly: (1) Every checklist item is explicitly covered, (2) Every classification table has complete columns (no missing grades or clinical meaning), (3) All cutoffs/staging/management match {GUIDELINE_ANCHOR}.
Return ONLY valid JSON: {{"note_accurate": true, "error_note": ""}}"""
                au, judge_meta = call_llm_json(audit_prompt, temp=0.1, avoid_families=[author_meta["family"]], avoid_keys=[author_meta["key"]], prefer_groq=True)
                models_str = f"{author_meta['key']}+{judge_meta['key']}"

                word_cnt = len(md.split())
                if bool(au.get("note_accurate", False)) and word_cnt >= 900:
                    clean_refs = sanitize_big3_refs(draft.get("big3_citations") or {}, ch.get("big3_snippets") or [])
                    title = clean_note_title(draft.get("title") or title_seed)
                    turso_exec([
                        ("""INSERT OR REPLACE INTO pearls_notes
                            (id, exam_family, specialty_group, system_slug, title, pearl_type, content_kind, summary_md, svg_asset_path, big3_citations_json)
                            VALUES (?,?,?,?,?,?,?,?,?,?)""",
                         [pid, "NEET_SS", "SURGICAL", slug, title, "BOOK_CHAPTER", "NOTE", md, None, json.dumps(clean_refs)]),
                        ("INSERT OR REPLACE INTO factory_log (queue_key, item_type, status, generated_id, model_used, reason, payload_json) VALUES (?,?,?,?,?,?,?)",
                         [qk, "NOTE", "PUBLISHED", pid, models_str, f"VERIFIED_BOOK_CH_P{repair_pass+1}", None])
                    ])
                    pearls_catalog.append({"id": pid, "system_slug": slug, "title": title, "content_kind": "NOTE"})
                    pub_n += 1
                    print(f"  [PUBLISHED BOOK CHAPTER] {pid} ({word_cnt} words, pass {repair_pass+1}) via {models_str}")
                    break

                err = str(au.get("error_note") or "").strip()
                if word_cnt < 900:
                    err = (err + f" Chapter is too brief ({word_cnt} words). Expand exhaustively to 1,200-2,200 words with full tables and clinical rules.").strip()
                err = err or "Incomplete or inaccurate"
                if repair_pass == 0 and not time_budget_exceeded():
                    print(f"  [REPAIRING CHAPTER] {qk}: {err[:120]}")
                    repair_prompt = f"""Fix EVERY issue flagged by the surgical board auditor in your chapter on "{title_seed}".
AUDITOR FEEDBACK: {err}
MANDATORY CHECKLIST: {chk_txt}
PREVIOUS DRAFT:
{md}
Return ONLY valid JSON with the fully corrected, complete chapter:
{{"title": "{title_seed[:90]}", "summary_md": "Full corrected markdown chapter", "big3_citations": {json.dumps(draft.get('big3_citations') or {})}}}"""
                    draft, author_meta = call_llm_json(repair_prompt, temp=0.2, gemini_only=True)
                    md = str(draft.get("summary_md", "")).strip()
                else:
                    turso_exec([("INSERT OR REPLACE INTO factory_log (queue_key, item_type, status, generated_id, model_used, reason, payload_json) VALUES (?,?,?,?,?,?,?)", [qk, "NOTE", "QUARANTINED", pid, models_str, err[:400], json.dumps(draft)[:8000]])])
                    print(f"  [QUARANTINED CHAPTER] {qk}: {err[:120]}")
        except Exception as e:
            print(f"  [CHAPTER STOP] {qk}: {str(e)[:150]}")
            if any(k in str(e) for k in ("GEMINI_EXHAUSTED", "ALL_PROVIDERS_EXHAUSTED", "TIME_BUDGET_REACHED")):
                break
    return pub_n

# MCQ ENGINE (3-GATE + RULE DEDUPE + 1-PASS AUTO-REPAIR)
def verify_mcq_list(gate1_passed, author_meta):
    passed_keys = [it["queue_key"] for it, _, _ in gate1_passed]
    judge_blocks, fact_blocks = [], []
    for idx, (it, d, _) in enumerate(gate1_passed, 1):
        opts_str = "\n".join(f"{o['key']}. {o['text']}" for o in d["options"])
        ex_txt = format_snippets(it.get("big3_snippets", []))
        judge_blocks.append(f"--- CASE {idx} (queue_key: {it['queue_key']}) ---\nSTEM: {d['stem']}\nOPTIONS:\n{opts_str}\nEXCERPTS:\n{ex_txt}")
        fact_blocks.append(f"--- AUDIT {idx} (queue_key: {it['queue_key']}) ---\nKEY: {d['correct_key']}\nVERDICT: {d.get('verdict_1line','')}\nFLIPS: {json.dumps(d.get('distractor_flips',{}))}\nTABLE: {d.get('visual_aid_md','')}\nALSO: {json.dumps(d.get('also_tested',[]))}\nEXCERPTS:\n{ex_txt}")

    judge_prompt = f"""You are an independent surgical board examiner solving {len(gate1_passed)} NEET SS MCQs completely BLIND.
{chr(10).join(judge_blocks)}
RULES:
- Pick single best answer (A, B, C, D) and confidence (HIGH, MEDIUM, LOW).
- Set has_flaw=true ONLY if two options are equally valid, math is wrong, or an outdated guideline is used ({GUIDELINE_ANCHOR}).
- Set grounded_ok=false ONLY if the answer CONTRADICTS the reference excerpts or guidelines.
Return ONLY valid JSON: {{"results": [{{"queue_key": "...", "blind_answer": "A", "confidence": "HIGH", "has_flaw": false, "grounded_ok": true, "flaw_note": ""}}]}}"""

    fact_prompt = f"""You are a surgical textbook fact-checker auditing explanations, tables, and Also-Tested answers for {len(gate1_passed)} NEET SS MCQs.
{chr(10).join(fact_blocks)}
Verify all cutoffs, staging grades, table columns, and Also-Tested answers match {GUIDELINE_ANCHOR} and do not contradict excerpts.
Return ONLY valid JSON: {{"audits": [{{"queue_key": "...", "explanation_accurate": true, "error_note": ""}}]}}"""

    with ThreadPoolExecutor(max_workers=2) as pool:
        f_judge = pool.submit(call_llm_json, judge_prompt, 0.1, [author_meta["family"]], [author_meta["key"]], True)
        f_fact = pool.submit(call_llm_json, fact_prompt, 0.1, [author_meta["family"]], [author_meta["key"]], False)
        verdicts_obj, judge_meta = f_judge.result()
        facts_obj, fact_meta = f_fact.result()

    v_map = exact_key_map(verdicts_obj.get("results") or verdicts_obj.get("verdicts") or [], passed_keys)
    f_map = exact_key_map(facts_obj.get("audits") or facts_obj.get("results") or [], passed_keys)
    return v_map, f_map, judge_meta, fact_meta

def process_mcq_batch(batch_items, pearls_catalog, existing_rules):
    blocks = []
    for idx, it in enumerate(batch_items, 1):
        blocks.append(
            f"--- ITEM {idx} (queue_key: {it['queue_key']}) ---\n"
            f"System: {it['system_title']} ({it['system_slug']})\n"
            f"Topic cue: {it['concept_clue']}\nKey angle: {it['answer_clue']}\n"
            f"VERIFIED EXCERPTS:\n{format_snippets(it.get('big3_snippets', []))}"
        )

    author_prompt = f"""You are a senior Indian MCh Surgical Faculty examiner writing {len(batch_items)} original, exit-level NEET SS Surgical Group clinical vignette MCQs grounded in {GUIDELINE_ANCHOR}.

{chr(10).join(blocks)}

STRICT RULES:
1. Rich clinical vignette (55-115 words) testing surgical management, staging, or classification. NEVER write "All of the following EXCEPT" stems.
2. 4 plausible options (A, B, C, D). Plain text ONLY inside stem, options, pivot_clue, verdict_1line, and distractor_flips.
3. Put ONLY the 3 WRONG option keys in distractor_flips.
4. In visual_aid_md, include a COMPLETE markdown comparison table (>= 3 columns for classifications) or complete exam criteria with [PYQ], [HIGH-REPEAT], [TRAP] tags.
5. CRITICAL FOR also_tested: NEVER write bare topic titles! Every bullet MUST state BOTH the concept AND its exact clinical answer/rule (format: "**Concept:** Direct concise clinical answer/cutoff.").
6. In big3_refs, ONLY cite books/pages shown in VERIFIED EXCERPTS (or Guidelines). Never use em dashes.

Return ONLY valid JSON:
{{"items": [{{"queue_key": "exact queue_key", "subtopic": "2-5 words", "difficulty": "MODERATE | HARD | TRAP", "stem": "...", "options": [{{"key":"A","text":"..."}},{{"key":"B","text":"..."}},{{"key":"C","text":"..."}},{{"key":"D","text":"..."}}], "correct_key": "A", "pivot_clue": "...", "verdict_1line": "...", "distractor_flips": {{"B":"...","C":"...","D":"..."}}, "visual_aid_md": "...", "also_tested": ["**Concept 1:** Direct answer...", "**Concept 2:** Direct answer...", "**Concept 3:** Direct answer..."], "big3_refs": {{"Bailey_28th": "...", "Guidelines": "..."}}, "textbook_nuance": null}}]}}"""

    resp_obj, author_meta = call_llm_json(author_prompt, temp=0.3, prefer_groq=False)
    drafts_raw = resp_obj.get("items") or resp_obj.get("questions") or []
    expected_keys = [it["queue_key"] for it in batch_items]
    draft_map = exact_key_map(drafts_raw, expected_keys)
    item_map = {it["queue_key"]: it for it in batch_items}

    gate1_passed, db_stmts = [], []
    pub_cnt, quar_cnt = 0, 0

    for qk in expected_keys:
        if qk not in draft_map: continue
        d, it = draft_map[qk], item_map[qk]
        qid = f"CLV-{qk.replace('MCQ_', '').replace('_', '-')}"
        stem = str(d.get("stem", "")).strip()
        opts = d.get("options", [])
        ck = str(d.get("correct_key", "")).upper().strip()
        flips = sanitize_flips(d.get("distractor_flips", {}), ck)
        d["distractor_flips"] = flips
        raw_ref = f"{it.get('concept_clue','')} {it.get('answer_clue','')} " + " ".join(s["excerpt"] for s in it.get("big3_snippets", []))
        dup_reason = is_duplicate_rule(stem, d.get("subtopic", ""), d.get("pivot_clue", ""), d.get("verdict_1line", ""), it["system_slug"], existing_rules)

        fail = None
        if len(stem.split()) < 30: fail = "Stem too short"
        elif re.search(r"all of the following.*except", stem, re.I): fail = "Generic EXCEPT stem"
        elif not isinstance(opts, list) or len(opts) != 4 or {o.get("key") for o in opts} != {"A","B","C","D"}: fail = "Invalid options"
        elif ck not in {"A","B","C","D"}: fail = "Invalid key"
        elif ngram_overlap(stem, raw_ref, n=4) >= 0.15: fail = "4-gram overlap >= 15%"
        elif dup_reason: fail = f"Duplicate ({dup_reason})"
        elif not all(k in flips and len(flips[k]) > 10 for k in ["A","B","C","D"] if k != ck): fail = "Missing distractor flips"
        elif not validate_also_tested(d.get("also_tested")): fail = "also_tested lacks direct answers"

        if fail:
            db_stmts.append(("INSERT OR REPLACE INTO factory_log (queue_key, item_type, status, generated_id, model_used, reason, payload_json) VALUES (?,?,?,?,?,?,?)", [qk, "MCQ", "QUARANTINED", qid, author_meta["key"], f"Gate1: {fail}", json.dumps(d)[:8000]]))
            quar_cnt += 1; print(f"  [QUARANTINED G1] {qk}: {fail}")
        else:
            gate1_passed.append((it, d, qid))

    if db_stmts: turso_exec(db_stmts); db_stmts = []

    q_cols = ["id","exam_family","specialty_group","system_slug","subtopic","pool_type","gt_id","gt_section","yield_tier","source_origin","pyq_tag","difficulty","stem","options_json","correct_key","pivot_clue","verdict_1line","distractor_flips_json","visual_aid_md","also_tested_json","big3_refs_json","textbook_nuance","linked_pearl_id","image_url","image_license","image_attribution"]

    def save_verified(it, d, qid, models_str, tag_status):
        clean_refs = sanitize_big3_refs(d.get("big3_refs", {}), it.get("big3_snippets", []))
        subtopic = str(d.get("subtopic", "Surgical Core"))[:80]
        linked_pid = find_best_pearl_id(it["system_slug"], subtopic, d["stem"], pearls_catalog)
        pyq_label = it.get("pyq_tag") or ("NEET SS PYQ Core" if it.get("is_pyq") else None)
        ck_clean = str(d["correct_key"]).upper().strip()
        flips_clean = sanitize_flips(d.get("distractor_flips", {}), ck_clean)
        q_vals = [
            qid, "NEET_SS", "SURGICAL", it["system_slug"], subtopic, "QBANK_CORE", None, None,
            normalize_tier(it.get("yield_tier")), it.get("source_origin", "BIG_3_TEXTBOOK"),
            pyq_label, str(d.get("difficulty", "MODERATE")).upper(),
            d["stem"], json.dumps(d["options"]), ck_clean,
            d["pivot_clue"], d["verdict_1line"], json.dumps(flips_clean),
            d.get("visual_aid_md"), json.dumps(d.get("also_tested", [])),
            json.dumps(clean_refs), d.get("textbook_nuance"), linked_pid,
            it.get("curated_image_url"), it.get("curated_image_license"), it.get("curated_image_attribution")
        ]
        db_stmts.append((f"INSERT OR REPLACE INTO questions ({','.join(q_cols)}) VALUES ({','.join(['?']*len(q_cols))})", q_vals))
        db_stmts.append(("INSERT OR REPLACE INTO factory_log (queue_key, item_type, status, generated_id, model_used, reason, payload_json) VALUES (?,?,?,?,?,?,?)", [it["queue_key"], "MCQ", "PUBLISHED", qid, models_str, tag_status, None]))
        existing_rules.setdefault(it["system_slug"], []).append({"stem": d["stem"], "rule_txt": f"{subtopic} {d['pivot_clue']} {d['verdict_1line']}"})
        print(f"  [PUBLISHED] {qid} ({it['system_slug']}) [{tag_status}] via {models_str}")

    if gate1_passed:
        v_map, f_map, judge_meta, fact_meta = verify_mcq_list(gate1_passed, author_meta)
        to_repair = []

        for it, d, qid in gate1_passed:
            qk = it["queue_key"]
            v, fc = v_map.get(qk), f_map.get(qk)
            models_str = f"{author_meta['key']}+{judge_meta['key']}+{fact_meta['key']}"
            ck = str(d["correct_key"]).upper().strip()
            passed = (
                v and fc
                and str(v.get("blind_answer", "")).upper().strip() == ck
                and str(v.get("confidence", "")).upper().strip() == "HIGH"
                and not bool(v.get("has_flaw", True))
                and bool(v.get("grounded_ok", False))
                and bool(fc.get("explanation_accurate", False))
            )
            if passed:
                save_verified(it, d, qid, models_str, "VERIFIED_3GATE_V33")
                pub_cnt += 1
            else:
                err_msg = f"G2(a={ck},b={v.get('blind_answer') if v else '?'},flaw={v.get('flaw_note','') if v else 'missing'}) | G3({fc.get('error_note','') if fc else 'missing'})"
                to_repair.append((it, d, qid, err_msg, models_str))

        if to_repair and not time_budget_exceeded():
            rep_blocks = [
                f"--- REPAIR {idx} (queue_key: {it['queue_key']}) ---\nAUDITOR ERROR: {err}\nDRAFT: {json.dumps(d)}\nEXCERPTS: {format_snippets(it.get('big3_snippets', []))}"
                for idx, (it, d, _, err, _) in enumerate(to_repair, 1)
            ]
            rep_prompt = f"""Fix EVERY clinical or structural flaw flagged by the surgical board auditors below ({GUIDELINE_ANCHOR}). Never use em dashes.
{chr(10).join(rep_blocks)}
Return ONLY valid JSON: {{"items": [ ...same MCQ JSON schema with exact queue_key... ]}}"""
            try:
                rep_obj, rep_author = call_llm_json(rep_prompt, temp=0.2, prefer_groq=False)
                rep_map = exact_key_map(rep_obj.get("items") or [], [x[0]["queue_key"] for x in to_repair])
                rep_passed = [(it, rep_map[it["queue_key"]], qid) for it, _, qid, _, _ in to_repair if it["queue_key"] in rep_map]
                if rep_passed:
                    rv_map, rf_map, rj_meta, rf_meta = verify_mcq_list(rep_passed, rep_author)
                    for it, rd, qid in rep_passed:
                        qk = it["queue_key"]
                        rv, rfc = rv_map.get(qk), rf_map.get(qk)
                        r_models = f"{rep_author['key']}+{rj_meta['key']}+{rf_meta['key']}"
                        rck = str(rd.get("correct_key", "")).upper().strip()
                        rflips = sanitize_flips(rd.get("distractor_flips", {}), rck)
                        r_ok = (
                            rv and rfc and rck in {"A","B","C","D"}
                            and str(rv.get("blind_answer", "")).upper().strip() == rck
                            and str(rv.get("confidence", "")).upper().strip() == "HIGH"
                            and not bool(rv.get("has_flaw", True))
                            and bool(rv.get("grounded_ok", False))
                            and bool(rfc.get("explanation_accurate", False))
                            and all(k in rflips and len(rflips[k]) > 10 for k in ["A","B","C","D"] if k != rck)
                            and validate_also_tested(rd.get("also_tested"))
                        )
                        if r_ok:
                            save_verified(it, rd, qid, r_models, "VERIFIED_AUTO_REPAIRED")
                            pub_cnt += 1
                        else:
                            reason = f"PostRepairFail: G2({rv.get('flaw_note','') if rv else '?'}) | G3({rfc.get('error_note','') if rfc else '?'})"
                            db_stmts.append(("INSERT OR REPLACE INTO factory_log (queue_key, item_type, status, generated_id, model_used, reason, payload_json) VALUES (?,?,?,?,?,?,?)", [qk, "MCQ", "QUARANTINED", qid, r_models, reason[:450], json.dumps(rd)[:8000]]))
                            quar_cnt += 1; print(f"  [QUARANTINED POST-REPAIR] {qk}: {reason[:125]}")
                for it, d, qid, err, ms in to_repair:
                    if it["queue_key"] not in rep_map:
                        db_stmts.append(("INSERT OR REPLACE INTO factory_log (queue_key, item_type, status, generated_id, model_used, reason, payload_json) VALUES (?,?,?,?,?,?,?)", [it["queue_key"], "MCQ", "QUARANTINED", qid, ms, err[:450], json.dumps(d)[:8000]]))
                        quar_cnt += 1
            except Exception as re_err:
                print(f"  [REPAIR SKIPPED] {str(re_err)[:120]}")
                for it, d, qid, err, ms in to_repair:
                    db_stmts.append(("INSERT OR REPLACE INTO factory_log (queue_key, item_type, status, generated_id, model_used, reason, payload_json) VALUES (?,?,?,?,?,?,?)", [it["queue_key"], "MCQ", "QUARANTINED", qid, ms, err[:450], json.dumps(d)[:8000]]))
                    quar_cnt += 1

        if db_stmts: turso_exec(db_stmts)
    return pub_cnt, quar_cnt

def load_queue_file(base_path):
    for p in (f"{base_path}.json", f"{base_path}.json.gz"):
        if os.path.exists(p):
            with open(p, "rb") as fb:
                magic = fb.read(2)
            if magic == b"\x1f\x8b":
                with gzip.open(p, "rt", encoding="utf-8") as f:
                    return json.load(f), p
            with open(p, "r", encoding="utf-8") as f:
                return json.load(f), p
    return [], None

def main():
    ensure_schema()
    done_keys, pearls_catalog, existing_rules = load_turso_state()
    book_q, book_src = load_queue_file("factory/queue_book_notes")
    mcq_q, mcq_src = load_queue_file("factory/queue_mcqs")
    active_provs = sorted({m["provider"] for m in PROVIDER_POOL})
    print(f"[CLAVIS FACTORY v3.3] Providers: {active_provs} ({len(PROVIDER_POOL)} models) | Done: {len(done_keys)} | Library: {len(pearls_catalog)}")
    print(f"[QUEUES] Books: {book_src} ({len(book_q)}) | MCQs: {mcq_src} ({len(mcq_q)})")

    pub_notes = 0
    if book_q:
        pending_ch = [c for c in book_q if c["queue_key"] not in done_keys][:NOTES_PER_RUN]
        if pending_ch:
            pub_notes = process_book_chapters(pending_ch, pearls_catalog)

    pending_mcqs = [x for x in mcq_q if x["queue_key"] not in done_keys][:MCQS_PER_RUN]

    tot_pub_m, tot_quar_m = 0, 0
    for i in range(0, len(pending_mcqs), MCQ_BATCH_SIZE):
        if time_budget_exceeded() or all_exhausted():
            print("[GUARD] Soft time cap or provider exhaustion reached. Exiting cleanly.")
            break
        chunk = pending_mcqs[i:i + MCQ_BATCH_SIZE]
        print(f"\n[MCQ BATCH {i//MCQ_BATCH_SIZE + 1}] Processing {len(chunk)} items...")
        try:
            p_c, q_c = process_mcq_batch(chunk, pearls_catalog, existing_rules)
            tot_pub_m += p_c; tot_quar_m += q_c
        except Exception as e:
            print(f"  [BATCH STOP] {str(e)[:160]}")
            if any(k in str(e) for k in ("ALL_PROVIDERS_EXHAUSTED", "TIME_BUDGET_REACHED")):
                break

    elapsed_min = (time.time() - START_TIME) / 60.0
    print(f"\n[RUN COMPLETE in {elapsed_min:.1f}m] Book Chapters: {pub_notes} | MCQs Published: {tot_pub_m} | Quarantined: {tot_quar_m}")

if __name__ == "__main__":
    main()
