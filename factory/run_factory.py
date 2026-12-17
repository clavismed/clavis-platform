import os, re, sys, json, gzip, time, random, threading, requests
from concurrent.futures import ThreadPoolExecutor

sys.stdout.reconfigure(line_buffering=True)

START_TIME = time.time()
MAX_RUN_SECONDS = int(os.environ.get("MAX_RUN_SECONDS", "660"))  # 11m graceful cap inside 15m job

GEMINI_API_KEY = os.environ["GEMINI_API_KEY"].strip()
TURSO_DB_URL = os.environ["TURSO_DATABASE_URL"].strip()
TURSO_AUTH_TOKEN = os.environ["TURSO_AUTH_TOKEN"].strip()
HTTP_URL = TURSO_DB_URL.replace("libsql://", "https://").rstrip("/") + "/v2/pipeline"
TURSO_HEADERS = {"Authorization": f"Bearer {TURSO_AUTH_TOKEN}", "Content-Type": "application/json"}

MCQS_PER_RUN = int(os.environ.get("MCQS_PER_RUN", "32"))
PEARLS_PER_RUN = int(os.environ.get("PEARLS_PER_RUN", "4"))
MCQ_BATCH_SIZE = 4
PEARL_BATCH_SIZE = 4

# Confirmed fast free-tier models first; independent RPM buckets allow parallel Gate 2 + Gate 3
MODEL_POOL = [
    ("gemini-3.8-flash", 12.5),
    ("gemini-3.6-flash", 12.5),
    ("gemini-3.5-flash-lite", 4.5),
    ("gemini-4-hydrogen", 13.0),
]

STATE_LOCK = threading.Lock()
MODEL_LOCKS = {m: threading.Lock() for m, _ in MODEL_POOL}
EXHAUSTED_MODELS = set()
MODEL_FAILS = {}
LAST_CALL_TS = {}

LINK_STOP = {
    "with","from","that","this","have","been","were","into","over","most","more","less","than",
    "only","also","when","what","which","after","before","acute","chronic","surgery","surgical",
    "patient","management","diagnosis","syndrome","disease","treatment","grade","stage","type",
    "class","table","rules","core","clinical","high","yield","notes","pearls","injury","trauma"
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
        ("SELECT id, system_slug, title FROM pearls_notes", [])
    ])
    done_keys = {row[0]["value"] for row in res[0]["response"]["result"].get("rows", [])}
    pearls_catalog = [
        {"id": row[0]["value"], "system_slug": row[1]["value"], "title": row[2]["value"]}
        for row in res[1]["response"]["result"].get("rows", [])
    ]
    return done_keys, pearls_catalog

def find_best_pearl_id(system_slug, subtopic, stem, pearls_catalog):
    q_words = {w for w in re.findall(r"[a-z]{4,}", f"{subtopic} {stem}".lower()) if w not in LINK_STOP}
    if not q_words:
        return None
    best_id, best_score = None, 0
    for p in pearls_catalog:
        if p["system_slug"] != system_slug:
            continue
        p_words = {w for w in re.findall(r"[a-z]{4,}", p["title"].lower()) if w not in LINK_STOP}
        score = len(q_words & p_words)
        if score > best_score:
            best_score, best_id = score, p["id"]
    return best_id if best_score >= 2 else None

def parse_json_loose(text):
    t = (text or "").strip()
    t = re.sub(r"^```(?:json)?\s*", "", t)
    t = re.sub(r"\s*```$", "", t)
    return json.loads(t)

def record_model_fail(model, reason):
    with STATE_LOCK:
        MODEL_FAILS[model] = MODEL_FAILS.get(model, 0) + 1
        cnt = MODEL_FAILS[model]
        print(f"  [MODEL WARN] {model} ({cnt}/2): {reason}")
        if cnt >= 2:
            print(f"  [RETIRED] {model} retired for remainder of this run.")
            EXHAUSTED_MODELS.add(model)

def retire_model(model, msg):
    with STATE_LOCK:
        if model not in EXHAUSTED_MODELS:
            print(msg)
            EXHAUSTED_MODELS.add(model)

def get_ordered_models(avoid_models=None, prefer_fast=False):
    avoid = set(avoid_models or [])
    with STATE_LOCK:
        avail = [(m, gap) for m, gap in MODEL_POOL if m not in EXHAUSTED_MODELS]
    if prefer_fast:
        avail.sort(key=lambda x: x[1])
    if avoid and len(avail) > 1:
        preferred = [x for x in avail if x[0] not in avoid]
        fallback = [x for x in avail if x[0] in avoid]
        avail = preferred + fallback
    return avail

def all_models_exhausted():
    with STATE_LOCK:
        return len(EXHAUSTED_MODELS) >= len(MODEL_POOL)

def call_gemini_json(prompt, temp=0.25, avoid_models=None, prefer_fast=False):
    candidates = get_ordered_models(avoid_models=avoid_models, prefer_fast=prefer_fast)
    if not candidates:
        raise RuntimeError("ALL_MODELS_EXHAUSTED_429")

    last_err = "No models available"
    for model, min_gap in candidates:
        if time_budget_exceeded():
            raise RuntimeError("TIME_BUDGET_REACHED")

        url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"
        body = {
            "contents": [{"parts": [{"text": prompt}]}],
            "generationConfig": {
                "temperature": temp,
                "maxOutputTokens": 8192,
                "responseMimeType": "application/json"
            }
        }

        for attempt in range(2):
            with MODEL_LOCKS[model]:
                with STATE_LOCK:
                    if model in EXHAUSTED_MODELS:
                        break
                elapsed = time.time() - LAST_CALL_TS.get(model, 0)
                if elapsed < min_gap:
                    time.sleep(min_gap - elapsed)
                LAST_CALL_TS[model] = time.time()

            try:
                r = requests.post(
                    url,
                    headers={"x-goog-api-key": GEMINI_API_KEY, "Content-Type": "application/json"},
                    json=body,
                    timeout=55
                )
            except Exception as net_err:
                last_err = f"{model} timeout/net: {net_err}"
                record_model_fail(model, str(net_err)[:100])
                break

            if r.status_code == 200:
                data = r.json()
                cands = data.get("candidates") or []
                if not cands:
                    last_err = f"{model}: empty candidates"
                    record_model_fail(model, "empty candidates")
                    break
                txt = cands[0].get("content", {}).get("parts", [{}])[0].get("text", "")
                try:
                    return clean_no_emdash(parse_json_loose(txt)), model
                except Exception as pe:
                    last_err = f"{model} JSON parse error: {pe}"
                    record_model_fail(model, f"JSON parse error: {str(pe)[:80]}")
                    break

            elif r.status_code == 429:
                err_body = (r.text or "").lower()
                if "perday" in err_body or "daily" in err_body or attempt == 1:
                    retire_model(model, f"  [QUOTA 429] {model} hit limit -> switching to next model.")
                    last_err = f"{model} 429 exhausted"
                    break
                wait_s = 14 + random.uniform(1, 2.5)
                print(f"  [RPM 429] {model} pausing {wait_s:.1f}s once...")
                time.sleep(wait_s)
                last_err = f"{model} 429 rpm"

            elif r.status_code in (400, 403, 404):
                retire_model(model, f"  [SKIP MODEL] {model} HTTP {r.status_code}: {r.text[:140]}")
                last_err = f"{model} HTTP {r.status_code}"
                break

            else:
                last_err = f"{model} HTTP {r.status_code}: {r.text[:100]}"
                record_model_fail(model, f"HTTP {r.status_code}")
                break

    if all_models_exhausted():
        raise RuntimeError("ALL_MODELS_EXHAUSTED_429")
    raise RuntimeError(f"Batch call failed: {last_err}")

def ngram_overlap(text_a, text_b, n=4):
    a_toks = re.findall(r'[a-z0-9]+', (text_a or '').lower())
    b_toks = re.findall(r'[a-z0-9]+', (text_b or '').lower())
    if len(a_toks) < n or len(b_toks) < n:
        return 0.0
    set_a = {tuple(a_toks[i:i+n]) for i in range(len(a_toks) - n + 1)}
    set_b = {tuple(b_toks[i:i+n]) for i in range(len(b_toks) - n + 1)}
    return len(set_a & set_b) / max(1, len(set_a))

def format_snippets(snippets):
    if not snippets:
        return "No textbook excerpt retrieved. Ground strictly in 2025-2026 international surgical guidelines (ATLS 11th, NCCN, WSES, EAU, Baveno VII, ATA, AJCC 8th/9th) and DO NOT invent textbook page numbers."
    out = []
    for s in snippets:
        p_str = f"p. {s['page']}" if s.get('page') else "page unverified"
        b_str = f" | Boxes/Tables: {s['boxes']}" if s.get('boxes') else ""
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
                continue  # Never allow unretrieved textbook citations
            s = snip_map[k]
            verified_p = str(s.get("page") or "").strip()
            nums = re.findall(r'pp?\.?\s*(\d{1,4})', val, re.I)
            # If LLM invented or altered ANY page number, overwrite with exact SQLite metadata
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

def align_by_key(records, expected_keys):
    key_set = set(expected_keys)
    out = {}
    unmatched = []
    for rec in (records or []):
        if not isinstance(rec, dict):
            continue
        qk = str(rec.get("queue_key", "")).strip()
        if qk in key_set and qk not in out:
            out[qk] = rec
        else:
            unmatched.append(rec)
    missing = [k for k in expected_keys if k not in out]
    if len(unmatched) == len(missing):
        for k, rec in zip(missing, unmatched):
            out[k] = rec
    return out

def make_unique_qid(queue_key):
    return f"CLV-{queue_key.replace('MCQ_', '').replace('_', '-')}"

def process_mcq_batch(batch_items, pearls_catalog):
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
3. Use plain text ONLY (no markdown asterisks) in stem, options, pivot_clue, verdict_1line, and distractor_flips.
4. Put ONLY the 3 WRONG option keys in distractor_flips (never include correct_key in distractor_flips).
5. Use crisp Markdown tables/bullets and inline tags ([PYQ], [HIGH-REPEAT], [TRAP]) in visual_aid_md and also_tested. Include COMPLETE exam criteria in visual_aid_md.
6. In big3_refs, ONLY cite books and page numbers explicitly shown in that item's VERIFIED EXCERPTS (or "Guidelines"). Never invent page numbers.
7. Never use em dashes.

Return ONLY a valid JSON array of {len(batch_items)} objects with these exact keys:
[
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
]"""

    drafts_raw, author_model = call_gemini_json(author_prompt, temp=0.3)
    if isinstance(drafts_raw, dict):
        drafts_raw = drafts_raw.get("items") or drafts_raw.get("questions") or [drafts_raw]

    expected_keys = [it["queue_key"] for it in batch_items]
    draft_map = align_by_key(drafts_raw, expected_keys)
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

        raw_ref = f"{it.get('concept_clue','')} {it.get('answer_clue','')} " + " ".join(s['excerpt'] for s in it.get('big3_snippets', []))

        fail_reason = None
        if len(stem.split()) < 30:
            fail_reason = "Stem too short (<30 words)"
        elif re.search(r'all of the following.*except', stem, re.I):
            fail_reason = "Generic EXCEPT stem rejected"
        elif not isinstance(opts, list) or len(opts) != 4 or {o.get("key") for o in opts} != {"A", "B", "C", "D"}:
            fail_reason = "Invalid options structure"
        elif ck not in {"A", "B", "C", "D"}:
            fail_reason = "Invalid correct_key"
        elif ngram_overlap(stem, raw_ref, n=4) >= 0.15:
            fail_reason = "4-gram overlap >= 15%"
        else:
            wrong_keys = [k for k in ["A", "B", "C", "D"] if k != ck]
            if not all(k in flips and len(flips[k]) > 10 for k in wrong_keys):
                fail_reason = "Missing distractor flips for 1+ wrong options"

        if fail_reason:
            db_stmts.append((
                "INSERT OR REPLACE INTO factory_log (queue_key, item_type, status, generated_id, model_used, reason, payload_json) VALUES (?,?,?,?,?,?,?)",
                [qk, "MCQ", "QUARANTINED", qid, author_model, f"Gate1: {fail_reason}", json.dumps(d)[:8000]]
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

        # Build GATE 2 (Independent Blind-Solver - sees ZERO answer key or explanation)
        judge_blocks = []
        # Build GATE 3 (Explanation, Distractor & Table Fact-Auditor - checks every cutoff/table row)
        fact_blocks = []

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

Return ONLY a JSON array of objects:
[
  {{
    "queue_key": "exact queue_key",
    "blind_answer": "A | B | C | D",
    "confidence": "HIGH | MEDIUM | LOW",
    "has_flaw": false,
    "grounded_ok": true,
    "flaw_note": "Brief reason if flawed or ungrounded, else empty string"
  }}
]"""

        fact_prompt = f"""You are a meticulous surgical textbook fact-checker auditing the explanations, distractor flips, comparison tables, and Also-Tested bullets for {len(gate1_passed)} NEET SS MCQs.

{chr(10).join(fact_blocks)}

For EACH audit, check strictly:
1. Are all numeric cutoffs, doses, staging grades, and classifications in VERDICT, DISTRACTOR FLIPS, VISUAL AID / TABLE, and ALSO TESTED clinically accurate per 2025-2026 surgical standards (ATLS 11th, TG18, WSES, NCCN, AJCC 8th/9th, Bailey 28th, Sabiston 22nd, Schwartz 11th)?
2. Does any claim contradict the REFERENCE EXCERPTS?

Return ONLY a JSON array of objects:
[
  {{
    "queue_key": "exact queue_key",
    "explanation_accurate": true,
    "error_note": "Exact factual error if explanation_accurate is false, else empty string"
  }}
]"""

        # RUN GATE 2 (3.6-flash) AND GATE 3 (3.5-flash-lite) IN PARALLEL!
        with ThreadPoolExecutor(max_workers=2) as pool:
            f_judge = pool.submit(call_gemini_json, judge_prompt, 0.1, [author_model], False)
            f_fact = pool.submit(call_gemini_json, fact_prompt, 0.1, [author_model], True)
            verdicts_raw, judge_model = f_judge.result()
            facts_raw, fact_model = f_fact.result()

        if isinstance(verdicts_raw, dict):
            verdicts_raw = verdicts_raw.get("results") or verdicts_raw.get("verdicts") or [verdicts_raw]
        if isinstance(facts_raw, dict):
            facts_raw = facts_raw.get("results") or facts_raw.get("audits") or [facts_raw]

        v_map = align_by_key(verdicts_raw, passed_keys)
        f_map = align_by_key(facts_raw, passed_keys)

        q_cols = [
            "id","exam_family","specialty_group","system_slug","subtopic","pool_type","gt_id","gt_section",
            "yield_tier","source_origin","pyq_tag","difficulty","stem","options_json","correct_key",
            "pivot_clue","verdict_1line","distractor_flips_json","visual_aid_md","also_tested_json",
            "big3_refs_json","textbook_nuance","linked_pearl_id"
        ]

        for it, d, qid in gate1_passed:
            qk = it["queue_key"]
            v = v_map.get(qk) or {}
            fc = f_map.get(qk) or {}
            ck = str(d["correct_key"]).upper().strip()
            b_ans = str(v.get("blind_answer", "")).upper().strip()
            conf = str(v.get("confidence", "")).upper().strip()
            has_flaw = bool(v.get("has_flaw", True))
            grounded_ok = bool(v.get("grounded_ok", False))
            flaw_note = str(v.get("flaw_note", "")).strip()
            exp_ok = bool(fc.get("explanation_accurate", False))
            exp_err = str(fc.get("error_note", "")).strip()
            models_str = f"{author_model}+{judge_model}+{fact_model}"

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
                    [qk, "MCQ", "PUBLISHED", qid, models_str, "VERIFIED_3GATE_PASS", None]
                ))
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

Return ONLY a valid JSON array of {len(batch_items)} objects:
[
  {{
    "queue_key": "exact queue_key",
    "title": "Concise title (max 85 chars)",
    "pearl_type": "COMPARISON_TABLE | FLOWCHART | PEARL",
    "summary_md": "Full formatted markdown note (200-380 words)",
    "big3_citations": {{"Bailey_28th": "...", "Guidelines": "..."}}
  }}
]"""

    drafts_raw, author_model = call_gemini_json(prompt, temp=0.25)
    if isinstance(drafts_raw, dict):
        drafts_raw = drafts_raw.get("notes") or drafts_raw.get("pearls") or [drafts_raw]

    expected_keys = [it["queue_key"] for it in batch_items]
    draft_map = align_by_key(drafts_raw, expected_keys)
    item_map = {it["queue_key"]: it for it in batch_items}

    # FACT-CHECK JUDGE FOR NOTES & TABLES (Prevents wrong cutoffs in Pearls!)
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
                [qk, "PEARL", "QUARANTINED", pid, author_model, "Note too short or missing title", json.dumps(d)[:8000]]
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

Return ONLY a JSON array:
[
  {{
    "queue_key": "exact queue_key",
    "note_accurate": true,
    "error_note": "Brief reason if inaccurate, else empty string"
  }}
]"""
        audits_raw, judge_model = call_gemini_json(audit_prompt, temp=0.1, avoid_models=[author_model])
        if isinstance(audits_raw, dict):
            audits_raw = audits_raw.get("results") or audits_raw.get("audits") or [audits_raw]
        a_map = align_by_key(audits_raw, [it["queue_key"] for it, _, _ in valid_notes])

        for it, d, pid in valid_notes:
            qk = it["queue_key"]
            au = a_map.get(qk) or {}
            models_str = f"{author_model}+{judge_model}"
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
                err = str(au.get("error_note", "Failed note fact audit"))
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
    done_keys, pearls_catalog = load_turso_state()
    print(f"[CLAVIS FACTORY v2.2 - 3-GATE PARALLEL ENGINE] Done: {len(done_keys)} | Live Pearls for Auto-Link: {len(pearls_catalog)}")

    with gzip.open("factory/queue_mcqs.json.gz", "rt", encoding="utf-8") as f:
        mcq_q = json.load(f)
    with gzip.open("factory/queue_pearls.json.gz", "rt", encoding="utf-8") as f:
        pearl_q = json.load(f)

    pending_pearls = [x for x in pearl_q if x["queue_key"] not in done_keys][:PEARLS_PER_RUN]
    pending_mcqs = [x for x in mcq_q if x["queue_key"] not in done_keys][:MCQS_PER_RUN]
    print(f"[QUEUE] Processing {len(pending_pearls)} Verified Notes FIRST, then {len(pending_mcqs)} MCQs (batches of {MCQ_BATCH_SIZE}).")

    tot_pub_p, tot_pub_m, tot_quar_m = 0, 0, 0

    for i in range(0, len(pending_pearls), PEARL_BATCH_SIZE):
        if time_budget_exceeded():
            break
        chunk = pending_pearls[i:i + PEARL_BATCH_SIZE]
        print(f"\n[NOTE BATCH {i//PEARL_BATCH_SIZE + 1}] Processing & Fact-Auditing {len(chunk)} notes...")
        try:
            tot_pub_p += process_pearl_batch(chunk, pearls_catalog)
        except Exception as e:
            print(f"  [NOTE STOP] {str(e)[:180]}")
            if "ALL_MODELS_EXHAUSTED_429" in str(e) or "TIME_BUDGET_REACHED" in str(e):
                break

    if not all_models_exhausted() and not time_budget_exceeded():
        for i in range(0, len(pending_mcqs), MCQ_BATCH_SIZE):
            if time_budget_exceeded():
                print("[TIME GUARD] Reached 11m soft cap. Exiting cleanly.")
                break
            chunk = pending_mcqs[i:i + MCQ_BATCH_SIZE]
            print(f"\n[MCQ BATCH {i//MCQ_BATCH_SIZE + 1}] Authoring + Parallel Blind-Judge & Fact-Audit ({len(chunk)} items)...")
            try:
                p_c, q_c = process_mcq_batch(chunk, pearls_catalog)
                tot_pub_m += p_c
                tot_quar_m += q_c
            except Exception as e:
                print(f"  [BATCH STOP] {str(e)[:180]}")
                if "ALL_MODELS_EXHAUSTED_429" in str(e) or "TIME_BUDGET_REACHED" in str(e):
                    break

    elapsed_min = (time.time() - START_TIME) / 60.0
    print(f"\n[RUN COMPLETE in {elapsed_min:.1f}m] Published Notes: {tot_pub_p} | Published MCQs: {tot_pub_m} | Quarantined: {tot_quar_m}")

if __name__ == "__main__":
    main()
