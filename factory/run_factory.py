import os, re, sys, json, gzip, time, random, requests

sys.stdout.reconfigure(line_buffering=True)

START_TIME = time.time()
MAX_RUN_SECONDS = int(os.environ.get("MAX_RUN_SECONDS", "660"))  # Graceful stop at 11m inside 15m job

GEMINI_API_KEY = os.environ["GEMINI_API_KEY"].strip()
TURSO_DB_URL = os.environ["TURSO_DATABASE_URL"].strip()
TURSO_AUTH_TOKEN = os.environ["TURSO_AUTH_TOKEN"].strip()
HTTP_URL = TURSO_DB_URL.replace("libsql://", "https://").rstrip("/") + "/v2/pipeline"
TURSO_HEADERS = {"Authorization": f"Bearer {TURSO_AUTH_TOKEN}", "Content-Type": "application/json"}

MCQS_PER_RUN = int(os.environ.get("MCQS_PER_RUN", "30"))
PEARLS_PER_RUN = int(os.environ.get("PEARLS_PER_RUN", "3"))
MCQ_BATCH_SIZE = 3
PEARL_BATCH_SIZE = 3

# Confirmed fast free-tier models first; slow/fallback last
MODEL_POOL = [
    ("gemini-3.8-flash", 12.5),
    ("gemini-3.6-flash", 12.5),
    ("gemini-3.5-flash-lite", 4.5),
    ("gemini-4-hydrogen", 13.0),
]

EXHAUSTED_MODELS = set()
MODEL_FAILS = {}
LAST_CALL_TS = {}

def time_budget_exceeded():
    return (time.time() - START_TIME) >= MAX_RUN_SECONDS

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

def get_done_keys():
    res = turso_exec([("SELECT queue_key FROM factory_log", [])])
    rows = res[0]["response"]["result"].get("rows", [])
    return {row[0]["value"] for row in rows}

def parse_json_loose(text):
    t = (text or "").strip()
    t = re.sub(r"^```(?:json)?\s*", "", t)
    t = re.sub(r"\s*```$", "", t)
    return json.loads(t)

def record_model_fail(model, reason):
    MODEL_FAILS[model] = MODEL_FAILS.get(model, 0) + 1
    print(f"  [MODEL WARN] {model} ({MODEL_FAILS[model]}/2): {reason}")
    if MODEL_FAILS[model] >= 2:
        print(f"  [RETIRED] {model} retired for remainder of this run.")
        EXHAUSTED_MODELS.add(model)

def get_ordered_models(avoid_model=None):
    avail = [(m, gap) for m, gap in MODEL_POOL if m not in EXHAUSTED_MODELS]
    if avoid_model and len(avail) > 1:
        avail = [x for x in avail if x[0] != avoid_model] + [x for x in avail if x[0] == avoid_model]
    return avail

def call_gemini_json(prompt, temp=0.25, avoid_model=None):
    candidates = get_ordered_models(avoid_model=avoid_model)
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
            elapsed = time.time() - LAST_CALL_TS.get(model, 0)
            if elapsed < min_gap:
                time.sleep(min_gap - elapsed)

            LAST_CALL_TS[model] = time.time()
            try:
                r = requests.post(
                    url,
                    headers={"x-goog-api-key": GEMINI_API_KEY, "Content-Type": "application/json"},
                    json=body,
                    timeout=65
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
                    return parse_json_loose(txt), model
                except Exception as pe:
                    last_err = f"{model} JSON parse error: {pe}"
                    record_model_fail(model, f"JSON parse error: {str(pe)[:80]}")
                    break

            elif r.status_code == 429:
                err_body = (r.text or "").lower()
                if "perday" in err_body or "daily" in err_body or attempt == 1:
                    print(f"  [QUOTA 429] {model} hit limit -> switching to next model.")
                    EXHAUSTED_MODELS.add(model)
                    last_err = f"{model} 429 exhausted"
                    break
                wait_s = 15 + random.uniform(1, 3)
                print(f"  [RPM 429] {model} pausing {wait_s:.1f}s once...")
                time.sleep(wait_s)
                last_err = f"{model} 429 rpm"

            elif r.status_code in (400, 403, 404):
                print(f"  [SKIP MODEL] {model} HTTP {r.status_code}: {r.text[:140]}")
                EXHAUSTED_MODELS.add(model)
                last_err = f"{model} HTTP {r.status_code}"
                break

            else:
                last_err = f"{model} HTTP {r.status_code}: {r.text[:100]}"
                record_model_fail(model, f"HTTP {r.status_code}")
                break

    if len(EXHAUSTED_MODELS) >= len(MODEL_POOL):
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
    allowed_pages = {}
    for s in snippets:
        if s.get("page"):
            allowed_pages.setdefault(s["book"], set()).add(str(s["page"]))
    clean = {}
    for k, v in (refs_dict or {}).items():
        val = str(v)
        if k in ("Bailey_28th", "Sabiston_22nd", "Schwartz_11th"):
            if k not in {s["book"] for s in snippets}:
                continue
            nums = re.findall(r'p\.?\s*(\d{1,4})', val)
            if nums and not any(n in allowed_pages.get(k, set()) for n in nums):
                val = re.sub(r'\|\s*p\.?\s*\d{1,4}(?:-\d{1,4})?', '', val).strip()
        clean[k] = val
    if not clean:
        clean["Guidelines"] = "Verified Surgical Consensus / Standard Guidelines"
    return clean

def make_unique_qid(queue_key):
    # Zero truncation: guaranteed unique for all systems and indices
    return f"CLV-{queue_key.replace('MCQ_', '').replace('_', '-')}"

def process_mcq_batch(batch_items):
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
4. Use crisp Markdown tables/bullets and inline tags ([PYQ], [HIGH-REPEAT], [TRAP]) in visual_aid_md and also_tested. Include COMPLETE exam criteria in visual_aid_md.
5. In big3_refs, ONLY cite books and page numbers explicitly shown in that item's VERIFIED EXCERPTS (or "Guidelines"). Never invent page numbers.
6. Never use em dashes.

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

    item_map = {it["queue_key"]: it for it in batch_items}
    gate1_passed = []
    db_stmts = []
    pub_cnt, quar_cnt = 0, 0

    for d in (drafts_raw or []):
        qk = str(d.get("queue_key", "")).strip()
        if qk not in item_map:
            continue
        it = item_map[qk]
        qid = make_unique_qid(qk)

        stem = str(d.get("stem", "")).strip()
        opts = d.get("options", [])
        ck = str(d.get("correct_key", "")).upper().strip()
        flips = d.get("distractor_flips", {})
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
            if not isinstance(flips, dict) or not all(k in flips and len(str(flips[k]).strip()) > 10 for k in wrong_keys):
                fail_reason = "Missing distractor flips"

        if fail_reason:
            db_stmts.append((
                "INSERT OR REPLACE INTO factory_log (queue_key, item_type, status, generated_id, model_used, reason, payload_json) VALUES (?,?,?,?,?,?,?)",
                [qk, "MCQ", "QUARANTINED", qid, author_model, f"Gate1: {fail_reason}", json.dumps(d)[:8000]]
            ))
            quar_cnt += 1
            print(f"  [QUARANTINED G1] {qk}: {fail_reason}")
        else:
            gate1_passed.append((it, d, qid))

    # Save Gate 1 quarantines immediately even if Judge hits quota
    if db_stmts:
        turso_exec(db_stmts)
        db_stmts = []

    if gate1_passed:
        judge_blocks = []
        for idx, (it, d, _) in enumerate(gate1_passed, 1):
            opts_str = "\n".join(f"{o['key']}. {o['text']}" for o in d["options"])
            judge_blocks.append(
                f"--- CASE {idx} (queue_key: {it['queue_key']}) ---\n"
                f"STEM: {d['stem']}\nOPTIONS:\n{opts_str}\n"
                f"EXCERPTS:\n{format_snippets(it.get('big3_snippets', []))}"
            )

        judge_prompt = f"""You are an independent, skeptical senior surgical board examiner auditing {len(gate1_passed)} newly written NEET SS MCQs.
Solve EACH question completely BLIND from first principles using the reference excerpts and 2025-2026 surgical standards.

{chr(10).join(judge_blocks)}

For EACH case, return ONLY a JSON array of objects:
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

        verdicts_raw, judge_model = call_gemini_json(judge_prompt, temp=0.1, avoid_model=author_model)
        if isinstance(verdicts_raw, dict):
            verdicts_raw = verdicts_raw.get("results") or verdicts_raw.get("verdicts") or [verdicts_raw]
        v_map = {str(v.get("queue_key", "")).strip(): v for v in (verdicts_raw or [])}

        q_cols = [
            "id","exam_family","specialty_group","system_slug","subtopic","pool_type","gt_id","gt_section",
            "yield_tier","source_origin","pyq_tag","difficulty","stem","options_json","correct_key",
            "pivot_clue","verdict_1line","distractor_flips_json","visual_aid_md","also_tested_json",
            "big3_refs_json","textbook_nuance","linked_pearl_id"
        ]

        for it, d, qid in gate1_passed:
            qk = it["queue_key"]
            v = v_map.get(qk) or {}
            ck = str(d["correct_key"]).upper().strip()
            b_ans = str(v.get("blind_answer", "")).upper().strip()
            conf = str(v.get("confidence", "")).upper().strip()
            has_flaw = bool(v.get("has_flaw", True))
            grounded_ok = bool(v.get("grounded_ok", False))
            flaw_note = str(v.get("flaw_note", "")).strip()
            models_str = f"{author_model}+{judge_model}"

            if b_ans == ck and conf == "HIGH" and not has_flaw and grounded_ok:
                clean_refs = sanitize_big3_refs(d.get("big3_refs", {}), it.get("big3_snippets", []))
                q_vals = [
                    qid, "NEET_SS", "SURGICAL", it["system_slug"],
                    str(d.get("subtopic", "Surgical Core"))[:80], "QBANK_CORE", None, None,
                    it.get("yield_tier", "T2_CONSENSUS"), it.get("source_origin", "BIG_3_TEXTBOOK"),
                    "NEET SS PYQ Core" if it.get("is_pyq") else None,
                    str(d.get("difficulty", "MODERATE")).upper(),
                    d["stem"], json.dumps(d["options"]), ck,
                    d["pivot_clue"], d["verdict_1line"],
                    json.dumps(d["distractor_flips"]), d.get("visual_aid_md"),
                    json.dumps(d.get("also_tested", [])), json.dumps(clean_refs),
                    d.get("textbook_nuance"), None
                ]
                db_stmts.append((f"INSERT OR REPLACE INTO questions ({','.join(q_cols)}) VALUES ({','.join(['?']*len(q_cols))})", q_vals))
                db_stmts.append((
                    "INSERT OR REPLACE INTO factory_log (queue_key, item_type, status, generated_id, model_used, reason, payload_json) VALUES (?,?,?,?,?,?,?)",
                    [qk, "MCQ", "PUBLISHED", qid, models_str, "VERIFIED_BLIND_PASS", None]
                ))
                pub_cnt += 1
                print(f"  [PUBLISHED] {qid} ({it['system_slug']}) via {models_str}")
            else:
                reason = f"BlindJudge({judge_model}): author={ck}, blind={b_ans}, conf={conf}, flaw={has_flaw}, grounded={grounded_ok} | {flaw_note}"
                db_stmts.append((
                    "INSERT OR REPLACE INTO factory_log (queue_key, item_type, status, generated_id, model_used, reason, payload_json) VALUES (?,?,?,?,?,?,?)",
                    [qk, "MCQ", "QUARANTINED", qid, models_str, reason[:400], json.dumps(d)[:8000]]
                ))
                quar_cnt += 1
                print(f"  [QUARANTINED G2] {qk}: {reason[:120]}")

        if db_stmts:
            turso_exec(db_stmts)
    return pub_cnt, quar_cnt

def process_pearl_batch(batch_items):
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

    drafts_raw, m_used = call_gemini_json(prompt, temp=0.25)
    if isinstance(drafts_raw, dict):
        drafts_raw = drafts_raw.get("notes") or drafts_raw.get("pearls") or [drafts_raw]

    item_map = {it["queue_key"]: it for it in batch_items}
    db_stmts = []
    pub_p = 0

    for d in (drafts_raw or []):
        qk = str(d.get("queue_key", "")).strip()
        if qk not in item_map:
            continue
        it = item_map[qk]
        pid = f"pearl_auto_{qk.lower()}"
        summary = str(d.get("summary_md", "")).strip()
        title = str(d.get("title", "")).strip()
        if len(summary.split()) < 60 or not title:
            db_stmts.append((
                "INSERT OR REPLACE INTO factory_log (queue_key, item_type, status, generated_id, model_used, reason, payload_json) VALUES (?,?,?,?,?,?,?)",
                [qk, "PEARL", "QUARANTINED", pid, m_used, "Note too short or missing title", json.dumps(d)[:8000]]
            ))
            continue
        clean_refs = sanitize_big3_refs(d.get("big3_citations", {}), it.get("big3_snippets", []))
        db_stmts.append((
            """INSERT OR REPLACE INTO pearls_notes
               (id, exam_family, specialty_group, system_slug, title, pearl_type, summary_md, svg_asset_path, big3_citations_json)
               VALUES (?,?,?,?,?,?,?,?,?)""",
            [pid, "NEET_SS", "SURGICAL", it["system_slug"], title[:95],
             d.get("pearl_type", "COMPARISON_TABLE"), summary, None, json.dumps(clean_refs)]
        ))
        db_stmts.append((
            "INSERT OR REPLACE INTO factory_log (queue_key, item_type, status, generated_id, model_used, reason, payload_json) VALUES (?,?,?,?,?,?,?)",
            [qk, "PEARL", "PUBLISHED", pid, m_used, "VERIFIED_NOTE", None]
        ))
        pub_p += 1
        print(f"  [PUBLISHED NOTE] {pid}: {title[:65]} via {m_used}")

    if db_stmts:
        turso_exec(db_stmts)
    return pub_p

def main():
    ensure_factory_table()
    done_keys = get_done_keys()
    print(f"[CLAVIS FACTORY v2.1] Already processed: {len(done_keys)} items.")

    with gzip.open("factory/queue_mcqs.json.gz", "rt", encoding="utf-8") as f:
        mcq_q = json.load(f)
    with gzip.open("factory/queue_pearls.json.gz", "rt", encoding="utf-8") as f:
        pearl_q = json.load(f)

    pending_pearls = [x for x in pearl_q if x["queue_key"] not in done_keys][:PEARLS_PER_RUN]
    pending_mcqs = [x for x in mcq_q if x["queue_key"] not in done_keys][:MCQS_PER_RUN]
    print(f"[QUEUE] Processing {len(pending_pearls)} Notes FIRST, then {len(pending_mcqs)} MCQs (batches of {MCQ_BATCH_SIZE}).")

    tot_pub_p, tot_pub_m, tot_quar_m = 0, 0, 0

    # 1. Process Notes first so Notes grow every single run
    for i in range(0, len(pending_pearls), PEARL_BATCH_SIZE):
        if time_budget_exceeded():
            print("[TIME GUARD] Reached 11m soft cap. Stopping cleanly.")
            break
        chunk = pending_pearls[i:i + PEARL_BATCH_SIZE]
        print(f"\n[NOTE BATCH {i//PEARL_BATCH_SIZE + 1}] Processing {len(chunk)} notes...")
        try:
            tot_pub_p += process_pearl_batch(chunk)
        except Exception as e:
            print(f"  [NOTE STOP] {str(e)[:180]}")
            if "ALL_MODELS_EXHAUSTED_429" in str(e) or "TIME_BUDGET_REACHED" in str(e):
                break

    # 2. Process MCQs in crisp batches of 3
    if len(EXHAUSTED_MODELS) < len(MODEL_POOL) and not time_budget_exceeded():
        for i in range(0, len(pending_mcqs), MCQ_BATCH_SIZE):
            if time_budget_exceeded():
                print("[TIME GUARD] Reached 11m soft cap. Exiting cleanly so next run resumes.")
                break
            chunk = pending_mcqs[i:i + MCQ_BATCH_SIZE]
            print(f"\n[MCQ BATCH {i//MCQ_BATCH_SIZE + 1}] Processing {len(chunk)} items...")
            try:
                p_c, q_c = process_mcq_batch(chunk)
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
