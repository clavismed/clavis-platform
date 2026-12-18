import os, re, sys, json, gzip, time, threading, requests
from concurrent.futures import ThreadPoolExecutor

# Safe in both GitHub Actions (TextIOWrapper) and Colab/Jupyter (OutStream)
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(line_buffering=True)

START_TIME = time.time()
MAX_RUN_SECONDS = int(os.environ.get("MAX_RUN_SECONDS", "660"))

GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY", "").strip()
GROQ_API_KEY = os.environ.get("GROQ_API_KEY", "").strip()
OPENROUTER_API_KEY = os.environ.get("OPENROUTER_API_KEY", "").strip()

TURSO_DB_URL = os.environ["TURSO_DATABASE_URL"].strip()
TURSO_AUTH_TOKEN = os.environ["TURSO_AUTH_TOKEN"].strip()
HTTP_URL = TURSO_DB_URL.replace("libsql://", "https://").rstrip("/") + "/v2/pipeline"
TURSO_HEADERS = {"Authorization": f"Bearer {TURSO_AUTH_TOKEN}", "Content-Type": "application/json"}

MCQS_PER_RUN = int(os.environ.get("MCQS_PER_RUN", "30"))
NOTES_PER_RUN = int(os.environ.get("NOTES_PER_RUN", "2"))
IMAGE_BACKFILL_PER_RUN = int(os.environ.get("IMAGE_BACKFILL_PER_RUN", "5"))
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
        {"key": "groq:gpt-oss-20b",  "provider": "groq", "model": "openai/gpt-oss-20b", "family": "openai_oss", "gap": 3.0, "timeout": 40, "rank": 3},
    ])
if OPENROUTER_API_KEY:
    PROVIDER_POOL.extend([
        {"key": "or:glm-5.3",        "provider": "openrouter", "model": "z-ai/glm-5.3:free", "family": "glm", "gap": 4.0, "timeout": 65, "rank": 2},
        {"key": "or:nemotron-super", "provider": "openrouter", "model": "nvidia/nemotron-3.5-super-vl:free", "family": "nvidia", "gap": 4.0, "timeout": 65, "rank": 3},
        {"key": "or:nemotron-ultra", "provider": "openrouter", "model": "nvidia/nemotron-3-ultra-550b-a55b:free", "family": "nvidia", "gap": 4.0, "timeout": 65, "rank": 4},
        {"key": "or:gemma-4-31b",    "provider": "openrouter", "model": "google/gemma-4-31b-it:free", "family": "gemma", "gap": 4.0, "timeout": 65, "rank": 5},
    ])

if not PROVIDER_POOL:
    raise RuntimeError("No AI API keys configured.")

# Book-Sequenced Comprehensive Surgery Syllabus (Ch 1.1 to Ch 12.1 - ready for book export)
COMP_NOTES_QUEUE = [
    ("NOTE_COMP_001", "01_trauma_atls", "1.1 Thoracic Trauma: Hemothorax, Tension Pneumothorax, Flail Chest, Tamponade & BTAI"),
    ("NOTE_COMP_002", "01_trauma_atls", "1.2 Abdominal & Pelvic Trauma: Solid Organ NOM, Retroperitoneal Zones, Pelvic Fracture & ACS"),
    ("NOTE_COMP_003", "02_general_principles_burns", "2.1 Shock, Massive Transfusion, Refeeding Syndrome & Surgical Nutrition"),
    ("NOTE_COMP_004", "02_general_principles_burns", "2.2 Burns Resuscitation, Inhalation Injury, Escharotomy, Wound Healing & Sutures"),
    ("NOTE_COMP_005", "03_breast_surgery", "3.1 Breast Cancer Staging, BI-RADS, Molecular Subtypes, Landmark Trials & Phyllodes"),
    ("NOTE_COMP_006", "04_endocrine_surgery", "4.1 Thyroid Carcinoma (Bethesda, ATA Guidelines, PTC/FTC/MTC/ATC) & Parathyroid Disease"),
    ("NOTE_COMP_007", "04_endocrine_surgery", "4.2 Adrenal Incidentaloma, Pheochromocytoma, Cushing, Conn & MEN 1/2A/2B Syndromes"),
    ("NOTE_COMP_008", "05_head_neck_salivary", "5.1 Oral Cavity Cancer (AJCC 8th TNM, DOI, ENE), Neck Dissections & Premalignant Lesions"),
    ("NOTE_COMP_009", "05_head_neck_salivary", "5.2 Salivary Gland Neoplasms, Parotidectomy Facial Nerve Landmarks & Frey Syndrome"),
    ("NOTE_COMP_010", "06_upper_gi_bariatric", "6.1 Esophageal Motility (Achalasia Chicago v4.0), GERD, Barrett & Esophageal Carcinoma"),
    ("NOTE_COMP_011", "06_upper_gi_bariatric", "6.2 Gastric Ulcer, Gastric Carcinoma, GIST, Post-Gastrectomy Syndromes & Bariatric Surgery"),
    ("NOTE_COMP_012", "07_hpb_spleen", "7.1 Liver Anatomy (Couinaud/Brisbane), Hydatid Cyst, Liver Abscess, HCC (BCLC) & Portal HTN"),
    ("NOTE_COMP_013", "07_hpb_spleen", "7.2 Gallstones, TG18 Cholecystitis, Mirizzi I-Vb, Strasberg BDI, Todani Cysts & Klatskin"),
    ("NOTE_COMP_014", "07_hpb_spleen", "7.3 Acute & Chronic Pancreatitis (Atlanta, CTSI, BISAP), Pancreatic Cancer & IPMN"),
    ("NOTE_COMP_015", "08_lower_gi_hernia", "8.1 Groin & Ventral Hernias (Fruchaud, Triangle of Doom/Pain, TEP vs TAPP, Component Separation)"),
    ("NOTE_COMP_016", "08_lower_gi_hernia", "8.2 Colorectal Carcinoma (TME, TNT, Lynch/FAP), IBD (Crohn vs UC) & Hinchey Diverticulitis"),
    ("NOTE_COMP_017", "09_urology", "9.1 Renal Cell Carcinoma (Bosniak, IVC Thrombus), Bladder Carcinoma & Urinary Diversion"),
    ("NOTE_COMP_018", "09_urology", "9.2 Testicular Germ Cell Tumors, Prostate Carcinoma, Urolithiasis & Urethral Trauma"),
    ("NOTE_COMP_019", "10_neuro_ctvs_vascular", "10.1 Traumatic Brain Injury (EDH/SDH/BTF Guidelines), Brain Tumors & Le Fort Fractures"),
    ("NOTE_COMP_020", "10_neuro_ctvs_vascular", "10.2 Aortic Dissection, AAA, Peripheral Arterial Disease, CEAP Varicose Veins & VTE"),
    ("NOTE_COMP_021", "11_plastic_pediatric_transplant", "11.1 Skin Grafts (STSG/FTSG), Flap Ladder, Cutaneous Melanoma (Breslow) & BCC/SCC"),
    ("NOTE_COMP_022", "11_plastic_pediatric_transplant", "11.2 Pediatric Surgical Emergencies (CHPS, Duodenal Atresia, TEF, CDH, Hirschsprung, NEC)"),
    ("NOTE_COMP_023", "11_plastic_pediatric_transplant", "11.3 Organ Transplantation: Maastricht DCD, Preservation Solutions, Immunosuppressants & Rejection"),
    ("NOTE_COMP_024", "12_surgical_oncology_stats", "12.1 Soft Tissue Sarcoma, Bone Tumors, Clavien-Dindo Complications & Surgical Biostatistics")
]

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
    "presents","year","years","male","female","history","following","next","step","likely"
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
    turso_exec([(
        """CREATE TABLE IF NOT EXISTS factory_log (
            queue_key TEXT PRIMARY KEY, item_type TEXT NOT NULL, status TEXT NOT NULL,
            generated_id TEXT, model_used TEXT, reason TEXT, payload_json TEXT,
            created_at TEXT DEFAULT CURRENT_TIMESTAMP
        )""", []
    )])

def load_turso_state():
    res = turso_exec([
        ("SELECT queue_key FROM factory_log", []),
        ("SELECT id, system_slug, title, COALESCE(content_kind,'PEARL'), summary_md FROM pearls_notes", []),
        ("SELECT system_slug, stem FROM questions", [])
    ])
    done_keys = {row[0]["value"] for row in res[0]["response"]["result"].get("rows", [])}
    pearls_catalog = [
        {"id": row[0]["value"], "system_slug": row[1]["value"], "title": row[2]["value"],
         "content_kind": row[3]["value"], "summary_md": row[4]["value"] or ""}
        for row in res[1]["response"]["result"].get("rows", [])
    ]
    existing_stems = {}
    for row in res[2]["response"]["result"].get("rows", []):
        existing_stems.setdefault(row[0]["value"], []).append(row[1]["value"])
    return done_keys, pearls_catalog, existing_stems

def clean_existing_note_prefixes(pearls_catalog):
    stmts = []
    for p in pearls_catalog:
        cleaned = clean_note_title(p["title"])
        if cleaned != p["title"]:
            stmts.append(("UPDATE pearls_notes SET title = ? WHERE id = ?", [cleaned, p["id"]]))
            p["title"] = cleaned
    if stmts:
        turso_exec(stmts)
        print(f"  [CLEANUP] Stripped 'Comprehensive Study Note:' prefix from {len(stmts)} existing note title(s).")

def fetch_open_clinical_images(query_text, max_imgs=3):
    clean_q = re.sub(r"[^a-zA-Z0-9\s-]", " ", query_text)
    words = [w for w in clean_q.split() if len(w) > 3 and w.lower() not in STOP_WORDS]
    short_q = " ".join(words[:4]) if words else clean_q[:40]
    found, seen_urls = [], set()
    try:
        r = requests.get(
            "https://commons.wikimedia.org/w/api.php",
            params={"action": "query", "generator": "search", "gsrnamespace": "6", "gsrsearch": f"{short_q} filetype:bitmap", "gsrlimit": "8", "prop": "imageinfo", "iiprop": "url|extmetadata|mime", "iiurlwidth": "900", "format": "json"},
            headers={"User-Agent": "ClavisMedEdu/1.4 (https://clavis-platform.pages.dev)"}, timeout=12
        )
        if r.status_code == 200:
            for p in ((r.json().get("query") or {}).get("pages") or {}).values():
                ii = (p.get("imageinfo") or [{}])[0]
                if ii.get("mime", "") not in ("image/jpeg", "image/png"): continue
                img_url = ii.get("thumburl") or ii.get("url") or ""
                if not img_url or img_url in seen_urls or any(b in img_url.lower() for b in ("icon", "logo", "flag", "portrait", "book_cover")): continue
                meta = ii.get("extmetadata") or {}
                lic = (meta.get("LicenseShortName") or {}).get("value", "")
                if not any(ok in lic.lower() for ok in ("cc0", "public domain", "cc by", "cc-by")): continue
                desc = re.sub(r"<[^>]+>", "", (meta.get("ImageDescription") or {}).get("value", "")).strip()
                title = p.get("title", "").replace("File:", "").rsplit(".", 1)[0].replace("_", " ")
                cap = (desc[:85] if len(desc) > 12 else title[:85]).replace("[", "(").replace("]", ")")
                seen_urls.add(img_url)
                found.append({"url": img_url, "caption": f"{cap} ({lic}, Wikimedia Commons)", "license": lic, "attribution": "Wikimedia Commons"})
                if len(found) >= max_imgs: return found
    except Exception:
        pass
    if len(found) < max_imgs:
        try:
            r = requests.get("https://openi.nlm.nih.gov/api/search", params={"m": "1", "n": "6", "query": short_q}, headers={"User-Agent": "ClavisMedEdu/1.4"}, timeout=12)
            if r.status_code == 200:
                for it in (r.json().get("list") or []):
                    rel = it.get("imgLarge") or it.get("imgThumbLarge") or ""
                    if not rel: continue
                    img_url = f"https://openi.nlm.nih.gov{rel}" if rel.startswith("/") else rel
                    if img_url in seen_urls: continue
                    cap = re.sub(r"\s+", " ", (it.get("imgCaption") or it.get("title") or short_q).strip())[:90].replace("[", "(").replace("]", ")")
                    seen_urls.add(img_url)
                    found.append({"url": img_url, "caption": f"{cap} (NIH Open-i / PMC Open Access)", "license": "CC BY / PMC Open Access", "attribution": "NIH NLM Open-i"})
                    if len(found) >= max_imgs: break
        except Exception:
            pass
    return found

def append_images_md(summary_md, imgs):
    if not imgs or "![" in (summary_md or ""): return summary_md
    gallery = "\n\n### Clinical & Anatomical Visuals (Tap to Zoom)\n" + "\n".join(f"![{im['caption']}]({im['url']})" for im in imgs)
    return (summary_md or "").strip() + gallery

def backfill_existing_pearl_images(pearls_catalog):
    targets = [p for p in pearls_catalog if "![" not in (p.get("summary_md") or "")][:IMAGE_BACKFILL_PER_RUN]
    if not targets: return 0
    stmts, enriched = [], 0
    for p in targets:
        imgs = fetch_open_clinical_images(p["title"], max_imgs=3)
        if imgs:
            new_md = append_images_md(p["summary_md"], imgs)
            stmts.append(("UPDATE pearls_notes SET summary_md = ? WHERE id = ?", [new_md, p["id"]]))
            p["summary_md"] = new_md
            enriched += 1
            print(f"  [IMG BACKFILL] Added {len(imgs)} image(s) to {p['id']}")
    if stmts: turso_exec(stmts)
    return enriched

def extract_json_obj(text):
    t = re.sub(r"\s*```$", "", re.sub(r"^```(?:json)?\s*", "", (text or "").strip()))
    try: return json.loads(t)
    except Exception:
        s, e = t.find("{"), t.rfind("}")
        if s >= 0 and e > s: return json.loads(t[s:e + 1])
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
            print(msg); EXHAUSTED.add(mkey)

def all_exhausted():
    with STATE_LOCK: return len(EXHAUSTED) >= len(PROVIDER_POOL)

def pick_candidates(avoid_families=None, avoid_keys=None, prefer_groq=False):
    af, ak = set(avoid_families or []), set(avoid_keys or [])
    with STATE_LOCK: avail = [m for m in PROVIDER_POOL if m["key"] not in EXHAUSTED]
    avail.sort(key=lambda m: (1 if m["family"] in af else 0, 1 if m["key"] in ak else 0, 0 if (prefer_groq and m["provider"] == "groq") else (0 if (not prefer_groq and m["provider"] == "gemini") else 1), m["rank"]))
    return avail

def call_single_provider(m, prompt, temp):
    prov = m["provider"]
    if prov == "gemini":
        r = requests.post(f"https://generativelanguage.googleapis.com/v1beta/models/{m['model']}:generateContent", headers={"x-goog-api-key": GEMINI_API_KEY, "Content-Type": "application/json"}, json={"contents": [{"parts": [{"text": prompt}]}], "generationConfig": {"temperature": temp, "maxOutputTokens": 16384, "responseMimeType": "application/json"}}, timeout=m["timeout"])
        if r.status_code != 200: return r.status_code, r.text
        cands = r.json().get("candidates") or []
        return (200, cands[0].get("content", {}).get("parts", [{}])[0].get("text", "")) if cands else (500, "empty")
    elif prov == "groq":
        r = requests.post("https://api.groq.com/openai/v1/chat/completions", headers={"Authorization": f"Bearer {GROQ_API_KEY}", "Content-Type": "application/json"}, json={"model": m["model"], "temperature": temp, "max_tokens": 4096, "response_format": {"type": "json_object"}, "messages": [{"role": "system", "content": "Return ONLY a strict valid JSON object."}, {"role": "user", "content": prompt}]}, timeout=m["timeout"])
        if r.status_code != 200: return r.status_code, r.text
        ch = r.json().get("choices") or []
        return (200, ch[0].get("message", {}).get("content", "")) if ch else (500, "empty")
    elif prov == "openrouter":
        r = requests.post("https://openrouter.ai/api/v1/chat/completions", headers={"Authorization": f"Bearer {OPENROUTER_API_KEY}", "Content-Type": "application/json", "HTTP-Referer": "https://clavis-platform.pages.dev", "X-Title": "Clavis MedEdu Factory"}, json={"model": m["model"], "temperature": temp, "max_tokens": 4096, "messages": [{"role": "system", "content": "Return ONLY a strict valid JSON object."}, {"role": "user", "content": prompt}]}, timeout=m["timeout"])
        if r.status_code != 200: return r.status_code, r.text
        ch = r.json().get("choices") or []
        return (200, ch[0].get("message", {}).get("content", "")) if ch else (500, "empty")
    return 400, "unknown provider"

def call_llm_json(prompt, temp=0.25, avoid_families=None, avoid_keys=None, prefer_groq=False):
    candidates = pick_candidates(avoid_families=avoid_families, avoid_keys=avoid_keys, prefer_groq=prefer_groq)
    if not candidates: raise RuntimeError("ALL_PROVIDERS_EXHAUSTED")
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
    raise RuntimeError(f"Batch failed: {last_err}")

def ngram_overlap(text_a, text_b, n=4):
    a_toks, b_toks = re.findall(r"[a-z0-9]+", (text_a or "").lower()), re.findall(r"[a-z0-9]+", (text_b or "").lower())
    if len(a_toks) < n or len(b_toks) < n: return 0.0
    sa = {tuple(a_toks[i:i+n]) for i in range(len(a_toks) - n + 1)}
    sb = {tuple(b_toks[i:i+n]) for i in range(len(b_toks) - n + 1)}
    return len(sa & sb) / max(1, len(sa))

def is_duplicate_in_system(stem, system_slug, existing_stems):
    s_w = {w for w in re.findall(r"[a-z]{5,}", stem.lower()) if w not in STOP_WORDS}
    for old in existing_stems.get(system_slug, []):
        if ngram_overlap(stem, old, n=4) >= 0.25: return True
        o_w = {w for w in re.findall(r"[a-z]{5,}", old.lower()) if w not in STOP_WORDS}
        if s_w and o_w and (len(s_w & o_w) / len(s_w | o_w)) >= 0.55: return True
    return False

def find_best_pearl_id(system_slug, subtopic, stem, pearls_catalog):
    qw = {w for w in re.findall(r"[a-z]{4,}", f"{subtopic} {stem}".lower()) if w not in STOP_WORDS}
    best_id, best_score = None, 0
    for p in pearls_catalog:
        if p["system_slug"] != system_slug: continue
        pw = {w for w in re.findall(r"[a-z]{4,}", p["title"].lower()) if w not in STOP_WORDS}
        sc = len(qw & pw)
        if sc > best_score: best_score, best_id = sc, p["id"]
    return best_id if best_score >= 2 else None

def format_snippets(snippets):
    if not snippets:
        return "No textbook excerpt retrieved. Ground strictly in 2025-2026 international surgical guidelines (ATLS 11th, NCCN, WSES, EAU, Baveno VII, ATA, AJCC 8th/9th) and DO NOT invent textbook page numbers."
    return "\n\n".join(f"[{s['book']} | {s['chapter']} | {'p. ' + str(s['page']) if s.get('page') else 'page unverified'}]\n{s['excerpt']}" for s in snippets)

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
    return clean or {"Guidelines": "Verified 2025-2026 Surgical Consensus Guidelines"}

def exact_key_map(records, expected_keys):
    ks = set(expected_keys)
    return {str(r.get("queue_key", "")).strip(): r for r in (records or []) if isinstance(r, dict) and str(r.get("queue_key", "")).strip() in ks}

def validate_also_tested(also_list):
    """Ensures every Also Tested bullet contains an actual clinical answer, not a bare topic name."""
    if not isinstance(also_list, list) or len(also_list) < 2:
        return False
    good = [x for x in also_list if isinstance(x, str) and ":" in x and len(x.split()) >= 10]
    return len(good) >= 2

def process_comprehensive_notes(pending_notes, pearls_catalog):
    pub_n = 0
    for qk, slug, topic_title in pending_notes:
        if time_budget_exceeded() or all_exhausted(): break
        prompt = f"""You are a senior Indian MCh Surgical Professor authoring ONE EXHAUSTIVE, book-quality chapter for a publishable NEET SS Surgery textbook/notebook.

CHAPTER TITLE (use this exact title without adding "Comprehensive Study Note:" in front):
{topic_title}
System: {slug}

STRICT REQUIREMENTS:
1. 100% original clean-room text. Never use em dashes.
2. Cover EVERY topic named in the chapter title thoroughly (600 to 950 words) in logical textbook sequence:
   - ### 1-Minute Exam Summary (top rapid-recall rules)
   - ### Core Pathophysiology, Staging & Classifications (complete Markdown tables with 3-4 columns: Category/Grade, Exact Criteria/Cutoffs, Clinical Risk/Meaning, Definitive Management)
   - ### Stepwise Management Algorithm & Operative Pitfalls
   - ### Exam Traps & Deep Reference Points (tag niche details with [DEEP] so rapid revisers can skip them)
3. Use inline tags: [PYQ], [HIGH-REPEAT], [TRAP], [DEEP].
4. Ground all facts in Bailey & Love 28th, Sabiston 22nd, Schwartz 11th, and 2025-2026 guidelines. Do NOT fabricate page numbers.

Return ONLY a valid JSON object:
{{
  "title": "{topic_title[:90]}",
  "summary_md": "Full book-structured markdown chapter",
  "image_queries": ["2 concise medical image search terms for radiology/clinical photos/diagrams"],
  "big3_citations": {{"Bailey_28th": "Relevant chapter", "Sabiston_22nd": "Relevant chapter", "Guidelines": "2025-2026 standards"}}
}}"""
        try:
            draft, author_meta = call_llm_json(prompt, temp=0.25, prefer_groq=False)
            md = str(draft.get("summary_md", "")).strip()
            if len(md.split()) < 280:
                print(f"  [QUARANTINED NOTE] {qk}: Too short ({len(md.split())} words)")
                continue

            audit_prompt = f"""You are a skeptical surgical board professor auditing this book chapter on "{topic_title}".
CONTENT:
{md}
Check strictly: (1) Covers ALL topics named in title, (2) Classification tables include all essential clinical columns, (3) All cutoffs/staging/trials are accurate per 2025-2026 standards.
Return ONLY valid JSON: {{"note_accurate": true, "error_note": ""}}"""
            au, judge_meta = call_llm_json(audit_prompt, temp=0.1, avoid_families=[author_meta["family"]], avoid_keys=[author_meta["key"]], prefer_groq=True)
            pid = f"note_comp_{qk.lower()}"
            models_str = f"{author_meta['key']}+{judge_meta['key']}"
            if bool(au.get("note_accurate", False)):
                imgs = []
                for iq in (draft.get("image_queries") or [topic_title])[:2]:
                    imgs.extend(fetch_open_clinical_images(str(iq), max_imgs=2))
                uniq_imgs = list({im["url"]: im for im in imgs}.values())[:4]
                final_md = append_images_md(md, uniq_imgs)
                title = clean_note_title(draft.get("title") or topic_title)
                turso_exec([
                    ("""INSERT OR REPLACE INTO pearls_notes
                        (id, exam_family, specialty_group, system_slug, title, pearl_type, content_kind, summary_md, svg_asset_path, big3_citations_json)
                        VALUES (?,?,?,?,?,?,?,?,?,?)""",
                     [pid, "NEET_SS", "SURGICAL", slug, title, "BOOK_CHAPTER", "NOTE", final_md, None, json.dumps(draft.get("big3_citations") or {"Guidelines": "Verified Standards"})]),
                    ("INSERT OR REPLACE INTO factory_log (queue_key, item_type, status, generated_id, model_used, reason, payload_json) VALUES (?,?,?,?,?,?,?)",
                     [qk, "NOTE", "PUBLISHED", pid, models_str, f"VERIFIED_BOOK_CHAPTER ({len(uniq_imgs)} imgs)", None])
                ])
                pearls_catalog.append({"id": pid, "system_slug": slug, "title": title, "content_kind": "NOTE", "summary_md": final_md})
                pub_n += 1
                print(f"  [PUBLISHED BOOK CHAPTER] {pid} ({len(uniq_imgs)} images) via {models_str}")
            else:
                err = str(au.get("error_note", "Incomplete or inaccurate"))
                turso_exec([("INSERT OR REPLACE INTO factory_log (queue_key, item_type, status, generated_id, model_used, reason, payload_json) VALUES (?,?,?,?,?,?,?)", [qk, "NOTE", "QUARANTINED", pid, models_str, err[:400], json.dumps(draft)[:8000]])])
                print(f"  [QUARANTINED CHAPTER] {qk}: {err[:120]}")
        except Exception as e:
            print(f"  [NOTE STOP] {qk}: {str(e)[:150]}")
            if "ALL_PROVIDERS_EXHAUSTED" in str(e) or "TIME_BUDGET_REACHED" in str(e): break
    return pub_n

def process_mcq_batch(batch_items, pearls_catalog, existing_stems):
    blocks = []
    for idx, it in enumerate(batch_items, 1):
        blocks.append(
            f"--- ITEM {idx} (queue_key: {it['queue_key']}) ---\n"
            f"System: {it['system_title']} ({it['system_slug']})\n"
            f"Topic cue: {it['concept_clue']}\nKey angle: {it['answer_clue']}\n"
            f"VERIFIED EXCERPTS:\n{format_snippets(it.get('big3_snippets', []))}"
        )

    author_prompt = f"""You are a senior Indian MCh Surgical Faculty examiner writing {len(batch_items)} original, exit-level NEET SS Surgical Group clinical vignette MCQs.

{chr(10).join(blocks)}

STRICT RULES:
1. Rich clinical vignette (50-105 words) testing surgical management, staging, or classification. NEVER write "All of the following EXCEPT" stems.
2. 4 plausible options (A, B, C, D). Plain text ONLY inside stem, options, pivot_clue, verdict_1line, and distractor_flips.
3. Put ONLY the 3 WRONG option keys in distractor_flips.
4. In visual_aid_md, include a COMPLETE markdown comparison table (at least 3 columns for classifications) or complete exam criteria with [PYQ], [HIGH-REPEAT], [TRAP] tags.
5. CRITICAL FOR also_tested: NEVER write bare topic titles! Every single bullet MUST state BOTH the concept AND its exact clinical answer/rule in 1 crisp sentence (format: "**Concept Name:** Direct high-yield answer/cutoff/distinction.").
   Good example: "**Intention-to-Treat vs. Per-Protocol:** ITT analyzes patients in originally randomized groups to preserve randomization and avoid attrition bias, whereas per-protocol analyzes only compliant patients and can inflate treatment effect."
6. In big3_refs, ONLY cite books/pages shown in VERIFIED EXCERPTS (or Guidelines). Never use em dashes.

Return ONLY a valid JSON object with key "items":
{{
  "items": [
    {{
      "queue_key": "exact queue_key",
      "subtopic": "Concise 2-5 word subtopic",
      "difficulty": "MODERATE | HARD | TRAP",
      "stem": "Original clinical vignette",
      "options": [{{"key":"A","text":"..."}},{{"key":"B","text":"..."}},{{"key":"C","text":"..."}},{{"key":"D","text":"..."}}],
      "correct_key": "A | B | C | D",
      "pivot_clue": "1 concise sentence",
      "verdict_1line": "1 concise sentence",
      "distractor_flips": {{"X":"...", "Y":"...", "Z":"..."}},
      "visual_aid_md": "Complete markdown table or criteria",
      "also_tested": ["**Topic 1:** Direct concise clinical answer/rule.", "**Topic 2:** Direct concise clinical answer/rule.", "**Topic 3:** Direct concise clinical answer/rule."],
      "big3_refs": {{"Bailey_28th": "...", "Guidelines": "..."}},
      "textbook_nuance": "Optional or null",
      "needs_image_query": "Optional short radiology/clinical search term if a visual enhances this case, else null"
    }}
  ]
}}"""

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
        raw_flips = d.get("distractor_flips", {})
        flips = {str(k).upper().strip(): str(v).strip() for k, v in raw_flips.items() if str(k).upper().strip() != ck} if isinstance(raw_flips, dict) else {}
        d["distractor_flips"] = flips
        raw_ref = f"{it.get('concept_clue','')} {it.get('answer_clue','')} " + " ".join(s["excerpt"] for s in it.get("big3_snippets", []))

        fail = None
        if len(stem.split()) < 30: fail = "Stem too short"
        elif re.search(r"all of the following.*except", stem, re.I): fail = "Generic EXCEPT stem"
        elif not isinstance(opts, list) or len(opts) != 4 or {o.get("key") for o in opts} != {"A","B","C","D"}: fail = "Invalid options"
        elif ck not in {"A","B","C","D"}: fail = "Invalid key"
        elif ngram_overlap(stem, raw_ref, n=4) >= 0.15: fail = "4-gram overlap >= 15%"
        elif is_duplicate_in_system(stem, it["system_slug"], existing_stems): fail = "Near-duplicate in live DB"
        elif not all(k in flips and len(flips[k]) > 10 for k in ["A","B","C","D"] if k != ck): fail = "Missing distractor flips"
        elif not validate_also_tested(d.get("also_tested")): fail = "also_tested lacks direct answers (bare topic titles)"

        if fail:
            db_stmts.append(("INSERT OR REPLACE INTO factory_log (queue_key, item_type, status, generated_id, model_used, reason, payload_json) VALUES (?,?,?,?,?,?,?)", [qk, "MCQ", "QUARANTINED", qid, author_meta["key"], f"Gate1: {fail}", json.dumps(d)[:8000]]))
            quar_cnt += 1; print(f"  [QUARANTINED G1] {qk}: {fail}")
        else:
            gate1_passed.append((it, d, qid))

    if db_stmts: turso_exec(db_stmts); db_stmts = []

    if gate1_passed:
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
- Set has_flaw=true ONLY if two options are equally valid, math is wrong, or an outdated protocol is used.
- Set grounded_ok=false ONLY if the answer CONTRADICTS the reference excerpts or 2025-2026 surgical guidelines.
Return ONLY valid JSON: {{"results": [{{"queue_key": "...", "blind_answer": "A", "confidence": "HIGH", "has_flaw": false, "grounded_ok": true, "flaw_note": ""}}]}}"""

        fact_prompt = f"""You are a surgical textbook fact-checker auditing explanations, tables, and Also-Tested answers for {len(gate1_passed)} NEET SS MCQs.
{chr(10).join(fact_blocks)}
Verify that all numeric cutoffs, classifications, staging grades, table columns, and Also-Tested answers are accurate per 2025-2026 standards and do not contradict the excerpts.
Return ONLY valid JSON: {{"audits": [{{"queue_key": "...", "explanation_accurate": true, "error_note": ""}}]}}"""

        with ThreadPoolExecutor(max_workers=2) as pool:
            f_judge = pool.submit(call_llm_json, judge_prompt, 0.1, [author_meta["family"]], [author_meta["key"]], True)
            f_fact = pool.submit(call_llm_json, fact_prompt, 0.1, [author_meta["family"]], [author_meta["key"]], False)
            verdicts_obj, judge_meta = f_judge.result()
            facts_obj, fact_meta = f_fact.result()

        v_map = exact_key_map(verdicts_obj.get("results") or verdicts_obj.get("verdicts") or [], passed_keys)
        f_map = exact_key_map(facts_obj.get("audits") or facts_obj.get("results") or [], passed_keys)

        q_cols = ["id","exam_family","specialty_group","system_slug","subtopic","pool_type","gt_id","gt_section","yield_tier","source_origin","pyq_tag","difficulty","stem","options_json","correct_key","pivot_clue","verdict_1line","distractor_flips_json","visual_aid_md","also_tested_json","big3_refs_json","textbook_nuance","linked_pearl_id","image_url","image_license","image_attribution"]

        for it, d, qid in gate1_passed:
            qk = it["queue_key"]
            v, fc = v_map.get(qk), f_map.get(qk)
            models_str = f"{author_meta['key']}+{judge_meta['key']}+{fact_meta['key']}"
            if not v or not fc:
                db_stmts.append(("INSERT OR REPLACE INTO factory_log (queue_key, item_type, status, generated_id, model_used, reason, payload_json) VALUES (?,?,?,?,?,?,?)", [qk, "MCQ", "QUARANTINED", qid, models_str, "Missing exact key in G2/G3", json.dumps(d)[:8000]]))
                quar_cnt += 1; continue

            ck = str(d["correct_key"]).upper().strip()
            b_ans = str(v.get("blind_answer", "")).upper().strip()
            conf = str(v.get("confidence", "")).upper().strip()
            has_flaw = bool(v.get("has_flaw", True))
            grounded_ok = bool(v.get("grounded_ok", False))
            exp_ok = bool(fc.get("explanation_accurate", False))

            if b_ans == ck and conf == "HIGH" and not has_flaw and grounded_ok and exp_ok:
                clean_refs = sanitize_big3_refs(d.get("big3_refs", {}), it.get("big3_snippets", []))
                subtopic = str(d.get("subtopic", "Surgical Core"))[:80]
                linked_pid = find_best_pearl_id(it["system_slug"], subtopic, d["stem"], pearls_catalog)
                img_url, img_lic, img_attr = None, None, None
                if d.get("needs_image_query"):
                    found_im = fetch_open_clinical_images(str(d["needs_image_query"]), max_imgs=1)
                    if found_im:
                        img_url, img_lic, img_attr = found_im[0]["url"], found_im[0]["license"], found_im[0]["caption"]
                q_vals = [
                    qid, "NEET_SS", "SURGICAL", it["system_slug"], subtopic, "QBANK_CORE", None, None,
                    it.get("yield_tier", "T2_CONSENSUS"), it.get("source_origin", "BIG_3_TEXTBOOK"),
                    "NEET SS PYQ Core" if it.get("is_pyq") else None, str(d.get("difficulty", "MODERATE")).upper(),
                    d["stem"], json.dumps(d["options"]), ck, d["pivot_clue"], d["verdict_1line"],
                    json.dumps(d["distractor_flips"]), d.get("visual_aid_md"), json.dumps(d.get("also_tested", [])),
                    json.dumps(clean_refs), d.get("textbook_nuance"), linked_pid, img_url, img_lic, img_attr
                ]
                db_stmts.append((f"INSERT OR REPLACE INTO questions ({','.join(q_cols)}) VALUES ({','.join(['?']*len(q_cols))})", q_vals))
                db_stmts.append(("INSERT OR REPLACE INTO factory_log (queue_key, item_type, status, generated_id, model_used, reason, payload_json) VALUES (?,?,?,?,?,?,?)", [qk, "MCQ", "PUBLISHED", qid, models_str, "VERIFIED_3GATE_V32", None]))
                existing_stems.setdefault(it["system_slug"], []).append(d["stem"])
                pub_cnt += 1
                img_tag = " [IMG]" if img_url else ""
                print(f"  [PUBLISHED] {qid} ({it['system_slug']}){img_tag} via {models_str}")
            else:
                reason = f"G2(a={ck},b={b_ans},c={conf},f={has_flaw},g={grounded_ok}:{v.get('flaw_note','')}) | G3(ok={exp_ok}:{fc.get('error_note','')})"
                db_stmts.append(("INSERT OR REPLACE INTO factory_log (queue_key, item_type, status, generated_id, model_used, reason, payload_json) VALUES (?,?,?,?,?,?,?)", [qk, "MCQ", "QUARANTINED", qid, models_str, reason[:450], json.dumps(d)[:8000]]))
                quar_cnt += 1; print(f"  [QUARANTINED G2/G3] {qk}: {reason[:130]}")
        if db_stmts: turso_exec(db_stmts)
    return pub_cnt, quar_cnt

def main():
    ensure_schema()
    done_keys, pearls_catalog, existing_stems = load_turso_state()
    active_provs = sorted({m["provider"] for m in PROVIDER_POOL})
    print(f"[CLAVIS FACTORY v3.2] Providers: {active_provs} ({len(PROVIDER_POOL)} models) | Done: {len(done_keys)} | Library: {len(pearls_catalog)}")

    clean_existing_note_prefixes(pearls_catalog)
    backfilled = backfill_existing_pearl_images(pearls_catalog)

    pending_comp_notes = [x for x in COMP_NOTES_QUEUE if x[0] not in done_keys][:NOTES_PER_RUN]
    pub_notes = process_comprehensive_notes(pending_comp_notes, pearls_catalog) if pending_comp_notes else 0

    with gzip.open("factory/queue_mcqs.json.gz", "rt", encoding="utf-8") as f:
        mcq_q = json.load(f)
    pending_mcqs = [x for x in mcq_q if x["queue_key"] not in done_keys][:MCQS_PER_RUN]

    tot_pub_m, tot_quar_m = 0, 0
    for i in range(0, len(pending_mcqs), MCQ_BATCH_SIZE):
        if time_budget_exceeded() or all_exhausted():
            print("[GUARD] Time cap or provider exhaustion reached. Exiting cleanly.")
            break
        chunk = pending_mcqs[i:i + MCQ_BATCH_SIZE]
        print(f"\n[MCQ BATCH {i//MCQ_BATCH_SIZE + 1}] Processing {len(chunk)} items...")
        try:
            p_c, q_c = process_mcq_batch(chunk, pearls_catalog, existing_stems)
            tot_pub_m += p_c; tot_quar_m += q_c
        except Exception as e:
            print(f"  [BATCH STOP] {str(e)[:160]}")
            if "ALL_PROVIDERS_EXHAUSTED" in str(e) or "TIME_BUDGET_REACHED" in str(e): break

    elapsed_min = (time.time() - START_TIME) / 60.0
    print(f"\n[RUN COMPLETE in {elapsed_min:.1f}m] Image-Backfilled: {backfilled} | Book Chapters: {pub_notes} | MCQs Published: {tot_pub_m} | Quarantined: {tot_quar_m}")

if __name__ == "__main__":
    main()
