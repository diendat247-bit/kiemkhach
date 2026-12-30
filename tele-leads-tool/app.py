import asyncio, hmac, json, os, random, re, secrets, socket, sqlite3, threading, time
import urllib.error, urllib.request
from datetime import datetime, timedelta
from pathlib import Path
from flask import Flask, Response, jsonify, redirect, render_template, request, session
from telethon import TelegramClient, events, errors
from telethon.sessions import StringSession
from telethon.tl.functions.messages import GetForumTopicsRequest

BASE_DIR = Path(__file__).resolve().parent
CFG_PATH = Path(os.environ.get("TELE_TOOL_CFG", BASE_DIR / "config.json"))
SESSION_PATH = str(BASE_DIR / "session")
DB_PATH = BASE_DIR / "leads.db"


def save_cfg(upd=None):
    if upd:
        cfg.update(upd)
    CFG_PATH.write_text(json.dumps(cfg, indent=2, ensure_ascii=False), encoding="utf-8")


def load_or_init_cfg():
    c = json.loads(CFG_PATH.read_text(encoding="utf-8")) if CFG_PATH.exists() else {}
    env_map = (("host", "HOST", str), ("port", "PORT", int),
               ("web_password", "WEB_PASSWORD", str), ("secret_key", "SECRET_KEY", str),
               ("api_id", "API_ID", int), ("api_hash", "API_HASH", str),
               ("tg_session", "TG_SESSION", str),
               ("ai_provider", "AI_PROVIDER", str), ("ai_api_key", "AI_API_KEY", str),
               ("ai_model", "AI_MODEL", str))
    for k, ek, cast in env_map:
        v = os.environ.get(ek, "").strip()
        if v:
            c[k] = cast(v)
    if os.environ.get("AI_ENABLED", "").strip().lower() in ("1", "true", "yes"):
        c["ai_on"] = True
    elif c.get("ai_api_key") and "ai_on" not in c:
        c["ai_on"] = True
    c.setdefault("ai_provider", "gemini")
    c.setdefault("ai_model", "")
    c.setdefault("ai_on", False)
    c.setdefault("ai_drop_fake", False)
    changed = False
    for k, v in (("host", "0.0.0.0"), ("port", 5000),
                 ("web_password", secrets.token_urlsafe(6)),
                 ("secret_key", secrets.token_hex(24))):
        if not c.get(k):
            c[k] = v
            changed = True
    if changed:
        try:
            CFG_PATH.write_text(json.dumps(c, indent=2, ensure_ascii=False), encoding="utf-8")
        except OSError:
            pass
    return c


cfg = load_or_init_cfg()
loop = asyncio.new_event_loop()
client = None
TG_STATE = {"connected": False, "authorized": False, "name": "", "username": "", "phone": ""}
PENDING_LOGIN = {"phone": None, "phone_code_hash": None, "awaiting_2fa": False}

app = Flask(__name__, template_folder=str(BASE_DIR / "templates"))
app.secret_key = cfg["secret_key"]
app.config["TEMPLATES_AUTO_RELOAD"] = True
app.config["PERMANENT_SESSION_LIFETIME"] = timedelta(days=30)

LOG = []
JOBS = {}
AUTO = {"on": False, "rules": [], "cooldown": 3600, "seen": {}, "ai": True}
FAILED_LOGINS = {}  # ip -> [count, last_ts]


def log(msg):
    LOG.append(f"[{datetime.now():%H:%M:%S}] {msg}")
    del LOG[:-300]


def db():
    c = sqlite3.connect(DB_PATH, timeout=15)
    c.row_factory = sqlite3.Row
    c.execute("""CREATE TABLE IF NOT EXISTS leads(
        user_id INTEGER PRIMARY KEY, username TEXT, name TEXT, grp TEXT,
        text TEXT, kw TEXT, status TEXT DEFAULT 'new', ts TEXT)""")
    cols = {r[1] for r in c.execute("PRAGMA table_info(leads)")}
    for col, ddl in (("topic", "TEXT"), ("link", "TEXT"), ("loai", "TEXT DEFAULT 'khach'"),
                     ("ai_verdict", "TEXT DEFAULT ''"), ("ai_score", "INTEGER DEFAULT -1"),
                     ("ai_reason", "TEXT DEFAULT ''")):  # nâng cấp DB cũ, không mất dữ liệu
        if col not in cols:
            c.execute(f"ALTER TABLE leads ADD COLUMN {col} {ddl}")
    return c


def run(coro, timeout=60):
    return asyncio.run_coroutine_threadsafe(coro, loop).result(timeout)


def start_job(name, coro):
    if name in JOBS and not JOBS[name].done():
        coro.close()
        return False
    JOBS[name] = asyncio.run_coroutine_threadsafe(coro, loop)
    return True


# ---------- Telegram client ----------
async def set_authorized():
    me = await client.get_me()
    TG_STATE.update(authorized=True, name=me.first_name or "", username=me.username or "",
                    phone=me.phone or "")
    log(f"Đã kết nối Telegram: {TG_STATE['name']}")


async def init_client(api_id, api_hash, tg_session=None):
    global client
    if client is not None:
        try:
            await client.disconnect()
        except Exception:
            pass
    TG_STATE.update(connected=False, authorized=False)
    sess_str = (cfg.get("tg_session", "") if tg_session is None else tg_session).strip()
    sess = StringSession(sess_str) if sess_str else SESSION_PATH
    client = TelegramClient(sess, int(api_id), str(api_hash).strip(), loop=loop)
    client.add_event_handler(on_msg, events.NewMessage(incoming=True))
    await client.connect()
    TG_STATE["connected"] = True
    if await client.is_user_authorized():
        await set_authorized()
    else:
        log("Chưa đăng nhập Telegram - hãy đăng nhập trên giao diện web (làm 1 lần).")


TOPICS = {}  # gid -> {tid: {title, closed}}
WARN_RE = r"cấm|cam quang|no ?ads|không quảng|nội quy|rule|thông báo|announce|admin|cẩm nang|giveaway|danh sách|ticket|check legit|scam|bot"


def parse_targets(items):
    d = {}
    for it in items:
        g, _, t = str(it).partition(":")
        d.setdefault(int(g), [])
        if t:
            d[int(g)].append(int(t))
    return d


async def load_topics(ent):
    try:
        res = await client(GetForumTopicsRequest(peer=ent, offset_date=None, offset_id=0,
                                                 offset_topic=0, limit=100))
        return {t.id: {"title": t.title, "closed": bool(getattr(t, "closed", False))}
                for t in res.topics if hasattr(t, "title")}
    except Exception as e:
        log(f"Không lấy được danh sách mục: {type(e).__name__}")
        return {}


# ---------- AI kiểm tra người thật / chống bot spam ----------
AI_DEFAULT_MODELS = {
    "gemini": "gemini-2.5-flash",
    "groq": "llama-3.3-70b-versatile",
    "openai": "gpt-4o-mini",
}


def ai_build_prompt(name, username, grp, topic, text, mode="khach", repeat_count=1):
    goal = {
        "khach": "người thật đang thực sự hỏi mua, hỏi giá, cần tư vấn hoặc tìm sản phẩm/dịch vụ",
        "shop": "shop hoặc người thật đang rao bán sản phẩm/nhận giao hàng thật (không phải bot quản trị nhóm, spam tự động lặp lại hay lừa đảo/cờ bạc)",
        "reply": "người thật đang hỏi mua/hỏi giá/hỏi ship thật sự cần được trả lời (không phải bot, admin thông báo, hay tin quảng cáo spam)",
    }.get(mode, "người thật đang giao dịch thật")
    return (
        "Bạn là bộ lọc chống bot/spam cho nhóm Telegram Việt Nam.\n"
        f"Mục tiêu: xác định người gửi dưới đây có phải {goal} hay không.\n"
        "Phân loại thành 1 trong 3 nhãn `verdict`:\n"
        "- `real`: ĐÚNG là người thật đang có nhu cầu/giao dịch thật theo mục tiêu.\n"
        "- `spam`: Bot, nick spam/seeding rao quảng cáo tự động lặp lại, thông báo hệ thống/admin, link nhóm rác, cờ bạc/scam.\n"
        "- `irrelevant`: Người thật nhưng chỉ tán gẫu lạc đề, không thực sự hỏi mua/bán hàng.\n"
        "Trả về DUY NHẤT 1 JSON hợp lệ (không markdown): "
        '{"is_real": true/false, "verdict": "real"|"spam"|"irrelevant", "score": 0-100, "reason": "lý do ngắn tiếng Việt <= 12 từ"}\n\n'
        f"Tên: {name or '(trống)'}\n"
        f"Username: @{username if username else '(không có)'}\n"
        f"Nhóm/Mục: {grp}{(' › ' + topic) if topic else ''}\n"
        f"Số lần người này nhắn trùng trong đợt quét: {repeat_count}\n"
        f"Nội dung tin nhắn:\n{(text or '')[:800]}"
    )


def ai_call_sync(prompt, provider=None, api_key=None, model=None):
    prov = (provider or cfg.get("ai_provider") or "gemini").strip().lower()
    key = (api_key if api_key is not None else cfg.get("ai_api_key", "")).strip()
    mod = (model if model is not None else cfg.get("ai_model", "")).strip() or AI_DEFAULT_MODELS.get(prov, "gemini-2.5-flash")
    if not key:
        raise ValueError("Chưa cấu hình AI API Key")
    headers = {"Content-Type": "application/json", "User-Agent": "TeleLeadsTool/1.0"}
    if prov == "gemini":
        url = f"https://generativelanguage.googleapis.com/v1beta/models/{mod}:generateContent?key={key}"
        payload = {
            "contents": [{"parts": [{"text": prompt}]}],
            "generationConfig": {"temperature": 0.1, "responseMimeType": "application/json"},
        }
    elif prov in ("groq", "openai"):
        url = ("https://api.groq.com/openai/v1/chat/completions" if prov == "groq"
               else "https://api.openai.com/v1/chat/completions")
        headers["Authorization"] = f"Bearer {key}"
        payload = {
            "model": mod, "temperature": 0.1,
            "response_format": {"type": "json_object"},
            "messages": [{"role": "user", "content": prompt}],
        }
    else:
        raise ValueError(f"Nhà cung cấp AI không hỗ trợ: {prov}")
    req = urllib.request.Request(url, data=json.dumps(payload).encode("utf-8"), headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            raw = json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        body = e.read().decode("utf-8", errors="ignore")[:200]
        raise RuntimeError(f"HTTP {e.code}: {body}")
    if prov == "gemini":
        txt = raw["candidates"][0]["content"]["parts"][0]["text"]
    else:
        txt = raw["choices"][0]["message"]["content"]
    m = re.search(r"\{.*\}", txt, re.S)
    obj = json.loads(m.group(0) if m else txt)
    verdict = str(obj.get("verdict", "")).lower().strip()
    if verdict not in ("real", "spam", "irrelevant"):
        verdict = "real" if obj.get("is_real") else "spam"
    score = max(0, min(100, int(obj.get("score", 80 if verdict == "real" else 15))))
    return {
        "is_real": verdict == "real",
        "verdict": verdict,
        "score": score,
        "reason": str(obj.get("reason", ""))[:120],
    }


async def ai_check(name, username, grp, topic, text, mode="khach", repeat_count=1):
    prompt = ai_build_prompt(name, username, grp, topic, text, mode, repeat_count)
    return await asyncio.to_thread(ai_call_sync, prompt)


async def ai_recheck_db(loai="khach", only_unchecked=True):
    if not cfg.get("ai_api_key"):
        log("AI lọc lại: chưa có API Key"); return
    with db() as c:
        q = "SELECT * FROM leads WHERE COALESCE(loai,'khach')=?"
        if only_unchecked:
            q += " AND COALESCE(ai_verdict,'')=''"
        rows = c.execute(q + " ORDER BY ts DESC LIMIT 200", (loai,)).fetchall()
    log(f"AI bắt đầu kiểm tra {len(rows)} mục ({'shop' if loai == 'shop' else 'khách'})...")
    real_n = fake_n = 0
    for r in rows:
        try:
            res = await ai_check(r["name"], r["username"], r["grp"], r["topic"] or "", r["text"], mode=loai)
            with db() as c:
                c.execute("UPDATE leads SET ai_verdict=?, ai_score=?, ai_reason=? WHERE user_id=?",
                          (res["verdict"], res["score"], res["reason"], r["user_id"]))
            if res["is_real"]:
                real_n += 1
            else:
                fake_n += 1
            log(f"AI [{res['verdict']} {res['score']}%] {r['name']}: {res['reason']}")
        except Exception as e:
            log(f"Lỗi AI ({r['name']}): {e}")
            if "429" in str(e):
                log("AI giới hạn tốc độ (429) - tạm dừng để tránh mất quota"); return
        await asyncio.sleep(0.6)
    log(f"AI kiểm tra xong: ✅ {real_n} người thật · ⚠️ {fake_n} bot/spam/lạc đề")


# ---------- 1. Quét khách ----------
async def scan(groups, kws, limit, loai="khach"):
    n = skipped_ai = 0
    use_ai = bool(cfg.get("ai_on") and cfg.get("ai_api_key"))
    drop_fake = bool(cfg.get("ai_drop_fake"))
    kws = [k.strip().lower() for k in kws if k.strip()]
    with db() as c:
        existing = {r[0] for r in c.execute("SELECT user_id FROM leads")}
    for gid, tids in parse_targets(groups).items():
        ent = await client.get_entity(gid)
        title = getattr(ent, "title", gid)
        topics = await load_topics(ent) if getattr(ent, "forum", False) else {}
        TOPICS[gid] = topics
        jobs = [(t, topics.get(t, {}).get("title", f"Mục #{t}")) for t in tids] if tids else [(None, "")]
        for tid_sel, tname in jobs:
            log(f"Quét {title}{' › ' + tname if tname else ''}{' (AI lọc bật)' if use_ai else ''}...")
            kw = {"reply_to": tid_sel} if tid_sel and tid_sel != 1 else {}
            seen_cnt = {}
            async for m in client.iter_messages(ent, limit=limit, **kw):
                if not m.text or not m.sender_id or m.out:
                    continue
                seen_cnt[m.sender_id] = seen_cnt.get(m.sender_id, 0) + 1
                hit = next((k for k in kws if k in m.text.lower()), None)
                if not hit:
                    continue
                s = await m.get_sender()
                if getattr(s, "bot", False):
                    continue
                topic, tid = "", None
                if topics:
                    rt = m.reply_to
                    tid = (rt.reply_to_top_id or rt.reply_to_msg_id) if rt and rt.forum_topic else 1
                    if tid_sel is not None and tid != tid_sel:
                        continue
                    topic = topics.get(tid, {}).get("title", "General" if tid == 1 else f"Mục #{tid}")
                if m.sender_id in existing:
                    continue
                sname = getattr(s, "first_name", "") or "bạn"
                suname = getattr(s, "username", None)
                ai_v, ai_sc, ai_rs = "", -1, ""
                if use_ai:
                    try:
                        res = await ai_check(sname, suname, title, topic, m.text,
                                             mode=loai, repeat_count=seen_cnt[m.sender_id])
                        ai_v, ai_sc, ai_rs = res["verdict"], res["score"], res["reason"]
                        if drop_fake and not res["is_real"]:
                            skipped_ai += 1
                            existing.add(m.sender_id)
                            log(f"AI loại {sname} ({ai_v} {ai_sc}%): {ai_rs}")
                            await asyncio.sleep(0.5)
                            continue
                        await asyncio.sleep(0.5)
                    except Exception as e:
                        log(f"Lỗi AI khi quét {sname}: {e}")
                        if "429" in str(e):
                            use_ai = False
                            log("Tạm tắt AI cho phần còn lại của lần quét này vì lỗi 429")
                uname = getattr(ent, "username", None)
                mid = f"{tid}/{m.id}" if tid else str(m.id)
                link = f"https://t.me/{uname}/{mid}" if uname else f"https://t.me/c/{ent.id}/{mid}"
                with db() as c:
                    cur = c.execute(
                        "INSERT OR IGNORE INTO leads(user_id,username,name,grp,text,kw,status,ts,topic,link,loai,ai_verdict,ai_score,ai_reason)"
                        " VALUES(?,?,?,?,?,?, 'new', ?,?,?,?,?,?,?)",
                        (m.sender_id, suname, sname, title, m.text[:1000], hit,
                         datetime.now().isoformat(timespec="seconds"), topic, link, loai,
                         ai_v, ai_sc, ai_rs))
                    n += cur.rowcount
                    existing.add(m.sender_id)
    log(f"Quét xong: +{n} mới" + (f" (AI loại {skipped_ai} bot/spam)" if skipped_ai else ""))


# ---------- 2. Nhắn riêng ----------
async def dm(ids, template, dmin, dmax):
    ids = [int(i) for i in ids]
    with db() as c:
        found = {r["user_id"]: r for r in c.execute(
            f"SELECT * FROM leads WHERE user_id IN ({','.join('?' * len(ids))})", ids)} if ids else {}
    rows = [found[i] for i in ids if i in found and found[i]["status"] != "sent"]
    log(f"Bắt đầu IB {len(rows)} khách đã chọn")
    for k, r in enumerate(rows):
        text = template.replace("{name}", r["name"])
        try:
            try:
                await client.send_message(r["user_id"], text)
            except ValueError:  # chưa có trong cache -> thử bằng @username
                if not r["username"]:
                    raise
                await client.send_message(r["username"], text)
            st = "sent"
            log(f"Đã IB {r['name']}")
        except errors.FloodWaitError as e:
            log(f"FloodWait {e.seconds}s - dừng job"); return
        except errors.PeerFloodError:
            log("PeerFlood: Telegram giới hạn tài khoản - dừng"); return
        except Exception as e:
            st = "failed"; log(f"Lỗi {r['name']}: {type(e).__name__}")
        with db() as c:
            c.execute("UPDATE leads SET status=? WHERE user_id=?", (st, r["user_id"]))
        if k < len(rows) - 1:
            await asyncio.sleep(random.uniform(dmin, dmax))
    log("IB xong")


# ---------- 3. Đăng hàng qua các nhóm ----------
async def post(groups, text, rounds, interval_min, gap_min, gap_max):
    targets = []  # (gid, tid, nhãn)
    for gid, tids in parse_targets(groups).items():
        ent = await client.get_entity(gid)
        title = getattr(ent, "title", gid)
        if getattr(ent, "forum", False):
            topics = await load_topics(ent)
            TOPICS[gid] = topics
            if not tids:
                log(f"BỎ QUA {title}: nhóm chia mục, phải chọn đúng mục để đăng"); continue
            for t in tids:
                info = topics.get(t)
                if not info:
                    log(f"BỎ QUA {title} › #{t}: không tìm thấy mục"); continue
                if info["closed"]:
                    log(f"BỎ QUA {title} › {info['title']}: mục đã khóa"); continue
                targets.append((gid, t, f"{title} › {info['title']}"))
        else:
            targets.append((gid, None, title))
    if not targets:
        log("Không có nơi nào hợp lệ để đăng"); return
    log(f"Sẽ đăng vào {len(targets)} nơi: " + " | ".join(l for _, _, l in targets))
    for i in range(rounds):
        for gid, tid, label in targets:
            try:
                kw = {"reply_to": tid} if tid and tid != 1 else {}
                await client.send_message(gid, text, **kw)
                log(f"Đăng vào [{label}] (vòng {i+1}/{rounds})")
            except errors.FloodWaitError as e:
                log(f"FloodWait {e.seconds}s"); await asyncio.sleep(e.seconds + 5)
            except Exception as e:
                log(f"Lỗi [{label}]: {type(e).__name__}")
            await asyncio.sleep(random.uniform(gap_min, gap_max))
        if i < rounds - 1:
            log(f"Nghỉ {interval_min} phút")
            await asyncio.sleep(interval_min * 60)
    log("Đăng xong")


# ---------- 4. Tự trả lời trong nhóm ----------
async def on_msg(ev):
    try:
        if not AUTO["on"] or not ev.is_group or not ev.text:
            return
        t = ev.text.lower()
        for r in AUTO["rules"]:
            if r["kw"].lower() in t:
                last = AUTO["seen"].get(ev.sender_id, 0)
                if time.time() - last < AUTO["cooldown"]:
                    return
                s = await ev.get_sender()
                if getattr(s, "bot", False):
                    return
                sname = getattr(s, "first_name", "") or str(ev.sender_id)
                suname = getattr(s, "username", None)
                if AUTO.get("ai") and cfg.get("ai_api_key"):
                    try:
                        chat = await ev.get_chat()
                        res = await ai_check(sname, suname, getattr(chat, "title", ""), "", ev.text, mode="reply")
                        if not res["is_real"]:
                            log(f"AI chặn auto-reply {sname} ({res['verdict']} {res['score']}%): {res['reason']}")
                            return
                        log(f"AI duyệt người thật ({res['score']}%) cho {sname}: {res['reason']}")
                    except Exception as e:
                        log(f"Lỗi AI auto-reply ({sname}): {e}")
                AUTO["seen"][ev.sender_id] = time.time()
                await asyncio.sleep(random.uniform(3, 10))
                await ev.reply(r["reply"])
                log(f"Auto-reply '{r['kw']}' cho {sname}")
                return
    except Exception as e:
        log(f"Lỗi auto-reply: {type(e).__name__}")


# ---------- Web auth ----------
LOGIN_HTML = """<!doctype html><meta charset=utf-8><meta name=viewport content="width=device-width,initial-scale=1">
<title>Đăng nhập</title><body style="font-family:Segoe UI,sans-serif;background:#f3f4f6;display:flex;justify-content:center;padding-top:15vh">
<form method=post style="background:#fff;padding:24px;border-radius:8px;box-shadow:0 1px 4px #0003;width:280px">
<h3 style="margin-top:0">📨 Tele Leads Tool</h3>{err}
<input type=password name=password placeholder="Mật khẩu web" autofocus style="width:100%;box-sizing:border-box;padding:8px">
<button style="width:100%;margin-top:10px;padding:9px;background:#229ed9;color:#fff;border:0;border-radius:5px">Đăng nhập</button></form>"""


@app.before_request
def guard():
    if not _TG_STARTED and not app.testing and not os.environ.get("TELE_SKIP_BG"):
        start_bg_once()
    if request.path in ("/login", "/health"):
        return
    if session.get("authed") is True:
        return
    if request.path.startswith("/api/"):
        return jsonify(ok=False, error="unauthorized"), 401
    return redirect("/login")


@app.route("/health", methods=["GET", "HEAD"])
def health():
    return jsonify(ok=True, tg=TG_STATE["authorized"])


@app.route("/login", methods=["GET", "POST"])
def login():
    err = ""
    if request.method == "POST":
        ip = (request.headers.get("X-Forwarded-For") or request.remote_addr or "").split(",")[0].strip()
        cnt, last = FAILED_LOGINS.get(ip, [0, 0])
        if cnt >= 5 and time.time() - last < 60:
            return LOGIN_HTML.format(err="<p style='color:#d33'>Sai quá nhiều, thử lại sau 60s</p>"), 429
        if cnt >= 5:
            cnt = 0
        pw = request.form.get("password", "")
        if hmac.compare_digest(pw.encode(), str(cfg["web_password"]).encode()):
            FAILED_LOGINS.pop(ip, None)
            session.permanent = True
            session["authed"] = True
            return redirect("/")
        FAILED_LOGINS[ip] = [cnt + 1, time.time()]
        err = "<p style='color:#d33'>Sai mật khẩu</p>"
    return LOGIN_HTML.format(err=err)


@app.route("/logout", methods=["GET", "POST"])
def logout():
    session.clear()
    return redirect("/login")


@app.post("/api/password")
def api_password():
    pw = str((request.json or {}).get("password", ""))
    if len(pw) < 4:
        return jsonify(ok=False, error="Mật khẩu tối thiểu 4 ký tự"), 400
    save_cfg({"web_password": pw})
    return jsonify(ok=True)


# ---------- Telegram login via web ----------
@app.get("/api/status")
def api_status():
    k = cfg.get("ai_api_key", "")
    ai_info = {
        "provider": cfg.get("ai_provider", "gemini"),
        "model": cfg.get("ai_model", ""),
        "on": bool(cfg.get("ai_on")),
        "drop_fake": bool(cfg.get("ai_drop_fake")),
        "has_key": bool(k),
        "key_hint": ("..." + k[-4:]) if len(k) >= 4 else "",
    }
    return jsonify(tg=TG_STATE, api_id=cfg.get("api_id", ""), auto_on=AUTO["on"], auto_ai=AUTO["ai"], ai=ai_info)


@app.post("/api/ai/config")
def api_ai_config():
    j = request.json or {}
    upd = {
        "ai_provider": str(j.get("provider", "gemini")).strip().lower(),
        "ai_model": str(j.get("model", "")).strip(),
        "ai_on": bool(j.get("on")),
        "ai_drop_fake": bool(j.get("drop_fake")),
    }
    key = str(j.get("api_key", "")).strip()
    if key:
        upd["ai_api_key"] = key
    save_cfg(upd)
    log(f"Cập nhật AI: {upd['ai_provider']} | tự lọc khi quét={'BẬT' if upd['ai_on'] else 'TẮT'}")
    return jsonify(ok=True)


@app.post("/api/ai/test")
def api_ai_test():
    j = request.json or {}
    sample = str(j.get("text") or "Cho mình hỏi sản phẩm này giá bao nhiêu, có ship HN không bạn?").strip()
    mode = str(j.get("mode") or "khach")
    try:
        res = ai_call_sync(
            ai_build_prompt("Minh Nguyễn", "minh99", "Chợ Mua Bán", "", sample, mode=mode),
            provider=j.get("provider") or None,
            api_key=(str(j.get("api_key", "")).strip() or None),
            model=(str(j.get("model", "")).strip() or None),
        )
        return jsonify(ok=True, result=res)
    except Exception as e:
        return jsonify(ok=False, error=str(e)), 400


@app.post("/api/ai/recheck")
def api_ai_recheck():
    if not cfg.get("ai_api_key"):
        return jsonify(ok=False, error="Chưa nhập AI API Key ở mục Cấu hình AI"), 400
    j = request.json or {}
    loai = "shop" if j.get("loai") == "shop" else "khach"
    only_unchecked = bool(j.get("only_unchecked", True))
    ok = start_job("ai", ai_recheck_db(loai, only_unchecked))
    return jsonify(ok=ok, error=None if ok else "AI đang kiểm tra, đợi xong nhé")


@app.post("/api/tg/send_code")
def tg_send_code():
    global PENDING_LOGIN
    j = request.json or {}
    try:
        api_id, api_hash, phone = int(j["api_id"]), str(j["api_hash"]).strip(), str(j["phone"]).strip()
        save_cfg({"api_id": api_id, "api_hash": api_hash})

        async def f():
            await init_client(api_id, api_hash, tg_session="")
            if not TG_STATE["authorized"]:
                sent = await client.send_code_request(phone)
                PENDING_LOGIN.update(phone=phone, phone_code_hash=sent.phone_code_hash, awaiting_2fa=False)
        run(f())
        return jsonify(ok=True, already_authorized=TG_STATE["authorized"])
    except Exception as e:
        return jsonify(ok=False, error=f"{type(e).__name__}: {e}"), 400


@app.post("/api/tg/sign_in")
def tg_sign_in():
    j = request.json or {}
    code, password = str(j.get("code", "")).strip(), str(j.get("password", ""))

    async def f():
        if client is None or not PENDING_LOGIN["phone"]:
            return {"ok": False, "error": "Hãy bấm Gửi mã OTP trước"}
        if not PENDING_LOGIN["awaiting_2fa"]:
            try:
                await client.sign_in(phone=PENDING_LOGIN["phone"], code=code,
                                     phone_code_hash=PENDING_LOGIN["phone_code_hash"])
            except errors.SessionPasswordNeededError:
                PENDING_LOGIN["awaiting_2fa"] = True
                if not password:
                    return {"ok": False, "need_2fa": True,
                            "error": "Tài khoản có mật khẩu 2 lớp (2FA), hãy nhập mật khẩu 2FA."}
                await client.sign_in(password=password)
        else:
            await client.sign_in(password=password)
        await set_authorized()
        PENDING_LOGIN.update(phone=None, phone_code_hash=None, awaiting_2fa=False)
        return {"ok": True}
    try:
        res = run(f())
        return jsonify(res), (200 if res.get("ok") or res.get("need_2fa") else 400)
    except Exception as e:
        return jsonify(ok=False, error=f"{type(e).__name__}: {e}"), 400


# ---------- API ----------
def need_tg():
    if client is None or not TG_STATE["authorized"]:
        return jsonify(ok=False, error="Chưa đăng nhập Telegram"), 400


@app.route("/")
def index():
    return render_template("index.html")


@app.get("/api/groups")
def groups():
    if client is None or not TG_STATE["authorized"]:
        return jsonify(groups=[], warn=WARN_RE)

    async def f():
        out = []
        async for d in client.iter_dialogs():
            if not d.is_group:
                continue
            forum = bool(getattr(d.entity, "forum", False))
            tops = []
            if forum:
                tp = await load_topics(d.entity)
                TOPICS[d.id] = tp
                tops = [{"id": k, **v} for k, v in tp.items()]
            out.append({"id": d.id, "name": d.name, "forum": forum, "topics": tops})
        return out
    return jsonify(groups=run(f(), 180), warn=WARN_RE)


@app.post("/api/scan")
def api_scan():
    if (r := need_tg()): return r
    j = request.json
    ok = start_job("scan", scan(j["groups"], j["keywords"], int(j.get("limit", 500)),
                                "shop" if j.get("loai") == "shop" else "khach"))
    return jsonify(ok=ok, error=None if ok else "Job đang chạy")


@app.post("/api/dm")
def api_dm():
    if (r := need_tg()): return r
    j = request.json
    if not j.get("ids"):
        return jsonify(ok=False, error="Chưa chọn khách nào"), 400
    ok = start_job("dm", dm(j["ids"], j["template"], float(j["dmin"]), float(j["dmax"])))
    return jsonify(ok=ok, error=None if ok else "Job đang chạy")


@app.post("/api/post")
def api_post():
    if (r := need_tg()): return r
    j = request.json
    ok = start_job("post", post(j["groups"], j["text"], int(j["rounds"]),
                                float(j["interval"]), float(j["gmin"]), float(j["gmax"])))
    return jsonify(ok=ok, error=None if ok else "Job đang chạy")


@app.post("/api/stop")
def stop():
    for t in JOBS.values():
        t.cancel()
    log("Đã dừng các job")
    return jsonify(ok=True)


@app.post("/api/auto")
def api_auto():
    j = request.json
    AUTO.update(on=bool(j["on"]), rules=j["rules"], cooldown=int(j.get("cooldown", 3600)),
                ai=bool(j.get("ai", True)))
    log(f"Auto-reply: {'BẬT' if AUTO['on'] else 'TẮT'} ({len(AUTO['rules'])} luật, AI={'BẬT' if AUTO['ai'] else 'TẮT'})")
    return jsonify(ok=True)


@app.get("/api/tg/session_string")
def tg_session_string():
    if (r := need_tg()): return r

    async def f():
        return StringSession.save(client.session)
    return jsonify(ok=True, session=run(f()))


@app.get("/api/leads")
def leads():
    with db() as c:
        rows = [dict(r) for r in c.execute("SELECT * FROM leads ORDER BY ts DESC LIMIT 2000")]
        by_status = {r[0]: r[1] for r in c.execute("SELECT status, COUNT(*) FROM leads GROUP BY status")}
        by_group = [{"grp": r[0], "topic": r[1] or "", "n": r[2]} for r in c.execute(
            "SELECT grp, topic, COUNT(*) FROM leads GROUP BY grp, topic ORDER BY COUNT(*) DESC")]
    return jsonify(rows=rows, total=sum(by_status.values()), by_status=by_status, by_group=by_group)


@app.get("/api/leads/export")
def leads_export():
    with db() as c:
        rows = [dict(r) for r in c.execute("SELECT * FROM leads ORDER BY ts DESC")]
    return Response(
        json.dumps(rows, ensure_ascii=False, indent=2),
        mimetype="application/json; charset=utf-8",
        headers={"Content-Disposition": "attachment; filename=leads_backup.json"},
    )


@app.post("/api/leads/import")
def leads_import():
    data = request.get_json(silent=True)
    rows = data.get("rows") if isinstance(data, dict) else data
    if not isinstance(rows, list):
        return jsonify(ok=False, error="File backup không hợp lệ"), 400
    added = 0
    with db() as c:
        for r in rows:
            if not isinstance(r, dict) or not r.get("user_id"):
                continue
            cur = c.execute(
                "INSERT OR IGNORE INTO leads(user_id,username,name,grp,text,kw,status,ts,topic,link,loai,ai_verdict,ai_score,ai_reason)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (int(r["user_id"]), r.get("username"), r.get("name") or "bạn",
                 r.get("grp") or "", r.get("text") or "", r.get("kw") or "",
                 r.get("status") or "new", r.get("ts") or "",
                 r.get("topic") or "", r.get("link") or "", r.get("loai") or "khach",
                 r.get("ai_verdict") or "", int(r.get("ai_score", -1)), r.get("ai_reason") or ""),
            )
            added += cur.rowcount
    log(f"Nạp backup: +{added} khách/shop")
    return jsonify(ok=True, added=added)


@app.get("/api/log")
def get_log():
    return jsonify(LOG)


_TG_LOCK = threading.Lock()
_TG_STARTED = False


def tg_thread():
    asyncio.set_event_loop(loop)
    if cfg.get("api_id") and cfg.get("api_hash"):
        try:
            loop.run_until_complete(init_client(cfg["api_id"], cfg["api_hash"]))
        except Exception as e:
            log(f"Lỗi kết nối Telegram: {type(e).__name__}: {e}")
    loop.run_forever()


def start_bg_once():
    global _TG_STARTED
    with _TG_LOCK:
        if _TG_STARTED:
            return
        _TG_STARTED = True
        threading.Thread(target=tg_thread, daemon=True).start()


def main():
    start_bg_once()
    port = int(cfg["port"])
    try:
        ip = socket.gethostbyname(socket.gethostname())
    except Exception:
        ip = "IP_VPS"
    print("=" * 50)
    print(f" Local : http://127.0.0.1:{port}")
    print(f" Remote: http://{ip}:{port}  (hoặc http://IP_VPS:{port})")
    print(f" Mật khẩu web: {cfg['web_password']}  (lưu trong {CFG_PATH.name})")
    print("=" * 50)
    try:
        app.run(host=cfg["host"], port=port, debug=False, use_reloader=False, threaded=True)
    finally:
        if client is not None:
            try:
                asyncio.run_coroutine_threadsafe(client.disconnect(), loop).result(3)
            except Exception:
                pass


if __name__ == "__main__":
    main()
