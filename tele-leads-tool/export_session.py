"""Lấy chuỗi TG_SESSION để dán vào biến môi trường Render/Koyeb (không cần đăng nhập lại khi cloud restart).
Chạy: python export_session.py"""
import json
from pathlib import Path
from telethon.sync import TelegramClient
from telethon.sessions import StringSession

BASE_DIR = Path(__file__).resolve().parent
CFG = BASE_DIR / "config.json"
cfg = json.loads(CFG.read_text(encoding="utf-8")) if CFG.exists() else {}

old_id, old_hash = cfg.get("api_id"), cfg.get("api_hash")
api_id = int(input(f"API_ID [{old_id or ''}]: ").strip() or old_id)
api_hash = input(f"API_HASH [{old_hash or ''}]: ").strip() or old_hash

sess_file = BASE_DIR / "session.session"
sess = str(BASE_DIR / "session") if sess_file.exists() else StringSession()
with TelegramClient(sess, api_id, api_hash) as c:
    me = c.get_me()
    s = StringSession.save(c.session)
print("\n=== Đã đăng nhập:", me.first_name, "===")
print("Dán chuỗi sau vào biến môi trường TG_SESSION trên Render/Koyeb (KHÔNG chia sẻ cho ai):\n")
print(s)
