"""(Tuỳ chọn) Đăng nhập Telegram bằng terminal: python login.py
Cũng có thể đăng nhập ngay trên giao diện web. Lấy API_ID / API_HASH tại https://my.telegram.org"""
import json
from pathlib import Path
from telethon.sync import TelegramClient

BASE_DIR = Path(__file__).resolve().parent
CFG = BASE_DIR / "config.json"
cfg = json.loads(CFG.read_text(encoding="utf-8")) if CFG.exists() else {}

old_id, old_hash = cfg.get("api_id"), cfg.get("api_hash")
api_id = int(input(f"API_ID [{old_id or ''}]: ").strip() or old_id)
api_hash = input(f"API_HASH [{old_hash or ''}]: ").strip() or old_hash
with TelegramClient(str(BASE_DIR / "session"), api_id, api_hash) as c:  # hỏi SĐT + OTP nếu chưa đăng nhập
    print("Đăng nhập OK:", c.get_me().first_name)
cfg.update(api_id=api_id, api_hash=api_hash)
CFG.write_text(json.dumps(cfg, indent=2, ensure_ascii=False), encoding="utf-8")
print("Xong. Chạy: python app.py")
