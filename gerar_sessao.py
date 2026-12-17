import os
from dotenv import load_dotenv
from telethon.sync import TelegramClient
from telethon.sessions import StringSession

load_dotenv()

api_id = os.getenv("API_ID", "").strip()
api_hash = os.getenv("API_HASH", "").strip()

if not api_id or not api_hash:
    print("ERRO: Preencha API_ID e API_HASH no .env antes de rodar.")
    raise SystemExit(1)

api_id = int(api_id)

with TelegramClient(StringSession(), api_id, api_hash) as client:
    sessao = client.session.save()
    print("\n=== TELETHON_SESSION (cole no .env e no Render) ===\n")
    print(sessao)
    print("\n=== FIM ===\n")
