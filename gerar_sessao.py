import os
from pathlib import Path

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

def _salvar_env(chave, valor):
    env_path = Path(".env")
    linhas = []
    found = False
    if env_path.exists():
        for line in env_path.read_text(encoding="utf-8", errors="ignore").splitlines():
            if line.startswith(chave + "="):
                linhas.append(f"{chave}={valor}")
                found = True
            else:
                linhas.append(line)
    if not found:
        linhas.append(f"{chave}={valor}")
    env_path.write_text("\n".join(linhas).rstrip() + "\n", encoding="utf-8")


with TelegramClient(StringSession(), api_id, api_hash) as client:
    sessao = client.session.save()
    _salvar_env("TELETHON_SESSION", sessao)
    print("\n=== TELETHON_SESSION (salva no .env) ===\n")
    print(sessao)
    print("\n=== FIM ===\n")
