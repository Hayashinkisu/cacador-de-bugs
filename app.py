import asyncio
import hashlib
import json
import logging
import os
import re
import threading
import time
from pathlib import Path

import requests
from dotenv import load_dotenv
from flask import Flask

load_dotenv()

BASE_DIR = Path(__file__).resolve().parent
CONFIG_PATH = BASE_DIR / "config.json"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("cacador-de-bugs")

app = Flask(__name__)
ENVIADOS = set()
ENVIADOS_LOCK = threading.Lock()


@app.get("/")
def health():
    return "Robo de Notebooks Ativo", 200


@app.get("/teste")
def teste():
    msg = "? TESTE CONCLU?DO: Rob? de Bugs Extremos (R$ 1) e Lenovo LOQ online 24h no Render!"
    ok = enviar_telegram(msg, origem="teste-manual")
    status = 200 if ok else 500
    return {"ok": bool(ok), "mensagem": msg}, status


def carregar_config():
    padrao = {
        "preco_maximo": 4000,
        "preco_minimo": 1,
        "preco_maximo_loq": 4300,
        "bug_extremo_preco_min": 0.5,
        "bug_extremo_preco_max": 150,
        "bug_extremo_ml_preco_max": 120,
        "bug_extremo_ml_desconto_min": 85,
        "palavras_chave_notebook": [
            "notebook", "macbook", "ideapad", "vivobook", "nitro", "loq",
            "galaxy book", "inspiron", "thinkpad", "aspire", "zenbook",
        ],
        "palavras_bug": [
            "bug", "bugou", "erro de preço", "erro de preco", "erro no site",
            "preço errado", "preco errado", "surreal", "de graça", "de graca", "imperdível", "imperdivel",
        ],
        "palavras_alto_valor": [
            "guarda-roupa", "guarda roupa", "roupeiro", "monitor", "notebook", "macbook",
            "tv", "smart tv", "iphone", "smartphone", "celular", "geladeira", "fogão", "fogao",
            "lavadora", "máquina de lavar", "maquina de lavar", "ar condicionado", "sofa", "sofá",
            "cama", "colchão", "colchao", "mesa", "cadeira gamer", "ps5", "xbox", "nintendo",
            "air fryer", "micro-ondas", "microondas", "placa de vídeo", "placa de video",
            "processador", "ssd 1tb", "ssd 2tb", "tablet", "ipad",
        ],
        "palavras_proibidas": [
            "capa", "capinha", "película", "pelicula", "adesivo", "cabo", "suporte de parede",
            "controle remoto", "parafuso", "mochila", "fonte", "carregador", "suporte", "teclado",
            "mouse", "memória", "memoria", "ssd", "bateria", "tela", "defeito", "usado", "cooler",
            "puxador", "dobradiça", "dobradica", "rodízio", "rodizio", "borracha", "filtro", "peça", "peca",
        ],
        "palavras_proibidas_bug_extremo": [
            "capa", "capinha", "película", "pelicula", "adesivo", "cabo", "suporte de parede",
            "controle remoto", "parafuso", "puxador", "dobradiça", "dobradica", "rodízio", "rodizio",
            "borracha", "filtro",
        ],
        "canais_telegram": [
            "bugsepromos", "leedpromocoes", "sharkdaspromo",
            "ofertaperfeita", "alertashark_bot",
            "https://t.me/+Dr5KrI3MH4g1ZmVh",
        ],
        "ml_categorias_bug": ["MLB1574", "MLB1652", "MLB1676", "MLB1002", "MLB1055", "MLB5726"],
    }
    try:
        dados = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
        if isinstance(dados, dict):
            padrao.update(dados)
    except Exception as e:
        log.warning("Falha ao ler config.json, usando padrao: %s", e)
    return padrao


CONFIG = carregar_config()


def normalizar(texto):
    return str(texto or "").lower()


def extrair_preco(texto):
    t = str(texto or "")
    m = re.search(r"r\$\s*([0-9]{1,3}(?:\.[0-9]{3})*(?:,[0-9]{2})?|[0-9]+(?:,[0-9]{2})?)", t, re.IGNORECASE)
    if not m:
        m = re.search(r"\b([1-9]\d{0,2}(?:\.\d{3})+(?:,\d{2})?|[0-9]+(?:,\d{2}))\b", t)
    if not m:
        return None
    bruto = m.group(1).replace(".", "").replace(",", ".")
    try:
        return float(bruto)
    except Exception:
        return None


def contem_alguma(texto, palavras):
    t = normalizar(texto)
    return any(str(p).lower() in t for p in palavras)


def contem_palavra_chave_notebook(texto):
    return contem_alguma(texto, CONFIG.get("palavras_chave_notebook", []))


def contem_palavra_proibida(texto):
    return contem_alguma(texto, CONFIG.get("palavras_proibidas", []))


def contem_proibida_bug_extremo(texto):
    return contem_alguma(texto, CONFIG.get("palavras_proibidas_bug_extremo", []))


def eh_lenovo_loq(texto):
    t = normalizar(texto)
    if "loq" not in t:
        return False
    return any(k in t for k in ["lenovo", "notebook", "rtx", "i5", "i7", "ryzen"])


def tem_sinal_bug(texto):
    return contem_alguma(texto, CONFIG.get("palavras_bug", []))


def tem_item_alto_valor(texto):
    return contem_alguma(texto, CONFIG.get("palavras_alto_valor", []))


def mensagem_elegivel(texto):
    """Retorna (ok, preco, motivo, tipo) tipo in {bug_extremo, loq, notebook, None}"""
    if not texto:
        return False, None, "vazio", None
    preco = extrair_preco(texto)
    t = str(texto)
    loq = eh_lenovo_loq(t)

    # PRIORIDADE 1: bug extremo
    bug_sinal = tem_sinal_bug(t)
    alto_valor = tem_item_alto_valor(t)
    preco_bug = preco is not None and float(CONFIG.get("bug_extremo_preco_min", 0.5)) <= preco <= float(CONFIG.get("bug_extremo_preco_max", 150))
    if (bug_sinal or preco_bug) and alto_valor and not contem_proibida_bug_extremo(t):
        if bug_sinal or preco_bug:
            return True, preco, "bug_extremo", "bug_extremo"

    # PRIORIDADE 2: notebooks/LOQ (filtro de proibidas mais estrito)
    if contem_palavra_proibida(t):
        return False, preco, "proibida", None
    if not contem_palavra_chave_notebook(t):
        return False, preco, "sem_keyword", None

    minimo = float(CONFIG.get("preco_minimo", 1))
    if loq:
        maximo = float(CONFIG.get("preco_maximo_loq", 4300))
        tipo = "loq"
    else:
        maximo = float(CONFIG.get("preco_maximo", 4000))
        tipo = "notebook"

    if preco is not None:
        if minimo <= preco <= maximo:
            return True, preco, "ok", tipo
        return False, preco, "preco_fora", tipo

    # sem preco explicito: aceita so se parecer bug de notebook
    if tem_sinal_bug(t):
        return True, None, "bug_sem_preco", tipo
    return False, None, "sem_preco", tipo


def ja_enviado(chave):
    with ENVIADOS_LOCK:
        if chave in ENVIADOS:
            return True
        ENVIADOS.add(chave)
        if len(ENVIADOS) > 8000:
            for i, k in enumerate(list(ENVIADOS)):
                ENVIADOS.discard(k)
                if i > 1500:
                    break
        return False


def chave_msg(origem, identificador, texto):
    base = f"{origem}|{identificador}|{texto}".encode("utf-8", errors="ignore")
    return hashlib.sha1(base).hexdigest()


def enviar_telegram(texto, origem=""):
    token = os.getenv("TELEGRAM_TOKEN", "").strip()
    chat_id = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    if not token or not chat_id:
        log.warning("TELEGRAM_TOKEN/TELEGRAM_CHAT_ID vazio; alerta nao enviado (%s)", origem)
        return False
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    payload = {
        "chat_id": chat_id,
        "text": texto[:4000],
        "disable_web_page_preview": False,
    }
    try:
        r = requests.post(url, json=payload, timeout=15)
        if r.status_code != 200:
            log.error("Falha Telegram HTTP %s: %s", r.status_code, r.text[:300])
            return False
        data = r.json()
        if not data.get("ok"):
            log.error("Falha Telegram: %s", data)
            return False
        log.info("Alerta enviado (%s)", origem)
        return True
    except Exception as e:
        log.error("Erro ao enviar Telegram (%s): %s", origem, e)
        return False


def formatar_preco(preco):
    return f"R$ {preco:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")


def formatar_alerta_telegram(texto, link, preco, origem, tipo=None):
    linhas = []
    if tipo == "bug_extremo":
        linhas.append("🚨🚨 BUG EXTREMO DE R$ 1 DETECTADO! 🚨🚨")
        linhas.append("")
    elif tipo == "loq":
        linhas.append("🔥 ALERTA ESPECIAL LENOVO LOQ (ATÉ 4.3K)!")
        linhas.append("")
        linhas.append("🚨 NOTEBOOK DETECTADO EM TEMPO REAL!")
        linhas.append("")
    else:
        linhas.append("💻 NOTEBOOK ABAIXO DE 4K")
        linhas.append("")
        linhas.append("🚨 NOTEBOOK DETECTADO EM TEMPO REAL!")
        linhas.append("")

    if preco is not None:
        linhas.append(f"Preço: {formatar_preco(preco)}")
        linhas.append("")
    linhas.append(str(texto or "").strip()[:3200])
    if link:
        linhas.append("")
        linhas.append(f"Link: {link}")
    linhas.append("")
    linhas.append(f"Origem: {origem}")
    return "\n".join(linhas)


# --------------------- MOTOR 1: TELEGRAM TEMPO REAL ---------------------

async def resolver_canais(client, canais):
    entidades = []
    for canal in canais:
        try:
            c = str(canal).strip()
            if not c:
                continue
            if c.startswith("https://t.me/+") or c.startswith("t.me/+") or "joinchat" in c:
                try:
                    from telethon.tl.functions.messages import ImportChatInviteRequest
                    hash_convite = c.rstrip("/").split("+")[-1]
                    try:
                        updates = await client(ImportChatInviteRequest(hash_convite))
                        if hasattr(updates, "chats") and updates.chats:
                            entidades.append(updates.chats[0])
                            log.info("Entrou no canal via convite: %s", c)
                            continue
                    except Exception as e:
                        log.info("Nao entrou via convite (%s): %s; tentando localizar", c, e)
                except Exception as e:
                    log.warning("Convite nao suportado (%s): %s", c, e)
            entidade = await client.get_entity(c)
            entidades.append(entidade)
            nome = getattr(entidade, "username", None) or getattr(entidade, "title", str(c))
            log.info("Canal resolvido: %s", nome)
        except Exception as e:
            log.warning("Nao consegui acessar canal '%s': %s", canal, e)
    unicos = {}
    for e in entidades:
        try:
            unicos[getattr(e, "id", id(e))] = e
        except Exception:
            pass
    return list(unicos.values())


async def motor_telegram():
    from telethon import TelegramClient, events
    from telethon.sessions import StringSession

    api_id = os.getenv("API_ID", "").strip()
    api_hash = os.getenv("API_HASH", "").strip()
    session_str = os.getenv("TELETHON_SESSION", "").strip()

    if not api_id or not api_hash:
        log.warning("Motor Telegram desativado: API_ID/API_HASH vazios.")
        return
    if not session_str:
        log.warning("Motor Telegram desativado: TELETHON_SESSION vazio. Gere com gerar_sessao.py.")
        return

    try:
        api_id_int = int(api_id)
    except Exception:
        log.error("API_ID invalido (deve ser numero).")
        return

    while True:
        client = None
        try:
            client = TelegramClient(StringSession(session_str), api_id_int, api_hash)
            await client.connect()
            if not await client.is_user_authorized():
                log.error("TELETHON_SESSION invalida/expirada. Gere uma nova com gerar_sessao.py.")
                await client.disconnect()
                return

            canais = CONFIG.get("canais_telegram", [])
            entidades = await resolver_canais(client, canais)
            if not entidades:
                log.warning("Nenhum canal Telegram resolvido. Vou monitorar todos os dialogs recebidos.")
            else:
                log.info("Monitorando %d canal(is) do Telegram em tempo real.", len(entidades))

            @client.on(events.NewMessage(chats=entidades if entidades else None))
            async def handler(event):
                try:
                    msg = event.message
                    texto = (msg.message or msg.raw_text or "").strip()
                    if not texto:
                        texto = str(getattr(msg, "caption", "") or "").strip()
                    if not texto:
                        return
                    ok, preco, motivo, tipo = mensagem_elegivel(texto)
                    if not ok:
                        return
                    chat = await event.get_chat()
                    username = getattr(chat, "username", None)
                    if username:
                        link = f"https://t.me/{username}/{msg.id}"
                        origem = f"Telegram @{username}"
                    else:
                        titulo = getattr(chat, "title", "canal")
                        link = ""
                        origem = f"Telegram {titulo}"
                    chave = chave_msg("tg", f"{getattr(chat,'id','?')}:{msg.id}", texto)
                    if ja_enviado(chave):
                        return
                    alerta = formatar_alerta_telegram(texto, link, preco, origem, tipo=tipo)
                    enviar_telegram(alerta, origem=origem)
                except Exception as e:
                    log.error("Erro no handler Telegram: %s", e)

            log.info("Motor Telegram em tempo real ATIVO.")
            await client.run_until_disconnected()
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.error("Motor Telegram caiu: %s. Reiniciando em 10s...", e)
            await asyncio.sleep(10)
        finally:
            try:
                if client:
                    await client.disconnect()
            except Exception:
                pass


# --------------------- MOTOR 2: MERCADO LIVRE RAPIDO ---------------------


def eh_oficial_ml(item):
    if bool(item.get("official_store_id")):
        return True
    tags = set(item.get("tags") or [])
    return "official_store" in tags


def desconto_percentual(preco, original):
    try:
        preco = float(preco)
        original = float(original)
        if original > 0 and preco < original:
            return ((original - preco) / original) * 100.0
    except Exception:
        return None
    return None


def item_elegivel_ml(item, categoria):
    try:
        preco = item.get("price")
        if preco is None:
            return False, None, None
        preco = float(preco)
        titulo = str(item.get("title") or "").strip()
        if not titulo:
            return False, None, None

        original = item.get("original_price")
        try:
            original = float(original) if original is not None else None
        except Exception:
            original = None
        desc = desconto_percentual(preco, original)

        tnorm = normalizar(titulo)
        bloqueios_bug = [
            "capa", "capinha", "película", "pelicula", "cabo", "controle remoto",
            "peça", "peca", "suporte", "puxador", "dobradiça", "dobradica",
            "rodízio", "rodizio", "borracha", "filtro", "adesivo",
        ]
        if any(b in tnorm for b in bloqueios_bug):
            return False, preco, None

        loq = eh_lenovo_loq(titulo)
        eh_notebook = contem_palavra_chave_notebook(titulo) or categoria == "MLB1652"

        # Regra 1 (PRIORIDADE MAXIMA): bug extremo em lojas oficiais
        if eh_oficial_ml(item):
            preco_max_bug = float(CONFIG.get("bug_extremo_ml_preco_max", 120))
            desconto_min = float(CONFIG.get("bug_extremo_ml_desconto_min", 85))
            bug_preco = 1.0 <= preco <= preco_max_bug
            bug_desconto = desc is not None and desc >= desconto_min
            if (bug_preco or bug_desconto):
                if categoria == "MLB1652" and not eh_notebook:
                    pass
                else:
                    return True, preco, "bug_extremo_ml"

        # Regra 2 secundaria: notebooks/LOQ
        if eh_notebook and not contem_palavra_proibida(titulo):
            minimo = float(CONFIG.get("preco_minimo", 1))
            maximo = float(CONFIG.get("preco_maximo_loq", 4300) if loq else CONFIG.get("preco_maximo", 4000))
            if minimo <= preco <= maximo:
                seller = item.get("seller") or {}
                reputacao = (seller.get("seller_reputation") or {}) if isinstance(seller, dict) else {}
                seller_power = reputacao.get("power_seller_status")
                eh_lider = seller_power in ("gold", "platinum")
                if eh_oficial_ml(item) or eh_lider:
                    return True, preco, ("loq" if loq else "notebook")

        return False, preco, None
    except Exception as e:
        log.debug("Erro avaliando item ML: %s", e)
        return False, None, None


def motor_mercadolivre():
    headers = {"User-Agent": "Mozilla/5.0"}
    categorias = list(CONFIG.get("ml_categorias_bug", ["MLB1574", "MLB1652", "MLB1676", "MLB1002", "MLB1055", "MLB5726"]))
    if not categorias:
        categorias = ["MLB1652"]
    idx = 0
    log.info("Motor Mercado Livre ATIVO (poll 15s, categorias=%s).", ",".join(categorias))
    while True:
        categoria = categorias[idx % len(categorias)]
        idx += 1
        try:
            url = f"https://api.mercadolibre.com/sites/MLB/search?category={categoria}&condition=new&limit=50&sort=price_asc"
            r = requests.get(url, headers=headers, timeout=20)
            if r.status_code != 200:
                log.warning("ML HTTP %s categoria %s", r.status_code, categoria)
                time.sleep(15)
                continue
            data = r.json()
            resultados = data.get("results", []) if isinstance(data, dict) else []
            novos = 0
            for item in resultados:
                try:
                    ok, preco, tipo = item_elegivel_ml(item, categoria)
                    if not ok:
                        continue
                    titulo = str(item.get("title") or "").strip()
                    item_id = str(item.get("id") or "")
                    permalink = str(item.get("permalink") or "")
                    original = item.get("original_price")
                    chave = chave_msg("ml", item_id, titulo)
                    if ja_enviado(chave):
                        continue

                    if tipo == "bug_extremo_ml":
                        origem = "Mercado Livre (Loja Oficial)"
                        texto_alerta = formatar_alerta_telegram(titulo, permalink, preco, origem, tipo="bug_extremo")
                        if original:
                            try:
                                origf = float(original)
                                if origf > preco:
                                    texto_alerta = texto_alerta.replace(
                                        f"Preço: {formatar_preco(preco)}",
                                        f"Preço: {formatar_preco(preco)} (era {formatar_preco(origf)})",
                                    )
                            except Exception:
                                pass
                        texto_alerta = texto_alerta.replace(
                            "🚨🚨 BUG EXTREMO DE R$ 1 DETECTADO! 🚨🚨",
                            "🚨🚨 BUG OFICIAL NO MERCADO LIVRE (R$ 1 A R$ 120)! 🚨🚨",
                        )
                    elif tipo == "loq":
                        texto_alerta = formatar_alerta_telegram(titulo, permalink, preco, "Mercado Livre (oficial/lider)", tipo="loq")
                    else:
                        texto_alerta = formatar_alerta_telegram(titulo, permalink, preco, "Mercado Livre (oficial/lider)", tipo="notebook")

                    if enviar_telegram(texto_alerta, origem=f"Mercado Livre {categoria}"):
                        novos += 1
                except Exception as e:
                    log.debug("Erro item ML: %s", e)
            if novos:
                log.info("ML cat %s: %d alerta(s) novo(s)", categoria, novos)
        except Exception as e:
            log.error("Erro motor Mercado Livre (%s): %s", categoria, e)
        time.sleep(15)


# --------------------- BOOT ---------------------

def iniciar_motores():
    t = threading.Thread(target=motor_mercadolivre, name="motor-ml", daemon=True)
    t.start()

    def run_tg():
        try:
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
            loop.run_until_complete(motor_telegram())
        except Exception as e:
            log.error("Thread Telegram morreu: %s", e)

    t2 = threading.Thread(target=run_tg, name="motor-telegram", daemon=True)
    t2.start()
    log.info("Motores iniciados.")


if __name__ == "__main__":
    try:
        iniciar_motores()
        port = int(os.getenv("PORT", "8080"))
        app.run(host="0.0.0.0", port=port, debug=False, use_reloader=False)
    except Exception as e:
        log.error("Falha fatal no boot: %s", e)
        while True:
            time.sleep(60)
