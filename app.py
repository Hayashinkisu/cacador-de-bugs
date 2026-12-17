import asyncio
import hashlib
import html
import json
import logging
import os
import re
import threading
import time
from pathlib import Path
from urllib.parse import urlparse

import requests
from bs4 import BeautifulSoup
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
    msg = "✅ TESTE CONCLUÍDO: Robô de Bugs Extremos (R$ 1) e Lenovo LOQ online 24h no Render!"
    ok = enviar_telegram(msg, origem="teste-manual")
    status = 200 if ok else 500
    return {"ok": bool(ok), "mensagem": msg}, status


def carregar_config():
    padrao = {
        "preco_maximo": 4000,
        "preco_minimo": 1,
        "preco_maximo_loq": 4300,
        "bug_extremo_preco_min": 1,
        "bug_extremo_preco_max": 120,
        "bug_extremo_ml_preco_max": 120,
        "bug_extremo_ml_desconto_min": 85,
        "palavras_chave_notebook": [
            "notebook", "macbook", "ideapad", "vivobook", "nitro", "loq",
            "galaxy book", "inspiron", "thinkpad", "aspire", "zenbook",
        ],
        "palavras_bug_explicito": [
            "erro de preço", "erro de preco", "preço errado", "preco errado",
            "bugou", "bug de preço", "bug de preco",
        ],
        "palavras_alto_valor": [
            "guarda-roupa", "guarda roupa", "roupeiro", "monitor", "notebook", "macbook",
            "tv", "smart tv", "iphone", "smartphone", "celular", "geladeira", "fogão", "fogao",
            "lavadora", "máquina de lavar", "maquina de lavar", "ar condicionado", "sofa", "sofá",
            "cama", "colchão", "colchao", "mesa", "cadeira gamer", "ps5", "xbox", "nintendo",
            "air fryer", "micro-ondas", "microondas", "placa de vídeo", "placa de video",
            "processador", "ssd 1tb", "ssd 2tb", "tablet", "ipad", "console", "rtx",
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
    """Extrai preço em BRL. Corrige casos como R$ 1480 (nao 148)."""
    t = str(texto or "")
    # Prioriza preços com "por R$"
    m_por = re.search(
        r"(?:por|sai por|fica por|por apenas)\s*r\$\s*([0-9]{1,3}(?:\.[0-9]{3})+(?:,[0-9]{2})?|[0-9]+(?:,[0-9]{2})?)",
        t,
        re.IGNORECASE,
    )
    candidatos = []
    padrao = re.compile(
        r"r\$\s*([0-9]{1,3}(?:\.[0-9]{3})+(?:,[0-9]{2})?|[0-9]+(?:,[0-9]{2})?)",
        re.IGNORECASE,
    )
    for m in padrao.finditer(t):
        bruto = m.group(1)
        val = _parse_brl(bruto)
        if val is not None:
            candidatos.append((m.start(), val, bruto))

    if m_por:
        val = _parse_brl(m_por.group(1))
        if val is not None:
            return val

    if candidatos:
        # se houver varios, prefere o menor > 0 que costuma ser o preco final,
        # mas evita pegar parcela muito pequena quando existe preco cheio.
        valores = [v for _, v, _ in candidatos]
        # heuristica: se existe valor "por" ja retornou; senao pega o ultimo valor
        # (comum "de R$ X por R$ Y" ou preco atual no fim) — mas tambem
        # comum vir so um preco. Ultimo eh mais seguro que primeiro nesse contexto.
        return candidatos[-1][1]
    return None


def _parse_brl(bruto):
    if bruto is None:
        return None
    s = str(bruto).strip()
    # formato BR: 1.697,30 ou 4.300 ou 1480 ou 99,90
    if "," in s and "." in s:
        # assume . milhar e , decimal
        s = s.replace(".", "").replace(",", ".")
    elif "," in s:
        # decimal BR
        s = s.replace(",", ".")
    elif "." in s:
        # pode ser milhar (1.299) ou decimal; se 3 digitos apos ponto => milhar
        partes = s.split(".")
        if len(partes) == 2 and len(partes[1]) == 3:
            s = s.replace(".", "")
        # senao deixa como decimal
    try:
        return float(s)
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


def tem_sinal_bug_explicito(texto):
    return contem_alguma(texto, CONFIG.get("palavras_bug_explicito", []))


def tem_item_alto_valor(texto):
    return contem_alguma(texto, CONFIG.get("palavras_alto_valor", []))


def eh_acessorio_barato(texto):
    t = normalizar(texto)
    acessorios = [
        "capa", "capinha", "película", "pelicula", "adesivo", "cabo", "suporte de parede",
        "controle remoto", "parafuso", "puxador", "dobradiça", "dobradica", "rodízio", "rodizio",
        "borracha", "filtro", "suporte", "case", "bumper", "pelicula",
    ]
    return any(a in t for a in acessorios)


def limpar_nome_produto(texto):
    """Remove assinaturas/hashtags/canais e tenta deixar nome do produto limpo."""
    if not texto:
        return ""
    t = str(texto)
    # remove urls
    t = re.sub(r"https?://\S+", " ", t)
    t = re.sub(r"t\.me/\S+", " ", t)
    # remove @mencoes e #hashtags
    t = re.sub(r"@[A-Za-z0-9_]+", " ", t)
    t = re.sub(r"#[A-Za-z0-9_À-ÿ]+", " ", t)
    # remove assinaturas comuns
    padroes_remove = [
        r"\bby\s+setup\s+perfeito\b",
        r"\bsetup\s+perfeito\b",
        r"\bgrupo\s+de\s+ofertas\b",
        r"\bcanal\s+de\s+ofertas\b",
        r"\bentre\s+no\s+grupo\b",
        r"\bsiga\s+o\s+canal\b",
        r"\bconfira\b.*$",
        r"\bclique\s+aqui\b.*$",
        r"\baproveite\b.*$",
        r"\bcupom\b\s*:?\s*[A-Z0-9_-]{3,30}\b",
        r"\buse\s+o\s+cupom\b.*$",
        r"\bresgate\s+o\s+cupom\b.*$",
    ]
    for p in padroes_remove:
        t = re.sub(p, " ", t, flags=re.IGNORECASE)
    # remove linhas que sao so preco
    linhas = []
    for ln in t.splitlines():
        ln2 = ln.strip(" -|•\t")
        if not ln2:
            continue
        if re.fullmatch(r"(?i)r\$\s*[0-9\.,]+", ln2):
            continue
        if re.fullmatch(r"[0-9\.,%xX ]+", ln2):
            continue
        linhas.append(ln2)
    t = " ".join(linhas) if linhas else t
    t = re.sub(r"\s+", " ", t).strip(" -|•")
    # corta tamanho
    if len(t) > 140:
        t = t[:137].rstrip() + "..."
    return t.strip() or "Oferta"


def extrair_cupom(texto):
    if not texto:
        return ""
    t = str(texto)
    # "Cupom: CODIGO" / "cupom CODIGO" / "Use o cupom: CODIGO"
    m = re.search(r"(?i)(?:cupom|use o cupom|c[oó]digo)\s*(?:de desconto)?\s*[:\-]?\s*([A-Z0-9][A-Z0-9_-]{2,30})", t)
    if m:
        cand = m.group(1).strip().upper()
        bloqueio = {"DE", "DO", "DA", "NO", "NA", "PARA", "COM", "SEM", "R", "RS"}
        if cand not in bloqueio and not cand.isdigit():
            return cand
    # as vezes vem entre crases/backticks
    m2 = re.search(r"`([A-Z0-9][A-Z0-9_-]{3,30})`", t)
    if m2:
        return m2.group(1).strip().upper()
    return ""


def extrair_link_cupom(texto):
    if not texto:
        return ""
    # procura link proximo de 'cupom'/'resgate'
    for m in re.finditer(r"https?://[^\s)>\"]+", str(texto)):
        url = m.group(0)
        # janela ao redor
        start = max(0, m.start() - 60)
        end = min(len(texto), m.end() + 20)
        ctx = normalizar(texto[start:end])
        if any(k in ctx for k in ["cupom", "resgate", "pegue", "ative"]):
            return url.rstrip(".,;)")
    return ""


def extrair_primeiro_link(texto):
    if not texto:
        return ""
    m = re.search(r"https?://[^\s)>\"]+", str(texto))
    if not m:
        return ""
    return m.group(0).rstrip(".,;)")


def limpar_url_produto(url):
    if not url:
        return ""
    url = str(url).strip()
    # remove lixo comum final
    url = url.rstrip(".,;)")
    return url


def mensagem_elegivel(texto):
    """Retorna (ok, preco, motivo, tipo)
    tipo in {bug, loq, notebook, None}
    """
    if not texto:
        return False, None, "vazio", None
    preco = extrair_preco(texto)
    t = str(texto)
    loq = eh_lenovo_loq(t)
    alto_valor = tem_item_alto_valor(t)
    bug_explicito = tem_sinal_bug_explicito(t)

    # REGRA 1: BUG (rigoroso)
    # - preco real entre R$1 e R$120 para item de alto valor (nao acessorio barato) OU
    # - texto contem explicitamente erro de preco/preco errado/bugou/bug de preco
    preco_bug = preco is not None and 1.0 <= preco <= 120.0
    if (preco_bug and alto_valor and not eh_acessorio_barato(t)) or bug_explicito:
        # se for so bug explicito mas sem ser produto relevante, ainda exige contexto minimo
        if bug_explicito and not (alto_valor or contem_palavra_chave_notebook(t)):
            # bug explicito em algo irrelevante: ignora
            pass
        else:
            # se preco_bug mas nao alto_valor, nao chama de bug
            if preco_bug and not alto_valor:
                pass
            elif bug_explicito or (preco_bug and alto_valor and not eh_acessorio_barato(t)):
                # para bug explicito, aceita se tem alto valor/notebook OU preco baixo
                if bug_explicito and not (alto_valor or contem_palavra_chave_notebook(t) or (preco is not None and preco <= 120)):
                    return False, preco, "bug_sem_contexto", None
                if preco is not None and preco > 120 and bug_explicito and (alto_valor or contem_palavra_chave_notebook(t)):
                    # bug explicito com preco > 120 ainda e BUG? prompt diz "OU se o texto contiver explicitamente..."
                    return True, preco, "bug_explicito", "bug"
                if preco_bug and alto_valor and not eh_acessorio_barato(t):
                    return True, preco, "bug_preco_baixo", "bug"
                if bug_explicito and (alto_valor or contem_palavra_chave_notebook(t)):
                    return True, preco, "bug_explicito", "bug"
                # fallback: se chegou aqui por bug_explicito puro sem preco e sem contexto, nao marca
                return False, preco, "bug_sem_contexto", None

    # REGRA 2: promocao normal notebook/LOQ (sem chamar de bug)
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


def enviar_telegram(texto=None, origem="", foto=None, caption=None):
    token = os.getenv("TELEGRAM_TOKEN", "").strip()
    chat_id = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    if not token or not chat_id:
        log.warning("TELEGRAM_TOKEN/TELEGRAM_CHAT_ID vazio; alerta nao enviado (%s)", origem)
        return False

    # preferir sendPhoto quando houver foto
    if foto:
        url = f"https://api.telegram.org/bot{token}/sendPhoto"
        payload = {
            "chat_id": chat_id,
            "photo": foto,
            "caption": (caption or texto or "")[:1024],
            "parse_mode": "HTML",
            "disable_notification": False,
        }
        try:
            r = requests.post(url, json=payload, timeout=20)
            if r.status_code == 200:
                data = r.json()
                if data.get("ok"):
                    log.info("Alerta enviado com foto (%s)", origem)
                    return True
            # fallback: tenta baixar e enviar como multipart
            try:
                img = requests.get(foto, timeout=15, headers={"User-Agent": "Mozilla/5.0"}).content
                if img and len(img) > 1000:
                    files = {"photo": ("foto.jpg", img, "image/jpeg")}
                    data = {
                        "chat_id": chat_id,
                        "caption": (caption or texto or "")[:1024],
                        "parse_mode": "HTML",
                    }
                    r2 = requests.post(f"https://api.telegram.org/bot{token}/sendPhoto", data=data, files=files, timeout=25)
                    if r2.status_code == 200 and r2.json().get("ok"):
                        log.info("Alerta enviado com foto upload (%s)", origem)
                        return True
            except Exception as e:
                log.warning("Fallback upload foto falhou (%s): %s", origem, e)
            log.warning("sendPhoto falhou (%s): %s", origem, (r.text or "")[:200])
            # cai para texto
        except Exception as e:
            log.warning("Erro sendPhoto (%s): %s", origem, e)

    # fallback texto
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    payload = {
        "chat_id": chat_id,
        "text": (texto or caption or "")[:4000],
        "parse_mode": "HTML",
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


def montar_alerta(texto, link, preco, origem, tipo=None, cupom=None, link_cupom=None, canal=None):
    nome = limpar_nome_produto(texto)
    if tipo == "bug":
        titulo = f"🚨 ⚠️ <b>BUG</b> ⚠️ {html.escape(nome)}"
    elif tipo == "loq":
        titulo = f"🔥 <b>LENOVO LOQ</b> | {html.escape(nome)}"
    else:
        titulo = f"💻 <b>NOTEBOOK</b> | {html.escape(nome)}"

    linhas = [titulo]
    if preco is not None:
        linhas.append(f"💰 <b>Preço Atual:</b> {formatar_preco(preco)}")
    else:
        linhas.append("💰 <b>Preço Atual:</b> ver no link")

    if cupom:
        linhas.append(f"🎟️ <b>Cupom:</b> <code>{html.escape(str(cupom).strip())}</code>")

    link_limpo = limpar_url_produto(link)
    if link_limpo:
        linhas.append(f"🔗 <b>Link:</b> {html.escape(link_limpo)}")

    if link_cupom:
        linhas.append(f"🎟️ <b>Resgatar Cupom:</b> {html.escape(limpar_url_produto(link_cupom))}")

    canal_nome = canal or origem or ""
    canal_nome = str(canal_nome).strip()
    if canal_nome.startswith("Telegram web @"):
        canal_nome = "@" + canal_nome.replace("Telegram web @", "", 1)
    elif canal_nome.startswith("Telegram @"):
        canal_nome = "@" + canal_nome.replace("Telegram @", "", 1)
    elif canal_nome.startswith("@"):
        pass
    else:
        # tenta extrair @
        m = re.search(r"@([A-Za-z0-9_]+)", str(origem))
        if m:
            canal_nome = "@" + m.group(1)
    if canal_nome and not canal_nome.startswith("@") and "Mercado Livre" not in canal_nome:
        canal_nome = "@" + canal_nome
    if canal_nome:
        linhas.append(f"📢 <b>Canal:</b> {html.escape(canal_nome)}")

    return "\n".join(linhas)


def formatar_alerta_telegram(texto, link, preco, origem, tipo=None, cupom=None, link_cupom=None, canal=None):
    return montar_alerta(texto, link, preco, origem, tipo=tipo, cupom=cupom, link_cupom=link_cupom, canal=canal)


# --------------------- MOTOR 1: TELEGRAM TEMPO REAL (MTProto) ---------------------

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
        log.warning("Motor Telegram MTProto desativado: API_ID/API_HASH vazios.")
        return
    if not session_str:
        log.warning("Motor Telegram MTProto desativado: TELETHON_SESSION vazio. Gere com gerar_sessao.py.")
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
                        canal = f"@{username}"
                    else:
                        titulo = getattr(chat, "title", "canal")
                        link = ""
                        origem = f"Telegram {titulo}"
                        canal = f"@{titulo}" if titulo else origem
                    # tenta pegar link externo do texto
                    link_ext = extrair_primeiro_link(texto)
                    link_cupom = extrair_link_cupom(texto)
                    link_final = link_cupom if (link_cupom and "cupom" in normalizar(texto[:50]).lower()) else (link_ext or link)
                    if link_cupom and link_cupom == link_final:
                        # se pegou cupom como link principal, tenta achar outro link produto
                        outros = [u.rstrip(".,;)") for u in re.findall(r"https?://[^\s)>\"]+", texto) if u.rstrip(".,;)") != link_cupom]
                        link_prod = outros[0] if outros else link
                    else:
                        link_prod = link_ext or link
                        # se houver link de cupom separado, mantem
                    cupom = extrair_cupom(texto)
                    chave = chave_msg("tg", f"{getattr(chat,'id','?')}:{msg.id}", texto)
                    if ja_enviado(chave):
                        return
                    alerta = formatar_alerta_telegram(texto, link_prod, preco, origem, tipo=tipo, cupom=cupom, link_cupom=link_cupom if link_cupom != link_prod else None, canal=canal)
                    # tenta foto
                    foto = None
                    try:
                        if msg.photo:
                            # telethon pode baixar; mas aqui e async handler sem salvar facil.
                            # fallback: sem foto direta por enquanto (MTProto desativado no ambiente atual)
                            foto = None
                    except Exception:
                        foto = None
                    enviar_telegram(caption=alerta, origem=origem, foto=foto)
                except Exception as e:
                    log.error("Erro no handler Telegram: %s", e)

            log.info("Motor Telegram MTProto em tempo real ATIVO.")
            await client.run_until_disconnected()
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.error("Motor Telegram MTProto caiu: %s. Reiniciando em 10s...", e)
            await asyncio.sleep(10)
        finally:
            try:
                if client:
                    await client.disconnect()
            except Exception:
                pass


# --------------------- MOTOR 2: MERCADO LIVRE (HTML) ---------------------

ML_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
    "Accept-Language": "pt-BR,pt;q=0.9,en-US;q=0.8,en;q=0.7",
    "Accept-Encoding": "gzip, deflate, br",
    "Referer": "https://www.mercadolivre.com.br/",
    "Connection": "keep-alive",
    "Upgrade-Insecure-Requests": "1",
    "Cache-Control": "max-age=0",
    "sec-ch-ua": '"Chromium";v="124", "Google Chrome";v="124", "Not-A.Brand";v="99"',
    "sec-ch-ua-mobile": "?0",
    "sec-ch-ua-platform": '"Windows"',
    "Sec-Fetch-Dest": "document",
    "Sec-Fetch-Mode": "navigate",
    "Sec-Fetch-Site": "same-origin",
    "Sec-Fetch-User": "?1",
}

ML_API_HEADERS = {
    "User-Agent": ML_HEADERS["User-Agent"],
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "pt-BR,pt;q=0.9,en-US;q=0.8,en;q=0.7",
    "Referer": "https://www.mercadolivre.com.br/",
    "Origin": "https://www.mercadolivre.com.br",
    "Connection": "keep-alive",
}

ML_URLS = [
    {
        "nome": "loq",
        "url": "https://lista.mercadolivre.com.br/notebook-lenovo-loq_OrderId_PRICE_NoIndex_True",
        "tipo": "loq",
    },
    {
        "nome": "notebooks",
        "url": "https://lista.mercadolivre.com.br/notebook_OrderId_PRICE_NoIndex_True",
        "tipo": "notebook",
    },
    {
        "nome": "ofertas",
        "url": "https://www.mercadolivre.com.br/ofertas",
        "tipo": "ofertas",
    },
]


def _parse_preco_container(container):
    frac = container.select_one(".andes-money-amount__fraction")
    if frac:
        inteiro = re.sub(r"\D", "", frac.get_text(" ", strip=True) or "")
        if inteiro:
            cents_el = container.select_one(".andes-money-amount__cents")
            centavos = re.sub(r"\D", "", (cents_el.get_text(" ", strip=True) if cents_el else "") or "")
            try:
                return float(f"{inteiro}.{centavos or '00'}")
            except Exception:
                pass
    txt = container.get_text(" ", strip=True)
    m = re.search(r"R\$\s*([0-9]{1,3}(?:\.[0-9]{3})+(?:,[0-9]{2})?|[0-9]+(?:,[0-9]{2})?)", txt)
    if m:
        bruto = m.group(1)
        return _parse_brl(bruto)
    return None


def _parse_preco_original_container(container):
    old = container.select_one("s .andes-money-amount__fraction, .andes-money-amount--previous .andes-money-amount__fraction, del .andes-money-amount__fraction")
    if old:
        inteiro = re.sub(r"\D", "", old.get_text(" ", strip=True) or "")
        if inteiro:
            cents_el = container.select_one("s .andes-money-amount__cents, .andes-money-amount--previous .andes-money-amount__cents, del .andes-money-amount__cents")
            centavos = re.sub(r"\D", "", (cents_el.get_text(" ", strip=True) if cents_el else "") or "")
            try:
                return float(f"{inteiro}.{centavos or '00'}")
            except Exception:
                pass
    return None


def extrair_itens_ml_html(html, origem_url=""):
    itens = []
    soup = BeautifulSoup(html or "", "html.parser")

    candidatos = []
    candidatos.extend(soup.select("li.ui-search-layout__item"))
    candidatos.extend(soup.select("div.poly-card"))
    candidatos.extend(soup.select("div.andes-card"))

    vistos_obj = set()
    uniq = []
    for c in candidatos:
        oid = id(c)
        if oid in vistos_obj:
            continue
        vistos_obj.add(oid)
        uniq.append(c)

    vistos = set()
    for card in uniq:
        try:
            a = card.select_one("a.poly-component__title") or card.select_one("h2 a") or card.select_one("a.ui-search-link") or card.select_one("a[href*='mercadolivre.com.br/']")
            if not a:
                continue
            titulo = a.get_text(" ", strip=True)
            href = (a.get("href") or "").strip()
            if not titulo or not href:
                continue
            href = href.split("#")[0]

            preco = _parse_preco_container(card)
            original = _parse_preco_original_container(card)
            img = card.select_one("img")
            foto = None
            if img:
                foto = img.get("data-src") or img.get("src")
                if foto and foto.startswith("data:"):
                    foto = None

            txt = card.get_text(" ", strip=True).lower()
            oficial = ("loja oficial" in txt) or ("por mercado livre" in txt) or ("vendido por mercado livre" in txt)

            m = re.search(r"(MLB-?\d+)", href.upper()) or re.search(r"(MLB\d+)", href.upper())
            item_id = m.group(1).replace("-", "") if m else hashlib.sha1((href + "|" + titulo).encode("utf-8", errors="ignore")).hexdigest()[:16]
            if item_id in vistos:
                continue
            vistos.add(item_id)

            itens.append({
                "id": item_id,
                "title": titulo,
                "price": preco,
                "original_price": original,
                "permalink": href,
                "official_store_id": 1 if oficial else None,
                "tags": ["official_store"] if oficial else [],
                "seller": {"seller_reputation": {}},
                "source_page": origem_url,
                "image": foto,
            })
        except Exception:
            continue
    return itens


def item_elegivel_ml(item, origem_tipo="notebook"):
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
        desc = None
        try:
            if original and original > preco:
                desc = ((original - preco) / original) * 100.0
        except Exception:
            desc = None

        tnorm = normalizar(titulo)
        bloqueios_bug = [
            "capa", "capinha", "película", "pelicula", "cabo", "controle remoto",
            "peça", "peca", "suporte", "puxador", "dobradiça", "dobradica",
            "rodízio", "rodizio", "borracha", "filtro", "adesivo",
        ]
        if any(b in tnorm for b in bloqueios_bug):
            return False, preco, None

        loq = eh_lenovo_loq(titulo)
        eh_notebook = contem_palavra_chave_notebook(titulo) or "notebook" in tnorm
        alto_valor = tem_item_alto_valor(titulo)

        preco_max_bug = float(CONFIG.get("bug_extremo_ml_preco_max", 120))
        bug_preco = 1.0 <= preco <= preco_max_bug
        if bug_preco and alto_valor and not eh_acessorio_barato(titulo):
            return True, preco, "bug"

        if eh_notebook and not contem_palavra_proibida(titulo):
            minimo = float(CONFIG.get("preco_minimo", 1))
            maximo = float(CONFIG.get("preco_maximo_loq", 4300) if loq else CONFIG.get("preco_maximo", 4000))
            if minimo <= preco <= maximo:
                return True, preco, ("loq" if loq else "notebook")

        return False, preco, None
    except Exception as e:
        log.debug("Erro avaliando item ML: %s", e)
        return False, None, None


def _buscar_ml_api_queries():
    consultas = [
        ("https://api.mercadolibre.com/sites/MLB/search?q=notebook+lenovo+loq&condition=new&sort=price_asc&limit=50", "loq"),
        ("https://api.mercadolibre.com/sites/MLB/search?category=MLB1652&condition=new&sort=price_asc&limit=50", "notebook"),
    ]
    itens = []
    for url, tipo in consultas:
        try:
            r = requests.get(url, headers=ML_API_HEADERS, timeout=20)
            if r.status_code != 200:
                log.warning("ML API HTTP %s em %s", r.status_code, tipo)
                continue
            data = r.json() if r.content else {}
            results = data.get("results", []) if isinstance(data, dict) else []
            log.info("ML API %s: %d item(ns)", tipo, len(results))
            for it in results:
                if not isinstance(it, dict):
                    continue
                itens.append({
                    "id": str(it.get("id") or ""),
                    "title": str(it.get("title") or "").strip(),
                    "price": it.get("price"),
                    "original_price": it.get("original_price"),
                    "permalink": str(it.get("permalink") or "").strip(),
                    "official_store_id": it.get("official_store_id"),
                    "tags": it.get("tags") or [],
                    "seller": it.get("seller") or {},
                    "fonte_tipo": tipo,
                    "image": it.get("thumbnail"),
                })
        except Exception as e:
            log.warning("Erro ML API %s: %s", tipo, e)
    return itens


def buscar_ml_html(max_por_fonte=40):
    resultados = []
    resultados.extend(_buscar_ml_api_queries())

    session = requests.Session()
    session.headers.update(ML_HEADERS)
    for fonte in ML_URLS:
        try:
            try:
                session.get("https://www.mercadolivre.com.br/", timeout=15)
            except Exception:
                pass
            r = session.get(fonte["url"], timeout=25)
            if r.status_code != 200:
                log.warning("ML HTML HTTP %s em %s", r.status_code, fonte["nome"])
                continue
            itens = extrair_itens_ml_html(r.text, fonte["url"])
            log.info("ML HTML %s: %d item(ns) extraido(s)", fonte["nome"], len(itens))
            for it in itens[:max_por_fonte]:
                it["fonte_tipo"] = fonte["tipo"]
                resultados.append(it)
            time.sleep(2)
        except Exception as e:
            log.warning("Erro buscando ML HTML %s: %s", fonte["nome"], e)
    uniq = {}
    for it in resultados:
        k = it.get("id") or it.get("permalink")
        if k and k not in uniq:
            uniq[k] = it
    return list(uniq.values())


def processar_e_enviar_ml(itens, limite_envio=None, origem_label="Busca manual /buscar-agora"):
    novos = 0
    enviados = []
    for item in itens:
        try:
            ok, preco, tipo = item_elegivel_ml(item, item.get("fonte_tipo", "notebook"))
            if not ok:
                continue
            titulo = str(item.get("title") or "").strip()
            item_id = str(item.get("id") or "")
            permalink = str(item.get("permalink") or "")
            chave = chave_msg("ml-html", item_id or permalink, titulo)
            if ja_enviado(chave):
                continue

            canal = "Mercado Livre"
            alerta = formatar_alerta_telegram(titulo, permalink, preco, f"{origem_label}", tipo=tipo, canal=canal)
            foto = item.get("image")
            if enviar_telegram(caption=alerta, origem=f"Mercado Livre {tipo}", foto=foto):
                novos += 1
                enviados.append({"titulo": titulo, "preco": preco, "tipo": tipo, "link": permalink})
                if limite_envio is not None and novos >= limite_envio:
                    break
        except Exception as e:
            log.debug("Erro processando item ML HTML: %s", e)
    return novos, enviados


# --------------------- MOTOR 3: TELEGRAM WEB PUBLICO (sem API_ID) ---------------------

TG_WEB_CANAIS = ["bugsepromos", "leedpromocoes", "sharkdaspromo", "ofertaperfeita"]


def extrair_foto_tg_web(wrap):
    # background-image:url('...')
    node = wrap.select_one(".tgme_widget_message_photo_wrap")
    if node:
        style = node.get("style") or ""
        m = re.search(r"background-image:url\('([^']+)'\)", style)
        if m:
            return m.group(1)
    img = wrap.select_one(".tgme_widget_message_photo_wrap img") or wrap.select_one("img.tgme_widget_message_photo") or wrap.select_one("a.tgme_widget_message_photo_wrap img")
    if img:
        src = img.get("src")
        if src and src.startswith("http"):
            return src
    # link preview image
    prev = wrap.select_one(".link_preview_image") or wrap.select_one(".tgme_widget_message_link_preview")
    if prev:
        style = prev.get("style") or ""
        m = re.search(r"background-image:url\('([^']+)'\)", style)
        if m:
            return m.group(1)
    og = wrap.select_one("i.link_preview_right_image") or wrap.select_one(".link_preview_right_image")
    if og:
        style = og.get("style") or ""
        m = re.search(r"background-image:url\('([^']+)'\)", style)
        if m:
            return m.group(1)
    return None


def buscar_telegram_web_publico(canais=None, limite_por_canal=40):
    canais = canais or TG_WEB_CANAIS
    encontrados = []
    session = requests.Session()
    session.headers.update({
        "User-Agent": ML_HEADERS["User-Agent"],
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "pt-BR,pt;q=0.9,en-US;q=0.8,en;q=0.7",
        "Referer": "https://telegram.org/",
    })
    for canal in canais:
        url = f"https://t.me/s/{canal}"
        try:
            r = session.get(url, timeout=20)
            if r.status_code != 200:
                log.warning("TG web HTTP %s em %s", r.status_code, canal)
                continue
            soup = BeautifulSoup(r.text, "html.parser")
            wraps = soup.select(".tgme_widget_message_wrap")
            count = 0
            for wrap in wraps[-limite_por_canal:]:
                try:
                    msg_node = wrap.select_one(".tgme_widget_message")
                    text_node = wrap.select_one(".tgme_widget_message_text")
                    if not text_node:
                        continue
                    texto = text_node.get_text("\n", strip=True)
                    if not texto:
                        continue
                    data_post = (msg_node.get("data-post") if msg_node else "") or ""
                    link_msg = f"https://t.me/{data_post}" if data_post else f"https://t.me/s/{canal}"
                    links_ext = []
                    for a in text_node.select("a[href]"):
                        href = (a.get("href") or "").strip()
                        if href.startswith("http") and not href.startswith("https://t.me/") and not href.startswith("https://telegram.me/"):
                            links_ext.append(href)
                    link_produto = links_ext[0] if links_ext else link_msg
                    link_cupom = extrair_link_cupom(texto)
                    # se o primeiro link for claramente de cupom e houver outro, separa
                    if link_cupom and link_produto == link_cupom and len(links_ext) > 1:
                        link_produto = links_ext[1]
                    foto = extrair_foto_tg_web(wrap)
                    encontrados.append({
                        "canal": canal,
                        "texto": texto,
                        "link": link_produto,
                        "link_cupom": (link_cupom if link_cupom and link_cupom != link_produto else ""),
                        "cupom": extrair_cupom(texto),
                        "id": data_post or hashlib.sha1(texto.encode("utf-8", errors="ignore")).hexdigest()[:16],
                        "foto": foto,
                    })
                    count += 1
                except Exception:
                    continue
            log.info("TG web %s: %d msg(s)", canal, count)
        except Exception as e:
            log.warning("Erro TG web %s: %s", canal, e)
    return encontrados


def processar_e_enviar_tg_web(itens, limite_envio=None):
    novos = 0
    enviados = []
    for item in itens:
        try:
            texto = item.get("texto") or ""
            ok, preco, motivo, tipo = mensagem_elegivel(texto)
            if not ok:
                continue
            canal = item.get("canal", "telegram")
            link = item.get("link") or ""
            chave = chave_msg("tgweb", item.get("id", ""), texto)
            if ja_enviado(chave):
                continue
            origem = f"Telegram web @{canal}"
            alerta = formatar_alerta_telegram(
                texto, link, preco, origem, tipo=tipo,
                cupom=item.get("cupom"), link_cupom=item.get("link_cupom"), canal=f"@{canal}"
            )
            if enviar_telegram(caption=alerta, origem=origem, foto=item.get("foto")):
                novos += 1
                enviados.append({"canal": canal, "preco": preco, "tipo": tipo, "link": link, "trecho": limpar_nome_produto(texto)[:140]})
                if limite_envio is not None and novos >= limite_envio:
                    break
        except Exception as e:
            log.debug("Erro processando TG web: %s", e)
    return novos, enviados


def motor_telegram_web():
    log.info("Motor Telegram Web ATIVO (poll 15s, canais=%s).", ",".join(TG_WEB_CANAIS))
    while True:
        try:
            itens = buscar_telegram_web_publico()
            novos, _ = processar_e_enviar_tg_web(itens, limite_envio=None)
            if novos:
                log.info("TG web: %d alerta(s) novo(s)", novos)
            else:
                log.info("TG web: ciclo sem alertas novos (extraidos=%d)", len(itens))
        except Exception as e:
            log.error("Erro motor Telegram web: %s", e)
        time.sleep(15)


@app.get("/buscar-agora")
def buscar_agora():
    try:
        itens_tg = buscar_telegram_web_publico()
        novos_tg, enviados_tg = processar_e_enviar_tg_web(itens_tg, limite_envio=3)

        itens_ml = []
        novos_ml = 0
        enviados_ml = []
        try:
            itens_ml = buscar_ml_html(max_por_fonte=30)
            limite_restante = max(0, 3 - novos_tg)
            if limite_restante > 0:
                novos_ml, enviados_ml = processar_e_enviar_ml(itens_ml, limite_envio=limite_restante, origem_label="Busca manual /buscar-agora")
        except Exception as e:
            log.warning("ML na busca manual falhou: %s", e)

        return {
            "ok": True,
            "telegram_web_extraidos": len(itens_tg),
            "telegram_web_enviados": novos_tg,
            "telegram_web_ofertas": enviados_tg,
            "ml_extraidos": len(itens_ml),
            "ml_enviados": novos_ml,
            "ml_ofertas": enviados_ml,
            "obs": "Busca imediata TG web + ML executada.",
        }, 200
    except Exception as e:
        log.error("Erro em /buscar-agora: %s", e)
        return {"ok": False, "erro": str(e)}, 500


def motor_mercadolivre():
    log.info("Motor Mercado Livre ATIVO (HTML, poll 60s).")
    while True:
        try:
            itens = buscar_ml_html(max_por_fonte=30)
            novos, _ = processar_e_enviar_ml(itens, limite_envio=None, origem_label="Mercado Livre (HTML)")
            if novos:
                log.info("ML HTML: %d alerta(s) novo(s)", novos)
            else:
                log.info("ML HTML: ciclo sem alertas novos (extraidos=%d)", len(itens))
        except Exception as e:
            log.error("Erro motor Mercado Livre HTML: %s", e)
        time.sleep(60)


# --------------------- BOOT ---------------------

def iniciar_motores():
    t = threading.Thread(target=motor_mercadolivre, name="motor-ml", daemon=True)
    t.start()

    t_web = threading.Thread(target=motor_telegram_web, name="motor-tg-web", daemon=True)
    t_web.start()

    def run_tg():
        try:
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
            loop.run_until_complete(motor_telegram())
        except Exception as e:
            log.error("Thread Telegram MTProto morreu: %s", e)

    t2 = threading.Thread(target=run_tg, name="motor-telegram", daemon=True)
    t2.start()
    log.info("Motores iniciados (ML HTML + TG web + TG MTProto).")


if __name__ == "__main__":
    try:
        iniciar_motores()
        port = int(os.getenv("PORT", "8080"))
        app.run(host="0.0.0.0", port=port, debug=False, use_reloader=False)
    except Exception as e:
        log.error("Falha fatal no boot: %s", e)
        while True:
            time.sleep(60)
