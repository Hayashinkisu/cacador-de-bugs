# =====================================================================
# REGRA ABSOLUTA E INVIOLÁVEL DE DESIGN:
# O design, o texto, os emojis, a estrutura e os 7 botões do painel /comandos
# estão aprovados e NUNCA devem ser alterados por iniciativa própria.
# O agente SOMENTE poderá alterar quando o usuário escrever expressamente.
# Padrão exato dos botões:
#   Linha 1: 🔔 Monitorar Produto | 🚨 Só Quando For Bug
#   Linha 2: 🚫 Bloquear Até Valor | ⛔ Bloquear Total
#   Linha 3: 🔎 Varredura Agora | ⚡ Pesquisar Só Bugs
#   Linha 4: 🗑 Limpar Todos os Filtros
# A única mudança automática permitida entre entregas é a versão (v7.1, v8.0...).
# =====================================================================

import asyncio
import collections
import concurrent.futures
import contextlib
import hashlib
import io
import html
import json
import logging
import os
import re
import socket
import threading
import time
import unicodedata
import uuid
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo
from urllib.parse import parse_qsl, quote, unquote, urlencode, urljoin, urlparse

import requests
from bs4 import BeautifulSoup
from dotenv import load_dotenv
from flask import Flask

load_dotenv()

BASE_DIR = Path(__file__).resolve().parent
CONFIG_PATH = BASE_DIR / "config.json"

BOT_VERSION = "v9.5"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("cacador-de-bugs")
log.info(f"Bot {BOT_VERSION} iniciado - servico Render ativo")

app = Flask(__name__)
ENVIADOS = set()
ENVIADOS_LOCK = threading.Lock()
ALERTADOS_PATH = BASE_DIR / "alertados.json"

PRODUTOS_PATH = BASE_DIR / "produtos_enviados.json"
HISTORICO_ENVIADOS_PATH = BASE_DIR / "historico_enviados.json"
ENVIADOS_HOJE_PATH = BASE_DIR / "enviados_hoje.json"
_ENVIADOS_HOJE = {}
_ENVIADOS_HOJE_LOCK = threading.RLock()
_ULTIMO_ENVIO_TG_TS = [0.0]
_RATE_LIMIT_ENVIO_SEGUNDOS = 3.0
PRODUTOS_ENVIADOS = {}
PRODUTOS_LOCK = threading.Lock()
_HISTORICO_LOCK = threading.Lock()
_J_HISTORICO_LOCK = _HISTORICO_LOCK
def _carregar_backup_arquivo_local():
    """Carrega os filtros do backup local na inicialização."""
    try:
        caminho = BASE_DIR.parent / "REATOR" / "filtros_ativos_backup.json"
        if not caminho.exists():
            return
        dados = json.loads(caminho.read_text(encoding="utf-8"))
        with FILTROS_LOCK:
            escopo = FILTROS_DINAMICOS
            if "bloqueados_total" in dados:
                escopo["bloqueados_total"] = dados["bloqueados_total"]
            if "bloqueados_ate" in dados:
                escopo["bloqueados_ate"] = dados["bloqueados_ate"]
            if "bloqueados_acima" in dados:
                escopo["bloqueados_acima"] = dados["bloqueados_acima"]
            if "travas_so_bug" in dados:
                escopo["travas_so_bug"] = dados["travas_so_bug"]
        log.info("Backup de filtros carregado do arquivo local.")
    except Exception as e:
        log.warning("Falha ao carregar backup de filtros do arquivo local: %s", e)


BOOT_TIME = datetime.now(timezone.utc)  # Timestamp exato de inicializacao do servidor
MAX_IDADE_MENSAGEM_SEGUNDOS = 30 * 60  # Descarta mensagens com mais de 30 minutos
TERMOS_CANAIS_BANIDOS = ("economister",)
_TZ_BR = ZoneInfo("America/Sao_Paulo")
_ENVIADOS_DIA = datetime.now(_TZ_BR).strftime("%Y-%m-%d")
_BUSCA_INTERNET_LOCK = threading.Lock()
_BUSCA_INTERNET_CONTAGEM = {
    "ML": 0, "KaBuM": 0, "Pelando": 0, "Gatry": 0, "Promobit": 0, "Hardmob": 0,
}


def _hoje_br():
    return datetime.now(_TZ_BR).strftime("%Y-%m-%d")


def _dia_br_de_ts(ts=None):
    try:
        dt = datetime.fromtimestamp(float(ts), tz=timezone.utc) if ts is not None else datetime.now(timezone.utc)
    except Exception:
        dt = datetime.now(timezone.utc)
    return dt.astimezone(_TZ_BR).strftime("%Y-%m-%d")


def _timestamp_e_hoje(ts):
    try:
        return _dia_br_de_ts(ts) == _hoje_br()
    except Exception:
        return False


def _registrar_busca_internet(fonte, quantidade):
    chave = str(fonte or "").strip()
    if chave not in _BUSCA_INTERNET_CONTAGEM:
        return
    try:
        total = int(quantidade or 0)
    except (TypeError, ValueError):
        total = 0
    with _BUSCA_INTERNET_LOCK:
        _BUSCA_INTERNET_CONTAGEM[chave] = max(0, total)


def _log_busca_internet():
    with _BUSCA_INTERNET_LOCK:
        c = dict(_BUSCA_INTERNET_CONTAGEM)
    log.info(
        "[BUSCA INTERNET] ML: %d | KaBuM: %d | Pelando: %d | Gatry: %d | Promobit: %d | Hardmob: %d",
        c.get("ML", 0), c.get("KaBuM", 0), c.get("Pelando", 0),
        c.get("Gatry", 0), c.get("Promobit", 0), c.get("Hardmob", 0),
    )


def _esta_canal_banido(*valores):
    for v in valores:
        if not v:
            continue
        s = unicodedata.normalize("NFKD", str(v).lower())
        s = "".join(c for c in s if not unicodedata.combining(c))
        if any(t in s for t in TERMOS_CANAIS_BANIDOS):
            return True
    return False


TERMOS_PAGINA_INDISPONIVEL = (
    "indisponível",
    "indisponivel",
    "esgotado",
    "não está mais disponível",
    "nao esta mais disponivel",
    "fora de estoque",
)
SENT_CATALOG_PATH = BASE_DIR / "sent_catalog.json"
_TG_SENT_LOCK = threading.Lock()
_TG_SENT_CATALOG = {}
_TG_HYDRATED_AT = {}
_TG_HYDRATE_TTL = 60.0
_TG_SEND_DECISION_LOCK = threading.RLock()
_TG_SEND_ASYNC_LOCK = None
_TG_SEND_ASYNC_LOCK_CRIACAO = threading.Lock()
_TG_DEDUP_ASYNC_LOCK = None
_TG_DEDUP_ASYNC_LOCK_CRIACAO = threading.Lock()
JANELA_PRODUTO_SEGUNDOS = 12 * 60 * 60
QUEDA_MINIMA_PRODUTO = 5.0
MAX_PRODUTOS_MEMORIA = 3000
_PALAVRAS_GENERICAS_ASSINATURA = {
    "a", "o", "as", "os", "e", "ou",
    "de", "da", "do", "das", "dos", "em", "no", "na", "nos", "nas",
    "com", "sem", "para", "pra", "por", "ao", "aos",
    "r", "rs", "reais", "real",
    "notebook", "notebooks", "gamer", "gaming", "smart", "tv", "televisor", "televisao",
    "preco", "valor", "promo", "promocao", "oferta", "ofertas", "cupom", "cupons",
    "desconto", "descontos", "frete", "gratis", "link", "produto", "clique", "aqui",
    "aproveite", "confira", "corra", "agora", "hoje", "apenas", "somente",
    "unidade", "unidades", "limitado", "limitada", "estoque", "dura", "durar",
    "enquanto", "original", "lacrado", "novo", "nova", "lancamento", "imperdivel",
    "ultima", "ultimas", "barato", "barata", "melhor", "melhores", "mais", "menos",
    "off", "top", "the", "and", "with",
}
_PRODUTOS_ASYNC_LOCK = None
TELEGRAM_CHAT_ID_NOTEBOOKS_PADRAO = "-5394310388"
HISTORICO_MENSAGENS_TG = collections.deque(maxlen=2000)
HISTORICO_TG_LOCK = threading.Lock()
_BACKUP_LOCK = threading.Lock()
PENDING_REPLIES = {}
PENDING_REPLIES_LOCK = threading.Lock()
PENDING_LAST_CHAT = {}
MONITOR_SESSOES = {}
MONITOR_SESSOES_LOCK = threading.Lock()
CACHE_BUSCAS_MONITORAMENTO = {}
CACHE_BUSCAS_LOCK = threading.Lock()
_CALLBACK_COOLDOWN = {}
_CALLBACK_COOLDOWN_LOCK = threading.Lock()
_CALLBACK_COOLDOWN_SEGUNDOS = 8.0
_CALLBACK_IDS_PROCESSADOS = collections.deque(maxlen=3000)
_CALLBACK_IDS_SET = set()
_CALLBACK_IDS_LOCK = threading.Lock()
_AUTO_SCAN_LOCK = threading.Lock()
_auto_scan_running = False
_MANUAL_SCAN_GLOBAL_LOCK = threading.Lock()
_manual_scan_started_at = None
_MANUAL_SCAN_TTL_SEGUNDOS = 30.0
_MANUAL_SCAN_ULTIMO_FIM = [0.0]
_MANUAL_SCAN_COOLDOWN_GLOBAL_SEGUNDOS = 8.0
_TELETHON_IO_LOCK = None
_TELETHON_IO_LOCK_CRIACAO = threading.Lock()
_TELETHON_IO_TIMEOUT_SEGUNDOS = 90
_WATCHDOG_INTERVALO_SEGUNDOS = 15

# --------------------- TELEMETRIA v7.2-TURBO ---------------------
CICLO_VARREDURA_SEGUNDOS = 8
VARREDURA_COOLDOWN_SEGUNDOS = 10
VARREDURA_MAX_ENVIOS = 10
VARREDURA_MANUAL_MAX_ENVIOS = None
VARREDURA_MANUAL_JANELA_SEGUNDOS = 2 * 60 * 60
VARREDURA_MANUAL_LIMITE_CANAL = 50
VARREDURA_MANUAL_MAX_POR_FONTE = 40
VARREDURA_AUTO_JANELA_MINUTOS = 20
VARREDURA_AUTO_LIMITE_CANAL = 25
INTERVALO_ENVIO_VARREDURA_SEGUNDOS = 0.8
RENDER_KEEPALIVE_INTERVALO_SEGUNDOS = 240
_TELEMETRIA_V6_LOCK = threading.Lock()
_TELEMETRIA_V6 = {
    "ultimo_ciclo_ts": 0.0,
    "telethon_status": "reconectando",
    "ultima_oferta_analisada_titulo": "—",
    "ultima_oferta_analisada_hora": "—",
    "ultima_oferta_postada_titulo": "—",
    "ultima_oferta_postada_hora": "—",
}
_VARREDURA_COOLDOWN = {}
_VARREDURA_COOLDOWN_LOCK = threading.Lock()
_TELETHON_RUNTIME_LOCK = threading.Lock()
_TELETHON_RUNTIME = {"loop": None, "client": None, "entidades": []}
_CONTA_LOGADA_ID = None
_KEEPALIVE_THREAD_INICIADA = False
_KEEPALIVE_LOCK = threading.Lock()


def _agora_hora_telemetria():
    return time.strftime("%H:%M:%S", time.localtime())


def _limpar_texto_telemetria(texto, limite=95):
    bruto = html.unescape(re.sub(r"<[^>]+>", " ", str(texto or "")))
    linhas = [re.sub(r"\s+", " ", ln).strip() for ln in bruto.splitlines()]
    linhas = [ln for ln in linhas if ln]
    candidatas = [
        ln for ln in linhas
        if not ln.startswith(("⚡", "🚨", "💻", "🔔", "📉", "✅", "❌", "⚠️", "🤖", "⏱️", "📡", "🔎", "📤", "•"))
    ]
    titulo = candidatas[0] if candidatas else (linhas[0] if linhas else "")
    return (titulo or "—")[:limite]


def _registrar_oferta_analisada_telemetria(titulo):
    with _TELEMETRIA_V6_LOCK:
        _TELEMETRIA_V6["ultima_oferta_analisada_titulo"] = _limpar_texto_telemetria(titulo)
        _TELEMETRIA_V6["ultima_oferta_analisada_hora"] = _agora_hora_telemetria()


def _registrar_oferta_postada_telemetria(caption_ou_texto):
    with _TELEMETRIA_V6_LOCK:
        _TELEMETRIA_V6["ultima_oferta_postada_titulo"] = _limpar_texto_telemetria(caption_ou_texto)
        _TELEMETRIA_V6["ultima_oferta_postada_hora"] = _agora_hora_telemetria()


def _definir_telemetria_v6(**campos):
    with _TELEMETRIA_V6_LOCK:
        _TELEMETRIA_V6.update(campos)


def _definir_status_telethon(status):
    _definir_telemetria_v6(telethon_status=str(status or "reconectando"))


def montar_status_v6():
    with _TELEMETRIA_V6_LOCK:
        dados = dict(_TELEMETRIA_V6)
    ts_ciclo = float(dados.get("ultimo_ciclo_ts") or 0)
    segundos = max(0, int(time.time() - ts_ciclo)) if ts_ciclo else 0
    status_tg = "🟢 Conectado" if dados.get("telethon_status") == "conectado" else "🟡 Reconectando"
    titulo_analisada = html.escape(str(dados.get("ultima_oferta_analisada_titulo") or "—"))
    hora_analisada = html.escape(str(dados.get("ultima_oferta_analisada_hora") or "—"))
    titulo_postada = html.escape(str(dados.get("ultima_oferta_postada_titulo") or "—"))
    hora_postada = html.escape(str(dados.get("ultima_oferta_postada_hora") or "—"))
    return (
        f"🤖 <b>Bot Online — Versão {BOT_VERSION} Ativa!</b>\n"
        f"⏱️ Ciclo automático: a cada <b>{CICLO_VARREDURA_SEGUNDOS}s</b> "
        f"(última execução há {segundos}s)\n"
        f"📡 Listener Canais (Telethon): {status_tg}\n"
        f"🔎 Última oferta analisada: {titulo_analisada} ({hora_analisada})\n"
        f"📤 Última oferta postada: {titulo_postada} ({hora_postada})"
    )


def chat_id_notebooks_vip():
    return os.getenv("TELEGRAM_CHAT_ID_NOTEBOOKS", "").strip() or TELEGRAM_CHAT_ID_NOTEBOOKS_PADRAO


def _normalizar_chat_id(chat_id):
    if chat_id is None:
        return ""
    s = str(chat_id).strip()
    if not s or not re.fullmatch(r"-?\d+", s):
        return ""
    try:
        n = int(s)
    except (TypeError, ValueError):
        return ""
    if n == 0:
        return ""
    return str(n)


def _ids_principais_telegram():
    ids = set()
    for raw in (os.getenv("TELEGRAM_CHAT_ID", "").strip(), chat_id_notebooks_vip()):
        cid = _normalizar_chat_id(raw)
        if cid:
            ids.add(cid)
    return ids


def _eh_id_principal_telegram(chat_id):
    cid = _normalizar_chat_id(chat_id)
    if not cid:
        return False
    try:
        n = abs(int(cid))
    except (TypeError, ValueError):
        return False
    for principal in _ids_principais_telegram():
        try:
            if abs(int(principal)) == n:
                return True
        except (TypeError, ValueError):
            continue
    return False


def _grupos_ativos_telegram():
    estado = globals().get("FILTROS_DINAMICOS")
    if not isinstance(estado, dict):
        return []
    lock = globals().get("FILTROS_LOCK")
    if lock is not None:
        with lock:
            brutos = list(estado.get("grupos_ativos") or [])
    else:
        brutos = list(estado.get("grupos_ativos") or [])
    saida = []
    for bruto in brutos:
        cid = _normalizar_chat_id(bruto)
        if cid and not _eh_id_principal_telegram(cid) and cid not in saida:
            saida.append(cid)
    return saida


def _ids_env_destino():
    brutos = []
    for chave in ("TELEGRAM_CHAT_ID", "TELEGRAM_CHAT_ID_NOTEBOOKS", "DESTINO_CHAT_IDS"):
        brutos.extend(re.split(r"[,;\s]+", os.getenv(chave, "").strip() or ""))
    ids = []
    for raw in brutos:
        cid = _normalizar_chat_id(raw)
        if cid:
            ids.append(cid)
    return ids


def ids_chats_destino_telegram():
    ids = set()
    for raw in (
        os.getenv("TELEGRAM_CHAT_ID", "").strip(),
        chat_id_notebooks_vip(),
        *_ids_env_destino(),
        *_grupos_ativos_telegram(),
    ):
        if not raw:
            continue
        cid = _normalizar_chat_id(raw)
        if not cid:
            continue
        n = abs(int(cid))
        ids.add(n)
        ids.add(-n)
    return ids


_NAMES_DESTINO_BLOQUEADOS = {
    "promos", "promos doida", "promos doidas", "promosdoida", "promosdoidas",
    "promo", "promos ofertas", "promos e ofertas",
}


def _nome_eh_destino_bot(*valores):
    """Detecta chats/grupos que sao os proprios destinos do bot (ex.: Promos / Promos doida / @Promos)."""
    for v in valores:
        if not v:
            continue
        s = _sem_acentos(str(v)).lower()
        s = s.replace("@", " ").replace("_", " ")
        s = re.sub(r"https?://t\.me/(?:s/)?", " ", s)
        s = re.sub(r"[^a-z0-9]+", " ", s).strip()
        if not s:
            continue
        if s in _NAMES_DESTINO_BLOQUEADOS:
            return True
        if re.fullmatch(r"promos(?: doidas?)?(?:\s+\d+)?", s):
            return True
    return False


_MARCADORES_MENSAGEM_PROPRIA = (
    "oferta encontrada", "preco no link", "fonte:", "(canal:",
    "backup_filtros_dinamicos", "alerta prioritario",
)


def _eh_mensagem_propria_bot(texto):
    t = normalizar(str(texto or ""))
    if not t:
        return False
    return any(m in t for m in _MARCADORES_MENSAGEM_PROPRIA)


def chat_id_esta_em_destinos(chat_id, ids=None):
    if chat_id is None:
        return False
    ids = ids if ids is not None else ids_chats_destino_telegram()
    try:
        n = abs(int(str(chat_id).strip()))
    except (TypeError, ValueError):
        return False
    return n in ids or -n in ids


def _carregar_alertados():
    try:
        if ALERTADOS_PATH.exists():
            data = json.loads(ALERTADOS_PATH.read_text(encoding="utf-8"))
            if (
                isinstance(data, dict)
                and data.get("data") == _hoje_br()
                and isinstance(data.get("ids"), list)
            ):
                return set(str(x) for x in data.get("ids") if x)
    except Exception as e:
        log.warning("Falha ao ler alertados.json: %s", e)
    return set()


def _salvar_alertados():
    global _ENVIADOS_DIA
    try:
        hoje = _hoje_br()
        with ENVIADOS_LOCK:
            if _ENVIADOS_DIA != hoje:
                ENVIADOS.clear()
                _ENVIADOS_DIA = hoje
            data = sorted(list(ENVIADOS))[-5000:]
        ALERTADOS_PATH.write_text(
            json.dumps({"data": hoje, "ids": data}, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
    except Exception as e:
        log.warning("Falha ao salvar alertados.json: %s", e)


def _carregar_historico_enviados():
    """Carrega histórico de enviados normalizados com validade de 24h."""
    global _HISTORICO_DATA_INVALIDA
    try:
        if not HISTORICO_ENVIADOS_PATH.exists():
            return {}
        with _HISTORICO_LOCK:
            data = json.loads(HISTORICO_ENVIADOS_PATH.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            return {}
        hoje = _hoje_br()
        saida = {}
        for chave, ts in data.items():
            try:
                ts_f = float(ts)
            except (TypeError, ValueError):
                continue
            if _dia_br_de_ts(ts_f) == hoje:
                saida[chave] = ts_f
        if len(saida) < len(data):
            _salvar_historico_enviados(saida)
        return saida
    except Exception as e:
        log.warning("Falha ao carregar historico_enviados.json: %s", e)
        return {}


def _salvar_historico_enviados(data):
    try:
        HISTORICO_ENVIADOS_PATH.write_text(
            json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8"
        )
    except Exception as e:
        log.warning("Falha ao salvar historico_enviados.json: %s", e)


def _gerar_chave_canonica(titulo, preco):
    """Gera chave canônica para deduplicação blindada.
    Formato: titulo_sem_acentos_minusculas_stopwords|preço_inteiro
    Ex: light_bar_led_monitor|20
    """
    stop_words = {
        "a", "o", "as", "os", "e", "ou", "de", "da", "do", "das", "dos",
        "em", "no", "na", "nos", "nas", "para", "com", "por", "sobre",
    }
    tokens = normalizar(titulo).split()
    significativas = [t for t in tokens if t not in stop_words and len(t) >= 3]
    # Pega as 4 primeiras palavras significativas
    sig = significativas[:4]
    # Extrai preço inteiro
    try:
        p_num = float(preco) if isinstance(preco, (int, float)) else (_parse_brl(preco) or 0.0)
    except Exception:
        p_num = 0.0
    preco_str = str(int(round(p_num)))
    return f"{'_'.join(sig)}|{preco_str}"


# --- TRAVAS & BLOQUEIOS v8.9 ---
# Limites de preço por categoria (modo Só Bug)
PRECO_MAX_AR_CONDICIONADO = 650.0
PRECO_MAX_PLACA_MAE = 220.0

# Sinônimos para categorias restritas em modo Só Bug (sem acentos/minúsculas)
SINONIMOS_PLACA_MAE_SO_BUG = {
    "placa mae", "motherboard", "b450", "b550", "b650", "b850", "a520",
    "h610", "b760", "z790", "am4", "am5", "lga 1700", "lga 1851",
}

SINONIMOS_AR_CONDICIONADO_SO_BUG = {
    "ar condicionado", "split", "inverter", "btus", "maxcomfort",
}

SINONIMOS_BRINQUEDO_SO_BUG = {
    "brinquedo", "brinquedos", "mini moto", "moto eletrica infantil",
    "triciclo infantil", "carrinho eletrico", "boneco", "boneca", "lego",
    "hot wheels", "nerf", "funko", "hasbro", "mattel", "barbie", "pelucia",
    "playmobil", "pista infantil", "jogo de tabuleiro",
    "skatenet", "patinete", "skate", "patins", "roller", "bicicleta infantil",
    "hoverboard", "velocipede", "gangorra", "escorregador", "piscina infantil",
    "barraca infantil",
}

SINONIMOS_PROCESSADOR_SO_BUG = {
    "processador", "cpu", "ryzen", "intel core", "core i3", "core i5",
    "core i7", "core i9", "core ultra", "xeon",
}

# Termos religiosos (BLOQUEIO 100%, sem excecao)
SINONIMOS_RELIGIOSO_SO_BUG = {
    "biblia", "bíblia", "devocional", "mulheres com deus", "jesus", "deus",
    "evangelico", "evangélico", "cristao", "cristão", "catolico", "católico",
    "oração", "oração", "salmos", "evangelho", "igreja", "pastor", "espirita",
    "espírita", "santo", "santa", "fe ", "fé ", "365 dias de fe", "365 dias de fé",
}

# Termos de livro (deteccao por ISBN e termos conhecidos)
SINONIMOS_LIVRO_SO_BUG = {
    "livro", "diario de anne frank", "harry potter", "senhor dos aneis",
    "pequeno principe", "capa dura", "brochura", "paginas", "páginas",
    "editora", "principis", "companhiadasletras", "intrinseca", "sextante",
    "rocco", "harpercollins", "darkside", "manga ", "mangá", "hq ", "quadrinhos",
    "romance", "literatura", "box livros",
}

# Termos de cafe / cafeteira
SINONIMOS_CAFE_SO_BUG = {
    "cafe", "café", "cafeteira", "3 coracoes", "3 corações", "pilao", "pilão",
    "melitta", "nescafe", "nescafé", "dolce gusto", "lor ", "l'or", "orfeu",
    "baggio", "cappuccino", "capsula de cafe", "cafe soluvel", "cafe torrado",
}


def _normalizar_para_termos_so_bug(texto):
    """Normaliza texto para matching de sinônimos em modo Só Bug (sem acentos, minúsculas)."""
    t = str(texto or "").lower()
    # remove acentos
    rep = str.maketrans("áàâãéêíóôõúüç", "aaaaeeiooouuc")
    t = t.translate(rep)
    t = "".join(c for c in unicodedata.normalize("NFKD", t) if not unicodedata.combining(c))
    t = re.sub(r"[^a-z0-9]+", " ", t)
    return re.sub(r"\s+", " ", t).strip()


def _categoria_para_so_bug(texto):
    """Verifica se o produto pertence a uma categoria restrita em modo So Bug.
    Retorna (categoria, nome_encontrado) ou None.
    """
    t = _normalizar_para_termos_so_bug(texto)
    if not t:
        return None
    t_compacto = re.sub(r'[^a-z0-9]', '', t)

    def _bate_sinonimos(lista):
        for sinonimo in lista:
            tn = _normalizar_para_termos_so_bug(sinonimo)
            if not tn:
                continue
            if tn in t:
                return sinonimo
            tn_compacto = re.sub(r'[^a-z0-9]', '', tn)
            if len(tn_compacto) >= 4 and tn_compacto in t_compacto:
                return sinonimo
        return None

    achou = _bate_sinonimos(SINONIMOS_PLACA_MAE_SO_BUG)
    if achou:
        return "placa_mae", achou
    achou = _bate_sinonimos(SINONIMOS_AR_CONDICIONADO_SO_BUG)
    if achou:
        return "ar_condicionado", achou
    achou = _bate_sinonimos(SINONIMOS_BRINQUEDO_SO_BUG)
    if achou:
        return "brinquedo", achou
    achou = _bate_sinonimos(SINONIMOS_PROCESSADOR_SO_BUG)
    if achou:
        return "processador", achou
    achou = _bate_sinonimos(SINONIMOS_RELIGIOSO_SO_BUG)
    if achou:
        return "religioso", achou
    achou = _bate_sinonimos(SINONIMOS_LIVRO_SO_BUG)
    if achou:
        return "livro", achou
    achou = _bate_sinonimos(SINONIMOS_CAFE_SO_BUG)
    if achou:
        return "cafe", achou

    return None

def _titulo_eh_livro(texto):
    """Verifica se o titulo eh de livro, reconhecendo termos conhecidos sem a palavra 'livro'."""
    t = _normalizar_para_termos(texto)
    compacto = _compactar_para_trava(t)
    termos_livro = (
        "livro", "devocional", "biblia", "diario de anne frank",
        "harry potter", "senhor dos aneis", "pequeno principe", "capa dura", "editora", "principis",
        "companhiadasletras", "intrinseca", "sextante", "rocco", "harpercollins",
        "darkside", "manga", "hq", "quadrinhos",
    )
    for termo in termos_livro:
        tn = _normalizar_para_termos(termo)
        if not tn:
            continue
        if re.search(r"(?<![a-z0-9])" + re.escape(tn) + r"(?:s|es)?(?![a-z0-9])", t):
            return True
        tn_compacto = _compactar_para_trava(tn)
        if len(tn_compacto) >= 4 and tn_compacto in compacto:
            return True
    return False

def _titulo_eh_cafe(texto):
    """Verifica se o titulo eh de cafe, reconhecendo marcas e termos de cafe."""
    t = _normalizar_para_termos(texto)
    compacto = _compactar_para_trava(t)
    termos_cafe = (
        "cafe", "cafeteira", "3 coracoes", "pilao", "melitta",
        "nescafe", "dolce gusto", "lor", "orfeu", "baggio", "cappuccino",
        "capsula de cafe", "cafe soluvel", "cafe torrado",
    )
    for termo in termos_cafe:
        tn = _normalizar_para_termos(termo)
        if not tn:
            continue
        if re.search(r"(?<![a-z0-9])" + re.escape(tn) + r"(?:s|es)?(?![a-z0-9])", t):
            return True
        tn_compacto = _compactar_para_trava(tn)
        if len(tn_compacto) >= 4 and tn_compacto in compacto:
            return True
    return False

def _titulo_eh_cafe_sem_preco_normal(texto):
    """Verifica se eh café sem preço normal (bloquear preço normal como R$ 20,61)."""
    t = _normalizar_para_termos(texto)
    # Bloquear se tiver termo de café e preço tipo R$ 20,61 (preço normal sem desconto extremo)
    precos = re.findall(r"r\$\s*[0-9]+(?:[.,][0-9]{2})?", t)
    if precos:
        for p in precos:
            try:
                val = float(p.replace("R$", "").strip().replace(" ", "").replace(",", "."))
                # Preços em torno de 20-50 reais sao considerados preço normal de café
                if 15 <= val <= 100:
                    return True
            except ValueError:
                continue
    return False


def _check_trava_so_bug(titulo, preco, chat_id=None):
    """Verifica travas absolutas do modo Só Bug.
    Retorna (bloqueado, motivo) - se bloqueado, motivo é o tipo do bloqueio.
    Se não bloqueado, retorna (False, None).
    
    Regras:
    - Se não houver preço original ou preço estiver em faixa normal de mercado -> bloqueia com bloqueado_trava_so_bug
    - Desconto real comprovado >= 65% sobre preço original válido => libera
    - Nunca liberar Ar Condicionado acima de R$ 650 nem Placa-Mãe acima de R$ 220
    - Religioso: BLOQUEIO 100%, sem excecao
    - Livro: somente com desconto real >= 65% (ou ISBN Amazon 65/85)
    - Cafe: somente com desconto real >= 65% (preco original riscado)
    """
    try:
        if _filtro_em_override(titulo, chat_id=chat_id):
            return False, None
        if _texto_tem_regra_dinamica(titulo, chat_id=chat_id):
            return False, None
    except Exception:
        pass
    if preco is None:
        return True, "sem_preco"

    # Verificar categorias restritas com limites de preco
    cat = _categoria_para_so_bug(titulo)
    if cat:
        categoria, nome_encontrado = cat
        preco_f = float(preco)

        if categoria == "placa_mae" and preco_f > PRECO_MAX_PLACA_MAE:
            return True, f"bloqueado_trava_so_bug_placa_mae_acima_de_{PRECO_MAX_PLACA_MAE}"

        if categoria == "ar_condicionado" and preco_f > PRECO_MAX_AR_CONDICIONADO:
            return True, f"bloqueado_trava_so_bug_ar_condicionado_acima_de_{PRECO_MAX_AR_CONDICIONADO}"

        if categoria == "religioso":
            return True, "bloqueado_total_religioso"

        if categoria == "livro":
            # Livro: somente libera com desconto real >= 65% sobre preco original
            # Ou deteccao automatica por ISBN Amazon (codigo 65 ou 85)
            tem_preco_original = bool(re.search(r"de\s*r\$|\boriginal\b|antes\s*[:=]\s*r\$|--|->", titulo, re.IGNORECASE))
            
            # Verificar ISBN automatico na Amazon: codigo de 10 digitos que comeca com 65 ou 85
            isbn_amazon = False
            import re as re_mod
            amazon_match = re_mod.search(r"/dp/(\d{10})", titulo)
            if amazon_match:
                isbn_codigo = amazon_match.group(1)
                if isbn_codigo.startswith(("65", "85")):
                    isbn_amazon = True
            
            if tem_preco_original or isbn_amazon:
                # Se tem preco original OU ISBN validado, verificar desconto >= 65%
                desconto_real_65 = False
                if tem_preco_original and preco_original is not None and preco > 0:
                    if preco_original > preco and preco <= preco_original * 0.35:
                        desconto_real_65 = True
                # Se e ISBN Amazon so liberamos se tambem tiver desconto real
                if not desconto_real_65 and not isbn_amazon:
                    return True, "bloqueado_sobug_livro_sem_desconto_real"
                return False, None
            else:
                return True, "bloqueado_sobug_livro_sem_preco_original"

        if categoria == "cafe":
            # Cafe: somente libera com desconto real >= 65% sobre preco original riscado
            tem_preco_original = bool(re.search(r"de\s*r\$|\boriginal\b|antes\s*[:=]\s*r\$|--|->", titulo, re.IGNORECASE))
            
            if not tem_preco_original:
                return True, "bloqueado_sobug_cafe_sem_preco_original"
            
            preco_valor = float(preco) if preco else 0
            desconto_real_65 = False
            if preco_original is not None and preco_original > 0 and preco_valor > 0:
                if preco_original > preco_valor and preco_valor <= preco_original * 0.35:
                    desconto_real_65 = True
            if not desconto_real_65:
                return True, "bloqueado_sobug_cafe_sem_desconto_real"
            return False, None

    # BLINDAR REGRA SÓ BUG COM RECONHECIMENTO INTELIGENTE PARA LIVRO E CAFÉ (fallback dinamico)
    try:
        escopo = _ler_escopo_filtros(chat_id=chat_id)
        travas_so_bug = escopo.get("travas_so_bug") or []
        if travas_so_bug:
            titulo_norm = _normalizar_para_termos_so_bug(titulo)
            termo_so_bug_encontrado = False
            termo_cafe_encontrado = False
            termo_livro_encontrado = False

            for termo_bug in travas_so_bug:
                if isinstance(termo_bug, dict):
                    termo_str = termo_bug.get("termo", "")
                else:
                    termo_str = str(termo_bug or "")
                termo_norm = _normalizar_para_termos_so_bug(termo_str)
                if termo_norm and termo_norm in titulo_norm:
                    termo_so_bug_encontrado = True

                if "café" in termo_norm or "cafe" in termo_norm:
                    if _titulo_eh_cafe(titulo):
                        termo_cafe_encontrado = True
                if "livro" in termo_norm:
                    if _titulo_eh_livro(titulo):
                        termo_livro_encontrado = True

            if termo_livro_encontrado:
                if _titulo_eh_livro(titulo):
                    return False, None

            if termo_cafe_encontrado:
                tem_preco_original_no_texto = bool(re.search(r"de\s*r\$|\boriginal\b|antes\s*[:=]\s*r\$|--|->", texto, re.IGNORECASE))

                preco_valor = float(preco) if preco else 0
                preco_inflado_sem_desconto = False
                if preco_valor > 0:
                    if not tem_preco_original_no_texto:
                        preco_inflado_sem_desconto = True

                if not tem_preco_original_no_texto and not preco_inflado_sem_desconto:
                    if preco_valor <= 50:
                        return True, "bloqueado_sobug_cafe_preco_normal"
                    desconto_real_65 = False
                    if preco_original is not None and preco_original > 0 and preco_valor > 0:
                        if preco_original > preco_valor and preco_valor <= preco_original * 0.35:
                            desconto_real_65 = True
                    if not desconto_real_65:
                        return True, "bloqueado_sobug_cafe_sem_desconto_real"
                    return False, None

    except Exception:
        pass

    # Verificar se tem desconto real comprovado >= 65%
    # Se nao tem preco original, bloqueia imediatamente
    # Lógica: preciso verificar se há preco original no titulo/texto
    # Se nao houver, bloqueia

    # Tenta extrair preco original do titulo
    texto = str(titulo or "")
    # Procura por padroes de "de R$ X por R$ Y" ou "original" ou "antes"
    tem_preco_original = bool(re.search(r"de\s*r\$|\boriginal\b|antes\s*[:=]\s*r\$|--|->", texto, re.IGNORECASE))

    if not tem_preco_original:
        # Nao tem preco original referenciado -> bloqueia com bloqueado_trava_so_bug
        return True, "bloqueado_trava_so_bug"

    # Tem preco original, verificar desconto
    # Calcular desconto: (original - preco) / original * 100
    m = re.search(r"de\s*r\$\s*([0-9.,]+).{0,80}?por\s*r\$\s*([0-9.,]+)", _normalizar_para_termos_so_bug(texto))
    if m:
        try:
            original = float(m.group(1).replace(".", "").replace(",", "."))
            current = float(m.group(2).replace(".", "").replace(",", "."))
            if original > 0 and current >= 0:
                desconto_pct = (original - current) / original * 100
                if desconto_pct >= 65:
                    return False, None  # Desconto >= 65%, libera
        except (ValueError, ZeroDivisionError):
            pass

    # Se chegou aqui, nao foi possivel confirmar desconto >= 65%
    return True, "bloqueado_trava_so_bug"


def _aplicar_trava_so_bug_antes_enviar(texto, preco, chat_id=None):
    """Função utilitária para aplicar travas Só Bug antes de enviar oferta.
    Retorna True se a oferta deve ser bloqueada, False se pode enviar.
    """
    bloqueado, motivo = _check_trava_so_bug(texto, preco, chat_id=chat_id)
    if bloqueado:
        log.info("TRAVA Só Bug bloqueada: %s - %s", motivo, texto[:80] if texto else "")
    return bloqueado


# --------------------- v9.4: VALIDACAO UNICA DE TRAVAS & BLOQUEIOS ---------------------
LIMIAR_DESCONTO_SO_BUG = 60.0
_SINONIMOS_TRAVAS_SISTEMA = {
    "micro ondas": ("micro-ondas", "microondas", "micro ondas", "forno de microondas", "forno microondas"),
    "liquidificador": ("liquidificador", "liquidificadores", "mixer", "blender"),
    "parfum": (
        "parfum", "parfuns", "perfume", "perfumes", "perfumaria", "colonia",
        "edp", "edt", "edc", "eau de parfum", "eau de toilette", "eau de cologne",
        "deo colonia", "desodorante colonia", "fragrancia", "body splash",
        "lily acetinado", "o boticario", "boticario", "malbec", "egeo", "zaad",
        "floratta", "natura essenzial", "kaiak", "212 vip", "sauvage",
        "acqua di gio", "armani",
        "eaudeparfum", "eaudetoilette", "deocolonia", "bodysplash",
    ),
    "perfume": (
        "perfume", "perfumes", "parfum", "parfuns", "perfumaria", "colonia",
        "edp", "edt", "edc", "eau de parfum", "eau de toilette", "eau de cologne",
        "deo colonia", "desodorante colonia", "fragrancia", "body splash",
        "lily acetinado", "o boticario", "boticario", "malbec", "egeo", "zaad",
        "floratta", "natura essenzial", "kaiak", "212 vip", "sauvage",
        "acqua di gio", "armani",
        "eaudeparfum", "eaudetoilette", "deocolonia", "bodysplash",
    ),
    "relogio": ("relogio", "relogios", "smartwatch", "smartband", "apple watch", "galaxy watch"),
    "fone de ouvido": (
        "fone", "fones", "fone de ouvido", "earbud", "earbuds", "tws",
        "headphone", "headphones", "headset", "headsets", "earphone", "earphones",
        "airpods", "airpod", "galaxy buds", "redmi buds", "freebuds", "freebud",
        "qcy", "haylou", "soundcore", "bowie", "gm2", "jbl wave", "jbl tune",
    ),
    "fone": (
        "fone", "fones", "fone de ouvido", "earbud", "earbuds", "tws",
        "headphone", "headphones", "headset", "headsets", "earphone", "earphones",
        "airpods", "airpod", "galaxy buds", "redmi buds", "freebuds", "freebud",
        "qcy", "haylou", "soundcore", "bowie", "gm2", "jbl wave", "jbl tune",
    ),
    "smart tv": ("smart tv", "smarttv", "televisor", "televisao", "tv", "android tv", "google tv", "roku tv", "4k uhd tv", "qled", "oled"),
    "tv": ("smart tv", "smarttv", "televisor", "televisao", "tv", "android tv", "google tv", "roku tv", "4k uhd tv", "qled", "oled"),
    "televisor": ("smart tv", "smarttv", "televisor", "televisao", "tv", "android tv", "google tv", "roku tv", "4k uhd tv", "qled", "oled"),
    "jogos de pc": (
        "jogo", "jogos", "game", "games", "jogos de pc", "midia fisica", "dlc", "gift card",
        "steam", "nuuvem", "epic games", "gog", "ubisoft", "ea app", "playstation store",
        "xbox live", "eshop", "game pass", "helldivers", "ea fc", "fifa", "gta", "resident evil",
    ),
    "microfone": ("microfone", "microfones"),
    "nintendo switch": ("nintendo switch", "nintendo", "switch"),
    "ar condicionado": ("ar condicionado", "ar-condicionado", "split", "inverter", "btus", "maxcomfort"),
    "gabinete": ("gabinete", "gabinetes", "gabinete gamer"),
    "frigobar": ("frigobar", "frigobares", "minibar", "mini bar"),
    "iphone": ("iphone", "iphones"),
    "fechadura digital": ("fechadura digital", "fechadura", "fechaduras"),
    "cafeteira": ("cafeteira", "cafeteiras", "nespresso", "dolce gusto", "tres coracoes"),
    "livro": ("livro", "livros", "hq", "manga", "capa dura", "ubook"),
    "brinquedo": (
        "brinquedo", "brinquedos", "boneco", "boneca", "lego", "hot wheels", "nerf",
        "funko", "hasbro", "mattel", "barbie", "pelucia", "action figure", "playmobil",
        "mini moto", "moto eletrica infantil", "triciclo infantil", "carrinho eletrico",
        "pista infantil", "jogo de tabuleiro", "infantil", "triciclo",
        "skatenet", "patinete", "skate", "patins", "roller", "bicicleta infantil",
        "hoverboard", "velocipede", "gangorra", "escorregador", "piscina infantil",
        "barraca infantil",
    ),

    "ventoinha": ("ventoinha", "ventoinhas", "fan", "fans", "cooler", "coolers"),
    "ventilador": ("ventilador", "ventiladores", "circulador de ar", "circulador"),
    "headset": ("headset", "headsets"),
    "teclado": ("teclado", "teclados"),
    "pneu": ("pneu", "pneus"),
    "processador": (
        "processador", "cpu", "ryzen", "intel core", "core i3", "core i5", "core i7",
        "core i9", "core ultra", "xeon", "threadripper", "athlon", "celeron",
    ),
    "monitor": ("monitor", "monitores"),
    "pecas auto": ("pecas auto", "peca auto", "pecas automotivas", "peca automotiva", "automotivo"),
    "jogos midia fisica": (
        "jogos", "jogo", "midia fisica", "game", "games", "ps4", "ps5", "xbox",
        "nintendo", "switch", "steam", "nuuvem", "epic games", "dlc", "gift card",
    ),
    "placa mae": (
        "placa mae", "placa-mae", "motherboard", "b450", "b550", "b650", "b850",
        "a320", "a520", "a620", "h510", "h610", "b660", "b760", "z690", "z790",
        "x570", "x670", "am4", "am5", "lga 1200", "lga 1700", "lga 1851",
    ),
    "acessorio peca": (
        "acessorio", "acessorios", "peca", "pecas", "suporte", "capa", "cabo",
        "adaptador", "fonte", "carregador", "pelicula", "adesivo", "parafuso",
    ),
    "amazfit": ("amazfit", "amazonfit", "bip", "gts", "gtr", "t-rex", "balance", "cheetah", "active"),
    "amazonfit": ("amazfit", "amazonfit", "bip", "gts", "gtr", "t-rex", "balance", "cheetah", "active"),
    "fire stick": ("fire stick", "firestick", "fire tv", "firetv"),
    "firestick": ("fire stick", "firestick", "fire tv", "firetv"),
    "fire tv": ("fire stick", "firestick", "fire tv", "firetv"),
}


def _trava_sistema_do_titulo(titulo):
    texto = str(titulo or "")
    if not texto:
        return None
    for padrao in _TRAVAS_SISTEMA_PADRAO:
        termo = str(padrao.get("termo") or "").strip()
        tn = _normalizar_para_termos(termo)
        partes = [p.strip() for p in str(termo).split(",") if p.strip()]
        sinonimos = [termo, *partes, *_SINONIMOS_TRAVAS_SISTEMA.get(tn, ())]
        try:
            if tn in ("parfum", "perfume") and _titulo_eh_perfume(texto):
                return padrao
            if _contem_termo(texto, sinonimos):
                return padrao
        except Exception:
            continue
    return None


def _desconto_comprovado_oferta(titulo, preco, preco_original=None):
    try:
        p = float(preco)
    except (TypeError, ValueError):
        return 0.0
    if p <= 0:
        return 0.0
    referencias = []
    try:
        if preco_original is not None and float(preco_original) > p:
            referencias.append(float(preco_original))
    except (TypeError, ValueError):
        pass
    texto = str(titulo or "")
    try:
        m = re.search(
            r"de\s*:?\s*r\$\s*([0-9.,]+).{0,80}?(?:por|sai por|agora|caiu para)\s*:?\s*r\$\s*([0-9.,]+)",
            texto,
            re.IGNORECASE,
        )
        if m:
            antigo = _parse_brl(m.group(1))
            atual = _parse_brl(m.group(2))
            if antigo and atual and antigo > atual:
                referencias.append(antigo)
    except Exception:
        pass
    try:
        for _pos, v in _extrair_todos_precos(texto):
            if v and float(v) > p:
                referencias.append(float(v))
    except Exception:
        pass
    if not referencias:
        return 0.0
    ref = max(referencias)
    return ((ref - p) / ref) * 100.0 if ref > 0 else 0.0


def validar_travas_e_bloqueios(titulo, preco, preco_original=None, categoria=None, chat_id=None):
    """Funcao unica obrigatoria: decide se uma oferta pode ser enviada baseando-se APENAS
    na lista dinamica do usuario sincronizada com o menu 🔒 Travas & Bloqueios no Telegram.

    Retorna (bloqueado: bool, motivo: str|None).
    """
    texto = str(titulo or "").strip()
    if not texto:
        return True, "sem_titulo"
    try:
        if _filtro_em_override(texto, chat_id=chat_id):
            return False, None
    except Exception:
        pass
    try:
        escopo = _ler_escopo_filtros(chat_id=chat_id)
        bloq, motivo = aplicar_filtros_dinamicos(texto, preco, preco_original, chat_id=chat_id)
        if bloq:
            return True, motivo or "bloqueado_dinamico"
    except Exception:
        pass

    # BLINDAR REGRA SÓ BUG PARA ITENS MARCADOS COMO SÓ BUG NA LISTA DO USUARIO
    try:
        travas_so_bug = escopo.get("travas_so_bug") or []
        if travas_so_bug:
            titulo_norm = _normalizar_para_termos_so_bug(texto)
            titulo_compacto = re.sub(r'[^a-z0-9]', '', titulo_norm)

            termo_so_bug_encontrado = False
            for termo_bug in travas_so_bug:
                if isinstance(termo_bug, dict):
                    termo_str = termo_bug.get("termo", "")
                else:
                    termo_str = str(termo_bug or "")
                termo_norm = _normalizar_para_termos_so_bug(termo_str)
                termo_compacto = re.sub(r'[^a-z0-9]', '', termo_norm)
                if termo_norm and termo_norm in titulo_norm:
                    termo_so_bug_encontrado = True
                    break
                if len(termo_compacto) >= 4 and termo_compacto in titulo_compacto:
                    termo_so_bug_encontrado = True
                    break

            if termo_so_bug_encontrado:
                tem_preco_original_no_texto = bool(re.search(r"de\s*r\$|\boriginal\b|antes\s*[:=]\s*r\$|--|->", texto, re.IGNORECASE))

                desconto_real_65 = False
                if preco_original is not None and preco_original > 0 and preco is not None and preco > 0:
                    if preco_original > preco and preco <= preco_original * 0.35:
                        desconto_real_65 = True

                preco_inflado_sem_desconto = False
                if preco_original is not None and preco_original > 0 and preco is not None and preco > 0:
                    if preco_original > preco * 3 and not desconto_real_65:
                        preco_inflado_sem_desconto = True

                if not desconto_real_65:
                    if not tem_preco_original_no_texto:
                        return True, "bloqueado_sobug_sem_preco_original_no_texto"
                    if preco_inflado_sem_desconto:
                        return True, "bloqueado_sobug_preco_inflado"
                    return True, "bloqueado_sobug_sem_desconto_real"

                return False, None
    except Exception:
        pass

    # Apos verificar filtros dinamicos do usuario, produtos livres passam sem exigir
    # percentual fixo (v9.2: limiares 0/0/10).
    return False, None


def _extrair_identificador_link(link):
    """Extrai ID canonico do produto a partir da URL direta ou limpa."""
    url = str(link or "").strip()
    if not url:
        return ""
    if url.startswith("//"):
        url = "https:" + url
    elif not url.lower().startswith(("http://", "https://")):
        url = "https://" + url.lstrip("/")
    try:
        p = urlparse(url)
        host = (p.netloc or "").lower().split("@")[-1].split(":")[0]
        if host.startswith("www."):
            host = host[4:]
        path = unquote(p.path or "")
        query = unquote(p.query or "")
        combo = f"{path} {query}"
        host_path = f"{host}{path}"
        low = host_path.lower()

        if "amazon." in host or host == "amzn.to" or "amzn." in host:
            for texto in (path, query, combo):
                m = re.search(
                    r"/(?:dp|gp/product|gp/aw/d)/([A-Za-z0-9]{10})(?:/|$)",
                    texto,
                    flags=re.IGNORECASE,
                )
                if m:
                    return f"amazon:{m.group(1).upper()}"
            m_q = re.search(r"(?:^|[?&])(?:asin|th|psc)=([A-Za-z0-9]{10})(?:&|$)", combo, flags=re.IGNORECASE)
            if m_q:
                return f"amazon:{m_q.group(1).upper()}"

        if "mercadolivre" in low or "mercadolibre" in low or host.endswith("meli.la"):
            m = re.search(r"MLB-?(\d+)", combo, flags=re.IGNORECASE)
            if m:
                return f"ml:MLB{int(m.group(1))}"
            m = re.search(r"item_id(?:%3A|\\?u003a|[:=])\s*[\"']?(MLB\d+)", combo, flags=re.IGNORECASE)
            if m:
                return f"ml:{m.group(1).upper()}"

        if "shopee" in host:
            m = re.search(r"/product/(\d+)/(\d+)", path)
            if m:
                return f"shopee:{m.group(1)}_{m.group(2)}"
            m = re.search(r"-i\.(\d+)\.(\d+)", path)
            if m:
                return f"shopee:{m.group(1)}_{m.group(2)}"

        if "kabum.com.br" in host:
            m = re.search(r"/produto/(\d+)", path)
            if m:
                return f"kabum:{m.group(1)}"

        if "aliexpress" in host:
            m = re.search(r"/item/(?:[^/]*?-)?(\d+)\.html", path, flags=re.IGNORECASE)
            if not m:
                m = re.search(r"/item/(\d+)", path, flags=re.IGNORECASE)
            if m:
                return f"ali:{m.group(1)}"

        partes = [unquote(s) for s in (p.path or "").split("/") if s]
        for seg in reversed(partes):
            seg_l = seg.lower()
            if seg_l in {
                "p", "dp", "product", "produto", "produtos", "item", "items",
                "promocoes", "promocao", "ofertas", "oferta", "ir", "out", "social",
                "sec", "api", "v1", "promotions", "home", "index.html",
            }:
                continue
            seg_l = re.sub(r"\.(?:html?|php|aspx?)$", "", seg_l)
            slug = re.sub(r"[^a-z0-9]+", "-", seg_l).strip("-")
            if len(slug) < 3:
                continue
            if slug.isdigit() and len(slug) < 6:
                continue
            return f"url:{host}:{slug[:80]}"
    except Exception:
        pass
    return ""


def _gerar_canonical_titulo(titulo, legado=False):
    base = limpar_nome_produto(str(titulo or "")) or str(titulo or "")
    t = _normalizar_para_termos(base)
    stop = {
        "a", "o", "as", "os", "e", "ou", "de", "da", "do", "das", "dos",
        "em", "no", "na", "nos", "nas", "para", "com", "por", "sobre",
        "oferta", "promocao", "promo", "bug", "urgente", "alerta",
        "prioritario", "encontrada", "preco", "cupom", "link", "canal",
        "fonte", "era", "baixou", "off", "graca", "gratis",
    }
    if not legado:
        stop.update({
            "quem", "ta", "tá", "esta", "estao", "esperando", "corre", "correndo",
            "imperdivel", "imperdiveis", "aproveita", "aproveite", "confira", "olha",
            "veja", "achadinho", "achadinhos", "achados", "achado", "selecao", "resumo",
            "lista", "top", "melhor", "melhores", "menor", "historico", "relampago",
            "compra", "comprar", "paga", "pague", "leva", "leve", "aqui", "agora",
            "hoje", "rapido", "urgente", "corre", "vai", "sai", "saiu", "caiu",
            "desconto", "descontos", "produto", "produtos", "promo", "promos",
            "amazon", "shopee", "magalu", "mercado", "livre", "mercadolivre",
            "aliexpress", "americanas", "shein", "magazine", "luiza",
        })
    tokens = [tok for tok in t.split() if tok not in stop and (len(tok) >= 3 or tok.isdigit())]
    if not tokens:
        return ""
    return "_".join(tokens[:6])


def _gerar_canonical_product_id(titulo, link=""):
    """ID canonico do produto: ID/ASIN/slug da URL ou fallback por titulo."""
    ident = _extrair_identificador_link(link)
    if ident:
        return ident
    return _gerar_canonical_titulo(titulo, legado=False)


def _aliases_canonical_titulo(titulo):
    aliases = []
    for legado in (True, False):
        try:
            alias = _gerar_canonical_titulo(titulo, legado=legado)
        except Exception:
            alias = ""
        if alias and alias not in aliases:
            aliases.append(alias)
    return aliases


_RUIDO_ASSINATURA_MODELO = {
    "a", "o", "as", "os", "e", "ou", "de", "da", "do", "das", "dos", "em", "no", "na",
    "com", "sem", "para", "por", "ao", "aos", "unidade", "unidades", "kit", "2x", "3x",
    "4x", "5x", "moedas", "moeda", "app", "fone", "fones", "ouvido", "bluetooth",
    "sem", "fio", "headset", "headsets", "earbud", "earbuds", "tws", "earphone",
    "earphones", "original", "lacrado", "novo", "nova", "promocao", "oferta", "bug",
}


def _assinatura_modelo_dedup(texto):
    """v9.0: assinatura marca + codigo do modelo, ignorando ruido de anuncio."""
    base = _normalizar_para_termos(texto)
    if not base:
        return ""
    tokens = [t for t in base.split() if t and t not in _RUIDO_ASSINATURA_MODELO]
    if not tokens:
        return ""
    codigos = [
        t for t in tokens
        if len(t) >= 2 and re.search(r"[a-z]", t) and re.search(r"\d", t)
    ]
    if not codigos:
        codigos = [t for t in tokens if re.fullmatch(r"\d{2,5}", t)]
    if not codigos:
        return ""
    codigo = codigos[0]
    marca = ""
    for t in tokens:
        if t == codigo:
            continue
        if re.fullmatch(r"[a-z]{2,}", t):
            marca = t
            break
    if not marca:
        return ""
    return f"modelo:{marca}_{codigo}"


_FRASES_PROMO_ASSINATURA_TITULO = (
    "pra voce que empresta",
    "pra voce que esta esperando",
    "oferta exclusiva",
    "promocao exclusiva",
    "corre que acaba",
    "aproveite agora",
)


def _assinatura_titulo_dedup(titulo):
    """Assinatura normalizada do titulo para bloquear repeticao no mesmo dia."""
    t = _sem_acentos(str(titulo or "")).lower()
    if not t:
        return ""
    t = re.sub(r"\(\s*-?\s*\d+(?:[.,]\d+)?\s*%\s*(?:off)?\s*\)", " ", t)
    t = re.sub(r"-?\b\d+(?:[.,]\d+)?\s*%\s*(?:off)?\b", " ", t)
    t = re.sub(r"^(?:oferta|promocao)\s+exclusiva\s*[:\-]?\s*", " ", t)
    for frase in _FRASES_PROMO_ASSINATURA_TITULO:
        t = re.sub(r"\b" + re.escape(frase) + r"\b.*$", " ", t)
    t = re.sub(r"[^a-z0-9]+", " ", t)
    tokens = [
        tok for tok in t.split()
        if tok and tok not in _PALAVRAS_GENERICAS_ASSINATURA
    ]
    if not tokens:
        return ""
    return "titulo:" + " ".join(tokens[:8])


# carrega dedup persistente
ENVIADOS.update(_carregar_alertados())
ALERTADOS_PATH = BASE_DIR / "alertados.json"


@app.get("/")
def health():
    return "Robo de Notebooks Ativo", 200


@app.get("/health")
def health_check():
    return {"ok": True, "status": "ok", "versao": BOT_VERSION}, 200


def _url_keepalive_render():
    base = os.getenv("RENDER_EXTERNAL_URL", "").strip().rstrip("/")
    if base:
        return base if base.endswith("/health") else base + "/health"
    porta = (os.getenv("PORT", "8080").strip() or "8080")
    return f"http://127.0.0.1:{porta}/health"


def _ping_keepalive_render_sync():
    url = _url_keepalive_render()
    try:
        r = requests.get(url, timeout=10)
        log.info("Keep-alive Render %s -> HTTP %s", url, getattr(r, "status_code", "?"))
    except Exception as e:
        log.warning("Keep-alive Render falhou em %s: %s", url, e)


async def _loop_keepalive_render():
    log.info(
        "Keep-alive Render async ATIVO (auto-ping anti-sleep a cada %ss).",
        RENDER_KEEPALIVE_INTERVALO_SEGUNDOS,
    )
    while True:
        try:
            await asyncio.to_thread(_ping_keepalive_render_sync)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.warning("Erro no keep-alive Render async: %s", e)
        await asyncio.sleep(RENDER_KEEPALIVE_INTERVALO_SEGUNDOS)


def motor_keepalive_render():
    log.info(
        "Keep-alive Render ATIVO (ping %s a cada %ss).",
        _url_keepalive_render(),
        RENDER_KEEPALIVE_INTERVALO_SEGUNDOS,
    )
    while True:
        try:
            _ping_keepalive_render_sync()
        except Exception as e:
            log.warning("Erro no keep-alive Render: %s", e)
        time.sleep(RENDER_KEEPALIVE_INTERVALO_SEGUNDOS)


@app.get("/teste")
def teste():
    msg = "✅ TESTE CONCLUÍDO: Robô de Ofertas dos Nichos (Informática, Celulares, Eletrônicos, Eletrodomésticos e Móveis) online 24h no Render!"
    ok = enviar_telegram(msg, origem="teste-manual")
    status = 200 if ok else 500
    return {"ok": bool(ok), "mensagem": msg}, status


def carregar_config():
    padrao = {
        "preco_maximo": 4000,
        "preco_minimo": 1,
        "desconto_minimo_percentual": 0,
        "preco_original_minimo": 0,
        "preco_minimo_seguranca": 1,
        "preco_maximo_loq": 4300,
        "bug_extremo_preco_min": 1,
        "bug_extremo_preco_max": 150,
        "bug_extremo_desconto_min": 65,
        "bug_extremo_ml_preco_max": 150,
        "bug_extremo_ml_desconto_min": 65,
        "palavras_chave_nicho": [
            # Informatica / Notebooks
            "notebook", "macbook", "lenovo loq", "ideapad", "thinkpad", "legion",
            "vivobook", "acer nitro", "galaxy book", "inspiron", "aspire", "zenbook",
            "monitor", "placa de video", "rtx", "rx ", "processador", "ryzen",
            "core i5", "core i7", "ssd", "memoria ram", "teclado mecanico",
            "headset gamer", "cadeira gamer", "tablet", "ipad",
            # Celulares
            "iphone", "galaxy s", "galaxy a", "poco ", "redmi note", "motorola edge",
            "moto g", "smartphone",
            # Eletronicos & Consoles
            "smart tv", "televisao", "soundbar", "caixa de som jbl", "console ps5",
            "playstation 5", "xbox series", "nintendo switch", "kindle", "alexa", "echo dot",
            # Eletrodomesticos
            "geladeira", "refrigerador", "lavadora", "maquina de lavar", "lava e seca",
            "ar condicionado", "ar-condicionado", "air fryer", "fritadeira eletrica",
            "micro-ondas", "microondas", "fogao", "cooktop", "aspirador robo",
            "ventilador",
            # Casa & Moveis (apenas moveis grandes)
            "guarda-roupa", "guarda roupa", "roupeiro", "sofa", "cama box",
            "colchao", "mesa de jantar", "escrivaninha",
        ],
        "palavras_acessorio": [
            "capa", "capinha", "pelicula", "adesivo", "cabo", "suporte", "controle",
            "reparo", "peca", "parafuso", "puxador", "dobradica", "rodizio", "borracha",
            "filtro", "carregador", "fonte", "mouse", "mousepad", "case", "bumper",
            "adaptador", "chaveiro", "cooler", "ventoinha", "tela de reposicao",
            "tela lcd", "tela para", "bateria para", "bateria de reposicao",
        ],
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
    # TRAVA v7.2: jamais permitir @EconoMister em nenhum canal configurado
    canais_cfg = padrao.get("canais_telegram")
    if isinstance(canais_cfg, list):
        padrao["canais_telegram"] = [c for c in canais_cfg if not _esta_canal_banido(c)]
    else:
        padrao["canais_telegram"] = []
    return padrao


CONFIG = carregar_config()


def normalizar(texto):
    t = str(texto or "").lower()
    # remove acentos simples para matching robusto
    rep = str.maketrans("áàâãéêíóôõúüç", "aaaaeeiooouuc")
    return t.translate(rep)


def _normalizar_para_termos(texto):
    t = normalizar(texto)
    t = "".join(c for c in unicodedata.normalize("NFKD", t) if not unicodedata.combining(c))
    t = re.sub(r"[^a-z0-9]+", " ", t)
    return re.sub(r"\s+", " ", t).strip()


def _compactar_para_trava(texto):
    return re.sub(r"[^a-z0-9]", "", _normalizar_para_termos(texto))


def _contem_termo(texto, termos):
    t = _normalizar_para_termos(texto)
    if not t:
        return False
    t_compacto = _compactar_para_trava(t)
    for termo in termos or []:
        tn = _normalizar_para_termos(termo)
        if not tn:
            continue
        padrao = r"(?<![a-z0-9])" + re.escape(tn) + r"(?:s|es)?(?![a-z0-9])"
        if re.search(padrao, t):
            return True
        tn_compacto = _compactar_para_trava(tn)
        if len(tn_compacto) >= 4 and tn_compacto in t_compacto:
            return True
    return False


TERMOS_PARFUM_DIRETOS = (
    "parfum", "perfume", "perfumes", "edp", "edt", "edc", "eau de parfum",
    "eau de toilette", "eau de cologne", "colonia", "deo colonia",
    "desodorante colonia", "fragrancia", "body splash",
    "lily acetinado", "o boticario", "boticario", "malbec", "egeo", "zaad",
    "floratta", "natura essenzial", "kaiak", "212 vip", "sauvage", "acqua di gio", "armani",
    "eaudeparfum", "eaudetoilette", "deocolonia", "bodysplash",
)
TERMOS_PARFUM_MARCAS = (
    "paco rabanne", "carolina herrera", "dior", "chanel", "malbec",
    "eudora", "boticario", "natura", "giorgio armani",
)


def _titulo_eh_perfume(texto):
    norm = _normalizar_para_termos(texto)
    if not norm:
        return False
    compacto = _compactar_para_trava(norm)
    for termo in TERMOS_PARFUM_DIRETOS:
        tn = _normalizar_para_termos(termo)
        if not tn:
            continue
        if re.search(r"(?<![a-z0-9])" + re.escape(tn) + r"(?:s|es)?(?![a-z0-9])", norm):
            return True
        tn_compacto = _compactar_para_trava(tn)
        if len(tn_compacto) >= 4 and tn_compacto in compacto:
            return True
    if "perfumaria" in compacto or "parfumaria" in compacto:
        return True
    if re.search(r"\b\d+\s*(?:ml|mililitros?)\b", norm):
        for termo in TERMOS_PARFUM_MARCAS:
            tn = _normalizar_para_termos(termo)
            if not tn:
                continue
            if re.search(r"(?<![a-z0-9])" + re.escape(tn) + r"(?:s|es)?(?![a-z0-9])", norm):
                return True
            tn_compacto = _compactar_para_trava(tn)
            if len(tn_compacto) >= 4 and tn_compacto in compacto:
                return True
    return False


TERMO_TRAVA_BRINQUEDOS_AGRUPADA = (
    "Brinquedo, lego, hot wheels, infantil, boneca, boneco, mini moto, "
    "triciclo, carrinho elétrico, nerf, pelúcia, skatenet, patinete, skate, "
    "patins, roller, bicicleta infantil, hoverboard, velocipede, gangorra, "
    "escorregador, piscina infantil, barraca infantil"
)

_TRAVAS_SISTEMA_PADRAO = [
    {"termo": "Micro-ondas", "modo": "ate", "valor": 100.0},
    {"termo": "Liquidificador", "modo": "ate", "valor": 100.0},
    {"termo": "Parfum", "modo": "ate", "valor": 100.0},
    {"termo": "perfume", "modo": "ate", "valor": 100.0},
    {"termo": "Relógio", "modo": "ate", "valor": 100.0},
    {"termo": "Fone de Ouvido", "modo": "ate", "valor": 40.0},
    {"termo": "Jogos de pc", "modo": "bug"},
    {"termo": "Microfone", "modo": "bug"},
    {"termo": "Nintendo Switch", "modo": "bug"},
    {"termo": "Ar Condicionado", "modo": "bug"},
    {"termo": "Gabinete", "modo": "bug"},
    {"termo": "Frigobar", "modo": "bug"},
    {"termo": "iPhone", "modo": "bug"},
    {"termo": "Fechadura Digital", "modo": "bug"},
    {"termo": "Cafeteira", "modo": "bug"},
    {"termo": "Livro", "modo": "bug"},
    {"termo": TERMO_TRAVA_BRINQUEDOS_AGRUPADA, "modo": "bug"},

    {"termo": "Ventoinha", "modo": "bug"},
    {"termo": "Ventilador", "modo": "bug"},
    {"termo": "Headset", "modo": "bug"},
    {"termo": "Teclado", "modo": "bug"},
    {"termo": "Pneu", "modo": "bug"},
    {"termo": "Processador", "modo": "bug"},
    {"termo": "Monitor", "modo": "bug"},
    {"termo": "Peças Auto", "modo": "bug"},
    {"termo": "Jogos / Mídia Física", "modo": "bug"},
    {"termo": "Placa-Mãe", "modo": "bug"},
    {"termo": "Acessório / Peça", "modo": "bug"},
]


def _travas_padrao_por_termo():
    return {_normalizar_para_termos(d.get("termo")): d for d in _TRAVAS_SISTEMA_PADRAO}


def _e_termo_trava_padrao(termo):
    tn = _normalizar_para_termos(termo)
    return bool(tn) and tn in _travas_padrao_por_termo()


FILTROS_DINAMICOS_PATH = BASE_DIR / "filtros_dinamicos.json"
FILTROS_LOCK = threading.RLock()
_BACKUP_AUTOMATICO_ATIVO = threading.Event()
_BACKUP_MSG_ID = None
_BACKUP_MSG_CHAT_ID = None


def _filtros_escopo_vazios():
    return {
        "bloqueados_total": [],
        "bloqueados_ate": [],
        "bloqueados_acima": [],
        "desativados_temporarios": {},
        "liberados_override": [],
        "alertas_monitorados": [],
        "travas_so_bug": [],
    }


def _filtros_dinamicos_vazios():
    base = _filtros_escopo_vazios()
    base["grupos_ativos"] = []
    base["grupos"] = {}
    return base


def _normalizar_lista_termos(valor):
    termos = []
    if isinstance(valor, dict):
        itens = list(valor.keys())
    elif isinstance(valor, (list, tuple, set)):
        itens = list(valor)
    else:
        itens = []
    for item in itens:
        if isinstance(item, dict):
            termo = str(item.get("termo") or item.get("item") or "").strip()
        else:
            termo = str(item or "").strip()
        if termo and termo not in termos:
            termos.append(termo)
    return termos


def _normalizar_lista_travas_so_bug(valor):
    termos = _normalizar_lista_termos(valor)
    grupo_norm = _normalizar_para_termos(TERMO_TRAVA_BRINQUEDOS_AGRUPADA)
    saida = []
    tem_brinquedo = False
    for termo in termos:
        tn = _normalizar_para_termos(termo)
        if tn == "brinquedo" or tn == grupo_norm:
            tem_brinquedo = True
            continue
        saida.append(termo)
    if tem_brinquedo:
        saida.append(TERMO_TRAVA_BRINQUEDOS_AGRUPADA)
    return saida


def _normalizar_lista_limites(valor):
    itens = []
    if isinstance(valor, dict):
        pares = [(k, v, True) for k, v in valor.items()]
    elif isinstance(valor, (list, tuple)):
        pares = []
        for item in valor:
            if isinstance(item, dict):
                pares.append((
                    item.get("termo") or item.get("item") or "",
                    item.get("valor") if item.get("valor") is not None else item.get("limite"),
                    bool(item.get("ativo", True)),
                ))
            elif isinstance(item, (list, tuple)) and len(item) >= 2:
                pares.append((item[0], item[1], True))
    else:
        pares = []
    for termo_bruto, valor_bruto, ativo_bruto in pares:
        termo = str(termo_bruto or "").strip()
        if not termo:
            continue
        try:
            if isinstance(valor_bruto, (int, float)):
                valor = float(valor_bruto)
            else:
                s = str(valor_bruto or "").replace("R$", "").replace(" ", "").strip()
                if "," in s:
                    s = s.replace(".", "").replace(",", ".")
                elif s.count(".") > 1:
                    s = s.replace(".", "")
                valor = float(s)
        except (TypeError, ValueError):
            continue
        if valor < 0:
            continue
        existente = next((x for x in itens if x["termo"].lower() == termo.lower()), None)
        if existente:
            existente["valor"] = valor
            existente["ativo"] = bool(ativo_bruto)
        else:
            item = {"termo": termo, "valor": valor}
            if not bool(ativo_bruto):
                item["ativo"] = False
            itens.append(item)
    return itens


def _normalizar_desativados(valor):
    saida = {}
    if isinstance(valor, dict):
        for termo, expira in valor.items():
            t = str(termo or "").strip()
            try:
                ts = float(expira)
            except (TypeError, ValueError):
                continue
            if t and ts > 0:
                saida[t] = ts
    elif isinstance(valor, (list, tuple)):
        for item in valor:
            if not isinstance(item, dict):
                continue
            t = str(item.get("termo") or item.get("item") or "").strip()
            try:
                ts = float(item.get("expira_em") or item.get("expira") or item.get("ts") or 0)
            except (TypeError, ValueError):
                ts = 0
            if t and ts > 0:
                saida[t] = ts
    return saida


def _normalizar_filtros_escopo(dados):
    base = _filtros_escopo_vazios()
    if not isinstance(dados, dict):
        return base
    base["bloqueados_total"] = _normalizar_lista_termos(dados.get("bloqueados_total"))
    base["bloqueados_ate"] = _normalizar_lista_limites(dados.get("bloqueados_ate"))
    base["bloqueados_acima"] = _normalizar_lista_limites(dados.get("bloqueados_acima"))
    base["desativados_temporarios"] = _normalizar_desativados(dados.get("desativados_temporarios"))
    base["liberados_override"] = _normalizar_lista_termos(dados.get("liberados_override"))
    base["travas_so_bug"] = _normalizar_lista_travas_so_bug(dados.get("travas_so_bug"))
    alertas = dados.get("alertas_monitorados")
    if isinstance(alertas, list):
        base["alertas_monitorados"] = [dict(a) for a in alertas if isinstance(a, dict)]
    elif isinstance(alertas, dict):
        base["alertas_monitorados"] = [dict(a, id=k) for k, a in alertas.items() if isinstance(a, dict)]
    return base


def _normalizar_grupos_ativos_telegram(valor):
    itens = []
    if isinstance(valor, dict):
        itens = list(valor.keys())
    elif isinstance(valor, (list, tuple, set)):
        itens = list(valor)
    elif isinstance(valor, (str, int)):
        itens = [valor]
    saida = []
    for item in itens:
        if isinstance(item, dict):
            item = item.get("chat_id") or item.get("id") or ""
        cid = _normalizar_chat_id(item)
        if not cid or cid in saida or _eh_id_principal_telegram(cid):
            continue
        try:
            if int(cid) >= 0:
                continue
        except (TypeError, ValueError):
            continue
        saida.append(cid)
    return saida


def _normalizar_mapa_grupos(dados, ativos):
    saida = {}
    mapa = None
    for chave in ("grupos", "grupos_config", "configuracoes_grupos", "filtros_grupos"):
        valor = dados.get(chave)
        if isinstance(valor, dict):
            mapa = valor
            break
    if mapa is None:
        mapa = {}
    for chave, config in mapa.items():
        cid = _normalizar_chat_id(chave)
        if not cid or not isinstance(config, dict):
            continue
        if _eh_id_principal_telegram(cid) or int(cid) >= 0:
            continue
        saida[cid] = _normalizar_filtros_escopo(config)
    for cid in ativos:
        saida.setdefault(cid, _filtros_escopo_vazios())
    return saida


def _normalizar_filtros_dinamicos(dados):
    base = _filtros_escopo_vazios()
    if not isinstance(dados, dict):
        base["grupos_ativos"] = []
        base["grupos"] = {}
        return base
    base = _normalizar_filtros_escopo(dados)
    lista_bruta = None
    for chave in ("grupos_ativos", "grupos_ativados", "chats_grupos", "grupos_convite"):
        if chave in dados:
            lista_bruta = dados.get(chave)
            break
    mapa_tem_dados = any(
        isinstance(dados.get(chave), dict) and dados.get(chave)
        for chave in ("grupos", "grupos_config", "configuracoes_grupos", "filtros_grupos")
    )
    grupos_bruto = dados.get("grupos")
    if lista_bruta is None and isinstance(grupos_bruto, (list, tuple, set)):
        lista_bruta = list(grupos_bruto)
    if lista_bruta is None and mapa_tem_dados:
        lista_bruta = []
        for chave in ("grupos", "grupos_config", "configuracoes_grupos", "filtros_grupos"):
            valor = dados.get(chave)
            if isinstance(valor, dict) and valor:
                lista_bruta = list(valor.keys())
                break
    ativos = _normalizar_grupos_ativos_telegram(lista_bruta or [])
    base["grupos_ativos"] = ativos
    base["grupos"] = _normalizar_mapa_grupos(dados, ativos)
    return base


def _carregar_filtros_dinamicos():
    try:
        if FILTROS_DINAMICOS_PATH.exists():
            bruto = json.loads(FILTROS_DINAMICOS_PATH.read_text(encoding="utf-8") or "{}")
            norm = _normalizar_filtros_dinamicos(bruto)
            if _filtros_tem_conteudo_relevante(norm):
                return norm
    except Exception as e:
        log.warning("Falha ao ler filtros_dinamicos.json: %s", e)
    # Fallback: backup local do REATOR (carrega no boot mesmo sem Telegram)
    try:
        caminho_backup = BASE_DIR.parent / "REATOR" / "filtros_ativos_backup.json"
        if caminho_backup.exists():
            bruto_bkp = json.loads(caminho_backup.read_text(encoding="utf-8") or "{}")
            if isinstance(bruto_bkp, dict):
                # aceita formato {"bloqueados_total":...} ou formato salvo por _obter_filtros_atuivos
                norm_bkp = _normalizar_filtros_dinamicos(bruto_bkp)
                if _filtros_tem_conteudo_relevante(norm_bkp):
                    log.info("Filtros carregados do backup local REATOR/filtros_ativos_backup.json no boot.")
                    return norm_bkp
    except Exception as e:
        log.warning("Falha ao ler backup local de filtros (REATOR): %s", e)
    return _filtros_dinamicos_vazios()


FILTROS_DINAMICOS = _carregar_filtros_dinamicos()

CATEGORIAS_LIBERAVEIS_TERMOS = {
    "perfume": [
        "perfume", "perfumes", "parfum", "parfuns", "cosmetico", "cosmeticos", "perfumaria", "maquiagem",
        "batom", "creme", "shampoo", "condicionador", "sabonete", "desodorante",
        "hidratante", "esmalte", "beleza", "colonia",
        "edp", "edt", "edc", "eau de parfum", "eau de toilette", "eau de cologne",
        "deo colonia", "desodorante colonia", "fragrancia", "body splash",
    ],
    "micro ondas": [
        "micro-ondas", "microondas", "micro ondas", "forno de microondas", "forno microondas",
    ],
    "liquidificador": ["liquidificador", "liquidificadores", "mixer", "blender"],
    "relogio": ["relogio", "relogios", "smartwatch", "smartband", "apple watch", "galaxy watch"],
    "fone": ["fone", "fones", "fone de ouvido", "earbud", "earbuds", "tws", "headphone", "headphones"],
    "microfone": ["microfone", "microfones"],
    "nintendo switch": ["nintendo switch", "nintendo", "switch"],
    "ar condicionado": ["ar condicionado", "ar-condicionado", "split", "inverter", "btus", "maxcomfort"],
    "gabinete": ["gabinete", "gabinetes", "gabinete gamer"],
    "frigobar": ["frigobar", "frigobares", "minibar", "mini bar"],
    "iphone": ["iphone", "iphones", "apple"],
    "fechadura digital": ["fechadura digital", "fechadura", "fechaduras"],
    "acessorio_peca": [
        "acessorio", "acessorios", "peca", "pecas", "suporte", "capa", "cabo",
        "adaptador", "fonte", "carregador",
    ],
    "roupa": [
        "roupa", "roupas", "camiseta", "camisa", "calca", "vestido", "blusa", "blusinha",
        "jaqueta", "moletom", "bermuda", "shorts", "pijama", "cueca", "sutia", "moda fitness",
    ],
    "casa": [
        "casa", "cozinha", "prato", "pratos", "copo", "copos", "talher", "talheres",
        "panela", "panelas", "frigideira", "frigideiras", "toalha", "toalhas",
        "jogo de cama", "roupa de cama", "travesseiro", "travesseiros", "cobertor", "manta",
        "tapete", "tapetes", "cortina", "cortinas", "organizador", "pote", "potes",
        "garrafa", "garrafas", "utensilio", "utensilios", "decoracao",
    ],
    "comida_lixo_limpeza": [
        "comida", "comidas", "alimento", "alimentos", "biscoito", "bolacha", "achocolatado",
        "chocolate", "cafe", "arroz", "feijao", "leite", "whey", "creatina",
        "refrigerante", "saco de lixo", "detergente", "sabao", "amaciante",
        "papel higienico", "lixo", "limpeza",
    ],
    "brinquedo": [
        "brinquedo", "brinquedos", "boneco", "boneca", "figura", "action figure",
        "hasbro", "mattel", "lego", "hot wheels", "barbie", "nerf", "funko",
        "playmobil", "pelucia", "carrinho", "quebra cabeca", "jogo de tabuleiro",
        "boneco", "boneca", "lego", "hot wheels", "nerf", "funko", "hasbro", "mattel",
        "barbie", "pelucia", "skatenet", "patinete", "skate", "patins", "roller",
        "bicicleta infantil", "hoverboard", "velocipede", "gangorra", "escorregador",
        "piscina infantil", "barraca infantil",
    ],
    "livro": [
        "livro", "livros", "hq", "manga", "edicao de", "capa dura",
    ],
    "ventoinha_fan": [
        "ventoinha", "ventoinhas", "fan", "fans", "cooler", "coolers",
    ],
    "ventilador": ["ventilador", "ventiladores"],
    "cafeteira": ["cafeteira", "cafeteiras", "nespresso", "dolce gusto", "tres coracoes"],
    "headset": ["headset", "headsets"],
    "monitor": ["monitor", "monitores"],
    "teclado": ["teclado", "teclados"],
    "processador": [
        "processador", "cpu", "ryzen", "intel core", "core i3", "core i5", "core i7",
        "core i9", "core ultra", "xeon",
    ],
    "placa_mae": [
        "placa mae", "placa-mae", "motherboard", "b450", "b550", "b650", "b850",
        "a520", "h610", "b760", "z790", "am4", "am5", "lga 1700", "lga 1851",
    ],
    "pneu": ["pneu", "pneus"],
    "pecas_automotivas": [
        "pasta termica", "pisca", "chicote", "seta", "retrovisor", "manete", "lampada",
        "vela", "filtro de oleo", "pastilha de freio", "peca automotiva", "pecas automotivas",
    ],
}

_ALIASES_CATEGORIAS_OVERRIDE = {
    "perfume": "perfume", "perfumes": "perfume", "cosmetico": "perfume",
    "cosmeticos": "perfume", "beleza": "perfume", "maquiagem": "perfume",
    "roupa": "roupa", "roupas": "roupa", "vestuario": "roupa", "moda": "roupa",
    "casa": "casa", "cozinha": "casa", "decoracao": "casa",
    "comida": "comida_lixo_limpeza", "comidas": "comida_lixo_limpeza",
    "alimento": "comida_lixo_limpeza", "alimentos": "comida_lixo_limpeza",
    "comida lixo limpeza": "comida_lixo_limpeza", "limpeza": "comida_lixo_limpeza",
    "lixo": "comida_lixo_limpeza",
    "brinquedo": "brinquedo", "brinquedos": "brinquedo", "boneco": "brinquedo",
    "boneca": "brinquedo", "figura": "brinquedo", "action figure": "brinquedo",
    "hasbro": "brinquedo", "mattel": "brinquedo", "lego": "brinquedo",
    "hot wheels": "brinquedo", "barbie": "brinquedo", "nerf": "brinquedo",
    "funko": "brinquedo", "playmobil": "brinquedo", "pelucia": "brinquedo",
    "carrinho": "brinquedo", "quebra cabeca": "brinquedo",
    "quebra-cabeca": "brinquedo", "jogo de tabuleiro": "brinquedo",
    "skatenet": "brinquedo", "patinete": "brinquedo", "skate": "brinquedo",
    "patins": "brinquedo", "roller": "brinquedo", "bicicleta infantil": "brinquedo",
    "hoverboard": "brinquedo", "velocipede": "brinquedo", "gangorra": "brinquedo",
    "escorregador": "brinquedo", "piscina infantil": "brinquedo", "barraca infantil": "brinquedo",
    "livro": "livro", "livros": "livro",
    "ventoinha": "ventoinha_fan", "ventoinhas": "ventoinha_fan",
    "ventoinha fan": "ventoinha_fan", "fan": "ventoinha_fan", "fans": "ventoinha_fan",
    "cooler": "ventoinha_fan", "coolers": "ventoinha_fan",
    "ventilador": "ventilador", "ventiladores": "ventilador",
    "cafeteira": "cafeteira", "cafeteiras": "cafeteira", "cafe": "cafeteira",
    "headset": "headset", "headsets": "headset",
    "monitor": "monitor", "monitores": "monitor",
    "teclado": "teclado", "teclados": "teclado",
    "cpu": "processador", "processador": "processador", "processadores": "processador",
    "ryzen": "processador", "amd ryzen": "processador", "intel core": "processador",
    "core i3": "processador", "core i5": "processador", "core i7": "processador",
    "core i9": "processador", "core ultra": "processador", "xeon": "processador",
    "threadripper": "processador", "athlon": "processador", "celeron": "processador",
    "placa mae": "placa_mae", "placa-mae": "placa_mae", "placas mae": "placa_mae",
    "motherboard": "placa_mae", "placa mae b550m": "placa_mae",
    "pneu": "pneu", "pneus": "pneu",
    "pecas automotivas": "pecas_automotivas", "peca automotiva": "pecas_automotivas",
    "automotivo": "pecas_automotivas", "pecas": "pecas_automotivas",
    "pecas auto": "pecas_automotivas", "peca auto": "pecas_automotivas",
    "micro ondas": "micro ondas", "microondas": "micro ondas",
    "liquidificador": "liquidificador", "liquidificadores": "liquidificador",
    "parfum": "perfume", "parfuns": "perfume",
    "relogio": "relogio", "relogios": "relogio",
    "fone": "fone", "fones": "fone", "fone de ouvido": "fone",
    "jogos": "jogos", "jogo": "jogos", "jogos de pc": "jogos", "jogos pc": "jogos",
    "jogos midia fisica": "jogos", "midia fisica": "jogos",
    "microfone": "microfone", "microfones": "microfone",
    "nintendo switch": "nintendo switch", "nintendo": "nintendo switch",
    "ar condicionado": "ar condicionado", "split": "ar condicionado",
    "gabinete": "gabinete", "gabinetes": "gabinete",
    "frigobar": "frigobar", "frigobares": "frigobar",
    "iphone": "iphone", "iphones": "iphone",
    "fechadura digital": "fechadura digital", "fechadura": "fechadura digital",
    "comida limpeza": "comida_lixo_limpeza",
    "acessorio peca": "acessorio_peca", "acessorios pecas": "acessorio_peca",
}

CATEGORIAS_FIXAS_PAINEL = [
    ("cafeteira", "cafeteira"),
    ("livro", "livro"),
    ("brinquedo", "brinquedo"),
    ("ventoinha_fan", "ventoinha"),
    ("ventilador", "ventilador"),
    ("headset", "headset"),
    ("comida_lixo_limpeza", "comida/lixo/limpeza"),
    ("pecas_automotivas", "peças automotivas"),
    ("pneu", "pneu"),
    ("processador", "processador"),
    ("placa_mae", "placa-mãe"),
    ("monitor", "monitor"),
    ("teclado", "teclado"),
]


def _normalizar_categoria_override(termo):
    tn = _normalizar_para_termos(termo)
    if not tn:
        return None
    if tn in _ALIASES_CATEGORIAS_OVERRIDE:
        return _ALIASES_CATEGORIAS_OVERRIDE[tn]
    return None


def _obter_escopo_filtros_locked(chat_id=None):
    if chat_id is None or str(chat_id).strip() == "":
        return FILTROS_DINAMICOS
    cid = _normalizar_chat_id(chat_id)
    if not cid:
        return None
    if _eh_id_principal_telegram(cid):
        return FILTROS_DINAMICOS
    ativos = FILTROS_DINAMICOS.get("grupos_ativos") or []
    grupos = FILTROS_DINAMICOS.get("grupos")
    if not isinstance(grupos, dict):
        grupos = {}
        FILTROS_DINAMICOS["grupos"] = grupos
    if cid in ativos:
        cfg = grupos.get(cid)
        if not isinstance(cfg, dict):
            cfg = _filtros_escopo_vazios()
            grupos[cid] = cfg
        return cfg
    return None


def _obter_escopo_filtros(chat_id=None, criar=False):
    with FILTROS_LOCK:
        escopo = _obter_escopo_filtros_locked(chat_id)
        if escopo is None and criar and chat_id is not None:
            return None
        return escopo


def _ler_escopo_filtros(chat_id=None):
    with FILTROS_LOCK:
        escopo = _obter_escopo_filtros_locked(chat_id)
        if escopo is None:
            return _filtros_escopo_vazios()
        return {
            "bloqueados_total": list(escopo.get("bloqueados_total") or []),
            "bloqueados_ate": [dict(x) if isinstance(x, dict) else x for x in (escopo.get("bloqueados_ate") or [])],
            "bloqueados_acima": [dict(x) if isinstance(x, dict) else x for x in (escopo.get("bloqueados_acima") or [])],
            "desativados_temporarios": dict(escopo.get("desativados_temporarios") or {}),
            "liberados_override": list(escopo.get("liberados_override") or []),
            "alertas_monitorados": [dict(x) for x in (escopo.get("alertas_monitorados") or []) if isinstance(x, dict)],
            "travas_so_bug": list(escopo.get("travas_so_bug") or []),
        }


def _grupo_convidado_ativo(chat_id):
    cid = _normalizar_chat_id(chat_id)
    if not cid or _eh_id_principal_telegram(cid):
        return False
    with FILTROS_LOCK:
        return cid in list(FILTROS_DINAMICOS.get("grupos_ativos") or [])


def _chats_grupos_ativos():
    with FILTROS_LOCK:
        return [
            cid for cid in (_normalizar_chat_id(x) for x in (FILTROS_DINAMICOS.get("grupos_ativos") or []))
            if cid and not _eh_id_principal_telegram(cid)
        ]


def carregar_filtros_dinamicos():
    with FILTROS_LOCK:
        return json.loads(json.dumps(FILTROS_DINAMICOS, ensure_ascii=False))


def carregar_filtros_grupo(chat_id):
    return _ler_escopo_filtros(chat_id)


def _gravar_filtros_dinamicos_arquivo():
    with FILTROS_LOCK:
        dados_norm = _normalizar_filtros_dinamicos(FILTROS_DINAMICOS)
        dados = json.dumps(dados_norm, ensure_ascii=False, indent=2)
    tmp = FILTROS_DINAMICOS_PATH.with_suffix('.json.tmp')
    tmp.write_text(dados, encoding='utf-8')
    os.replace(tmp, FILTROS_DINAMICOS_PATH)
    try:
        caminho = BASE_DIR.parent / 'REATOR' / 'filtros_ativos_backup.json'
        backup_payload = {
            "bloqueados_total": list(dados_norm.get("bloqueados_total") or []),
            "bloqueados_ate": list(dados_norm.get("bloqueados_ate") or []),
            "bloqueados_acima": list(dados_norm.get("bloqueados_acima") or []),
            "travas_so_bug": list(dados_norm.get("travas_so_bug") or []),
        }
        tmp2 = caminho.with_suffix('.json.tmp')
        tmp2.write_text(json.dumps(backup_payload, ensure_ascii=False, indent=2), encoding='utf-8')
        os.replace(tmp2, caminho)
    except Exception as e:
        log.warning('Falha ao salvar REATOR/filtros_ativos_backup.json: %s', e)

def salvar_filtros_dinamicos():
    try:
        with FILTROS_LOCK:
            _gravar_filtros_dinamicos_arquivo()
    except Exception as e:
        log.warning("Falha ao salvar filtros_dinamicos.json: %s", e)
    if _BACKUP_AUTOMATICO_ATIVO.is_set():
        threading.Thread(target=_backup_filtros_fixado, name="backup-filtros", daemon=True).start()
    _atualizar_backup_filtros_telegram()
    _salvar_backup_arquivo_local()


def _obter_filtros_atuivos():
    with FILTROS_LOCK:
        escopo = FILTROS_DINAMICOS
    bloqueados_total = escopo.get("bloqueados_total") or []
    bloqueados_ate = escopo.get("bloqueados_ate") or []
    bloqueados_acima = escopo.get("bloqueados_acima") or []
    travas_so_bug = escopo.get("travas_so_bug") or []
    return {
        "bloqueados_total": bloqueados_total,
        "bloqueados_ate": bloqueados_ate,
        "bloqueados_acima": bloqueados_acima,
        "travas_so_bug": travas_so_bug,
    }


def _formatar_filtros_para_backup(filtros):
    partes = []
    for t in filtros.get("bloqueados_total") or []:
        partes.append(str(t))
    for e in filtros.get("bloqueados_ate") or []:
        if isinstance(e, dict):
            partes.append(f"{e.get('termo', '')}:ate:{e.get('valor', 0)}")
        else:
            partes.append(str(e))
    for e in filtros.get("bloqueados_acima") or []:
        if isinstance(e, dict):
            partes.append(f"{e.get('termo', '')}:acima:{e.get('valor', 0)}")
        else:
            partes.append(str(e))
    for t in filtros.get("travas_so_bug") or []:
        partes.append(str(t))
    return ";".join(partes)


def _atualizar_backup_filtros_telegram():
    try:
        filtros = _obter_filtros_atuivos()
        texto = "_BACKUP_FILTROS_DINAMICOS\n" + _formatar_filtros_para_backup(filtros)
        token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
        chat_id_str = os.getenv("TELEGRAM_CHAT_ID", "").strip()
        if not token or not chat_id_str:
            return
        chat_id = int(_normalizar_chat_id(chat_id_str))
        url = f"https://api.telegram.org/bot{token}/sendMessage"
        mensagem = (
            f"🔒 <b>BACKUP DAS 32 TRAVAS ATIVAS</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━\n"
            f"{texto}\n"
            f"━━━━━━━━━━━━━━━━━━━━━━\n"
            f"Hora: {datetime.now(_TZ_BR).strftime('%H:%M:%S')}"
        )
        payload = {"chat_id": chat_id, "text": mensagem, "parse_mode": "HTML"}
        requests.post(url, json=payload, timeout=5)
    except Exception as e:
        log.warning("Falha ao atualizar backup de filtros no Telegram: %s", e)


def _salvar_backup_arquivo_local():
    try:
        filtros = _obter_filtros_atuivos()
        caminho = BASE_DIR.parent / "REATOR" / "filtros_ativos_backup.json"
        dados = json.dumps(filtros, ensure_ascii=False, indent=2)
        tmp = caminho.with_suffix(".json.tmp")
        tmp.write_text(dados, encoding="utf-8")
        os.replace(tmp, caminho)
    except Exception as e:
        log.warning("Falha ao salvar backup de filtros no arquivo local: %s", e)
    except Exception as e:
        log.warning("Falha ao carregar backup de filtros do arquivo local: %s", e)


def _margem_liberacao_dinamica(valor):
    try:
        v = float(valor)
    except (TypeError, ValueError):
        return 0.0
    if v <= 0:
        return 0.0
    return max(v * 0.10, 1.0)


def _limite_liberacao_dinamica(valor):
    try:
        v = float(valor)
    except (TypeError, ValueError):
        return 0.0
    return v + _margem_liberacao_dinamica(v)


def _override_em_texto(texto, overrides):
    if not texto:
        return False
    for termo in overrides or []:
        if _contem_termo(texto, [termo]):
            return True
        tn = _normalizar_para_termos(termo)
        if tn in ("parfum", "perfume", "perfumes", "parfuns") and _titulo_eh_perfume(texto):
            return True
        cat = _normalizar_categoria_override(termo)
        if cat:
            if cat == "perfume" and _titulo_eh_perfume(texto):
                return True
            termos_cat = CATEGORIAS_LIBERAVEIS_TERMOS.get(cat) or []
            if termos_cat and _contem_termo(texto, termos_cat):
                return True
    return False


def _filtro_em_override(texto, chat_id=None):
    escopo = _ler_escopo_filtros(chat_id)
    overrides = list(escopo.get("liberados_override") or [])
    return _override_em_texto(texto, overrides)


_TERMOS_JOGO_PLATAFORMAS_DYN = [
    "jogo", "jogos", "game", "games", "jogos de pc", "midia fisica",
    "playstation", "ps4", "ps5", "xbox", "nintendo", "switch",
    "steam", "nuuvem", "epic games", "epic", "gog", "ubisoft", "ea app",
    "xbox live", "xbox one", "xbox series", "playstation store",
    "nintendo switch", "game pass", "eshop", "dlc", "gift card",
    "helldivers", "ea fc", "fifa", "gta", "resident evil",
]
CATEGORIAS_LIBERAVEIS_TERMOS["jogos"] = list(_TERMOS_JOGO_PLATAFORMAS_DYN) + ["jogos de pc", "jogos pc"]


def _termo_dyn_e_jogo(termo):
    tn = _normalizar_para_termos(termo)
    return ("jogo" in tn) or ("midia fisica" in tn)


def _termo_dyn_e_fone(termo):
    tn = _normalizar_para_termos(termo)
    return ("fone" in tn) or ("ouvido" in tn and "fone" in tn)


def _termo_dyn_e_tv(termo):
    tn = _normalizar_para_termos(termo)
    return tn in ("tv", "smart tv", "smarttv", "televisor", "televisao")


def _termo_dyn_combina(termo, texto):
    """v8.7: travas de jogos (ex: 'jogos de pc') casam tambem com plataformas/lojas/titulos.
    v9.0: trava 'Fone de Ouvido' casa com fone/earbuds/tws/modelos."""
    partes = [p.strip() for p in str(termo or "").split(",") if p.strip()]
    if _contem_termo(texto, partes or [termo]):
        return True
    tn = _normalizar_para_termos(termo)
    if tn in ("parfum", "perfume", "perfumes", "parfuns") and _titulo_eh_perfume(texto):
        return True
    if _termo_dyn_e_fone(termo) and _contem_termo(texto, TERMOS_FONE_BLOQUEIO):
        return True
    if _termo_dyn_e_tv(termo) and _contem_termo(texto, TERMOS_TV_BLOQUEIO):
        return True
    if _termo_dyn_e_jogo(termo) and _contem_termo(texto, _TERMOS_JOGO_PLATAFORMAS_DYN):
        try:
            if eh_console_valido(texto):
                return False
        except Exception:
            pass
        return True
    return False


def _texto_tem_regra_dinamica(texto, chat_id=None):
    if not texto:
        return False
    escopo = _ler_escopo_filtros(chat_id)
    termos = list(escopo.get("bloqueados_total") or [])
    for entrada in list(escopo.get("bloqueados_ate") or []) + list(escopo.get("bloqueados_acima") or []):
        if isinstance(entrada, dict) and entrada.get("termo"):
            termos.append(entrada.get("termo"))
    for termo in termos:
        try:
            if _termo_dyn_combina(termo, texto):
                return True
        except Exception:
            continue
    return False


def _texto_casa_trava_configurada(texto, chat_id=None):
    if not texto:
        return False
    escopo = _ler_escopo_filtros(chat_id)
    for termo in escopo.get("bloqueados_total") or []:
        if _termo_dyn_combina(termo, texto):
            return True
    for chave in ("bloqueados_ate", "bloqueados_acima"):
        for entrada in escopo.get(chave) or []:
            if not isinstance(entrada, dict) or entrada.get("ativo") is False:
                continue
            termo = entrada.get("termo") or ""
            if termo and _termo_dyn_combina(termo, texto):
                return True
    for termo in escopo.get("travas_so_bug") or []:
        if _termo_dyn_combina(termo, texto):
            return True
    return False


def aplicar_filtros_dinamicos(texto, preco=None, preco_antigo=None, chat_id=None):
    if not texto:
        return False, None
    escopo = _ler_escopo_filtros(chat_id)
    total = list(escopo.get("bloqueados_total") or [])
    ate = list(escopo.get("bloqueados_ate") or [])
    acima = list(escopo.get("bloqueados_acima") or [])
    desativados = dict(escopo.get("desativados_temporarios") or {})
    overrides = list(escopo.get("liberados_override") or [])
    if _override_em_texto(texto, overrides):
        return False, None
    if tem_sinal_bug_explicito(texto):
        return False, None
    agora = time.time()
    for termo, expira in desativados.items():
        try:
            if float(expira) > agora and _contem_termo(texto, [termo]):
                return True, "desativado_temporario"
        except (TypeError, ValueError):
            continue
    for termo in total:
        if _termo_dyn_combina(termo, texto):
            if _termo_dyn_e_jogo(termo) and _jogo_pode_passar(texto, preco, preco_antigo):
                continue
            return True, "bloqueado_total"
    for entrada in list(ate) + list(acima):
        termo = entrada.get("termo") if isinstance(entrada, dict) else ""
        if not termo or not _termo_dyn_combina(termo, texto):
            continue
        if entrada.get("ativo") is False:
            continue
        if _termo_dyn_e_jogo(termo) and _jogo_pode_passar(texto, preco, preco_antigo):
            continue
        try:
            limite = float(entrada.get("valor"))
        except (TypeError, ValueError):
            continue
        if preco is None or float(preco) > limite + 1e-9:
            return True, "bloqueado_ate_atingir_valor"
    return False, None


def _remover_termo_dos_filtros(termo, chat_id=None):
    alvo = _normalizar_para_termos(termo)
    if not alvo:
        return False
    removeu = False
    with FILTROS_LOCK:
        escopo = _obter_escopo_filtros_locked(chat_id)
        if escopo is None:
            return False

        def mesmo(valor):
            return _normalizar_para_termos(valor) == alvo

        total = escopo.get("bloqueados_total") or []
        nova = [t for t in total if not mesmo(t)]
        if len(nova) != len(total):
            escopo["bloqueados_total"] = nova
            removeu = True
        for chave in ("bloqueados_ate", "bloqueados_acima"):
            lista = escopo.get(chave) or []
            nova = [e for e in lista if not (isinstance(e, dict) and mesmo(e.get("termo")))]
            if len(nova) != len(lista):
                escopo[chave] = nova
                removeu = True
        desativados = escopo.get("desativados_temporarios") or {}
        for t in list(desativados.keys()):
            if mesmo(t):
                desativados.pop(t, None)
                removeu = True
        overrides = escopo.get("liberados_override") or []
        nova_override = [t for t in overrides if not mesmo(t)]
        if len(nova_override) != len(overrides):
            escopo["liberados_override"] = nova_override
            removeu = True
        so_bug = escopo.get("travas_so_bug") or []
        nova_so_bug = [t for t in so_bug if not mesmo(t)]
        if len(nova_so_bug) != len(so_bug):
            escopo["travas_so_bug"] = nova_so_bug
            removeu = True
    return removeu


def _adicionar_bloqueio_dinamico(termo, valor=None, chat_id=None, modo=None):
    termo = str(termo or "").strip()
    if not termo:
        return False
    if _obter_escopo_filtros(chat_id) is None:
        return False
    _remover_termo_dos_filtros(termo, chat_id=chat_id)
    with FILTROS_LOCK:
        escopo = _obter_escopo_filtros_locked(chat_id)
        if escopo is None:
            return False
        override = escopo.get("liberados_override") or []
        escopo["liberados_override"] = [
            t for t in override if _normalizar_para_termos(t) != _normalizar_para_termos(termo)
        ]
        if valor is None:
            escopo.setdefault("bloqueados_total", []).append(termo)
        else:
            valor = round(float(valor), 2)
            entrada = {"termo": termo, "valor": valor, "ativo": True}
            if modo == "acima":
                escopo.setdefault("bloqueados_acima", []).append(dict(entrada))
            elif modo == "ate":
                escopo.setdefault("bloqueados_ate", []).append(dict(entrada))
            else:
                escopo.setdefault("bloqueados_ate", []).append(dict(entrada))
                escopo.setdefault("bloqueados_acima", []).append(dict(entrada))
    salvar_filtros_dinamicos()
    return True


def _criar_filtro_por_modo(modo, termo, valor=None, chat_id=None):
    modo = str(modo or "total").strip().lower()
    termo = str(termo or "").strip()
    if not termo:
        return False
    if modo in ("liberar", "liberado", "override"):
        return _adicionar_liberacao_override(termo, chat_id=chat_id, remover_bloqueios=True)
    if modo in ("ate", "até", "faixa"):
        if valor is None:
            return False
        return _adicionar_bloqueio_dinamico(termo, valor, chat_id=chat_id, modo="ate")
    if modo in ("acima", "acima_de"):
        if valor is None:
            return False
        return _adicionar_bloqueio_dinamico(termo, valor, chat_id=chat_id, modo="acima")
    return _adicionar_bloqueio_dinamico(termo, chat_id=chat_id, modo="total")


def _limpar_filtros_escopo(chat_id=None):
    with FILTROS_LOCK:
        escopo = _obter_escopo_filtros_locked(chat_id) if chat_id is not None else FILTROS_DINAMICOS
        if escopo is None:
            return False
        escopo["bloqueados_total"] = []
        escopo["bloqueados_ate"] = []
        escopo["bloqueados_acima"] = []
        escopo["desativados_temporarios"] = {}
        escopo["liberados_override"] = []
        escopo["travas_so_bug"] = []
        _sincronizar_travas_padrao_escopo(escopo)
    salvar_filtros_dinamicos()
    return True


def _adicionar_liberacao_override(termo, chat_id=None, remover_bloqueios=True):
    termo = str(termo or "").strip()
    if not termo:
        return False
    if _obter_escopo_filtros(chat_id) is None:
        return False
    if remover_bloqueios:
        _remover_termo_dos_filtros(termo, chat_id=chat_id)
    with FILTROS_LOCK:
        escopo = _obter_escopo_filtros_locked(chat_id)
        if escopo is None:
            return False
        override = escopo.get("liberados_override") or []
        if not any(_normalizar_para_termos(t) == _normalizar_para_termos(termo) for t in override):
            override.append(termo)
        escopo["liberados_override"] = override
    salvar_filtros_dinamicos()
    return True


def _definir_trava_so_bug(termo, chat_id=None):
    termo = str(termo or "").strip()
    if not termo or _obter_escopo_filtros(chat_id) is None:
        return False
    _remover_termo_dos_filtros(termo, chat_id=chat_id)
    with FILTROS_LOCK:
        escopo = _obter_escopo_filtros_locked(chat_id)
        if escopo is None:
            return False
        alvo = _normalizar_para_termos(termo)
        override = escopo.get("liberados_override") or []
        escopo["liberados_override"] = [
            t for t in override if _normalizar_para_termos(t) != alvo
        ]
        so_bug = escopo.get("travas_so_bug") or []
        if not any(_normalizar_para_termos(t) == alvo for t in so_bug):
            so_bug.append(termo)
        escopo["travas_so_bug"] = so_bug
    salvar_filtros_dinamicos()
    return True


def _remover_override_especifico(termo, chat_id=None):
    alvo = _normalizar_para_termos(termo)
    if not alvo:
        return False
    with FILTROS_LOCK:
        escopo = _obter_escopo_filtros_locked(chat_id)
        if escopo is None:
            return False
        overrides = escopo.get("liberados_override") or []
        nova = [t for t in overrides if _normalizar_para_termos(t) != alvo]
        removeu = len(nova) != len(overrides)
        if removeu:
            escopo["liberados_override"] = nova
    return removeu


def _adicionar_alerta_monitorado(alerta):
    if not isinstance(alerta, dict):
        return None
    item = dict(alerta)
    item.setdefault("id", uuid.uuid4().hex[:10])
    item.setdefault("criado_em", time.time())
    item.setdefault("ativo", True)
    item.setdefault("ultimo_alerta_ts", 0.0)
    item.setdefault("ultimo_preco_alertado", None)
    chat_id = item.get("chat_id")
    cid = _normalizar_chat_id(chat_id)
    with FILTROS_LOCK:
        escopo = None
        if cid and not _eh_id_principal_telegram(cid):
            ativos = FILTROS_DINAMICOS.get("grupos_ativos") or []
            if cid in ativos:
                escopo = _obter_escopo_filtros_locked(cid)
        if escopo is None:
            escopo = FILTROS_DINAMICOS
        alertas = escopo.setdefault("alertas_monitorados", [])
        alertas.append(item)
    salvar_filtros_dinamicos()
    return item


def _remover_alerta_monitorado(alerta_id, chat_id=None):
    with FILTROS_LOCK:
        escopo = _obter_escopo_filtros_locked(chat_id) if chat_id is not None else FILTROS_DINAMICOS
        if escopo is None:
            escopo = FILTROS_DINAMICOS
        alertas = escopo.get("alertas_monitorados") or []
        nova = [a for a in alertas if str(a.get("id")) != str(alerta_id)]
        removeu = len(nova) != len(alertas)
        if removeu:
            escopo["alertas_monitorados"] = nova
    if removeu:
        salvar_filtros_dinamicos()
    return removeu


def _atualizar_alerta_monitorado(alerta_id, chat_id=None, **campos):
    with FILTROS_LOCK:
        escopo = _obter_escopo_filtros_locked(chat_id) if chat_id is not None else FILTROS_DINAMICOS
        if escopo is None:
            escopo = FILTROS_DINAMICOS
        for alerta in escopo.get("alertas_monitorados") or []:
            if str(alerta.get("id")) == str(alerta_id):
                alerta.update(campos)
                break
    salvar_filtros_dinamicos()


def _remover_ruido_preco(texto):
    """Remove valores de parcelas e frete para nao confundir com preco final do produto."""
    t = str(texto or "")
    num = r"[0-9]{1,3}(?:\.[0-9]{3})+(?:,[0-9]{2})?|[0-9]+(?:[.,][0-9]{1,2})?"
    # parcelas: "12x de R$ 99,90", "em ate 10x sem juros de R$ 9,90", "12x R$ 9,90"
    t = re.sub(
        rf"(?i)\b(?:em\s+)?(?:at[eé]\s+)?\d{{1,2}}\s*x(?:\s+(?:sem\s+juros|s/\s*juros|de|por|apenas|no\s+cart[aã]o|no\s+pix)){{0,4}}\s*:?\s*(?:apenas\s+)?r\$\s*(?:{num})",
        " ",
        t,
    )
    # "frete R$ 9,90", "frete de R$ 9,90", "entrega: R$ 9,90"
    t = re.sub(
        rf"(?i)\b(?:frete|entrega)\b(?:\s+(?:gr[aá]tis))?(?:\s*(?:de|por|a partir de|:))?\s*r\$\s*(?:{num})",
        " ",
        t,
    )
    # "R$ 9,90 de frete" / "R$ 9,90 frete"
    t = re.sub(
        rf"(?i)r\$\s*(?:{num})\s*(?:de\s+)?(?:frete|entrega)\b",
        " ",
        t,
    )
    t = re.sub(
        rf"(?i)\br\$\s*(?:{num})\s*(?:(?:de\s+)?off\b|de\s+(?:cupom|cupons|desconto|economia|cashback)\b)",
        " ",
        t,
    )
    t = re.sub(
        rf"(?i)\b(?:cupom|cupons|desconto|economize|economia|cashback)\b(?:\s+de\s+desconto)?(?:\s+(?:de|no\s+valor\s+de))?\s*:?\s*r\$\s*(?:{num})(?:\s+(?:de\s+)?off\b)?",
        " ",
        t,
    )
    return t


def _tem_indicador_monetario(texto_ao_redor):
    """Verifica se ha indicador monetario antes do numero (R$, BRL, por, valor, preco, etc.)."""
    indicadores = [r"r\$", r"brl", r"por ", r"valor ", r"preco", r"preço", r"a vista ", r"à vista ", r"no pix "]
    for ind in indicadores:
        if re.search(rf"(?i){ind}", texto_ao_redor):
            return True
    return False


def _eh_tamanho_tela(texto_normalizado, termo_original):
    """Verifica se o numero representa tamanho de polegada de tela que deve ser ignorado."""
    # Palavras de especificacao de tela que acompanham o numero
    palavras_tela = [
        "amoled", "display", "tela", "inch", "pol", "hd", "fhd",
        "watch", "smartwatch", "celular", "smartphone", "tablet", "tv", "monitor"
    ]
    # Se o texto tem palavras de tela proximas, bloquear
    for palavra in palavras_tela:
        if palavra in texto_normalizado:
            return True
    # Tambem verificar se o termo original contem essas palavras
    for palavra in palavras_tela:
        if palavra.lower() in termo_original.lower():
            return True
    return False


def _contexto_e_medida_ou_capacidade(contexto_texto):
    """Verifica se o contexto ao redor do numero e sobre medida, peso, volume, capacidade ou parcelas.
    Se for, o numero nao deve ser extraido como preco."""
    if not contexto_texto:
        return False
    t = contexto_texto.lower()
    
    # Tela/Dimensao: pol, polegadas, inch, mm, cm, m, km
    palavras_tela = ["pol", "polegadas", "inch", "mm", "cm", "m", "km"]
    for p in palavras_tela:
        if re.search(rf"(?<![a-z0-9]){re.escape}(p)(?![a-z0-9])", t):
            return True
    
    # Peso/Volume: g, kg, mg, ml, l, litro, litros
    palavras_peso = ["g", "kg", "mg", "ml", "l", "litro", "litros"]
    for p in palavras_peso:
        # Verificar "5g", "2kg" (numero seguido da unidade)
        if re.search(rf"\b\d+\s*{re.escape}(p)\b", t):
            return True
        # Verificar " g ", " kg " (espaco + unidade + espaco)
        if f" {p} " in t or f"{p} " in t:
            return True
    
    # Hardware/Energia: gb, tb, mb, hz, khz, w, watts, kw, v, volts, mah, btu, btu, mp, fps, rpm, db
    palavras_hardware = ["gb", "tb", "mb", "hz", "khz", "w", "watts", "kw", "v", "volts", "mah", "btu", "btps", "mp", "fps", "rpm", "db"]
    for p in palavras_hardware:
        if re.search(rf"\b{re.escape}(p)\b", t):
            return True
    
    # Parcelas/Qtd: "10x", "12x" - numero seguido de x
    if re.search(r"\b\d+\s*x\b", t):
        return True
    # Unidades: "un", "unidades", "pares", "pecas", "peças", "capsulas", "cápsulas"
    palavras_qtd = ["un", "unidades", "pares", "pecas", "peças", "capsulas", "cápsulas"]
    for p in palavras_qtd:
        if re.search(rf"\b{re.escape}(p)\b", t):
            return True
    
    return False


def _extrair_todos_precos(texto):
    t = _remover_ruido_preco(texto)
    precos = []
    vistos = set()

    def _add(pos, val, contexto=""):
        if val is None or pos in vistos:
            return
        # Regra nova: numero sozinho sem indicador monetario nao e preco
        # Verificar se ha indicador monetario no contexto
        if not _tem_indicador_monetario(contexto):
            # Se e numero com contexto de medida/peso/volume/parcelas, ignorar totalmente
            if _contexto_e_medida_ou_capacidade(contexto):
                return
            # Bonus: se for numero pequeno com ponto decimal seguido de palavras de tela, ignorar
            if re.search(r"(?<![\d.,])(\d+\.\d+)(?![\d.,])", contexto or ""):
                # Verificar se proximo a palavras de tela
                if _eh_tamanho_tela(contexto or "", ""):
                    return
        vistos.add(pos)
        precos.append((pos, val))

    for m in re.finditer(r"(?:(\d{1,2})\s*x\s*(?:de)?\s*)?(r\$\s*([0-9]{1,3}(?:\.[0-9]{3})+(?:,[0-9]{2})?|[0-9]+(?:,[0-9]{2})?))", t, re.IGNORECASE):
        if m.group(1):
            continue
        antes = t[max(0, m.start()-15):m.start()].lower()
        if re.search(r"\d+\s*x\s*$", antes):
            continue
        contexto = t[max(0, m.start()-20):m.end()+20].lower()
        _add(m.start(), _parse_brl(m.group(3)), contexto)

    num_sem_rs = r"[0-9]{1,3}(?:\.[0-9]{3})+(?:,[0-9]{2})?|[0-9]+,[0-9]{2}|[0-9]+\.[0-9]{2}"
    for m in re.finditer(
        rf"(?i)(?<![a-z0-9])(?:por|sai\s+por|fica\s+por|apenas|a\s*vista|à\s*vista|agora|caiu\s+para|de)\s*:?\s*({num_sem_rs})",
        t,
    ):
        antes = t[max(0, m.start()-15):m.start()].lower()
        if re.search(r"\d+\s*x\s*$", antes):
            continue
        contexto = t[max(0, m.start()-20):m.end()+20].lower()
        # Nova regra: nao aceita numero como preco se nao vier imediatamente antecedido por indicador monetario
        if not _tem_indicador_monetario(contexto):
            # Verificar se e tamanho de tela (2.07, 6.59, etc. proximo a palavras de espec)
            if _eh_tamanho_tela(contexto, ""):
                continue
            # Se nao tem indicador monetario, nao e preco
            continue
        _add(m.start(1), _parse_brl(m.group(1)), contexto)

    for m in re.finditer(
        rf"(?i)(?<![a-z0-9])({num_sem_rs})\s*(?:à|a)\s*vista", t):
        contexto = t[max(0, m.start()-20):m.end()+20].lower()
        if not _tem_indicador_monetario(contexto):
            if _eh_tamanho_tela(contexto, ""):
                continue
            continue
        _add(m.start(1), _parse_brl(m.group(1)), contexto)

    for m in re.finditer(r"(?<![\d.,])([0-9]+[.,][0-9]{2})(?![\d.,])", t):
        contexto = t[max(0, m.start()-20):m.end()+20].lower()
        # Nova regra: numero com ponto decimal sozinho nao e preco sem indicador monetario
        # Se for tamanho de tela como 2.07, 1.43, 6.59, bloquear
        if _eh_tamanho_tela(contexto, ""):
            continue
        # Verificar se ha indicador monetario proximo
        if not _tem_indicador_monetario(contexto):
            continue
        _add(m.start(1), _parse_brl(m.group(1)), contexto)

    precos.sort(key=lambda x: x[0])
    return precos


def extrair_preco_atual_e_antigo(texto):
    """Retorna (atual, antigo) apenas quando houver comparacao explicita de preco."""
    t = _remover_ruido_preco(texto)
    tem_comparacao = bool(re.search(
        r"(?i)(\bde\s*:?\s*r?\$|\bera\s*:?\s*r?\$|\bantes\b|\bagora\b|"
        r"\bpor\s+(?:apenas\s+)?r?\$|\bpor\s+(?:apenas\s+)?\d|"
        r"\b(?:a|à)\s*vista\s*\d|\b\d+[,.]\d{2}\s*(?:a|à)\s*vista|"
        r"->|→|\b\d{1,2}%\s*off\b|\b\d{1,2}%\s*de\s*desconto\b)",
        t,
    ))
    if not tem_comparacao:
        return (None, None)

    num = r"[0-9]{1,3}(?:\.[0-9]{3})+(?:,[0-9]{2})?|[0-9]+,[0-9]{2}|[0-9]+\.[0-9]{2}|[0-9]+"
    m = re.search(r"(?i)\bde\s*:?\s*r\$\s*([0-9\.,]+)\s*(?:por(?:\s+apenas)?|sai por|fica por|agora|caiu para|->|→)\s*:?\s*r\$\s*([0-9\.,]+)", t)
    if m:
        antigo = _parse_brl(m.group(1))
        atual = _parse_brl(m.group(2))
        if antigo is not None and atual is not None and antigo > atual:
            return atual, antigo
    m2 = re.search(r"(?i)\b(?:era|antes)\s*:?\s*r\$\s*([0-9\.,]+).{0,40}?(?:agora|por|hoje)\s*:?\s*r\$\s*([0-9\.,]+)", t)
    if m2:
        antigo = _parse_brl(m2.group(1))
        atual = _parse_brl(m2.group(2))
        if antigo is not None and atual is not None and antigo > atual:
            return atual, antigo
    m3 = re.search(r"(?i)r\$\s*([0-9\.,]+)\s*(?:->|→)\s*r\$\s*([0-9\.,]+)", t)
    if m3:
        a = _parse_brl(m3.group(1))
        b = _parse_brl(m3.group(2))
        if a is not None and b is not None:
            if a > b:
                return b, a
            if b > a:
                return a, b
    m4 = re.search(r"(?i)(?:por(?:\s+apenas)?|agora|sai por|fica por)\s*:?\s*r\$\s*([0-9\.,]+)", t)
    if m4:
        atual = _parse_brl(m4.group(1))
        precos = _extrair_todos_precos(t)
        maiores = [v for _, v in precos if atual is not None and v > atual * 1.5]
        if atual is not None and maiores:
            return atual, max(maiores)
    m5 = re.search(
        rf"(?i)\bde\s*:?\s*({num})\s*(?:por|sai por|fica por|agora|caiu para|->|→)\s*:?\s*({num})",
        t,
    )
    if m5:
        antigo = _parse_brl(m5.group(1))
        atual = _parse_brl(m5.group(2))
        if antigo is not None and atual is not None and antigo > atual:
            return atual, antigo
    m6 = re.search(
        rf"(?i)\b(?:era|antes)\s*:?\s*({num}).{{0,40}}?(?:agora|por|hoje)\s*:?\s*({num})",
        t,
    )
    if m6:
        antigo = _parse_brl(m6.group(1))
        atual = _parse_brl(m6.group(2))
        if antigo is not None and atual is not None and antigo > atual:
            return atual, antigo
    m7 = re.search(
        rf"(?i)(?:por|apenas|a\s*vista|à\s*vista|agora|sai por|fica por)\s*:?\s*({num})",
        t,
    )
    if m7:
        atual = _parse_brl(m7.group(1))
        precos = _extrair_todos_precos(t)
        maiores = [v for _, v in precos if atual is not None and v > atual * 1.5]
        if atual is not None and maiores:
            return atual, max(maiores)
    return (None, None)


def extrair_preco(texto):
    """Extrai preco em BRL. Corrige casos como R$ 1480 (nao 148).
    Regras rigidas: somente aceita preco com indicador monetario visivel."""
    t = _remover_ruido_preco(texto)
    
    # Regra 1: Indicador monetario obrigatorio - numero sozinho nao e preco
    # Verificar se o texto tem indicador monetario antes de qualquer extraccao
    texto_limpo = _normalizar_para_termos_so_bug(texto)
    
    # Bloqueio: se o produto for eletronico de alto valor e o preco for suspeito (< R$ 50),
    # verificar coerencia antes de aceitar
    
    m_por = re.search(
        r"(?:por|sai por|fica por|por apenas|agora|caiu para)\s*:?\s*r\$\s*([0-9]{1,3}(?:\.[0-9]{3})+(?:,[0-9]{2})?|[0-9]+(?:,[0-9]{2})?)",
        t,
        re.IGNORECASE,
    )
    if m_por:
        val = _parse_brl(m_por.group(1))
        if val is not None:
            return val
    
    precos = _extrair_todos_precos(t)
    vals = [v for _, v in precos]
    if not vals:
        m = re.search(r"r\$\s*([0-9]{1,3}(?:\.[0-9]{3})+(?:,[0-9]{2})?|[0-9]+(?:,[0-9]{2})?)", t, re.IGNORECASE)
        if m:
            return _parse_brl(m.group(1))
        return None
    if len(vals) == 1:
        return vals[0]
    atual, _ = extrair_preco_atual_e_antigo(t)
    if atual is not None:
        return atual
    return min(vals)


def _eh_eletronico_alto_valor(texto):
    """Sempre retorna False: nao bloqueia precos basados em categoria de produto."""
    return False


def _preco_confirmado_pela_loja(texto, preco_candidato):
    """Verifica se o preco candidato eh confirmado pela pagina oficial da loja."""
    # Verificar JSON-LD ou structured data no texto
    # Procurar por preco que corresponda exatamente
    import re as re_mod
    # Procurar precos no formato R$ X,XX no texto
    precos_no_texto = re_mod.findall(r"r\$\s*([0-9]{1,3}(?:,[0-9]{2})?)", texto_lower)
    for p in precos_no_texto:
        try:
            if float(p.replace(",", ".")) == preco_candidato:
                return True
        except ValueError:
            continue
    # Verificar tbm no formato com ponto milhar
    precos_no_texto2 = re_mod.findall(r"r\$\s*([0-9.,]+)", texto_lower)
    for p in precos_no_texto2:
        try:
            val = float(p.replace(".", "").replace(",", "."))
            if abs(val - preco_candidato) < 0.01:
                return True
        except ValueError:
            continue
    return False


def _parse_brl(bruto):
    if bruto is None:
        return None
    s = str(bruto).strip().replace("R$", "").replace(" ", "")
    if not s:
        return None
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
        if len(partes) > 2 or (len(partes) == 2 and len(partes[1]) == 3):
            s = s.replace(".", "")
        # senao deixa como decimal
    try:
        return float(s)
    except Exception:
        return None


def _requisitar_com_retorno_403_429(session, url, timeout=10, tentativas=3):
    """Faz requisicao HTTP com retry em 403/429 para evitar bloqueios temporarios."""
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
        "Accept-Language": "pt-BR,pt;q=0.9,en-US;q=0.8,en;q=0.7",
        "Cache-Control": "no-cache",
        "Pragma": "no-cache",
        "Connection": "keep-alive",
    }
    for tentativa in range(tentativas):
        try:
            r = session.get(url, timeout=timeout, headers=headers)
            status = getattr(r, "status_code", 0)
            if status in (403, 429):
                wait = 2 ** (tentativa + 1)
                log.warning("Status %s em %s; tentando novamente em %ss (tentativa %d)", status, url, wait, tentativa + 1)
                time.sleep(wait)
                continue
            return r
        except Exception as e:
            if tentativa < tentativas - 1:
                wait = 2 ** (tentativa + 1)
                log.debug("Excecao em %s: %s; retry em %ss", url, e, wait)
                time.sleep(wait)
            else:
                raise
    return None


def contem_alguma(texto, palavras):
    t = normalizar(texto)
    return any(normalizar(p) in t for p in palavras)


def contem_palavra_chave_nicho(texto):
    return contem_alguma(texto, CONFIG.get("palavras_chave_nicho", []))


def eh_acessorio_ou_peca(texto):
    """Bloqueia acessorios/pecas (capa, cabo, pelicula, suporte, controle, reparo etc.)."""
    t = normalizar(texto)
    achados = []
    for p in CONFIG.get("palavras_acessorio", []):
        pn = normalizar(p).strip()
        if not pn:
            continue
        padrao = r"(?<![a-z0-9])" + re.escape(pn) + r"s?(?![a-z0-9])"
        if re.search(padrao, t):
            achados.append(pn)
    if not achados:
        return False
    # permite console anunciado com controle incluso (ex: "Console PS5 com 1 controle")
    if all(a == "controle" for a in achados):
        tem_console = re.search(r"(?<![a-z0-9])(console|xbox series|nintendo switch)(?![a-z0-9])", t)
        if tem_console and not re.match(r"\s*controle\b", t):
            return False
    return True


def contem_palavra_chave_notebook(texto):
    return contem_alguma(texto, CONFIG.get("palavras_chave_notebook", []))


def contem_palavra_proibida(texto):
    return contem_alguma(texto, CONFIG.get("palavras_proibidas", []))


def contem_proibida_bug_extremo(texto):
    return _contem_termo(texto, CONFIG.get("palavras_proibidas_bug_extremo", []))


SUPERFLUOS = [
    "ventoinha", "cooler", "fan", "mouse", "mousepad", "cabo", "adaptador",
    "capinha", "capa", "pelicula", "película", "adesivo", "parafuso", "suporte", "chaveiro",
]

TERMOS_FORA_NICHO = [
    "ventoinha", "cooler", "fan",
    "comida", "chocolate", "whey", "suplemento", "cafe", "prato", "copo", "talher",
    "panela", "frigideira",
    "roupa", "camiseta", "camisa", "calca", "vestido", "blusa", "blusinha", "jaqueta",
    "moletom", "bermuda", "shorts", "pijama", "cueca", "sutia", "sandalia", "tenis",
    "sapato", "calcado", "botina", "moda fitness",
    "cosmetico", "perfume", "maquiagem", "batom", "creme", "shampoo", "condicionador",
    "sabonete", "desodorante", "hidratante", "esmalte", "fralda", "absorvente",
    "escova de dente", "pasta de dente",
    "brinquedo", "lego", "boneco", "boneca", "carrinho", "hot wheels", "pelucia",
    "quebra cabeca", "funko", "barbie", "nerf", "jogo de tabuleiro",
    "mochila", "bolsa", "mala de viagem",
    "livro", "livros", "hq", "manga", "edicao de", "capa dura", "caneta", "caderno", "papelaria",
    "furadeira", "parafusadeira", "ferramenta", "jardim", "racao", "coleira",
    "detergente", "desinfetante", "papel higienico", "produto de limpeza",
    "violao", "guitarra", "instrumento musical", "bicicleta", "patinete",
    "pneu", "oleo de motor", "automotivo", "tinta", "cimento", "porcelanato",
]

TERMOS_JOGOS_TITULOS = [
    "god of war", "ragnarok", "spider man", "the last of us", "horizon",
    "gran turismo", "ea sports fc", "ea fc", "fifa", "hogwarts", "resident evil",
    "mortal kombat", "final fantasy", "cyberpunk", "gta", "zelda", "mario",
    "pokemon", "wukong", "call of duty", "assassin s creed", "assassins creed",
    "elden ring", "helldivers",
]

TERMOS_JOGO_BLOQUEIO_ABSOLUTO = TERMOS_JOGOS_TITULOS + [
    "steam", "nuuvem", "epic games", "gog", "ubisoft", "ea app", "playstation store",
    "xbox live", "eshop", "jogo", "jogos", "game", "games",
    "midia fisica", "dlc", "gift card", "a way out",
    "playstation hits", "ps4", "playstation 4", "xbox one", "xbox 360",
    "ps3", "playstation 3", "assinatura ps plus", "game pass",
]

TERMOS_JOGOS = TERMOS_JOGO_BLOQUEIO_ABSOLUTO + [
    "edicao", "edicoes", "edition", "disco",
]

TERMOS_PLATAFORMA_CONSOLE = [
    "ps5", "ps 5", "playstation 5", "playstation5", "xbox series", "nintendo switch",
]

# v8.7: termos de jogos/plataformas usados no matching case-insensitive e sem acentos
TERMOS_JOGOS_V87 = TERMOS_JOGO_BLOQUEIO_ABSOLUTO + [
    "jogo", "jogos", "game", "games", "playstation", "ps4", "ps5",
    "xbox", "nintendo", "switch", "steam", "nuuvem", "epic games",
    "gog", "game pass", "midia fisica", "helldivers", "ea fc",
    "fifa", "gta", "resident evil",
]

TERMOS_NAO_PRODUTO = [
    "gift card", "cartao presente", "vale presente", "vale compras", "voucher",
    "assinatura ps plus", "playstation plus", "game pass", "xbox game pass", "xbox live",
    "recarga", "ingresso", "passagem aerea", "seguro", "consorcio",
    "emprestimo", "financiamento",
]

TERMOS_TITULO_GENERICO = {
    "promocao", "promocoes", "promo", "promos", "oferta", "ofertas", "ofertao",
    "relampago", "imperdivel", "imperdiveis", "queima", "estoque", "liquidacao", "liquidacoes",
    "desconto", "descontos", "cupom", "cupons", "frete", "gratis", "off",
    "aproveite", "aproveita", "confira", "corre", "correndo", "clique", "link",
    "agora", "hoje", "dia", "dias", "semana", "so", "apenas", "super", "mega", "hiper",
    "achados", "achadinhos", "selecao", "resumo", "lista", "top", "melhor", "melhores",
    "barato", "barata", "arrasou", "ultimas", "ultima", "unidades", "unidade", "limitado", "limitada",
    "geral", "total", "todos", "todas", "para", "com", "sem", "por", "de", "da", "do", "das", "dos",
    "em", "no", "na", "nos", "nas", "e", "ou", "a", "o", "as", "os", "um", "uma",
    "pix", "cartao", "boleto", "amazon", "shopee", "magalu", "magazine", "luiza",
    "mercado", "livre", "mercadolivre", "aliexpress", "shein", "americanas",
    "casas", "bahia", "ponto", "frio",
}


def eh_console_valido(texto):
    if _contem_termo(texto, TERMOS_NAO_PRODUTO):
        return False
    if not _contem_termo(texto, ["console", "bundle"]):
        return False
    if not _contem_termo(texto, TERMOS_PLATAFORMA_CONSOLE):
        return False
    if _contem_termo(texto, TERMOS_JOGO_BLOQUEIO_ABSOLUTO):
        return False
    if _contem_termo(texto, TERMOS_FORA_NICHO):
        return False
    return True


def item_de_jogo_bloqueado(texto):
    """v8.7: bloqueio de jogos/lojas/plataformas (case-insensitive, sem acentos).

    Unica excecao de hardware: console fisico (console/bundle + plataforma).
    """
    if not _contem_termo(texto, TERMOS_JOGOS_V87):
        return False
    if eh_console_valido(texto):
        return False
    return True


def _jogo_pode_passar(texto, preco, preco_antigo=None):
    """v8.7: jogo so passa se for R$ 0,00 / GRATIS / 100% OFF (nunca pago)."""
    try:
        if float(preco) <= 0.01:
            return True
    except (TypeError, ValueError):
        pass
    tn = _normalizar_para_termos(texto)
    if "de graca" in tn:
        return True
    if re.search(r"(?<!frete )\bgratis\b", tn):
        return True
    if re.search(r"\b100\s*(?:%|porcento)?\s*off\b", tn):
        return True
    if re.search(r"\br\s*0\s*0{1,2}\b", tn):
        return True
    return False


TERMOS_CAFETEIRA_BLOQUEIO = [
    "cafeteira", "cafeteiras", "nespresso", "dolce gusto", "tres coracoes",
]
TERMOS_LIVRO_BLOQUEIO = [
    "livro", "livros", "aquabook", "aquabooks", "colorir", "livro de colorir",
    "hq", "manga", "edicao de", "capa dura", "ubook",
]
TERMOS_BRINQUEDOS_BLOQUEIO = [
    "brinquedo", "brinquedos", "boneco", "boneca", "figura", "action figure",
    "hasbro", "mattel", "lego", "hot wheels", "barbie", "nerf", "funko",
    "playmobil", "pelucia", "carrinho", "quebra cabeca", "quebra-cabeca",
    "jogo de tabuleiro", "fut craques", "fut craque",
    "skatenet", "patinete", "skate", "patins", "roller", "bicicleta infantil",
    "hoverboard", "velocipede", "gangorra", "escorregador", "piscina infantil",
    "barraca infantil",
]
TERMOS_CPU_BLOQUEIO = [
    "cpu", "processador", "processadores", "ryzen", "amd ryzen", "intel core",
    "core i3", "core i5", "core i7", "core i9", "core ultra", "xeon",
    "threadripper", "athlon", "celeron",
]
TERMOS_PLACA_MAE_BLOQUEIO = [
    "placa mae", "placa-mae", "placas mae", "motherboard", "b450", "b550",
    "b650", "b850", "a320", "a520", "a620", "h510", "h610", "b660",
    "b760", "z690", "z790", "x570", "x670", "am4", "am5", "lga 1200",
    "lga 1700", "lga 1851",
]
_RE_CODIGOS_PLACA_MAE = re.compile(
    r"(?<![a-z0-9])(?:b450|b550|b650|b850|a320|a520|a620|h510|h610|b660|b760|z690|z790|x570|x670)(?:m|e)?(?![a-z0-9])"
)


def _contem_termo_placa_mae(texto):
    if _contem_termo(texto, TERMOS_PLACA_MAE_BLOQUEIO):
        return True
    return bool(_RE_CODIGOS_PLACA_MAE.search(_normalizar_para_termos(texto)))
TERMOS_VENTOINHA_FAN = [
    "ventoinha", "ventoinhas", "fan", "fans", "cooler", "coolers",
]
TERMOS_VENTILADOR_BLOQUEIO = [
    "ventilador", "ventiladores", "circulador de ar", "circulador",
]
TERMOS_HEADSET_BLOQUEIO = [
    "headset", "headsets",
]
TERMOS_FONE_BLOQUEIO = [
    "fone", "fones", "fone de ouvido", "earbud", "earbuds", "tws",
    "headphone", "headphones", "headset", "headsets", "earphone", "earphones",
    "airpods", "airpod", "galaxy buds", "redmi buds", "freebuds", "freebud",
    "qcy", "haylou", "soundcore", "bowie", "gm2", "jbl wave", "jbl tune",
]
TERMOS_TV_BLOQUEIO = [
    "smart tv", "smarttv", "televisor", "televisao", "tv",
    "android tv", "google tv", "roku tv", "4k uhd tv", "qled", "oled",
]
TERMOS_COMIDA_LIXO_LIMPEZA = [
    "comida", "comidas", "alimento", "alimentos", "biscoito", "bolacha", "achocolatado",
    "chocolate", "cafe", "arroz", "feijao", "leite", "whey", "creatina", "cerveja",
    "refrigerante", "saco de lixo", "lixo", "detergente", "sabao", "amaciante",
    "papel higienico", "produto de limpeza", "produtos de limpeza", "limpeza",
]
TERMOS_PECAS_AUTOMOTIVAS = [
    "pasta termica", "pisca", "chicote", "seta", "retrovisor", "manete",
    "lampada", "vela", "filtro de oleo", "pastilha de freio", "peca automotiva",
    "pecas automotivas", "peca de carro", "pecas de carro", "peca de moto",
    "pecas de moto", "peca de veiculo", "pecas de veiculo",
]
TERMOS_PNEU_BLOQUEIO = [
    "pneu", "pneus", "pneu aro", "pneu 175", "pneu 185", "pneu 195", "pneu 205",
    "pneu moto", "kit pneu",
]


def _em_contexto_notebook(texto):
    if eh_notebook_vip(texto):
        return True
    return _contem_termo(texto, [
        "notebook", "notebooks", "laptop", "laptops", "macbook", "ideapad",
        "loq", "thinkpad", "vivobook", "inspiron", "aspire", "zenbook",
        "legion", "galaxy book",
    ])


def _eh_brinde_livro_notebook(texto):
    if not _em_contexto_notebook(texto):
        return False
    if _contem_termo(texto, ["ubook", "livro digital", "livros digitais"]):
        return True
    if _contem_termo(texto, ["livro", "livros"]):
        return _contem_termo(texto, ["brinde", "gratis", "bonus", "acompanha", "incluso"])
    return False


def _eh_base_refrigerada_notebook(texto):
    if not _em_contexto_notebook(texto):
        return False
    if _contem_termo(texto, [
        "base refrigerada", "base de refrigeracao", "base cooler", "base com cooler",
        "cooler para notebook", "cooler notebook", "suporte cooler", "suporte com cooler",
        "suporte refrigerado", "almofada refrigerada", "base para notebook com cooler",
        "base refrigerada para notebook", "suporte para notebook com cooler",
    ]):
        return True
    if _contem_termo(texto, [
        "base", "bases", "suporte", "suportes", "almofada", "almofadas", "mesa", "mesas",
    ]) and _contem_termo(texto, [
        "cooler", "coolers", "ventoinha", "ventoinhas", "fan", "fans",
        "refrigerado", "refrigerada", "refrigeracao",
    ]):
        return True
    return False


def _eh_acessorio_hardware_proibido(texto):
    """Acessorios baratos de SSD/hardware nunca podem receber alerta de bug."""
    if not texto:
        return False
    t = _normalizar_para_termos(texto)
    termos = [
        "dissipador", "heatsink", "thermal pad",
        "case", "adaptador", "cabo", "suporte",
    ]
    for termo in termos:
        tn = _normalizar_para_termos(termo)
        if not tn:
            continue
        if re.search(r"(?<![a-z0-9])" + re.escape(tn) + r"(?:es|s)?(?![a-z0-9])", t):
            return True
    if _contem_termo(texto, ["cooler", "coolers", "fan", "fans"]) and _contem_termo(
        texto, ["ssd", "nvme", "m2", "m 2", "gpu", "placa de video", "processador", "memoria", "hardware"]
    ):
        return True
    return False


def _eh_acessorio_headset(texto):
    return eh_acessorio_ou_peca(texto)


def _ventoinha_fan_produto_principal(texto):
    t = _normalizar_para_termos(texto)
    if not t:
        return True
    for prefixo in (
        "cooler", "coolers", "ventoinha", "ventoinhas", "fan", "fans",
        "base", "bases", "suporte", "suportes", "almofada", "almofadas",
        "kit", "kit de",
    ):
        if t == prefixo or t.startswith(prefixo + " "):
            return True
    produtos_principais = [
        "notebook", "notebooks", "laptop", "laptops", "macbook", "ideapad", "loq",
        "thinkpad", "vivobook", "inspiron", "aspire", "zenbook", "legion", "galaxy book",
        "placa de video", "gpu", "rtx", "radeon", "processador", "cpu", "core i5",
        "core i7", "core i9", "ryzen", "computador", "pc gamer", "desktop",
        "console", "playstation", "ps5", "xbox", "nintendo switch",
        "monitor", "smart tv", "televisao", "televisor", "tablet", "ipad", "celular",
        "smartphone", "iphone", "galaxy", "geladeira", "refrigerador", "lavadora",
        "maquina de lavar", "ar condicionado", "micro-ondas", "microondas", "fogao",
        "cooktop", "cafeteira", "guarda roupa", "sofa", "cama box", "colchao",
    ]
    return not _contem_termo(texto, produtos_principais)


def categoria_produto_bloqueado(texto):
    """Retorna (categoria, limite_max_bug) para categorias restritas, ou None.

    Itens dessas categorias ficam bloqueados em preco normal e so passam como
    bug real quando dentro do limite ou com sinal explicito de bug.
    """
    if not texto:
        return None
    if _contem_termo(texto, TERMOS_CAFETEIRA_BLOQUEIO):
        return "cafeteira", 10.0
    if _contem_termo(texto, TERMOS_LIVRO_BLOQUEIO) and not _eh_brinde_livro_notebook(texto):
        return "livro", 1.99
    if _contem_termo(texto, ["box"]):
        if not _contem_termo(texto, ["tv box", "android box", "smart box", "set top box", "caixa de som"]):
            return "livro", 1.99
    if _contem_termo(texto, TERMOS_BRINQUEDOS_BLOQUEIO):
        return "brinquedo", 1.50
    if _eh_base_refrigerada_notebook(texto):
        return "ventoinha_fan", 5.0
    if _contem_termo(texto, TERMOS_VENTOINHA_FAN) and _ventoinha_fan_produto_principal(texto):
        return "ventoinha_fan", 5.0
    if _contem_termo(texto, TERMOS_VENTILADOR_BLOQUEIO):
        return "ventilador", 25.0
    if _contem_termo(texto, TERMOS_HEADSET_BLOQUEIO):
        if _eh_acessorio_headset(texto):
            return "headset_acessorio", -1.0
        return "headset", 30.0
    if _contem_termo(texto, TERMOS_FONE_BLOQUEIO):
        if eh_acessorio_ou_peca(texto):
            return "fone_acessorio", -1.0
        return "fone", 40.0
    if _contem_termo(texto, TERMOS_COMIDA_LIXO_LIMPEZA):
        return "comida_lixo_limpeza", 1.50
    if _contem_termo(texto, TERMOS_PECAS_AUTOMOTIVAS):
        return "pecas_automotivas", 3.0
    if _contem_termo(texto, TERMOS_PNEU_BLOQUEIO):
        return "pneu", 45.0
    if _contem_termo_placa_mae(texto):
        return "placa_mae", 30.0
    if not _em_contexto_notebook(texto):
        if _contem_termo(texto, TERMOS_CPU_BLOQUEIO):
            if _contem_termo(texto, ["usado", "usada", "seminovo", "semi novo", "recondicionado"]):
                return "processador_usado", -1.0
            return "processador", 80.0
        if _contem_termo(texto, ["monitor"]):
            if not _contem_termo(texto, ["monitor de pressao", "monitor cardiaco", "monitor de glicose"]):
                return "monitor", 150.0
        if _contem_termo(texto, ["teclado"]):
            return "teclado", 25.0
    return None


def _acessorio_mascara_categoria(texto, categoria):
    """Impede que acessorios/superfluos passem como categoria de hardware, livro ou cafe.

    Ex.: "Suporte para monitor" e "Capa de livro" sao bloqueados, enquanto
    "Monitor com suporte ajustavel" e "Filtro de oleo" continuam validos.
    """
    if categoria == "ventoinha_fan" and _eh_base_refrigerada_notebook(texto):
        return False
    ancoras = {
        "cafeteira": TERMOS_CAFETEIRA_BLOQUEIO,
        "livro": TERMOS_LIVRO_BLOQUEIO + ["box"],
        "brinquedo": TERMOS_BRINQUEDOS_BLOQUEIO,
        "ventoinha_fan": TERMOS_VENTOINHA_FAN + ["base refrigerada", "base de refrigeracao", "suporte cooler"],
        "ventilador": TERMOS_VENTILADOR_BLOQUEIO,
        "headset": TERMOS_HEADSET_BLOQUEIO,
    "fone": TERMOS_FONE_BLOQUEIO,
    "tv": TERMOS_TV_BLOQUEIO,
    "smart tv": TERMOS_TV_BLOQUEIO,
    "televisor": TERMOS_TV_BLOQUEIO,
    "comida_lixo_limpeza": TERMOS_COMIDA_LIXO_LIMPEZA,
        "pecas_automotivas": TERMOS_PECAS_AUTOMOTIVAS,
        "pneu": TERMOS_PNEU_BLOQUEIO,
        "processador": TERMOS_CPU_BLOQUEIO,
        "placa_mae": TERMOS_PLACA_MAE_BLOQUEIO + [
            "b450m", "b550m", "b650m", "b850m", "a320m", "a520m", "a620m",
            "h510m", "h610m", "b660m", "b760m", "z690m", "z790m", "x570m", "x670m",
        ],
        "monitor": ["monitor"],
        "teclado": ["teclado"],
    }.get(categoria, [])
    if not ancoras:
        return False
    t = _normalizar_para_termos(texto)
    if not t:
        return False

    def posicao(termo):
        tn = _normalizar_para_termos(termo)
        if not tn:
            return None
        m = re.search(r"(?<![a-z0-9])" + re.escape(tn) + r"(?:s|es)?(?![a-z0-9])", t)
        return m.start() if m else None

    pos_ancora = None
    for a in ancoras:
        p = posicao(a)
        if p is not None and (pos_ancora is None or p < pos_ancora):
            pos_ancora = p
    if pos_ancora is None:
        return False
    acessorios = list(CONFIG.get("palavras_acessorio", [])) + list(SUPERFLUOS) + [
        "capa", "capinha", "pelicula", "adesivo", "cabo", "suporte", "controle remoto",
        "parafuso", "puxador", "dobradica", "rodizio", "borracha", "filtro", "case", "bumper",
    ]
    for a in acessorios:
        p = posicao(a)
        if p is not None and p < pos_ancora:
            return True
    return False


def produto_em_nicho(texto):
    if _contem_termo(texto, TERMOS_NAO_PRODUTO):
        return False
    if item_de_jogo_bloqueado(texto):
        return False
    texto_nicho = str(texto or "")
    if _eh_brinde_livro_notebook(texto):
        texto_nicho = re.sub(
            r"(?i)\b(?:ubook|livros?\s+digitais?|livros?)\b",
            " ",
            texto_nicho,
        )
    t = _normalizar_para_termos(texto_nicho)
    t_sem_colisoes = re.sub(r"\bguarda roupas?\b", "guarda movel", t)
    t_sem_colisoes = re.sub(
        r"\b(?:lavadora e secadora|maquina de lavar e secar|maquina de lavar|lava e seca|lavadora|tanquinho)(?:\s+de)?\s+roupas?\b",
        "lavadora",
        t_sem_colisoes,
    )
    t_sem_colisoes = re.sub(r"\bprato (?:giratorio|rotativo)\b", " ", t_sem_colisoes)
    t_sem_colisoes = re.sub(r"\bporta (?:copos?|pratos?|talheres?)\b", "porta", t_sem_colisoes)
    if _contem_termo(t_sem_colisoes, TERMOS_FORA_NICHO):
        return False
    if eh_console_valido(texto):
        return True
    if _contem_termo(texto, TERMOS_JOGOS_TITULOS):
        return False
    if _contem_termo(texto, TERMOS_PLATAFORMA_CONSOLE):
        return False
    if eh_notebook_vip(texto):
        return True
    return contem_palavra_chave_nicho(texto_nicho)


CODIGOS_VIP_LOQ = {
    "83khs00000", "83khs00200", "83khs00300", "83khs00600",
    "83kh0006br", "83kh0012br",
}
CODIGOS_VIP_IDEAPAD = {
    "83mms00000", "83mms00100", "83mms00300",
    "83mm0002bo", "83mm0003bo", "83mm0004bo", "83mm0005bo", "83mm0008bo",
}


def eh_lenovo_loq(texto):
    t = normalizar(texto)
    tokens = set(_normalizar_para_termos(texto).split())
    if tokens & CODIGOS_VIP_LOQ:
        return True
    if "loq" not in t:
        return False
    return any(k in t for k in ["lenovo", "notebook", "rtx", "i5", "i7", "ryzen"])


def categoria_notebook_vip(texto):
    """Retorna 'loq' ou 'ideapad' para modelos exclusivos do grupo Notebooks VIP."""
    t = _normalizar_para_termos(texto)
    if not t:
        return None
    tokens = set(t.split())
    if tokens & CODIGOS_VIP_LOQ:
        return "loq"
    if tokens & CODIGOS_VIP_IDEAPAD:
        return "ideapad"
    if "lenovo loq" in t or ("lenovo" in tokens and "loq" in tokens) or eh_lenovo_loq(texto):
        return "loq"
    if "ideapad slim 3" in t:
        return "ideapad"
    if "ideapad" in t and any(
        modelo in t for modelo in (
            "ryzen 5 7535hs", "ryzen 7 7735hs", "radeon 660m", "radeon 680m",
            "7535hs", "7735hs",
        )
    ):
        return "ideapad"
    return None


def eh_notebook_vip(texto):
    return categoria_notebook_vip(texto) is not None


def destino_telegram_para(texto):
    if eh_notebook_vip(texto):
        return chat_id_notebooks_vip()
    return os.getenv("TELEGRAM_CHAT_ID", "").strip()


def _resultados_oferta_por_destino(texto, preco=None, preco_antigo=None):
    """Avalia uma oferta para o grupo principal e para cada grupo convidado ativo.

    Ofertas dos modelos Lenovo da tabela VIP sao exclusivas do grupo Notebooks VIP.
    Cada grupo convidado usa a propria copia de filtros/overrides, sem afetar o principal.
    """
    if eh_notebook_vip(texto):
        ok, preco_aval, motivo, tipo = avaliar_oferta(texto, preco=preco, preco_antigo=preco_antigo)
        if not ok:
            return []
        return [{
            "chat_id": chat_id_notebooks_vip(),
            "escopo": None,
            "preco": preco_aval,
            "tipo": tipo,
            "vip": True,
        }]

    resultados = []
    principal = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    if principal:
        ok, preco_aval, motivo, tipo = avaliar_oferta(texto, preco=preco, preco_antigo=preco_antigo, chat_id=None)
        if ok:
            resultados.append({
                "chat_id": principal,
                "escopo": None,
                "preco": preco_aval,
                "tipo": tipo,
                "vip": False,
            })
    for gid in _chats_grupos_ativos():
        ok, preco_aval, motivo, tipo = avaliar_oferta(texto, preco=preco, preco_antigo=preco_antigo, chat_id=gid)
        if ok:
            resultados.append({
                "chat_id": gid,
                "escopo": gid,
                "preco": preco_aval,
                "tipo": tipo,
                "vip": False,
            })
    return resultados


def _prioridade_resultados_oferta(texto, resultados):
    if not resultados:
        return 9
    return min(prioridade_envio_oferta(texto, r.get("tipo"), r.get("preco")) for r in resultados)


BUG_SINAIS_EXPLICITOS = [
    "erro de preco", "preco errado", "bugou", "bug de preco",
    "preco bugado", "de graca", "valor errado",
]


def tem_sinal_bug_explicito(texto):
    return _contem_termo(texto, BUG_SINAIS_EXPLICITOS)


def eh_oferta_de_graca(texto):
    return _contem_termo(texto, ["de graca"])


def tem_sinal_bug(texto):
    return tem_sinal_bug_explicito(texto)


def _tem_console_caro(texto):
    t = normalizar(texto)
    tem_console = any(x in t for x in ["console ps5", "playstation 5", "ps5 console", "xbox series", "nintendo switch"])
    if not tem_console:
        return False
    bloqueios = ["jogo", "game", "edicao", "edição", "edition", "controle", "dualshock", "dualsense", "gift card", "assinatura", "midia fisica", "mídia física"]
    return not any(b in t for b in bloqueios)


def _tem_tv_celular_valido(texto):
    t = normalizar(texto)
    if "smart tv" in t:
        return True
    # modelos especificos / familias (conforme regra de item caro real)
    if "iphone" in t:
        return True
    if "galaxy" in t:
        return True
    if "poco" in t:
        return True
    if "redmi" in t:
        return True
    if "motorola" in t or re.search(r"\bmoto\s+g\b", t):
        return True
    return False


def tem_item_caro_real(texto):
    """Item de alto valor real."""
    t = normalizar(texto)
    # consoles especificos
    if any(x in t for x in ["console ps5", "playstation 5", "ps5 console", "xbox series", "nintendo switch"]):
        if not any(b in t for b in ["jogo", "game", "edicao", "edição", "edition", "controle", "dualshock", "dualsense", "gift card", "assinatura", "midia fisica", "mídia física"]):
            return True
    # tv/celulares especificos
    if _tem_tv_celular_valido(texto):
        return True
    itens = [
        "notebook", "macbook", "monitor", "guarda-roupa", "guarda roupa", "roupeiro",
        "geladeira", "refrigerador", "lavadora", "maquina de lavar", "máquina de lavar",
        "ar condicionado", "ar-condicionado", "cadeira gamer", "air fryer", "fritadeira eletrica",
        "micro-ondas", "microondas", "placa de video", "placa de vídeo", "processador",
        "tablet", "ipad", "sofa", "sofá", "smart tv", "televisao", "televisão", "televisor",
        "celular", "smartphone",
    ]
    return any(x in t for x in itens)


def tem_item_alto_valor(texto):
    # compat: usado em outras checagens
    return tem_item_caro_real(texto)


def eh_bug_urgente_alto_valor(texto, preco):
    if preco is None:
        return False
    try:
        p = float(preco)
    except (TypeError, ValueError):
        return False
    return 0.0 <= p <= 40.0 and tem_item_caro_real(texto)


def prioridade_envio_oferta(texto, tipo, preco):
    if tipo == "bug":
        return 0 if eh_bug_urgente_alto_valor(texto, preco) else 1
    return 2


def eh_superfluo(texto):
    return _contem_termo(texto, SUPERFLUOS)


def eh_acessorio_barato(texto):
    acessorios = [
        "capa", "capinha", "película", "pelicula", "adesivo", "cabo", "suporte de parede",
        "controle remoto", "parafuso", "puxador", "dobradiça", "dobradica", "rodízio", "rodizio",
        "borracha", "filtro", "suporte", "case", "bumper",
    ]
    return _contem_termo(texto, acessorios)


def limpar_texto_para_analise(texto):
    """Remove assinaturas/rodapes/listas de cupons antes de extrair preco/palavras."""
    if not texto:
        return ""
    t = str(texto)
    t = re.sub(r"https?://\S+", " ", t)
    t = re.sub(r"t\.me/\S+", " ", t)
    padroes = [
        r"(?im)^\s*oferta\s+perfeita\s*$",
        r"(?im)^\s*alerta\s+perfeito\s*$",
        r"(?im)^\s*geral\s*:.*$",
        r"(?im)^\s*tech\s*:.*$",
        r"(?i)\bby\s+setup\s+perfeito\b",
        r"(?im)^\s*#?an[uú]ncio\s*$",
        r"(?i)\bresgate\s+todos\s+os\s+cupons\b.*$",
        r"(?i)\bcupons?\s+mercado\s+livre\b.*$",
        r"(?i)\bcupons?\s+shopee\b.*$",
        r"(?i)\boff\s+acima\s+de\b.*$",
        r"(?im)^\s*@[\w_]+\s*$",
    ]
    for pat in padroes:
        t = re.sub(pat, " ", t)
    t = re.sub(r"@[A-Za-z0-9_]+", " ", t)
    t = re.sub(r"\s+", " ", t).strip()
    return t


PADROES_CORTE_TITULO = [
    r"\b\d+\s*(?:min|hora|horas|dia|dias|seg)\b",
    r"\bvendido\s+por\b",
    r"\bwhatsapp\b",
    r"\bcopiar\s+link\b",
    r"\bver\s+promo\b",
    r"\bloja\s+na\s+amazon\b",
    r"\bcompre\s+aqui\b",
    r"\bcanal\s+exclusivo\b",
    r"\blink\s+do\s+produto\b",
    r"\bpre[cç]o\s+(?:at[eé]|ate)\b",
    r"\b(?:algodao|algodão|doce)\b",
    r"\bfermento\b",
    r"\b(coca-cola|coca cola|refrigerante)\b",
    r"\b(chocolate|biscoito|salgadinho)\b",
    r"\b(?:cafe|café)\b",
    r"\b(?:arroz|feijão|leite|azeite)\b",
    r"\b(?:cerveja|bala|chiclete|sabão|detergente)\b",
    r"\blight\s+bar\b",
    r"\blightbar\b",
    r"\blumin[áa]ria\s+de\s+monitor\b",
]
PADROES_BLOQUEADAS = []


def cortar_titulo_sujo(texto):
    """Corta tudo a partir de lixo de portal (tempo, Vendido por, etc.) ou char corrompido."""
    t = str(texto or "")
    if not t:
        return ""
    idx = None
    for pat in PADROES_CORTE_TITULO:
        m = re.search(pat, t, flags=re.IGNORECASE)
        if m and (idx is None or m.start() < idx):
            idx = m.start()
    corrompido = t.find("Ã")
    if corrompido != -1 and (idx is None or corrompido < idx):
        idx = corrompido
    if idx is not None:
        t = t[:idx]
    return re.sub(r"\s+", " ", t).strip(" -|:;,.")


_RE_TITULO_MARCADOR = re.compile(
    r"(?i)\b(?:oferta\s+encontrada|alerta\s+priorit[aá]rio|prioridade\s+m[aá]xima|"
    r"oferta\s+exclusiva|promo[cç][aã]o\s+exclusiva)\b[\s:•\-–—]*"
)


def _limpar_titulo_repetido(texto):
    """Remove prefixos repetidos de OFERTA ENCONTRADA/ALERTA e emojis duplicados do titulo."""
    t = str(texto or "")
    if not t:
        return ""
    anterior = None
    for _ in range(12):
        if t == anterior:
            break
        anterior = t
        t = _RE_TITULO_MARCADOR.sub(" ", t)
        t = re.sub(r"^(?:\s|[\U0001F000-\U0001FAFF\u2600-\u27BF\u2B00-\u2BFF\uFE0F])+", "", t)
        t = re.sub(r"\s+", " ", t).strip(" -|:;,.")
    return t


def _remover_frases_meme_inicio(texto):
    t = str(texto or "").strip()
    if not t:
        return t
    marcadores = {
        "tenho", "nem", "pra", "colocar", "olha", "gente", "corre", "queria",
        "acho", "mano", "nossa", "meu", "minha", "isso", "voce", "vou",
        "barato", "louco", "insano", "aproveita", "acabou",
    }
    for _ in range(4):
        palavras = t.split()
        if not palavras:
            break
        run = []
        for w in palavras:
            letras = [c for c in w if c.isalpha()]
            if not letras or w.upper() == w:
                run.append(w)
            else:
                break
        if len(run) < 3:
            break
        norm = normalizar(" ".join(run))
        if any(re.search(r"(?<![a-z0-9])" + re.escape(m) + r"(?![a-z0-9])", norm) for m in marcadores):
            t = " ".join(palavras[len(run):]).strip()
            continue
        break
    return t


def sanitizar_titulo(texto):
    t = str(texto or "")
    for _ in range(3):
        t = re.sub(r"\(\s*\)", "", t)
        t = re.sub(r"\[\s*\]", "", t)
        t = re.sub(r"(?i)\bfrete\s+gr[ao]tis\s*$", "", t.strip())
        t = re.sub(r"(?i)\b(?:ou\s+em\s+at[eé]\s*(?:\d+\s*x)?|ou\s+em\s*(?:\d+\s*x)?|em\s+at[eé]\s*(?:\d+\s*x)?|em\s+at[eé]|ou\s+em)\b.*$", "", t).strip()
        t = re.sub(r"(?i)\b(?:ou\s+em\s+at[eé]|ou\s+em|em\s+at[eé])\b\s*$", "", t).strip()
        t = re.sub(r"\s+", " ", t).strip(" -|:;,.")
    return t

def _limpar_titulo_de_loja(texto):
    t = html.unescape(str(texto or ""))
    t = re.sub(r"\s+", " ", t).strip()
    t = re.split(r"\s+[|｜]\s+", t, maxsplit=1)[0].strip()
    t = re.sub(
        r"\s+[-–—]\s+(?:Amazon(?:\.com(?:\.br)?)?|Mercado\s*Livre|Magazine\s*Luiza|Magalu|Shopee|AliExpress|KaBuM!?|Terabyte|Americanas|Casas\s*Bahia).*$",
        "",
        t,
        flags=re.IGNORECASE,
    )
    return limpar_nome_produto(t) or t


def _extrair_titulo_do_slug(link):
    try:
        p = urlparse(str(link or ""))
        host = _host_url(link)
        partes = [unquote(s).strip() for s in (p.path or "").split("/") if s.strip()]
        candidatos = []
        if "amazon." in host:
            for i, seg in enumerate(partes):
                if seg.lower() in {"dp", "gp"} and i > 0:
                    candidatos.append(partes[i - 1])
                    break
        for seg in reversed(partes):
            low = seg.lower()
            if low in {"p", "dp", "product", "produto", "item", "promocoes", "ofertas", "social", "sec"}:
                continue
            if re.fullmatch(r"(?:mlb-?\d+|[a-z0-9]{10})", low):
                continue
            if len(seg) >= 5 and re.search(r"[a-zA-Z]", seg):
                candidatos.append(seg)
                break
        for seg in candidatos:
            nome = _limpar_titulo_de_loja(re.sub(r"[-_+]+", " ", seg))
            if nome and not _titulo_link_eh_generico(nome) and nome_produto_valido(nome):
                return nome
    except Exception:
        pass
    return ""


def _extrair_titulo_real_do_link(link, timeout=5):
    if not link:
        return ""
    chave = url_limpa_dedup(link) or str(link)
    agora = time.time()
    with _TITULO_LINK_CACHE_LOCK:
        item = _TITULO_LINK_CACHE.get(chave)
    if item and agora - item[0] <= _TITULO_LINK_TTL:
        return item[1]
    titulo = ""
    try:
        if _eh_link_produto_direto(link):
            r = requests.get(link, headers=PORTAL_HEADERS, timeout=timeout, allow_redirects=True)
            if getattr(r, "status_code", 0) == 200:
                html_texto = getattr(r, "text", "") or ""
                soup = BeautifulSoup(html_texto, "html.parser")
                candidatos = []
                for meta in soup.find_all("meta"):
                    chave_meta = (
                        str(meta.get("property") or "") + " " + str(meta.get("name") or "")
                    ).lower()
                    if "og:title" in chave_meta or "twitter:title" in chave_meta:
                        valor = (meta.get("content") or "").strip()
                        if valor:
                            candidatos.append(valor)
                if soup.title and soup.title.get_text(strip=True):
                    candidatos.append(soup.title.get_text(" ", strip=True))
                for bruto in candidatos:
                    nome = _limpar_titulo_de_loja(bruto)
                    if nome and not _titulo_link_eh_generico(nome) and nome_produto_valido(nome):
                        titulo = nome
                        break
            try:
                r.close()
            except Exception:
                pass
        if not titulo:
            titulo = _extrair_titulo_do_slug(link)
    except Exception as e:
        log.debug("Falha extraindo titulo real de %s: %s", link, e)
        titulo = _extrair_titulo_do_slug(link)
    with _TITULO_LINK_CACHE_LOCK:
        if len(_TITULO_LINK_CACHE) > 1000:
            for k in sorted(_TITULO_LINK_CACHE, key=lambda x: _TITULO_LINK_CACHE[x][0])[:200]:
                _TITULO_LINK_CACHE.pop(k, None)
        _TITULO_LINK_CACHE[chave] = (agora, titulo)
    return titulo


def _substituir_link_no_conteudo(conteudo, link_antigo, link_novo):
    if not conteudo or not link_novo:
        return conteudo
    out = str(conteudo)
    novo_esc = html.escape(str(link_novo))
    variantes = []
    if link_antigo:
        base = str(link_antigo).strip()
        if base:
            variantes.extend([base, html.escape(base), html.unescape(base)])
    for variante in sorted(set(v for v in variantes if v), key=len, reverse=True):
        if variante in out:
            out = out.replace(variante, novo_esc)
    if novo_esc in out or str(link_novo) in out:
        return out
    for m in re.finditer(r"https?://[^\s<>\"']+", out):
        url_encontrada = m.group(0).rstrip(".,;)")
        if url_encontrada == novo_esc:
            continue
        if url_encontrada == link_antigo or not _eh_link_produto_direto(url_encontrada):
            out = out.replace(url_encontrada, novo_esc, 1)
            break
    return out


def _substituir_titulo_no_conteudo(conteudo, titulo_antigo, titulo_novo):
    if not conteudo or not titulo_antigo or not titulo_novo:
        return conteudo
    out = str(conteudo)
    variantes = [
        str(titulo_antigo).strip(),
        html.escape(str(titulo_antigo).strip()),
        limpar_nome_produto(str(titulo_antigo)),
        html.escape(limpar_nome_produto(str(titulo_antigo))),
    ]
    for variante in sorted(set(v for v in variantes if v), key=len, reverse=True):
        if variante in out:
            out = out.replace(variante, html.escape(str(titulo_novo).strip()), 1)
            break
    return out


@contextlib.contextmanager
def _preferir_ipv4_http():
    original = None
    mod_conn = None
    try:
        from urllib3.util import connection as _uconn

        if hasattr(_uconn, "allowed_gai_family"):
            mod_conn = _uconn
            original = _uconn.allowed_gai_family
            _uconn.allowed_gai_family = lambda: socket.AF_INET
    except Exception:
        mod_conn = None
        original = None
    try:
        yield
    finally:
        if mod_conn is not None and original is not None:
            try:
                mod_conn.allowed_gai_family = original
            except Exception:
                pass


def resolver_oferta_portal(url_oferta, origem="", session=None, timeout=5):
    """Abre a oferta no Pelando/Promobit e retorna (link_direto_loja, cupom).

    Regra estrita: NUNCA retorna o link do Pelando/Promobit nem link /social/.
    Se nao for possivel resolver a URL direta da loja, retorna ("", cupom) e a
    oferta deve ser descartada.
    """
    fallback = limpar_url_produto(url_oferta)
    if fallback and not fallback.startswith(("http://", "https://")):
        fallback = "https://" + fallback.lstrip("/")
    if not fallback or not fallback.startswith(("http://", "https://")):
        return "", ""
    if not _eh_url_portal(fallback):
        direto = _resolver_link_direto_global(fallback, origem=origem, session=session, timeout=timeout)
        if direto and _eh_link_produto_direto(direto):
            return normalizar_link_produto(direto), ""
        return "", ""

    sessao_propria = session is None
    if session is None:
        try:
            session = requests.Session()
            session.headers.update(PORTAL_HEADERS)
        except Exception:
            return "", ""

    link_loja = ""
    cupom = ""
    with _preferir_ipv4_http():
        try:
            try:
                resp = session.get(
                    fallback,
                    headers=PORTAL_HEADERS,
                    timeout=timeout,
                    allow_redirects=True,
                )
            except Exception as e:
                log.debug("Falha ao abrir oferta portal %s: %s", fallback, e)
                return "", ""
            html_texto = getattr(resp, "text", "") or ""
            if not html_texto:
                return "", ""
            base_url = getattr(resp, "url", None) or fallback
            soup = BeautifulSoup(html_texto, "html.parser")
            cupom = _extrair_cupom_pagina(html_texto, soup)
            sociais = []

            def _add_social(u):
                u2 = _url_absoluta_simples(u, base_url)
                if u2 and _eh_link_social_intermediario(u2) and u2 not in sociais:
                    sociais.append(u2)

            if _eh_link_produto_direto(base_url):
                link_loja = normalizar_link_produto(base_url)
            elif _eh_link_social_intermediario(base_url):
                _add_social(base_url)
                direto_social = _resolver_link_direto_global(base_url, origem=origem, session=session, timeout=timeout)
                if direto_social and _eh_link_produto_direto(direto_social):
                    link_loja = normalizar_link_produto(direto_social)
            elif _eh_link_redirecionamento_portal(base_url):
                direto_redir = _resolver_link_direto_global(base_url, origem=origem, session=session, timeout=timeout)
                if direto_redir and _eh_link_produto_direto(direto_redir):
                    link_loja = normalizar_link_produto(direto_redir)
            if not link_loja:
                candidatos_pagina = _extrair_candidatos_url_pagina(html_texto, soup, base_url)
                candidatos_pagina = [u for u in candidatos_pagina if _eh_link_redirecionamento_portal(u)] + [
                    u for u in candidatos_pagina if not _eh_link_redirecionamento_portal(u)
                ]
                for cand in candidatos_pagina:
                    if _eh_url_portal(cand) and not _eh_link_redirecionamento_portal(cand):
                        continue
                    link = _resolver_link_direto_global(cand, origem=origem, session=session, timeout=timeout)
                    if link and _eh_link_produto_direto(link):
                        link_loja = normalizar_link_produto(link)
                        break
            if not link_loja:
                for u in _urls_do_next_data(html_texto):
                    _add_social(u)
                for a in soup.find_all("a", href=True):
                    _add_social(a.get("href"))
                for s in sociais:
                    direto_social = _resolver_link_direto_global(s, origem=origem, session=session, timeout=timeout)
                    if direto_social and _eh_link_produto_direto(direto_social):
                        link_loja = normalizar_link_produto(direto_social)
                        break
        except Exception as e:
            log.debug("Erro resolvendo oferta portal %s: %s", fallback, e)
        finally:
            if sessao_propria:
                try:
                    session.close()
                except Exception:
                    pass
    return link_loja, cupom


def _limpar_link_para_envio_v88_legado(url, origem=""):
    """Retorna somente URL direta de produto em loja; caso contrario, vazio."""
    u = limpar_url_produto(url)
    if not u:
        _registrar_link_bloqueado(origem, url or "sem_link", "link_vazio")
        return ""
    if not u.lower().startswith(("http://", "https://")):
        u = "https://" + u.lstrip("/")
    direto = _resolver_link_direto_global(u, origem=origem)
    if direto and _eh_link_produto_direto(direto):
        return normalizar_link_produto(direto)
    _registrar_link_bloqueado(origem, u, "sem_url_direta_de_loja")
    return ""


def _extrair_preco_de_texto_portal(texto):
    return extrair_preco(texto)


def _coletar_links_portal(soup, base_url, max_items=60):
    itens = []
    vistos = set()
    for a in soup.select("a[href]"):
        href = (a.get("href") or "").strip()
        if not href:
            continue
        if href.startswith("/"):
            href = base_url.rstrip("/") + href
        if not href.startswith("http"):
            continue
        if "pelando.com.br" in base_url and "/d/" not in href and "/oferta/" not in href:
            # permitir paginas de oferta / busca listando ofertas
            pass
        if "promobit.com.br" in base_url and "/oferta/" not in href and "/promocoes/" not in href:
            pass
        # pegar contexto do card
        card = a
        for _ in range(5):
            parent = getattr(card, "parent", None)
            if parent is None:
                break
            card = parent
            txt = card.get_text(" ", strip=True)
            if len(txt) >= 30:
                break
        texto = card.get_text(" ", strip=True) if card else a.get_text(" ", strip=True)
        if len(texto) < 20:
            texto = (a.get_text(" ", strip=True) + " " + texto).strip()
        if not texto or len(texto) < 15:
            continue
        key = href.split("?")[0]
        if key in vistos:
            continue
        vistos.add(key)
        foto = None
        try:
            img = card.select_one("img") if card else a.select_one("img")
            if img:
                for attr in ("src", "data-src", "data-lazy-src", "data-original"):
                    val = (img.get(attr) or "").strip()
                    if val and not val.startswith("data:") and not val.endswith(".svg"):
                        foto = urljoin(base_url, val)
                        break
                if not foto:
                    srcset = (img.get("srcset") or img.get("data-srcset") or "").strip()
                    if srcset:
                        primeiro = srcset.split(",")[0].strip().split(" ")[0]
                        if primeiro and not primeiro.startswith("data:") and not primeiro.endswith(".svg"):
                            foto = urljoin(base_url, primeiro)
        except Exception:
            foto = None
        itens.append({"texto": texto[:1200], "link": href, "foto": foto})
        if len(itens) >= max_items:
            break
    return itens


V6_TIMEOUT_REQUISICAO_SEGUNDOS = 5
_CACHE_PORTAIS_V6 = {"ts": 0.0, "pelando": [], "promobit": [], "por_loja": {}}
_CACHE_PORTAIS_V6_LOCK = threading.Lock()
_CACHE_PORTAIS_V6_TTL = 12.0


def _texto_html_resposta_v6(resp):
    try:
        conteudo = getattr(resp, "content", None)
        if conteudo:
            return conteudo.decode("utf-8", errors="replace")
    except Exception:
        pass
    return getattr(resp, "text", "") or ""


def _fmt_preco_card(valor):
    try:
        return f"{float(valor):.2f}".replace(".", ",")
    except (TypeError, ValueError):
        return "0,00"


def _precos_em_ordem_card(texto):
    vals = []
    for m in re.finditer(
        r"R\$\s*([0-9]{1,3}(?:\.[0-9]{3})+(?:,[0-9]{2})?|[0-9]+(?:,[0-9]{2})?)",
        str(texto or ""),
        re.IGNORECASE,
    ):
        antes = str(texto or "")[max(0, m.start() - 18):m.start()]
        if re.search(r"\d+\s*x\s*(?:de\s*)?$", antes, re.IGNORECASE):
            continue
        val = _parse_brl(m.group(1))
        if val is not None:
            vals.append(val)
    return vals


def _detectar_loja_oferta(texto):
    t = normalizar(texto)
    if "shopee" in t:
        return "shopee"
    if "mercado livre" in t or "mercadolivre" in t or "mercadolibre" in t:
        return "mercadolivre"
    if "amazon" in t:
        return "amazon"
    if "magazine luiza" in t or "magazineluiza" in t or "magalu" in t:
        return "magalu"
    return ""


def _timestamp_relativo_oferta(texto, agora=None):
    base = time.time() if agora is None else float(agora)
    t = _normalizar_para_termos(texto)
    m = re.search(r"\bha\s+(\d+)\s*(min|minuto|minutos|h|hora|horas|d|dia|dias)\b", t)
    if not m:
        if re.search(r"\b(?:agora|recem|recem postado|recem publicado)\b", t):
            return base
        return base
    qtd = max(0, int(m.group(1)))
    unidade = m.group(2)
    if unidade.startswith("min"):
        segundos = qtd * 60
    elif unidade.startswith("h"):
        segundos = qtd * 3600
    else:
        segundos = qtd * 86400
    return base - segundos


def _limpar_titulo_card(texto):
    t = re.sub(r"\s+", " ", str(texto or "")).strip(" -|•\n\t")
    t = re.sub(r"(?i)^(?:promo[cç][aã]o|oferta)\s*[:\-]?\s*", "", t)
    return cortar_titulo_sujo(t)[:220].strip()


def _imagem_do_card(card, base_url):
    try:
        img = card.select_one("img") if card is not None else None
        if not img:
            return None
        for attr in ("src", "data-src", "data-lazy-src", "data-original"):
            val = (img.get(attr) or "").strip()
            if val and not val.startswith("data:") and not val.endswith(".svg"):
                return urljoin(base_url, val)
        srcset = (img.get("srcset") or img.get("data-srcset") or "").strip()
        if srcset:
            primeiro = srcset.split(",")[0].strip().split(" ")[0]
            if primeiro and not primeiro.startswith("data:") and not primeiro.endswith(".svg"):
                return urljoin(base_url, primeiro)
    except Exception:
        pass
    return None


def _montar_texto_card(titulo, valores, texto_original="", loja=""):
    titulo = re.sub(r"\s+", " ", str(titulo or "")).strip(" -|:;,")
    if titulo and len(titulo) >= 6:
        if valores:
            atual = valores[-1]
            antigo = next((v for v in reversed(valores[:-1]) if v > atual), None)
            if antigo is not None:
                return f"{titulo} de R$ {_fmt_preco_card(antigo)} por R$ {_fmt_preco_card(atual)}"
            return f"{titulo} por R$ {_fmt_preco_card(atual)}"
        return f"{titulo} {str(texto_original or '')[:280]}".strip()
    vals = valores or _precos_em_ordem_card(texto_original)
    if vals:
        atual = vals[-1]
        antigo = next((v for v in reversed(vals[:-1]) if v > atual), None)
        if antigo is not None:
            return f"{loja or 'Oferta'} de R$ {_fmt_preco_card(antigo)} por R$ {_fmt_preco_card(atual)}"
        return f"{loja or 'Oferta'} por R$ {_fmt_preco_card(atual)}"
    return str(texto_original or "")[:400]


def _scripts_json_embutidos(html_texto):
    dados = []
    try:
        soup = BeautifulSoup(html_texto or "", "html.parser")
    except Exception:
        return dados
    for script in soup.find_all("script"):
        tipo = str(script.get("type") or "").lower()
        sid = str(script.get("id") or "")
        if "ld+json" not in tipo and sid != "__NEXT_DATA__":
            continue
        bruto = script.string if script.string is not None else script.get_text()
        bruto = str(bruto or "").strip()
        if not bruto:
            continue
        try:
            obj = json.loads(bruto)
        except Exception:
            continue
        if isinstance(obj, (dict, list)):
            dados.append(obj)
    return dados


def _percorrer_dicts_json(obj):
    if isinstance(obj, dict):
        yield obj
        for valor in obj.values():
            yield from _percorrer_dicts_json(valor)
    elif isinstance(obj, list):
        for valor in obj:
            yield from _percorrer_dicts_json(valor)


def _preco_json_embutido(valor):
    if isinstance(valor, bool) or valor is None:
        return None
    if isinstance(valor, dict):
        for chave in ("price", "amount", "value", "salePrice", "currentPrice", "lowPrice", "offerPrice"):
            preco = _preco_json_embutido(valor.get(chave))
            if preco is not None:
                return preco
        return None
    if isinstance(valor, list):
        for item in valor:
            preco = _preco_json_embutido(item)
            if preco is not None:
                return preco
        return None
    if isinstance(valor, (int, float)):
        return float(valor) if float(valor) > 0 else None
    preco = _parse_brl(str(valor))
    return preco if preco is not None and preco > 0 else None


def _itens_portal_de_json(html_texto, origem, base_url, max_items=40):
    itens = []
    vistos = set()
    for raiz in _scripts_json_embutidos(html_texto):
        for d in _percorrer_dicts_json(raiz):
            if len(itens) >= max_items:
                break
            titulo = ""
            for chave in ("offerTitle", "title", "titulo", "name", "dealTitle"):
                valor = d.get(chave)
                if isinstance(valor, str) and len(valor.strip()) >= 6:
                    titulo = valor.strip()
                    break
            if not titulo:
                continue
            preco = None
            for chave in ("offerPrice", "price", "salePrice", "currentPrice", "offers", "priceAmount", "lowPrice"):
                preco = _preco_json_embutido(d.get(chave))
                if preco is not None:
                    break
            if preco is None:
                continue
            link = ""
            for chave in ("permalink", "url", "link", "href", "dealUrl", "offerUrl"):
                valor = d.get(chave)
                if isinstance(valor, str) and valor.strip():
                    link = valor.strip()
                    break
            slug = d.get("offerSlug") or d.get("slug")
            if not link and isinstance(slug, str) and slug.strip():
                if origem == "Pelando":
                    link = f"https://www.pelando.com.br/d/{slug.strip()}"
                elif origem == "Promobit":
                    link = f"https://www.promobit.com.br/oferta/{slug.strip()}/"
                elif origem == "Gatry":
                    link = f"https://www.gatry.com/promocoes/{slug.strip()}"
            if not link:
                continue
            if not link.startswith(("http://", "https://")):
                link = urljoin(base_url, link)
            path = (urlparse(link).path or "").lower()
            if origem == "Pelando" and "/d/" not in path:
                continue
            if origem == "Promobit" and "/oferta/" not in path:
                continue
            if origem == "Gatry" and "/promocoes/" not in path:
                continue
            if origem == "Hardmob" and "/threads/" not in path:
                continue
            chave = url_limpa_dedup(link) or link
            if chave in vistos:
                continue
            original = None
            for chave_orig in ("offerOldPrice", "originalPrice", "original_price", "oldPrice", "listPrice", "priceBefore"):
                original = _preco_json_embutido(d.get(chave_orig))
                if original is not None:
                    break
            foto = None
            for chave_img in ("offerPhoto", "image", "photo", "thumbnail", "imagem"):
                valor = d.get(chave_img)
                if isinstance(valor, dict):
                    valor = valor.get("url") or valor.get("src") or ""
                if isinstance(valor, str) and valor.strip():
                    foto = urljoin(base_url, valor.strip())
                    break
            loja_txt = " ".join(str(d.get(k) or "") for k in ("storeName", "store", "merchant", "seller"))
            loja = _detectar_loja_oferta(f"{loja_txt} {titulo}")
            valores = [original, preco] if original is not None and original > preco else [preco]
            texto = _montar_texto_card(titulo, valores, "", loja)
            vistos.add(chave)
            itens.append({
                "texto": texto,
                "titulo": titulo,
                "preco": preco,
                "link": link,
                "link_cupom": "",
                "cupom": str(d.get("offerCoupon") or d.get("coupon") or ""),
                "foto": foto,
                "origem": origem,
                "canal": f"Fonte: {origem}",
                "loja": loja,
                "ts": time.time(),
            })
    return itens


def _completar_itens_portal_json(itens, html_texto, origem, base_url, max_items):
    if len(itens) >= max_items:
        return itens
    existentes = {url_limpa_dedup(it.get("link") or "") or it.get("link") for it in itens}
    for extra in _itens_portal_de_json(html_texto, origem, base_url, max_items - len(itens)):
        chave = url_limpa_dedup(extra.get("link") or "") or extra.get("link")
        if chave in existentes:
            continue
        existentes.add(chave)
        itens.append(extra)
        if len(itens) >= max_items:
            break
    return itens


def _buscar_pelando_api_feed(max_items=40):
    try:
        r = requests.get(
            "https://api-web.pelando.com.br/feed/v2/recents?limit=50&hideExpired=true",
            headers=_headers_portal_chrome(
                referer="https://www.pelando.com.br/",
                accept="application/json, text/plain, */*",
            ),
            timeout=8,
        )
        if getattr(r, "status_code", 0) != 200:
            log.warning("Pelando API HTTP %s", getattr(r, "status_code", "?"))
            return []
        dados = r.json()
    except Exception as e:
        log.warning("Falha Pelando API: %s", e)
        return []
    itens = []
    vistos = set()
    deals = (((dados.get("data") or {}).get("deals")) if isinstance(dados, dict) else None) or []
    for deal in deals:
        if not isinstance(deal, dict):
            continue
        titulo = str(deal.get("title") or "").strip()
        slug = str(deal.get("slug") or "").strip()
        deal_id = str(deal.get("id") or "").strip()
        preco = _preco_json_embutido(deal.get("price"))
        if not titulo or not slug or not deal_id or preco is None or deal_id in vistos:
            continue
        vistos.add(deal_id)
        desconto = _preco_json_embutido(deal.get("discountPercentage"))
        original = None
        if desconto is not None and 0 < desconto < 100:
            original = round(preco / (1 - desconto / 100), 2)
            if original <= preco:
                original = None
        valores = [original, preco] if original is not None else [preco]
        loja_obj = deal.get("store") if isinstance(deal.get("store"), dict) else {}
        loja_txt = f"{loja_obj.get('name') or ''} {titulo}"
        loja = _detectar_loja_oferta(loja_txt)
        texto = _montar_texto_card(titulo, valores, "", loja)
        foto = deal.get("image") or deal.get("thumbnail") or ""
        if isinstance(foto, dict):
            foto = foto.get("url") or foto.get("src") or ""
        itens.append({
            "texto": texto,
            "titulo": titulo,
            "preco": preco,
            "link": f"https://www.pelando.com.br/d/{slug}",
            "link_cupom": "",
            "cupom": "",
            "foto": str(foto or "").strip() or None,
            "origem": "Pelando",
            "canal": "Fonte: Pelando",
            "loja": loja,
            "ts": time.time(),
        })
        if len(itens) >= max_items:
            break
    if itens:
        log.info("Pelando API fallback: %d item(ns) extraido(s)", len(itens))
    return itens


def _extrair_itens_pelando(html_texto, base_url="https://www.pelando.com.br", max_items=40):
    itens = []
    vistos = set()
    try:
        soup = BeautifulSoup(html_texto or "", "html.parser")
    except Exception:
        return itens
    for card in soup.select('div[class*="deal-card"]'):
        try:
            a = card.select_one('a[href*="/d/"]')
            if not a:
                continue
            href = urljoin(base_url, (a.get("href") or "").strip())
            if not href.startswith(("http://", "https://")):
                continue
            if "/d/" not in (urlparse(href).path or ""):
                continue
            chave = url_limpa_dedup(href) or href
            if chave in vistos:
                continue
            texto_raw = re.sub(r"\s+", " ", card.get_text(" ", strip=True))
            if len(texto_raw) < 18:
                continue
            titulo = ""
            for sel in ("h2", "h3", "h4", 'a[href*="/d/"]'):
                el = card.select_one(sel)
                if el is None:
                    continue
                cand = _limpar_titulo_card(el.get_text(" ", strip=True))
                if len(cand) >= 8 and not cand.lower().startswith("r$"):
                    titulo = cand
                    break
            if not titulo:
                prefixo = re.split(r"(?i)(?:vendido\s+por|h[aá]\s+\d+|\bR\$\s*\d)", texto_raw, maxsplit=1)[0]
                titulo = _limpar_titulo_card(prefixo)
            valores = _precos_em_ordem_card(texto_raw)
            loja = _detectar_loja_oferta(texto_raw)
            texto = _montar_texto_card(titulo, valores, texto_raw, loja)
            if not titulo and not valores:
                continue
            preco = valores[-1] if valores else extrair_preco(texto)
            vistos.add(chave)
            itens.append({
                "texto": texto,
                "titulo": titulo or texto[:120],
                "preco": preco,
                "link": href,
                "link_cupom": extrair_link_cupom(texto_raw),
                "cupom": extrair_cupom(texto_raw),
                "foto": _imagem_do_card(card, base_url),
                "origem": "Pelando",
                "canal": "Fonte: Pelando",
                "loja": loja,
                "ts": _timestamp_relativo_oferta(texto_raw),
            })
            if len(itens) >= max_items:
                break
        except Exception as e:
            log.debug("Erro extraindo card Pelando: %s", e)
    return _completar_itens_portal_json(itens, html_texto, "Pelando", base_url, max_items)


def _extrair_itens_promobit(html_texto, base_url="https://www.promobit.com.br", max_items=40):
    itens = []
    vistos = set()
    try:
        soup = BeautifulSoup(html_texto or "", "html.parser")
    except Exception:
        return itens
    for a in soup.select('a[href*="/oferta/"], a[href*="promoby.me"]'):
        try:
            href = urljoin(base_url, (a.get("href") or "").strip())
            if not href.startswith(("http://", "https://")):
                continue
            card = None
            for parent in a.parents:
                if getattr(parent, "name", "") in ("body", "html", "[document]"):
                    break
                txt_parent = re.sub(r"\s+", " ", parent.get_text(" ", strip=True))
                if "pegar promo" in normalizar(txt_parent) and len(txt_parent) <= 750:
                    card = parent
                    break
                if len(txt_parent) > 1200:
                    break
            if card is None:
                continue
            texto_raw = re.sub(r"\s+", " ", card.get_text(" ", strip=True))
            if len(texto_raw) < 18:
                continue
            m_tempo = re.search(
                r"(?i)\b(?:h[aá]|ha)\s+\d+\s*(?:h|hora|horas|min|minuto|minutos|d|dia|dias)\b",
                texto_raw,
            )
            depois = texto_raw[m_tempo.end():] if m_tempo else texto_raw
            titulo_bruto = re.split(r"(?i)\bR\$\s*\d", depois, maxsplit=1)[0]
            titulo_bruto = re.split(r"(?i)\bpegar\s+promo", titulo_bruto, maxsplit=1)[0]
            titulo = _limpar_titulo_card(titulo_bruto)
            valores = _precos_em_ordem_card(texto_raw)
            loja = _detectar_loja_oferta(texto_raw[:max(180, len(texto_raw) - 120)])
            if not titulo or len(titulo) < 6:
                titulo = _limpar_titulo_card(texto_raw[:160])
            texto = _montar_texto_card(titulo, valores, texto_raw, loja)
            chave = (url_limpa_dedup(href) or href) + "|" + normalizar(titulo)[:80]
            if chave in vistos:
                continue
            if not titulo and not valores:
                continue
            vistos.add(chave)
            itens.append({
                "texto": texto,
                "titulo": titulo or texto[:120],
                "preco": valores[-1] if valores else extrair_preco(texto),
                "link": href,
                "link_cupom": extrair_link_cupom(texto_raw),
                "cupom": extrair_cupom(texto_raw),
                "foto": _imagem_do_card(card, base_url),
                "origem": "Promobit",
                "canal": "Fonte: Promobit",
                "loja": loja,
                "ts": _timestamp_relativo_oferta(texto_raw),
            })
            if len(itens) >= max_items:
                break
        except Exception as e:
            log.debug("Erro extraindo card Promobit: %s", e)
    return _completar_itens_portal_json(itens, html_texto, "Promobit", base_url, max_items)


def _obter_cartoes_portais_v6(max_items=60):
    agora = time.time()
    with _CACHE_PORTAIS_V6_LOCK:
        if _CACHE_PORTAIS_V6.get("ts") and agora - float(_CACHE_PORTAIS_V6.get("ts") or 0) < _CACHE_PORTAIS_V6_TTL:
            return _CACHE_PORTAIS_V6
        pelando = []
        promobit = []
        for url_pelando in (
            "https://www.pelando.com.br/recentes",
            "https://www.pelando.com.br/",
        ):
            try:
                r = requests.get(
                    url_pelando,
                    headers=_headers_portal_chrome("https://www.pelando.com.br/"),
                    timeout=8,
                )
                if getattr(r, "status_code", 0) == 200 and getattr(r, "content", None):
                    pelando = _extrair_itens_pelando(
                        _texto_html_resposta_v6(r), "https://www.pelando.com.br", max_items=max_items
                    )
                else:
                    log.warning("Pelando HTTP %s (%s)", getattr(r, "status_code", "?"), url_pelando)
            except Exception as e:
                log.warning("Falha Pelando: %s", e)
            if pelando:
                break
        if not pelando:
            pelando = _buscar_pelando_api_feed(max_items=max_items)
        for url_promobit in (
            "https://www.promobit.com.br/promocoes/",
            "https://www.promobit.com.br/promocoes/mais-recentes/",
        ):
            try:
                r = requests.get(
                    url_promobit,
                    headers=_headers_portal_chrome("https://www.promobit.com.br/"),
                    timeout=8,
                )
                if getattr(r, "status_code", 0) == 200 and getattr(r, "content", None):
                    promobit = _extrair_itens_promobit(
                        _texto_html_resposta_v6(r), "https://www.promobit.com.br", max_items=max_items
                    )
                else:
                    log.warning("Promobit HTTP %s (%s)", getattr(r, "status_code", "?"), url_promobit)
            except Exception as e:
                log.warning("Falha Promobit: %s", e)
            if promobit:
                break
        por_loja = {"shopee": [], "mercadolivre": [], "amazon": [], "magalu": []}
        for item in pelando + promobit:
            loja = item.get("loja") or _detectar_loja_oferta(item.get("texto") or "")
            if loja in por_loja and len(por_loja[loja]) < max_items:
                por_loja[loja].append(item)
        _CACHE_PORTAIS_V6.update({
            "ts": time.time(),
            "pelando": pelando,
            "promobit": promobit,
            "por_loja": por_loja,
        })
        log.info(
            "Portais v6: Pelando=%d Promobit=%d | fallback por loja: Shopee=%d ML=%d Amazon=%d Magalu=%d",
            len(pelando), len(promobit), len(por_loja["shopee"]),
            len(por_loja["mercadolivre"]), len(por_loja["amazon"]), len(por_loja["magalu"]),
        )
        return _CACHE_PORTAIS_V6


def _ofertas_fallback_loja_v6(loja, max_items=20):
    cache = _obter_cartoes_portais_v6(max_items=max(40, max_items))
    brutos = list((cache.get("por_loja") or {}).get(loja) or [])
    nomes = {
        "shopee": ("Shopee", "Fonte: Shopee"),
        "mercadolivre": ("Mercado Livre", "Fonte: Mercado Livre"),
        "amazon": ("Amazon", "Fonte: Amazon"),
        "magalu": ("Magalu", "Fonte: Magalu"),
    }
    origem, canal = nomes.get(loja, ("Portal", "Fonte: Portal"))
    out = []
    for it in brutos[:max_items]:
        novo = dict(it)
        novo["origem"] = origem
        novo["canal"] = canal
        novo["loja"] = loja
        out.append(novo)
    return out


def buscar_pelando(max_items=40):
    cache = _obter_cartoes_portais_v6(max_items=max(40, max_items))
    itens = [dict(it) for it in (cache.get("pelando") or [])[:max_items]]
    log.info("Pelando: %d item(ns) extraido(s)", len(itens))
    return itens


def buscar_promobit(max_items=40):
    cache = _obter_cartoes_portais_v6(max_items=max(40, max_items))
    itens = [dict(it) for it in (cache.get("promobit") or [])[:max_items]]
    log.info("Promobit: %d item(ns) extraido(s)", len(itens))
    return itens


def _extrair_itens_gatry(html_texto, base_url="https://www.gatry.com", max_items=40):
    itens = []
    vistos = set()
    try:
        soup = BeautifulSoup(html_texto or "", "html.parser")
    except Exception:
        return itens
    for a in soup.select("a[href*='/promocoes/']"):
        try:
            href = urljoin(base_url, (a.get("href") or "").strip())
            if not href.startswith(("http://", "https://")):
                continue
            path = urlparse(href).path or ""
            if not re.search(r"/promocoes/[0-9a-fA-F-]{16,}", path):
                continue
            chave = url_limpa_dedup(href) or href
            if chave in vistos:
                continue
            titulo = _limpar_titulo_card(a.get_text(" ", strip=True))
            if not titulo or len(titulo) < 6:
                continue
            card = a.find_parent("li") or a.parent or a
            texto_card = re.sub(r"\s+", " ", card.get_text(" ", strip=True))
            valores = _precos_em_ordem_card(texto_card)
            if not valores:
                continue
            loja = _detectar_loja_oferta(texto_card)
            texto = _montar_texto_card(titulo, valores, texto_card, loja)
            vistos.add(chave)
            itens.append({
                "texto": texto,
                "titulo": titulo,
                "preco": valores[-1] if valores else extrair_preco(texto),
                "link": href,
                "link_cupom": extrair_link_cupom(texto_card),
                "cupom": extrair_cupom(texto_card),
                "foto": _imagem_do_card(card, base_url),
                "origem": "Gatry",
                "canal": "Fonte: Gatry",
                "loja": loja,
                "ts": _timestamp_relativo_oferta(texto_card),
            })
            if len(itens) >= max_items:
                break
        except Exception as e:
            log.debug("Erro extraindo card Gatry: %s", e)
    return _completar_itens_portal_json(itens, html_texto, "Gatry", base_url, max_items)


def buscar_gatry(max_items=40):
    itens = []
    for url_gatry in ("https://www.gatry.com/promocoes", "https://www.gatry.com/"):
        try:
            r = requests.get(
                url_gatry,
                headers=_headers_portal_chrome("https://www.gatry.com/promocoes"),
                timeout=8,
            )
            if getattr(r, "status_code", 0) == 200 and getattr(r, "content", None):
                itens = _extrair_itens_gatry(
                    _texto_html_resposta_v6(r), "https://www.gatry.com", max_items=max_items
                )
            else:
                log.warning("Gatry HTTP %s (%s)", getattr(r, "status_code", "?"), url_gatry)
        except Exception as e:
            log.warning("Falha Gatry: %s", e)
        if itens:
            break
    log.info("Gatry: %d item(ns) extraido(s)", len(itens))
    return itens


def _extrair_itens_hardmob(html_texto, base_url="https://www.hardmob.com.br", max_items=40):
    itens = []
    vistos = set()
    try:
        soup = BeautifulSoup(html_texto or "", "html.parser")
    except Exception:
        return itens
    for a in soup.select('a[id^="thread_title_"], a[href*="/threads/"]'):
        try:
            href = urljoin(base_url, (a.get("href") or "").strip())
            if not href.startswith(("http://", "https://")):
                continue
            if "/threads/" not in (urlparse(href).path or ""):
                continue
            chave = url_limpa_dedup(href) or href
            if chave in vistos:
                continue
            titulo = _limpar_titulo_card(a.get_text(" ", strip=True))
            if not titulo or len(titulo) < 8:
                continue
            card = a.find_parent("li") or a.find_parent("tr") or a.parent or a
            texto_card = re.sub(r"\s+", " ", card.get_text(" ", strip=True))
            valores = _precos_em_ordem_card(texto_card)
            preco = valores[-1] if valores else extrair_preco(texto_card)
            if preco is None:
                continue
            loja = _detectar_loja_oferta(texto_card)
            texto = _montar_texto_card(titulo, valores or [preco], texto_card, loja)
            vistos.add(chave)
            itens.append({
                "texto": texto,
                "titulo": titulo,
                "preco": preco,
                "link": href,
                "link_cupom": extrair_link_cupom(texto_card),
                "cupom": extrair_cupom(texto_card),
                "foto": _imagem_do_card(card, base_url),
                "origem": "Hardmob",
                "canal": "Fonte: Hardmob",
                "loja": loja,
                "ts": _timestamp_relativo_oferta(texto_card),
            })
            if len(itens) >= max_items:
                break
        except Exception as e:
            log.debug("Erro extraindo card Hardmob: %s", e)
    return _completar_itens_portal_json(itens, html_texto, "Hardmob", base_url, max_items)


def _extrair_itens_hardmob_rss(xml_texto, max_items=40):
    itens = []
    try:
        raiz = ET.fromstring(str(xml_texto or "").strip())
    except Exception as e:
        log.debug("RSS Hardmob invalido: %s", e)
        return itens
    for node in raiz.findall(".//item"):
        try:
            titulo = _limpar_titulo_card(node.findtext("title") or "")
            link = (node.findtext("link") or "").strip()
            descricao = str(node.findtext("description") or "")
            if not titulo or not link:
                continue
            texto_bruto = f"{titulo} {descricao}"
            preco = extrair_preco(texto_bruto)
            if preco is None:
                continue
            valores = _precos_em_ordem_card(texto_bruto) or [preco]
            loja = _detectar_loja_oferta(texto_bruto)
            texto = _montar_texto_card(titulo, valores, descricao, loja)
            itens.append({
                "texto": texto,
                "titulo": titulo,
                "preco": preco,
                "link": link,
                "link_cupom": extrair_link_cupom(texto_bruto),
                "cupom": extrair_cupom(texto_bruto),
                "foto": None,
                "origem": "Hardmob",
                "canal": "Fonte: Hardmob",
                "loja": loja,
                "ts": time.time(),
            })
            if len(itens) >= max_items:
                break
        except Exception as e:
            log.debug("Erro extraindo item RSS Hardmob: %s", e)
            continue
    return itens


def buscar_hardmob(max_items=40):
    itens = []
    for url_hardmob in (
        "https://www.hardmob.com.br/forums/407-Promocoes",
        "https://www.hardmob.com.br/forums/407-Promo%C3%A7%C3%B5es",
    ):
        try:
            r = requests.get(
                url_hardmob,
                headers=_headers_portal_chrome("https://www.hardmob.com.br/"),
                timeout=8,
            )
            if getattr(r, "status_code", 0) == 200 and getattr(r, "content", None):
                itens = _extrair_itens_hardmob(
                    _texto_html_resposta_v6(r), "https://www.hardmob.com.br", max_items=max_items
                )
                if itens:
                    break
            else:
                log.warning("Hardmob HTTP %s (%s)", getattr(r, "status_code", "?"), url_hardmob)
        except Exception as e:
            log.warning("Falha Hardmob: %s", e)
    if not itens:
        try:
            r = requests.get(
                "https://www.hardmob.com.br/forums/external.php?type=RSS2&forumids=407",
                headers=_headers_portal_chrome(
                    "https://www.hardmob.com.br/forums/407-Promocoes",
                    accept="application/rss+xml,application/xml,text/xml,*/*;q=0.8",
                ),
                timeout=8,
            )
            if getattr(r, "status_code", 0) == 200 and getattr(r, "content", None):
                itens = _extrair_itens_hardmob_rss(_texto_html_resposta_v6(r), max_items=max_items)
                if itens:
                    log.info("Hardmob RSS fallback: %d item(ns) extraido(s)", len(itens))
            else:
                log.warning("Hardmob RSS HTTP %s", getattr(r, "status_code", "?"))
        except Exception as e:
            log.warning("Falha Hardmob RSS: %s", e)
    log.info("Hardmob: %d item(ns) extraido(s)", len(itens))
    return itens


def _extrair_cards_genericos_loja(html_texto, base_url, origem, filtro_host=None, max_items=30):
    itens = []
    vistos = set()
    soup = BeautifulSoup(html_texto or "", "html.parser")
    for a in soup.select("a[href]"):
        try:
            href = urljoin(base_url, (a.get("href") or "").strip())
            if not _eh_link_produto_direto(href):
                continue
            host = _host_url(href)
            if filtro_host and filtro_host not in host:
                continue
            chave = url_limpa_dedup(href) or href
            if chave in vistos:
                continue
            card = a
            texto_raw = a.get_text(" ", strip=True)
            for parent in a.parents:
                if getattr(parent, "name", "") in ("body", "html", "[document]"):
                    break
                txt_parent = re.sub(r"\s+", " ", parent.get_text(" ", strip=True))
                if len(txt_parent) > 800:
                    break
                if len(txt_parent) >= max(20, len(texto_raw)) and re.search(r"R\$\s*\d", txt_parent):
                    card = parent
                    texto_raw = txt_parent
                    if len(txt_parent) <= 520:
                        break
            if not re.search(r"R\$\s*\d", texto_raw):
                continue
            titulo = ""
            for sel in ("h2", "h3", "h4", "[class*='title']", "[class*='name']", "[data-testid*='title']"):
                el = card.select_one(sel) if hasattr(card, "select_one") else None
                if el is None:
                    continue
                cand = _limpar_titulo_card(el.get_text(" ", strip=True))
                if len(cand) >= 8 and not re.search(r"\bR\$\s*\d", cand):
                    titulo = cand
                    break
            if not titulo:
                a_txt = _limpar_titulo_card(a.get_text(" ", strip=True))
                if len(a_txt) >= 8 and not re.search(r"\bR\$\s*\d", a_txt):
                    titulo = a_txt
            if not titulo:
                img = card.select_one("img[alt]") if hasattr(card, "select_one") else None
                if img:
                    cand = _limpar_titulo_card(img.get("alt") or "")
                    if len(cand) >= 8:
                        titulo = cand
            valores = _precos_em_ordem_card(texto_raw)
            if not titulo and len(texto_raw) > 15:
                titulo = _limpar_titulo_card(
                    re.split(r"(?i)(?:\bde\s*)?\bR\$\s*\d", texto_raw, maxsplit=1)[0]
                )
            if not titulo and not valores:
                continue
            texto = _montar_texto_card(titulo, valores, texto_raw, origem)
            vistos.add(chave)
            itens.append({
                "texto": texto,
                "titulo": titulo or texto[:120],
                "preco": valores[-1] if valores else extrair_preco(texto),
                "link": normalizar_link_produto(href),
                "link_cupom": "",
                "cupom": "",
                "foto": _imagem_do_card(card, base_url),
                "origem": origem,
                "canal": f"Fonte: {origem}",
                "loja": _detectar_loja_oferta(origem),
            })
            if len(itens) >= max_items:
                break
        except Exception:
            continue
    return itens


def _buscar_shopee_direto(max_items=20):
    if requests is None:
        return []
    headers = {
        **PORTAL_HEADERS,
        "Accept": "application/json, text/plain, */*",
        "Referer": "https://shopee.com.br/",
        "x-api-source": "pc",
        "x-requested-with": "XMLHttpRequest",
    }
    url = (
        "https://shopee.com.br/api/v4/search/search_items?"
        + urlencode({
            "by": "relevancy", "keyword": "notebook", "limit": max_items,
            "newest": 0, "order": "desc", "page_type": "search",
            "scenario": "PAGE_GLOBAL_SEARCH", "version": 2,
        })
    )
    try:
        r = requests.get(url, headers=headers, timeout=5)
    except Exception as e:
        log.debug("Shopee direto falhou: %s", e)
        return []
    if getattr(r, "status_code", 0) != 200:
        log.info("Shopee direto bloqueado/indisponivel (HTTP %s).", getattr(r, "status_code", "?"))
        return []
    try:
        data = r.json() if hasattr(r, "json") else json.loads(getattr(r, "text", "{}"))
    except Exception:
        return []
    brutos = []
    if isinstance(data, dict):
        brutos = data.get("items") or ((data.get("data") or {}).get("items") if isinstance(data.get("data"), dict) else None) or []
        if not brutos and isinstance(data.get("data"), dict):
            brutos = (data["data"].get("sections") or [])
        if brutos and isinstance(brutos[0], dict) and isinstance(brutos[0].get("data"), dict):
            brutos = brutos[0]["data"].get("item") or brutos[0]["data"].get("items") or []
    out = []
    for bruto in brutos or []:
        try:
            if not isinstance(bruto, dict):
                continue
            it = bruto.get("item_basic") or bruto.get("item") or bruto
            if not isinstance(it, dict):
                continue
            nome = str(it.get("name") or it.get("item_name") or "").strip()
            preco_bruto = it.get("price") or it.get("price_min") or it.get("price_max")
            if preco_bruto is None:
                preco_bruto = (it.get("price_info") or {}).get("price") if isinstance(it.get("price_info"), dict) else None
            try:
                preco = float(preco_bruto)
            except (TypeError, ValueError):
                preco = None
            if preco is not None and preco > 10000:
                preco = preco / 100000.0
            itemid = it.get("itemid") or it.get("item_id")
            shopid = it.get("shopid") or it.get("shop_id")
            if not nome or preco is None or not itemid or not shopid:
                continue
            imagem = str(it.get("image") or it.get("image_url") or "").strip()
            foto = ("https://cf.shopee.com.br/file/" + imagem) if imagem and not imagem.startswith("http") else (imagem or None)
            link = f"https://shopee.com.br/product/{shopid}/{itemid}"
            texto = _montar_texto_card(nome, [preco], "", "Shopee")
            out.append({
                "texto": texto,
                "titulo": nome,
                "preco": preco,
                "link": link,
                "link_cupom": "",
                "cupom": "",
                "foto": foto,
                "origem": "Shopee",
                "canal": "Fonte: Shopee",
                "loja": "shopee",
            })
            if len(out) >= max_items:
                break
        except Exception:
            continue
    return out


def _buscar_ml_direto(max_items=20):
    headers = dict(ML_API_HEADERS)
    urls = [
        f"https://api.mercadolibre.com/sites/MLB/search?q=ofertas&limit={max_items}",
        f"https://api.mercadolibre.com/sites/MLB/search?category=MLB1055&condition=new&sort=price_asc&limit={max_items}",
        f"https://api.mercadolivre.com/sites/MLB/search?q=ofertas&limit={max_items}",
    ]
    todos = []
    vistos = set()
    for url in urls:
        try:
            r = requests.get(url, headers=headers, timeout=6)
        except Exception as e:
            log.debug("ML API falhou: %s", e)
            continue
        if getattr(r, "status_code", 0) != 200:
            continue
        try:
            data = r.json() if hasattr(r, "json") else json.loads(getattr(r, "text", "{}"))
        except Exception:
            continue
        out = []
        for it in (data.get("results") or []) if isinstance(data, dict) else []:
            try:
                if not isinstance(it, dict):
                    continue
                nome = str(it.get("title") or "").strip()
                preco = it.get("price")
                if isinstance(preco, dict):
                    preco = preco.get("amount")
                try:
                    preco = float(preco)
                except (TypeError, ValueError):
                    preco = None
                antigo = it.get("original_price")
                try:
                    antigo = float(antigo) if antigo is not None else None
                except (TypeError, ValueError):
                    antigo = None
                link = str(it.get("permalink") or it.get("url") or "").strip()
                if not nome or preco is None or not link or link in vistos:
                    continue
                vistos.add(link)
                texto = _montar_texto_card(
                    nome,
                    [antigo, preco] if antigo is not None and antigo > preco else [preco],
                    "",
                    "Mercado Livre",
                )
                thumb = str(it.get("thumbnail") or "").replace("http://", "https://")
                out.append({
                    "texto": texto,
                    "titulo": nome,
                    "preco": preco,
                    "link": link,
                    "link_cupom": "",
                    "cupom": "",
                    "foto": thumb or None,
                    "origem": "Mercado Livre",
                    "canal": "Fonte: Mercado Livre",
                    "loja": "mercadolivre",
                })
                if len(out) >= max_items:
                    break
            except Exception:
                continue
        todos.extend(out)
        if len(todos) >= max_items:
            break
    return todos[:max_items]


def _buscar_ml_html_direto(max_items=20):
    try:
        r = requests.get("https://www.mercadolivre.com.br/ofertas", headers=ML_HEADERS, timeout=5)
        if getattr(r, "status_code", 0) != 200 or not getattr(r, "text", ""):
            return []
        itens = _extrair_cards_genericos_loja(
            _texto_html_resposta_v6(r), "https://www.mercadolivre.com.br/", "Mercado Livre",
            filtro_host="mercadolivre.com", max_items=max_items,
        )
        for it in itens:
            if not it.get("link") or not _eh_link_produto_direto(it["link"]):
                continue
            if re.search(r"/(?:social|login|busca|categorias)(?:/|$)", urlparse(it["link"]).path.lower()):
                it["_descartar"] = True
        return [it for it in itens if not it.get("_descartar")]
    except Exception as e:
        log.debug("ML HTML direto falhou: %s", e)
        return []


def _buscar_amazon_direto(max_items=20):
    headers = {
        **PORTAL_HEADERS,
        "Referer": "https://www.amazon.com.br/",
        "Accept-Language": "pt-BR,pt;q=0.9,en-US;q=0.8,en;q=0.7",
    }
    for url in ("https://www.amazon.com.br/deals", "https://www.amazon.com.br/ofertas"):
        try:
            r = requests.get(url, headers=headers, timeout=5)
        except Exception as e:
            log.debug("Amazon direto falhou: %s", e)
            continue
        if getattr(r, "status_code", 0) != 200 or not getattr(r, "content", None):
            log.info("Amazon direto bloqueado/indisponivel (HTTP %s).", getattr(r, "status_code", "?"))
            continue
        soup = BeautifulSoup(_texto_html_resposta_v6(r), "html.parser")
        out = []
        for card in soup.select("div[data-asin]"):
            asin = str(card.get("data-asin") or "").strip().upper()
            if not asin or not re.fullmatch(r"[A-Z0-9]{10}", asin):
                continue
            try:
                titulo = ""
                h2 = card.select_one("h2")
                if h2:
                    titulo = _limpar_titulo_card(h2.get_text(" ", strip=True))
                if not titulo:
                    img = card.select_one("img[alt]")
                    if img:
                        titulo = _limpar_titulo_card(img.get("alt") or "")
                if len(titulo) < 8:
                    continue
                preco = None
                for sel in (".a-price .a-offscreen", "span.a-price span.a-offscreen", ".a-price"):
                    el = card.select_one(sel)
                    if el:
                        preco = extrair_preco(el.get_text(" ", strip=True))
                        if preco is not None:
                            break
                antigo = None
                for sel in (".a-text-price .a-offscreen", "span.a-text-price", "span.a-price.a-text-price"):
                    el = card.select_one(sel)
                    if el:
                        antigo = extrair_preco(el.get_text(" ", strip=True))
                        if antigo is not None:
                            break
                vals = []
                if antigo is not None and preco is not None and antigo > preco:
                    vals = [antigo, preco]
                elif preco is not None:
                    vals = [preco]
                texto = _montar_texto_card(titulo, vals, "", "Amazon")
                img = card.select_one("img.s-image, img")
                foto = None
                if img:
                    src = (img.get("src") or "").strip()
                    if src and src.startswith(("http://", "https://")):
                        foto = src.replace("http://", "https://")
                out.append({
                    "texto": texto,
                    "titulo": titulo,
                    "preco": preco,
                    "link": f"https://www.amazon.com.br/dp/{asin}",
                    "link_cupom": "",
                    "cupom": "",
                    "foto": foto,
                    "origem": "Amazon",
                    "canal": "Fonte: Amazon",
                    "loja": "amazon",
                })
                if len(out) >= max_items:
                    break
            except Exception:
                continue
        if out:
            return out
    return []


def _buscar_magalu_direto(max_items=20):
    urls = [
        "https://www.magazineluiza.com.br/ofertas",
        "https://www.magazineluiza.com.br/ofertas-do-dia",
    ]
    for url in urls:
        try:
            r = requests.get(
                url,
                headers=_headers_portal_chrome("https://www.magazineluiza.com.br/"),
                timeout=8,
            )
        except Exception as e:
            log.debug("Magalu direto falhou: %s", e)
            continue
        if getattr(r, "status_code", 0) != 200 or not getattr(r, "content", None):
            log.info("Magalu direto bloqueado/indisponivel (HTTP %s).", getattr(r, "status_code", "?"))
            continue
        itens = _extrair_cards_genericos_loja(
            _texto_html_resposta_v6(r), "https://www.magazineluiza.com.br/", "Magalu",
            filtro_host="magazineluiza.com", max_items=max_items,
        )
        if itens:
            return itens
    return []


def buscar_shopee_ofertas(max_items=20):
    diretos = _buscar_shopee_direto(max_items=max_items)
    if diretos:
        return diretos
    fallback = _ofertas_fallback_loja_v6("shopee", max_items=max_items)
    if fallback:
        log.info("Shopee: %d oferta(s) via fallback de portais.", len(fallback))
    return fallback


def buscar_mercado_livre_ofertas(max_items=20):
    diretos = _buscar_ml_direto(max_items=max_items)
    if not diretos:
        diretos = _buscar_ml_html_direto(max_items=max_items)
    if diretos:
        return diretos
    fallback = _ofertas_fallback_loja_v6("mercadolivre", max_items=max_items)
    if fallback:
        log.info("Mercado Livre: %d oferta(s) via fallback de portais.", len(fallback))
    return fallback


def buscar_amazon_ofertas(max_items=20):
    diretos = _buscar_amazon_direto(max_items=max_items)
    if diretos:
        return diretos
    fallback = _ofertas_fallback_loja_v6("amazon", max_items=max_items)
    if fallback:
        log.info("Amazon: %d oferta(s) via fallback de portais.", len(fallback))
    return fallback


def buscar_magalu_ofertas(max_items=20):
    diretos = _buscar_magalu_direto(max_items=max_items)
    if diretos:
        return diretos
    fallback = _ofertas_fallback_loja_v6("magalu", max_items=max_items)
    if fallback:
        log.info("Magalu: %d oferta(s) via fallback de portais.", len(fallback))
    return fallback


def buscar_canais_varredura(limite_por_canal=VARREDURA_MANUAL_LIMITE_CANAL, janela_segundos=None):
    with _TELETHON_RUNTIME_LOCK:
        loop = _TELETHON_RUNTIME.get("loop")
        client = _TELETHON_RUNTIME.get("client")
        entidades = list(_TELETHON_RUNTIME.get("entidades") or [])
    if loop is None or client is None or not entidades or loop.is_closed():
        return []
    try:
        fut = asyncio.run_coroutine_threadsafe(
            _coletar_mensagens_recentes_canais(
                client, entidades, limite_por_canal=limite_por_canal, janela_segundos=janela_segundos
            ),
            loop,
        )
        bruto = fut.result(timeout=90)
    except Exception as e:
        log.debug("Canais varredura indisponiveis: %s", e)
        return []
    out = []
    for item in bruto or []:
        if not isinstance(item, dict):
            continue
        texto = str(item.get("texto") or "").strip()
        if not texto:
            continue
        foto = item.get("foto")
        out.append({
            "texto": texto,
            "titulo": limpar_nome_produto(texto)[:120],
            "preco": extrair_preco(texto),
            "link": item.get("link") or extrair_primeiro_link(texto),
            "link_msg": item.get("link_msg") or "",
            "link_cupom": item.get("link_cupom") or "",
            "cupom": item.get("cupom") or "",
            "foto": foto,
            "origem": item.get("origem") or "Telegram",
            "canal": item.get("canal") or "Telegram",
            "loja": _detectar_loja_oferta(texto),
            "ts": item.get("ts") or time.time(),
            "msg_id": item.get("msg_id"),
        })
    return out


def _item_ml_para_varredura(it, origem_padrao="Mercado Livre"):
    if not isinstance(it, dict):
        return None
    if it.get("texto") and it.get("link"):
        novo = dict(it)
        novo.setdefault("origem", origem_padrao)
        novo.setdefault("canal", f"Fonte: {origem_padrao}")
        return novo
    titulo = str(it.get("title") or it.get("titulo") or "").strip()
    link = str(it.get("permalink") or it.get("link") or it.get("url") or "").strip()
    if not titulo or not link:
        return None
    try:
        preco = float(it.get("price"))
    except (TypeError, ValueError):
        preco = None
    if preco is None:
        preco = extrair_preco(titulo)
    original = it.get("original_price")
    try:
        original = float(original) if original is not None else None
    except (TypeError, ValueError):
        original = None
    valores = [v for v in (original, preco) if v is not None]
    texto = _montar_texto_card(titulo, valores, "", origem_padrao)
    return {
        "texto": texto,
        "titulo": titulo,
        "preco": preco,
        "link": link,
        "link_cupom": "",
        "cupom": "",
        "foto": it.get("image") or it.get("thumbnail") or it.get("foto"),
        "origem": origem_padrao,
        "canal": f"Fonte: {origem_padrao}",
        "loja": "mercadolivre" if "livre" in origem_padrao.lower() else origem_padrao.lower(),
        "ts": it.get("ts") or time.time(),
    }


def _coletar_ml_varredura_manual(max_items=30):
    itens = []
    vistos = set()
    funcoes = (
        lambda: buscar_mercado_livre_ofertas(max_items=max_items),
        lambda: _buscar_ml_api_queries(),
    )
    executor = concurrent.futures.ThreadPoolExecutor(max_workers=2, thread_name_prefix="ml-manual")
    futuros = [executor.submit(fn) for fn in funcoes]
    try:
        for fut in concurrent.futures.as_completed(futuros, timeout=9):
            try:
                brutos = fut.result() or []
            except Exception as e:
                log.debug("Varredura ML manual: fonte falhou: %s", e)
                continue
            for it in brutos:
                conv = _item_ml_para_varredura(it)
                if not conv:
                    continue
                chave = url_limpa_dedup(conv.get("link") or "") or conv.get("link") or conv.get("titulo")
                if chave in vistos:
                    continue
                vistos.add(chave)
                itens.append(conv)
                if len(itens) >= max_items:
                    return itens
    except concurrent.futures.TimeoutError:
        log.warning("Varredura ML manual: timeout interno de 9s.")
    finally:
        executor.shutdown(wait=False, cancel_futures=True)
    return itens


def _coletar_kabum_varredura_manual(max_items=30):
    try:
        import monitor as _monitor_kabum
        brutos = _monitor_kabum._coletar_ofertas_kabum_sync(timeout=10)
    except Exception as e:
        log.debug("Varredura KaBuM manual indisponivel: %s", e)
        return []
    itens = []
    for it in brutos or []:
        if not isinstance(it, dict):
            continue
        titulo = str(it.get("title") or "").strip()
        link = str(it.get("url") or it.get("permalink") or "").strip()
        try:
            preco = float(it.get("price"))
        except (TypeError, ValueError):
            preco = None
        if not titulo or not link or preco is None:
            continue
        try:
            original = float(it.get("original_price"))
        except (TypeError, ValueError):
            original = None
        valores = [v for v in (original, preco) if v is not None]
        texto = _montar_texto_card(titulo, valores, "", "KaBuM!")
        itens.append({
            "texto": texto,
            "titulo": titulo,
            "preco": preco,
            "link": link,
            "link_cupom": "",
            "cupom": "",
            "foto": it.get("image"),
            "origem": "KaBuM!",
            "canal": "Fonte: KaBuM!",
            "loja": "kabum",
            "ts": time.time(),
            "is_openbox": bool(it.get("is_openbox")),
        })
        if len(itens) >= max_items:
            break
    return itens


def buscar_ofertas_ciclo_rapido(max_items=40):
    fontes = [
        ("Pelando", buscar_pelando),
        ("Promobit", buscar_promobit),
        ("Shopee", buscar_shopee_ofertas),
        ("Mercado Livre", buscar_mercado_livre_ofertas),
        ("Amazon", buscar_amazon_ofertas),
        ("Magalu", buscar_magalu_ofertas),
    ]
    itens = []
    # Nao usar "with ThreadPoolExecutor" (o __exit__ aguarda threads presas).
    # Aqui o ciclo segue mesmo se uma fonte HTTP travar alem do limite.
    executor = concurrent.futures.ThreadPoolExecutor(max_workers=8, thread_name_prefix="ciclo-ofertas")
    try:
        futuros = {executor.submit(fn, max_items): nome for nome, fn in fontes}
        try:
            for fut in concurrent.futures.as_completed(futuros, timeout=15):
                nome = futuros.get(fut, "fonte")
                try:
                    itens.extend(fut.result() or [])
                except Exception as e:
                    log.warning("Falha fonte %s no ciclo rapido: %s", nome, e)
        except concurrent.futures.TimeoutError:
            log.warning("Ciclo rapido: tempo limite aguardando fontes.")
    finally:
        executor.shutdown(wait=False, cancel_futures=True)
    return itens


def processar_e_enviar_portais(itens, limite_envio=None):
    enviados = []
    novos = 0
    avaliados = []
    for ordem, item in enumerate(itens):
        try:
            texto = (item.get("texto") or "").strip()
            if not texto:
                continue
            resultados = _resultados_oferta_por_destino(texto)
            if not resultados:
                continue
            prioridade = _prioridade_resultados_oferta(texto, resultados)
            avaliados.append((prioridade, ordem, item, texto, resultados))
        except Exception as e:
            log.debug("Erro avaliando portal: %s", e)
    avaliados.sort(key=lambda x: (x[0], x[1]))
    for _, _, item, texto, resultados in avaliados:
        try:
            link_prod = item.get("link") or extrair_primeiro_link(texto)
            chave = chave_dedup(texto, link_prod or "")
            nao_resolvido = object()
            resolvido = nao_resolvido
            preco_atual_q, preco_antigo_q = extrair_preco_atual_e_antigo(limpar_texto_para_analise(texto))
            origem = item.get("origem") or "Portal"
            canal = item.get("canal") or f"Fonte: {origem}"
            for resultado in resultados:
                destino = resultado.get("chat_id")
                escopo = resultado.get("escopo")
                preco = resultado.get("preco")
                tipo = resultado.get("tipo")
                deve_enviar, preco_anterior_prod, assinatura_prod, reserva_prod = reservar_envio_produto(
                    texto, preco, link_prod or "", chat_id=escopo
                )
                if not deve_enviar:
                    continue
                if not assinatura_prod and ja_enviado(_namespace_produto_chat(chave, escopo)):
                    continue
                if resolvido is nao_resolvido:
                    resolvido = resolver_oferta_portal(link_prod or "", origem=origem)
                link_destino, cupom_pagina = resolvido
                link_destino = _limpar_link_para_envio(link_destino, origem=origem)
                if not link_destino or not _eh_link_produto_direto(link_destino):
                    fallback_link = _link_fallback_oferta(link_prod, item)
                    if fallback_link:
                        link_destino = fallback_link
                        log.info("Oferta de portal: resolvedor falhou, usando URL original limpa (%s): %s", origem, link_destino)
                    else:
                        log.info("Oferta de portal descartada sem URL direta de loja (%s): %s", origem, link_prod)
                        desfazer_reserva_produto(assinatura_prod, reserva_prod)
                        continue
                cupom = cupom_pagina or item.get("cupom") or ""
                alerta = formatar_alerta_telegram(
                    texto, link_destino, preco, origem, tipo=tipo,
                    cupom=cupom or None, link_cupom=item.get("link_cupom"), canal=canal,
                    preco_antigo=preco_antigo_q, preco_anterior_produto=preco_anterior_prod
                )
                foto = item.get("foto")
                ts_item_portal = item.get("ts")
                enviado_ok_portal = enviar_telegram(
                    caption=alerta,
                    origem=origem,
                    foto=foto,
                    chat_id=destino,
                    msg_date=ts_item_portal,
                    canal=canal,
                    titulo=limpar_nome_produto(texto)[:200],
                    link=link_destino,
                    preco=preco,
                    tipo=tipo,
                )
                if enviado_ok_portal:
                    novos += 1
                    enviados.append({"origem": origem, "preco": preco, "tipo": tipo, "link": link_prod, "link_loja": link_destino, "cupom": cupom, "trecho": limpar_nome_produto(texto)[:140], "chat_id": destino})
                    if limite_envio is not None and novos >= limite_envio:
                        return novos, enviados
                else:
                    desfazer_reserva_produto(assinatura_prod, reserva_prod)
        except Exception as e:
            log.debug("Erro processando portal: %s", e)
    return novos, enviados


def executar_ciclo_rapido_uma_vez():
    _definir_telemetria_v6(ultimo_ciclo_ts=time.time())
    itens = buscar_ofertas_ciclo_rapido(max_items=40)
    novos, _ = processar_e_enviar_portais(itens, None)
    _definir_telemetria_v6(ultimo_ciclo_ts=time.time())
    return novos, len(itens)


def motor_pelando_promobit():
    log.info("Ciclo continuo %s ATIVO (a cada 8s, paralelo 8 workers, timeout 5s).", BOT_VERSION)
    while True:
        try:
            novos, total = executar_ciclo_rapido_uma_vez()
            if novos:
                log.info("Ciclo continuo v6: %d alerta(s) novo(s) de %d item(ns).", novos, total)
            else:
                log.info("Ciclo continuo v6: ciclo sem alertas novos (extraidos=%d).", total)
        except Exception as e:
            log.error("Erro no ciclo continuo v6 (isolado): %s", e)
        time.sleep(8)


AVISO_VARREDURA_INICIANDO = (
    "🔎 Buscando todas as ofertas das últimas 2 horas ainda não enviadas. Aguarde..."
)
AVISO_PESQUISA_BUGS_INICIANDO = (
    "⚡ Buscando todos os bugs ativos das últimas 2 horas. Aguarde..."
)


def _timestamp_item_varredura(item, padrao=None):
    base = time.time() if padrao is None else float(padrao)
    if not isinstance(item, dict):
        return base
    for chave in (
        "ts", "timestamp", "created_at", "createdAt", "published_at",
        "offerDate", "date", "data_publicacao",
    ):
        valor = item.get(chave)
        if valor is None or valor == "":
            continue
        if isinstance(valor, (int, float)):
            numero = float(valor)
            if numero > 1e12:
                numero /= 1000.0
            if numero > 0:
                return numero
        texto = str(valor).strip()
        if not texto:
            continue
        try:
            numero = float(texto)
            if numero > 1e12:
                numero /= 1000.0
            if numero > 0:
                return numero
        except (TypeError, ValueError):
            pass
        try:
            dt = datetime.fromisoformat(texto.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt.timestamp()
        except (TypeError, ValueError):
            continue
    return base


def _montar_resumo_varredura(total_enviadas=None, resultado=None):
    if resultado is None:
        resultado = total_enviadas
    if not isinstance(resultado, dict):
        total = int(resultado or 0)
        return (
            "✅ <b>Varredura concluída!</b>\n"
            "• Fontes verificadas: Canais Telegram + Pelando + Promobit\n"
            f"• Promoções relevantes postadas agora: <b>{total}</b>"
        )

    manual = bool(resultado.get("manual", True))
    analisados = int(resultado.get("total_analisados") or 0)
    barradas = int(resultado.get("barradas_filtros") or resultado.get("bloqueadas") or 0)
    ja_enviadas = int(resultado.get("ja_enviadas") or 0)
    enviadas = int(resultado.get("total_enviadas") or 0)
    ofertas_postadas = int(resultado.get("ofertas_postadas") or 0)
    sem_link = int(resultado.get("sem_link") or 0)
    falhas_envio = int(resultado.get("falhas_envio") or 0)
    fora_janela = int(resultado.get("fora_janela") or 0)
    nao_processadas = int(resultado.get("nao_processadas") or 0)
    fontes = resultado.get("fontes") or list((resultado.get("por_fonte") or {}).keys())
    fontes_txt = " + ".join(str(x) for x in fontes) or "Canais Telegram + Pelando + Promobit"
    titulo = "✅ <b>Varredura manual concluída!</b>" if manual else "✅ <b>Varredura concluída!</b>"
    rotulo_ja = "Já enviadas nas últimas 2h" if manual else "Já enviadas anteriormente"

    linhas = [
        titulo,
        f"• Fontes verificadas: {html.escape(fontes_txt)}",
        f"• Ofertas analisadas: <b>{analisados}</b>",
        f"• Barradas pelos filtros: <b>{barradas}</b>",
        f"• {rotulo_ja}: <b>{ja_enviadas}</b>",
        f"• Postadas agora: <b>{enviadas}</b> ({ofertas_postadas} oferta(s))",
    ]
    if sem_link:
        linhas.append(f"• Aprovadas sem link direto de loja: <b>{sem_link}</b>")
    if falhas_envio:
        linhas.append(f"• Falhas de envio no Telegram: <b>{falhas_envio}</b>")
    if nao_processadas:
        linhas.append(f"• Aprovadas não processadas pelo limite de envios: <b>{nao_processadas}</b>")
    if fora_janela:
        linhas.append(f"• Fora da janela de 2h: <b>{fora_janela}</b>")

    por_fonte = resultado.get("por_fonte") or {}
    if isinstance(por_fonte, dict) and por_fonte:
        linhas.append("<b>Detalhe por fonte:</b>")
        for nome, dados in por_fonte.items():
            if not isinstance(dados, dict):
                continue
            coleta = int(dados.get("coletadas") or 0)
            aprovadas = int(dados.get("aprovadas") or 0)
            env = int(dados.get("enviadas") or 0)
            linha = f"• {html.escape(str(nome))}: {coleta} coletadas, {aprovadas} aprovadas, {env} postadas"
            if dados.get("erro"):
                linha += " (falha na coleta)"
            linhas.append(linha)
    duracao = resultado.get("duracao")
    if duracao is not None:
        linhas.append(f"• Tempo: {float(duracao):.1f}s")
    return "\n".join(linhas)[:4096]


def _adquirir_varredura_cooldown(chat_id):
    chave = _normalizar_chat_id(chat_id) or str(chat_id or "")
    agora = time.monotonic()
    with _VARREDURA_COOLDOWN_LOCK:
        estado = _VARREDURA_COOLDOWN.get(chave)
        if estado:
            if estado.get("em_andamento"):
                if agora - float(estado.get("ts") or 0) < _MANUAL_SCAN_TTL_SEGUNDOS:
                    return False
                log.warning("Cooldown de varredura expirado (>%.0fs); liberando automaticamente.", _MANUAL_SCAN_TTL_SEGUNDOS)
            elif agora - float(estado.get("ts") or 0) < VARREDURA_COOLDOWN_SEGUNDOS:
                return False
        _VARREDURA_COOLDOWN[chave] = {"em_andamento": True, "ts": agora}
        if len(_VARREDURA_COOLDOWN) > 500:
            for k, v in list(_VARREDURA_COOLDOWN.items()):
                if not v.get("em_andamento") and agora - float(v.get("ts") or 0) > 300:
                    _VARREDURA_COOLDOWN.pop(k, None)
    return True


def _liberar_varredura_cooldown(chat_id):
    chave = _normalizar_chat_id(chat_id) or str(chat_id or "")
    with _VARREDURA_COOLDOWN_LOCK:
        estado = _VARREDURA_COOLDOWN.get(chave)
        if estado is not None:
            estado["em_andamento"] = False
            estado["ts"] = time.monotonic()


async def _coletar_ofertas_completas_async(fontes, timeouts):
    loop = asyncio.get_running_loop()
    executor = concurrent.futures.ThreadPoolExecutor(
        max_workers=max(1, len(fontes)), thread_name_prefix="varredura-unificada"
    )

    async def _executar_fonte(nome, fn):
        espera = float(timeouts.get(nome, 20))
        try:
            retorno = await asyncio.wait_for(
                loop.run_in_executor(executor, fn),
                timeout=espera,
            )
            return {"nome": nome, "itens": retorno or [], "erro": None}
        except asyncio.TimeoutError:
            return {"nome": nome, "itens": [], "erro": f"timeout {espera:g}s"}
        except Exception as e:
            return {"nome": nome, "itens": [], "erro": str(e)}

    try:
        resultados = await asyncio.gather(
            *[_executar_fonte(nome, fn) for nome, fn in fontes],
            return_exceptions=True,
        )
    finally:
        executor.shutdown(wait=False, cancel_futures=True)
    saida = []
    for pos, res in enumerate(resultados):
        if isinstance(res, BaseException):
            nome = fontes[pos][0] if pos < len(fontes) else "fonte"
            saida.append({"nome": nome, "itens": [], "erro": str(res)})
        else:
            saida.append(res)
    return saida


def coletar_ofertas_completas(janela_minutos=120, modo_apenas_bugs=False):
    janela_min = float(janela_minutos or 120)
    manual = janela_min >= (VARREDURA_MANUAL_JANELA_SEGUNDOS / 60.0) * 0.75
    janela_seg = max(60.0, janela_min * 60.0)
    limite_canal = VARREDURA_MANUAL_LIMITE_CANAL if manual else VARREDURA_AUTO_LIMITE_CANAL
    max_por_fonte = VARREDURA_MANUAL_MAX_POR_FONTE if manual else 40
    if manual:
        fontes = [
            ("Canais Telegram", lambda: buscar_canais_varredura(limite_por_canal=15, janela_segundos=janela_seg)),
            ("Mercado Livre", lambda: _coletar_ml_varredura_manual(max_items=max_por_fonte)),
            ("KaBuM!", lambda: _coletar_kabum_varredura_manual(max_items=max_por_fonte)),
            ("Gatry", lambda: buscar_gatry(max_items=max_por_fonte)),
            ("Pelando", lambda: buscar_pelando(max_items=max_por_fonte)),
            ("Promobit", lambda: buscar_promobit(max_items=max_por_fonte)),
            ("Hardmob", lambda: buscar_hardmob(max_items=max_por_fonte)),
        ]
        timeouts = {nome: 12.0 for nome, _fn in fontes}
    else:
        fontes = [
            ("Canais Telegram", lambda: buscar_canais_varredura(limite_por_canal=limite_canal, janela_segundos=janela_seg)),
            ("Pelando", lambda: buscar_pelando(max_items=max_por_fonte)),
            ("Promobit", lambda: buscar_promobit(max_items=max_por_fonte)),
            ("Gatry", lambda: buscar_gatry(max_items=max_por_fonte)),
            ("Hardmob", lambda: buscar_hardmob(max_items=max_por_fonte)),
        ]
        timeouts = {"Canais Telegram": 75, "Pelando": 18, "Promobit": 18, "Gatry": 18, "Hardmob": 18}
    por_fonte = {
        nome: {
            "coletadas": 0,
            "aprovadas": 0,
            "enviadas": 0,
            "ja_enviadas": 0,
            "sem_link": 0,
            "fora_janela": 0,
            "fora_bug": 0,
            "erro": None,
        }
        for nome, _fn in fontes
    }
    try:
        saida_async = asyncio.run(_coletar_ofertas_completas_async(fontes, timeouts))
    except Exception as e:
        log.warning("Varredura unificada: falha na coleta paralela: %s", e)
        saida_async = [{"nome": nome, "itens": [], "erro": str(e)} for nome, _ in fontes]
    todos = []
    agora = time.time()
    corte_janela = agora - janela_seg
    for resultado in saida_async:
        nome = str(resultado.get("nome") or "fonte")
        if nome not in por_fonte:
            continue
        if resultado.get("erro"):
            por_fonte[nome]["erro"] = str(resultado.get("erro"))
            log.warning("Varredura multifonte: fonte %s falhou: %s", nome, resultado.get("erro"))
            continue
        for item in resultado.get("itens") or []:
            if not isinstance(item, dict):
                continue
            texto = str(item.get("texto") or "").strip()
            if not texto:
                continue
            por_fonte[nome]["coletadas"] += 1
            ts_item = _timestamp_item_varredura(item, padrao=agora)
            if ts_item < corte_janela:
                por_fonte[nome]["fora_janela"] += 1
                continue
            if modo_apenas_bugs and not _oferta_eh_bug_real(texto):
                por_fonte[nome]["fora_bug"] += 1
                continue
            novo = dict(item)
            novo["_fonte_varredura"] = nome
            novo["_ts_varredura"] = ts_item
            todos.append(novo)
    dedup = []
    vistos = set()
    for item in todos:
        texto = str(item.get("texto") or "").strip()
        link = str(item.get("link") or extrair_primeiro_link(texto) or "").strip()
        chave_link = url_limpa_dedup(link) if link else ""
        chave_titulo = normalizar(limpar_nome_produto(texto))[:100]
        chaves = {k for k in (chave_link, chave_titulo) if k}
        if chaves and chaves & vistos:
            continue
        vistos.update(chaves)
        dedup.append(item)
    return dedup, por_fonte


def _coletar_ofertas_varredura_multifonte(manual=True):
    return coletar_ofertas_completas(120 if manual else VARREDURA_AUTO_JANELA_MINUTOS, modo_apenas_bugs=False)


def _oferta_eh_bug_real(texto, preco=None):
    try:
        texto = str(texto or "")
        if not texto.strip():
            return False
        if _contem_termo(texto, BUG_SINAIS_EXPLICITOS) or tem_sinal_bug_explicito(texto):
            return True
        preco_q, antigo_q = extrair_preco_atual_e_antigo(limpar_texto_para_analise(texto))
        if preco is None:
            preco = preco_q
        if preco is None:
            preco = extrair_preco(texto)
        if preco is not None:
            try:
                if float(preco) <= 0.01:
                    return True
            except (TypeError, ValueError):
                pass
        if eh_oferta_de_graca(texto):
            return True
        if _desconto_real_bug_percentual(texto, preco, preco_antigo=antigo_q) >= 65.0:
            return True
    except Exception:
        pass
    return False


def _link_fallback_oferta(link_prod, item=None):
    candidatos = []
    if isinstance(item, dict):
        for chave in ("link", "link_msg", "link_alternativo"):
            valor = item.get(chave)
            if valor:
                candidatos.append(valor)
    if link_prod:
        candidatos.append(link_prod)
    hosts_rejeitados = {
        "t.me", "telegram.me", "wa.me", "whatsapp.com", "facebook.com",
        "instagram.com", "twitter.com", "x.com", "youtube.com", "tiktok.com",
        "linkedin.com", "pinterest.com", "google.com",
    }
    vistos = set()
    for bruto in candidatos:
        u = str(bruto or "").strip().strip('.,;')
        u = re.split(r"\]\(|[)\]\s<>\"'*]", u, 1)[0].strip().rstrip('.,;:')
        if not u or u in vistos or not u.lower().startswith(("http://", "https://")):
            continue
        vistos.add(u)
        try:
            limpo = limpar_url_produto(u) or u
            limpo = normalizar_link_produto(limpo) or limpo
        except Exception:
            limpo = u
        host = _host_url(limpo)
        if not host:
            continue
        if any(host == h or host.endswith("." + h) for h in hosts_rejeitados):
            continue
        if _eh_link_social_intermediario(limpo):
            pass
        elif _eh_link_produto_direto(limpo):
            return normalizar_link_produto(limpo)
        direto = _resolver_link_direto_global(limpo, origem="fallback")
        if direto and _eh_link_produto_direto(direto):
            return normalizar_link_produto(direto)
    return ""


def _pontuacao_varredura(texto, resultados):
    try:
        prioridade = _prioridade_resultados_oferta(texto, resultados)
    except Exception:
        prioridade = 9
    preco_atual = None
    preco_antigo = None
    try:
        preco_atual, preco_antigo = extrair_preco_atual_e_antigo(limpar_texto_para_analise(texto))
        if preco_atual is None:
            preco_atual = extrair_preco(texto)
    except Exception:
        pass
    desconto = 0.0
    if preco_atual is not None and preco_antigo and preco_antigo > 0:
        desconto = max(0.0, (float(preco_antigo) - float(preco_atual)) / float(preco_antigo))
    return (prioridade, -desconto, float(preco_atual) if preco_atual is not None else 1e12)


def _executar_varredura_multifonte(chat_id=None, manual=True, escopo_chat=None, somente_bugs=False, automatico=False, progresso=None):
    inicio = time.time()
    if progresso is not None:
        progresso.setdefault("analisadas", 0)
        progresso.setdefault("enviadas", 0)
        progresso.setdefault("bloqueadas", 0)
    janela_min = 120 if manual else VARREDURA_AUTO_JANELA_MINUTOS
    itens, por_fonte = coletar_ofertas_completas(janela_min, modo_apenas_bugs=somente_bugs)
    if automatico:
        for nome_fonte, dados_fonte in (por_fonte or {}).items():
            if nome_fonte in _BUSCA_INTERNET_CONTAGEM and isinstance(dados_fonte, dict):
                _registrar_busca_internet(nome_fonte, dados_fonte.get("coletadas") or 0)
    total_analisados = 0
    total_bloqueadas = 0
    total_aprovadas = 0
    total_ja_enviadas = 0
    total_sem_link = 0
    total_falhas_envio = 0
    total_enviadas = 0
    ofertas_postadas = 0
    candidatos = []
    for ordem, item in enumerate(itens):
        texto = str(item.get("texto") or "").strip()
        if not texto:
            continue
        frente_item = item.get("_fonte_varredura") or "Portal"
        preco_item = item.get("preco")
        try:
            preco_item_f = float(preco_item) if preco_item is not None else None
        except (TypeError, ValueError):
            preco_item_f = None
        if (preco_item_f is None or preco_item_f <= 0) and frente_item == "Canais Telegram":
            link_bruto_item = item.get("link") or extrair_primeiro_link(texto)
            if link_bruto_item:
                try:
                    link_limpo_item = _limpar_link_para_envio(link_bruto_item, origem=item.get("origem") or "Canais Telegram")
                    preco_pagina_item = _extrair_preco_pagina(link_limpo_item, timeout=4) if link_limpo_item else None
                    if preco_pagina_item is not None and float(preco_pagina_item) > 0:
                        preco_item_f = float(preco_pagina_item)
                        item["preco"] = preco_item_f
                except Exception as e_preco_item:
                    log.debug("Varredura: falha recuperando preco da pagina do canal: %s", e_preco_item)
        if preco_item_f is None or preco_item_f <= 0:
            item["preco"] = None
        if somente_bugs and not _oferta_eh_bug_real(texto, preco_item_f):
            continue
        total_analisados += 1
        if progresso is not None:
            progresso["analisadas"] = total_analisados
        try:
            if preco_item_f is not None and preco_item_f > 0:
                resultados = _resultados_oferta_por_destino(texto, preco=preco_item_f)
            else:
                resultados = _resultados_oferta_por_destino(texto)
        except Exception as e:
            log.debug("Varredura: erro avaliando oferta: %s", e)
            resultados = []
        if escopo_chat:
            resultados = [
                r for r in resultados
                if str(r.get("chat_id")) == str(escopo_chat)
            ]
        if not resultados:
            total_bloqueadas += 1
            if progresso is not None:
                progresso["bloqueadas"] = total_bloqueadas
            continue
        total_aprovadas += 1
        frente = item.get("_fonte_varredura") or "Portal"
        if frente in por_fonte:
            por_fonte[frente]["aprovadas"] += 1
        candidatos.append((_pontuacao_varredura(texto, resultados), ordem, item, texto, resultados))
    candidatos.sort(key=lambda x: (x[0], x[1]))

    limite_envios = None
    janela_dedup = VARREDURA_MANUAL_JANELA_SEGUNDOS if manual else None
    candidatos_abertos = []
    for pontuacao, ordem, item, texto, resultados in candidatos:
        frente = item.get("_fonte_varredura") or "Portal"
        link_prod = item.get("link") or extrair_primeiro_link(texto)
        resultados_abertos = []
        for resultado in resultados:
            if produto_ja_enviado_recente(
                texto,
                resultado.get("preco"),
                link_prod or "",
                chat_id=resultado.get("escopo"),
                janela_segundos=janela_dedup,
                permitir_queda=not manual,
            ):
                continue
            resultados_abertos.append(resultado)
        if not resultados_abertos:
            total_ja_enviadas += 1
            if frente in por_fonte:
                por_fonte[frente]["ja_enviadas"] += 1
            continue
        candidatos_abertos.append((pontuacao, ordem, item, texto, resultados_abertos))

    total_enviadas = 0
    enviados = []
    for _pontuacao, _ordem, item, texto, resultados in candidatos_abertos:
        if limite_envios is not None and total_enviadas >= limite_envios:
            break
        frente = item.get("_fonte_varredura") or "Portal"
        try:
            link_prod = item.get("link") or extrair_primeiro_link(texto)
            chave = chave_dedup(texto, link_prod or "")
            nao_resolvido = object()
            resolvido = nao_resolvido
            preco_atual_q, preco_antigo_q = extrair_preco_atual_e_antigo(limpar_texto_para_analise(texto))
            origem = item.get("origem") or item.get("_fonte_varredura") or "Varredura"
            canal = item.get("canal") or f"Fonte: {origem}"
            enviada_agora = False
            bloqueada_historico = False
            falhou_link = False
            falhou_envio = False
            for resultado in resultados:
                if limite_envios is not None and total_enviadas >= limite_envios:
                    break
                destino = resultado.get("chat_id")
                escopo = resultado.get("escopo")
                preco = resultado.get("preco")
                tipo = resultado.get("tipo")
                _preco_trava = preco if preco is not None else preco_atual_q
                _bloq_travas, _motivo_travas = validar_travas_e_bloqueios(
                    texto, _preco_trava, preco_antigo_q, chat_id=None
                )
                if _bloq_travas:
                    log.info("TRAVA v9.4 (Varredura): bloqueado (%s) origem=%s", _motivo_travas, origem)
                    continue
                deve_enviar, preco_anterior_prod, assinatura_prod, reserva_prod = reservar_envio_produto(
                    texto,
                    preco,
                    link_prod or "",
                    chat_id=escopo,
                    janela_segundos=janela_dedup,
                    permitir_queda=not manual,
                )
                if not deve_enviar:
                    bloqueada_historico = True
                    continue
                if not assinatura_prod and ja_enviado(_namespace_produto_chat(chave, escopo)):
                    desfazer_reserva_produto(assinatura_prod, reserva_prod)
                    bloqueada_historico = True
                    continue
                if resolvido is nao_resolvido:
                    resolvido = resolver_oferta_portal(link_prod or "", origem=origem)
                link_destino, cupom_pagina = resolvido
                link_destino = _limpar_link_para_envio(link_destino, origem=origem)
                if not link_destino or not _eh_link_produto_direto(link_destino):
                    fallback_link = _link_fallback_oferta(link_prod, item)
                    if fallback_link:
                        link_destino = fallback_link
                        log.info("Varredura: resolvedor falhou, usando URL original limpa (%s): %s", origem, link_destino)
                    else:
                        log.info("Varredura: oferta sem URL direta de loja (%s): %s", origem, link_prod)
                        desfazer_reserva_produto(assinatura_prod, reserva_prod)
                        falhou_link = True
                        continue
                cupom = cupom_pagina or item.get("cupom") or ""
                alerta = formatar_alerta_telegram(
                    texto, link_destino, preco, origem, tipo=tipo,
                    cupom=cupom or None, link_cupom=item.get("link_cupom"), canal=canal,
                    preco_antigo=preco_antigo_q, preco_anterior_produto=preco_anterior_prod,
                )
                foto = item.get("foto")
                ts_item_var = item.get("_ts_varredura") or item.get("ts")
                enviado_ok_var = enviar_telegram(
                    caption=alerta,
                    origem=origem,
                    foto=foto,
                    chat_id=destino,
                    msg_date=ts_item_var,
                    canal=canal,
                    titulo=limpar_nome_produto(texto)[:200],
                    link=link_destino,
                    preco=preco,
                    tipo=tipo,
                )
                if enviado_ok_var:
                    total_enviadas += 1
                    if progresso is not None:
                        progresso["enviadas"] = total_enviadas
                    enviada_agora = True
                    if frente in por_fonte:
                        por_fonte[frente]["enviadas"] += 1
                    enviados.append({
                        "origem": origem,
                        "fonte": frente,
                        "preco": preco,
                        "tipo": tipo,
                        "link": link_prod,
                        "link_loja": link_destino,
                        "cupom": cupom,
                        "trecho": limpar_nome_produto(texto)[:140],
                        "chat_id": destino,
                    })
                    time.sleep(INTERVALO_ENVIO_VARREDURA_SEGUNDOS)
                else:
                    desfazer_reserva_produto(assinatura_prod, reserva_prod)
                    falhou_envio = True
            if enviada_agora:
                ofertas_postadas += 1
            elif bloqueada_historico:
                total_ja_enviadas += 1
                if frente in por_fonte:
                    por_fonte[frente]["ja_enviadas"] += 1
            else:
                if falhou_link:
                    total_sem_link += 1
                    if frente in por_fonte:
                        por_fonte[frente]["sem_link"] += 1
                if falhou_envio:
                    total_falhas_envio += 1
        except Exception as e:
            log.debug("Varredura: erro processando oferta: %s", e)
    fora_janela = sum(
        int(d.get("fora_janela") or 0)
        for d in por_fonte.values()
        if isinstance(d, dict)
    )
    nao_processadas = max(
        0,
        total_aprovadas - total_ja_enviadas - ofertas_postadas - total_sem_link - total_falhas_envio,
    )
    resultado = {
        "manual": bool(manual),
        "fontes": list(por_fonte.keys()),
        "total_analisados": total_analisados,
        "bloqueadas": total_bloqueadas,
        "barradas_filtros": total_bloqueadas,
        "aprovadas": total_aprovadas,
        "ja_enviadas": total_ja_enviadas,
        "sem_link": total_sem_link,
        "falhas_envio": total_falhas_envio,
        "fora_janela": fora_janela,
        "nao_processadas": nao_processadas,
        "total_enviadas": total_enviadas,
        "ofertas_postadas": ofertas_postadas,
        "enviados": enviados,
        "por_fonte": por_fonte,
        "duracao": round(time.time() - inicio, 3),
    }
    if progresso is not None:
        progresso["analisadas"] = total_analisados
        progresso["enviadas"] = total_enviadas
        progresso["bloqueadas"] = total_bloqueadas
    destino_resumo = chat_id or os.getenv("TELEGRAM_CHAT_ID", "").strip()
    if destino_resumo and not automatico:
        try:
            if somente_bugs and ofertas_postadas == 0 and total_enviadas == 0:
                _bot_enviar_mensagem(destino_resumo, "SEM BUGS NO MOMENTO")
            elif manual and not somente_bugs and ofertas_postadas == 0 and total_enviadas == 0:
                _bot_enviar_mensagem(destino_resumo, "Nenhuma promoção nova encontrada nas últimas 2h.")
            elif not manual and not automatico:
                _bot_enviar_mensagem(destino_resumo, _montar_resumo_varredura(resultado))
        except Exception as e:
            log.warning("Varredura: falha enviando resumo: %s", e)
    log.info(
        "Varredura %s concluida: fontes=%s analisados=%d barradas=%d aprovadas=%d ja_enviadas=%d sem_link=%d enviadas=%d ofertas_postadas=%d",
        "automatica" if automatico else ("manual" if manual else "multifonte"),
        ",".join(str(x) for x in por_fonte.keys()),
        total_analisados, total_bloqueadas, total_aprovadas,
        total_ja_enviadas, total_sem_link, total_enviadas, ofertas_postadas,
    )
    if automatico:
        _log_busca_internet()
    return resultado


def _auto_scan_tentar_iniciar():
    global _auto_scan_running
    with _AUTO_SCAN_LOCK:
        if _auto_scan_running:
            return False
        _auto_scan_running = True
        return True


def _auto_scan_finalizar():
    global _auto_scan_running
    with _AUTO_SCAN_LOCK:
        _auto_scan_running = False


def _manual_scan_tentar_iniciar():
    global _manual_scan_started_at
    agora = time.monotonic()
    with _MANUAL_SCAN_GLOBAL_LOCK:
        if _manual_scan_started_at is not None:
            idade = agora - float(_manual_scan_started_at)
            if idade < _MANUAL_SCAN_TTL_SEGUNDOS:
                return None
            log.warning(
                "Trava manual expirada (%.1fs >= %.0fs); liberando automaticamente.",
                idade, _MANUAL_SCAN_TTL_SEGUNDOS,
            )
        _manual_scan_started_at = agora
        return agora


def _manual_scan_finalizar(token=None):
    global _manual_scan_started_at
    with _MANUAL_SCAN_GLOBAL_LOCK:
        if token is None or _manual_scan_started_at == token:
            _manual_scan_started_at = None


def _executar_varredura_unificada_automatica():
    try:
        if not _auto_scan_tentar_iniciar():
            log.info("Ciclo automatico unificado 30s: varredura automatica ja em andamento; aguardando proximo ciclo.")
            return None
        try:
            return _executar_varredura_multifonte(chat_id=None, manual=False, automatico=True)
        finally:
            _auto_scan_finalizar()
    except Exception as e:
        log.error("Erro no ciclo automatico unificado 30s (isolado): %s", e)
        return None


def _iniciar_varredura_manual(chat_id, escopo_chat=None, callback_data="painel_varredura_agora"):
    somente_bugs = (callback_data == "pesquisar_bugs_agora")
    ok_cb, _aviso_cb = _adquirir_callback_cooldown(chat_id, callback_data)
    if not ok_cb:
        log.info("Pesquisa (%s) ignorada por callback/cooldown ativo (anti-duplicacao).", callback_data)
        return None
    manual_token = _manual_scan_tentar_iniciar()
    if manual_token is None:
        _liberar_callback_cooldown(chat_id, callback_data)
        log.info("Pesquisa (%s) ignorada: outra varredura manual em andamento.", callback_data)
        return None
    agora = time.monotonic()
    if agora - float(_MANUAL_SCAN_ULTIMO_FIM[0] or 0.0) < _MANUAL_SCAN_COOLDOWN_GLOBAL_SEGUNDOS:
        _manual_scan_finalizar(manual_token)
        _liberar_callback_cooldown(chat_id, callback_data)
        log.info("Pesquisa (%s) ignorada por cooldown global de 8s.", callback_data)
        return None
    if not _adquirir_varredura_cooldown(chat_id):
        _manual_scan_finalizar(manual_token)
        _liberar_callback_cooldown(chat_id, callback_data)
        _bot_enviar_mensagem(chat_id, "⏳ Varredura já em andamento...")
        return None
    try:
        aviso_ini = AVISO_PESQUISA_BUGS_INICIANDO if somente_bugs else AVISO_VARREDURA_INICIANDO
        _bot_enviar_mensagem(chat_id, aviso_ini)
    except Exception as e:
        log.warning("Varredura: falha enviando aviso imediato: %s", e)

    def _trabalho():
        try:
            _executar_varredura_multifonte(
                chat_id=chat_id,
                manual=True,
                escopo_chat=escopo_chat,
                somente_bugs=somente_bugs,
            )
        except Exception as e:
            log.error("Erro na pesquisa manual (%s) em thread (isolado): %s", callback_data, e)
        finally:
            _MANUAL_SCAN_ULTIMO_FIM[0] = time.monotonic()
            try:
                _liberar_varredura_cooldown(chat_id)
            except Exception:
                pass
            try:
                _liberar_callback_cooldown(chat_id, callback_data)
            except Exception:
                pass
            _manual_scan_finalizar(manual_token)

    t = threading.Thread(target=_trabalho, name="varredura-manual", daemon=True)
    t.start()
    return t


_BOTAO_SCAN_LOOP = None
_BOTAO_SCAN_LOOP_LOCK = threading.Lock()


def _obter_loop_tarefas_assincronas():
    global _BOTAO_SCAN_LOOP
    with _BOTAO_SCAN_LOOP_LOCK:
        loop = _BOTAO_SCAN_LOOP
        if loop is not None and not loop.is_closed() and loop.is_running():
            return loop
        novo_loop = asyncio.new_event_loop()
        t = threading.Thread(
            target=novo_loop.run_forever,
            name="loop-tarefas-assincronas",
            daemon=True,
        )
        t.start()
        _BOTAO_SCAN_LOOP = novo_loop
        return novo_loop


def _editar_ou_enviar_relatorio(chat_id, message_id, texto):
    if message_id:
        try:
            res = _bot_api(
                "editMessageText",
                {
                    "chat_id": str(chat_id),
                    "message_id": int(message_id),
                    "text": str(texto or "")[:4096],
                    "parse_mode": "HTML",
                    "disable_web_page_preview": True,
                },
                timeout=15,
            )
            if res is not None:
                return res
        except Exception as e:
            log.debug("Falha editando relatorio de varredura: %s", e)
    return _bot_enviar_mensagem(chat_id, str(texto or "")[:4096])


def _montar_relatorio_varredura_botao(resultado, erro=None, somente_bugs=False, progresso=None):
    titulo = "🐛 Relatório da Busca por Bugs" if somente_bugs else "🔎 Relatório da Varredura Agora"
    linhas = [f"<b>{titulo}</b>"]
    if isinstance(resultado, dict):
        analisadas = int(resultado.get("total_analisados") or 0)
        enviadas = int(resultado.get("total_enviadas") or resultado.get("ofertas_postadas") or 0)
        bloqueadas = int(resultado.get("bloqueadas") or resultado.get("barradas_filtros") or 0)
        repetidas = int(resultado.get("ja_enviadas") or 0)
        barradas = bloqueadas + repetidas
        sem_link = int(resultado.get("sem_link") or 0)
        falhas = int(resultado.get("falhas_envio") or 0)
        duracao = resultado.get("duracao")
        linhas.append(f"📊 Ofertas analisadas: <b>{analisadas}</b>")
        linhas.append(f"📤 Ofertas enviadas: <b>{enviadas}</b>")
        linhas.append(f"🚫 Barradas por travas/repetição: <b>{barradas}</b>")
        linhas.append(f"🔗 Sem link direto: <b>{sem_link}</b>")
        linhas.append(f"⚠️ Falhas de envio: <b>{falhas}</b>")
        if duracao is not None:
            linhas.append(f"⏱️ Tempo: <b>{float(duracao):.1f}s</b>")
    elif isinstance(progresso, dict):
        analisadas = int(progresso.get("analisadas") or 0)
        enviadas = int(progresso.get("enviadas") or 0)
        bloqueadas = int(progresso.get("bloqueadas") or 0)
        linhas.append(f"📊 Ofertas analisadas: <b>{analisadas}</b>")
        linhas.append(f"📤 Ofertas enviadas: <b>{enviadas}</b>")
        linhas.append(f"🚫 Barradas por travas/repetição: <b>{bloqueadas}</b>")
    else:
        linhas.append("📊 Ofertas analisadas: <b>0</b>")
        linhas.append("📤 Ofertas enviadas: <b>0</b>")
        linhas.append("🚫 Barradas por travas/repetição: <b>0</b>")
    if erro:
        linhas.append("")
        linhas.append(f"❌ Erro técnico: <code>{html.escape(str(erro)[:500])}</code>")
    else:
        linhas.append("")
        linhas.append("✅ Busca finalizada.")
    return "\n".join(linhas)


async def _executar_varredura_botao_protegida(
    chat_id,
    escopo_chat,
    callback_data,
    somente_bugs,
    start_message_id,
    manual_token=None,
):
    resultado = None
    erro = None
    progresso = {"analisadas": 0, "enviadas": 0, "bloqueadas": 0}
    loop = asyncio.get_running_loop()
    futuro = loop.run_in_executor(
        None,
        lambda: _executar_varredura_multifonte(
            chat_id=chat_id,
            manual=True,
            escopo_chat=escopo_chat,
            somente_bugs=somente_bugs,
            automatico=True,
            progresso=progresso,
        ),
    )

    def _finalizar_varredura(_fut):
        _MANUAL_SCAN_ULTIMO_FIM[0] = time.monotonic()
        try:
            _liberar_varredura_cooldown(chat_id)
        except Exception:
            pass
        try:
            _liberar_callback_cooldown(chat_id, callback_data)
        except Exception:
            pass
        _manual_scan_finalizar(manual_token)

    futuro.add_done_callback(_finalizar_varredura)
    try:
        resultado = await asyncio.wait_for(asyncio.wrap_future(futuro), timeout=45)
    except asyncio.TimeoutError:
        erro = "Tempo limite de 45s excedido; a varredura continua em segundo plano."
    except Exception as e:
        erro = f"{type(e).__name__}: {e}"
    relatorio = _montar_relatorio_varredura_botao(
        resultado, erro=erro, somente_bugs=somente_bugs, progresso=progresso
    )
    try:
        await asyncio.to_thread(_editar_ou_enviar_relatorio, chat_id, start_message_id, relatorio)
    except Exception as e_rep:
        log.error("Falha enviando relatorio da varredura: %s", e_rep)


def _agendar_varredura_botao_assincrona(
    chat_id,
    escopo_chat,
    callback_data,
    somente_bugs,
    start_message_id,
    manual_token=None,
):
    async def _runner():
        tarefa = asyncio.create_task(
            _executar_varredura_botao_protegida(
                chat_id,
                escopo_chat,
                callback_data,
                somente_bugs,
                start_message_id,
                manual_token=manual_token,
            ),
            name=f"varredura-botao-{callback_data}",
        )
        try:
            await tarefa
        except Exception as e:
            log.error("Tarefa assincrona do botao de varredura falhou: %s", e)

    loop = _obter_loop_tarefas_assincronas()
    return asyncio.run_coroutine_threadsafe(_runner(), loop)


def _iniciar_pesquisa_bugs_em_thread(chat_id, escopo_chat=None, callback_data="pesquisar_bugs_agora"):
    somente_bugs = (callback_data == "pesquisar_bugs_agora")
    ok_cb, aviso_cb = _adquirir_callback_cooldown(chat_id, callback_data)
    if not ok_cb:
        _bot_enviar_mensagem(chat_id, aviso_cb)
        return None
    manual_token = _manual_scan_tentar_iniciar()
    if manual_token is None:
        _liberar_callback_cooldown(chat_id, callback_data)
        _bot_enviar_mensagem(chat_id, "⏳ Varredura já em andamento...")
        return None
    agora = time.monotonic()
    if agora - float(_MANUAL_SCAN_ULTIMO_FIM[0] or 0.0) < _MANUAL_SCAN_COOLDOWN_GLOBAL_SEGUNDOS:
        _manual_scan_finalizar(manual_token)
        _liberar_callback_cooldown(chat_id, callback_data)
        _bot_enviar_mensagem(chat_id, "⏳ Aguarde alguns segundos para iniciar nova varredura.")
        return None
    if not _adquirir_varredura_cooldown(chat_id):
        _manual_scan_finalizar(manual_token)
        _liberar_callback_cooldown(chat_id, callback_data)
        _bot_enviar_mensagem(chat_id, "⏳ Varredura já em andamento...")
        return None
    inicio_res = None
    try:
        inicio_res = _bot_enviar_mensagem(
            chat_id,
            "🔎 Iniciando varredura / busca por bugs em tempo real...",
        )
    except Exception as e:
        log.warning("Falha enviando aviso de inicio da varredura: %s", e)
    start_message_id = (inicio_res or {}).get("message_id") if isinstance(inicio_res, dict) else None
    try:
        return _agendar_varredura_botao_assincrona(
            chat_id,
            escopo_chat,
            callback_data,
            somente_bugs,
            start_message_id,
            manual_token=manual_token,
        )
    except Exception as e:
        log.error("Falha agendando varredura assincrona do botao: %s", e)
        _manual_scan_finalizar(manual_token)
        try:
            _liberar_varredura_cooldown(chat_id)
        except Exception:
            pass
        try:
            _liberar_callback_cooldown(chat_id, callback_data)
        except Exception:
            pass
        relatorio_erro = _montar_relatorio_varredura_botao(
            None,
            erro=f"{type(e).__name__}: {e}",
            somente_bugs=somente_bugs,
        )
        _editar_ou_enviar_relatorio(chat_id, start_message_id, relatorio_erro)
        return None


def _iniciar_varredura_multifonte(chat_id, manual=True, callback_data="painel_varredura_agora"):
    if manual:
        return _iniciar_varredura_manual(chat_id, escopo_chat=None, callback_data=callback_data)

    def _trabalho():
        try:
            return _executar_varredura_multifonte(chat_id=chat_id, manual=False)
        except Exception as e:
            log.error("Erro na varredura multifonte em thread: %s", e)
            return None

    t = threading.Thread(target=_trabalho, name="varredura-multifonte", daemon=True)
    t.start()
    return t


# --------------------- HEADERS DE PORTAIS (v9.6) ---------------------
# Definidos aqui para uso de TODOS os coletores (Pelando, Promobit, Shopee,
# Amazon, Magalu, Gatry, Hardmob). Antes ficavam indefinidos (NameError) e
# derrubavam o ciclo rapido inteiro a cada 8 segundos.
PORTAL_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept": (
        "text/html,application/xhtml+xml,application/xml;q=0.9,"
        "image/avif,image/webp,*/*;q=0.8"
    ),
    "Accept-Language": "pt-BR,pt;q=0.9,en-US;q=0.8,en;q=0.7",
    "Accept-Encoding": "gzip, deflate",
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


def _headers_portal_chrome(referer="https://www.google.com/", accept=None):
    """Cabecalhos estilo Chrome com Referer/Accept opcionais (sem rede)."""
    headers = dict(PORTAL_HEADERS)
    if referer:
        headers["Referer"] = referer
    if accept:
        headers["Accept"] = accept
    return headers


# --------------------- (LEGADO) MERCADO LIVRE (HTML) ---------------------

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
    if not itens:
        for raiz in _scripts_json_embutidos(html or ""):
            for d in _percorrer_dicts_json(raiz):
                try:
                    titulo = str(d.get("title") or d.get("name") or "").strip()
                    preco = None
                    for chave in ("price", "salePrice", "currentPrice", "offers"):
                        preco = _preco_json_embutido(d.get(chave))
                        if preco is not None:
                            break
                    link = str(d.get("permalink") or d.get("url") or d.get("link") or "").strip()
                    ml_id = str(d.get("id") or d.get("item_id") or "").strip()
                    if not link and ml_id.upper().startswith("MLB"):
                        link = f"https://produto.mercadolivre.com.br/{ml_id}"
                    if not titulo or preco is None or not link:
                        continue
                    if "mercadolivre" not in link and "mercadolibre" not in link and not ml_id.upper().startswith("MLB"):
                        continue
                    m = re.search(r"(MLB-?\d+)", link.upper()) or re.search(r"(MLB\d+)", ml_id.upper())
                    item_id = m.group(1).replace("-", "") if m else hashlib.sha1((link + "|" + titulo).encode("utf-8", errors="ignore")).hexdigest()[:16]
                    if item_id in vistos:
                        continue
                    vistos.add(item_id)
                    original = None
                    for chave in ("original_price", "originalPrice", "listPrice"):
                        original = _preco_json_embutido(d.get(chave))
                        if original is not None:
                            break
                    img = d.get("thumbnail") or d.get("image") or ""
                    if isinstance(img, dict):
                        img = img.get("url") or img.get("src") or ""
                    itens.append({
                        "id": item_id,
                        "title": titulo,
                        "price": preco,
                        "original_price": original if original and original > preco else None,
                        "permalink": link,
                        "official_store_id": None,
                        "tags": [],
                        "seller": {"seller_reputation": {}},
                        "source_page": origem_url,
                        "image": str(img or "").strip() or None,
                    })
                    if len(itens) >= 40:
                        break
                except Exception:
                    continue
            if itens:
                break
    return itens


def item_elegivel_ml(item, origem_tipo="notebook", chat_id=None):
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
        ok, preco_avaliado, motivo, tipo = avaliar_oferta(titulo, preco=preco, preco_antigo=original, chat_id=chat_id)
        if not ok:
            return False, preco, None
        return True, preco_avaliado, tipo
    except Exception as e:
        log.debug("Erro avaliando item ML: %s", e)
        return False, None, None


def _buscar_ml_api_queries():
    consultas = [
        ("https://api.mercadolibre.com/sites/MLB/search?q=notebook+lenovo+loq&condition=new&sort=price_asc&limit=50", "loq"),
        ("https://api.mercadolibre.com/sites/MLB/search?category=MLB1652&condition=new&sort=price_asc&limit=50", "notebook"),
        ("https://api.mercadolibre.com/sites/MLB/search?category=MLB1055&condition=new&sort=price_asc&limit=50", "celulares"),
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
    if not uniq:
        return _buscar_ml_direto(max_items=max_por_fonte)
    return list(uniq.values())


def processar_e_enviar_ml(itens, limite_envio=None, origem_label="Busca manual /buscar-agora"):
    novos = 0
    enviados = []
    avaliados = []
    for ordem, item in enumerate(itens):
        try:
            titulo = str(item.get("title") or "").strip()
            if not titulo or item.get("price") is None:
                continue
            preco = float(item.get("price"))
            original = item.get("original_price")
            try:
                original = float(original) if original is not None else None
            except Exception:
                original = None
            resultados = _resultados_oferta_por_destino(titulo, preco=preco, preco_antigo=original)
            if not resultados:
                continue
            prioridade = _prioridade_resultados_oferta(titulo, resultados)
            avaliados.append((prioridade, ordem, item, titulo, resultados, original))
        except Exception as e:
            log.debug("Erro avaliando item ML: %s", e)
    avaliados.sort(key=lambda x: (x[0], x[1]))
    for _, _, item, titulo, resultados, original in avaliados:
        try:
            item_id = str(item.get("id") or "")
            permalink = str(item.get("permalink") or "")
            if not permalink and item_id:
                permalink = f"https://produto.mercadolivre.com.br/{item_id}"
            link_envio = _limpar_link_para_envio(permalink, origem="Mercado Livre")
            if not link_envio or not _eh_link_produto_direto(link_envio):
                log.info("Oferta ML descartada sem URL direta de produto: %s", permalink)
                continue
            chave = chave_dedup(titulo, link_envio)
            canal = "Mercado Livre"
            for resultado in resultados:
                destino = resultado.get("chat_id")
                escopo = resultado.get("escopo")
                preco = resultado.get("preco")
                tipo = resultado.get("tipo")
                deve_enviar, preco_anterior_prod, assinatura_prod, reserva_prod = reservar_envio_produto(
                    titulo, preco, link_envio, chat_id=escopo
                )
                if not deve_enviar:
                    continue
                if not assinatura_prod and ja_enviado(_namespace_produto_chat(chave, escopo)):
                    continue
                preco_antigo_ml = None
                if tipo == "queda":
                    try:
                        if original is not None and original > float(preco):
                            preco_antigo_ml = original
                    except Exception:
                        preco_antigo_ml = None
                alerta = formatar_alerta_telegram(titulo, link_envio, preco, f"{origem_label}", tipo=tipo, canal=canal, preco_antigo=preco_antigo_ml, preco_anterior_produto=preco_anterior_prod)
                foto = item.get("image")
                if enviar_telegram(
                    caption=alerta,
                    origem=f"Mercado Livre {tipo}",
                    foto=foto,
                    chat_id=destino,
                    msg_date=None,
                    canal="Mercado Livre",
                    titulo=titulo,
                    link=link_envio,
                    preco=preco,
                    tipo=tipo,
                ):
                    novos += 1
                    enviados.append({"titulo": titulo, "preco": preco, "tipo": tipo, "link": link_envio, "chat_id": destino})
                    if limite_envio is not None and novos >= limite_envio:
                        return novos, enviados
                else:
                    desfazer_reserva_produto(assinatura_prod, reserva_prod)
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
    canais = [c for c in (canais or []) if not _esta_canal_banido(c)]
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
                        for u in _extrair_urls_externas_texto(href):
                            if u not in links_ext:
                                links_ext.append(u)
                    for u in _extrair_urls_externas_texto(texto):
                        if u not in links_ext:
                            links_ext.append(u)
                    link_produto = links_ext[0] if links_ext else ""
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
    avaliados = []
    for ordem, item in enumerate(itens):
        try:
            texto = item.get("texto") or ""
            resultados = _resultados_oferta_por_destino(texto)
            if not resultados:
                continue
            prioridade = _prioridade_resultados_oferta(texto, resultados)
            avaliados.append((prioridade, ordem, item, texto, resultados))
        except Exception as e:
            log.debug("Erro avaliando TG web: %s", e)
    avaliados.sort(key=lambda x: (x[0], x[1]))
    for _, _, item, texto, resultados in avaliados:
        try:
            canal = item.get("canal", "telegram")
            link = item.get("link") or ""
            chave = chave_dedup(texto, link)
            origem = f"Telegram web @{canal}"
            preco_atual_q, preco_antigo_q = extrair_preco_atual_e_antigo(limpar_texto_para_analise(texto))
            link_envio = _limpar_link_para_envio(link, origem=origem)
            if not link_envio:
                log.info("Oferta TG web descartada sem link valido de loja (%s): %s", origem, link)
                continue
            for resultado in resultados:
                destino = resultado.get("chat_id")
                escopo = resultado.get("escopo")
                preco = resultado.get("preco")
                tipo = resultado.get("tipo")
                deve_enviar, preco_anterior_prod, assinatura_prod, reserva_prod = reservar_envio_produto(
                    texto, preco, link, chat_id=escopo
                )
                if not deve_enviar:
                    continue
                if not assinatura_prod and ja_enviado(_namespace_produto_chat(chave, escopo)):
                    continue
                alerta = formatar_alerta_telegram(
                    texto, link_envio, preco, origem, tipo=tipo,
                    cupom=item.get("cupom"), link_cupom=item.get("link_cupom"), canal=f"@{canal}",
                    preco_antigo=preco_antigo_q, preco_anterior_produto=preco_anterior_prod
                )
                if enviar_telegram(
                    caption=alerta,
                    origem=origem,
                    foto=item.get("foto"),
                    chat_id=destino,
                    msg_date=item.get("ts"),
                    canal=f"@{canal}",
                    titulo=limpar_nome_produto(texto)[:200],
                    link=link_envio,
                    preco=preco,
                    tipo=tipo,
                ):
                    novos += 1
                    enviados.append({"canal": canal, "preco": preco, "tipo": tipo, "link": link_envio, "trecho": limpar_nome_produto(texto)[:140], "chat_id": destino})
                    if limite_envio is not None and novos >= limite_envio:
                        return novos, enviados
                else:
                    desfazer_reserva_produto(assinatura_prod, reserva_prod)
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
        telethon_ativo = bool(os.getenv("API_ID", "").strip() and os.getenv("API_HASH", "").strip() and os.getenv("TELETHON_SESSION", "").strip())
        itens_tg = []
        novos_tg = 0
        enviados_tg = []
        if not telethon_ativo:
            itens_tg = buscar_telegram_web_publico()
            novos_tg, enviados_tg = processar_e_enviar_tg_web(itens_tg, limite_envio=3)
        else:
            log.info("/buscar-agora: Telethon ativo, fallback web ignorado.")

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
            _registrar_busca_internet("ML", len(itens or []))
            _log_busca_internet()
            novos, _ = processar_e_enviar_ml(itens, limite_envio=None, origem_label="Mercado Livre (HTML)")
            if novos:
                log.info("ML HTML: %d alerta(s) novo(s)", novos)
            else:
                log.info("ML HTML: ciclo sem alertas novos (extraidos=%d)", len(itens))
        except Exception as e:
            log.error("Erro motor Mercado Livre HTML: %s", e)
        time.sleep(60)


# --------------------- PAINEL TELEGRAM (BOT API) + FILTROS DINAMICOS ---------------------

def _token_bot_telegram():
    return os.getenv("TELEGRAM_TOKEN", "").strip()


def _bot_api(metodo, payload=None, files=None, timeout=20):
    token = _token_bot_telegram()
    if not token:
        return None
    url = f"https://api.telegram.org/bot{token}/{metodo}"
    try:
        if files:
            data = {}
            for k, v in (payload or {}).items():
                if v is None:
                    continue
                if isinstance(v, (dict, list)):
                    data[k] = json.dumps(v, ensure_ascii=False)
                elif isinstance(v, bool):
                    data[k] = "true" if v else "false"
                else:
                    data[k] = str(v)
            r = requests.post(url, data=data, files=files, timeout=timeout)
        else:
            r = requests.post(url, json=payload or {}, timeout=timeout)
        try:
            corpo = r.json()
        except Exception:
            corpo = {}
        if r.status_code == 200 and isinstance(corpo, dict) and corpo.get("ok"):
            return corpo.get("result")
        log.warning("Bot API %s falhou: HTTP %s %s", metodo, r.status_code, str(corpo.get("description") or r.text or "")[:200])
    except Exception as e:
        erro = str(e).replace(token, "***") if token else str(e)
        log.debug("Erro Bot API %s: %s", metodo, erro)
    return None


def _bot_enviar_mensagem(chat_id, texto, reply_markup=None, reply_to_message_id=None, disable_notification=False):
    payload = {
        "chat_id": str(chat_id),
        "text": str(texto or "")[:4096],
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }
    if reply_markup is not None:
        payload["reply_markup"] = reply_markup
    if reply_to_message_id:
        payload["reply_to_message_id"] = int(reply_to_message_id)
        payload["allow_sending_without_reply"] = True
    if disable_notification:
        payload["disable_notification"] = True
    return _bot_api("sendMessage", payload, timeout=15)


def _admin_chat_id():
    return (
        os.getenv("ADMIN_CHAT_ID", "").strip()
        or os.getenv("TELEGRAM_ADMIN_CHAT_ID", "").strip()
    )


def _backup_chat_id():
    admin = _admin_chat_id()
    if admin:
        return admin
    return (
        os.getenv("TELEGRAM_BACKUP_CHAT_ID", "").strip()
        or os.getenv("TELEGRAM_CHAT_ID", "").strip()
        or chat_id_notebooks_vip()
    )


def _backup_filtros_fixado():
    global _BACKUP_MSG_ID, _BACKUP_MSG_CHAT_ID
    token = _token_bot_telegram()
    chat_id = _backup_chat_id()
    admin_chat = _admin_chat_id()
    pode_criar = bool(admin_chat)
    if not token or not chat_id:
        return False
    with _BACKUP_LOCK:
        with FILTROS_LOCK:
            texto_json = json.dumps(FILTROS_DINAMICOS, ensure_ascii=False, separators=(",", ":"))
        texto = "BACKUP_FILTROS_DINAMICOS\n" + texto_json
        if len(texto) > 4096:
            log.warning("Backup de filtros excede 4096 caracteres (%d); envio ignorado.", len(texto))
            return False
        msg_id = _BACKUP_MSG_ID if str(_BACKUP_MSG_CHAT_ID or "") == str(chat_id) else None
        if not msg_id:
            try:
                info = _bot_api("getChat", {"chat_id": str(chat_id)}, timeout=10)
                pinned = info.get("pinned_message") if isinstance(info, dict) else None
                if isinstance(pinned, dict):
                    texto_pin = str(pinned.get("text") or pinned.get("caption") or "")
                    if "BACKUP_FILTROS_DINAMICOS" in texto_pin:
                        msg_id = int(pinned.get("message_id") or 0) or None
                        if msg_id:
                            _BACKUP_MSG_ID = msg_id
                            _BACKUP_MSG_CHAT_ID = str(chat_id)
            except Exception:
                msg_id = None
        res = None
        if msg_id:
            res = _bot_api(
                "editMessageText",
                {
                    "chat_id": str(chat_id),
                    "message_id": int(msg_id),
                    "text": texto,
                    "disable_web_page_preview": True,
                },
                timeout=15,
            )
            if res:
                return True
        if not pode_criar:
            log.info(
                "Backup de filtros: sem ADMIN_CHAT_ID e sem mensagem fixada editavel em %s; nada enviado ao grupo.",
                chat_id,
            )
            return False
        anterior = msg_id
        res = _bot_api(
            "sendMessage",
            {
                "chat_id": str(chat_id),
                "text": texto,
                "disable_notification": True,
                "disable_web_page_preview": True,
            },
            timeout=15,
        )
        if not isinstance(res, dict) or not res.get("message_id"):
            return False
        _BACKUP_MSG_ID = int(res["message_id"])
        _BACKUP_MSG_CHAT_ID = str(chat_id)
        _bot_api(
            "pinChatMessage",
            {
                "chat_id": str(chat_id),
                "message_id": int(_BACKUP_MSG_ID),
                "disable_notification": True,
            },
            timeout=15,
        )
        if anterior and int(anterior) != int(_BACKUP_MSG_ID):
            _bot_api(
                "unpinChatMessage",
                {"chat_id": str(chat_id), "message_id": int(anterior)},
                timeout=15,
            )
        return True


def _extrair_json_do_backup(texto):
    if not texto:
        return None
    idx = str(texto).find("{")
    if idx < 0:
        return None
    try:
        dados, _ = json.JSONDecoder().raw_decode(str(texto)[idx:])
        return dados if isinstance(dados, dict) else None
    except Exception:
        return None


def _filtros_precisam_restaurar():
    if not FILTROS_DINAMICOS_PATH.exists():
        return True
    try:
        dados = json.loads(FILTROS_DINAMICOS_PATH.read_text(encoding="utf-8") or "{}")
        return not isinstance(dados, dict)
    except Exception:
        return True


def _unir_lista_termos(base_lista, remota_lista):
    saida = []
    vistos = set()
    for termo in list(base_lista or []) + list(remota_lista or []):
        tn = _normalizar_para_termos(termo)
        if not tn or tn in vistos:
            continue
        vistos.add(tn)
        saida.append(str(termo))
    return saida


def _unir_lista_limites(base_lista, remota_lista):
    saida = [dict(x) for x in (base_lista or []) if isinstance(x, dict)]
    vistos = {_normalizar_para_termos(x.get("termo")) for x in saida}
    for entrada in remota_lista or []:
        if not isinstance(entrada, dict):
            continue
        tn = _normalizar_para_termos(entrada.get("termo"))
        if not tn or tn in vistos:
            continue
        vistos.add(tn)
        saida.append(dict(entrada))
    return saida


def _chave_alerta_uniao(alerta):
    aid = str(alerta.get("id") or "").strip()
    if aid:
        return "id:" + aid
    return "termo:" + _normalizar_para_termos(alerta.get("termo"))


def _unir_escopo_filtros(base, remota):
    base = _normalizar_filtros_escopo(base)
    remota = _normalizar_filtros_escopo(remota)
    desativados = dict(remota.get("desativados_temporarios") or {})
    desativados.update(base.get("desativados_temporarios") or {})
    alertas = []
    vistos = set()
    for alerta in list(base.get("alertas_monitorados") or []) + list(remota.get("alertas_monitorados") or []):
        chave = _chave_alerta_uniao(alerta)
        if chave in vistos:
            continue
        vistos.add(chave)
        alertas.append(dict(alerta))
    return {
        "bloqueados_total": _unir_lista_termos(base.get("bloqueados_total"), remota.get("bloqueados_total")),
        "bloqueados_ate": _unir_lista_limites(base.get("bloqueados_ate"), remota.get("bloqueados_ate")),
        "bloqueados_acima": _unir_lista_limites(base.get("bloqueados_acima"), remota.get("bloqueados_acima")),
        "desativados_temporarios": desativados,
        "liberados_override": _unir_lista_termos(base.get("liberados_override"), remota.get("liberados_override")),
        "alertas_monitorados": alertas,
        "travas_so_bug": _unir_lista_termos(base.get("travas_so_bug"), remota.get("travas_so_bug")),
    }


def _unir_filtros_dinamicos(base, remota):
    base_n = _normalizar_filtros_dinamicos(base)
    remota_n = _normalizar_filtros_dinamicos(remota)
    saida = _unir_escopo_filtros(base_n, remota_n)
    saida["grupos_ativos"] = _unir_lista_termos(base_n.get("grupos_ativos"), remota_n.get("grupos_ativos"))
    grupos = {}
    base_grupos = base_n.get("grupos") or {}
    remotos_grupos = remota_n.get("grupos") or {}
    for cid in list(base_grupos.keys()) + list(remotos_grupos.keys()):
        if cid in grupos:
            continue
        if cid in base_grupos and cid in remotos_grupos:
            grupos[cid] = _unir_escopo_filtros(base_grupos[cid], remotos_grupos[cid])
        else:
            grupos[cid] = json.loads(json.dumps(base_grupos.get(cid) or remotos_grupos.get(cid) or _filtros_escopo_vazios()))
    saida["grupos"] = grupos
    return saida


def _sincronizar_travas_padrao_escopo(escopo):
    if not isinstance(escopo, dict):
        return False
    escopo.setdefault("bloqueados_total", [])
    escopo.setdefault("bloqueados_ate", [])
    escopo.setdefault("bloqueados_acima", [])
    escopo.setdefault("desativados_temporarios", {})
    escopo.setdefault("liberados_override", [])
    escopo.setdefault("alertas_monitorados", [])
    escopo.setdefault("travas_so_bug", [])
    # Nunca recriar trava removida pelo usuario: apenas normaliza/preserva o que ja existe.
    so_bug = _normalizar_lista_travas_so_bug(escopo.get("travas_so_bug") or [])
    if so_bug != (escopo.get("travas_so_bug") or []):
        escopo["travas_so_bug"] = so_bug
        return True
    escopo["travas_so_bug"] = so_bug
    return False


def _filtros_tem_conteudo_relevante(dados):
    if not isinstance(dados, dict):
        return False
    for chave in ("bloqueados_total", "bloqueados_ate", "bloqueados_acima", "travas_so_bug", "alertas_monitorados", "liberados_override", "travas_padrao_customizadas"):
        val = dados.get(chave)
        if isinstance(val, list) and len(val) > 0:
            return True
        if isinstance(val, dict) and len(val) > 0:
            return True
    grupos = dados.get("grupos")
    if isinstance(grupos, dict):
        for cfg in grupos.values():
            if isinstance(cfg, dict) and _filtros_tem_conteudo_relevante(cfg):
                return True
    return False


def _sincronizar_filtros_ao_iniciar():
    token = _token_bot_telegram()
    chat_id = _backup_chat_id()
    if token and chat_id:
        try:
            _restaurar_filtros_do_backup()
        except Exception as e:
            log.warning("Falha ao mesclar backup fixado de filtros: %s", e)
    alterou = False
    try:
        with FILTROS_LOCK:
            alterou = _sincronizar_travas_padrao_escopo(FILTROS_DINAMICOS)
            estado_atual = _normalizar_filtros_dinamicos(FILTROS_DINAMICOS)
        _gravar_filtros_dinamicos_arquivo()
    except Exception as e:
        log.warning("Falha ao sincronizar travas padrao: %s", e)
        estado_atual = {}
    if token and chat_id and _filtros_tem_conteudo_relevante(estado_atual):
        try:
            _backup_filtros_fixado()
        except Exception as e:
            log.warning("Falha ao atualizar backup fixado: %s", e)
    else:
        log.info("Backup fixado nao sobrescrito no boot (estado vazio/sem conteudo relevante).")
    log.info("Travas padrao sincronizadas (%d itens; alterou=%s).", len(_TRAVAS_SISTEMA_PADRAO), alterou)
    return alterou


def _restaurar_filtros_do_backup():
    global _BACKUP_MSG_ID, _BACKUP_MSG_CHAT_ID
    token = _token_bot_telegram()
    chat_id = _backup_chat_id()
    if not token or not chat_id:
        return False
    res = _bot_api("getChat", {"chat_id": str(chat_id)}, timeout=15)
    if not isinstance(res, dict):
        return False
    pinned = res.get("pinned_message")
    if not isinstance(pinned, dict):
        return False
    dados = _extrair_json_do_backup(pinned.get("text") or pinned.get("caption") or "")
    chaves_validas = {
        "bloqueados_total", "bloqueados_ate", "bloqueados_acima",
        "desativados_temporarios", "liberados_override", "alertas_monitorados",
        "travas_so_bug",
        "grupos_ativos", "grupos", "grupos_config", "configuracoes_grupos", "filtros_grupos",
    }
    if not isinstance(dados, dict) or not (set(dados.keys()) & chaves_validas):
        return False
    remoto = _normalizar_filtros_dinamicos(dados)
    if not _filtros_tem_conteudo_relevante(remoto):
        log.warning("BACKUP_FILTROS_DINAMICOS vazio/sem regras ignorado para evitar zerar travas.")
        return False
    with FILTROS_LOCK:
        atual = _normalizar_filtros_dinamicos(FILTROS_DINAMICOS)
        unido = _unir_filtros_dinamicos(atual, remoto)
        FILTROS_DINAMICOS.clear()
        FILTROS_DINAMICOS.update(unido)
    try:
        _gravar_filtros_dinamicos_arquivo()
    except Exception as e:
        log.warning("Falha ao gravar filtros restaurados: %s", e)
    _BACKUP_MSG_ID = int(pinned.get("message_id") or 0) or None
    _BACKUP_MSG_CHAT_ID = str(chat_id)
    log.info("Filtros dinamicos mesclados (uniao) com o backup fixado no Telegram.")
    return True


def _registrar_historico_telegram(item):
    if not isinstance(item, dict) or not item.get("texto"):
        return False
    texto = str(item.get("texto") or "")
    canal = str(item.get("canal") or item.get("origem") or "")
    msg_id = item.get("msg_id")
    if msg_id is not None and str(msg_id).strip():
        chave = f"msg|{canal}|{msg_id}"
    else:
        chave = "txt|" + hashlib.sha1((canal + "|" + texto[:1200]).encode("utf-8", errors="ignore")).hexdigest()
    with HISTORICO_TG_LOCK:
        for reg in HISTORICO_MENSAGENS_TG:
            if reg.get("_chave_dedup_tg") == chave:
                return False
        novo = dict(item, ts=float(item.get("ts") or time.time()), _chave_dedup_tg=chave)
        HISTORICO_MENSAGENS_TG.append(novo)
    return True


def _parse_valor_monitorado(valor):
    if valor is None:
        return None
    s = str(valor).strip()
    s = re.sub(r"(?i)r\$", "", s)
    s = s.replace(" ", "").strip(".,;:")
    m = re.search(r"-?\d[\d.,]*", s)
    if not m:
        return None
    s = m.group(0)
    if "," in s:
        s = s.replace(".", "").replace(",", ".")
    elif s.count(".") > 1:
        s = s.replace(".", "")
    elif s.count(".") == 1:
        inteiro, dec = s.split(".")
        if len(dec) == 3 and 1 <= len(inteiro) <= 3:
            s = inteiro + dec
    try:
        v = float(s)
    except (TypeError, ValueError):
        return None
    if v < 0:
        return None
    return round(v, 2)


def _tokens_termo_monitoramento(termo):
    ignorar = {
        "a", "o", "as", "os", "um", "uma", "de", "da", "do", "das", "dos",
        "e", "ou", "com", "sem", "para", "por", "em", "no", "na", "nos", "nas",
    }
    tokens = [t for t in _normalizar_para_termos(termo).split() if len(t) >= 2 and t not in ignorar]
    return tokens or [t for t in _normalizar_para_termos(termo).split() if t]


def _texto_corresponde_termo(texto, termo):
    t = _normalizar_para_termos(texto)
    tokens = _tokens_termo_monitoramento(termo)
    if not t or not tokens:
        return False
    for tok in tokens:
        variantes = {tok}
        if tok.endswith("s") and len(tok) >= 3:
            variantes.add(tok[:-1])
        if tok.endswith("es") and len(tok) > 4:
            variantes.add(tok[:-2])
        alternativas = "|".join(re.escape(v) for v in sorted(variantes, key=len, reverse=True))
        if not re.search(r"(?<![a-z0-9])(?:" + alternativas + r")(?:s|es)?(?![a-z0-9])", t):
            return False
    return True


def _criar_resultado_monitoramento(titulo, preco, link, foto=None, origem="", texto=""):
    if preco is None and texto:
        preco = extrair_preco(texto)
    if preco is None and eh_oferta_de_graca(texto or titulo or ""):
        preco = 0.0
    if preco is None:
        return None
    try:
        preco_num = round(float(preco), 2)
    except (TypeError, ValueError):
        return None
    if preco_num < 0:
        return None
    link = str(link or "").strip()
    if not link:
        return None
    if _eh_link_produto_direto(link):
        link = normalizar_link_produto(link)
    elif not (_eh_link_redirecionamento_portal(link) or _eh_url_portal(link)):
        return None
    nome = limpar_nome_produto(titulo or texto or "") or str(titulo or texto or "").strip()
    if not nome:
        return None
    return {
        "titulo": nome,
        "texto": str(texto or titulo or ""),
        "preco": preco_num,
        "link": link,
        "foto": foto if isinstance(foto, str) and foto.startswith(("http://", "https://")) else None,
        "origem": origem or "Oferta",
    }


def buscar_telegram_historico(termo, limite=12):
    out = []
    with HISTORICO_TG_LOCK:
        registros = list(HISTORICO_MENSAGENS_TG)
    for reg in reversed(registros):
        texto = str(reg.get("texto") or "")
        if not texto or not _texto_corresponde_termo(texto, termo):
            continue
        preco = extrair_preco(limpar_texto_para_analise(texto) or texto)
        if preco is None and eh_oferta_de_graca(texto):
            preco = 0.0
        if preco is None:
            continue
        link = reg.get("link") or extrair_primeiro_link(texto)
        if not link:
            continue
        res = _criar_resultado_monitoramento(
            limpar_nome_produto(texto), preco, link, None,
            origem=str(reg.get("origem") or "Telegram"), texto=texto,
        )
        if res:
            out.append(res)
        if len(out) >= limite:
            break
    return out


def _buscar_portal_termo(termo, origem, urls, base_url, limite=12):
    out = []
    session = requests.Session()
    session.headers.update(PORTAL_HEADERS)
    try:
        for url in urls:
            try:
                r = session.get(url, headers=PORTAL_HEADERS, timeout=4)
                if r.status_code != 200:
                    continue
                soup = BeautifulSoup(r.text, "html.parser")
                for item in _coletar_links_portal(soup, base_url, max_items=30):
                    texto = item.get("texto") or ""
                    if not _texto_corresponde_termo(texto, termo):
                        continue
                    preco = extrair_preco(texto)
                    if preco is None:
                        continue
                    link = extrair_primeiro_link(texto) or item.get("link") or ""
                    res = _criar_resultado_monitoramento(
                        limpar_nome_produto(texto), preco, link,
                        item.get("foto"), origem=origem, texto=texto,
                    )
                    if res:
                        out.append(res)
                    if len(out) >= limite:
                        return out
            except Exception as e:
                log.debug("Busca monitor %s falhou em %s: %s", origem, url, e)
                continue
    finally:
        try:
            session.close()
        except Exception:
            pass
    return out


def buscar_pelando_termo(termo):
    return _buscar_portal_termo(
        termo,
        "Pelando",
        [f"https://www.pelando.com.br/busca/{quote(termo)}"],
        "https://www.pelando.com.br",
    )


def buscar_promobit_termo(termo):
    q = quote(termo)
    return _buscar_portal_termo(
        termo,
        "Promobit",
        [f"https://www.promobit.com.br/busca/?q={q}", f"https://www.promobit.com.br/busca/{q}/"],
        "https://www.promobit.com.br",
    )


def buscar_mercado_livre_termo(termo):
    out = []
    try:
        r = requests.get(
            "https://api.mercadolibre.com/sites/MLB/search",
            headers=ML_API_HEADERS,
            params={"q": termo, "condition": "new", "sort": "price_asc", "limit": 20},
            timeout=4,
        )
        if r.status_code == 200:
            dados = r.json() if r.content else {}
            for item in (dados.get("results") or [])[:20]:
                titulo = str(item.get("title") or "")
                if not titulo or not _texto_corresponde_termo(titulo, termo):
                    continue
                preco = item.get("price")
                link = str(item.get("permalink") or "")
                foto = str(item.get("thumbnail") or "").replace("http://", "https://")
                res = _criar_resultado_monitoramento(titulo, preco, link, foto, origem="Mercado Livre", texto=titulo)
                if res:
                    out.append(res)
    except Exception as e:
        log.debug("Busca ML API monitor falhou: %s", e)
    if out:
        return out[:12]
    try:
        url = f"https://lista.mercadolivre.com.br/{quote(termo)}_OrderId_PRICE_NoIndex_True"
        r = requests.get(url, headers=ML_HEADERS, timeout=4)
        if r.status_code == 200:
            for item in extrair_itens_ml_html(r.text, url):
                titulo = str(item.get("title") or "")
                if not titulo or not _texto_corresponde_termo(titulo, termo):
                    continue
                res = _criar_resultado_monitoramento(
                    titulo, item.get("price"), item.get("permalink"),
                    item.get("image"), origem="Mercado Livre", texto=titulo,
                )
                if res:
                    out.append(res)
                if len(out) >= 12:
                    break
    except Exception as e:
        log.debug("Busca ML HTML monitor falhou: %s", e)
    return out[:12]


def buscar_amazon_termo(termo):
    out = []
    try:
        headers = dict(PORTAL_HEADERS)
        headers["Accept-Language"] = "pt-BR,pt;q=0.9,en-US;q=0.8,en;q=0.7"
        r = requests.get(f"https://www.amazon.com.br/s?k={quote(termo)}", headers=headers, timeout=4)
        if r.status_code != 200:
            return out
        soup = BeautifulSoup(r.text, "html.parser")
        for card in soup.select("div[data-asin]"):
            asin = str(card.get("data-asin") or "").strip()
            if not asin:
                continue
            h2 = card.select_one("h2")
            img = card.select_one("img.s-image") or card.select_one("img")
            titulo = h2.get_text(" ", strip=True) if h2 else ""
            if not titulo and img:
                titulo = str(img.get("alt") or "").strip()
            if not titulo or not _texto_corresponde_termo(titulo, termo):
                continue
            preco_node = card.select_one(".a-price .a-offscreen") or card.select_one(".a-price")
            preco = extrair_preco(preco_node.get_text(" ", strip=True)) if preco_node else None
            if preco is None:
                continue
            foto = str(img.get("src") or "") if img else None
            link = f"https://www.amazon.com.br/dp/{asin.upper()}"
            res = _criar_resultado_monitoramento(titulo, preco, link, foto, origem="Amazon", texto=titulo)
            if res:
                out.append(res)
            if len(out) >= 12:
                break
    except Exception as e:
        log.debug("Busca Amazon monitor falhou: %s", e)
    return out


def _coletar_loja_por_links(html_texto, base_url, origem, termo, href_pred, limite=12):
    out = []
    soup = BeautifulSoup(html_texto or "", "html.parser")
    vistos = set()
    for a in soup.select("a[href]"):
        href = urljoin(base_url, (a.get("href") or "").strip())
        if not href.startswith(("http://", "https://")):
            continue
        if href_pred and not href_pred(href):
            continue
        chave = href.split("?")[0].split("#")[0]
        if chave in vistos:
            continue
        vistos.add(chave)
        card = a
        for _ in range(5):
            parent = getattr(card, "parent", None)
            if parent is None or getattr(parent, "name", "") in ("body", "html"):
                break
            card = parent
            txt_p = card.get_text(" ", strip=True)
            if len(txt_p) >= 40:
                break
        texto = card.get_text(" ", strip=True)
        if len(texto) > 1500:
            texto = texto[:1500]
        if not texto or not _texto_corresponde_termo(texto, termo):
            continue
        preco = extrair_preco(texto)
        if preco is None:
            continue
        img = card.select_one("img")
        foto = None
        if img:
            for attr in ("src", "data-src", "data-lazy-src", "data-original"):
                val = str(img.get(attr) or "").strip()
                if val and not val.startswith("data:") and not val.endswith(".svg"):
                    foto = urljoin(base_url, val)
                    break
        titulo = limpar_nome_produto(texto)
        res = _criar_resultado_monitoramento(titulo, preco, href, foto, origem=origem, texto=texto)
        if res:
            out.append(res)
        if len(out) >= limite:
            break
    return out


def buscar_magalu_termo(termo):
    try:
        url = f"https://www.magazineluiza.com.br/busca/{quote(termo)}/"
        r = requests.get(url, headers=PORTAL_HEADERS, timeout=4)
        if r.status_code != 200:
            return []
        return _coletar_loja_por_links(
            r.text, "https://www.magazineluiza.com.br", "Magazine Luiza", termo,
            lambda h: "/p/" in urlparse(h).path or "/produto/" in urlparse(h).path,
        )
    except Exception as e:
        log.debug("Busca Magalu monitor falhou: %s", e)
        return []


def buscar_shopee_termo(termo):
    try:
        url = f"https://shopee.com.br/search?keyword={quote(termo)}"
        headers = dict(PORTAL_HEADERS)
        headers["Referer"] = "https://shopee.com.br/"
        r = requests.get(url, headers=headers, timeout=4)
        if r.status_code != 200:
            return []
        return _coletar_loja_por_links(
            r.text, "https://shopee.com.br", "Shopee", termo,
            lambda h: "/product/" in urlparse(h).path, limite=12,
        )
    except Exception as e:
        log.debug("Busca Shopee monitor falhou: %s", e)
        return []


def _buscar_fontes_monitoramento(termo):
    fontes = [
        ("Telegram", lambda: buscar_telegram_historico(termo)),
        ("Pelando", lambda: buscar_pelando_termo(termo)),
        ("Promobit", lambda: buscar_promobit_termo(termo)),
        ("Mercado Livre", lambda: buscar_mercado_livre_termo(termo)),
        ("Amazon", lambda: buscar_amazon_termo(termo)),
        ("Magazine Luiza", lambda: buscar_magalu_termo(termo)),
        ("Shopee", lambda: buscar_shopee_termo(termo)),
    ]
    todos = []
    executor = concurrent.futures.ThreadPoolExecutor(max_workers=len(fontes), thread_name_prefix="mon-busca")
    futuros = {executor.submit(fn): nome for nome, fn in fontes}
    try:
        for fut in concurrent.futures.as_completed(futuros, timeout=5):
            nome = futuros.get(fut, "fonte")
            try:
                itens = fut.result() or []
                for item in itens:
                    if isinstance(item, dict):
                        item.setdefault("origem", nome)
                        todos.append(item)
            except Exception as e:
                log.debug("Fonte monitor %s falhou: %s", nome, e)
    except concurrent.futures.TimeoutError:
        log.debug("Busca monitor parcialmente expirada para %s", termo)
    finally:
        executor.shutdown(wait=False, cancel_futures=True)
    return todos


def _deduplicar_resultados_monitoramento(itens):
    uniq = {}
    for item in itens or []:
        if not isinstance(item, dict):
            continue
        preco = item.get("preco")
        if preco is None:
            continue
        try:
            preco = float(preco)
        except (TypeError, ValueError):
            continue
        titulo = str(item.get("titulo") or "").strip()
        link = str(item.get("link") or "").strip()
        chave = gerar_assinatura_produto(titulo) or url_limpa_dedup(link) or _normalizar_para_termos(titulo)[:100]
        if not chave:
            continue
        atual = uniq.get(chave)
        if atual is None or preco < float(atual.get("preco") or 0):
            uniq[chave] = dict(item, preco=round(preco, 2))
    return sorted(uniq.values(), key=lambda x: (float(x.get("preco") or 0), str(x.get("titulo") or "")))


def buscar_ofertas_monitoradas(termo, usar_cache=True):
    termo = re.sub(r"\s+", " ", str(termo or "")).strip()
    if not termo:
        return []
    chave_cache = _normalizar_para_termos(termo)
    if usar_cache:
        with CACHE_BUSCAS_LOCK:
            cache = CACHE_BUSCAS_MONITORAMENTO.get(chave_cache)
        if cache and time.time() - float(cache.get("ts") or 0) < 45:
            return [dict(x) for x in cache.get("itens") or []]
    brutos = _buscar_fontes_monitoramento(termo)
    filtrados = []
    for item in brutos:
        texto = f"{item.get('titulo') or ''} {item.get('texto') or ''}"
        if not _texto_corresponde_termo(texto, termo):
            continue
        filtrados.append(item)
    uniq = _deduplicar_resultados_monitoramento(filtrados)
    with CACHE_BUSCAS_LOCK:
        CACHE_BUSCAS_MONITORAMENTO[chave_cache] = {"ts": time.time(), "itens": [dict(x) for x in uniq]}
        if len(CACHE_BUSCAS_MONITORAMENTO) > 100:
            for k in sorted(CACHE_BUSCAS_MONITORAMENTO, key=lambda x: CACHE_BUSCAS_MONITORAMENTO[x].get("ts", 0))[:20]:
                CACHE_BUSCAS_MONITORAMENTO.pop(k, None)
    return uniq


def melhor_resultado_monitoramento(resultados):
    for item in sorted(resultados or [], key=lambda x: (float(x.get("preco") or 0), str(x.get("titulo") or ""))):
        link = str(item.get("link") or "").strip()
        if not link:
            continue
        link_envio = _limpar_link_para_envio(link, origem=f"Monitoramento {item.get('origem') or ''}".strip())
        if not link_envio or not _eh_link_produto_direto(link_envio):
            continue
        copia = dict(item)
        copia["link"] = link_envio
        return copia
    return None


def _caption_card_monitoramento(termo, resultado):
    nome = limpar_nome_produto(resultado.get("titulo") or "") or str(resultado.get("titulo") or "")
    preco = float(resultado.get("preco") or 0)
    origem = str(resultado.get("origem") or "Oferta")
    link = str(resultado.get("link") or "")
    return (
        f"🔎 <b>Monitoramento: {html.escape(termo)}</b>\n\n"
        f"{html.escape(nome)}\n"
        f"Menor preço encontrado: <b>{formatar_preco(preco)}</b>\n"
        f"Fonte: {html.escape(origem)}\n"
        f"{html.escape(link)}\n\n"
        "Escolha o gatilho:"
    )


def _teclado_monitoramento(token, preco):
    preco = float(preco)
    p5 = round(preco * 0.95, 2)
    p10 = round(preco * 0.90, 2)
    return {
        "inline_keyboard": [
            [{"text": f"🔔 Alertar no menor preço ({formatar_preco(preco)})", "callback_data": f"mon:menor:{token}"},
             {"text": "⚡ Apenas se aparecer BUG", "callback_data": f"mon:bug:{token}"}],
            [{"text": f"📉 -5% ({formatar_preco(p5)})", "callback_data": f"mon:menos5:{token}"},
             {"text": f"📉 -10% ({formatar_preco(p10)})", "callback_data": f"mon:menos10:{token}"}],
            [{"text": "🎯 Digitar valor exato", "callback_data": f"mon:exato:{token}"}],
            [{"text": "❌ Cancelar", "callback_data": f"mon:cancelar:{token}"}],
        ]
    }


def _enviar_card_monitoramento(chat_id, caption, foto, reply_markup):
    foto_bytes = None
    if isinstance(foto, (bytes, bytearray)):
        if _imagem_bytes_valida(bytes(foto)):
            foto_bytes = bytes(foto)
    elif foto:
        foto_bytes = _baixar_foto_fresca(foto)
    if foto_bytes:
        mime, ext = _formato_imagem_bytes(foto_bytes) or ("image/jpeg", ".jpg")
        res = _bot_api(
            "sendPhoto",
            {
                "chat_id": str(chat_id),
                "caption": caption[:1024],
                "parse_mode": "HTML",
                "reply_markup": reply_markup,
            },
            files={"photo": (f"foto{ext}", foto_bytes, mime)},
            timeout=25,
        )
        if res:
            return res
    return _bot_api(
        "sendMessage",
        {
            "chat_id": str(chat_id),
            "text": caption[:4096],
            "parse_mode": "HTML",
            "disable_web_page_preview": True,
            "reply_markup": reply_markup,
        },
        timeout=15,
    )


def _criar_sessao_monitoramento(chat_id, termo, resultado):
    token = uuid.uuid4().hex[:10]
    sessao = {
        "token": token,
        "chat_id": str(chat_id),
        "termo": termo,
        "titulo": resultado.get("titulo"),
        "preco_menor": float(resultado.get("preco") or 0),
        "link": resultado.get("link"),
        "foto": resultado.get("foto"),
        "origem": resultado.get("origem"),
        "criado_em": time.time(),
    }
    with MONITOR_SESSOES_LOCK:
        MONITOR_SESSOES[token] = sessao
    return token, sessao


def _obter_sessao_monitoramento(token):
    with MONITOR_SESSOES_LOCK:
        sessao = MONITOR_SESSOES.get(str(token or ""))
        if not sessao:
            return None
        if time.time() - float(sessao.get("criado_em") or 0) > 3600:
            MONITOR_SESSOES.pop(str(token), None)
            return None
        return dict(sessao)


def _iniciar_busca_monitoramento(chat_id, termo, reply_to_message_id=None):
    bruto = re.sub(r"\s+", " ", str(termo or "")).strip()
    if not bruto:
        return _bot_enviar_mensagem(chat_id, "❌ Informe o nome do produto. Ex: <code>notebook loq até 4500</code>", reply_to_message_id=reply_to_message_id)
    preco_max = None
    termo_limpo = bruto
    m_preco = re.search(r"(?i)\b(?:at[eé]|max(?:imo)?)\s*(?:r\$\s*)?(\d+(?:[.,]\d{1,3})*(?:[.,]\d{1,2})?)\s*$", bruto)
    if m_preco:
        termo_limpo = bruto[:m_preco.start()].strip(" -:,")
        val_str = m_preco.group(1).replace(".", "").replace(",", ".")
        try:
            preco_max = float(val_str)
        except Exception:
            preco_max = None
    if not termo_limpo:
        termo_limpo = bruto

    escopo = _escopo_chat_id(chat_id)
    _adicionar_alerta_monitorado({
        "chat_id": escopo,
        "termo": termo_limpo,
        "tipo": "ate" if preco_max is not None else "qualquer",
        "preco_alvo": preco_max,
    })

    resultados = buscar_ofertas_monitoradas(termo_limpo)
    if preco_max is not None and resultados:
        resultados = [r for r in resultados if r.get("preco") is None or float(r.get("preco")) <= preco_max] or resultados
    melhor = melhor_resultado_monitoramento(resultados)
    if not melhor:
        desc_val = f"até {formatar_preco(preco_max)}" if preco_max is not None else "qualquer valor"
        _bot_enviar_mensagem(
            chat_id,
            f"🔔 Alerta salvo: <b>{html.escape(termo_limpo)}</b> ({desc_val}). Vou te avisar assim que surgir uma oferta!",
            reply_to_message_id=reply_to_message_id,
        )
        _enviar_painel_atualizado(chat_id, escopo_chat=escopo)
        return None
    token, sessao = _criar_sessao_monitoramento(chat_id, termo_limpo, melhor)
    caption = _caption_card_monitoramento(termo_limpo, melhor)
    teclado = _teclado_monitoramento(token, sessao["preco_menor"])
    res = _enviar_card_monitoramento(chat_id, caption, melhor.get("foto"), teclado)
    if not res:
        with MONITOR_SESSOES_LOCK:
            MONITOR_SESSOES.pop(token, None)
        return None
    _enviar_painel_atualizado(chat_id, escopo_chat=escopo)
    return res


def _registrar_pending_resposta(chat_id, message_id, dados):
    if message_id is None:
        return
    chave = (str(chat_id), int(message_id))
    agora = time.time()
    with PENDING_REPLIES_LOCK:
        PENDING_REPLIES[chave] = dict(dados, criado_em=agora)
        PENDING_LAST_CHAT[str(chat_id)] = {"chave": chave, "criado_em": agora}
        if len(PENDING_REPLIES) > 500:
            for k, v in list(PENDING_REPLIES.items()):
                if agora - float(v.get("criado_em") or 0) > 1800:
                    PENDING_REPLIES.pop(k, None)


def _consumir_pending_resposta(chat_id, reply_to_id):
    agora = time.time()
    with PENDING_REPLIES_LOCK:
        dados = None
        if reply_to_id is not None:
            chave = (str(chat_id), int(reply_to_id))
            dados = PENDING_REPLIES.pop(chave, None)
            ultimo = PENDING_LAST_CHAT.get(str(chat_id))
            if ultimo and ultimo.get("chave") == chave:
                PENDING_LAST_CHAT.pop(str(chat_id), None)
        if dados is None:
            ultimo = PENDING_LAST_CHAT.get(str(chat_id))
            if ultimo and agora - float(ultimo.get("criado_em") or 0) <= 1800:
                dados = PENDING_REPLIES.pop(ultimo.get("chave"), None)
                PENDING_LAST_CHAT.pop(str(chat_id), None)
    if dados is None:
        return None
    if agora - float(dados.get("criado_em") or 0) > 1800:
        return {"acao": "expirada"}
    return dados


def _enviar_prompt_monitorar(chat_id, reply_to_message_id=None):
    payload = {
        "chat_id": str(chat_id),
        "text": "🔔 Qual produto você quer monitorar?\n• Com limite de preço: ex: notebook loq até 4500 ou samsung tv ate 2000\n• Sem limite (qualquer valor): ex: mesa de jantar",
        "parse_mode": "HTML",
        "reply_markup": {
            "force_reply": True,
            "input_field_placeholder": "Nome do produto",
            "selective": True,
        },
    }
    if reply_to_message_id:
        payload["reply_to_message_id"] = int(reply_to_message_id)
        payload["allow_sending_without_reply"] = True
    res = _bot_api("sendMessage", payload, timeout=15)
    if isinstance(res, dict) and res.get("message_id"):
        _registrar_pending_resposta(chat_id, res.get("message_id"), {"acao": "monitorar_busca"})
    return res


def _pedir_valor_exato(chat_id, token, reply_to_message_id=None):
    payload = {
        "chat_id": str(chat_id),
        "text": "🎯 <b>Qual o valor exato?</b>\nDigite somente o valor em reais (ex: 199,90 ou 1500).",
        "parse_mode": "HTML",
        "reply_markup": {
            "force_reply": True,
            "input_field_placeholder": "Valor em R$",
            "selective": True,
        },
    }
    if reply_to_message_id:
        payload["reply_to_message_id"] = int(reply_to_message_id)
        payload["allow_sending_without_reply"] = True
    res = _bot_api("sendMessage", payload, timeout=15)
    if isinstance(res, dict) and res.get("message_id"):
        _registrar_pending_resposta(chat_id, res.get("message_id"), {"acao": "monitorar_valor", "token": token})
    return res


def _alerta_apenas_bug(alerta):
    if not isinstance(alerta, dict):
        return False
    if alerta.get("apenas_bug") or alerta.get("tipo") == "apenas_bug":
        return True
    for campo in ("alvo", "preco_alvo"):
        if str(alerta.get(campo) or "").strip().upper() == "BUG":
            return True
    return False


def _texto_confirmacao_monitoramento(alerta):
    termo = html.escape(str(alerta.get("termo") or ""))
    if _alerta_apenas_bug(alerta):
        return (
            f"✅ <b>Monitoramento ativado!</b>\n\n"
            f"Produto: <b>{termo}</b>\n"
            "Modo: <b>⚡ Apenas se aparecer BUG</b>\n"
            "Avisarei somente quando aparecer bug extremo ou sinal explícito de bug."
        )
    alvo = float(alerta.get("preco_alvo") or 0)
    limite = round(alvo * 1.02, 2) if alvo >= 0 else alvo
    return (
        f"✅ <b>Monitoramento ativado!</b>\n\n"
        f"Produto: <b>{termo}</b>\n"
        f"Alvo: <b>{formatar_preco(alvo)}</b>\n"
        f"Avisarei neste chat quando o preço ficar em até <b>{formatar_preco(limite)}</b>."
    )


def _adicionar_alerta_de_sessao(sessao, tipo, preco_alvo, chat_id=None, usuario_id=None):
    apenas_bug = tipo == "apenas_bug" or str(preco_alvo).strip().upper() == "BUG"
    base = {
        "chat_id": str(chat_id or sessao.get("chat_id") or ""),
        "termo": sessao.get("termo"),
        "titulo": sessao.get("titulo"),
        "tipo": tipo,
        "preco_referencia": float(sessao.get("preco_menor") or 0),
        "link": sessao.get("link"),
        "foto": sessao.get("foto"),
        "origem": sessao.get("origem"),
        "usuario_id": usuario_id,
        "ativo": True,
        "ultimo_alerta_ts": 0.0,
        "ultimo_preco_alertado": None,
    }
    if apenas_bug:
        base.update({
            "tipo": "apenas_bug",
            "preco_alvo": "BUG",
            "alvo": "BUG",
            "apenas_bug": True,
            "so_bug": True,
        })
    else:
        base["preco_alvo"] = round(float(preco_alvo), 2)
    alerta = _adicionar_alerta_monitorado(base)
    return alerta


def _extrair_comando_bot(texto):
    if not texto:
        return None, ""
    s = str(texto).strip()
    if not s:
        return None, ""
    partes = s.split(None, 1)
    primeiro = partes[0]
    resto = partes[1].strip() if len(partes) > 1 else ""
    if primeiro.startswith("@"):
        if not resto:
            return None, ""
        partes2 = resto.split(None, 1)
        primeiro = partes2[0]
        resto = partes2[1].strip() if len(partes2) > 1 else ""
    cmd = primeiro.split("@")[0].lstrip("/").lower().strip()
    if not cmd or not re.fullmatch(r"[a-z0-9_]+", cmd):
        return None, ""
    return cmd, resto


def _parse_faixa_texto(texto, termo_padrao=None):
    bruto = re.sub(r"\s+", " ", str(texto or "")).strip()
    m = re.match(r"(?is)^(.*?)\s+(?:at[eé]|ate)\s+(?:r\$\s*)?([0-9][0-9.,]*)\s*(?:reais)?\s*$", bruto)
    if m and m.group(1).strip():
        return m.group(1).strip(" -:;,"), "ate", _parse_valor_monitorado(m.group(2))
    m = re.match(r"(?is)^(.*?)\s+acima(?:\s+de)?\s+(?:r\$\s*)?([0-9][0-9.,]*)\s*(?:reais)?\s*$", bruto)
    if m and m.group(1).strip():
        return m.group(1).strip(" -:;,"), "acima", _parse_valor_monitorado(m.group(2))
    m = re.match(r"(?is)^(?:liberar|libera)\s+(.+)$", bruto)
    if m:
        return m.group(1).strip(), "liberar", None
    m = re.match(r"(?is)^(?:bloquear|bloqueia|total)\s+(.+)$", bruto)
    if m:
        return m.group(1).strip(), "total", None
    if termo_padrao:
        m = re.match(r"(?is)^(?:ate|at[eé])\s+(?:r\$\s*)?([0-9][0-9.,]*)\s*$", bruto)
        if m:
            return str(termo_padrao), "ate", _parse_valor_monitorado(m.group(1))
        m = re.match(r"(?is)^(?:acima)(?:\s+de)?\s+(?:r\$\s*)?([0-9][0-9.,]*)\s*$", bruto)
        if m:
            return str(termo_padrao), "acima", _parse_valor_monitorado(m.group(1))
        if bruto.lower() in ("liberar", "liberado", "override"):
            return str(termo_padrao), "liberar", None
        if bruto.lower() in ("total", "bloquear", "bloqueado"):
            return str(termo_padrao), "total", None
    return bruto, "total", None


def _aplicar_texto_filtro(texto, chat_id=None, termo_padrao=None):
    termo, modo, valor = _parse_faixa_texto(texto, termo_padrao=termo_padrao)
    if not termo:
        return "❌ Informe o item. Ex: <code>tapete ate 10</code>"
    if modo in ("ate", "acima") and valor is None:
        return "❌ Valor inválido. Ex: <code>tapete ate 10</code>"
    if not _criar_filtro_por_modo(modo, termo, valor, chat_id=chat_id):
        return "❌ Não foi possível salvar o filtro neste chat."
    if modo == "liberar":
        return f"✅ <b>Liberação ativada:</b> {html.escape(termo)}"
    if modo == "ate":
        return (
            f"🚫 <b>Bloqueado acima de:</b> {html.escape(termo)}\n"
            f"Libera até <b>{formatar_preco(valor)}</b> e bloqueia acima desse valor."
        )
    if modo == "acima":
        return (
            f"🚫 <b>Bloqueado:</b> {html.escape(termo)}\n"
            f"Faixa: acima de <b>{formatar_preco(valor)}</b>."
        )
    return f"🚫 <b>Bloqueado em qualquer preço:</b> {html.escape(termo)}\nExceto bug explícito."


def executar_comando_bloquear(args, chat_id=None):
    bruto = re.sub(r"\s+", " ", str(args or "")).strip()
    if not bruto:
        return "❌ Uso: <code>/bloquear &lt;item&gt;</code> ou <code>/bloquear &lt;item&gt; até &lt;valor&gt;</code>"
    termo, modo, valor = _parse_faixa_texto(bruto)
    if modo in ("ate", "acima"):
        if not termo or valor is None:
            return "❌ Valor inválido. Use, por exemplo: <code>/bloquear tapete ate 10</code>"
        if not _criar_filtro_por_modo(modo, termo, valor, chat_id=chat_id):
            return "❌ Não foi possível aplicar o bloqueio neste chat."
        if modo == "ate":
            return (
                f"🚫 <b>Bloqueado acima de:</b> {html.escape(termo)}\n"
                f"Libera até <b>{formatar_preco(valor)}</b> e bloqueia acima desse valor."
            )
        return (
            f"🚫 <b>Bloqueado:</b> {html.escape(termo)}\n"
            f"Faixa acima de <b>{formatar_preco(valor)}</b>."
        )
    if modo == "liberar":
        if not _adicionar_liberacao_override(termo, chat_id=chat_id):
            return "❌ Não foi possível liberar neste chat."
        return f"✅ <b>Liberação ativada:</b> {html.escape(termo)}"
    if not _adicionar_bloqueio_dinamico(termo, chat_id=chat_id, modo="total"):
        return "❌ Não foi possível aplicar o bloqueio neste chat."
    return (
        f"🚫 <b>Bloqueado em qualquer preço:</b> {html.escape(termo)}\n"
        "Exceto bug explícito."
    )


def executar_comando_desbloquear(args, liberar_override=False, chat_id=None):
    termo = re.sub(r"\s+", " ", str(args or "")).strip()
    if not termo:
        return "❌ Uso: <code>/desbloquear &lt;item&gt;</code>"
    if liberar_override:
        if not _adicionar_liberacao_override(termo, chat_id=chat_id):
            return "❌ Não foi possível liberar neste chat."
        return f"✅ <b>Liberação ativada:</b> {html.escape(termo)}"
    removeu = _remover_termo_dos_filtros(termo, chat_id=chat_id)
    if removeu:
        salvar_filtros_dinamicos()
        return f"✅ <b>Filtro removido:</b> {html.escape(termo)}"
    return f"ℹ️ Nenhum bloqueio encontrado para <b>{html.escape(termo)}</b>."


def executar_comando_listar_filtros(chat_id=None):
    dados = _ler_escopo_filtros(chat_id)
    total = list(dados.get("bloqueados_total") or [])
    ate = [dict(x) for x in (dados.get("bloqueados_ate") or [])]
    override = list(dados.get("liberados_override") or [])
    alertas = [dict(x) for x in (dados.get("alertas_monitorados") or []) if x.get("ativo", True)]
    linhas = ["📋 <b>Filtros dinâmicos</b>", ""]
    linhas.append("🚫 <b>Bloqueados total:</b> " + (", ".join(html.escape(x) for x in total) if total else "nenhum"))
    if ate:
        linhas.append("⏳ <b>Bloqueados até atingir valor:</b>")
        for item in ate:
            termo = html.escape(str(item.get("termo") or ""))
            valor = _limite_liberacao_dinamica(item.get("valor"))
            linhas.append(f"• {termo} — liberar até {formatar_preco(valor)}")
    else:
        linhas.append("⏳ <b>Bloqueados até atingir valor:</b> nenhum")
    linhas.append("✅ <b>Liberados override:</b> " + (", ".join(html.escape(x) for x in override) if override else "nenhum"))
    linhas.append(f"🔔 <b>Monitoramentos ativos:</b> {len(alertas)}")
    return "\n".join(linhas)[:4096]


def executar_comando_monitorando(chat_id=None):
    dados = _ler_escopo_filtros(chat_id)
    alertas = [dict(x) for x in (dados.get("alertas_monitorados") or []) if x.get("ativo", True)]
    if not alertas:
        return "ℹ️ Nenhum monitoramento ativo. Use <code>/monitorar &lt;produto&gt;</code>."
    linhas = ["🔔 <b>Monitoramentos ativos</b>", ""]
    for alerta in alertas[:50]:
        alvo_txt = "apenas BUG" if _alerta_apenas_bug(alerta) else formatar_preco(float(alerta.get("preco_alvo") or 0))
        linhas.append(
            f"• <code>{html.escape(str(alerta.get('id') or ''))}</code> — "
            f"<b>{html.escape(str(alerta.get('termo') or ''))}</b> — "
            f"alvo {alvo_txt}"
        )
    linhas.append("")
    linhas.append("Para cancelar: <code>/cancelar &lt;id&gt;</code>")
    return "\n".join(linhas)[:4096]


def executar_comando_cancelar(args, chat_id=None):
    alerta_id = str(args or "").strip()
    if not alerta_id:
        return "❌ Uso: <code>/cancelar &lt;id&gt;</code>"
    if _remover_alerta_monitorado(alerta_id, chat_id=chat_id):
        return f"✅ Monitoramento <code>{html.escape(alerta_id)}</code> cancelado."
    return f"ℹ️ Monitoramento <code>{html.escape(alerta_id)}</code> não encontrado."


AJUDA_COMANDOS = (
    "🤖 <b>Comandos do robô</b>\n\n"
    "<code>/monitorar &lt;produto&gt;</code> — busca o menor preço e mostra botões de alerta\n"
    "<code>/monitorar</code> — pergunta o produto (ForceReply)\n"
    "<code>/bloquear &lt;item&gt;</code> — bloqueia em qualquer preço (exceto bug explícito)\n"
    "<code>/bloquear &lt;item&gt; ate &lt;valor&gt;</code> — bloqueia acima/faixa até o valor\n"
    "<code>/bloquear &lt;item&gt; acima &lt;valor&gt;</code> — bloqueia faixa acima do valor\n"
    "<code>/status</code> — verifica se o bot está online\n"
    "<code>/varredura</code> — busca manual: canais Telethon (20 mensagens), Pelando e Promobit; janela de 2h e até 3 ofertas\n"
    "<code>/desbloquear &lt;item&gt;</code> — remove bloqueio\n"
    "<code>/liberar &lt;item&gt;</code> — libera item ou categoria explicitamente\n"
    "<code>/comandos</code> — painel com bloqueios, liberações, alertas e botões\n"
    "<code>/lista</code> — mostra filtros e monitoramentos\n"
    "<code>/monitorando</code> — lista monitoramentos ativos\n"
    "<code>/cancelar &lt;id&gt;</code> — cancela um monitoramento"
)


_CATEGORIA_PARA_TERMO_PAINEL = {
    "ventoinha_fan": "ventoinha",
    "comida_lixo_limpeza": "comida",
    "pecas_automotivas": "peças automotivas",
}


def _admin_user_id():
    return str(os.getenv("ADMIN_USER_ID", "") or "").strip()


def _usuario_eh_admin(user_id=None, chat_id=None):
    admin = _admin_user_id()
    if not admin:
        return False
    if user_id is not None and str(user_id).strip() == admin:
        return True
    if chat_id is not None and _normalizar_chat_id(chat_id) == _normalizar_chat_id(admin):
        return True
    return False


def _chat_comandos_autorizado(chat_id):
    return _eh_id_principal_telegram(chat_id) or _grupo_convidado_ativo(chat_id) or _usuario_eh_admin(chat_id=chat_id)


def _comando_autorizado(chat_id, user_id=None):
    return _usuario_eh_admin(user_id=user_id, chat_id=chat_id) or _chat_comandos_autorizado(chat_id)


def ativar_grupo_telegram(chat_id):
    cid = _normalizar_chat_id(chat_id)
    if not cid:
        return "❌ chat_id inválido. Use <code>/ativar_grupo -1001234567890</code>."
    try:
        if int(cid) >= 0:
            return "❌ chat_id inválido: informe o ID negativo do grupo."
    except (TypeError, ValueError):
        return "❌ chat_id inválido."
    if _eh_id_principal_telegram(cid):
        return "ℹ️ Este chat já é um grupo principal e continua funcionando normalmente."
    with FILTROS_LOCK:
        ativos = FILTROS_DINAMICOS.setdefault("grupos_ativos", [])
        grupos = FILTROS_DINAMICOS.setdefault("grupos", {})
        if cid in ativos:
            grupos.setdefault(cid, _filtros_escopo_vazios())
            salvar = False
            resposta = f"ℹ️ <b>Grupo já está ativo:</b> <code>{html.escape(cid)}</code>"
        else:
            ativos.append(cid)
            grupos.setdefault(cid, _filtros_escopo_vazios())
            salvar = True
            resposta = (
                f"✅ <b>Grupo ativado:</b> <code>{html.escape(cid)}</code>\n"
                "Este grupo agora tem filtros, liberações e monitoramentos independentes."
            )
    if salvar:
        salvar_filtros_dinamicos()
    return resposta


def desativar_grupo_telegram(chat_id):
    cid = _normalizar_chat_id(chat_id)
    if not cid:
        return "❌ chat_id inválido. Use <code>/desativar_grupo -1001234567890</code>."
    with FILTROS_LOCK:
        ativos = FILTROS_DINAMICOS.setdefault("grupos_ativos", [])
        if cid not in ativos:
            return f"ℹ️ O grupo <code>{html.escape(cid)}</code> não está ativo."
        FILTROS_DINAMICOS["grupos_ativos"] = [x for x in ativos if _normalizar_chat_id(x) != cid]
    salvar_filtros_dinamicos()
    return f"✅ <b>Grupo desativado:</b> <code>{html.escape(cid)}</code>\nO grupo saiu da lista de envios e comandos."


def _categoria_coberta_por_overrides(categoria, overrides):
    for termo in overrides or []:
        if _normalizar_categoria_override(termo) == categoria:
            return True
    return False


def _fid_filtro(termo):
    tn = _normalizar_para_termos(termo) or str(termo or "").strip()
    return "f" + hashlib.sha1(tn.encode("utf-8")).hexdigest()[:10]


def _valor_formatado_simples(valor):
    try:
        return formatar_preco(float(valor)).replace("R$ ", "")
    except (TypeError, ValueError):
        return str(valor or "")


def _montar_itens_filtros_painel(chat_id=None):
    escopo = chat_id if _grupo_convidado_ativo(chat_id) else None
    dados = _ler_escopo_filtros(escopo)
    itens = []
    vistos = set()

    def adicionar(termo, modo, valor=None, ativo=True):
        termo = str(termo or "").strip()
        if not termo:
            return
        fid = _fid_filtro(termo)
        if fid in vistos:
            return
        vistos.add(fid)
        ativo = bool(ativo)
        if modo == "ate" and valor is not None:
            label = f"{termo} até R$ {_valor_formatado_simples(valor)}"
        elif modo == "acima" and valor is not None:
            label = f"{termo} acima R$ {_valor_formatado_simples(valor)}"
        else:
            label = termo
        bloqueado = ativo and modo != "liberar"
        itens.append({
            "tipo": "filtro",
            "fid": fid,
            "termo": termo,
            "modo": modo,
            "valor": valor,
            "ativo": ativo,
            "icone": "🚫" if bloqueado else "✅",
            "status": "Bloqueado" if bloqueado else "Liberado",
            "label": label,
            "bloqueado": bloqueado,
        })

    for termo in (dados.get("liberados_override") or []):
        adicionar(termo, "liberar", None, False)
    for termo in (dados.get("bloqueados_total") or []):
        adicionar(termo, "total", None, True)
    for entrada in (dados.get("bloqueados_ate") or []):
        if isinstance(entrada, dict):
            adicionar(entrada.get("termo"), "ate", entrada.get("valor"), bool(entrada.get("ativo", True)))
    for entrada in (dados.get("bloqueados_acima") or []):
        if isinstance(entrada, dict):
            adicionar(entrada.get("termo"), "acima", entrada.get("valor"), bool(entrada.get("ativo", True)))
    return itens


def _montar_itens_alertas_painel(chat_id=None):
    escopo = chat_id if _grupo_convidado_ativo(chat_id) else None
    dados = _ler_escopo_filtros(escopo)
    alertas = []
    for alerta in dados.get("alertas_monitorados") or []:
        if not isinstance(alerta, dict) or not alerta.get("ativo", True):
            continue
        aid = str(alerta.get("id") or "").strip()
        termo = str(alerta.get("termo") or "").strip()
        if not aid or not termo:
            continue
        if _alerta_apenas_bug(alerta):
            alvo_txt = "🚨 Só BUG"
        elif alerta.get("preco_alvo") is None or str(alerta.get("tipo") or "") == "qualquer":
            alvo_txt = "Qualquer valor"
        else:
            try:
                alvo_txt = formatar_preco(float(alerta.get("preco_alvo") or 0))
            except (TypeError, ValueError):
                alvo_txt = str(alerta.get("preco_alvo") or "")
        alertas.append({
            "tipo": "alerta",
            "aid": aid,
            "id": aid,
            "termo": termo,
            "alvo": alvo_txt,
            "apenas_bug": _alerta_apenas_bug(alerta),
            "label": f"🔔 {termo} (Alvo: {alvo_txt})",
        })
    return alertas


def _montar_itens_travas_e_bloqueios(chat_id=None):
    escopo = _escopo_chat_id(chat_id)
    filtros = _montar_itens_filtros_painel(escopo)
    alertas_bug = [a for a in _montar_itens_alertas_painel(escopo) if a.get("apenas_bug")]
    dados = _ler_escopo_filtros(escopo)
    mapa_padrao = _travas_padrao_por_termo()
    liberados = {_normalizar_para_termos(t) for t in (dados.get("liberados_override") or [])}
    termos_dyn = {_normalizar_para_termos(f.get("termo")) for f in filtros}
    itens = []
    vistos = set()
    for f in filtros:
        if f.get("modo") == "liberar":
            continue
        termo = f.get("termo") or ""
        tn = _normalizar_para_termos(termo)
        if not tn or tn in vistos:
            continue
        vistos.add(tn)
        if f.get("modo") == "ate" and f.get("valor") is not None:
            icone, regra = "🚫", f"Máx. R$ {_valor_formatado_simples(f.get('valor'))}"
        elif f.get("modo") == "acima" and f.get("valor") is not None:
            icone, regra = "🚫", f"Bloq. acima R$ {_valor_formatado_simples(f.get('valor'))}"
        else:
            icone, regra = "⛔", "Bloq. Total"
        itens.append({
            "origem": "dyn",
            "id": f["fid"],
            "termo": termo,
            "icone": icone,
            "regra": regra,
            "edit_cb": f"edit_dyn:{f['fid']}",
            "del_cb": f"del_dyn:{f['fid']}",
        })
    for a in alertas_bug:
        tn = _normalizar_para_termos(a.get("termo"))
        if tn in liberados or tn in termos_dyn or tn in vistos:
            continue
        vistos.add(tn)
        itens.append({
            "origem": "alerta_bug",
            "id": a["aid"],
            "termo": a["termo"],
            "icone": "🚨",
            "regra": "Só Bug",
            "edit_cb": f"edit_alerta:{a['aid']}",
            "del_cb": f"del_alerta:{a['aid']}",
        })
    for termo_so_bug in _normalizar_lista_travas_so_bug(dados.get("travas_so_bug") or []):
        tn = _normalizar_para_termos(termo_so_bug)
        if not tn or tn in liberados or tn in termos_dyn or tn in vistos:
            continue
        vistos.add(tn)
        padrao = mapa_padrao.get(tn)
        termo_exibicao = str((padrao or {}).get("termo") or termo_so_bug).strip()
        itens.append({
            "origem": "so_bug",
            "id": termo_exibicao,
            "termo": termo_exibicao,
            "icone": "🚨",
            "regra": "Só Bug",
            "edit_cb": f"edit_trava:{termo_exibicao}",
            "del_cb": f"del_trava:{termo_exibicao}",
        })
    for padrao in _TRAVAS_SISTEMA_PADRAO:
        termo = str(padrao.get("termo") or "").strip()
        tn = _normalizar_para_termos(termo)
        if not tn or tn in liberados or tn in termos_dyn or tn in vistos:
            continue
        vistos.add(tn)
        if padrao.get("modo") == "ate":
            icone = "🚫"
            regra = f"Máx. R$ {_valor_formatado_simples(padrao.get('valor'))}"
        else:
            icone = "🚨"
            regra = "Só Bug"
        itens.append({
            "origem": "sistema",
            "id": termo,
            "termo": termo,
            "icone": icone,
            "regra": regra,
            "edit_cb": f"edit_trava:{termo}",
            "del_cb": f"del_trava:{termo}",
        })
    return itens


def _item_trava_por_indice(chat_id, indice):
    try:
        idx = int(indice)
    except (TypeError, ValueError):
        return None
    itens = _montar_itens_travas_e_bloqueios(_escopo_chat_id(chat_id))
    if 0 <= idx < len(itens):
        return itens[idx]
    return None


def _truncar_texto_botao(texto, limite=52):
    t = re.sub(r"\s+", " ", str(texto or "")).strip()
    if len(t) <= limite:
        return t
    return t[:max(1, limite - 1)].rstrip() + "…"


def _montar_aba_travas_bloqueios(chat_id=None):
    itens = _montar_itens_travas_e_bloqueios(chat_id)
    texto = (
        f"🔒 <b>TRAVAS & BLOQUEIOS ATIVOS ({len(itens)})</b> <code>[{BOT_VERSION}]</code>\n\n"
        "Toque no item para editar (valor, <code>bug</code>, <code>total</code> ou <code>liberar</code>) ou em 🗑️ para remover:"
    )
    teclado = []
    for indice, it in enumerate(itens):
        rotulo = _truncar_texto_botao(f"{it['icone']} {it['termo']} ({it['regra']}) • ✏️")
        teclado.append([
            {"text": rotulo, "callback_data": f"edit_trava:{indice}"},
            {"text": "🗑️", "callback_data": f"del_trava:{indice}"},
        ])
    teclado.append([
        {"text": "🔙 Voltar ao Painel", "callback_data": "voltar_painel_comandos"},
    ])
    return texto, {"inline_keyboard": teclado}


def _montar_painel_comandos(chat_id=None):
    alertas = _montar_itens_alertas_painel(chat_id)
    alertas_monitorados = [a for a in alertas if not a.get("apenas_bug")]
    travas_itens = _montar_itens_travas_e_bloqueios(chat_id)

    texto = (
        f"⚙️ <b>PAINEL DE FILTROS E ALERTAS</b> <code>[{BOT_VERSION}]</code>\n\n"
        f"🔔 <b>Alertas monitorados:</b> {len(alertas_monitorados)}\n"
        f"🔒 <b>Travas & Bloqueios ativos:</b> {len(travas_itens)}\n\n"
        "Escolha uma ação abaixo ou toque em um alerta para editar/remover:"
    )

    teclado = []
    teclado.append([
        {"text": "🔔 Monitorar Produto", "callback_data": "novo_filtro_monitorar"},
        {"text": "🚨 Só Quando For Bug", "callback_data": "novo_filtro_so_bug"},
    ])
    teclado.append([
        {"text": "⚡ Pesquisar Só Bugs", "callback_data": "pesquisar_bugs_agora"},
        {"text": "⛔ Bloqueios", "callback_data": "novo_filtro_bloqueios"},
    ])
    teclado.append([
        {"text": "🔎 Varredura Agora", "callback_data": "painel_varredura_agora"},
        {"text": f"🔒 Travas & Bloqueios ({len(travas_itens)})", "callback_data": "abrir_travas_bloqueios"},
    ])
    teclado.append([
        {"text": "🗑 Limpar Todos os Filtros", "callback_data": "limpar_todos_filtros"},
    ])
    for alerta in alertas_monitorados:
        teclado.append([
            {"text": f"🔔 {alerta['termo']} ({alerta['alvo']}) • ✏️", "callback_data": f"edit_alerta:{alerta['aid']}"},
            {"text": "🗑️", "callback_data": f"del_alerta:{alerta['aid']}"},
        ])

    return texto, {"inline_keyboard": teclado}, {"filtros": travas_itens, "alertas": alertas}

def montar_painel_comandos(chat_id=None):
    return _montar_painel_comandos(chat_id)


def _escopo_chat_id(chat_id):
    return chat_id if _grupo_convidado_ativo(chat_id) else None


def _editar_mensagem_painel(chat_id, message_id, texto, teclado):
    if not message_id:
        return False
    res = _bot_api(
        "editMessageText",
        {
            "chat_id": str(chat_id),
            "message_id": int(message_id),
            "text": str(texto)[:4096],
            "parse_mode": "HTML",
            "disable_web_page_preview": True,
            "reply_markup": teclado,
        },
        timeout=15,
    )
    return bool(res)


def _enviar_painel_atualizado(chat_id, message_id=None, escopo_chat=None):
    texto, teclado, _ = _montar_painel_comandos(escopo_chat)
    if message_id and _editar_mensagem_painel(chat_id, message_id, texto, teclado):
        return True
    _bot_enviar_mensagem(chat_id, texto, reply_markup=teclado)
    return True


def _buscar_item_painel_por_fid(chat_id, fid):
    escopo = _escopo_chat_id(chat_id)
    for item in _montar_itens_filtros_painel(escopo):
        if item.get("fid") == str(fid):
            return item
    return None


def _alternar_filtro_painel(chat_id, fid):
    item = _buscar_item_painel_por_fid(chat_id, fid)
    if not item:
        return False, "Painel desatualizado. Use /comandos novamente."
    escopo = _escopo_chat_id(chat_id)
    termo = item["termo"]
    modo = item["modo"]
    if modo in ("ate", "acima"):
        campo = "bloqueados_ate" if modo == "ate" else "bloqueados_acima"
        novo_ativo = not bool(item.get("ativo", True))
        alvo = _normalizar_para_termos(termo)
        with FILTROS_LOCK:
            cfg = _obter_escopo_filtros_locked(escopo) if escopo is not None else FILTROS_DINAMICOS
            if cfg is None:
                return False, "Não foi possível localizar os filtros deste chat."
            for entrada in cfg.get(campo) or []:
                if isinstance(entrada, dict) and _normalizar_para_termos(entrada.get("termo")) == alvo:
                    entrada["ativo"] = novo_ativo
        salvar_filtros_dinamicos()
        return True, ("✅ Filtro liberado" if not novo_ativo else "🚫 Filtro ativado")
    if modo == "total":
        _remover_termo_dos_filtros(termo, chat_id=escopo)
        _adicionar_liberacao_override(termo, chat_id=escopo, remover_bloqueios=False)
        return True, "✅ Filtro liberado"
    if modo == "liberar":
        _adicionar_bloqueio_dinamico(termo, chat_id=escopo, modo="total")
        return True, "🚫 Filtro ativado"
    return False, "Ação inválida."


def _remover_filtro_painel(chat_id, fid):
    item = _buscar_item_painel_por_fid(chat_id, fid)
    if not item:
        return False
    escopo = _escopo_chat_id(chat_id)
    removeu = _remover_termo_dos_filtros(item["termo"], chat_id=escopo)
    if removeu:
        if _e_termo_trava_padrao(item["termo"]):
            _adicionar_liberacao_override(item["termo"], chat_id=escopo, remover_bloqueios=False)
        else:
            salvar_filtros_dinamicos()
    return removeu


def _remover_alerta_painel(chat_id, aid):
    escopo = _escopo_chat_id(chat_id)
    return _remover_alerta_monitorado(aid, chat_id=escopo)


def _editar_filtro_painel_por_fid(chat_id, fid, texto):
    item = _buscar_item_painel_por_fid(chat_id, fid)
    if not item:
        return False, "Painel desatualizado. Use /comandos novamente."
    escopo = _escopo_chat_id(chat_id)
    termo, modo, valor = _parse_faixa_texto(texto, termo_padrao=item["termo"])
    if normalizar(texto) in ("bug", "so bug", "só bug"):
        _definir_trava_so_bug(item["termo"], chat_id=escopo)
        return True, f"🚨 {html.escape(item['termo'])} convertido para Só Bug"
    if re.fullmatch(r"(?:r\$\s*)?\d+(?:[.,]\d{1,2})?", str(texto or "").strip().lower()):
        val_direto = _parse_valor_monitorado(texto)
        if val_direto is not None:
            termo, modo, valor = item["termo"], "ate", val_direto
    if modo in ("ate", "acima") and valor is None:
        return False, "❌ Valor inválido. Ex: <code>ate 15</code>, <code>acima 30</code>, <code>total</code> ou <code>liberar</code>."
    ok = _criar_filtro_por_modo(modo, termo, valor, chat_id=escopo)
    if not ok:
        return False, "❌ Não foi possível atualizar este filtro."
    if modo == "liberar":
        return True, f"✅ Filtro atualizado: {html.escape(termo)} (Liberado)"
    if modo == "ate":
        return True, f"✅ Filtro atualizado: {html.escape(termo)} até R$ {_valor_formatado_simples(valor)}"
    if modo == "acima":
        return True, f"✅ Filtro atualizado: {html.escape(termo)} acima R$ {_valor_formatado_simples(valor)}"
    return True, f"✅ Filtro atualizado: {html.escape(termo)} (bloqueio total)"


def _editar_alerta_painel(chat_id, aid, texto):
    escopo = _escopo_chat_id(chat_id)
    escopo_dados = _ler_escopo_filtros(escopo)
    alerta = next((a for a in (escopo_dados.get("alertas_monitorados") or []) if str(a.get("id")) == str(aid)), None)
    if not alerta:
        return False, "Alerta não encontrado."
    bruto = str(texto or "").strip()
    if bruto.lower() in ("bug", "apenas bug", "so bug", "só bug", "apenas_bug"):
        _atualizar_alerta_monitorado(
            aid, chat_id=escopo,
            tipo="apenas_bug", preco_alvo="BUG", alvo="BUG", apenas_bug=True, so_bug=True, ativo=True,
        )
        return True, "✅ Alerta atualizado para ⚡ Só BUG"
    valor = _parse_valor_monitorado(bruto)
    if valor is None:
        return False, "❌ Valor inválido. Digite um preço (ex: 250) ou <code>bug</code>."
    _atualizar_alerta_monitorado(
        aid, chat_id=escopo,
        tipo="valor_exato", preco_alvo=round(float(valor), 2), alvo=round(float(valor), 2),
        apenas_bug=False, so_bug=False, ativo=True,
    )
    return True, f"✅ Alerta atualizado para {formatar_preco(valor)}"


def _enviar_force_reply(chat_id, texto, placeholder, pending, reply_to_message_id=None):
    payload = {
        "chat_id": str(chat_id),
        "text": str(texto)[:4096],
        "parse_mode": "HTML",
        "reply_markup": {
            "force_reply": True,
            "input_field_placeholder": str(placeholder or "Digite aqui")[:64],
            "selective": True,
        },
    }
    if reply_to_message_id:
        payload["reply_to_message_id"] = int(reply_to_message_id)
        payload["allow_sending_without_reply"] = True
    res = _bot_api("sendMessage", payload, timeout=15)
    if isinstance(res, dict) and res.get("message_id"):
        _registrar_pending_resposta(chat_id, res.get("message_id"), pending)
    return res


def _adquirir_callback_cooldown(chat_id, callback_data):
    chave = (str(chat_id), str(callback_data))
    agora = time.monotonic()
    aviso = "⏳ Varredura já em andamento..."
    with _CALLBACK_COOLDOWN_LOCK:
        estado = _CALLBACK_COOLDOWN.get(chave)
        if estado:
            if estado.get("em_andamento"):
                if agora - float(estado.get("ts") or 0) < _MANUAL_SCAN_TTL_SEGUNDOS:
                    return False, aviso
                log.warning("Callback cooldown expirado (>%.0fs); liberando automaticamente.", _MANUAL_SCAN_TTL_SEGUNDOS)
            elif agora - float(estado.get("ts") or 0) < _CALLBACK_COOLDOWN_SEGUNDOS:
                return False, aviso
        _CALLBACK_COOLDOWN[chave] = {"em_andamento": True, "ts": agora}
        if len(_CALLBACK_COOLDOWN) > 500:
            for k, v in list(_CALLBACK_COOLDOWN.items()):
                if not v.get("em_andamento") and agora - float(v.get("ts") or 0) > 120:
                    _CALLBACK_COOLDOWN.pop(k, None)
    return True, ""


def _liberar_callback_cooldown(chat_id, callback_data):
    chave = (str(chat_id), str(callback_data))
    with _CALLBACK_COOLDOWN_LOCK:
        estado = _CALLBACK_COOLDOWN.get(chave)
        if estado is not None:
            estado["em_andamento"] = False
            estado["ts"] = time.monotonic()


def _iniciar_busca_monitoramento_em_thread(chat_id, termo, reply_to_message_id=None):
    def _trabalho():
        try:
            _iniciar_busca_monitoramento(chat_id, termo, reply_to_message_id=reply_to_message_id)
        except Exception as e:
            log.error("Erro na busca de monitoramento em thread: %s", e)

    t = threading.Thread(target=_trabalho, name="monitorar-busca", daemon=True)
    t.start()
    return t


def _executar_pesquisa_bugs_agora(chat_id, escopo_chat=None, somente_bugs=True):
    try:
        manual_token = _manual_scan_tentar_iniciar()
        if manual_token is None:
            return None
        try:
            return _executar_varredura_multifonte(
                chat_id=chat_id,
                manual=True,
                escopo_chat=escopo_chat,
                somente_bugs=somente_bugs,
            )
        finally:
            _MANUAL_SCAN_ULTIMO_FIM[0] = time.monotonic()
            _manual_scan_finalizar(manual_token)
    except Exception as e:
        log.error("Erro na pesquisa de bugs (isolado): %s", e)
        return None


def _mostrar_menu_novo_filtro(chat_id, reply_to_message_id=None):
    payload = {
        "chat_id": str(chat_id),
        "text": "➕ <b>Novo Filtro / Alerta</b>\nEscolha o que deseja criar:",
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
        "reply_markup": {
            "inline_keyboard": [
                [
                    {"text": "🚫 Adicionar Bloqueio / Faixa de Preço", "callback_data": "novo_filtro_bloqueio"},
                    {"text": "🔔 Monitorar Produto / Só Bug", "callback_data": "novo_filtro_monitorar"},
                ],
                [
                    {"text": "⚡ Pesquisar Só Bugs", "callback_data": "novo_filtro_so_bug"},
                ],
            ]
        },
    }
    if reply_to_message_id:
        payload["reply_to_message_id"] = int(reply_to_message_id)
        payload["allow_sending_without_reply"] = True
    return _bot_api("sendMessage", payload, timeout=15)


def _iniciar_novo_filtro_bloqueio(chat_id, reply_to_message_id=None):
    return _enviar_force_reply(
        chat_id,
        "🚫 <b>Novo filtro</b>\nDigite o item e a faixa (ex: <code>tapete ate 10</code>, <code>headset acima 30</code>, <code>cadeira</code> ou <code>liberar perfume</code>).",
        "Ex: tapete ate 10",
        {"acao": "novo_filtro"},
        reply_to_message_id=reply_to_message_id,
    )


def _iniciar_novo_filtro_bloqueio_total(chat_id, reply_to_message_id=None):
    return _enviar_force_reply(
        chat_id,
        "⛔ <b>Bloquear Total</b>\nDigite o nome do produto ou termo que deseja bloquear totalmente (ex: <code>cadeira</code>, <code>perfume</code>).",
        "Ex: cadeira",
        {"acao": "novo_filtro"},
        reply_to_message_id=reply_to_message_id,
    )


def _iniciar_novo_filtro_bloqueios(chat_id, reply_to_message_id=None):
    return _enviar_force_reply(
        chat_id,
        "⛔ Digite o produto/palavra que deseja filtrar:\n"
        "• Bloqueio Total: ex: <code>prato</code> ou <code>bloquear prato</code> (bloqueia tudo desse produto)\n"
        "• Limite de Valor: ex: <code>prato até 200</code> ou <code>prato ate 200</code> (libera até R$ 200 e bloqueia se passar desse valor)",
        "Ex: prato até 200",
        {"acao": "novo_filtro"},
        reply_to_message_id=reply_to_message_id,
    )


def _iniciar_novo_filtro_so_bug(chat_id, reply_to_message_id=None):
    return _enviar_force_reply(
        chat_id,
        "🚨 <b>Só Quando For Bug</b>\nQual produto você quer monitorar exclusivamente em modo BUG? Responda com o nome do produto (ex: RTX 4060, Galaxy S24, Air Fryer).",
        "Nome do produto",
        {"acao": "novo_alerta_so_bug"},
        reply_to_message_id=reply_to_message_id,
    )


def _enviar_botao_pesquisar_so_bug(chat_id, reply_to_message_id=None):
    payload = {
        "chat_id": str(chat_id),
        "text": "⚡ <b>Pesquisar Só Bugs</b>\nToque no botão para informar o produto e criar o alerta direto, sem digitar preço.",
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
        "reply_markup": {
            "inline_keyboard": [[
                {"text": "⚡ Pesquisar Só Bugs", "callback_data": "novo_filtro_so_bug"},
            ]]
        },
    }
    if reply_to_message_id:
        payload["reply_to_message_id"] = int(reply_to_message_id)
        payload["allow_sending_without_reply"] = True
    return _bot_api("sendMessage", payload, timeout=15)


def _aplicar_acao_painel(chat_id, escopo_chat, desc, acao):
    if not isinstance(desc, dict):
        return False
    if desc.get("tipo") == "alerta":
        aid = desc.get("aid") or desc.get("id")
        if acao == "remove":
            return _remover_alerta_painel(chat_id, aid)
        return False
    if desc.get("tipo") == "filtro" or desc.get("fid"):
        if acao == "remove":
            return _remover_filtro_painel(chat_id, desc.get("fid"))
        if acao == "toggle":
            ok, _ = _alternar_filtro_painel(chat_id, desc.get("fid"))
            return ok
    return False


def processar_comando_texto(chat_id, texto, message_id=None, user_id=None):
    cmd, args = _extrair_comando_bot(texto)
    if not cmd:
        return None
    if not _comando_autorizado(chat_id, user_id=user_id):
        if str(texto or "").strip().startswith("/"):
            resposta = "⛔ Este chat não está autorizado a usar os comandos do robô."
            _bot_enviar_mensagem(chat_id, resposta, reply_to_message_id=message_id)
            return resposta
        return None
    escopo_chat = chat_id if _grupo_convidado_ativo(chat_id) else None

    def enviar(resposta, markup=None, reply_to=None):
        if resposta is None:
            return None
        if markup is not None:
            _bot_enviar_mensagem(chat_id, resposta, reply_markup=markup, reply_to_message_id=reply_to)
        else:
            _bot_enviar_mensagem(chat_id, resposta, reply_to_message_id=reply_to)
        return resposta

    if cmd == "status":
        return enviar(montar_status_v6(), reply_to=message_id)
    if cmd == "varredura":
        return _iniciar_varredura_multifonte(chat_id)
    if cmd in ("comandos", "filtros", "lista", "painel"):
        texto_painel, teclado, _ = _montar_painel_comandos(escopo_chat)
        return enviar(texto_painel, markup=teclado, reply_to=message_id)
    if cmd == "monitorando":
        return enviar(executar_comando_monitorando(chat_id=escopo_chat), reply_to=message_id)
    if cmd == "cancelar":
        return enviar(executar_comando_cancelar(args, chat_id=escopo_chat), reply_to=message_id)
    if cmd == "monitorar":
        if not args:
            _enviar_prompt_monitorar(chat_id, reply_to_message_id=message_id)
            return ""
        _iniciar_busca_monitoramento_em_thread(chat_id, args, reply_to_message_id=message_id)
        return ""
    if cmd == "bloquear":
        return enviar(executar_comando_bloquear(args, chat_id=escopo_chat), reply_to=message_id)
    if cmd == "liberar":
        return enviar(executar_comando_desbloquear(args, liberar_override=True, chat_id=escopo_chat), reply_to=message_id)
    if cmd == "desbloquear":
        return enviar(executar_comando_desbloquear(args, liberar_override=False, chat_id=escopo_chat), reply_to=message_id)
    if cmd in ("ativar_grupo", "desativar_grupo"):
        if not _usuario_eh_admin(user_id=user_id, chat_id=chat_id):
            return enviar("⛔ Apenas o administrador pode usar este comando.", reply_to=message_id)
        alvo = args.split()[0] if args else str(chat_id)
        if cmd == "ativar_grupo":
            return enviar(ativar_grupo_telegram(alvo), reply_to=message_id)
        return enviar(desativar_grupo_telegram(alvo), reply_to=message_id)
    if cmd in ("start", "ajuda", "help"):
        return enviar(AJUDA_COMANDOS, reply_to=message_id)
    if str(texto or "").strip().startswith("/"):
        return enviar("❓ Comando não reconhecido. Use /comandos ou /ajuda.", reply_to=message_id)
    return None


def processar_resposta_pendente(chat_id, reply_to_id, texto, message):
    dados = _consumir_pending_resposta(chat_id, reply_to_id)
    if not dados:
        return False
    msg_id = (message or {}).get("message_id")
    if dados.get("acao") == "expirada":
        _bot_enviar_mensagem(chat_id, "⚠️ Sessão expirada. Use <code>/monitorar</code> novamente.", reply_to_message_id=msg_id)
        return True
    escopo = _escopo_chat_id(chat_id)
    if dados.get("acao") == "monitorar_busca":
        _iniciar_busca_monitoramento_em_thread(chat_id, texto, reply_to_message_id=msg_id)
        return True
    if dados.get("acao") == "novo_alerta_so_bug":
        produto = re.sub(r"\s+", " ", str(texto or "")).strip()[:120]
        if not produto:
            _bot_enviar_mensagem(chat_id, "❌ Informe o nome do produto. Ex: RTX 4060.", reply_to_message_id=msg_id)
            return True
        usuario = (message or {}).get("from") or {}
        alerta = _adicionar_alerta_monitorado({
            "chat_id": str(chat_id),
            "termo": produto,
            "titulo": produto,
            "tipo": "apenas_bug",
            "preco_alvo": "BUG",
            "alvo": "BUG",
            "apenas_bug": True,
            "so_bug": True,
            "preco_referencia": None,
            "link": None,
            "foto": None,
            "origem": None,
            "usuario_id": usuario.get("id") if isinstance(usuario, dict) else None,
            "ativo": True,
            "ultimo_alerta_ts": 0.0,
            "ultimo_preco_alertado": None,
        })
        _bot_enviar_mensagem(chat_id, _texto_confirmacao_monitoramento(alerta), reply_to_message_id=msg_id)
        _enviar_painel_atualizado(chat_id, escopo_chat=escopo)
        return True
    if dados.get("acao") == "monitorar_valor":
        token = dados.get("token")
        sessao = _obter_sessao_monitoramento(token)
        if not sessao:
            _bot_enviar_mensagem(chat_id, "⚠️ Sessão expirada. Use <code>/monitorar</code> novamente.", reply_to_message_id=msg_id)
            return True
        valor = _parse_valor_monitorado(texto)
        if valor is None:
            _bot_enviar_mensagem(chat_id, "❌ Valor inválido. Digite apenas o número, ex: <code>199,90</code>.", reply_to_message_id=msg_id)
            _pedir_valor_exato(chat_id, token, reply_to_message_id=msg_id)
            return True
        alerta = _adicionar_alerta_de_sessao(sessao, "valor_exato", valor, chat_id=chat_id)
        with MONITOR_SESSOES_LOCK:
            MONITOR_SESSOES.pop(token, None)
        _bot_enviar_mensagem(chat_id, _texto_confirmacao_monitoramento(alerta), reply_to_message_id=msg_id)
        return True
    if dados.get("acao") == "novo_filtro":
        texto_limpo = re.sub(r"(?i)^\s*bloquear\s+", "", str(texto or "")).strip()
        resposta = _aplicar_texto_filtro(texto_limpo, chat_id=escopo)
        _bot_enviar_mensagem(chat_id, resposta, reply_to_message_id=msg_id)
        _enviar_painel_atualizado(chat_id, escopo_chat=escopo)
        return True
    if dados.get("acao") == "edit_trava":
        termo_trava = str(dados.get("termo") or "").strip()
        bruto_trava = str(texto or "").strip()
        low_trava = normalizar(bruto_trava)
        if low_trava in ("bug", "so bug", "só bug"):
            _definir_trava_so_bug(termo_trava, chat_id=escopo)
            _bot_enviar_mensagem(chat_id, f"🚨 <b>{html.escape(termo_trava)}</b> definido como Só Bug.", reply_to_message_id=msg_id)
        elif low_trava in ("liberar", "liberado", "override"):
            _criar_filtro_por_modo("liberar", termo_trava, None, chat_id=escopo)
            _bot_enviar_mensagem(chat_id, f"✅ <b>{html.escape(termo_trava)}</b> liberado.", reply_to_message_id=msg_id)
        elif low_trava in ("total", "bloquear", "bloqueado"):
            _criar_filtro_por_modo("total", termo_trava, None, chat_id=escopo)
            _bot_enviar_mensagem(chat_id, f"⛔ <b>{html.escape(termo_trava)}</b> bloqueado em qualquer preço.", reply_to_message_id=msg_id)
        elif re.fullmatch(r"(?:at[eé]\s*)?(?:r\$\s*)?\d+(?:[.,]\d{1,2})?", low_trava):
            val_num = _parse_valor_monitorado(bruto_trava)
            if val_num is not None:
                _criar_filtro_por_modo("ate", termo_trava, val_num, chat_id=escopo)
                _bot_enviar_mensagem(chat_id, f"🚫 <b>{html.escape(termo_trava)}</b> bloqueado até R$ {_valor_formatado_simples(val_num)}.", reply_to_message_id=msg_id)
            else:
                _bot_enviar_mensagem(chat_id, "❌ Valor inválido.", reply_to_message_id=msg_id)
        else:
            ok, resposta = _editar_filtro_painel_por_fid(chat_id, _fid_filtro(termo_trava), bruto_trava)
            if not ok:
                resposta = _aplicar_texto_filtro(f"{termo_trava} {bruto_trava}", chat_id=escopo)
            _bot_enviar_mensagem(chat_id, resposta, reply_to_message_id=msg_id)
        texto_aba, teclado_aba = _montar_aba_travas_bloqueios(escopo)
        _bot_enviar_mensagem(chat_id, texto_aba, reply_markup=teclado_aba)
        return True
    if dados.get("acao") == "edit_filtro":
        ok, resposta = _editar_filtro_painel_por_fid(chat_id, dados.get("fid"), texto)
        _bot_enviar_mensagem(chat_id, resposta, reply_to_message_id=msg_id)
        if ok:
            _enviar_painel_atualizado(chat_id, escopo_chat=escopo)
        return True
    if dados.get("acao") == "edit_alerta":
        ok, resposta = _editar_alerta_painel(chat_id, dados.get("alerta_id"), texto)
        _bot_enviar_mensagem(chat_id, resposta, reply_to_message_id=msg_id)
        if ok:
            _enviar_painel_atualizado(chat_id, escopo_chat=escopo)
        return True
    return False


def processar_callback_query(callback):
    cb_id = callback.get("id")
    if cb_id:
        chave_cb = str(cb_id)
        with _CALLBACK_IDS_LOCK:
            if chave_cb in _CALLBACK_IDS_SET:
                log.info("Callback duplicado ignorado (callback_query.id=%s).", chave_cb)
                return
            _CALLBACK_IDS_SET.add(chave_cb)
            _CALLBACK_IDS_PROCESSADOS.append(chave_cb)
            while len(_CALLBACK_IDS_PROCESSADOS) > 2800:
                antigo = _CALLBACK_IDS_PROCESSADOS.popleft()
                _CALLBACK_IDS_SET.discard(antigo)
        _bot_api("answerCallbackQuery", {"callback_query_id": cb_id, "text": ""}, timeout=3)
    data = str(callback.get("data") or "")
    msg = callback.get("message") or {}
    chat = msg.get("chat") or {}
    from_user = callback.get("from") or {}
    chat_id = str(chat.get("id") or from_user.get("id") or "")
    message_id = msg.get("message_id")

    def responder(texto="", destaque=False):
        t = str(texto or "").strip()
        if not t or not chat_id:
            return
        critico = destaque or t.startswith(("❌", "⚠️", "⛔")) or any(
            p in t for p in (
                "desatualizado", "não encontrado", "inválid", "desconhecida", "Nada mudou",
                "Sessão expirada", "outro chat", "Outro chat", "não está autorizado",
                "Não foi possível",
            )
        )
        if critico:
            _bot_enviar_mensagem(chat_id, t[:4096])

    if not chat_id:
        responder("❌ Chat inválido.")
        return
    if from_user and not _comando_autorizado(chat_id, user_id=from_user.get("id")):
        responder("⛔ Este grupo não está autorizado.")
        return
    escopo = _escopo_chat_id(chat_id)

    if data.startswith("tog_dyn:"):
        fid = data.split(":", 1)[1]
        ok, toast = _alternar_filtro_painel(chat_id, fid)
        responder(toast if ok else "Painel desatualizado. Use /comandos novamente.")
        if ok:
            _enviar_painel_atualizado(chat_id, message_id=message_id, escopo_chat=escopo)
        return
    if data.startswith("del_dyn:"):
        fid = data.split(":", 1)[1]
        removeu = _remover_filtro_painel(chat_id, fid)
        responder("🗑️ Filtro removido." if removeu else "Filtro não encontrado.")
        if removeu:
            _enviar_painel_atualizado(chat_id, message_id=message_id, escopo_chat=escopo)
        return
    if data.startswith("edit_dyn:"):
        fid = data.split(":", 1)[1]
        item = _buscar_item_painel_por_fid(chat_id, fid)
        if not item:
            responder("Painel desatualizado. Use /comandos novamente.")
            return
        _enviar_force_reply(
            chat_id,
            f"✏️ Editando <b>{html.escape(item['termo'])}</b> (Atual: {html.escape(item['label'])}).\n"
            "Envie:\n"
            "• Um valor (ex: <code>200</code> ou <code>ate 200</code>) para liberar até R$ 200 e bloquear acima disso\n"
            "• <code>bug</code> para Só Quando For Bug\n"
            "• <code>total</code> para Bloqueio Total\n"
            "• <code>liberar</code> para remover",
            "Ex: 200, bug, total ou liberar",
            {"acao": "edit_filtro", "fid": fid},
            reply_to_message_id=message_id,
        )
        responder("✏️ Envie o novo valor/faixa na resposta.")
        return
    if data.startswith("info_alerta:"):
        aid = data.split(":", 1)[1]
        alertas = _montar_itens_alertas_painel(escopo)
        alerta = next((a for a in alertas if str(a.get("aid")) == str(aid)), None)
        responder(
            (f"🔔 {alerta['termo']} | Alvo: {alerta['alvo']}" if alerta else "❌ Alerta não encontrado."),
            destaque=True,
        )
        return
    if data.startswith("edit_alerta:"):
        aid = data.split(":", 1)[1]
        _enviar_force_reply(
            chat_id,
            "✏️ <b>Editar alerta</b>\nDigite o novo preço alvo (ex: <code>250</code>) ou <code>bug</code> para ⚡ Só BUG.",
            "Ex: 250 ou bug",
            {"acao": "edit_alerta", "alerta_id": aid},
            reply_to_message_id=message_id,
        )
        responder("✏️ Envie o novo alvo na resposta.")
        return
    if data.startswith("del_alerta:"):
        aid = data.split(":", 1)[1]
        removeu = _remover_alerta_painel(chat_id, aid)
        responder("🗑️ Alerta removido." if removeu else "Alerta não encontrado.")
        if removeu:
            _enviar_painel_atualizado(chat_id, message_id=message_id, escopo_chat=escopo)
        return
    if data == "pesquisar_bugs_agora":
        _iniciar_pesquisa_bugs_em_thread(chat_id, escopo_chat=escopo, callback_data=data)
        return
    if data == "painel_varredura_agora":
        _iniciar_pesquisa_bugs_em_thread(chat_id, escopo_chat=escopo, callback_data=data)
        return
    if data == "novo_filtro_menu":
        _mostrar_menu_novo_filtro(chat_id, reply_to_message_id=message_id)
        return
    if data == "abrir_travas_bloqueios":
        try:
            texto_aba, teclado_aba = _montar_aba_travas_bloqueios(escopo)
            editado = False
            if message_id:
                editado = _editar_mensagem_painel(chat_id, message_id, texto_aba, teclado_aba)
            if not editado:
                _bot_enviar_mensagem(chat_id, texto_aba, reply_markup=teclado_aba)
        except Exception as e:
            log.exception("Falha ao abrir Travas & Bloqueios: %s", e)
            responder("❌ Não foi possível abrir Travas & Bloqueios. Use /comandos novamente.", destaque=True)
        return
    if data == "voltar_painel_comandos":
        _enviar_painel_atualizado(chat_id, message_id=message_id, escopo_chat=escopo)
        return
    if data.startswith("edit_trava:"):
        try:
            payload_trava = data.split(":", 1)[1]
            if payload_trava.isdigit():
                item_trava = _item_trava_por_indice(chat_id, payload_trava)
                if not item_trava:
                    responder("Painel desatualizado. Use /comandos novamente.", destaque=True)
                    return
                origem_trava = str(item_trava.get("origem") or "")
                if origem_trava == "dyn":
                    pendente = {"acao": "edit_filtro", "fid": item_trava.get("id")}
                elif origem_trava == "alerta_bug":
                    pendente = {"acao": "edit_alerta", "alerta_id": item_trava.get("id")}
                else:
                    pendente = {"acao": "edit_trava", "termo": item_trava.get("termo")}
                termo_trava = str(item_trava.get("termo") or "")
                _enviar_force_reply(
                    chat_id,
                    f"✏️ Editando <b>{html.escape(termo_trava.title())}</b> (Atual: {html.escape(str(item_trava.get('regra') or 'Só Bug'))}).\n"
                    "Envie:\n"
                    "• Um valor (ex: <code>200</code> ou <code>ate 200</code>) para liberar até R$ 200 e bloquear acima disso\n"
                    "• <code>bug</code> para Só Quando For Bug\n"
                    "• <code>total</code> para Bloqueio Total\n"
                    "• <code>liberar</code> para remover",
                    "Ex: 200, bug, total ou liberar",
                    pendente,
                    reply_to_message_id=message_id,
                )
                return
            termo_trava = payload_trava
            _enviar_force_reply(
                chat_id,
                f"✏️ Editando <b>{html.escape(termo_trava.title())}</b> (Atual: Só Bug).\n"
                "Envie:\n"
                "• Um valor (ex: <code>200</code> ou <code>ate 200</code>) para liberar até R$ 200 e bloquear acima disso\n"
                "• <code>bug</code> para Só Quando For Bug\n"
                "• <code>total</code> para Bloqueio Total\n"
                "• <code>liberar</code> para remover",
                "Ex: 200, bug, total ou liberar",
                {"acao": "edit_trava", "termo": termo_trava},
                reply_to_message_id=message_id,
            )
        except Exception as e:
            log.exception("Falha ao editar trava: %s", e)
            responder("❌ Não foi possível editar a trava. Use /comandos novamente.", destaque=True)
        return
    if data.startswith("del_trava:"):
        try:
            payload_trava = data.split(":", 1)[1]
            if payload_trava.isdigit():
                item_trava = _item_trava_por_indice(chat_id, payload_trava)
                if not item_trava:
                    responder("Painel desatualizado. Use /comandos novamente.", destaque=True)
                    return
                origem_trava = str(item_trava.get("origem") or "")
                if origem_trava == "dyn":
                    _remover_filtro_painel(chat_id, item_trava.get("id"))
                elif origem_trava == "alerta_bug":
                    _remover_alerta_painel(chat_id, item_trava.get("id"))
                else:
                    _criar_filtro_por_modo("liberar", item_trava.get("termo"), None, chat_id=escopo)
            else:
                _criar_filtro_por_modo("liberar", payload_trava, None, chat_id=escopo)
            texto_aba, teclado_aba = _montar_aba_travas_bloqueios(escopo)
            editado = False
            if message_id:
                editado = _editar_mensagem_painel(chat_id, message_id, texto_aba, teclado_aba)
            if not editado:
                _bot_enviar_mensagem(chat_id, texto_aba, reply_markup=teclado_aba)
        except Exception as e:
            log.exception("Falha ao remover trava: %s", e)
            responder("❌ Não foi possível remover a trava. Use /comandos novamente.", destaque=True)
        return
    if data == "novo_filtro_bloqueios":
        _iniciar_novo_filtro_bloqueios(chat_id, reply_to_message_id=message_id)
        return
    if data == "novo_filtro_bloqueio":
        _iniciar_novo_filtro_bloqueio(chat_id, reply_to_message_id=message_id)
        return
    if data == "novo_filtro_bloqueio_total":
        _iniciar_novo_filtro_bloqueio_total(chat_id, reply_to_message_id=message_id)
        return
    if data == "novo_filtro_monitorar":
        _enviar_prompt_monitorar(chat_id, reply_to_message_id=message_id)
        return
    if data == "novo_filtro_so_bug":
        _iniciar_novo_filtro_so_bug(chat_id, reply_to_message_id=message_id)
        return
    if data == "limpar_todos_filtros":
        _limpar_filtros_escopo(escopo)
        _enviar_painel_atualizado(chat_id, message_id=message_id, escopo_chat=escopo)
        return

    if data.startswith("cmd:"):
        partes = data.split(":")
        if len(partes) == 3:
            try:
                indice = int(partes[2])
            except (TypeError, ValueError):
                responder("Ação inválida.")
                return
            descritores = _montar_itens_filtros_painel(escopo) + _montar_itens_alertas_painel(escopo)
            if 0 <= indice < len(descritores):
                aplicou = _aplicar_acao_painel(chat_id, escopo, descritores[indice], partes[1])
                responder("Atualizado." if aplicou else "Nada mudou.")
                _enviar_painel_atualizado(chat_id, message_id=message_id, escopo_chat=escopo)
                return
        responder("Painel desatualizado. Use /comandos novamente.")
        return

    if not data.startswith("mon:"):
        responder("Ação desconhecida.")
        return
    partes = data.split(":")
    if len(partes) < 3:
        responder("Ação inválida.")
        return
    acao, token = partes[1], partes[2]
    sessao = _obter_sessao_monitoramento(token)
    sessao_chat = _normalizar_chat_id((sessao or {}).get("chat_id"))
    if sessao_chat and _normalizar_chat_id(chat_id) != sessao_chat:
        responder("Esta sessão pertence a outro chat.")
        return
    if acao == "cancelar":
        with MONITOR_SESSOES_LOCK:
            MONITOR_SESSOES.pop(token, None)
        responder("Cancelado.")
        if message_id:
            _bot_api("editMessageReplyMarkup", {
                "chat_id": chat_id, "message_id": message_id,
                "reply_markup": {"inline_keyboard": []},
            }, timeout=10)
        return
    if not sessao:
        responder("Sessão expirada. Use /monitorar novamente.")
        return
    if acao == "exato":
        res = _pedir_valor_exato(chat_id, token, reply_to_message_id=message_id)
        responder("Digite o valor exato." if res else "Não foi possível abrir o campo de valor.")
        return
    usuario_msg = from_user.get("id")
    if acao == "bug":
        alerta = _adicionar_alerta_de_sessao(sessao, "apenas_bug", "BUG", chat_id=chat_id, usuario_id=usuario_msg)
        with MONITOR_SESSOES_LOCK:
            MONITOR_SESSOES.pop(token, None)
        responder("✅ Monitoramento apenas BUG ativado.")
        if message_id:
            _bot_api("editMessageReplyMarkup", {
                "chat_id": chat_id, "message_id": message_id,
                "reply_markup": {"inline_keyboard": []},
            }, timeout=10)
        _bot_enviar_mensagem(chat_id, _texto_confirmacao_monitoramento(alerta))
        return
    mapa = {
        "menor": ("menor_preco", float(sessao.get("preco_menor") or 0)),
        "menos5": ("menos_5", round(float(sessao.get("preco_menor") or 0) * 0.95, 2)),
        "menos10": ("menos_10", round(float(sessao.get("preco_menor") or 0) * 0.90, 2)),
    }
    if acao not in mapa:
        responder("Ação inválida.")
        return
    tipo, alvo = mapa[acao]
    alerta = _adicionar_alerta_de_sessao(sessao, tipo, alvo, chat_id=chat_id, usuario_id=usuario_msg)
    with MONITOR_SESSOES_LOCK:
        MONITOR_SESSOES.pop(token, None)
    responder(f"✅ Monitoramento ativado: {formatar_preco(alvo)}")
    if message_id:
        _bot_api("editMessageReplyMarkup", {
            "chat_id": chat_id, "message_id": message_id,
            "reply_markup": {"inline_keyboard": []},
        }, timeout=10)
    _bot_enviar_mensagem(chat_id, _texto_confirmacao_monitoramento(alerta))


_PAINEL_COMANDOS_CONHECIDOS = {
    "status", "varredura", "comandos", "filtros", "lista", "painel", "monitorar",
    "monitorando", "cancelar", "bloquear", "liberar", "desbloquear",
    "ativar_grupo", "desativar_grupo", "start", "ajuda", "help",
}


def processar_update_telegram(update):
    if not isinstance(update, dict):
        return
    if update.get("callback_query"):
        processar_callback_query(update.get("callback_query") or {})
        return
    msg = update.get("message")
    if not isinstance(msg, dict):
        return
    chat = msg.get("chat") or {}
    chat_id = str(chat.get("id") or "")
    texto = str(msg.get("text") or msg.get("caption") or "").strip()
    if not chat_id or not texto:
        return
    reply = msg.get("reply_to_message") or {}
    reply_to_id = reply.get("message_id") if isinstance(reply, dict) else None
    from_user = msg.get("from") or {}
    user_id = from_user.get("id") if isinstance(from_user, dict) else None
    cmd, _ = _extrair_comando_bot(texto)
    eh_comando = bool(cmd) and (cmd in _PAINEL_COMANDOS_CONHECIDOS or texto.startswith("/"))
    if not eh_comando:
        processar_resposta_pendente(chat_id, reply_to_id, texto, msg)
        return
    if not _comando_autorizado(chat_id, user_id=user_id):
        return
    processar_comando_texto(chat_id, texto, message_id=msg.get("message_id"), user_id=user_id)


def _alertas_para_verificacao():
    with FILTROS_LOCK:
        escopos = [(None, [dict(a) for a in (FILTROS_DINAMICOS.get("alertas_monitorados") or []) if isinstance(a, dict) and a.get("ativo", True)])]
        grupos = FILTROS_DINAMICOS.get("grupos") if isinstance(FILTROS_DINAMICOS.get("grupos"), dict) else {}
        for gid in _chats_grupos_ativos():
            cfg = grupos.get(gid)
            if not isinstance(cfg, dict):
                continue
            alertas_grupo = [dict(a) for a in (cfg.get("alertas_monitorados") or []) if isinstance(a, dict) and a.get("ativo", True)]
            if alertas_grupo:
                escopos.append((gid, alertas_grupo))
    return escopos


def _candidato_alerta_para_destino(termo, alerta, escopo_chat, chat_destino, apenas_bug, alvo, agora, cooldown):
    resultados = buscar_ofertas_monitoradas(termo)
    ordenados = sorted(
        (dict(r) for r in (resultados or []) if isinstance(r, dict)),
        key=lambda x: (float(x.get("preco") or 0), str(x.get("titulo") or "")),
    )
    vouchers = _normalizar_chat_id(chat_id_notebooks_vip())
    destino_norm = _normalizar_chat_id(chat_destino)
    ref = alerta.get("preco_referencia")
    ultimo_ts = float(alerta.get("ultimo_alerta_ts") or 0)
    ultimo_preco = alerta.get("ultimo_preco_alertado")
    dentro_cooldown = (agora - ultimo_ts) < cooldown

    for item in ordenados:
        preco = float(item.get("preco") or 0)
        if not apenas_bug and preco > round(alvo * 1.02, 2) + 1e-9:
            break
        titulo = str(item.get("titulo") or alerta.get("titulo") or termo)
        link = str(item.get("link") or "").strip()
        if not link:
            continue
        link_envio = _limpar_link_para_envio(link, origem=f"Monitoramento {item.get('origem') or ''}".strip())
        if not link_envio or not _eh_link_produto_direto(link_envio):
            continue
        if eh_notebook_vip(titulo) and destino_norm != vouchers:
            continue
        if alerta.get("tipo") == "menor_preco":
            if ref is not None and preco >= float(ref) - 0.005:
                continue
        if dentro_cooldown and (ultimo_preco is None or preco >= float(ultimo_preco) - 0.005):
            continue
        escopo_avaliacao = None if eh_notebook_vip(titulo) else escopo_chat
        ok, _, _, tipo = avaliar_oferta(titulo, preco=preco, chat_id=escopo_avaliacao)
        if apenas_bug and (not ok or tipo != "bug"):
            continue
        candidato = dict(item)
        candidato["titulo"] = titulo
        candidato["link"] = link_envio
        candidato["preco"] = preco
        candidato["tipo_alerta"] = "bug" if apenas_bug else (tipo if ok else None)
        return candidato
    return None


def verificar_alertas_monitorados():
    enviados = 0
    agora = time.time()
    cooldown = 6 * 60 * 60
    for escopo_chat, alertas in _alertas_para_verificacao():
        for alerta in alertas:
            try:
                termo = str(alerta.get("termo") or "").strip()
                if not termo:
                    continue
                chat_destino = str(alerta.get("chat_id") or "").strip()
                if not chat_destino:
                    continue
                if escopo_chat and _normalizar_chat_id(chat_destino) != escopo_chat:
                    continue
                apenas_bug = _alerta_apenas_bug(alerta)
                if apenas_bug:
                    alvo = 0.0
                else:
                    alvo = float(alerta.get("preco_alvo"))
                melhor = _candidato_alerta_para_destino(
                    termo, alerta, escopo_chat, chat_destino, apenas_bug, alvo, agora, cooldown,
                )
                if not melhor:
                    continue
                preco = float(melhor.get("preco") or 0)
                titulo = str(melhor.get("titulo") or alerta.get("titulo") or termo)
                link = str(melhor.get("link") or "")
                origem = str(melhor.get("origem") or alerta.get("origem") or "Oferta")
                alerta_msg = montar_alerta(
                    titulo, link, preco, origem, tipo=melhor.get("tipo_alerta"),
                    canal=f"Fonte: {origem}", preco_antigo=alerta.get("preco_referencia"),
                )
                if enviar_telegram(
                    caption=alerta_msg,
                    origem="Monitoramento",
                    foto=melhor.get("foto"),
                    chat_id=chat_destino,
                    msg_date=None,
                    canal=f"Fonte: {origem}",
                    titulo=titulo,
                    link=link,
                    preco=preco,
                    tipo=melhor.get("tipo_alerta"),
                ):
                    enviados += 1
                    _atualizar_alerta_monitorado(
                        alerta.get("id"),
                        chat_id=escopo_chat,
                        ultimo_alerta_ts=agora,
                        ultimo_preco_alertado=preco,
                        preco_menor=preco,
                        ultimo_titulo=titulo,
                        ultimo_link=link,
                    )
                    log.info("Alerta de monitoramento enviado (%s) para chat %s a R$ %.2f", termo, chat_destino, preco)
            except Exception as e:
                log.debug("Erro verificando monitoramento %s: %s", alerta.get("id"), e)
    return enviados


def motor_alertas_monitorados():
    log.info("Motor de alertas monitorados ATIVO (poll 60s).")
    time.sleep(10)
    while True:
        try:
            verificar_alertas_monitorados()
        except Exception as e:
            log.error("Erro no motor de alertas monitorados: %s", e)
        time.sleep(60)


def motor_comandos_telegram():
    token = _token_bot_telegram()
    if not token:
        log.warning("Motor de comandos Telegram desativado: TELEGRAM_TOKEN vazio.")
        return
    try:
        _sincronizar_filtros_ao_iniciar()
    except Exception as e:
        log.warning("Falha ao sincronizar filtros no boot: %s", e)
    _BACKUP_AUTOMATICO_ATIVO.set()
    log.info("Motor de comandos Telegram ATIVO (Bot API getUpdates).")
    offset = 0
    while True:
        try:
            updates = _bot_api(
                "getUpdates",
                {"offset": offset, "timeout": 25, "allowed_updates": ["message", "callback_query"]},
                timeout=35,
            )
            if isinstance(updates, list):
                for update in updates:
                    if not isinstance(update, dict):
                        continue
                    try:
                        offset = max(offset, int(update.get("update_id") or 0) + 1)
                    except (TypeError, ValueError):
                        pass
                    try:
                        processar_update_telegram(update)
                    except Exception as e:
                        log.error("Erro processando update Telegram: %s", e)
            else:
                time.sleep(5)
        except Exception as e:
            log.error("Erro no motor de comandos Telegram: %s", e)
            time.sleep(5)


# --------------------- BOOT ---------------------

def iniciar_motores():
    global _KEEPALIVE_THREAD_INICIADA
    log.info("[BOOT] iniciar_motores %s: subindo ciclo 8s, canais Telegram, portais e keepalive.", BOT_VERSION)
    # Carrega/sincroniza travas ANTES de ligar listener/varredura (nunca processar oferta sem travas)
    try:
        _sincronizar_filtros_ao_iniciar()
    except Exception as e:
        log.warning("Falha ao sincronizar filtros antes de iniciar motores: %s", e)
    try:
        if not _filtros_tem_conteudo_relevante(FILTROS_DINAMICOS):
            # tenta restaurar do backup local REATOR se ainda vazio
            caminho_backup = BASE_DIR.parent / "REATOR" / "filtros_ativos_backup.json"
            if caminho_backup.exists():
                bruto_bkp = json.loads(caminho_backup.read_text(encoding="utf-8") or "{}")
                norm_bkp = _normalizar_filtros_dinamicos(bruto_bkp)
                if _filtros_tem_conteudo_relevante(norm_bkp):
                    with FILTROS_LOCK:
                        FILTROS_DINAMICOS.clear()
                        FILTROS_DINAMICOS.update(norm_bkp)
                    log.info("Travas restauradas do backup local REATOR antes de iniciar motores.")
    except Exception as e:
        log.warning("Falha ao restaurar backup local de travas no boot: %s", e)
    api_id = os.getenv("API_ID", "").strip()
    api_hash = os.getenv("API_HASH", "").strip()
    session_str = os.getenv("TELETHON_SESSION", "").strip()
    telethon_ativo = bool(api_id and api_hash and session_str)

    threads_reg = {}

    def _iniciar_thread_supervisionada(nome, target):
        t = threading.Thread(target=target, name=nome, daemon=True)
        t.start()
        threads_reg[nome] = (t, target)
        return t

    def _supervisor_threads_24h():
        while True:
            try:
                time.sleep(30)
                for nome, (thr, target) in list(threads_reg.items()):
                    if thr is None or not thr.is_alive():
                        log.warning("[WATCHDOG 24H THREAD] Reiniciando thread morta: %s", nome)
                        try:
                            nt = threading.Thread(target=target, name=nome, daemon=True)
                            nt.start()
                            threads_reg[nome] = (nt, target)
                        except Exception as e_th:
                            log.error("[WATCHDOG 24H THREAD] Falha reiniciando %s: %s", nome, e_th)
            except Exception as e_sup:
                log.error("[WATCHDOG 24H THREAD] Erro no supervisor: %s", e_sup)
                time.sleep(5)

    if not telethon_ativo:
        with _KEEPALIVE_LOCK:
            if not _KEEPALIVE_THREAD_INICIADA:
                _KEEPALIVE_THREAD_INICIADA = True
                _iniciar_thread_supervisionada("keepalive-render", motor_keepalive_render)
        _iniciar_thread_supervisionada("motor-mercadolivre", motor_mercadolivre)
    else:
        log.info("Keep-alive Render assincrono ativo no loop Telethon (thread sincrona nao duplicada).")

    # Ciclo continuo v7.1-TURBO: roda em thread propria, independente do Telethon.
    _iniciar_thread_supervisionada("motor-ciclo-v6", motor_pelando_promobit)

    # Monitoramento publico t.me/s: mantido SEMPRE ativo para garantir que os
    # canais continuem sendo varridos mesmo sem cliente Telethon implementado.
    _iniciar_thread_supervisionada("motor-tg-web", motor_telegram_web)
    if telethon_ativo:
        log.info("Telethon configurado: fallback web t.me/s mantido ativo para nao congelar o monitoramento.")
    else:
        log.info("Motor Telegram Web habilitado (fallback, sem Telethon ativo).")

    async def _ciclo_reconexao_telethon():
        # Garante que o cliente Telethon (quando existir) reconecte sozinho,
        # sem nunca travar a thread: cada tentativa tem limite de 15s.
        with _TELETHON_RUNTIME_LOCK:
            client = _TELETHON_RUNTIME.get("client")
        if client is None:
            return
        try:
            conectado = False
            try:
                conectado = bool(client.is_connected())
            except Exception:
                conectado = False
            if not conectado:
                await asyncio.wait_for(client.connect(), timeout=15.0)
                _definir_status_telethon("conectado")
                log.info("[TELETHON] Cliente reconectado automaticamente.")
        except Exception as e:
            _definir_status_telethon("reconectando")
            log.warning("[TELETHON] Falha ao reconectar (nova tentativa em 20s): %s", e)

    def run_tg():
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        while True:
            try:
                loop.run_until_complete(_ciclo_reconexao_telethon())
            except Exception as e:
                log.error("Thread Telegram MTProto: %s (retomando em 20s)", e)
            time.sleep(20)

    _iniciar_thread_supervisionada("motor-telegram", run_tg)
    if os.getenv("TELEGRAM_TOKEN", "").strip():
        _iniciar_thread_supervisionada("motor-comandos-bot", motor_comandos_telegram)
        _iniciar_thread_supervisionada("motor-alertas-monitorados", motor_alertas_monitorados)

    _iniciar_thread_supervisionada("watchdog-pesquisa-24h-threads", _supervisor_threads_24h)
    log.info("Motores %s iniciados (ciclo 8s + keepalive + TG MTProto + painel + watchdog 24h).", BOT_VERSION)


if __name__ == "__main__":
    try:
        iniciar_motores()
        port = int(os.getenv("PORT", "8080"))
        app.run(host="0.0.0.0", port=port, debug=False, use_reloader=False)
    except Exception as e:
        log.error("Falha fatal no boot: %s", e)
        while True:
            time.sleep(60)




