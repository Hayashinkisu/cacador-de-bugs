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
import atexit
import collections
import concurrent.futures
import contextlib
import gc
from functools import lru_cache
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

BOT_VERSION = "v11.23"
_FOTO_FALHA_MAX = 300
_FOTO_NATIVA_TIMEOUT = 3.5
_RETRY_LEVE_TIMEOUT_SEGUNDOS = 4.0
_RETRY_LEVE_PAUSA_SEGUNDOS = 0.6
_MOTIVOS_BLOQUEIO_RAPIDO_SEM_PRECO = {
    "acessorio_hardware_proibido",
    "bloqueio_vitrine",
    "nao_produto",
    "sem_nome_produto",
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("cacador-de-bugs")
log.info(f"Bot {BOT_VERSION} iniciado - servico Render ativo")


def _timeout_http(timeout=None, padrao=2.0):
    if isinstance(timeout, tuple):
        return timeout
    try:
        limite = float(timeout if timeout is not None else padrao)
    except (TypeError, ValueError):
        limite = padrao
    if limite <= 0:
        limite = padrao
    return (min(1.5, limite), min(limite, 2.0))

app = Flask(__name__)


class _IndexedEnviadosDict(dict):
    """Dict de dedup com indices em RAM sincronizados automaticamente."""

    def __init__(self, *args, **kwargs):
        super().__init__()
        self._idx = None
        if args or kwargs:
            self.update(*args, **kwargs)

    def __setitem__(self, chave, info):
        if dict.__contains__(self, chave):
            _dedup_idx_remover(self, chave, dict.__getitem__(self, chave))
        dict.__setitem__(self, chave, info)
        _dedup_idx_adicionar(self, chave, info)

    def __delitem__(self, chave):
        info = dict.__getitem__(self, chave)
        _dedup_idx_remover(self, chave, info)
        dict.__delitem__(self, chave)

    def pop(self, chave, *args):
        if dict.__contains__(self, chave):
            _dedup_idx_remover(self, chave, dict.__getitem__(self, chave))
        return dict.pop(self, chave, *args)

    def clear(self):
        dict.clear(self)
        self._idx = None

    def update(self, *args, **kwargs):
        for chave, info in dict(*args, **kwargs).items():
            self[chave] = info

    def setdefault(self, chave, default=None):
        if dict.__contains__(self, chave):
            return dict.__getitem__(self, chave)
        self[chave] = default
        return default

    def reindexar(self, chave, info_antiga):
        _dedup_idx_remover(self, chave, info_antiga)
        if dict.__contains__(self, chave):
            _dedup_idx_adicionar(self, chave, dict.__getitem__(self, chave))


ENVIADOS = set()
ENVIADOS_LOCK = threading.Lock()
ALERTADOS_PATH = BASE_DIR / "alertados.json"

PRODUTOS_PATH = BASE_DIR / "produtos_enviados.json"
HISTORICO_ENVIADOS_PATH = BASE_DIR / "historico_enviados.json"
HISTORICO_PRECOS_PATH = BASE_DIR / "historico_precos.json"
HISTORICO_PRECOS = {}
_HISTORICO_PRECOS_LOCK = threading.RLock()
HISTORICO_PRECOS_MAX = 4000
_HISTORICO_MEM = None
_HISTORICO_MEM_LOCK = threading.RLock()
ENVIADOS_HOJE_PATH = BASE_DIR / "enviados_hoje.json"
_PERSIST_LOCK = threading.RLock()
_PERSIST_IO_LOCK = threading.RLock()
_PERSIST_TIMER = None
_PERSIST_PEND = {"dedup": 0, "produtos": 0, "historico": 0}
_PERSIST_SNAPSHOT_PRODUTOS = None
_PERSIST_INTERVALO_SEG = 5.0
_PERSIST_MAX_OPS = 5
ENVIADOS_HOJE_UNICO = _IndexedEnviadosDict()
_ENVIADOS_HOJE = ENVIADOS_HOJE_UNICO
_COLA_SEGURA_RAM = {}
_COLA_SEGURA_RAM_MAX = 300
_COLA_SEGURA_RAM_TTL = 300  # segundos, aprox. 5 min


class _LockGlobalUnico:
    def __init__(self):
        self._rlock = threading.RLock()

    def __enter__(self):
        self._rlock.acquire()
        return self

    def __exit__(self, exc_type, exc, tb):
        self._rlock.release()
        return False

    async def __aenter__(self):
        self._rlock.acquire()
        return self

    async def __aexit__(self, exc_type, exc, tb):
        self._rlock.release()
        return False

    def acquire(self, blocking=True, timeout=-1):
        if blocking and timeout is not None and timeout >= 0:
            return self._rlock.acquire(True, timeout)
        return self._rlock.acquire(blocking)

    def release(self):
        self._rlock.release()

    def locked(self):
        try:
            return self._rlock._is_owned()
        except Exception:
            return False


LOCK_ENVIO_GLOBAL = _LockGlobalUnico()
_ENVIADOS_HOJE_FILE_LOCK = threading.Lock()
_ULTIMO_ENVIO_TG_TS = [0.0]
_RATE_LIMIT_ENVIO_SEGUNDOS = 0.8
_ENVIO_INTERVALO_MINIMO_SEGUNDOS = 1.2
_ENVIO_RATE_LOCK = threading.Lock()
_ENVIO_SEMAFORO = threading.Semaphore(4)
_ENRIQUECIMENTO_SEMAFORO = threading.Semaphore(4)
_ENRIQUECIMENTO_TIMEOUT_SEGUNDOS = 3.2
_RETRY_AFTER_ATE = [0.0]
_FILA_ENVIO_SEQ = [0]
_FILA_ENVIO_WORKER_LOOP = [None]
_WORKER_FILA_ENVIO_ATIVO = [False]
SEMAFORO_TELETHON = asyncio.Semaphore(8)
SEMAFORO_SCRAPERS = asyncio.Semaphore(4)
FILA_ENVIO = asyncio.PriorityQueue()
PRODUTOS_ENVIADOS = {}
PRODUTOS_LOCK = threading.Lock()
_HISTORICO_LOCK = threading.Lock()
_J_HISTORICO_LOCK = _HISTORICO_LOCK
BOOT_TIME = datetime.now(timezone.utc)  # Timestamp exato de inicializacao do servidor
MAX_IDADE_MENSAGEM_SEGUNDOS = 10 * 60  # Descarta mensagens com mais de 10 minutos
TERMOS_CANAIS_BANIDOS = ("economister",)
_TZ_BR = ZoneInfo("America/Sao_Paulo")
_ENVIADOS_DIA = datetime.now(_TZ_BR).strftime("%Y-%m-%d")  # Inicializado no import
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


def _normalizar_chave_canal_tg(valor):
    s = unicodedata.normalize("NFKD", str(valor or "").strip().lower())
    s = "".join(c for c in s if not unicodedata.combining(c))
    s = re.sub(r"https?://t\.me/(?:s/)?", "", s)
    s = s.replace("@", "")
    return re.sub(r"[^a-z0-9]", "", s)


def _info_canal_notebooks_obrigatorio(valor):
    chave = _normalizar_chave_canal_tg(valor)
    if not chave:
        return None
    for info in CANAIS_NOTEBOOKS_OBRIGATORIOS:
        aliases = {
            _normalizar_chave_canal_tg(info.get("titulo")),
            _normalizar_chave_canal_tg(info.get("username")),
            str(info.get("id") or ""),
        }
        if chave in aliases:
            return info
    return None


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
CANAIS_NOTEBOOKS_OBRIGATORIOS = (
    {"titulo": "JP TECH OFERTAS GERAIS", "username": "jptechofertasgerais", "id": 1524651263},
    {"titulo": "Leed Promoções", "username": "leedpromocoes", "id": 2265351121},
    {"titulo": "JP TECH OFERTAS - (NOTEBOOKS)", "username": "jptechnotebooks", "id": 2342314894},
)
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
_RUNTIME_METRICS_LOCK = threading.Lock()
_RUNTIME_METRICS = {
    "watchdog_reinicios": 0,
    "ultimo_reinicio_watchdog": "",
    "flood_telethon": 0,
    "retry_after": 0,
    "keepalive_ultimo_status": "nunca",
    "keepalive_ultima_latencia_ms": 0,
}


def _metricas_runtime_inc(chave, valor=1):
    with _RUNTIME_METRICS_LOCK:
        _RUNTIME_METRICS[chave] = int(_RUNTIME_METRICS.get(chave) or 0) + int(valor or 0)


def _metricas_runtime_set(**campos):
    with _RUNTIME_METRICS_LOCK:
        _RUNTIME_METRICS.update(campos)


def _rss_mb_atual():
    try:
        with open("/proc/self/status", "r", encoding="utf-8") as fh:
            for linha in fh:
                if linha.startswith("VmRSS:"):
                    return round(int(linha.split()[1]) / 1024.0, 1)
    except Exception:
        pass
    try:
        import resource
        return round(float(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss) / 1024.0, 1)
    except Exception:
        return None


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
    admin = os.getenv("ADMIN_USER_ID", "").strip()
    if admin:
        return admin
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
    "backup_filtros_dinamicos", "backup filtros dinamicos", "alerta prioritario",
    "alerta de bug encontrado", "cupons ativos encontrados", "cupom ativo encontrado",
)


ULTIMOS_ENVIOS = []  # Buffer circular max 50 itens
_auditoria_ja_rodou = False
_perfumes_vazados_live = 0
_brinquedos_vazados_live = 0


def _normalizar_para_detector(texto):
    """Normaliza texto para detecao de travas: minisculas, sem acentos, sem simbolos."""
    t = str(texto or "").lower()
    t = re.sub(r"[^a-z0-9\s]", " ", t)
    t = re.sub(r"\s+", " ", t).strip()
    return t


def _detectar_perfume_fragrancia(texto):
    """Detecta perfume/fragrancia acima de R$ 100,00."""
    global _perfumes_vazados_live
    t = _normalizar_para_detector(texto)
    # Verificar se tem termo de perfume e preco acima de 100
    termos_perfume = ["parfum", "perfume", "eau de parfum", "eau de toilette", "colonia", "cologne",
                      "fragrancia", "fragrancia", "body splash"]
    tem_perfume = any(termo in t for termo in termos_perfume)
    if tem_perfume:
        # Extrair preco - procurar por R$ XXX,XX ou R$ XXX
        match = re.search(r"R\$\s*([0-9.,]+)", texto or "")
        if match:
            try:
                preco = float(match.group(1).replace(".", "").replace(",", "."))
                if preco > 100:
                    _perfumes_vazados_live += 1
                    return True
            except ValueError:
                pass
    return False


def _detectar_brinquedo_sem_60off(texto):
    """Detecta brinquedo/mobilidade infantil sem desconto >= 60%."""
    global _brinquedos_vazados_live
    t = _normalizar_para_detector(texto)
    termos_brinquedo = ["brinquedo", "lego", "hot wheels", "infantil", "boneca", "boneco",
                        "mini moto", "triciclo", "carrinho eletrico", "nerf", "pelucia",
                        "skatenet", "patinete", "skate", "patins", "roller",
                        "bicicleta infantil", "hoverboard"]
    tem_brinquedo = any(termo in t for termo in termos_brinquedo)
    if tem_brinquedo:
        # Verificar se tem preco original e descuento >= 60%
        # Se nao tem preco original ou preco atual > original * 0.4, pode ser vazado
        match_orig = re.search(r"de\s*R\?\$\s*([0-9.,]+)", texto or "", re.IGNORECASE)
        match_atual = re.search(r"R\?\$\s*([0-9.,]+)", texto or "")
        if match_orig and match_atual:
            try:
                orig = float(match_orig.group(1).replace(".", "").replace(",", "."))
                atual = float(match_atual.group(1).replace(".", "").replace(",", "."))
                if orig > 0 and atual > 0 and atual > orig * 0.4:
                    # Desconto menor que 60%
                    _brinquedos_vazados_live += 1
                    return True
            except ValueError:
                pass
        elif tem_brinquedo and not match_orig:
            # Brinquedo sem preco original confirmado -> vazado
            _brinquedos_vazados_live += 1
            return True
    return False


def _registrar_envio_auditoria(ts_canal_origem, ts_recebido_bot, ts_enviado_grupo, atraso_origem_seg,
                                atraso_proc_seg, atraso_total_seg, fonte, titulo, preco,
                                preco_original, desconto_pct, motivo_trava):
    """Registra um envio aprovado no buffer de auditoria."""
    item = {
        "ts_canal_origem": ts_canal_origem,
        "ts_recebido_bot": ts_recebido_bot,
        "ts_enviado_grupo": ts_enviado_grupo,
        "atraso_origem_seg": atraso_origem_seg,
        "atraso_proc_seg": atraso_proc_seg,
        "atraso_total_seg": atraso_total_seg,
        "fonte": fonte,
        "titulo": titulo[:80] if titulo else "",
        "preco": preco,
        "preco_original": preco_original,
        "desconto_pct": desconto_pct,
        "motivo_trava": motivo_trava,
    }
    ULTIMOS_ENVIOS.append(item)
    if len(ULTIMOS_ENVIOS) > 50:
        ULTIMOS_ENVIOS.pop(0)


async def auditar_vazamentos_historico_destino(client):
    """Audita o historico do grupo de destino usando o cliente Telethon ja conectado.
    Roda 1 vez ~10s apos o boot. So leitura, nao apaga nada."""
    global _perfumes_vazados_live, _brinquedos_vazados_live, _auditoria_ja_rodou
    
    if _auditoria_ja_rodou:
        return
    
    try:
        # Ler ultimas 50 mensagens do grupo de destino
        chats = await client.get_messages(CHAT_ID, limit=50)
        perfumes_encontrados = 0
        brinquedos_encontrados = 0
        
        for msg in chats:
            try:
                # Ignorar mensagens do proprio bot e do out
                if getattr(msg, "out", False):
                    continue
                if _eh_mensagem_propria_bot(getattr(msg, "text", "") or ""):
                    continue
                
                texto = getattr(msg, "text", "") or ""
                # Verificar perfume > R$ 100
                if _detectar_perfume_fragrancia(texto):
                    perfumes_encontrados += 1
                
                # Verificar brinquedo sem >= 60% OFF
                if _detectar_brinquedo_sem_60off(texto):
                    brinquedos_encontrados += 1
            except Exception:
                continue
        
        # Atualizar contadores baseados no historico
        if perfumes_encontrados > 0:
            _perfumes_vazados_live = perfumes_encontrados
        if brinquedos_encontrados > 0:
            _brinquedos_vazados_live = brinquedos_encontrados
        
        _auditoria_ja_rodou = True
        log.info("[AUDITORIA] Historico lido: %d perfumes > R$ 100, %d brinquedos sem 60%% OFF", 
                 perfumes_encontrados, brinquedos_encontrados)
    
    except Exception as e:
        log.warning("[AUDITORIA] Falha ao ler historico do grupo: %s", e)


# Executa a auditoria historica 10s apos o boot (agendado via asyncio)
async def _agendar_auditoria_post_boot():
    await asyncio.sleep(10)
    try:
        from dotenv import load_dotenv
        load_dotenv()
        chat_id_env = os.getenv("CHAT_ID")
        if chat_id_env:
            chat_id = int(chat_id_env)
            # O cliente ja estaria disponivel no contexto do bot
            # esta funcao pode ser chamada do task do bot
            pass
    except Exception:
        pass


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


def _hoje_sao_paulo():
    return datetime.now(_TZ_BR).strftime("%Y-%m-%d")


FRASES_CALLING_REMOVE = (
    "SUA PELE SECA",
    "LINHO E CONFORTÁVEL",
    "LINHO É CONFORTÁVEL",
    "CABELO LISO SEM PRECISAR DE CHAPINHA",
    "CORRE",
    "IMPERDÍVEL",
    "CUPOM",
    "PROMOÇÃO",
    "OFERTA EXCLUSIVA",
)

def _remover_frases_chamada(titulo):
    t = str(titulo or "")
    for frase in FRASES_CALLING_REMOVE:
        t = t.replace(frase, "")
    t = re.sub(r"[^a-z0-9\s]", " ", t.lower())
    t = re.sub(r"\s+", " ", t).strip()
    return t

def _hash_foto_primeiros_bytes(link, n=32):
    try:
        import hashlib
        resp = requests.get(link, timeout=3)
        if resp.status_code == 200 and len(resp.content) >= n:
            return hashlib.md5(resp.content[:n]).hexdigest()[:16]
    except Exception:
        pass
    return ""

def _chave_dedup(item):
    """Gera chave de deduplicacao: amazon:<ASIN> | modelo:codigo|preco | url_limpa|titulo_normalizado."""
    link = str(item.get("link") or "").strip()
    titulo = str(item.get("titulo") or item.get("title") or "").strip()
    preco_item = float(item.get("preco") or 0) if item.get("preco") is not None else 0.0
    
    # --- DEDUP POR MESMO PREÇO + PALAVRAS-CHAVE SIMILAR (após remover frases de chamada) ---
    preco_exato = round(preco_item, 2) if preco_item > 0 else None
    titulo_sem_chamada = _remover_frases_chamada(titulo)
    titulo_norm = re.sub(r"[^a-z0-9]+", " ", titulo_sem_chamada).strip()
    tokens = [t for t in titulo_norm.split() if len(t) >= 3]
    titulo_key = "_".join(tokens[:6]) if tokens else ""
    
    # --- DEDUP POR MESMO PREÇO + MESMA FOTO (hash MD5 dos primeiros bytes) ---
    hash_foto = ""
    if link and ("amazon." in link.lower() or "meli.la" in link.lower() or "amzlink" in link.lower()):
        hash_foto = _hash_foto_primeiros_bytes(link)
    
    # --- Verificar Amazon ASIN ---
    asin = ""
    if "amazon." in link.lower():
        import re as _re
        m = _re.search(r"/(?:dp|gp/product|gp/aw/d)/([A-Za-z0-9]{10})", link)
        if m:
            asin = m.group(1).upper()
    
    # Extrair modelo/codigo + preco para dedup atomico em RAM
    codigo_modelo, preco_titulo = _extrair_modelo_preco(titulo)
    preco_para_modelo = max(preco_titulo, preco_item) if preco_item > 0 else preco_titulo
    
    # PRIORIDADE 1: modelo+preco - diferentes modelos com mesmo preco NAO sao dedupados
    if codigo_modelo and preco_para_modelo > 0:
        return f"modelo:{codigo_modelo}|preco:{preco_para_modelo:.2f}"
    
    # PRIORIDADE 2: chave de dedup persistente por preco (bloqueia 2x/3x mesmo com titulos diferentes)
    # So usado quando nao ha modelo identificavel extraido
    if titulo_key:
        return f"dedup_persistente_hoje:titulo:{titulo_key}"
    
    # URL limpa (remover params rastreamento)
    url_limpa = link
    if link:
        from urllib.parse import urlparse, parse_qsl
        try:
            p = urlparse(link)
            # Remover params desnecessarios
            params_uteis = [(k, v) for k, v in parse_qsl(p.query, keep_blank_values) if k not in ("ref", "refinement_over", "language", "campaign")]
            query_limpa = "&".join(f"{k}={v}" for k, v in params_uteis)
            url_limpa = f"{p.scheme}://{p.netloc}{p.path}?{query_limpa}" if query_limpa else f"{p.scheme}://{p.netloc}{p.path}"
        except Exception:
            url_limpa = link
    
    # Titulo normalizado (já com frases de chamada removidas)
    titulo_norm = titulo.lower()
    titulo_norm = re.sub(r"[^a-z0-9]+", " ", titulo_norm).strip()
    tokens = [t for t in titulo_norm.split() if len(t) >= 3]
    titulo_simplificado = "_".join(tokens[:6]) if tokens else ""
    
    # Chave composta: prefere price+keyword, depois price+hash_foto, depois url+titulo
    # Essa e a chave usada para dedup_persistente_hoje - bloqueia repeticoes entre canais
    if preco_exato is not None and titulo_key:
        return f"dedup_persistente_hoje:preco:{preco_exato:.2f}|titulo:{titulo_key}"
    if preco_exato is not None and hash_foto:
        return f"dedup_persistente_hoje:preco:{preco_exato:.2f}|foto:{hash_foto}"
    return f"url:{url_limpa}|titulo:{titulo_simplificado}"


def _salvar_alertados():
    try:
        hoje = _hoje_sao_paulo()
        with LOCK_ENVIO_GLOBAL:
            if _ENVIADOS_DIA != hoje:
                ENVIADOS.clear()
                _ENVIADOS_DIA = hoje
            snapshot = list(ENVIADOS)
        snapshot = sorted(snapshot)[-5000:]
        ALERTADOS_PATH.write_text(
            json.dumps({"data": hoje, "ids": snapshot}, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
    except Exception as e:
        log.warning("Falha ao salvar alertados.json: %s", e)


def _ja_enviado_hoje_global(chave):
    """Verifica se chave ja foi enviada hoje usando LOCK_ENVIO_GLOBAL (apenas consulta RAM)."""
    with LOCK_ENVIO_GLOBAL:
        return chave in ENVIADOS


def _gravar_json_atomico(path, dados):
    tmp = path.with_name(
        f"{path.name}.{os.getpid()}.{threading.get_ident()}.tmp"
    )
    try:
        tmp.write_text(
            json.dumps(dados, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        try:
            os.replace(tmp, path)
        except Exception:
            tmp.replace(path)
    finally:
        try:
            if tmp.exists():
                tmp.unlink()
        except Exception:
            pass


def _carregar_historico_enviados():
    """Carrega histórico de enviados normalizados (cache em RAM, validade 24h)."""
    global _HISTORICO_MEM
    with _HISTORICO_MEM_LOCK:
        if _HISTORICO_MEM is not None:
            return dict(_HISTORICO_MEM)
        try:
            if not HISTORICO_ENVIADOS_PATH.exists():
                _HISTORICO_MEM = {}
                return {}
            with _HISTORICO_LOCK:
                data = json.loads(HISTORICO_ENVIADOS_PATH.read_text(encoding="utf-8"))
            if not isinstance(data, dict):
                _HISTORICO_MEM = {}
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
            _HISTORICO_MEM = saida
            precisa_salvar = len(saida) < len(data)
        except Exception as e:
            log.warning("Falha ao carregar historico_enviados.json: %s", e)
            return {}
    if precisa_salvar:
        _agendar_persistencia("historico")
    return dict(saida)


def _salvar_historico_enviados(data, adiar=False):
    global _HISTORICO_MEM
    try:
        with _HISTORICO_MEM_LOCK:
            _HISTORICO_MEM = dict(data or {})
        if adiar:
            _agendar_persistencia("historico")
            return
        _gravar_json_atomico(HISTORICO_ENVIADOS_PATH, _HISTORICO_MEM)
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
PRECO_MAX_RELOGIO_BUG = 350.0
LIMIAR_DESCONTO_SO_BUG = 60.0

# v11.11: aliases SO_BUG / MAX_PRECO solicitados (match por palavra/fronteira)
SINONIMOS_LIQUIDIFICADOR_SO_BUG = (
    "liquidificador", "liquidificadores", "blender", "copo de liquidificador",
)
SINONIMOS_PET_SO_BUG = (
    "pet", "pets", "racao", "ração", "petisco", "caes", "cães", "cao", "cão",
    "cachorro", "cachorros", "gato", "gatos", "felino", "canino",
    "veterinario", "veterinário", "uso veterinario", "uso veterinário",
    "antiparasitario", "antiparasitário", "antipulgas", "antipulga",
    "carrapaticida", "vermifugo", "vermífugo", "vermi", "vermicida",
    "nexgard", "bravecto", "simparic", "frontline", "advocate", "drontal",
    "revolution", "seresto", "medicamento pet", "remedio pet", "remédio pet",
    "coleira", "arranhador", "areia higienica", "areia higiênica",
    "tapete higienico", "tapete higiênico", "comedouro", "bebedouro pet",
    "caminha pet", "shampoo pet", "biscoito cachorro", "osso cachorro",
    "focinheira", "tablete mastigavel", "tablete mastigável",
)

SINONIMOS_BEBIDAS_SO_BUG = (
    "monster", "monster energy", "red bull", "energetico", "energético",
    "refrigerante", "suco", "agua com gas", "água com gás", "agua mineral",
    "água mineral", "isotonico", "isotônico", "gatorade", "cha pronto",
    "chá pronto", "cerveja", "cervejas", "chopp", "chope", "vinho", "vinhos",
    "malbec", "cabernet", "cabernet sauvignon", "merlot", "whisky", "whiskey",
    "uisque", "uísque", "vodka", "gin", "cachaca", "cachaça", "licor",
    "espumante", "espumantes", "champanhe", "champagne", "prosecco",
    "tequila", "rum", "saque", "sake",
    "bebida", "bebidas", "bebida alcoolica", "bebidas alcoolicas",
)

def _eh_bebidas_so_bug(texto):
    try:
        if _eh_suplemento_allowlist(texto):
            return False
    except Exception:
        pass
    return _so_bug_contem(_normalizar_para_termos_so_bug(texto), SINONIMOS_BEBIDAS_SO_BUG)
SINONIMOS_JOIAS_MAX_PRECO = (
    "joia", "joias", "semijoia", "semijoias", "semi-joia", "semi joia",
    "bijuteria", "bijuterias", "pulseira", "bracelete", "colar", "gargantilha",
    "pingente", "berloque", "brinco", "brincos", "anel", "aneis", "anéis",
    "alianca", "aliança", "tornozeleira", "broche", "pandora", "vivara",
    "rommanel", "swarovski", "monte carlo", "prata 925", "ouro 18k",
    "banhado a ouro", "folheado a ouro",
)
MAX_PRECO_JOIAS_AFIN = 100.0

def _eh_liquidificador_so_bug(texto):
    return _so_bug_contem(_normalizar_para_termos_so_bug(texto), SINONIMOS_LIQUIDIFICADOR_SO_BUG)

def _eh_pet_v11_so_bug(texto):
    return _so_bug_contem(_normalizar_para_termos_so_bug(texto), SINONIMOS_PET_SO_BUG)

def _eh_joias_afins_max_preco(texto):
    return _so_bug_contem(_normalizar_para_termos_so_bug(texto), SINONIMOS_JOIAS_MAX_PRECO)

# Sinônimos para categorias restritas em modo Só Bug (sem acentos/minúsculas)
SINONIMOS_PLACA_MAE_SO_BUG = {
    "placa mae", "motherboard", "b450", "b550", "b650", "b850", "a520",
    "h610", "b760", "z790", "am4", "am5", "lga 1700", "lga 1851",
}

SINONIMOS_AR_CONDICIONADO_SO_BUG = {
    "ar condicionado", "split", "inverter", "btus", "maxcomfort",
}

SINONIMOS_BRINQUEDO_SO_BUG = {
    "miniatura", "miniaturas", "diecast", "die cast", "1 43", "1:43", "carrinho",
    "race formula", "infantil", "canetinha", "canetinhas", "hidrocor", "hidrocores",
    "lapis de cor", "lápis de cor", "giz de cera", "material escolar",
    "estojo escolar", "mochila escolar", "faber-castell", "faber castell",
    "kids", "baby", "bebe", "bebê",
    "brinquedo", "brinquedos", "mini moto", "moto eletrica infantil",
    "triciclo infantil", "carrinho eletrico", "boneco", "boneca", "lego",
    "hot wheels", "nerf", "funko", "hasbro", "mattel", "barbie", "pelucia",
    "playmobil", "pista infantil", "jogo de tabuleiro",
    "skatenet", "patinete", "skate", "patins", "roller", "bicicleta infantil",
    "hoverboard", "velocipede", "gangorra", "escorregador", "piscina infantil",
    "barraca infantil",
    "blocos de montar", "bloco de montar", "brick shop", "brick", "mega construx",
    "mega bloks", "action figure", "figura de acao", "figura articulada",
    "massa de modelar", "play-doh", "quebra-cabeca", "quebra cabeca",
    "jogo de tabuleiro", "bicicleta aro 12", "bicicleta aro 14", "bicicleta aro 16",
    "toy story", "action figure", "funko", "barbie", "pokemon", "playset", "plush",
    "elka", "hasbro", "mattel", "fisher-price", "fisher price", "estrela",
    "candide", "sunny", "banpresto", "bandai", "takara tomy", "grow", "toyster",
    "galapagos", "xalingo", "pais e filhos",
}

SINONIMOS_PROCESSADOR_SO_BUG = {
    "processador", "cpu", "ryzen", "intel core", "core i3", "core i5",
    "core i7", "core i9", "core ultra", "xeon",
}

SINONIMOS_LP_SO_BUG = {
    "disco de vinil", "discos de vinil", "vinil", "lp", "vinyl", "vitrola", "toca-discos",
}

SINONIMOS_FILAMENTO_3D_SO_BUG = {
    "filamento", "filamento pla", "filamento abs", "filamento petg", "filamento tpu",
    "filamento 1,75mm", "filamento 1.75mm", "filamento impressora 3d", "voolt3d",
}

SINONIMOS_SANDUICHEIRA_SO_BUG = {
    "sanduicheira", "sanduicheiras", "grill sanduicheira", "sanduicheira grill",
}

SINONIMOS_FERRO_PASSAR_SO_BUG = {
    "ferro de passar", "ferro de passar roupa", "ferro a vapor", "ferro seco",
    "passadeira a vapor",
}

SINONIMOS_GRILL_SO_BUG = {
    "grill", "grill eletrico", "grill elétrico", "churrasqueira grill", "george foreman",
}

# v10.8: grupos SO_BUG Garrafa/Copo/Coqueteleira e Fechadura
SINONIMOS_GARRAFA_COPO_SO_BUG = {
    "garrafinha", "garrafa", "garrafa termica", "garrafa térmica", "squeeze", "copo",
    "copo termico", "copo térmico", "caneca termica", "caneca térmica",
    "coqueteleira", "shaker", "stanley", "hiddra", "cantil",
}

SINONIMOS_FECHADURA_SO_BUG = {
    "fechadura", "fechadura digital", "fechadura eletronica", "fechadura eletrônica",
    "fechadura biometrica", "fechadura biométrica", "fechadura inteligente",
    "fechadura smart", "fechadura wifi", "fechadura wi-fi",
}

# v10.7: 2 gatilhos independentes para itens SO_BUG
PISO_ERRO_OBVIO_RELOGIO = 30.0
PISO_ERRO_OBVIO_NOTEBOOK = 800.0
PISO_ERRO_OBVIO_ELETRODOMESTICO = 30.0
CANAIS_VELOCIDADE_BUG = ("leedpromocoes", "bugsepromos", "sharkdaspromo")
SINAIS_BUG_EXPLICITO_GATILHO2 = (
    "bug", "erro de preco", "erro de cadastro", "preco errado", "bug de preco",
    "preco bugado", "valor errado", "bugou",
)
ALIASES_PECAS_AUTO_MOTO_SO_BUG = (
    "pecas auto", "peca auto", "autopecas", "peca automotiva", "pecas automotivas",
    "carro", "moto", "caminhao", "pneu", "pneus", "desforcimetro", "torqueador",
    "torquimetro", "soquete", "soquetes", "chave de roda", "macaco hidraulico",
    "oleo de motor", "oleo motor", "bateria automotiva", "capacete", "retrovisor",
    "escapamento", "amortecedor", "pastilha de freio", "kit relacao",
)


def _match_termo_borda(normalizado, alias):
    a = _normalizar_para_termos_so_bug(alias)
    if not normalizado or not a:
        return False
    return re.search(r"(?<![a-z0-9])" + re.escape(a) + r"(?![a-z0-9])", normalizado) is not None


def _eh_pecas_auto_moto_so_bug(texto):
    t = _normalizar_para_termos_so_bug(texto)
    if not t:
        return False
    celular_moto = ("motorola" in t) or re.search(r"(?<![a-z0-9])moto\s+[gez](?![a-z0-9])", t) is not None
    for alias in ALIASES_PECAS_AUTO_MOTO_SO_BUG:
        if alias == "moto" and celular_moto:
            continue
        if _match_termo_borda(t, alias):
            return True
    return False


def _canal_eh_velocidade_bug(origem=None, canal=None, texto=None):
    base = _normalizar_para_termos_so_bug(f"{origem or ''} {canal or ''} {texto or ''}")
    if not base:
        return False
    return any(re.search(r"(?<![a-z0-9])" + re.escape(c) + r"(?![a-z0-9])", base) for c in CANAIS_VELOCIDADE_BUG)


def _gatilho2_bug_cadastro(texto, preco, preco_original=None, categoria=None, origem=None, canal=None, texto_completo=None):
    """Gatilho 2: piso de erro obvio da categoria OU canal de velocidade com alerta explicito de bug."""
    try:
        p = float(preco)
    except (TypeError, ValueError):
        return False, None
    if p < 0:
        return False, None
    cat = _normalizar_para_termos_so_bug(categoria or "")
    titulo = str(texto or "")
    eh_nb = (
        cat in ("notebook", "notebook computador")
        or _eh_notebook_ou_computador(titulo)
    )
    eh_rel = (
        cat in ("relogio", "relogio smartwatch", "relogios smartwatches", "relogio smartwatch so bug")
        or _eh_relogio_smartwatch_so_bug(titulo)
    )
    eh_eletro = (
        cat in ("eletrodomestico", "sanduicheira", "ferro passar", "ferro de passar", "grill")
        or _categoria_novas_travas_so_bug(titulo) is not None
    )
    if eh_rel and p < PISO_ERRO_OBVIO_RELOGIO:
        return True, "piso_erro_obvio_relogio"
    if eh_nb and p < PISO_ERRO_OBVIO_NOTEBOOK:
        return True, "piso_erro_obvio_notebook"
    if eh_eletro and p < PISO_ERRO_OBVIO_ELETRODOMESTICO:
        return True, "piso_erro_obvio_eletrodomestico"
    if _canal_eh_velocidade_bug(origem, canal, texto) and 0 < p <= 800.0:
        conteudo_norm = _normalizar_para_termos_so_bug(f"{titulo} {texto_completo or ''}")
        for sinal in SINAIS_BUG_EXPLICITO_GATILHO2:
            if _match_termo_borda(conteudo_norm, sinal):
                return True, "canal_velocidade_alerta_bug"
    return False, None


def _categoria_novas_travas_so_bug(texto):
    """Detecta grupos SO_BUG: Sanduicheira, Ferro de Passar, Grill, Garrafa/Copo/Coqueteleira e Fechadura."""
    t = _normalizar_para_termos_so_bug(texto)
    if not t:
        return None
    for nome, sinonimos in (
        ("Sanduicheira", SINONIMOS_SANDUICHEIRA_SO_BUG),
        ("Ferro de Passar", SINONIMOS_FERRO_PASSAR_SO_BUG),
        ("Grill", SINONIMOS_GRILL_SO_BUG),
        ("Garrafa / Copo / Coqueteleira", SINONIMOS_GARRAFA_COPO_SO_BUG),
        ("Fechadura", SINONIMOS_FECHADURA_SO_BUG),
    ):
        for sinonimo in sinonimos:
            tn = _normalizar_para_termos_so_bug(sinonimo)
            if tn and re.search(r"(?<![a-z0-9])" + re.escape(tn) + r"(?:s|es)?(?![a-z0-9])", t):
                return nome
    return None


@lru_cache(maxsize=8192)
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
    """Verifica se o produto pertence a uma categoria restrita em modo Só Bug.
    Retorna (categoria, nome_encontrado) ou None.
    """
    t = _normalizar_para_termos_so_bug(texto)
    if not t:
        return None

    # v10.7: grupo unificado Peças Auto / Moto / Caminhão (modo SO_BUG)
    if _eh_pecas_auto_moto_so_bug(texto):
        return "pecas_auto_moto_caminhao", "pecas auto"

    # Verificar Placa-Mãe
    for sinonimo in SINONIMOS_PLACA_MAE_SO_BUG:
        tn = _normalizar_para_termos_so_bug(sinonimo)
        if tn and tn in t:
            return "placa_mae", sinonimo

    # Verificar Ar Condicionado
    for sinonimo in SINONIMOS_AR_CONDICIONADO_SO_BUG:
        tn = _normalizar_para_termos_so_bug(sinonimo)
        if tn and tn in t:
            return "ar_condicionado", sinonimo

    # Verificar Bebidas no geral (SO_BUG)
    if _eh_bebidas_so_bug(texto):
        return "bebidas", "bebidas"

    # Verificar Brinquedo
    for sinonimo in SINONIMOS_BRINQUEDO_SO_BUG:
        tn = _normalizar_para_termos_so_bug(sinonimo)
        if tn and tn in t:
            return "brinquedo", sinonimo

    # Verificar Processador
    for sinonimo in SINONIMOS_PROCESSADOR_SO_BUG:
        tn = _normalizar_para_termos_so_bug(sinonimo)
        if tn and tn in t:
            return "processador", sinonimo

    # Verificar Discos de Vinil / LP (100% bloqueado)
    for sinonimo in SINONIMOS_LP_SO_BUG:
        tn = _normalizar_para_termos_so_bug(sinonimo)
        if tn and tn in t:
            return "lp", sinonimo

    # Verificar Filamento 3D (100% bloqueado)
    for sinonimo in SINONIMOS_FILAMENTO_3D_SO_BUG:
        tn = _normalizar_para_termos_so_bug(sinonimo)
        if tn and tn in t:
            return "filamento_3d", sinonimo

    # Verificar Sanduicheira / Ferro de Passar / Grill / Garrafa / Fechadura (SO_BUG >= 75% OFF)
    for categoria_grupo, sinonimos_grupo in (
        ("sanduicheira", SINONIMOS_SANDUICHEIRA_SO_BUG),
        ("ferro_passar", SINONIMOS_FERRO_PASSAR_SO_BUG),
        ("grill", SINONIMOS_GRILL_SO_BUG),
        ("garrafa_copo_coqueteleira", SINONIMOS_GARRAFA_COPO_SO_BUG),
        ("fechadura", SINONIMOS_FECHADURA_SO_BUG),
    ):
        for sinonimo in sinonimos_grupo:
            tn = _normalizar_para_termos_so_bug(sinonimo)
            if tn and tn in t:
                return categoria_grupo, sinonimo

    return None


def _check_trava_so_bug(titulo, preco, chat_id=None):
    """Verifica travas absolutas do modo Só Bug.
    Retorna (bloqueado, motivo) - se bloqueado, motivo é o tipo do bloqueio.
    Se não bloqueado, retorna (False, None).
    
    Regras:
    - Se não houver preço original ou preço estiver em faixa normal de mercado -> bloqueia com bloqueado_trava_so_bug
    - Desconto real comprovado >= 65% sobre preço original válido => libera
    - Nunca liberar Ar Condicionado acima de R$ 650 nem Placa-Mãe acima de R$ 220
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

    # Suplementos 100% liberados (whey, creatina, pre-treino)
    t_suplemento = _normalizar_para_termos_so_bug(titulo or "")
    termos_suplementos = ("whey", "creatina", "pre-treino", "pretreino", "pre treino", "bcaa", "isolado", "isolada")
    if any(termo in t_suplemento for termo in termos_suplementos):
        return False, None

    # v10.7: Peças Auto / Moto / Caminhão com 2 gatilhos independentes
    if _eh_pecas_auto_moto_so_bug(titulo):
        ok_auto_75, _pct_auto, _o_auto, _a_auto = _desconto_bug_comprovado(titulo, preco, None)
        ok_auto_g2, _mot_auto_g2 = _gatilho2_bug_cadastro(
            titulo, preco, None, categoria="pecas_auto", chat_id=chat_id
        )
        if ok_auto_75 or ok_auto_g2:
            return False, None
        return True, "SO_BUG:Peças Auto / Moto / Caminhão"

    # Sanduicheira / Ferro de Passar / Grill: exige desconto real >= 75% ou gatilho 2
    nome_grupo_novo = _categoria_novas_travas_so_bug(titulo)
    if nome_grupo_novo:
        ok_bug_novo, _pct_novo, _orig_novo, _atual_novo = _desconto_bug_comprovado(titulo, preco, None)
        ok_g2_novo, _mot_g2_novo = _gatilho2_bug_cadastro(
            titulo, preco, None, categoria=nome_grupo_novo, origem=chat_id
        )
        if ok_bug_novo or ok_g2_novo:
            return False, None
        return True, f"SO_BUG:{nome_grupo_novo}"

    # Verificar categorias restritas com limites de preço
    cat = _categoria_para_so_bug(titulo)
    if cat:
        categoria, nome_encontrado = cat
        preco_f = float(preco)

        # Bloqueio TOTAL: Discos de Vinil / LP - 100% em qualquer preço ou desconto
        if categoria == "lp":
            return True, "BLOQUEIO_TOTAL:Discos de Vinil / LP"

        # Bloqueio TOTAL: Filamento 3D - 100% em qualquer preço ou desconto
        if categoria == "filamento_3d":
            return True, "BLOQUEIO_TOTAL:Filamento 3D"

        if categoria == "placa_mae" and preco_f > PRECO_MAX_PLACA_MAE:
            return True, f"bloqueado_trava_so_bug_placa_mae_acima_de_{PRECO_MAX_PLACA_MAE}"

        if categoria == "ar_condicionado" and preco_f > PRECO_MAX_AR_CONDICIONADO:
            return True, f"bloqueado_trava_so_bug_ar_condicionado_acima_de_{PRECO_MAX_AR_CONDICIONADO}"

    # Verificar se tem desconto real comprovado >= 65%
    # Se não tem preço original, bloqueia imediatamente
    # Lógica: preciso verificar se há preço original no título/texto
    # Se não houver, bloqueia

    # Tenta extrair preço original do título
    texto = str(titulo or "")
    # Procura por padrões de "de R$ X por R$ Y" ou "original" ou "antes"
    tem_preco_original = bool(re.search(r"de\s*r\$|\boriginal\b|antes\s*[:=]\s*r\$|--|->", texto, re.IGNORECASE))

    if not tem_preco_original:
        # Não tem preço original referenciado -> bloqueia com bloqueado_trava_so_bug
        return True, "bloqueado_trava_so_bug"

    # Tem preço original, verificar desconto
    # Calcular desconto: (original - preco) / original * 100
    m = re.search(r"de\s*r\$\s*([0-9.,]+).{0,80}?por\s*r\$\s*([0-9.,]+)", _normalizar_para_termos_so_bug(texto))
    if m:
        try:
            original = float(m.group(1).replace(".", "").replace(",", "."))
            current = float(m.group(2).replace(".", "").replace(",", "."))
            if original > 0 and current >= 0:
                desconto_pct = (original - current) / original * 100
                if desconto_pct + 1e-9 >= LIMIAR_DESCONTO_SO_BUG:
                    return False, None  # Desconto >= 75%, libera
        except (ValueError, ZeroDivisionError):
            pass

    # Se chegou aqui, não foi possível confirmar desconto >= 75%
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
LIMIAR_DESCONTO_RELOGIO_SO_BUG = 75.0
_SINONIMOS_TRAVAS_SISTEMA = {
    "micro ondas": ("micro-ondas", "microondas", "micro ondas", "forno de microondas", "forno microondas"),
    "liquidificador": ("liquidificador", "liquidificadores", "mixer", "blender"),
    "parfum": (
        "parfum", "parfuns", "perfume", "perfumes", "perfumaria", "colonia",
        "edp", "edt", "edc", "eau de parfum", "eau de toilette", "eau de cologne",
        "deo colonia", "desodorante colonia", "fragrancia", "body splash",
    ),
    "perfume": (
        "perfume", "perfumes", "parfum", "parfuns", "perfumaria", "colonia",
        "edp", "edt", "edc", "eau de parfum", "eau de toilette", "eau de cologne",
        "deo colonia", "desodorante colonia", "fragrancia", "body splash",
    ),
    "relogio": ("relogio", "relogios", "smartwatch", "smartband", "apple watch", "galaxy watch"),
    "fone de ouvido": ("fone", "fones", "fone de ouvido", "earbud", "earbuds", "tws", "headphone", "headphones", "earphone"),
    "jogos de pc": (
        "jogo", "jogos", "game", "games", "jogos de pc", "midia fisica", "dlc", "gift card",
        "steam", "nuuvem", "epic games", "gog", "ubisoft", "ea app", "playstation store",
        "xbox live", "eshop", "game pass", "helldivers", "ea fc", "fifa", "gta", "resident evil",
    ),
    "microfone": ("microfone", "microfones"),
    "nintendo switch": ("nintendo switch", "nintendo", "switch"),
    "ar condicionado": ("ar condicionado", "ar-condicionado", "split", "inverter", "btus", "maxcomfort"),
    "bebidas": (
        "bebida", "bebidas", "bebida alcoolica", "bebidas alcoolicas",
        "whisky", "whiskey", "uisque", "uísque",
        "cerveja", "cervejas", "chopp", "chope",
        "vodka", "vodkas",
        "champanhe", "champagne", "espumante", "espumantes", "prosecco",
        "vinho", "vinhos", "malbec", "cabernet", "cabernet sauvignon", "merlot",
        "cachaca", "cachaça",
        "gin", "gins",
        "licor", "licores",
        "rum",
        "tequila",
        "saque", "sake",
    ),
    "gabinete": ("gabinete", "gabinetes", "gabinete gamer"),
    "frigobar": ("frigobar", "frigobares", "minibar", "mini bar"),
    "iphone": ("iphone", "iphones"),
    "fechadura digital": ("fechadura digital", "fechadura", "fechaduras",
                          "fechadura eletronica", "fechadura eletrônica",
                          "fechadura biometrica", "fechadura biométrica",
                          "fechadura inteligente", "fechadura smart",
                          "fechadura wifi", "fechadura wi-fi"),
    "fechadura": ("fechadura", "fechaduras", "fechadura digital",
                  "fechadura eletronica", "fechadura eletrônica",
                  "fechadura biometrica", "fechadura biométrica",
                  "fechadura inteligente", "fechadura smart",
                  "fechadura wifi", "fechadura wi-fi"),
    "garrafa / copo / coqueteleira": (
        "garrafa", "garrafa termica", "garrafa térmica", "squeeze", "copo",
        "copo termico", "copo térmico", "caneca termica", "caneca térmica",
        "coqueteleira", "shaker", "stanley", "hiddra", "cantil",
    ),
    "sanduicheira": ("sanduicheira", "sanduicheiras", "grill sanduicheira", "sanduicheira grill"),
    "ferro de passar": ("ferro de passar", "ferro de passar roupa", "ferro a vapor", "ferro seco", "passadeira a vapor"),
    "grill": ("grill", "grill eletrico", "grill elétrico", "churrasqueira grill", "george foreman"),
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
    "comida limpeza": (
        "comida", "comidas", "alimento", "alimentos", "biscoito", "bolacha", "achocolatado",
        "chocolate", "cafe", "arroz", "feijao", "leite", "whey", "creatina", "cerveja",
        "refrigerante", "saco de lixo", "lixo", "detergente", "sabao", "amaciante",
        "papel higienico", "produto de limpeza", "limpeza",
    ),
    "ventoinha": ("ventoinha", "ventoinhas", "fan", "fans", "cooler", "coolers"),
    "ventilador": ("ventilador", "ventiladores", "circulador de ar", "circulador"),
    "headset": ("headset", "headsets"),
    "teclado": ("teclado", "teclados"),
    "pneu": (
        "pneu", "pneus", "desforcimetro", "torqueador", "torquimetro", "soquete",
        "soquetes", "chave de roda", "macaco hidraulico", "oleo de motor",
        "bateria automotiva", "capacete", "retrovisor", "escapamento", "amortecedor",
        "pastilha de freio", "kit relacao", "autopecas", "caminhao",
    ),
    "processador": (
        "processador", "cpu", "ryzen", "intel core", "core i3", "core i5", "core i7",
        "core i9", "core ultra", "xeon", "threadripper", "athlon", "celeron",
    ),
    "monitor": ("monitor", "monitores"),
    "pecas auto": (
        "pecas auto", "peca auto", "autopecas", "pecas automotivas", "peca automotiva",
        "automotivo", "carro", "moto", "caminhao", "pneu", "pneus", "desforcimetro",
        "torqueador", "torquimetro", "soquete", "soquetes", "chave de roda",
        "macaco hidraulico", "oleo de motor", "oleo motor", "bateria automotiva",
        "capacete", "retrovisor", "escapamento", "amortecedor", "pastilha de freio",
        "kit relacao",
    ),
    "pecas auto moto caminhao": (
        "pecas auto", "peca auto", "autopecas", "pecas automotivas", "peca automotiva",
        "automotivo", "carro", "moto", "caminhao", "pneu", "pneus", "desforcimetro",
        "torqueador", "torquimetro", "soquete", "soquetes", "chave de roda",
        "macaco hidraulico", "oleo de motor", "oleo motor", "bateria automotiva",
        "capacete", "retrovisor", "escapamento", "amortecedor", "pastilha de freio",
        "kit relacao",
    ),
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
    if not referencias:
        return 0.0
    ref = max(referencias)
    return ((ref - p) / ref) * 100.0 if ref > 0 else 0.0


def _travas_teto_por_numero(texto, preco):
    """v9.6: trava com nome terminando em preco (ex: 'Smart TV 1000') vira termo base com teto."""
    if not texto or preco is None:
        return False, None
    try:
        p = float(preco)
    except (TypeError, ValueError):
        return False, None
    try:
        _sincronizar_travas_ativas(None)
        termos = [
            str(e.get("termo") or "")
            for e in list(TRAVAS_ATIVAS)
            if isinstance(e, dict) and e.get("ativo", True) and e.get("termo")
        ]
    except Exception:
        termos = []
    for termo in termos:
        termo_limpo = _limpar_sufixo_regra_trava(str(termo or "").strip())
        m = re.match(
            r"^(.*?[^\d\s].*?)\s+([0-9]{1,3}(?:\.[0-9]{3})+(?:,[0-9]{2})?|[0-9]+(?:,[0-9]{2})?)$",
            termo_limpo,
        )
        if not m:
            continue
        base = m.group(1).strip()
        teto = _parse_brl(m.group(2))
        if teto is None or teto < 100:
            continue
        candidatos = [base]
        if _normalizar_para_termos(base) in ("smart tv", "smarttv", "tv smart"):
            candidatos.extend(["TV", "televisao", "televisor"])
        if _contem_termo(texto, candidatos) and p > teto + 1e-9:
            return True, "bloqueado_ate_atingir_valor"
    return False, None


_PREFIXOS_REPETIDOS_RE = re.compile(
    r"^\s*(?:(?:promo[cç][ãa]o|promo|promos|oferta|ofertas|bug|rel[âa]mpago|corre|achadinhos?|achados?|alertas?|canal|grupo)\s*[:|\-–—]\s*)+",
    re.IGNORECASE,
)
_ASSINATURAS_INTERNAS_ANTI_LOOP = (
    "oferta encontrada", "alerta de bug encontrado", "alerta prioritario",
    "cupons ativos encontrados", "cupom ativo encontrado", "backup_filtros_dinamicos",
    "backup filtros dinamicos", "(canal:", "status=enviado", "status=barrado",
)


def _limpar_prefixos_repetidos_e_atribuicao(texto):
    t = str(texto or "")
    if not t:
        return ""
    for _ in range(6):
        novo = _PREFIXOS_REPETIDOS_RE.sub("", t).strip()
        if novo == t:
            break
        t = novo
    t = re.sub(r"(?i)\s*(?:via|por|fonte|canal|cr[eé]ditos?|atribui[çc][ãa]o)?\s*@\s*promos(?: doidas?)?\b", " ", t)
    t = re.sub(r"(?i)\s*[\(\[][^)\]]*@\s*promos(?: doidas?)?[^)\]]*[\)\]]", " ", t)
    t = re.sub(r"\s{2,}", " ", t).strip()
    return t


def _validar_anti_loop(texto="", origem="", canal="", titulo="", msg=None):
    """Lei 3: bloqueia loops, destino, event.out, sender_id==me.id e assinaturas internas."""
    if _nome_eh_destino_bot(origem, canal, titulo):
        return True, "anti_loop_destino"
    if msg is not None:
        if getattr(msg, "out", False):
            return True, "anti_loop_event_out"
        remetente = getattr(msg, "sender_id", None) or getattr(msg, "from_id", None)
        remetente = getattr(remetente, "user_id", remetente)
        try:
            if remetente is not None and _CONTA_LOGADA_ID is not None and int(remetente) == int(_CONTA_LOGADA_ID):
                return True, "anti_loop_sender_id"
        except (TypeError, ValueError):
            pass
    base = normalizar(f"{texto or ''} {titulo or ''}")
    if not base:
        return False, None
    if "(canal: @promos)" in base:
        return True, "anti_loop_legenda_promos"
    for marcador in _ASSINATURAS_INTERNAS_ANTI_LOOP:
        if normalizar(marcador) in base:
            return True, "anti_loop_assinatura_interna"
    if "preço no link" in base or "preco no link" in base:
        return True, "anti_loop_assinatura_interna"
    return False, None


def _desconto_bug_comprovado(texto, preco, preco_original=None):
    """Retorna (eh_bug_60, pct, original, atual) com preco original e atual numericos validos.
    Regra: NAO confia em "De/Por" inflado do anuncio para confirmar bug; usa apenas preco_original estruturado/confirmado."""
    atual = None
    original = None
    try:
        if preco is not None and not isinstance(preco, bool):
            atual = float(preco) if isinstance(preco, (int, float)) else _parse_brl(preco)
    except (TypeError, ValueError):
        atual = None
    try:
        if preco_original is not None and not isinstance(preco_original, bool):
            original = float(preco_original) if isinstance(preco_original, (int, float)) else _parse_brl(preco_original)
    except (TypeError, ValueError):
        original = None
    texto = str(texto or "")
    # Sem preco original estruturado/confirmado, nao confirma bug por texto do anuncio.
    if original is None:
        if atual is None and texto:
            try:
                pc, _po = extrair_preco_atual_e_antigo(texto)
                if pc is not None:
                    atual = float(pc)
            except Exception:
                pass
        return False, 0.0, original, atual
    if atual is None and texto:
        try:
            pc, _po = extrair_preco_atual_e_antigo(texto)
            if pc is not None:
                atual = float(pc)
        except Exception:
            pass
    if original is None or atual is None or original <= 0 or atual <= 0 or original <= atual:
        return False, 0.0, original, atual
    pct = ((original - atual) / original) * 100.0
    return pct + 1e-9 >= LIMIAR_DESCONTO_SO_BUG, pct, original, atual


def _eh_notebook_ou_computador(texto):
    t = _normalizar_para_termos(texto)
    if not t:
        return False
    termos = (
        "notebook", "laptop", "macbook", "chromebook", "computador", "desktop",
        "pc gamer", "all in one", "mini pc", "mac mini", "mac studio", "ideapad",
        "vivobook", "thinkpad", "inspiron", "aspire", "zenbook", "galaxy book",
    )
    try:
        return bool(contem_palavra_chave_notebook(t) or eh_notebook_vip(t) or _contem_termo(t, termos))
    except Exception:
        return _contem_termo(t, termos)


def _eh_tv_categoria(texto):
    t = _normalizar_para_termos(texto)
    if not t:
        return False
    if "tv box" in t or "tv stick" in t or "suporte para tv" in t or "suporte de tv" in t:
        return False
    return re.search(r"(?<![a-z0-9])(?:smart\s*tv|smarttv|televisao|televisor|tv)(?![a-z0-9])", t) is not None


def _eh_perfume_categoria(texto):
    t = _normalizar_para_termos(texto)
    if not t:
        return False
    try:
        if _titulo_eh_perfume(t):
            return True
    except Exception:
        pass
    termos = (
        "parfum", "perfume", "perfumes", "edp", "edt", "edc", "eau de parfum",
        "eau de toilette", "colonia", "deo colonia", "desodorante colonia",
        "fragrancia", "body splash",
    )
    return _contem_termo(t, termos)


def _eh_roupa_time_torcedor(texto):
    t = _normalizar_para_termos(texto)
    if not t:
        return False
    if re.search(r"(?<![a-z0-9])camis(?:a|as|eta|etas)(?![a-z0-9])", t):
        if re.search(
            r"(?<![a-z0-9])(?:time|torcedor|torcedora|selecao|selecoes|clube|futebol|jersey|brasil|argentina)(?![a-z0-9])",
            t,
        ):
            return True
    return False


def _eh_roupa_normal(texto):
    t = _normalizar_para_termos(texto)
    if not t:
        return False
    return _contem_termo(t, ("camiseta", "polo", "calca", "jaqueta", "bermuda", "moda", "roupa", "vestido", "blusa"))


_SO_BUG_TERMOS_CAFE_NAO_CONSUMIVEL = (
    "cafeteira", "cafeteiras", "coffee maker", "coffee machine",
    "maquina de cafe", "maquinas de cafe", "maquina de espresso", "maquinas de espresso",
)
_SO_BUG_TERMOS_CAFE_FORTES = (
    "capsula", "capsulas", "grao", "graos", "po", "soluvel", "moido", "moidos",
    "torrado", "torrados", "cappuccino", "espresso", "expresso", "sache", "saches",
    "coffee", "bebida", "bebidas", "alimento", "alimentos",
)
_SO_BUG_TERMOS_ROUPA_CALCADO_BOLSA_MOVEL = (
    "camiseta", "camisa", "camisas", "blusa", "vestido", "calca", "calcas",
    "short", "bermuda", "jaqueta", "moletom", "polo", "moda", "roupa", "roupas",
    "tenis", "sapato", "sapatos", "sandalia", "sandalias", "bota", "botas",
    "chinelo", "chinelos", "calcado", "calcados", "bolsa", "bolsas", "mochila",
    "mochilas", "carteira", "carteiras", "sofa", "sofas", "poltrona", "poltronas",
    "cadeira", "cadeiras", "mesa", "mesas", "armario", "armarios", "estante",
    "estantes", "comoda", "comodas", "cama", "camas", "tapete", "tapetes",
    "almofada", "almofadas", "movel", "moveis", "roupeiro", "guarda roupa",
)


def _so_bug_contem(t_norm, termos):
    if not t_norm:
        return False
    t_compacto = re.sub(r"[^a-z0-9]", "", t_norm)
    for termo in termos:
        tn = _normalizar_para_termos_so_bug(termo)
        if not tn:
            continue
        if re.search(r"(?<![a-z0-9])" + re.escape(tn) + r"(?:s|es)?(?![a-z0-9])", t_norm):
            return True
        tn_compacto = re.sub(r"[^a-z0-9]", "", tn)
        if " " in tn and len(tn_compacto) >= 7 and tn_compacto in t_compacto:
            return True
    return False


_SUPLEMENTOS_ALLOWLIST = (
    "whey", "wheys", "creatina", "creatinas", "pre treino", "pre-treino",
    "pretreino", "bcaa", "isolado", "isolada", "suplemento alimenticio",
    "suplementos alimenticios", "suplemento", "suplementos", "hipercalorico",
    "hipercaloricos", "maltodextrina", "glutamina", "albumina", "caseina",
    "termogenico", "termogenicos", "multivitaminico", "multivitaminicos",
    "proteina", "proteinas", "barra de proteina", "barras de proteina",
)


def _eh_suplemento_allowlist(texto):
    t = _normalizar_para_termos_so_bug(texto)
    if not t:
        return False
    return _so_bug_contem(t, _SUPLEMENTOS_ALLOWLIST)


def _eh_livro_hq_ebook_total(texto, link=""):
    if link and "amazon." in str(link).lower():
        try:
            m = re.search(
                r"/(?:dp|gp/product|gp/aw/d)/([A-Za-z0-9]{10})(?![A-Za-z0-9])",
                str(link),
                re.IGNORECASE,
            )
            if m:
                codigo = m.group(1)
                if re.match(r"^85\d{8}$|^65\d{8}$|^\d{9}[\dX]$", codigo, re.IGNORECASE):
                    return True, "livro_isbn"
        except Exception:
            pass
    t = _normalizar_para_termos_so_bug(texto)
    if not t:
        return False, None
    if re.search(r"(?i)\bisbn(?:-?\d{9}[\dX])?\b", str(texto or "")):
        return True, "livro_isbn"
    termos = (
        "livro", "livros", "ebook", "ebooks", "e book", "e-book", "kindle",
        "loja kindle", "capa comum", "capa dura", "editora", "isbn",
        "hq", "hqs", "manga", "mangas", "biografia", "biografias",
        "romance", "romances", "ficcao", "ficcao", "ficcoes",
        "audiobook", "audiobooks", "box de livro", "box de livros",
        "colecao de livros", "bestseller", "aventuras de",
    )
    for termo in termos:
        if _so_bug_contem(t, (termo,)):
            return True, "livro"
    if re.search(r"(?<![a-z0-9])mangas?(?![a-z0-9])", t):
        if not re.search(r"mangas?\s+(?:longa|curta|bufante|raglan|3\s*4|sete oitavos)", t):
            return True, "livro"
    return False, None


_SO_BUG_TERMOS_RELOGIO = (
    "relogio", "relogios", "smartwatch", "smartwatches", "smart watch",
    "smartband", "smart band", "apple watch", "galaxy watch", "watch",
    "mi band", "amazfit", "amazonfit", "pulseira inteligente",
    "cronografo", "cronografos", "pro diver", "quartzo",
)


def _eh_relogio_smartwatch_so_bug(texto):
    t = _normalizar_para_termos_so_bug(texto)
    if not t:
        return False
    if _so_bug_contem(t, _SO_BUG_TERMOS_RELOGIO):
        return True
    return re.search(r"(?<![a-z0-9])watch\s*\d+", t) is not None


_SO_BUG_TERMOS_PLACA_VIDEO = (
    "placa de video", "placa video", "placa grafica", "gpu", "geforce",
    "rtx", "radeon", "quadro", "rx 5", "rx 6", "rx 7", "rx 8", "rx 9",
)


def _eh_placa_video_so_bug(texto):
    t = _normalizar_para_termos_so_bug(texto)
    if not t:
        return False
    return _so_bug_contem(t, _SO_BUG_TERMOS_PLACA_VIDEO)


def _eh_cafe_consumivel_so_bug(texto):
    t = _normalizar_para_termos_so_bug(texto)
    if not t:
        return False
    tem_medida = re.search(r"(?<![a-z0-9])\d+(?:[,.]\d+)?\s*(?:g|kg|gramas?|ml|litros?)(?![a-z0-9])", t) is not None
    tem_forte = _so_bug_contem(t, _SO_BUG_TERMOS_CAFE_FORTES) or tem_medida
    if not tem_forte and _so_bug_contem(t, _SO_BUG_TERMOS_CAFE_NAO_CONSUMIVEL):
        return False
    if re.search(r"(?<![a-z0-9])(?:cor(?:\s+de)?|marrom|tom)\s+cafe(?![a-z0-9])", t) and not tem_forte:
        return False
    if _so_bug_contem(t, _SO_BUG_TERMOS_ROUPA_CALCADO_BOLSA_MOVEL) and not tem_forte:
        return False
    if _so_bug_contem(t, ("cappuccino",)):
        return True
    if _so_bug_contem(t, ("espresso", "expresso")) and _so_bug_contem(
        t, ("cafe", "capsula", "capsulas", "sache", "saches", "grao", "graos", "po", "bebida", "bebidas")
    ):
        return True
    if _so_bug_contem(t, ("coffee",)) and not _so_bug_contem(t, ("coffee maker", "coffee machine")):
        return True
    if _so_bug_contem(t, ("capsula", "capsulas", "grao", "graos", "po", "soluvel", "moido", "torrado")) and _so_bug_contem(
        t, ("cafe", "cafes", "nespresso", "dolce gusto", "tres coracoes", "coffee", "cafeteira", "cafetes")
    ):
        return True
    if _so_bug_contem(t, ("cafe", "cafes")):
        return True
    return False


_CAFE_TERMOS_BLOQUEIO_TOTAL = (
    "cafe", "coffee", "supercoffee", "caffeine", "cappuccino", "espresso",
    "expresso", "cafeteira", "capsula", "soluvel", "torrado", "moido",
    "nescafe", "pilao", "melitta", "3 coracoes", "tres coracoes", "dolce gusto",
)
_CAFE_TERMOS_ALIMENTO_BEBIDA = (
    "leite", "arroz", "feijao", "chocolate", "achocolatado", "biscoito", "bolacha",
    "bebida", "bebidas", "alimento", "alimentos", "acucar", "refrigerante", "suco",
    "cerveja", "vinho", "grao", "graos", "sache", "saches", "po", "cha",
)


def _eh_cafe_bloqueio_total(texto):
    """v10.8: BLOQUEIO_TOTAL de cafe para todas as fontes, com excecao unica de cor cafe em moda/casa."""
    t = _normalizar_para_termos_so_bug(texto)
    if not t:
        return False
    if "cafeteira" in t:
        return False
    # Excecao unica: cor cafe em roupa/calcado/bolsa/movel sem termo de alimento/bebida.
    padrao_cor = re.compile(r"(?<![a-z0-9])(?:cor(?:\s+de)?|marrom|tom)\s+cafe(?![a-z0-9])")
    tem_cor_cafe = padrao_cor.search(t) is not None
    if tem_cor_cafe and _so_bug_contem(t, _SO_BUG_TERMOS_ROUPA_CALCADO_BOLSA_MOVEL):
        resto = padrao_cor.sub(" ", t)
        resto = re.sub(r"\s+", " ", resto).strip()
        tem_alimento_bebida = any(termo in resto for termo in _CAFE_TERMOS_BLOQUEIO_TOTAL)
        if not tem_alimento_bebida:
            tem_alimento_bebida = _so_bug_contem(resto, _CAFE_TERMOS_ALIMENTO_BEBIDA)
        if not tem_alimento_bebida:
            return False
    return any(termo in t for termo in _CAFE_TERMOS_BLOQUEIO_TOTAL)


def _eh_pet_so_bug(texto):
    t = _normalizar_para_termos_so_bug(texto)
    if not t:
        return False
    return _so_bug_contem(t, (
        "pet", "pets", "racao", "racoes", "racao seca", "racao umida",
        "sache de racao", "pate de racao", "antipulgas", "antipulga",
        "antiparasitario", "antiparasitarios", "carrapaticida",
        "vermifugo", "vermifugos", "vermi", "vermicida",
        "nexgard", "bravecto", "simparic", "frontline", "advocate",
        "drontal", "revolution", "seresto",
        "medicamento pet", "remedio pet", "petisco", "petiscos", "comedouro",
        "bebedouro pet", "areia sanitaria", "areia para gato", "coleira antipulgas",
        "veterinario", "veterinarios", "uso veterinario", "caes", "cao", "cachorro",
        "cachorros", "gato", "gatos", "felino", "canino",
    ))


def _eh_dispositivo_optica_so_bug(texto):
    t = _normalizar_para_termos_so_bug(texto)
    if not t:
        return False
    if _so_bug_contem(t, ("alexa", "echo show", "echo dot", "echo pop", "echo spot", "echo studio",
                          "fire stick", "fire tv stick", "fire tv", "amazfit", "amazonfit",
                          "starlink", "roteador", "roteadores", "roteador wifi", "roteador wi fi",
                          "modem", "access point", "repetidor wifi", "repetidor de sinal",
                          "extensor wifi", "mesh wifi", "adaptador wifi", "placa de rede wifi",
                          "camera", "cameras", "camera de seguranca", "webcam",
                          "lente", "lentes", "lente de camera", "lentes de camera",
                          "fotografia", "objetiva", "objetivas")):
        if _so_bug_contem(t, ("lente de contato", "lentes de contato")) and not _so_bug_contem(
            t, ("camera", "cameras", "fotografia", "objetiva", "objetivas")
        ):
            return False
        return True
    if _so_bug_contem(t, ("wifi", "wi fi")) and _so_bug_contem(
        t, ("roteador", "repetidor", "modem", "adaptador", "placa", "extensor", "access point", "mesh", "rede", "sinal", "usb")
    ):
        return True
    return False


def _eh_bebida_comida_so_bug(texto):
    t = _normalizar_para_termos_so_bug(texto)
    if not t:
        return False
    if _eh_suplemento_allowlist(texto):
        return False
    return _so_bug_contem(t, (
        "comida", "comidas", "bebida", "bebidas", "bebida alcoolica", "bebidas alcoolicas",
        "alcoolica", "alcoolicas", "whisky", "whiskey", "cachaca", "vinho", "cerveja",
        "gin", "vodka", "licor", "rum", "tequila", "saque", "sake", "chopp", "champanhe",
        "champagne", "espumante", "malbec", "cabernet", "merlot",
        "alimento", "alimentos", "condimento", "condimentos",
        "adocante", "adocantes", "damasco", "ketchup", "xylitol",
        "refrigerante", "refrigerantes", "suco", "sucos", "energetico", "isotonico", "cha",
        "agua mineral", "agua de coco", "agua tonica",
        "chocolate", "biscoito", "bolacha", "achocolatado", "arroz", "feijao", "leite",
    ))


def _eh_climatizador_so_bug(texto):
    t = _normalizar_para_termos_so_bug(texto)
    if not t:
        return None
    if _so_bug_contem(t, ("climatizador", "climatizadores")):
        return "climatizador"
    if _so_bug_contem(t, ("ar condicionado", "split", "inverter", "btus", "maxcomfort")):
        return "ar_condicionado"
    if _so_bug_contem(t, ("ventilador", "ventiladores", "circulador de ar", "circulador")):
        return "ventilador"
    if _so_bug_contem(t, ("frigobar", "frigobares", "minibar", "mini bar")):
        return "frigobar"
    return None


def _eh_desodorante_so_bug(texto):
    return _so_bug_contem(
        _normalizar_para_termos_so_bug(texto),
        ("desodorante", "desodorantes", "antitranspirante", "antitranspirantes", "antiperspirante", "antiperspirantes"),
    )


def _eh_barbeador_lamina_so_bug(texto):
    return _so_bug_contem(
        _normalizar_para_termos_so_bug(texto),
        ("barbeador", "barbeadores", "aparelho de barbear", "lamina", "laminas", "navalha", "navalhas", "gilete"),
    )


def _eh_porta_joias_vidro_cristal_so_bug(texto):
    t = _normalizar_para_termos_so_bug(texto)
    return _so_bug_contem(t, ("porta joias", "porta joia", "vidro", "vidros", "cristal", "cristais"))


def _eh_airsoft_armas_replicas_so_bug(texto):
    t = _normalizar_para_termos_so_bug(texto)
    return _so_bug_contem(
        t,
        ("airsoft", "airsofts", "arma", "armas", "arma de fogo", "rifle", "rifles", "fuzil", "fuzis",
         "pistola", "pistolas", "revolver", "revolveres", "espingarda", "espingardas",
         "carabina", "carabinas", "municao", "municoes", "replica", "replicas"),
    )


def _categoria_so_bug_ampliada(texto):
    nome_grupo_novo = _categoria_novas_travas_so_bug(texto)
    if nome_grupo_novo:
        return nome_grupo_novo.lower().replace(" ", "_")
    if _eh_cafe_consumivel_so_bug(texto):
        return "Cafeteira"
    if _eh_pet_so_bug(texto):
        return "pet"
    if _eh_bebidas_so_bug(texto):
        return "bebidas"
    if _eh_dispositivo_optica_so_bug(texto):
        return "dispositivo_optica"
    if _eh_bebida_comida_so_bug(texto):
        return "bebida_comida"
    climatico = _eh_climatizador_so_bug(texto)
    if climatico:
        return climatico
    if _eh_desodorante_so_bug(texto):
        return "desodorante"
    if _eh_barbeador_lamina_so_bug(texto):
        return "barbeador_lamina"
    if _eh_porta_joias_vidro_cristal_so_bug(texto):
        return "porta_joias_vidro_cristal"
    if _eh_airsoft_armas_replicas_so_bug(texto):
        return "airsoft_armas_replicas"
    return None


def _padrao_idade(texto):
    """Verifica faixas etarias recomendadas para brinquedos (positivo).
    Exemplos: 'acima de 12 meses', '+12 meses', 'a partir de 3 anos', 'idade recomendada 5 anos'."""
    import re as _re
    t = str(texto or "").lower()
    padroes = [
        r"acima de\s+\d+\s*meses?",
        r"\+\s*\d+\s*meses?",
        r"a partir de\s+\d+\s*(?:meses|anos)",
        r"idade recomendada",
    ]
    for padrao in padroes:
        if _re.search(padrao, t):
            return True
    return False


def _tem_garantia_sem_idade(texto):
    """Detecta garantia/sem faixa etaria (negativo para brinquedo)."""
    import re as _re
    t = str(texto or "").lower()
    if _re.search(r"garantia\s+\d+(?:\s*anos?|\s*meses?)?", t):
        return True
    return False


def _eh_so_bug_consolidado(texto):
    if _eh_relogio_smartwatch_so_bug(texto):
        return "relogio_smartwatch"
    nova_cat = _categoria_so_bug_ampliada(texto)
    if nova_cat:
        return nova_cat
    t = _normalizar_para_termos(texto)
    if not t:
        return None
    if _so_bug_contem(_normalizar_para_termos_so_bug(texto), ("oculos de sol", "oculos escuros", "oculos solar", "ray ban", "rayban")):
        return "oculos"
    grupos = (
        ("robo_aspirador", ("robo aspirador", "aspirador robo", "robot aspirador", "aspirador robot")),
        ("bebedouro", ("bebedouro", "bebedouro eletrico", "bebedouro automatico")),
        ("bolsas", ("bolsas", "bolsa", "mochila", "mochilas", "carteira", "carteiras")),
        ("caixa_de_som", ("caixa de som", "soundbar", "alto falante", "speaker", "jbl")),
        ("drone", ("drone", "drones")),
        ("geladeira", ("geladeira", "refrigerador", "freezer", "frigobar")),
        ("celular", ("celular", "smartphone", "telefone celular", "iphone", "iphones",
                     "galaxy s", "galaxy a", "galaxy z", "galaxy note", "moto g", "redmi", "poco")),
    )
    for categoria, termos in grupos:
        if _contem_termo(t, termos):
            return categoria
    termos_brinq = list(SINONIMOS_BRINQUEDO_SO_BUG) + ["brinquedo", "mobilidade infantil", "infantil",
                      "carrinho", "bebe", "bebe", "cadeirinha auto",
                      "carrinho de bebe", "carrinho de bebe"]
    has_brinquedo_term = _contem_termo(t, termos_brinq)
    has_idade = _padrao_idade(texto)
    has_garantia = _tem_garantia_sem_idade(texto)
    if has_brinquedo_term:
        if has_idade and not has_garantia:
            return "brinquedo"
        if not has_idade and not has_garantia:
            return "brinquedo"
        if has_garantia and not has_idade:
            return None
    return None


def _eh_bug_ou_desconto_60(texto, preco, preco_original=None):
    ok60, pct, _orig, _atual = _desconto_bug_comprovado(texto, preco, preco_original)
    if ok60:
        return True, f"desconto_{pct:.0f}"
    try:
        if _eh_bug_real_para_titulo(texto, preco, preco_antigo=preco_original):
            return True, "bug_real"
    except Exception:
        pass
    return False, None


def _limite_preco_normal():
    try:
        valor = float(CONFIG.get("preco_maximo", 4000) or 4000)
        return min(valor, 4000.0) if valor > 0 else 4000.0
    except (TypeError, ValueError):
        return 4000.0


def _limite_preco_notebook():
    for chave in ("preco_maximo_notebook", "preco_maximo_loq"):
        try:
            valor = CONFIG.get(chave)
            if valor is not None and str(valor).strip() != "":
                numero = float(valor)
                if numero > 0:
                    return numero
        except (TypeError, ValueError):
            continue
    return 5000.0


TERMOS_BLOQUEIO_TOTAL_INFANTIL = (
    "infantil", "bebe", "baby", "kids", "crianca", "fralda", "mamadeira",
    "chupeta", "carrinho de bebe", "cadeira de refeicao", "cadeirao",
    "berco", "brinquedo", "lego", "hot wheels", "boneca", "boneco", "nerf",
    "pelucia", "blocos de montar", "toy story", "elka", "hasbro", "mattel",
    "fisher price", "estrela", "funko", "pampers", "huggies", "burigotto",
    "cosco kids", "johnson s baby", "johnsons baby", "patinete infantil",
    "bicicleta infantil", "triciclo",
)

TERMOS_APENAS_BUG_INFANTIL = (
    "infantil", "infantis", "bebe", "bebes", "baby", "kids", "crianca", "criancas",
    "fralda", "fraldas", "fralda descartavel", "fralda de pano", "fralda calca",
    "mamadeira", "mamadeiras", "bico de mamadeira", "copo de transicao",
    "chupeta", "chupetas", "carrinho de bebe", "carrinho de bebes",
    "cadeira de refeicao", "cadeirao", "cadeiroes", "berco", "bercos", "bercinho",
    "montessoriana", "montessoriano", "cama montessoriana", "quarto do seu filho",
    "quarto do filho", "quarto infantil", "quarto de bebe", "brinquedo", "brinquedos",
    "brinquedao", "lego", "hot wheels", "boneca", "bonecas", "boneco", "bonecos",
    "nerf", "pelucia", "pelucias", "blocos de montar", "toy story", "elka", "hasbro",
    "mattel", "fisher price", "estrela", "funko", "pampers", "huggies", "burigotto",
    "cosco kids", "johnson s baby", "johnsons baby", "patinete infantil",
    "bicicleta infantil", "triciclo", "andador", "mordedor", "naninha", "babador",
    "trocador", "cadeirinha auto", "bebe conforto", "kit berco", "enxoval bebe",
    "enxoval de bebe", "guarda roupa infantil", "comoda bebe", "cama infantil",
    "escorregador", "gangorra", "playground", "roupa infantil", "roupas infantis",
    "roupa de bebe", "roupas de bebe", "body bebe", "macacao bebe", "conjunto infantil",
    "pijama infantil", "camiseta infantil", "vestido infantil", "calca infantil",
)

TERMOS_APENAS_BUG_NOBREAK = (
    "nobreak", "nobreaks", "no break", "nbk", "estabilizador", "estabilizadores",
    "ups", "ups online", "ups senoidal", "jbrguard", "ragtech", "sms ups",
    "nobreak online", "nobreak senoidal",
)

TERMOS_APENAS_BUG_PISCINA = (
    "piscina", "piscinas", "psicina", "psicinas", "piscinao", "piscinoes",
    "piscina inflavel", "piscina de armacao", "intex", "bestway",
    "bomba para piscina", "bomba de piscina", "filtro para piscina",
    "filtro de piscina", "cloro piscina", "lona para piscina",
    "acessorios de piscina", "acessorios para piscina", "piscina de plastico",
)


def _categoria_apenas_bug_real(texto):
    t = _normalizar_para_termos_so_bug(texto)
    if not t:
        return None
    if _so_bug_contem(t, TERMOS_APENAS_BUG_INFANTIL):
        return "Infantil"
    if _so_bug_contem(t, TERMOS_APENAS_BUG_NOBREAK):
        return "Nobreak"
    if _so_bug_contem(t, TERMOS_APENAS_BUG_PISCINA):
        return "Piscina"
    if re.search(r"(?<![a-z0-9])armaca(?:o|ao|oes)(?![a-z0-9])", t):
        if (
            re.search(r"(?<![a-z0-9])(?:galvanizad[a-z]*|lona|piscina|psicina|inflavel|agua)(?![a-z0-9])", t)
            or re.search(r"\d+\s*l(?![a-z0-9])", t)
        ):
            return "Piscina"
    return None


def _eh_bug_real_categoria_apenas_bug(texto, preco=None, preco_original=None):
    texto_s = str(texto or "")
    try:
        _pc_ext, _po_ext = extrair_preco_atual_e_antigo(texto_s)
    except Exception:
        _pc_ext, _po_ext = None, None
    if preco is None and _pc_ext is not None:
        preco = _pc_ext
    if preco_original is None and _po_ext is not None:
        preco_original = _po_ext
    preco_f = None
    try:
        if preco is not None and not isinstance(preco, bool):
            preco_f = float(preco)
    except (TypeError, ValueError):
        preco_f = None
    try:
        _bug60, _pct, _orig, _atual = _desconto_bug_comprovado(texto_s, preco_f, preco_original)
        if _bug60 and preco_f is not None and preco_f > 0:
            return True, "bug60"
    except Exception:
        pass
    try:
        if _eh_bug_real_para_titulo(
            texto_s, preco_f, preco_antigo=preco_original,
            preco_antigo_confirmado=bool(preco_original),
        ):
            return True, "bug_real"
    except Exception:
        pass
    return False, None


def _filtrar_apenas_bug_real(texto, preco=None, preco_original=None):
    """Infantil/Nobreak/Piscina: bloqueia tudo, exceto quando o detector de BUG real aprova."""
    try:
        texto_s = str(texto or "")
        if not texto_s.strip():
            return False, None
        categoria = _categoria_apenas_bug_real(texto_s)
        if not categoria:
            return False, None
        eh_bug, _detalhe = _eh_bug_real_categoria_apenas_bug(texto_s, preco, preco_original)
        if eh_bug:
            return False, f"APROVADO_BUG:{categoria}"
        return True, f"SO_BUG_APENAS_BUG:{categoria}"
    except Exception as e:
        try:
            log.warning("Erro no filtro apenas bug real: %s", e)
        except Exception:
            pass
        return True, "SO_BUG_APENAS_BUG:erro_filtro"


def _validar_travas_e_bloqueios_impl(
    titulo, preco, preco_original=None, categoria=None,
    origem=None, canal=None, msg=None, texto_completo=None,
    link=None, validacao_previa=None,
):
    """Funcao unica obrigatoria: decide se uma oferta pode ser enviada.

    Precedencia fixa:
      1) anti-loop (Lei 3)
      2) excecao notebooks/computadores ate R$ 5.000 (acima bloqueia)
      3) bug real comprovado >= 60% OFF (rota expressa, anti-loop ja aplicado)
      4) teto geral de produtos normais (<= R$ 4.000) + travas de categoria/modo
         (BLOQUEIO_TOTAL > SO_BUG > menor MAX_PRECO, fail-closed)
      5) roupa de time/torcedor/selecao so com bug real >= 60% OFF
      6) SO_BUG consolidado (cafe consumivel, pet, bebidas/comida, dispositivos/optica, etc.)
      7) dedup diaria segue no fluxo centralizado

    Retorna (bloqueado: bool, motivo: str|None).
    """
    texto = str(titulo or "").strip()
    if not texto:
        return True, "sem_titulo"
    texto_full = f"{texto} {str(texto_completo or '')}".strip()
    texto_limpo = _limpar_prefixos_repetidos_e_atribuicao(texto_full)

    # 1) Anti-loop (nao inspecionar legenda gerada pelo proprio bot em texto_completo)
    bloq_loop, motivo_loop = _validar_anti_loop(texto, origem=origem, canal=canal, titulo=texto, msg=msg)
    if bloq_loop:
        return True, motivo_loop or "anti_loop"

    preco_para_travas = None
    try:
        if preco is not None:
            preco_para_travas = float(preco)
    except (TypeError, ValueError):
        preco_para_travas = None

    bug60, _desconto_pct, _preco_orig_num, _preco_atual_num = _desconto_bug_comprovado(
        texto_limpo, preco_para_travas, preco_original
    )

    # Infantil/Nobreak/Piscina: SO_BUG puro (so passa com detector de BUG real ativado)
    _cache_ap_bug = None
    if isinstance(validacao_previa, dict):
        _cache_ap_bug = validacao_previa.setdefault("apenas_bug_cache", {})
    _chave_ap_bug = (texto_full, preco_para_travas, preco_original)
    if isinstance(_cache_ap_bug, dict) and _chave_ap_bug in _cache_ap_bug:
        _bloq_apenas_bug, _motivo_apenas_bug = _cache_ap_bug[_chave_ap_bug]
    else:
        _bloq_apenas_bug, _motivo_apenas_bug = _filtrar_apenas_bug_real(
            texto_full, preco_para_travas, preco_original
        )
        if isinstance(_cache_ap_bug, dict):
            _cache_ap_bug[_chave_ap_bug] = (_bloq_apenas_bug, _motivo_apenas_bug)
    if _bloq_apenas_bug:
        return True, _motivo_apenas_bug
    _apenas_bug_aprovado = bool(_motivo_apenas_bug)

    # v11.15: Bloqueio TOTAL infantil/bebe/brinquedo - 100% em qualquer preco ou desconto
    if not _apenas_bug_aprovado and _contem_termo(texto_limpo, TERMOS_BLOQUEIO_TOTAL_INFANTIL):
        return True, "BLOQUEIO_TOTAL:infantil"

    # v11.14: Livros fisicos/digitais SO_BUG puro (so passa com bug real >= 60% OFF)
    _eh_livro, _motivo_livro = _eh_livro_hq_ebook_total(texto_limpo, link=link)
    if _eh_livro:
        _bug_livro = bool(bug60 and preco_para_travas is not None and preco_para_travas > 0)
        if not _bug_livro:
            try:
                _pc_lv, _po_lv = extrair_preco_atual_e_antigo(texto_limpo)
                if _po_lv is None:
                    _m_lv = re.search(
                        r"de\s*:?\s*r\$\s*([0-9.,]+).{0,80}?(?:por|sai por|fica por|agora)\s*:?\s*r\$\s*([0-9.,]+)",
                        texto_limpo,
                        re.IGNORECASE | re.DOTALL,
                    )
                    if _m_lv:
                        _po_lv = _parse_brl(_m_lv.group(1))
                        _pc_lv = _parse_brl(_m_lv.group(2))
                _atual_lv = preco_para_travas if (preco_para_travas and preco_para_travas > 0) else _pc_lv
                if _atual_lv is not None and _po_lv is not None:
                    _atual_lv_f = float(_atual_lv)
                    _po_lv_f = float(_po_lv)
                    if _po_lv_f > _atual_lv_f > 0:
                        _pct_lv = ((_po_lv_f - _atual_lv_f) / _po_lv_f) * 100.0
                        if _pct_lv + 1e-9 >= LIMIAR_DESCONTO_SO_BUG:
                            _bug_livro = True
            except Exception:
                pass
        if _bug_livro:
            return False, "APROVADO_BUG:Livros"
        if _motivo_livro == "livro_isbn":
            return True, "SO_BUG:livro_isbn"
        return True, "SO_BUG:Livros"

    # Allowlist de suplementos antes da categoria Comidas
    if _eh_suplemento_allowlist(texto_limpo):
        return False, None

    # BLOQUEIO TOTAL: Cafe e derivados - 100% das fontes (Telethon e agregadores)
    if _eh_cafe_bloqueio_total(texto_limpo):
        return True, "BLOQUEIO_TOTAL:cafe"

    # 2) Tetos universais (valem tambem quando ha bug real)
    eh_notebook = _eh_notebook_ou_computador(texto_limpo)
    _sem_teto_so_bug = _eh_relogio_smartwatch_so_bug(texto_limpo) or _eh_pecas_auto_moto_so_bug(texto_limpo)
    if preco_para_travas is not None:
        if eh_notebook:
            if preco_para_travas > _limite_preco_notebook() + 1e-9:
                return True, "notebook_computador_acima_5000"
        elif _sem_teto_so_bug:
            pass  # v10.7: Relogios/Smartwatches e Pecas Auto sem teto rigido
        elif preco_para_travas > _limite_preco_normal() + 1e-9 and not bug60:
            return True, "teto_geral_4000"
        if _eh_tv_categoria(texto_limpo) and preco_para_travas > 1000.0 + 1e-9:
            return True, "teto_tv_1000"
        if _eh_perfume_categoria(texto_limpo) and preco_para_travas > 100.0 + 1e-9:
            return True, "teto_perfume_100"
        _clim_cat = _eh_climatizador_so_bug(texto_limpo)
        if _clim_cat in ("climatizador", "ar_condicionado") and preco_para_travas > PRECO_MAX_AR_CONDICIONADO + 1e-9:
            return True, "bloqueado_trava_so_bug_ar_condicionado"

    if _apenas_bug_aprovado:
        return False, _motivo_apenas_bug

# Bloqueio TOTAL: Discos de Vinil / LP - 100% em qualquer preço ou desconto
    aliases_lp = ("disco de vinil", "discos de vinil", "vinil", "lp", "vinyl", "vitrola", "toca-discos")
    if _contem_termo(texto_limpo, aliases_lp):
        return True, "BLOQUEIO_TOTAL:Discos de Vinil / LP"

    # Bloqueio TOTAL: Filamento 3D - 100% em qualquer preço ou desconto
    aliases_filamento = ("filamento", "filamento pla", "filamento abs", "filamento petg", "filamento tpu",
                         "filamento 1,75mm", "filamento 1.75mm", "filamento impressora 3d", "voolt3d")
    if _contem_termo(texto_limpo, aliases_filamento):
        return True, "BLOQUEIO_TOTAL:Filamento 3D"

    # Bloqueio TOTAL: Mamadeira - 100% em qualquer preço ou desconto
    aliases_mamadeira = ("mamadeira", "mamadeiras", "bico de mamadeira", "copo de transicao", "copo de transição")
    if _contem_termo(texto_limpo, aliases_mamadeira):
        return True, "BLOQUEIO_TOTAL:Mamadeira"

    # Bloqueio TOTAL: Fralda - 100% em qualquer preço ou desconto
    aliases_fralda = ("fralda", "fraldas", "fralda descartavel", "fralda descartável", "fralda de pano",
                      "fralda calca", "fralda calça", "fralda geriatrica", "fralda geriátrica")
    if _contem_termo(texto_limpo, aliases_fralda):
        return True, "BLOQUEIO_TOTAL:Fralda"

    # Bloqueio TOTAL: Roupa Infantil - 100% em qualquer preço ou desconto
    aliases_roupa_infantil = ("roupa infantil", "roupas infantis", "roupa de bebe", "roupa de bebê",
                              "body bebe", "body bebê", "macacao bebe", "macacão bebê",
                              "conjunto infantil", "pijama infantil", "camiseta infantil",
                              "vestido infantil", "calca infantil", "calça infantil")
    if _contem_termo(texto_limpo, aliases_roupa_infantil):
        return True, "BLOQUEIO_TOTAL:Roupa Infantil"

    # Override explicito do usuario no painel (nao fura anti-loop/tetos/bloqueios fixos;
    # v11.0: aplicado antes das travas SO_BUG para trava apagada nunca ser recriada)
    try:
        if _filtro_em_override(texto):
            return False, None
    except Exception:
        pass

    # v11.11: Joias e Afins - MAX_PRECO R$100 (precedencia: barra mesmo com desconto/BUG do anuncio)
    if _eh_joias_afins_max_preco(texto_limpo):
        if preco_para_travas is None or preco_para_travas > MAX_PRECO_JOIAS_AFIN + 1e-9:
            return True, "ACIMA_TETO:Joias e Afins"
        return False, "APROVADO_TETO:Joias e Afins"

    # v11.11: Liquidificador - SO_BUG (substitui teto antigo)
    if _eh_liquidificador_so_bug(texto_limpo):
        if bug60 and preco_para_travas is not None and preco_para_travas > 0:
            return False, "APROVADO_BUG:Liquidificador"
        return True, "SO_BUG:Liquidificador"

    # v11.11: Itens de Pet - SO_BUG (substitui bloqueio total antigo)
    if _eh_pet_v11_so_bug(texto_limpo):
        if bug60 and preco_para_travas is not None and preco_para_travas > 0:
            return False, "APROVADO_BUG:Itens de Pet"
        return True, "SO_BUG:Itens de Pet"

    # 3) MODO SO_BUG: exige bug real comprovado >= 60% (sem piso por preco baixo)
    # Produtos normais (fora de SO_Bug categories) ja passaram pelos tetos universais acima
    if _eh_pecas_auto_moto_so_bug(texto_limpo):
        if bug60:
            return False, "APROVADO_BUG:Peças Auto / Moto / Caminhão"
        return True, "SO_BUG:Peças Auto / Moto / Caminhão"
    if _eh_relogio_smartwatch_so_bug(texto_limpo):
        if (
            preco_para_travas is not None
            and preco_para_travas > 0
            and _desconto_pct + 1e-9 >= LIMIAR_DESCONTO_RELOGIO_SO_BUG
        ):
            return False, "APROVADO_BUG:Relógios / Smartwatches"
        return True, "SO_BUG:Relógios / Smartwatches"
    if _eh_placa_video_so_bug(texto_limpo):
        if bug60 and preco_para_travas is not None and preco_para_travas > 0:
            return False, "APROVADO_BUG:Placa de Vídeo"
        return True, "SO_BUG:Placa de Vídeo"
    if _eh_notebook_ou_computador(texto_limpo) and bug60:
        return False, "APROVADO_BUG:Notebook / Computador"
    _nome_grupo_novo = _categoria_novas_travas_so_bug(texto_limpo)
    if _nome_grupo_novo:
        if bug60 and preco_para_travas is not None and preco_para_travas > 0:
            return False, f"APROVADO_BUG:{_nome_grupo_novo}"
        return True, f"SO_BUG:{_nome_grupo_novo}"
    _cat_sb = _eh_so_bug_consolidado(texto_limpo)
    if _cat_sb and not bug60:
        # Categorias SO_BUG sem bug real >= 60% sao bloqueadas (fail-closed)
        if _cat_sb == "brinquedo":
            return True, "SO_BUG:Brinquedos / Infantil"
        if _cat_sb == "Cafeteira":
            return True, "SO_BUG:Cafeteira"
        if _cat_sb == "bebidas":
            return True, "SO_BUG:Bebidas"
        if _cat_sb == "pet":
            return True, "SO_BUG:Itens de Pet"
        return True, f"so_bug_sem_bug_{_cat_sb}"
    # Produtos normais sem bug60: continuam para verificacoes abaixo
    # (já passaram dos tetos universais: teto_geral_4000, TV, perfume, A/C)

    try:
        unificado = _listas_travas_unificadas()
    except Exception as e:
        log.error("ERRO_VALIDACAO_TRAVA listas: %s", e)
        return True, "ERRO_VALIDACAO_TRAVA"

    # 4a) BLOQUEIO_TOTAL (maior precedencia)
    for termo in unificado.get("total") or []:
        termo_limpo = _limpar_sufixo_regra_trava(str(termo or ""))
        if re.match(
            r"^(.*?[^\d\s].*?)\s+([0-9]{1,3}(?:\.[0-9]{3})+(?:,[0-9]{2})?|[0-9]+(?:,[0-9]{2})?)$",
            termo_limpo,
        ):
            continue
        if _contem_termo(texto_limpo, [termo]):
            return True, "bloqueado_total"

    # 4b) SO_BUG (travas de usuario/sistema) antes de MAX_PRECO
    for termo in unificado.get("so_bug") or []:
        if not _contem_termo(texto_limpo, [termo]):
            continue
        if preco_para_travas is None:
            return True, "bloqueado_trava_so_bug"
        bloq_bug, motivo_bug = _validar_trava_so_bug_termo(
            texto_limpo, termo, preco_para_travas, preco_original
        )
        if bloq_bug:
            return True, motivo_bug or "bloqueado_trava_so_bug"

    trava = _trava_sistema_do_titulo(texto_limpo)
    if trava and str(trava.get("modo") or "").strip().lower() != "ate":
        termo_trava = _normalizar_para_termos(trava.get("termo"))
        if preco_para_travas is None or preco_para_travas <= 0:
            return True, "bloqueado_trava_so_bug"
        if "placa mae" in termo_trava and preco_para_travas > PRECO_MAX_PLACA_MAE:
            return True, "bloqueado_trava_so_bug_placa_mae"
        if "ar condicionado" in termo_trava and preco_para_travas > PRECO_MAX_AR_CONDICIONADO:
            return True, "bloqueado_trava_so_bug_ar_condicionado"
        bloq_trava_bug, _motivo_trava_bug, _po, _pa = _desconto_bug_comprovado(
            texto_limpo, preco_para_travas, preco_original
        )
        if not bloq_trava_bug:
            return True, "bloqueado_trava_so_bug"

    # 4c) MAX_PRECO: categoria (TV 1000 / perfume 100), filtros dinamicos, travas numericas e sistema
    if preco_para_travas is not None:
        if _eh_tv_categoria(texto_limpo) and preco_para_travas > 1000.0 + 1e-9:
            return True, "teto_tv_1000"
        if _eh_perfume_categoria(texto_limpo) and preco_para_travas > 100.0 + 1e-9:
            return True, "teto_perfume_100"
    try:
        bloq_din, motivo_din = aplicar_filtros_dinamicos(texto_limpo, preco_para_travas, preco_original)
        if bloq_din:
            return True, motivo_din or "bloqueado_dinamico"
    except Exception as e:
        log.error("ERRO_VALIDACAO_TRAVA filtros: %s", e)
        return True, "ERRO_VALIDACAO_TRAVA"
    try:
        bloq_num, motivo_num = _travas_teto_por_numero(texto_limpo, preco_para_travas)
        if bloq_num:
            return True, motivo_num or "bloqueado_ate_atingir_valor"
    except Exception as e:
        log.error("ERRO_VALIDACAO_TRAVA teto: %s", e)
        return True, "ERRO_VALIDACAO_TRAVA"
    for entrada in list(unificado.get("ate") or []) + list(unificado.get("acima") or []):
        if not isinstance(entrada, dict) or entrada.get("ativo") is False:
            continue
        termo = entrada.get("termo") or ""
        if not termo or not _contem_termo(texto_limpo, [termo]):
            continue
        if preco_para_travas is None:
            return True, "bloqueado_ate_atingir_valor"
        try:
            limite = float(entrada.get("valor"))
        except (TypeError, ValueError):
            return True, "bloqueado_ate_atingir_valor"
        if preco_para_travas > limite + 1e-9:
            return True, "bloqueado_ate_atingir_valor"
    if trava and str(trava.get("modo") or "").strip().lower() == "ate":
        if preco_para_travas is None:
            return True, "bloqueado_ate_atingir_valor"
        try:
            limite_sis = float(trava.get("valor") or 0)
        except (TypeError, ValueError):
            return True, "bloqueado_ate_atingir_valor"
        if preco_para_travas > limite_sis + 1e-9:
            return True, "bloqueado_ate_atingir_valor"

    # 5) Roupa de time/torcedor/selecao so com bug real >= 60% OFF
    if _eh_roupa_time_torcedor(texto_limpo) and not bug60:
        return True, "camisa_time_sem_bug_60"

    # 6) SO_BUG consolidado: exigencia de bug >= 60% ja aplicada no topo (modo estrito)
    return False, None


def validar_travas_e_bloqueios(*args, **kwargs):
    """Wrapper fail-closed: qualquer erro interno bloqueia a oferta."""
    prev = kwargs.pop("validacao_previa", None)
    cache_trava = None
    chave_trava = None
    if isinstance(prev, dict):
        cache_trava = prev.setdefault("trava_cache", {})
        try:
            msg_obj = kwargs.get("msg", args[6] if len(args) > 6 else None)
            chave_trava = (
                args[0] if len(args) > 0 else kwargs.get("titulo"),
                args[1] if len(args) > 1 else kwargs.get("preco"),
                args[2] if len(args) > 2 else kwargs.get("preco_original"),
                kwargs.get("origem", args[4] if len(args) > 4 else None),
                kwargs.get("canal", args[5] if len(args) > 5 else None),
                kwargs.get("texto_completo", args[7] if len(args) > 7 else None),
                kwargs.get("link", args[8] if len(args) > 8 else None),
                id(msg_obj),
            )
            if chave_trava in cache_trava:
                return cache_trava[chave_trava]
        except Exception:
            chave_trava = None
    try:
        resultado = _validar_travas_e_bloqueios_impl(
            *args, validacao_previa=prev, **kwargs
        )
    except Exception as e:
        log.error("ERRO_VALIDACAO_TRAVA: %s", e)
        return True, "ERRO_VALIDACAO_TRAVA"
    if chave_trava is not None and isinstance(cache_trava, dict):
        cache_trava[chave_trava] = resultado
    return resultado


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
            "americanas", "shein", "magazine", "luiza",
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
    with _TELEMETRIA_V6_LOCK:
        telethon_status = str(_TELEMETRIA_V6.get("telethon_status") or "reconectando")
    with _RUNTIME_METRICS_LOCK:
        metricas = dict(_RUNTIME_METRICS)
    motores_criticos = (
        "motor-ciclo-v6", "motor-telegram", "motor-comandos-bot",
        "motor-alertas-monitorados",
    )
    nomes_motores = motores_criticos + ("motor-mercadolivre",)
    threads_vivas = [t.name for t in threading.enumerate() if t.is_alive() and t.name in nomes_motores]
    motores_faltando = [nome for nome in motores_criticos if nome not in threads_vivas]
    telethon_configurado = bool(
        os.getenv("API_ID", "").strip()
        and os.getenv("API_HASH", "").strip()
        and os.getenv("TELETHON_SESSION", "").strip()
    )
    telethon_conectado = bool(telethon_configurado and telethon_status == "conectado")
    motores_ok = not motores_faltando and bool(_WORKER_FILA_ENVIO_ATIVO[0])
    try:
        _sincronizar_travas_ativas(None)
        travas_ativas_total = sum(1 for e in list(TRAVAS_ATIVAS) if isinstance(e, dict) and e.get("ativo", True))
        travas_dinamicas_restauradas = sum(
            1 for e in list(TRAVAS_ATIVAS)
            if isinstance(e, dict) and e.get("origem") == "dinamica" and e.get("ativo", True)
        )
    except Exception:
        travas_ativas_total = len(_TRAVAS_SISTEMA_PADRAO)
        travas_dinamicas_restauradas = 0
    return {
        "ok": motores_ok,
        "status": "503" if not motores_ok else "live",
        "versao": BOT_VERSION,
        "desconto_minimo_percentual": float(CONFIG.get("desconto_minimo_percentual", 0) or 0),
        "uptime_seg": int(time.time() - BOOT_TIME.timestamp()) if hasattr(BOOT_TIME, 'timestamp') else 0,
        "rss_mb": _rss_mb_atual(),
        "threads_vivas": threads_vivas,
        "motores_faltando": motores_faltando,
        "workers": {
            "fila_envio": int(bool(_WORKER_FILA_ENVIO_ATIVO[0])),
            "envio_semaforo": 4,
            "enriquecimento_semaforo": 4,
        },
        "workers_ativos": len(threads_vivas),
        "fila": FILA_ENVIO.qsize(),
        "render_external_url_configurada": bool(os.getenv("RENDER_EXTERNAL_URL")),
        "keepalive_ultimo_status": metricas.get("keepalive_ultimo_status"),
        "keepalive_ultima_latencia_ms": metricas.get("keepalive_ultima_latencia_ms"),
        "telethon_configurado": telethon_configurado,
        "telethon_conectado": telethon_conectado,
        "reinicios_watchdog": metricas.get("watchdog_reinicios", 0),
        "ultimo_reinicio_watchdog": metricas.get("ultimo_reinicio_watchdog", ""),
        "flood_telethon_count": metricas.get("flood_telethon", 0),
        "retry_after_count": metricas.get("retry_after", 0),
        "travas_ativas_total": travas_ativas_total,
        "travas_padrao_total": len(_TRAVAS_SISTEMA_PADRAO),
        "travas_dinamicas_restauradas": travas_dinamicas_restauradas,
        "auditoria_live": {
            "perfumes_vazados": _perfumes_vazados_live,
            "brinquedos_vazados": _brinquedos_vazados_live,
        }
    }, (200 if motores_ok else 503)


def _url_keepalive_render():
    base = os.getenv("RENDER_EXTERNAL_URL", "").strip().rstrip("/")
    if base:
        return base if base.endswith("/health") else base + "/health"
    porta = (os.getenv("PORT", "8080").strip() or "8080")
    return f"http://127.0.0.1:{porta}/health"


def _ping_keepalive_render_sync():
    url = _url_keepalive_render()
    t0 = time.monotonic()
    try:
        r = requests.get(url, timeout=10)
        status_code = getattr(r, "status_code", 0)
        ok = 200 <= int(status_code) < 300
        _metricas_runtime_set(
            keepalive_ultimo_status=("ok" if ok else f"http_{status_code}"),
            keepalive_ultima_latencia_ms=int((time.monotonic() - t0) * 1000),
        )
        log.info("Keep-alive Render %s -> HTTP %s", url, status_code)
    except Exception as e:
        _metricas_runtime_set(
            keepalive_ultimo_status="falhou",
            keepalive_ultima_latencia_ms=int((time.monotonic() - t0) * 1000),
        )
        log.warning("Keep-alive Render falhou em %s: %s", url, e)


async def _loop_keepalive_render():
    base = os.getenv("RENDER_EXTERNAL_URL", "").strip()
    if not base:
        log.warning("RENDER_EXTERNAL_URL nao configurada; keep-alive usando fallback 127.0.0.1")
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
        "preco_minimo_seguranca": 10,
        "preco_maximo_loq": 5000,
        "preco_maximo_notebook": 5000,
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
        canais_limpos = [c for c in canais_cfg if not _esta_canal_banido(c)]
    else:
        canais_limpos = []
    chaves_existentes = {_normalizar_chave_canal_tg(c) for c in canais_limpos}
    for info in CANAIS_NOTEBOOKS_OBRIGATORIOS:
        aliases = {
            _normalizar_chave_canal_tg(info.get("titulo")),
            _normalizar_chave_canal_tg(info.get("username")),
            str(info.get("id") or ""),
        }
        if not (aliases & chaves_existentes):
            titulo_canal = str(info.get("titulo") or info.get("username") or "").strip()
            if titulo_canal:
                canais_limpos.append(titulo_canal)
                chaves_existentes.add(_normalizar_chave_canal_tg(titulo_canal))
    padrao["canais_telegram"] = canais_limpos
    return padrao


CONFIG = carregar_config()


def normalizar(texto):
    t = str(texto or "").lower()
    # remove acentos simples para matching robusto
    rep = str.maketrans("áàâãéêíóôõúüç", "aaaaeeiooouuc")
    return t.translate(rep)


@lru_cache(maxsize=8192)
def _normalizar_para_termos(texto):
    t = normalizar(texto)
    t = "".join(c for c in unicodedata.normalize("NFKD", t) if not unicodedata.combining(c))
    t = re.sub(r"[^a-z0-9]+", " ", t)
    return re.sub(r"\s+", " ", t).strip()


def _compactar_para_trava(texto):
    return re.sub(r"[^a-z0-9]", "", _normalizar_para_termos(texto))


def _limpar_sufixo_regra_trava(termo):
    t = str(termo or "").strip()
    t = re.sub(r"\s*\(\s*s[oó]\s*bug\s*\)\s*$", "", t, flags=re.IGNORECASE)
    t = re.sub(r"\s*\(\s*bloqueado[^)]*\)\s*$", "", t, flags=re.IGNORECASE)
    t = re.sub(r"\s*(?:bloq\.?\s*total|bloqueio\s+total|bloqueado\s+total)\s*$", "", t, flags=re.IGNORECASE)
    return t.strip()


def _contem_termo(texto, termos):
    t = _normalizar_para_termos(texto)
    if not t:
        return False
    t_compacto = re.sub(r"[^a-z0-9]", "", t)
    for termo in termos or []:
        tn = _normalizar_para_termos(_limpar_sufixo_regra_trava(termo))
        if not tn:
            continue
        padrao = r"(?<![a-z0-9])" + re.escape(tn) + r"(?:s|es)?(?![a-z0-9])"
        if re.search(padrao, t):
            return True
        tn_compacto = re.sub(r"[^a-z0-9]", "", tn)
        if tn_compacto == "ebook" and "notebook" in t_compacto:
            continue
        if len(tn_compacto) >= 5 and tn_compacto in t_compacto:
            return True
    return False


TERMOS_PARFUM_DIRETOS = (
    "parfum", "perfume", "perfumes", "edp", "edt", "edc", "eau de parfum",
    "eau de toilette", "eau de cologne", "colonia", "deo colonia",
    "desodorante colonia", "fragrancia", "body splash",
)
TERMOS_PARFUM_MARCAS = (
    "paco rabanne", "carolina herrera", "dior", "chanel", "malbec",
    "eudora", "boticario", "natura",
)


def _titulo_eh_perfume(texto):
    norm = _normalizar_para_termos(texto)
    if not norm:
        return False
    compacto = re.sub(r"[^a-z0-9]", "", norm)
    for termo in TERMOS_PARFUM_DIRETOS:
        tn = _normalizar_para_termos(termo)
        if not tn:
            continue
        if re.search(r"(?<![a-z0-9])" + re.escape(tn) + r"(?:s|es)?(?![a-z0-9])", norm):
            return True
        tn_compacto = re.sub(r"[^a-z0-9]", "", tn)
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
            tn_compacto = re.sub(r"[^a-z0-9]", "", tn)
            if len(tn_compacto) >= 4 and tn_compacto in compacto:
                return True
    return False


def _validar_trava_so_bug_termo(texto, termo, preco, preco_original=None):
    tn = _normalizar_para_termos(_limpar_sufixo_regra_trava(termo))
    if "placa mae" in tn:
        try:
            if preco is None or float(preco) > PRECO_MAX_PLACA_MAE:
                return True, "bloqueado_trava_so_bug_placa_mae"
        except (TypeError, ValueError):
            return True, "bloqueado_trava_so_bug_placa_mae"
    if "ar condicionado" in tn:
        try:
            if preco is None or float(preco) > PRECO_MAX_AR_CONDICIONADO:
                return True, "bloqueado_trava_so_bug_ar_condicionado"
        except (TypeError, ValueError):
            return True, "bloqueado_trava_so_bug_ar_condicionado"
    try:
        if preco is None or float(preco) <= 0:
            return True, "bloqueado_trava_so_bug"
    except (TypeError, ValueError):
        return True, "bloqueado_trava_so_bug"
    ok60, _pct, _orig, _atual = _desconto_bug_comprovado(texto, preco, preco_original)
    if ok60:
        return False, None
    return True, "bloqueado_trava_so_bug"


TERMO_TRAVA_BRINQUEDOS_AGRUPADA = (
    "Brinquedo, lego, hot wheels, infantil, boneca, boneco, mini moto, "
    "triciclo, carrinho elétrico, nerf, pelúcia, skatenet, patinete, skate, "
    "patins, roller, bicicleta infantil, hoverboard, velocipede, gangorra, "
    "escorregador, piscina infantil, barraca infantil"
)

_TRAVAS_SISTEMA_PADRAO = [
    {"termo": "Fone de Ouvido", "modo": "ate", "valor": 30.0},
    {"termo": "Tênis", "modo": "ate", "valor": 300.0},
    {"termo": "Batedeira", "modo": "ate", "valor": 100.0},
    {"termo": "Fritadeira", "modo": "ate", "valor": 300.0},
    {"termo": "Secador de Cabelo", "modo": "ate", "valor": 50.0},
    {"termo": "Perfume", "modo": "ate", "valor": 100.0},
    {"termo": "comida", "modo": "bug"},
    {"termo": "alimento", "modo": "bug"},
    {"termo": "panettone", "modo": "bug"},
    {"termo": "chocolate", "modo": "bug"},
    {"termo": "biscoito", "modo": "bug"},
    {"termo": "café consumível", "modo": "bug"},
    {"termo": "doce", "modo": "bug"},
    {"termo": "bombom", "modo": "bug"},
    {"termo": "snack", "modo": "bug"},
    {"termo": "massa", "modo": "bug"},
    {"termo": "arroz", "modo": "bug"},
    {"termo": "feijão", "modo": "bug"},
    {"termo": "azeite", "modo": "bug"},
    {"termo": "ketchup", "modo": "bug"},
    {"termo": "damasco", "modo": "bug"},
    {"termo": "whey", "modo": "bug"},
    {"termo": "suplemento alimentício", "modo": "bug"},
    {"termo": "bebidas", "modo": "bug"},
    {"termo": "relógio", "modo": "bug"},
    {"termo": "relogio", "modo": "bug"},
    {"termo": "smartwatch", "modo": "bug"},
    {"termo": "smart watch", "modo": "bug"},
    {"termo": "watch", "modo": "bug"},
    {"termo": "pro diver", "modo": "bug"},
    {"termo": "quartzo", "modo": "bug"},
    {"termo": "cronógrafo", "modo": "bug"},
    {"termo": "pulseira inteligente", "modo": "bug"},
    {"termo": "mi band", "modo": "bug"},
    {"termo": "amazfit", "modo": "bug"},
    {"termo": "brinquedo", "modo": "bug"},
    {"termo": "boneco", "modo": "bug"},
    {"termo": "boneca", "modo": "bug"},
    {"termo": "carrinho", "modo": "bug"},
    {"termo": "lego", "modo": "bug"},
    {"termo": "hot wheels", "modo": "bug"},
    {"termo": "blocos de montar", "modo": "bug"},
    {"termo": "bloco de montar", "modo": "bug"},
    {"termo": "brick shop", "modo": "bug"},
    {"termo": "mega construx", "modo": "bug"},
    {"termo": "playmobil", "modo": "bug"},
    {"termo": "funko", "modo": "bug"},
    {"termo": "action figure", "modo": "bug"},
    {"termo": "cama elástica", "modo": "bug"},
    {"termo": "pula pula", "modo": "bug"},
    {"termo": "mini moto", "modo": "bug"},
    {"termo": "triciclo", "modo": "bug"},
    {"termo": "nerf", "modo": "bug"},
    {"termo": "pelúcia", "modo": "bug"},
    {"termo": "skatenet", "modo": "bug"},
    {"termo": "patinete", "modo": "bug"},
    {"termo": "skate", "modo": "bug"},
    {"termo": "patins", "modo": "bug"},
    {"termo": "bicicleta infantil", "modo": "bug"},
    {"termo": "hoverboard", "modo": "bug"},
    {"termo": "massa de modelar", "modo": "bug"},
    {"termo": "quebra-cabeça", "modo": "bug"},
    {"termo": "jogo de tabuleiro", "modo": "bug"},
    {"termo": "microfone", "modo": "bug"},
    {"termo": "mic condensador", "modo": "bug"},
    {"termo": "lapela", "modo": "bug"},
    {"termo": "hyperx solocast/quadcast", "modo": "bug"},
    {"termo": "chaleira elétrica", "modo": "bug"},
    {"termo": "chaleira eletrica", "modo": "bug"},
    {"termo": "chaleira", "modo": "bug"},
    {"termo": "jarra elétrica", "modo": "bug"},
    {"termo": "robô aspirador", "modo": "bug"},
    {"termo": "robo aspirador", "modo": "bug"},
    {"termo": "aspirador robô", "modo": "bug"},
    {"termo": "umidificador de ar", "modo": "bug"},
    {"termo": "umidificador", "modo": "bug"},
    {"termo": "difusor umidificador", "modo": "bug"},
    {"termo": "extratora", "modo": "bug"},
    {"termo": "higienizadora portátil", "modo": "bug"},
    {"termo": "higienizadora portatil", "modo": "bug"},
    {"termo": "extratora portátil", "modo": "bug"},
    {"termo": "mala de viagem", "modo": "bug"},
    {"termo": "mala bordo", "modo": "bug"},
    {"termo": "conjunto de malas", "modo": "bug"},
    {"termo": "bagagem", "modo": "bug"},
    {"termo": "Sanduicheira", "modo": "bug"},
    {"termo": "Ferro de Passar", "modo": "bug"},
    {"termo": "Grill", "modo": "bug"},
    {"termo": "Garrafa / Copo / Coqueteleira", "modo": "bug"},
    {"termo": "Fechadura", "modo": "bug"},
    {"termo": "Peças Auto / Moto / Caminhão", "modo": "bug"},
    {"termo": "Liquidificador", "modo": "bug"},
    {"termo": "Itens de Pet", "modo": "bug"},
    {"termo": "Joias e Afins", "modo": "ate", "valor": 100.0},
    {"termo": "Placa de Vídeo", "modo": "bug"},
    {"termo": "livro", "modo": "bug"},
    {"termo": "livros", "modo": "bug"},
    {"termo": "ebook", "modo": "bug"},
    {"termo": "manga", "modo": "bug"},
    {"termo": "hq", "modo": "bug"},
    {"termo": "biografia", "modo": "bug"},
    {"termo": "romance", "modo": "bug"},
    {"termo": "ficção", "modo": "bug"},
    {"termo": "gabinete", "modo": "bug"},
]

_TRAVAS_SISTEMA_PADRAO.extend({"termo": _t, "modo": "total"} for _t in TERMOS_BLOQUEIO_TOTAL_INFANTIL)

TRAVAS_ATIVAS = []
TRAVAS_ATIVAS_LOCK = threading.RLock()


def _travas_padrao_por_termo():
    return {_normalizar_para_termos(d.get("termo")): d for d in _TRAVAS_SISTEMA_PADRAO}


def _e_termo_trava_padrao(termo):
    tn = _normalizar_para_termos(termo)
    return bool(tn) and tn in _travas_padrao_por_termo()


FILTROS_DINAMICOS_PATH = BASE_DIR / "filtros_dinamicos.json"
FILTROS_LOCK = threading.RLock()
_BACKUP_AUTOMATICO_ATIVO = threading.Event()
_BACKUP_MSG_ID = None

TRAVAS_BACKUP_PATH = BASE_DIR / "REATOR" / "filtros_ativos_backup.json"
_TRAVAS_BACKUP_CACHE = {"mtime": None, "dados": None}


def _carregar_backup_travas_arquivo():
    try:
        if not TRAVAS_BACKUP_PATH.exists():
            return {}
        mtime = TRAVAS_BACKUP_PATH.stat().st_mtime
        if _TRAVAS_BACKUP_CACHE.get("mtime") == mtime and _TRAVAS_BACKUP_CACHE.get("dados") is not None:
            return _TRAVAS_BACKUP_CACHE["dados"]
        bruto = json.loads(TRAVAS_BACKUP_PATH.read_text(encoding="utf-8-sig") or "{}")
        if not isinstance(bruto, dict):
            bruto = {}
        _TRAVAS_BACKUP_CACHE["mtime"] = mtime
        _TRAVAS_BACKUP_CACHE["dados"] = bruto
        return bruto
    except Exception as e:
        log.warning("Falha ao ler backup de travas %s: %s", TRAVAS_BACKUP_PATH, e)
        return {}


def _trava_modo_normalizado(modo):
    m = str(modo or "").strip().lower()
    if m in ("ate", "até"):
        return "ate"
    if m == "acima":
        return "acima"
    if m in ("total", "bloqueio_total", "bloqueio total"):
        return "total"
    if m in ("bug", "so_bug", "so bug", "só bug", "apenas_bug", "apenas bug"):
        return "bug"
    if not m:
        return "bug"
    return "invalido"


def _chaves_travas_padrao_exatas():
    chaves = set()
    for padrao in _TRAVAS_SISTEMA_PADRAO:
        tn = _normalizar_para_termos(padrao.get("termo"))
        if not tn:
            continue
        modo = _trava_modo_normalizado(padrao.get("modo"))
        valor = None
        if modo in ("ate", "acima"):
            try:
                valor = round(float(padrao.get("valor")), 2)
            except (TypeError, ValueError):
                valor = None
        chaves.add((modo, tn, valor))
    return chaves


def _coletar_travas_dinamicas_salvas(chat_id=None):
    fontes = []
    try:
        fontes.append(_ler_escopo_filtros(chat_id))
    except Exception:
        pass
    try:
        fontes.append(_carregar_backup_travas_arquivo())
    except Exception:
        pass
    padrao_exato = _chaves_travas_padrao_exatas()
    entradas = []
    vistos = set()

    def _adicionar(termo, modo, valor=None, ativo=True, fid=None):
        termo_s = str(termo or "").strip()
        tn = _normalizar_para_termos(_limpar_sufixo_regra_trava(termo_s))
        if not tn:
            return
        modo_n = _trava_modo_normalizado(modo)
        valor_n = None
        if modo_n in ("ate", "acima"):
            try:
                valor_n = round(float(valor), 2)
            except (TypeError, ValueError):
                return
            if valor_n < 0:
                return
        if (modo_n, tn, valor_n) in padrao_exato:
            return
        chave = (modo_n, tn)
        if chave in vistos:
            return
        vistos.add(chave)
        entradas.append({
            "termo": termo_s,
            "termo_norm": tn,
            "modo": modo_n,
            "valor": valor_n,
            "ativo": bool(ativo),
            "origem": "dinamica",
            "fid": fid,
        })

    for fonte in fontes:
        if not isinstance(fonte, dict):
            continue
        for item in fonte.get("bloqueados_total") or []:
            if isinstance(item, dict):
                _adicionar(
                    item.get("termo") or item.get("item"),
                    "total",
                    ativo=bool(item.get("ativo", True)),
                    fid=item.get("fid"),
                )
            else:
                _adicionar(item, "total")
        for chave, modo in (("bloqueados_ate", "ate"), ("bloqueados_acima", "acima")):
            for entrada in fonte.get(chave) or []:
                if isinstance(entrada, dict):
                    _adicionar(
                        entrada.get("termo") or entrada.get("item"),
                        modo,
                        entrada.get("valor") if entrada.get("valor") is not None else entrada.get("limite"),
                        ativo=bool(entrada.get("ativo", True)),
                        fid=entrada.get("fid"),
                    )
        for item in fonte.get("travas_so_bug") or []:
            if isinstance(item, dict):
                _adicionar(
                    item.get("termo") or item.get("item"),
                    "bug",
                    ativo=bool(item.get("ativo", True)),
                    fid=item.get("fid"),
                )
            else:
                _adicionar(item, "bug")
    return entradas


def _sincronizar_travas_ativas(chat_id=None):
    try:
        escopo = _ler_escopo_filtros(chat_id)
        liberados = {_normalizar_para_termos(t) for t in (escopo.get("liberados_override") or [])}
    except Exception:
        liberados = set()
    novas = []
    for padrao in _TRAVAS_SISTEMA_PADRAO:
        termo = str(padrao.get("termo") or "").strip()
        tn = _normalizar_para_termos(termo)
        if not tn:
            continue
        modo = _trava_modo_normalizado(padrao.get("modo"))
        valor = None
        if modo in ("ate", "acima"):
            try:
                valor = round(float(padrao.get("valor")), 2)
            except (TypeError, ValueError):
                valor = None
        novas.append({
            "termo": termo,
            "termo_norm": tn,
            "modo": modo,
            "valor": valor,
            "ativo": tn not in liberados,
            "origem": "padrao",
            "fid": None,
        })
    for entrada in _coletar_travas_dinamicas_salvas(chat_id):
        entrada = dict(entrada)
        entrada["ativo"] = bool(entrada.get("ativo", True)) and (entrada.get("termo_norm") not in liberados)
        novas.append(entrada)
    with TRAVAS_ATIVAS_LOCK:
        TRAVAS_ATIVAS[:] = novas
    return TRAVAS_ATIVAS


def _listas_travas_unificadas(chat_id=None):
    _sincronizar_travas_ativas(chat_id)
    total, ate, acima, so_bug = [], [], [], []
    for entrada in list(TRAVAS_ATIVAS):
        if not isinstance(entrada, dict) or not entrada.get("ativo", True):
            continue
        termo = str(entrada.get("termo") or "").strip()
        tn = _normalizar_para_termos(_limpar_sufixo_regra_trava(termo))
        if not tn:
            continue
        modo = entrada.get("modo")
        if modo == "invalido":
            total.append(tn)
        elif modo == "total":
            total.append(tn)
        elif modo == "ate":
            ate.append({"termo": termo, "valor": entrada.get("valor"), "ativo": True})
        elif modo == "acima":
            acima.append({"termo": termo, "valor": entrada.get("valor"), "ativo": True})
        else:
            so_bug.append(tn)
    return {"total": total, "ate": ate, "acima": acima, "so_bug": so_bug}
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
            bruto = json.loads(FILTROS_DINAMICOS_PATH.read_text(encoding="utf-8-sig") or "{}")
            return _normalizar_filtros_dinamicos(bruto)
    except Exception as e:
        log.warning("Falha ao ler filtros_dinamicos.json: %s", e)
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
        "pecas auto", "peca auto", "autopecas", "carro", "moto", "caminhao", "pneu", "pneus",
        "desforcimetro", "torqueador", "torquimetro", "soquete", "soquetes", "chave de roda",
        "macaco hidraulico", "oleo de motor", "bateria automotiva", "capacete",
        "escapamento", "amortecedor", "kit relacao",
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
    "autopecas": "pecas_automotivas", "pecas auto moto caminhao": "pecas_automotivas",
    "carro": "pecas_automotivas", "moto": "pecas_automotivas",
    "caminhao": "pecas_automotivas", "desforcimetro": "pecas_automotivas",
    "torqueador": "pecas_automotivas", "torquimetro": "pecas_automotivas",
    "soquete": "pecas_automotivas", "soquetes": "pecas_automotivas",
    "chave de roda": "pecas_automotivas", "macaco hidraulico": "pecas_automotivas",
    "oleo de motor": "pecas_automotivas", "bateria automotiva": "pecas_automotivas",
    "capacete": "pecas_automotivas", "retrovisor": "pecas_automotivas",
    "escapamento": "pecas_automotivas", "amortecedor": "pecas_automotivas",
    "pastilha de freio": "pecas_automotivas", "kit relacao": "pecas_automotivas",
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
        dados = json.dumps(FILTROS_DINAMICOS, ensure_ascii=False, indent=2)
    tmp = FILTROS_DINAMICOS_PATH.with_suffix(".json.tmp")
    tmp.write_text(dados, encoding="utf-8")
    os.replace(tmp, FILTROS_DINAMICOS_PATH)


def salvar_filtros_dinamicos():
    try:
        with FILTROS_LOCK:
            _gravar_filtros_dinamicos_arquivo()
    except Exception as e:
        log.warning("Falha ao salvar filtros_dinamicos.json: %s", e)
    if _BACKUP_AUTOMATICO_ATIVO.is_set():
        threading.Thread(target=_backup_filtros_fixado, name="backup-filtros", daemon=True).start()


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
        # v11.0: grupo removido no painel (ex: "Garrafa / Copo / Coqueteleira")
        # libera qualquer termo individual do grupo
        partes = [p.strip() for p in str(termo or "").split("/") if p.strip()]
        if len(partes) > 1 and _contem_termo(texto, partes):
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


def _termo_dyn_combina(termo, texto):
    """v8.7: travas de jogos (ex: 'jogos de pc') casam tambem com plataformas/lojas/titulos.
    v9.0: trava 'Fone de Ouvido' casa com fone/earbuds/tws."""
    partes = [p.strip() for p in str(termo or "").split(",") if p.strip()]
    if _contem_termo(texto, partes or [termo]):
        return True
    tn = _normalizar_para_termos(termo)
    if tn in ("parfum", "perfume", "perfumes", "parfuns") and _titulo_eh_perfume(texto):
        return True
    if _termo_dyn_e_fone(termo) and _contem_termo(texto, TERMOS_FONE_BLOQUEIO):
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
        if preco is not None and float(preco) > limite + 1e-9:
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


_UNIDADES_TECNICAS_PRECO_MULTI = (
    r"ghz|mhz|khz|hz|tb|gb|mb|mah|ah|mm³|cm³|m³|mm3|cm3|m3|mm|cm|kg|ml|"
    r"litros?|gramas?|watts?|kw|volts?|btus?|polegadas?|pol|inch|"
    r"dias?|horas?|min|meses?|anos?|rpm|fps|db|nm|un|pcs|pe[cç]as?|mp|\"|”|″|''|★"
)
_UNIDADES_TECNICAS_PRECO_SINGLE = r"a|v|w|g|l|m|h"
_ROTULOS_TECNICOS_PRECO = (
    r"tela(?:\s+(?:hd|fhd|full\s+hd|amoled|oled|ips|lcd))?|display|visor|"
    r"amoled|oled|ips|lcd|vers[aã]o|version|bluetooth|bt|ip|gera[cç][aã]o|gen|"
    r"nota|avalia[cç][aã]o|estrelas|modelo|s[eé]rie|ano|usb|hdmi|wi-?fi"
)


def _remover_ruido_preco(texto):
    """Remove parcelas, dimensoes, especificacoes tecnicas e ruidos antes de extrair preco."""
    t = str(texto or "")
    t = re.sub(r"(?i)&nbsp;|&#160;|&amp;", " ", t)
    num = r"[0-9]{1,3}(?:\.[0-9]{3})+(?:,[0-9]{1,2})?|[0-9]+(?:[.,][0-9]{1,2})?"
    t = re.sub(
        rf"(?i)\b(?:em\s+)?(?:at[eé]\s+)?\d{{1,2}}\s*x\b(?:\s+(?:sem\s+juros|s/\s*juros|de|por|apenas|no\s+cart[aã]o|no\s+pix)){{0,5}}\s*:?\s*(?:apenas\s+)?(?:r\$\s*)?(?:{num})",
        " ",
        t,
    )
    t = re.sub(rf"(?i)\b\d{{1,2}}\s*x\s*:?\s*r\$\s*(?:{num})", " ", t)
    t = re.sub(
        rf"(?i)(?<![\d.,])(?:{num})\s*(?:mm|cm|m)?\s*[x×]\s*(?:{num})\s*(?:mm|cm|m)?(?:\s*[x×]\s*(?:{num})\s*(?:mm|cm|m)?)?\s*(?:mm³|cm³|m³|mm3|cm3|m3|mm|cm|m)?",
        " ",
        t,
    )
    t = re.sub(
        rf"(?i)(?<![\d.,])(?:{num})\s*(?:{_UNIDADES_TECNICAS_PRECO_MULTI})(?![a-z0-9])",
        " ",
        t,
    )
    t = re.sub(
        rf"(?i)(?<![\d.,])(?:{num})(?:{_UNIDADES_TECNICAS_PRECO_SINGLE})(?![a-z0-9])",
        " ",
        t,
    )
    t = re.sub(
        rf"(?i)\b(?:{_ROTULOS_TECNICOS_PRECO})\s*[:=]?\s*(?:{num})(?:\s*(?:{_UNIDADES_TECNICAS_PRECO_MULTI}))?",
        " ",
        t,
    )
    t = re.sub(
        rf"(?i)\([^)]*(?:unidade|cada|/\s*un(?:idade)?)[^)]*\)",
        " ",
        t,
    )
    t = re.sub(
        rf"(?i)\b(?:unidade|cada)\s+por\s+r\$\s*(?:{num})",
        " ",
        t,
    )
    t = re.sub(
        rf"(?i)\bpor\s+r\$\s*(?:{num})\s*\([^)]*(?:unidade|cada|/\s*un(?:idade)?)[^)]*\)",
        " ",
        t,
    )
    t = re.sub(
        rf"(?i)(?<![a-z])r\$\s*(?:{num})\s*(?:/\s*un(?:idade)?|por\s+un(?:idade)?)\b",
        " ",
        t,
    )
    t = re.sub(
        rf"(?i)r\$\s*(?:{num})\s*(?:a\s+mais\s+)?no\s+cart[aã]o\b",
        " ",
        t,
    )
    t = re.sub(
        rf"(?i)\btotal\s+parcelado\s*:?\s*r\$\s*(?:{num})",
        " ",
        t,
    )
    t = re.sub(
        rf"(?i)\b(?:em\s+)?(?:at[eé]\s+)?\d{{1,2}}\s*x(?:\s+(?:sem\s+juros|s/\s*juros|de|por|apenas|no\s+cart[aã]o|no\s+pix)){{0,4}}\s*:?\s*(?:apenas\s+)?r\$\s*(?:{num})",
        " ",
        t,
    )
    t = re.sub(
        rf"(?i)r\$\s*(?:{num})\s*(?:de\s+)?(?:frete|entrega)\b",
        " ",
        t,
    )
    t = re.sub(
        rf"(?i)\b(?:frete|entrega)\b(?:\s+(?:gr[aá]tis))?(?:\s*(?:de|por|a partir de|:))?\s*r\$\s*(?:{num})",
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
    t = re.sub(
        rf"(?i)\(\s*(?:r\$\s*)?(?:{num})\s*(?:cada|por\s+un(?:idade)?|/\s*un(?:idade)?|a\s+un(?:idade)?|un(?:idade)?)\s*\)",
        " ",
        t,
    )
    t = re.sub(
        rf"(?i)(?:r\$\s*)?(?:{num})\s*(?:cada|/\s*un(?:idade)?)\b",
        " ",
        t,
    )
    return t


def _num_br_valido(bruto, tem_rs=False):
    s = str(bruto or "").strip()
    if not s:
        return False
    if "," in s:
        return bool(re.fullmatch(r"\d{1,3}(?:\.\d{3})*,\d{1,2}|\d+,\d{1,2}", s))
    if "." in s:
        if re.fullmatch(r"\d{1,3}(?:\.\d{3})+", s):
            return True
        return bool(tem_rs and re.fullmatch(r"\d+\.\d{1,2}", s))
    if not re.fullmatch(r"\d+", s):
        return False
    if not tem_rs:
        try:
            return int(s) >= 10
        except Exception:
            return False
    return True


def _limpar_linhas_nao_preco(texto):
    linhas_ok = []
    kw_ignorar = ("cupom", "ative o cupom", "off", "%", "frete", "1a compra", "1ª compra", "primeira compra", "parcel", "10x", "12x", "juros")
    for linha in str(texto or "").splitlines():
        ll = linha.lower()
        tem_moeda = bool(re.search(r"r\$|brl", ll))
        if any(k in ll for k in kw_ignorar) and not tem_moeda:
            continue
        linhas_ok.append(linha)
    return "\n".join(linhas_ok)


def _extrair_todos_precos(texto):
    t = _remover_ruido_preco(_limpar_linhas_nao_preco(texto))
    precos = []
    vistos = set()

    def _add(pos, val):
        if val is None or pos in vistos:
            return
        vistos.add(pos)
        precos.append((pos, val))

    padrao_rs = r"(?:R\$|BRL)\s*([0-9]{1,3}(?:\.[0-9]{3})+(?:,[0-9]{1,2})?|[0-9]+(?:,[0-9]{1,2})?|[0-9]+(?:\.[0-9]{1,2})?)"
    for m in re.finditer(padrao_rs, t, re.IGNORECASE):
        bruto = m.group(1)
        if not _num_br_valido(bruto, tem_rs=True):
            continue
        _add(m.start(1), _parse_brl(bruto))
    precos.sort(key=lambda x: x[0])
    return precos


def extrair_preco_atual_e_antigo(texto):
    """Retorna (atual, antigo) apenas quando houver comparacao explicita com R$."""
    t = _remover_ruido_preco(_limpar_linhas_nao_preco(texto))
    num = r"[0-9]{1,3}(?:\.[0-9]{3})+(?:,[0-9]{1,2})?|[0-9]+,[0-9]{1,2}|[0-9]+"
    orig_val = None
    orig_pos = None
    m_orig = re.search(rf"(?i)\b(?:de|era|antes|original|riscado)\s*:?\s*(?:R\$|BRL)\s*({num})", t)
    if m_orig and _num_br_valido(m_orig.group(1), tem_rs=True):
        orig_val = _parse_brl(m_orig.group(1))
        orig_pos = m_orig.start(1)
    cur_val = None
    m_cur = re.search(
        rf"(?i)\b(?:por|sai\s+por|fica\s+por|agora|caiu\s+para|apenas|no\s+pix|à\s*vista|a\s*vista|valor|pre[cç]o)\s*:?\s*(?:R\$|BRL)\s*({num})",
        t,
    )
    if m_cur and _num_br_valido(m_cur.group(1), tem_rs=True):
        cur_val = _parse_brl(m_cur.group(1))
    if orig_val is not None and cur_val is not None and orig_val > cur_val:
        return cur_val, orig_val
    if orig_val is not None:
        todos = _extrair_todos_precos(t)
        outros = [v for pos, v in todos if pos != orig_pos and v is not None and v > 0]
        if outros:
            atual = min(outros)
            if orig_val > atual:
                return atual, orig_val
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
    if cur_val is not None:
        return (cur_val, None)
    m_price = re.search(rf"(?i)\bR\$\s*({num})", t)
    if m_price and cur_val is None:
        cur_val = _parse_brl(m_price.group(1))
    if cur_val is not None:
        return (cur_val, None)
    todos_f = _extrair_todos_precos(t)
    if todos_f:
        return (todos_f[0][1], None)
    return (None, None)


def extrair_preco(texto):
    """Extrai preco em BRL somente com indicador monetario explicito."""
    t = _remover_ruido_preco(texto)
    atual, _ = extrair_preco_atual_e_antigo(t)
    if atual is not None:
        return atual
    precos = _extrair_todos_precos(t)
    vals = [v for _, v in precos if v is not None and v > 0]
    if not vals:
        return None
    val = vals[0] if len(vals) == 1 else min(vals)
    if val < 5.0:
        tem_rs = False
        for m in re.finditer(
            r"(?:R\$|BRL)\s*([0-9]{1,3}(?:\.[0-9]{3})+(?:,[0-9]{1,2})?|[0-9]+(?:,[0-9]{1,2})?|[0-9]+(?:\.[0-9]{1,2})?)",
            t,
            re.IGNORECASE,
        ):
            v = _parse_brl(m.group(1))
            if v is not None and abs(v - val) < 0.005:
                tem_rs = True
                break
        if not tem_rs:
            return None
    return val


def _parse_brl(bruto):
    if bruto is None:
        return None
    s = str(bruto).strip().replace("R$", "").replace(" ", "")
    if not s:
        return None
    if "," in s and "." in s:
        s = s.replace(".", "").replace(",", ".")
    elif "," in s:
        s = s.replace(",", ".")
    elif "." in s:
        partes = s.split(".")
        if len(partes) > 2 or (len(partes) == 2 and len(partes[1]) == 3):
            s = s.replace(".", "")
    try:
        return float(s)
    except Exception:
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


def _contem_palavra_proibida_integra(texto, termos):
    """Versao de seguranca: matching de termo inteiro, nao substring."""
    t = normalizar(texto)
    if not t:
        return False
    for termo in termos or []:
        tn = normalizar(termo)
        if not tn:
            continue
        padrao = r"(?<![a-z0-9])" + re.escape(tn) + r"(?:s|es)?(?![a-z0-9])"
        if re.search(padrao, t):
            return True
    return False

def contem_palavra_proibida(texto):
    # Usa matching de termo inteiro para evitar bloqueio por substring
    return _contem_palavra_proibida_integra(texto, CONFIG.get("palavras_proibidas", []))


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
    "mercado", "livre", "mercadolivre", "shein", "americanas",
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
    r"\bprograme\s+e\s+poupe\b",
    r"\bcancele\s+quando\s+quiser\b",
    r"\bno\s+pix\b",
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


def _juntar_palavras_picotadas(texto):
    """v9.8: agrupa palavras picotadas (And roid -> Android, Fech adura -> Fechadura, Per fume -> Perfume)."""
    t = str(texto or "")
    if not t:
        return t
    stop = {
        "de", "da", "do", "dos", "das", "e", "ou", "com", "sem", "para", "pra",
        "por", "no", "na", "nos", "nas", "em", "a", "o", "as", "os", "um", "uma",
        "ate", "mais", "que", "sua", "seu", "som", "led", "rgb", "usb", "pro",
        "max", "plus", "mini", "kit", "cor", "preto", "branco", "azul", "verde",
        "vermelho", "rosa", "novo", "nova", "original", "gamer", "casa", "porta",
        "mesa", "auto", "moto", "cafe", "agua", "leite", "pao", "ar", "tv",
    }
    prefixos = {
        "and", "per", "fech", "cel", "not", "comp", "smart", "blue", "key", "mouse",
        "tecl", "fone", "relog", "cade", "carr", "vent", "liquid", "micro", "cafe",
    }
    partes = t.split()
    saida = []
    i = 0
    while i < len(partes):
        if i + 1 < len(partes):
            a, b = partes[i], partes[i + 1]
            a_limpo = re.sub(r"[^A-Za-zÀ-ÿ]", "", a)
            b_limpo = re.sub(r"[^A-Za-zÀ-ÿ]", "", b)
            if (
                a == a_limpo and b == b_limpo
                and 2 <= len(a) <= 5 and 2 <= len(b) <= 6
                and b.lower() not in stop
                and ((a[0].isupper() and b.islower()) or a.lower() in prefixos)
            ):
                saida.append(a + b)
                i += 2
                continue
        saida.append(partes[i])
        i += 1
    return " ".join(saida)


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


def reagrupar_palavras_picotadas(titulo, link=None):
    """v9.9: tenta o titulo oficial limpo da loja (og:title / #productTitle / <title>) e, se nao houver,
    reagrupa automaticamente os pares/sequencias de fragmentos picotados como 'Mon itor' -> 'Monitor',
    'Sam sung' -> 'Samsung', 'ViewF inity' -> 'ViewFinity', 'And roid' -> 'Android', 'Note book' -> 'Notebook',
    'Pla ca' -> 'Placa', 'Fech adura' -> 'Fechadura', 'Per fume' -> 'Perfume', etc."""
    t = str(titulo or "").strip()
    if not t:
        return t

    def _possui_fragmentacao(texto):
        partes = texto.split()
        if len(partes) < 2:
            return False
        stop = {
            "de", "da", "do", "dos", "das", "e", "ou", "com", "sem", "para", "pra",
            "por", "no", "na", "nos", "nas", "em", "a", "o", "as", "os", "um", "uma",
            "ate", "mais", "que", "sua", "seu", "som", "led", "rgb", "usb", "pro",
            "max", "plus", "mini", "kit", "cor", "preto", "branco", "azul", "verde",
            "vermelho", "rosa", "novo", "nova", "original", "gamer", "casa", "porta",
            "mesa", "auto", "moto", "cafe", "agua", "leite", "pao", "ar", "tv",
        }
        prefixos = {
            "and", "per", "fech", "cel", "not", "comp", "smart", "blue", "key", "mouse",
            "tecl", "fone", "relog", "cade", "carr", "vent", "liquid", "micro", "cafe",
            "mon", "sam", "view", "head", "gab", "pla",
        }
        for i in range(len(partes) - 1):
            a, b = partes[i], partes[i + 1]
            a_limpo = re.sub(r"[^A-Za-zÀ-ÿ]", "", a)
            b_limpo = re.sub(r"[^A-Za-zÀ-ÿ]", "", b)
            if (
                a == a_limpo and b == b_limpo
                and 2 <= len(a) <= 5 and 2 <= len(b) <= 6
                and b.lower() not in stop
                and ((a[0].isupper() and b.islower()) or a.lower() in prefixos)
            ):
                return True
        return False

    if link and _possui_fragmentacao(t):
        try:
            oficial = _extrair_titulo_real_do_link(link, timeout=3)
            if oficial:
                oficial = re.sub(r"\s+", " ", str(oficial)).strip()
                if len(oficial) >= 6 and not _titulo_link_eh_generico(oficial):
                    return oficial
        except Exception:
            pass

    juntado = _juntar_palavras_picotadas(t)
    if juntado != t:
        return juntado
    return t


def sanitizar_titulo(texto):
    t = str(texto or "")
    t = re.split(
        r"(?i)\b(?:ative\s+o|cupom|cupons|resgate|use\s+o|vendido\s+por|ou\s+em\s+at[eé]|segue|siga)\b"
        r"|\(an[uú]ncio\)"
        r"|\b(?:de|por|sai\s+por|fica\s+por|agora|apenas|a\s+partir\s+de)\s*:?\s*r\$\s*\d"
        r"|\br\$\s*\d"
        r"|\b(?:em\s+)?at[eé]\s+\d{1,2}\s*x\b"
        r"|\b\d{1,2}\s*x\s+(?:de\s+)?(?:sem\s+juros\s+)?r\$"
        r"|\b\d{1,3}(?:\.\d{3})*\s*%\s*(?:off|de\s+desconto)\b",
        t,
        maxsplit=1,
    )[0]
    t = re.sub(r"\(\s*-\s*\d+%\s*\)", "", t)
    for _ in range(3):
        t = re.sub(r"\(\s*\)", "", t)
        t = re.sub(r"\[\s*\]", "", t)
        t = re.sub(r"(?i)\bfrete\s+gr[aá]tis\s*$", "", t.strip())
        t = re.sub(r"(?i)(?:\s+|^)ou\s*[.\-;:,]*\s*$", "", t.strip())
        t = re.sub(r"\s+", " ", t).strip(" -|:;,.")
    t = re.sub(r"\b(DE|POR)\s*:?\s*(R\$\s*)?\d+([.,]\d{1,2})?\s*$", "", t)
    t = re.sub(r"(?i)\b(?:de|por)\s*:?\s*$", "", t).strip(" -|:;,.")
    t = re.sub(r"^[A-ZÀ-Ú][^,]*,\s*no\s+precinho\s+", "", t)
    t = re.sub(r"\s+", " ", t).strip(" -|:;,.")
    return t



def limpar_nome_produto(texto):
    """Remove assinaturas/hashtags/canais e tenta deixar nome do produto limpo."""
    if not texto:
        return ""
    t = _remover_frases_meme_inicio(str(texto))
    t = _limpar_titulo_repetido(t)
    t = limpar_texto_para_analise(t) or t
    t = cortar_titulo_sujo(t)
    # remove urls e mencoes residuais
    t = re.sub(r"https?://\S+", " ", t)
    t = re.sub(r"t\.me/\S+", " ", t)
    t = re.sub(r"@[A-Za-z0-9_]+", " ", t)
    t = re.sub(r"#[A-Za-z0-9_?-?]+", " ", t)
    padroes_remove = [
        r"\bby\s+setup\s+perfeito\b",
        r"\bsetup\s+perfeito\b",
        r"\bgrupo\s+de\s+ofertas\b",
        r"\bcanal\s+de\s+ofertas\b",
        r"\btelegram\s+de\s+ofertas\b.*$",
        r"\bbot\s+de\s+desc\b.*$",
        r"\bentre\s+no\s+grupo\b",
        r"\bsiga\s+o\s+canal\b",
        r"\bresgate\s+todos\s+os\s+cupons\b",
        r"\bcupons?\s+mercado\s+livre\b",
        r"\bcupons?\s+shopee\b",
        r"\boff\s+acima\s+de\b",
        r"\bconfira\b.*$",
        r"\bclique\s+aqui\b.*$",
        r"\baproveite\b.*$",
        r"\blink\s+do\s+produto\b.*$",
        r"\bcoloque\s+no\b.*$",
        r"\bse\s+der\s+erro\b.*$",
        r"\buse\s+o\b.*$",
        r"\bpre[cç]o\s+(?:at[eé]|ate)\s+dura\s+estoqu\w*\b.*$",
        r"\bem\s+at[eé]\s+\d{1,2}\s*x\s*(?:de\s*)?(?:r\$\s*)?[0-9.,]*(?:\s*sem\s+juros)?",
        r"\b\d{1,2}\s*x\s*de\s*r\$\s*[0-9.,]+(?:\s*sem\s+juros)?",
        r"\bde\s*:?\s*(?:r\$\s*)?[0-9][0-9.,]*\s*(?:por|sai\s+por|fica\s+por|agora|caiu\s+para)\s*:?\s*(?:r\$\s*)?[0-9][0-9.,]*",
        r"\b(?:de|era|antes)\s*:?\s*r\$\s*[0-9.,]+",
        r"\b(?:por|sai\s+por|fica\s+por|a\s+partir\s+de|agora|caiu\s+para)\s*:?\s*r\$\s*[0-9.,]+",
        r"\b(?:por|apenas|a\s*vista|à\s*vista|sai\s+por|fica\s+por)\s*:?\s*(?:r\$\s*)?[0-9][0-9.,]*",
        r"\b[0-9][0-9.,]*\s*(?:à|a)\s*vista\b",
        r"\b(?:à|a)\s*vista\b",
        r"\br\$\s*[0-9.,]+",
        r"\bcupom\b\s*:?.*$",
        r"\buse\s+o\s+cupom\b.*$",
        r"\bresgate\s+o\s+cupom\b.*$",
        r"\bsegue\b.*$",
        r"\bsiga\b.*$",
        r"\bnosso\s+perfil\b.*$",
        r"\bperfil\s+do\s+ml\b.*$",
        r"\(\s*\+?\s*por\s*-?\s*\)",
        r"-?\s*(?:an)?[uú]ncio\b",
        r"\ban[uú]ncio\b",
        r"\bagora\b",
        r"\bpromo\b$",
    ]
    # Padrões para cortar título antes de instruções de app/moedas
    padroes_cortar_titulo = [
        r"(?i)selecione",
        r"(?i)preço\s*[-–]",
        r"(?i)preco\s*[-–]",
        r"(?i)preço-",
        r"(?i)preco-",
        r"(?i)valor usando",
        r"(?i)após abrir",
        r"(?i)apos abrir",
        r"(?i)use mais moedas",
        r"(?i)na aba moedas",
        r"(?i)na aba brasil",
        r"(?i)somente pelo app",
        r"(?i)link app",
        r"(?i)link:",
        r"(?i)cupom\s*:.*$",
        r"(?i)segue\b.*$",
        r"(?i)resgate",
        r"(?i)adicione ao carrinho",
        r"(?i)abra o link",
    ]
    for pat in padroes_cortar_titulo:
        t = re.sub(pat, " ", t, flags=re.IGNORECASE | re.MULTILINE)
    for pat in padroes_remove:
        t = re.sub(pat, " ", t, flags=re.IGNORECASE | re.MULTILINE)
    linhas = []
    for ln in t.splitlines():
        ln2 = ln.strip(" -|?\t")
        if not ln2:
            continue
        low = normalizar(ln2)
        if re.fullmatch(r"(?i)r\$\s*[0-9\.,]+", ln2):
            continue
        if re.fullmatch(r"[0-9\.,%xX ]+", ln2):
            continue
        if low in {"anuncio", "oferta", "promocao", "promo"}:
            continue
        linhas.append(ln2)
    t = " ".join(linhas) if linhas else t
    t = re.sub(r"\s+", " ", t).strip(" -|?")
    # remove emojis/simbolos soltos para nome
    t_limpo = re.sub(r"[^\w\s?-?\-\.,/()%+]", " ", t, flags=re.UNICODE)
    t_limpo = re.sub(r"\s+", " ", t_limpo).strip()
    t_limpo = sanitizar_titulo(t_limpo)
    t_limpo = _juntar_palavras_picotadas(t_limpo)
    if len(t_limpo) > 140:
        t_limpo = t_limpo[:137].rstrip() + "..."
    if not re.search(r"[A-Za-zÀ-ÿ]{2,}", t_limpo):
        return "Oferta"
    return t_limpo.strip() or "Oferta"


def nome_produto_valido(texto):
    """Exige nome real de produto (bloqueia banner so de cupom/imagem)."""
    nome = limpar_nome_produto(texto)
    t = normalizar(nome)
    # remove precos/valores isolados, mas preserva tokens tipo ps5/iphone15
    t = re.sub(r"r\$\s*[0-9\.,]+", " ", t)
    t = re.sub(r"(?<![a-z])\d+[\d\.,]*(?![a-z0-9])", " ", t)
    genericos = [
        "cupom", "cupons", "shopee", "mercado livre", "mercadolivre", "amazon", "magalu", "magazine luiza",
        "oferta", "ofertas", "promo", "promocao", "promo??o", "link", "clique", "aqui", "aproveite",
        "desconto", "descontos", "frete gratis", "frete grátis", "por", "de", "ate", "até",
    ]
    for g in genericos:
        t = f" {t} "
        t = t.replace(f" {g} ", " ")
    t = re.sub(r"[^a-z0-9\s]", " ", t)
    t = re.sub(r"\s+", " ", t).strip()
    letras = re.sub(r"[^a-z0-9]", "", t)
    # precisa ter nome real (>=8 chars uteis) com conteudo alfabetico suficiente
    # permite nomes curtos se contiverem token de produto conhecido
    tem_produto = contem_palavra_chave_nicho(nome) or tem_item_caro_real(nome) or eh_notebook_vip(nome)
    if tem_produto:
        return len(re.sub(r"[^a-z0-9]", "", t)) >= 2
    return len(t) >= 8 and len(re.sub(r"[^a-z]", "", t)) >= 2

def _titulo_produto_real(texto):
    nome = limpar_nome_produto(texto)
    if not nome_produto_valido(nome):
        return False
    t = _normalizar_para_termos(nome)
    tokens = [tok for tok in t.split() if len(tok) >= 2 and tok not in TERMOS_TITULO_GENERICO]
    return bool(tokens)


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
    # para links amazon/dp/ASIN, mantém apenas o ASIN com esquema e host oficiais
    m = re.search(
        r"^(?:https?:)?//(?:www\.)?amazon\.com(?:\.br)?/(?:dp|gp/product|gp/aw/d)/([A-Za-z0-9]{10})",
        url,
        re.IGNORECASE,
    )
    if m:
        return f"https://www.amazon.com.br/dp/{m.group(1).upper()}"
    if re.match(r"^(?:www\.)?amazon\.com(?:\.br)?/(?:dp|gp/product|gp/aw/d)/[A-Za-z0-9]{10}", url, re.IGNORECASE):
        m2 = re.search(r"/(?:dp|gp/product|gp/aw/d)/([A-Za-z0-9]{10})", url, re.IGNORECASE)
        if m2:
            return f"https://www.amazon.com.br/dp/{m2.group(1).upper()}"
    return url


TITULO_OFERTA_NORMAL = "🔥 <b>OFERTA ENCONTRADA</b>"
TITULO_ALERTA_VIP = "💻 <b>ALERTA PRIORITÁRIO — NOTEBOOK</b>"
TITULO_ALERTA_BUG = "🚨 <b>ALERTA DE BUG ENCONTRADO</b>"
TITULO_CUPONS_ATIVOS = "🎟️ <b>CUPONS ATIVOS</b>"


def _preco_simbolico_bug_valido(texto, preco):
    """Condicao A: 0 < preco <= 5, exceto R$ 1,99, comida/lixo/limpeza e livro."""
    if preco is None:
        return False
    try:
        p = float(preco)
    except (TypeError, ValueError):
        return False
    if not (0.0 < p <= 5.0):
        return False
    if abs(p - 1.99) < 0.005:
        return False
    try:
        categoria = categoria_produto_bloqueado(texto)
    except Exception:
        categoria = None
    if isinstance(categoria, tuple) and categoria:
        categoria = categoria[0]
    if categoria in ("comida_lixo_limpeza", "livro"):
        return False
    if _contem_termo(texto, TERMOS_COMIDA_LIXO_LIMPEZA):
        return False
    if _contem_termo(texto, TERMOS_LIVRO_BLOQUEIO) and not _eh_brinde_livro_notebook(texto):
        return False
    return True


def _eh_anuncio_multiopcao(texto):
    """Detecta listas de varias capacidades/versoes (ex.: 128GB 256GB 512GB 1TB 2TB)."""
    t = _normalizar_para_termos(texto)
    if not t:
        return False
    caps = {m.replace(" ", "") for m in re.findall(r"\b\d+(?:[.,]\d+)?\s*(?:gb|tb)\b", t)}
    if len(caps) >= 3:
        return True
    gb = {c for c in caps if c.endswith("gb")}
    tb = {c for c in caps if c.endswith("tb")}
    return len(tb) >= 2 or (len(tb) >= 1 and len(gb) >= 2)


def _desconto_real_bug_percentual(texto, preco, preco_antigo=None):
    """Condicao C: desconto real comprovado APENAS por preco antigo confirmado/estruturado (nao por 'De:' do anuncio)."""
    if preco is None or _eh_anuncio_multiopcao(texto):
        return 0.0
    try:
        p = float(preco)
    except (TypeError, ValueError):
        return 0.0
    if p <= 0:
        return 0.0
    referencias = []
    if preco_antigo is not None:
        try:
            v = float(preco_antigo)
            if v > p:
                referencias.append(v)
        except (TypeError, ValueError):
            pass
    # Nao extrai referencia de "De/Por" do texto/anuncio (evita falso bug por preco inflado).
    if not referencias:
        return 0.0
    ref = max(referencias)
    return ((ref - p) / ref) * 100.0 if ref > 0 else 0.0


def _eh_bug_real_para_titulo(texto, preco=None, preco_antigo=None, preco_antigo_confirmado=False):
    """Unico criterio para o selo de BUG: condicao A, B ou C, nunca palavras soltas."""
    texto_original = str(texto or "")
    if preco is None:
        try:
            preco = extrair_preco(texto_original)
        except Exception:
            preco = None
    if _contem_termo(texto_original, BUG_SINAIS_EXPLICITOS):
        return True
    if _preco_simbolico_bug_valido(texto_original, preco):
        return True
    if preco_antigo_confirmado and preco is not None and preco_antigo is not None:
        try:
            if float(preco_antigo) > float(preco):
                drop = (float(preco_antigo) - float(preco)) / float(preco_antigo) * 100.0
                if drop + 1e-9 >= 65.0:
                    return True
        except (TypeError, ValueError):
            pass
    try:
        _atual_q2, _orig_q2 = extrair_preco_atual_e_antigo(texto_original)
        if _atual_q2 is not None and _atual_q2 <= 0:
            return True
        if _orig_q2 is not None and _orig_q2 <= 0:
            return True
        # Preco absurdo: produto de alto valor com preco claramente errado
        _p_abs = float(preco) if preco is not None else (_atual_q2 if _atual_q2 is not None else None)
        _t_abs = _normalizar_para_termos(texto_original)
        _cats_alto = ("notebook", "laptop", "pc gamer", "computador", "desktop",
                      "tv", "televisao", "smart tv", "geladeira", "refrigerador", "freezer",
                      "celular", "smartphone", "iphone", "console", "playstation", "ps5", "ps4",
                      "xbox", "nintendo switch", "ar condicionado", "ar-condicionado")
        _eh_alto_valor = any(c in _t_abs for c in _cats_alto)
        if _p_abs is not None and _eh_alto_valor and 0 < _p_abs <= 300.0:
            return True
        if _p_abs is not None and _orig_q2 is not None and _orig_q2 >= 150.0 and 0 < _p_abs <= 15.0:
            return True
    except Exception:
        pass
    return False


def _promocao_geral_livre_ok(preco, preco_antigo):
    desconto_min = float(CONFIG.get("desconto_minimo_percentual", 0) or 0)
    original_min = float(CONFIG.get("preco_original_minimo", 0) or 0)
    if preco is None:
        return False, "sem_preco"
    try:
        atual = float(preco)
        original = float(preco_antigo) if preco_antigo is not None else 0.0
    except (TypeError, ValueError):
        if desconto_min > 0 or original_min > 0:
            return False, "promocao_geral_sem_preco_original"
        return True, "promocao_geral"
    if atual < 0:
        return False, "sem_preco"
    if original_min > 0 and (original <= 0 or original < original_min):
        return False, "promocao_geral_original_abaixo_minimo"
    if desconto_min > 0:
        if original <= atual:
            return False, "promocao_geral_sem_desconto"
        desconto_pct = (original - atual) / original * 100.0
        if desconto_pct + 1e-9 < desconto_min:
            return False, "promocao_geral_desconto_abaixo_minimo"
    return True, "promocao_geral"


def _resultado_promocao_geral_livre(nome_limpo, texto, preco, preco_antigo, chat_id=None):
    if _texto_casa_trava_configurada(nome_limpo, chat_id=chat_id) or _texto_casa_trava_configurada(texto, chat_id=chat_id):
        return True, preco, "promocao_geral", None
    try:
        p_geral = float(preco) if preco is not None else None
    except (TypeError, ValueError):
        p_geral = None
    if p_geral is not None and p_geral > _limite_preco_normal() + 1e-9:
        try:
            eh_bug60, _ = _eh_bug_ou_desconto_60(texto, p_geral, preco_antigo)
        except Exception:
            eh_bug60 = False
        if not eh_bug60:
            return False, preco, "teto_geral_4000", None
    ok_geral, motivo_geral = _promocao_geral_livre_ok(preco, preco_antigo)
    if ok_geral:
        return True, preco, "promocao_geral", None
    return False, preco, motivo_geral, None


def _avaliar_oferta_base(texto, preco=None, preco_antigo=None, chat_id=None):
    """Avaliacao unica usada pelo Telegram e pelo Mercado Livre.

    Retorna (ok, preco, motivo, tipo). A classificacao final do selo BUG e
    aplicada pelo wrapper avaliar_oferta() conforme criterio rigido A/B/C.
    """
    if not texto:
        return False, None, "vazio", None
    texto_limpo = limpar_texto_para_analise(texto)
    t = texto_limpo if texto_limpo else str(texto)
    nome_limpo = limpar_nome_produto(texto)
    _registrar_oferta_analisada_telemetria(nome_limpo or str(texto)[:95])
    t_norm = normalizar(t)
    # v10.8: BLOQUEIO_TOTAL de cafe vale tambem na avaliacao base (todas as fontes)
    if _eh_cafe_bloqueio_total(f"{texto} {nome_limpo}"):
        log.info("BLOQUEIO_TOTAL:cafe detectado em '%s'", str(texto or "")[:100])
        return False, preco, "BLOQUEIO_TOTAL:cafe", None
    _bloq_apenas_bug, _motivo_apenas_bug = _filtrar_apenas_bug_real(
        f"{texto} {nome_limpo}", preco, preco_antigo
    )
    if _bloq_apenas_bug:
        return False, preco, _motivo_apenas_bug, None
    if _motivo_apenas_bug:
        _preco_cat = preco
        if _preco_cat is None:
            _pc_cat, _ = extrair_preco_atual_e_antigo(t)
            _preco_cat = _pc_cat if _pc_cat is not None else extrair_preco(t)
        if _preco_cat is None and eh_oferta_de_graca(t):
            _preco_cat = 0.0
        return True, _preco_cat, _motivo_apenas_bug, "bug"
    # ---- BLOQUEIO PRIORITARIO FIXO E DINAMICO ----
    # 1. Headset: bloqueia se preco > 30, salvo override ou bug signal
    if "headset" in t_norm:
        preco_h = extrair_preco(t)
        if preco_h is not None and preco_h > 30.0:
            if not tem_sinal_bug_explicito(t) and not _filtro_em_override(t, chat_id=chat_id) and not _texto_tem_regra_dinamica(t, chat_id=chat_id):
                return False, preco_h, "headset_bloqueado_alto", None
    # 2. Livros, Aquabook, Activities: bloqueia se nao for notebook e preco > 1.99
    if not eh_notebook_vip(texto) and not contem_palavra_chave_notebook(texto):
        lower = t_norm.lower()
        keywords = ["livro", "aquabook", "atividades", "colorir", "historia", "historias",
                    "infantil", "box", "hq", "manga", "edicao de", "capa dura", "ubook"]
        if any(pal in lower for pal in keywords):
            preco_l = extrair_preco(t)
            if preco_l is not None and preco_l > 1.99:
                if not tem_sinal_bug_explicito(t) and not _filtro_em_override(t, chat_id=chat_id) and not _texto_tem_regra_dinamica(t, chat_id=chat_id):
                    return False, preco_l, "livro_bloqueado_alto", None
    # ------------------------------------------------
    preco_atual_q, preco_antigo_q = extrair_preco_atual_e_antigo(t)
    if preco is None:
        preco = extrair_preco(t)
    if preco is None and eh_oferta_de_graca(t):
        preco = 0.0
    if preco_antigo is None:
        preco_antigo = preco_antigo_q
    desconto_q = 0.0
    if preco is not None and preco_antigo is not None and preco_antigo > 0:
        desconto_q = (preco_antigo - preco) / preco_antigo

    loq = eh_lenovo_loq(nome_limpo)
    notebook_ctx = contem_palavra_chave_notebook(nome_limpo) or eh_notebook_vip(nome_limpo)

    # BLOQUEIO DE JOGOS (respeita liberacao na aba Travas & Bloqueios)
    if (item_de_jogo_bloqueado(nome_limpo) or item_de_jogo_bloqueado(t)) and not _filtro_em_override("jogos / midia fisica", chat_id=chat_id):
        if not _jogo_pode_passar(t, preco, preco_antigo):
            return False, preco, "jogo_bloqueado", None

    # trava: exige nome real de produto (bloqueia banner so de cupom/imagem/emoji)
    if not nome_produto_valido(texto):
        return False, preco, "sem_nome_produto", None

    # Bloqueio imediato: vitrines/resumos/listas/cupons
    bloqueios_vitrine = [
        "top 1", "top 2", "top 3", "top 5", "top 10",
        "achados exclusivos", "achados da manha", "achados da manh?", "achados do dia",
        "selecao de ofertas", "sele??o de ofertas", "resumo de ofertas",
        "promo relampago amazon", "promo relâmpago amazon",
        "cupons mercado livre", "cupons shopee", "off acima de",
        "compre 2", "leve 2", "leve 3", "lista:",
    ]
    if any(b in t_norm for b in bloqueios_vitrine):
        return False, preco, "bloqueio_vitrine", None

    if _contem_termo(nome_limpo, TERMOS_NAO_PRODUTO):
        return False, preco, "nao_produto", None

    # Trava de acessorios baratos de SSD/hardware (respeita liberacao na aba Travas & Bloqueios).
    if (_eh_acessorio_hardware_proibido(nome_limpo) or _eh_acessorio_hardware_proibido(t)) and not _filtro_em_override("acessorio / peca", chat_id=chat_id):
        return False, preco, "acessorio_hardware_proibido", None

    override_ativo = _filtro_em_override(nome_limpo, chat_id=chat_id) or _filtro_em_override(t, chat_id=chat_id)
    if override_ativo:
        tipo_override = "bug" if tem_sinal_bug_explicito(t) or eh_bug_urgente_alto_valor(nome_limpo, preco) else None
        return True, preco, "liberado_override", tipo_override

    bloqueado_din, motivo_din = aplicar_filtros_dinamicos(nome_limpo, preco, preco_antigo, chat_id=chat_id)
    if not bloqueado_din and nome_limpo != t:
        bloqueado_din, motivo_din = aplicar_filtros_dinamicos(t, preco, preco_antigo, chat_id=chat_id)
    if bloqueado_din:
        return False, preco, motivo_din or "bloqueado_dinamico", None

    categoria_bloqueada = None
    if not _texto_tem_regra_dinamica(nome_limpo or t, chat_id=chat_id) and not _texto_tem_regra_dinamica(t, chat_id=chat_id):
        categoria_bloqueada = categoria_produto_bloqueado(nome_limpo) or categoria_produto_bloqueado(t)
    if categoria_bloqueada:
        categoria, limite = categoria_bloqueada
        if categoria == "processador_usado":
            return False, preco, "processador_usado", None
        if categoria == "headset_acessorio":
            return False, preco, "acessorio_ou_peca", None
        if categoria == "fone_acessorio":
            return False, preco, "acessorio_ou_peca", None
        if _acessorio_mascara_categoria(nome_limpo or t, categoria):
            return False, preco, "acessorio_ou_peca", None
        if categoria in {"processador", "placa_mae", "monitor", "teclado"}:
            if eh_superfluo(nome_limpo) or eh_acessorio_ou_peca(nome_limpo) or eh_acessorio_barato(nome_limpo):
                return False, preco, "acessorio_ou_peca", None
        if categoria == "ventoinha_fan":
            if tem_sinal_bug_explicito(t) and preco is not None:
                return True, preco, "ventoinha_fan_bug_explicito", "bug"
            if preco is not None and 0.0 <= preco <= limite:
                return True, preco, "ventoinha_fan_bug_preco", "bug"
            if _eh_base_refrigerada_notebook(nome_limpo or t) and preco is not None and preco <= 120.0:
                return True, preco, "ventoinha_base_refrigerada", None
            return False, preco, "ventoinha_fan_bloqueado", None
        if tem_sinal_bug_explicito(t) and preco is not None:
            return True, preco, f"{categoria}_bug_explicito", "bug"
        if limite >= 0 and preco is not None and 0.0 <= preco <= limite:
            return True, preco, f"{categoria}_bug_preco", "bug"
        return False, preco, f"{categoria}_bloqueado", None

    if not produto_em_nicho(nome_limpo):
        if contem_proibida_bug_extremo(nome_limpo):
            return False, preco, "acessorio_ou_peca", None
        if tem_sinal_bug_explicito(t) and preco is not None:
            return True, preco, "bug_explicito_fora_nicho", "bug"
        if _preco_simbolico_bug_valido(nome_limpo or t, preco):
            if not eh_superfluo(nome_limpo) and not eh_acessorio_ou_peca(nome_limpo) and not eh_acessorio_barato(nome_limpo):
                return True, preco, "bug_preco_simbolico", "bug"
        if eh_superfluo(nome_limpo) or eh_acessorio_ou_peca(nome_limpo) or eh_acessorio_barato(nome_limpo):
            return False, preco, "acessorio_ou_peca", None
        if preco is not None and preco >= 0:
            return _resultado_promocao_geral_livre(nome_limpo, t, preco, preco_antigo, chat_id=chat_id)
        return False, preco, "sem_preco", None

    # Superfluos baratos (respeita liberacao na aba Travas & Bloqueios)
    if eh_superfluo(nome_limpo) and not (
        _filtro_em_override("superfluo", chat_id=chat_id)
        or _filtro_em_override("acessorio / peca", chat_id=chat_id)
    ):
        return False, preco, "superfluo", None

    # Acessorios/pecas (respeita liberacao na aba Travas & Bloqueios)
    if (eh_acessorio_ou_peca(nome_limpo) or eh_acessorio_barato(nome_limpo)) and not _filtro_em_override("acessorio / peca", chat_id=chat_id):
        return False, preco, "acessorio_ou_peca", None

    # REGRA EXCLUSIVA - MODELOS DE NOTEBOOK DO GRUPO NOTEBOOKS VIP
    vip_categoria = categoria_notebook_vip(nome_limpo)
    if vip_categoria:
        if preco is not None:
            if 0.0 <= preco <= 120.0:
                return True, preco, "bug_vip", "bug"
            maximo_vip = _limite_preco_notebook()
            if preco <= maximo_vip:
                return True, preco, "ok_vip", vip_categoria
            return False, preco, "preco_fora", vip_categoria
        return False, None, "sem_preco", vip_categoria

    if eh_bug_urgente_alto_valor(nome_limpo, preco):
        return True, preco, "bug_urgente_alto_valor", "bug"

    # REGRA A - PRECO ABSURDO DENTRO DOS NICHOS: R$ 0,00 a R$ 150,00
    preco_min_bug = max(0.0, float(CONFIG.get("bug_extremo_preco_min", 0)))
    preco_max_bug = float(CONFIG.get("bug_extremo_preco_max", 150))
    if preco is not None and preco_min_bug <= preco <= preco_max_bug:
        return True, preco, "bug_preco_baixo", "bug"

    # REGRA B - QUEDA BRUSCA COMPROVADA >= 65% OFF (de R$ X por R$ Y)
    desconto_min = float(CONFIG.get("bug_extremo_desconto_min", 65)) / 100.0
    if preco is not None and desconto_q >= desconto_min:
        return True, preco, "queda_brusca", "queda"

    # REGRA C - NOTEBOOKS / LENOVO LOQ
    if loq or notebook_ctx:
        maximo = _limite_preco_notebook()
        tipo = "loq" if loq else "notebook"
        if preco is not None:
            if preco <= maximo:
                return True, preco, "ok", tipo
            return False, preco, "preco_fora", tipo
        return False, None, "sem_preco", tipo

    if preco is not None and preco >= 0:
        return _resultado_promocao_geral_livre(nome_limpo, t, preco, preco_antigo, chat_id=chat_id)

    return False, preco, "sem_preco", None


def avaliar_oferta(texto, preco=None, preco_antigo=None, chat_id=None):
    """Wrapper final: aprovacao normal + selo BUG apenas nas condicoes A/B/C."""
    ok, preco_aval, motivo, tipo = _avaliar_oferta_base(
        texto, preco=preco, preco_antigo=preco_antigo, chat_id=chat_id
    )
    if not ok:
        return ok, preco_aval, motivo, tipo
    if str(motivo or "").startswith("APROVADO_BUG:"):
        return True, preco_aval, motivo, "bug"
    if _eh_bug_real_para_titulo(texto, preco_aval, preco_antigo=preco_antigo):
        return True, preco_aval, motivo, "bug"
    if tipo == "bug":
        try:
            vip_cat = categoria_notebook_vip(texto)
        except Exception:
            vip_cat = None
        return True, preco_aval, motivo, vip_cat or None
    return True, preco_aval, motivo, tipo


def mensagem_elegivel(texto, chat_id=None):
    return avaliar_oferta(texto, chat_id=chat_id)


def _carregar_alertados():
    try:
        if ALERTADOS_PATH.exists():
            data = json.loads(ALERTADOS_PATH.read_text(encoding="utf-8"))
            if isinstance(data, list):
                return set(str(x) for x in data if x)
            if isinstance(data, dict):
                return set(str(k) for k, v in data.items() if v)
    except Exception as e:
        log.warning("Falha ao ler alertados.json: %s", e)
    return set()


def _salvar_alertados():
    _dedup_gravar_snapshot(_dedup_snapshot_hoje())


# carrega dedup persistente
ENVIADOS.update(_carregar_alertados())


def _normalizar_link_dedup(url):
    url = limpar_url_produto(url)
    if not url:
        return ""
    try:
        p = urlparse(url)
        host = (p.netloc or "").lower()
        # remove www
        if host.startswith("www."):
            host = host[4:]
        path = p.path or "/"
        # remove trailing slash redundante
        if path != "/" and path.endswith("/"):
            path = path[:-1]
        # remove params de rastreio comuns
        # mantem apenas params "essenciais" (nenhum por padrao)
        return f"{host}{path}".lower()
    except Exception:
        return url.lower()


def _titulo_dedup(texto):
    t = limpar_nome_produto(texto).lower()
    t = re.sub(r"[^a-z0-9\s]", " ", t)
    t = re.sub(r"\s+", " ", t).strip()
    return t[:50]


def normalizar_link_produto(link):
    link = str(link or "").strip()
    if not link:
        return ""
    try:
        link_limpo = link.split("#")[0].strip()
        from urllib.parse import urlsplit, urlunsplit, parse_qsl, urlencode
        parts = urlsplit(link_limpo)
        host = (parts.netloc or "").lower().split("@")[-1].split(":")[0]
        host_sem_www = host[4:] if host.startswith("www.") else host
        path = parts.path or "/"
        if "shopeemobile" in host_sem_www or "trackingsdk" in host_sem_www:
            return ""
        if "shopee" in host_sem_www:
            m = re.search(r"/product/(\d+)/(\d+)", path)
            if not m:
                m = re.search(r"-i\.(\d+)\.(\d+)", path)
            if m:
                return f"https://shopee.com.br/product/{m.group(1)}/{m.group(2)}"
            return ""
        if host_sem_www.endswith("amazon.com.br") or host_sem_www == "amazon.com" or host_sem_www.endswith(".amazon.com"):
            path_amz = re.split(r"/ref=", path, maxsplit=1, flags=re.IGNORECASE)[0]
            m_asin = re.search(r"/(?:dp|gp/product|gp/aw/d)/([A-Za-z0-9]{10})(?:/|$)", path_amz, flags=re.IGNORECASE)
            if m_asin:
                return f"https://www.amazon.com.br/dp/{m_asin.group(1).upper()}"
            path = path_amz
            host_sem_www = "amazon.com.br"
        if "mercadolivre" in host_sem_www or "mercadolibre" in host_sem_www:
            # v11.8: remove 100% da query string (?searchVariation=...) e fragmentos (#).
            path = re.sub(r"/+$", "", path) or "/"
            scheme = (parts.scheme or "https").lower()
            return urlunsplit((scheme, host_sem_www, path, "", ""))
        q = []
        drop_prefixes = (
            "utm_", "matt_", "gclid_", "fbclid_", "mc_",
            "aff_", "pd_rd_", "pf_rd_", "gads_", "mmp_", "uls_",
        )
        drop_exact = {
            "tag","ref","ref_","aff","affiliate","afid","campanha","campaign","src","source",
            "mkt","mc_cid","mc_eid","fbclid","gclid","igshid","si","_encoding","scm","spm",
            "pd_rd_r","pd_rd_w","pd_rd_wg","pf_rd_p","pf_rd_r","psc","coupon","cupom",
            "gads_t_sig","mmp_pid","uls_trackid","xptdk","sp_atk","srsltid","smtt",
            "is_from_login","sh","spm_id_from",
        }
        for k, v in parse_qsl(parts.query, keep_blank_values=True):
            kl = k.lower()
            if kl.startswith(drop_prefixes) or kl in drop_exact:
                continue
            q.append((k, v))
        query = urlencode(q, doseq=True)
        if path != "/" and path.endswith("/"):
            path = path[:-1]
        scheme = (parts.scheme or "https").lower()
        return urlunsplit((scheme, host_sem_www, path, query, ""))
    except Exception:
        return link.split("?")[0].split("#")[0].strip()


def url_limpa_dedup(link):
    """URL canonica de dedup: remove querystring, fragmento, www e barra final."""
    link = limpar_url_produto(link)
    if not link:
        return ""
    link = normalizar_link_produto(link) or link
    try:
        base = link.split("#")[0].split("?")[0].strip()
        if not base:
            return ""
        p = urlparse(base)
        scheme = (p.scheme or "https").lower()
        host = (p.netloc or "").lower()
        if host.startswith("www."):
            host = host[4:]
        path = p.path or "/"
        if path != "/" and path.endswith("/"):
            path = path[:-1]
        return f"{scheme}://{host}{path}".lower()
    except Exception:
        return link.split("#")[0].split("?")[0].strip().lower()


ENVIADOS_HOJE_UNICO_MAX = 1000
TAG_CAIU_PRECO = "CAIU DE PREÇO HEIN"
TAG_BAIXOU_PRECO = TAG_CAIU_PRECO
_DEDUP_STOPWORDS = {
    "de", "da", "do", "em", "para", "com", "ou", "por", "e", "o", "a",
    "na", "no", "c", "as", "os", "das", "dos", "nas", "nos",
}
_DEDUP_FRASES_CHAMADA = (
    "camisa branca que virou camisa bege",
    "e essa roupa toda encardida lava nunca",
    "agr devolve os potes q tu pegou",
    "cabelo liso sem precisar de chapinha",
    "compre em recorrencia",
    "sua pele seca",
    "linho e confortavel",
    "wap tem qualidade",
    "usar calca ta impossivel",
    "imperdivel",
    "corre",
)


def _dedup_sem_acentos(texto):
    base = unicodedata.normalize("NFKD", str(texto or ""))
    return "".join(ch for ch in base if not unicodedata.combining(ch))


_DEDUP_SINGULAR_EXCECOES = {
    "plus", "gas", "lens", "series", "tenis", "onibus", "virus", "campus",
    "status", "focus", "bonus", "cactus", "pinus", "lupus", "pais", "mas",
    "mes", "apos", "atras", "tras", "ves", "seis", "dois", "tres", "dez",
    "cem", "mil", "pcs", "gbs", "tbs", "mbs", "kgs", "mls", "mm", "cm",
    "pol", "hz", "mah", "w", "v", "a", "l", "g", "m", "un", "kit", "led",
    "rgb", "usb", "hd", "fhd", "4k", "5g", "wi", "fi", "ip", "bt", "tv",
    "pc", "ps", "xbox", "box", "top", "pro", "max", "mini", "smart",
    "watch", "smartwatch", "short", "shorts", "cor", "cores", "yankees",
    "simples", "pires", "lapis",
}


def _singularizar_token_dedup(tok):
    if not tok or len(tok) <= 3 or tok in _DEDUP_SINGULAR_EXCECOES:
        return tok
    if tok == "cores":
        return "cor"
    if tok.endswith("des") and len(tok) > 4:
        return tok[:-1]
    if tok.endswith("es") and len(tok) > 4:
        return tok[:-2]
    if tok.endswith("s") and len(tok) > 3:
        return tok[:-1]
    return tok


def _limpar_linhas_promocionais_dedup(texto):
    linhas = []
    for linha in str(texto or "").splitlines():
        ln = linha.strip()
        if not ln:
            continue
        sem_emoji = re.sub(r"[^\w\s%$.,:;!?()/+-]", " ", ln, flags=re.UNICODE)
        sem_emoji = re.sub(r"\s+", " ", sem_emoji).strip()
        if not sem_emoji:
            continue
        letras = [c for c in sem_emoji if c.isalpha()]
        tudo_maiusculo = bool(letras) and all(c.isupper() for c in letras)
        low = _dedup_sem_acentos(sem_emoji).lower()
        if tudo_maiusculo and any(p in low for p in (
            "corre", "imperdivel", "promocao", "promo", "oferta", "aproveita",
            "aproveite", "confira", "clique", "compre", "garanta", "siga",
            "segue", "loja oficial", "nosso perfil", "nosso canal", "nosso grupo",
            "link na bio", "cupom", "frete", "desconto", "menor preco",
            "melhor preco", "achadinhos", "achados", "top", "urgente",
            "relampago", "exclusivo", "imperdiveis", "corram", "vem", "chegou",
            "baixou", "caiu", "acabou", "esgotando", "ultimas", "ultimos",
            "unidades",
        )):
            continue
        if re.search(r"(?i)\b(?:segue|siga|entre|acesse|confira|clique|compre|garanta|aproveite|aproveita|corre|corram)\b.*\b(?:perfil|canal|grupo|link|bio|loja|site|pagina)\b", low):
            continue
        if re.search(r"(?i)\b(?:loja oficial|link na bio|segue nosso perfil|siga nosso perfil|nosso canal|nosso grupo)\b", low):
            continue
        linhas.append(sem_emoji)
    return "\n".join(linhas)


def normalizar_titulo_dedup(titulo):
    t = _limpar_linhas_promocionais_dedup(titulo)
    t = _dedup_sem_acentos(t).lower()
    if not t:
        return ""
    t = re.sub(r"\(\s*-?\s*\d+(?:[.,]\d+)?\s*%\s*(?:off)?\s*\)", " ", t)
    t = re.sub(r"-?\b\d+(?:[.,]\d+)?\s*%\s*(?:off)?\b", " ", t)
    for frase in _DEDUP_FRASES_CHAMADA:
        t = re.sub(r"\b" + re.escape(frase) + r"\b", " ", t)
    t = re.sub(r"[^a-z0-9]+", " ", t)
    tokens = []
    for tok in t.split():
        if tok in _DEDUP_STOPWORDS:
            continue
        if len(tok) >= 2 or tok.isdigit():
            tokens.append(_singularizar_token_dedup(tok))
    return " ".join(tokens)


def extrair_tokens_dedup(titulo):
    return [tok for tok in normalizar_titulo_dedup(titulo).split() if len(tok) >= 2]


def _dedup_num_txt(valor):
    try:
        valor = float(valor)
    except (TypeError, ValueError):
        return "0"
    if abs(valor - round(valor)) < 1e-6:
        return str(int(round(valor)))
    return ("%.4f" % valor).rstrip("0").rstrip(".")


def extrair_unidades_dedup(titulo):
    t = _dedup_sem_acentos(titulo).lower()
    unidades = set()
    if not t:
        return ()
    for m in re.finditer(r"\bkit\s+(\d+)\b", t):
        unidades.add("kit:" + str(int(m.group(1))))
    padrao = re.compile(
        r"(?<![a-z0-9])(\d+(?:[.,]\d+)?)\s*"
        r"(kg|quilogramas?|g|gramas?|mg|miligramas?|ml|mililitros?|l|litros?|"
        r"tb|terabytes?|gb|gigabytes?|mb|megabytes?|v|volts?|w|watts?|mah|"
        r"pol|polegadas?)\b"
    )
    for m in padrao.finditer(t):
        num = float(m.group(1).replace(",", "."))
        uni = m.group(2)
        if uni.startswith(("kg", "quilograma")):
            unidades.add("peso:" + _dedup_num_txt(num * 1000.0) + "g")
        elif uni.startswith(("mg", "miligrama")):
            unidades.add("peso:" + _dedup_num_txt(num / 1000.0) + "g")
        elif uni.startswith(("g", "grama")):
            unidades.add("peso:" + _dedup_num_txt(num) + "g")
        elif uni.startswith(("l", "litro")) and not uni.startswith("lb"):
            unidades.add("volume:" + _dedup_num_txt(num * 1000.0) + "ml")
        elif uni.startswith(("ml", "mililitro")):
            unidades.add("volume:" + _dedup_num_txt(num) + "ml")
        elif uni.startswith(("tb", "terabyte")):
            unidades.add("memoria:" + _dedup_num_txt(num * 1024.0 * 1024.0) + "mb")
        elif uni.startswith(("gb", "gigabyte")):
            unidades.add("memoria:" + _dedup_num_txt(num * 1024.0) + "mb")
        elif uni.startswith(("mb", "megabyte")):
            unidades.add("memoria:" + _dedup_num_txt(num) + "mb")
        elif uni.startswith(("v", "volt")):
            unidades.add("tensao:" + _dedup_num_txt(num) + "v")
        elif uni.startswith(("w", "watt")):
            unidades.add("potencia:" + _dedup_num_txt(num) + "w")
        elif uni.startswith("mah"):
            unidades.add("bateria:" + _dedup_num_txt(num) + "mah")
        else:
            unidades.add("polegada:" + _dedup_num_txt(num) + "pol")
    return tuple(sorted(unidades))


def _dedup_canonical_id(link="", canonical_id=""):
    cid = str(canonical_id or "").strip()
    if cid:
        return cid.lower()
    if not link:
        return ""
    try:
        return str(_extrair_identificador_link(link) or "").strip().lower()
    except Exception:
        return ""


def _dedup_campos(info):
    if not isinstance(info, dict):
        info = {}
    if info.get("_dedup_prep"):
        return (
            str(info.get("titulo") or ""),
            str(info.get("titulo_norm") or ""),
            list(info.get("tokens") or []),
            set(info.get("unidades") or []),
            str(info.get("link_limpo") or ""),
            str(info.get("canonical_id") or "").lower(),
        )
    titulo = str(info.get("titulo") or "")
    norm = info.get("titulo_norm")
    if not norm:
        norm = normalizar_titulo_dedup(titulo)
    tokens = info.get("tokens")
    if not tokens:
        tokens = [tok for tok in norm.split() if len(tok) >= 2]
    unidades = info.get("unidades")
    if unidades is None:
        unidades = list(extrair_unidades_dedup(titulo))
    link = str(info.get("link") or "")
    link_limpo = str(info.get("link_limpo") or "")
    if not link_limpo and link:
        link_limpo = url_limpa_dedup(link)
    cid = str(info.get("canonical_id") or "").lower()
    return titulo, norm, list(tokens), set(unidades or []), link_limpo, cid


def _dedup_preparar_info(info):
    if not isinstance(info, dict) or info.get("_dedup_prep"):
        return info
    titulo, norm, tokens, unidades, link_limpo, cid = _dedup_campos(info)
    if not info.get("titulo") and titulo:
        info["titulo"] = titulo
    info["titulo_norm"] = norm
    info["tokens"] = tokens
    info["unidades"] = sorted(unidades)
    info["link_limpo"] = link_limpo
    if cid and not info.get("canonical_id"):
        info["canonical_id"] = cid
    info["_dedup_prep"] = True
    return info


def dedup_mesmo_produto(novo, existente):
    try:
        _, norm_n, tokens_n, unidades_n, link_n, cid_n = _dedup_campos(novo)
        _, norm_e, tokens_e, unidades_e, link_e, cid_e = _dedup_campos(existente)
    except Exception:
        return False
    # Chave 1 (prioritaria): ID canonico da loja (amazon:<ASIN>, ml:<MLB>, shopee:...)
    if cid_n and cid_e and cid_n == cid_e:
        return True
    # Chave 2 (prioritaria): URL limpa canonica
    if link_n and link_e and link_n == link_e:
        return True
    # Chave 3 (prioritaria): modelo + preco e titulo normalizado
    try:
        _novo_d = novo if isinstance(novo, dict) else {}
        _exist_d = existente if isinstance(existente, dict) else {}
        modelo_n, _ = _extrair_modelo_preco(str(_novo_d.get("titulo") or _novo_d.get("titulo_norm") or ""))
        modelo_e, _ = _extrair_modelo_preco(str(_exist_d.get("titulo") or _exist_d.get("titulo_norm") or ""))
        preco_n_m = float(_novo_d.get("preco") or 0)
        preco_e_m = float(_exist_d.get("preco") or 0)
        if (
            modelo_n and modelo_e and modelo_n == modelo_e
            and preco_n_m > 0 and preco_e_m > 0
            and abs(preco_n_m - preco_e_m) <= 0.05
        ):
            return True
    except Exception:
        pass
    if norm_n and norm_e and norm_n == norm_e:
        return True
    # Unidades diferentes so evitam falso positivo quando NAO ha mesma identidade acima
    if unidades_n and unidades_e and unidades_n != unidades_e:
        return False
    if norm_n and norm_e:
        menor, maior = (norm_n, norm_e) if len(norm_n) <= len(norm_e) else (norm_e, norm_n)
        tokens_menor = tokens_n if menor == norm_n else tokens_e
        if (len(menor) >= 18 or len(tokens_menor) >= 3) and menor in maior:
            return True
    set_n = {t for t in tokens_n if t}
    set_e = {t for t in tokens_e if t}
    if set_n and set_e:
        comum = len(set_n.intersection(set_e))
        if comum >= 4:
            return True
        menor_qtd = min(len(set_n), len(set_e))
        if menor_qtd > 0 and (comum / float(menor_qtd)) >= 0.60:
            return True
    try:
        preco_n = float((novo or {}).get("preco"))
        preco_e = float((existente or {}).get("preco"))
    except (TypeError, ValueError):
        preco_n = preco_e = 0.0
    if preco_n > 0 and preco_e > 0 and abs(preco_n - preco_e) <= 0.05:
        ph_n = str((novo or {}).get("photo_hash") or "").strip().lower()
        ph_e = str((existente or {}).get("photo_hash") or "").strip().lower()
        if ph_n and ph_e and ph_n == ph_e:
            return True
        fu_n = str((novo or {}).get("file_unique_id") or "").strip().lower()
        fu_e = str((existente or {}).get("file_unique_id") or "").strip().lower()
        if fu_n and fu_e and fu_n == fu_e:
            return True
    try:
        po_n = float((novo or {}).get("preco_original") or 0)
        po_e = float((existente or {}).get("preco_original") or 0)
        ts_n = float((novo or {}).get("ts") or 0)
        ts_e = float((existente or {}).get("ts") or 0)
    except (TypeError, ValueError):
        po_n = po_e = ts_n = ts_e = 0.0
    if (
        preco_n > 0 and preco_e > 0 and abs(preco_n - preco_e) <= 0.05
        and po_n > 0 and po_e > 0 and abs(po_n - po_e) <= 0.05
        and ts_n > 0 and ts_e > 0 and abs(ts_n - ts_e) <= 900.0
        and (len(tokens_n) <= 2 or len(tokens_e) <= 2)
    ):
        return True
    return False


def _dedup_limpar_dia_locked():
    hoje = _hoje_br()
    for chave in list(ENVIADOS_HOJE_UNICO.keys()):
        info = ENVIADOS_HOJE_UNICO.get(chave)
        if not isinstance(info, dict) or info.get("dia") != hoje:
            ENVIADOS_HOJE_UNICO.pop(chave, None)


def _dedup_aliases_info(info):
    try:
        return set(str(a) for a in (info.get("aliases") or []) if a)
    except Exception:
        return set()


def _dedup_idx_grams(texto):
    if not texto or len(texto) < 3:
        return set()
    return {texto[i:i + 3] for i in range(len(texto) - 2)}


def _dedup_idx_obter(store):
    idx = getattr(store, "_idx", None)
    if isinstance(idx, dict):
        return idx
    idx = {
        "cid": {}, "link": {}, "photo": {}, "file": {},
        "token": {}, "tri": {}, "preco": {}, "curto_preco": {}, "alias": {},
        "norms_curtos": set(),
    }
    if isinstance(store, _IndexedEnviadosDict):
        store._idx = idx
    return idx


def _dedup_idx_add_mapa(idx, nome, valor, chave):
    if valor is None or valor == "":
        return
    idx.setdefault(nome, {}).setdefault(valor, set()).add(chave)


def _dedup_idx_campos(info):
    _dedup_preparar_info(info)
    _, norm, tokens, _unidades, link, cid = _dedup_campos(info)
    tokens_set = {str(t) for t in tokens if t}
    try:
        preco = float(info.get("preco") or 0)
    except (TypeError, ValueError):
        preco = 0.0
    photo = str(info.get("photo_hash") or "").strip().lower()
    file_id = str(info.get("file_unique_id") or "").strip().lower()
    aliases = _dedup_aliases_info(info)
    bucket = int(round(preco * 100.0)) if preco > 0 else None
    return norm, tokens_set, link, cid, photo, file_id, aliases, bucket


def _dedup_idx_adicionar(store, chave, info):
    if not isinstance(info, dict):
        return
    if not isinstance(store, _IndexedEnviadosDict):
        return
    idx = _dedup_idx_obter(store)
    try:
        norm, tokens, link, cid, photo, file_id, aliases, bucket = _dedup_idx_campos(info)
        k = str(chave)
        _dedup_idx_add_mapa(idx, "cid", cid, k)
        _dedup_idx_add_mapa(idx, "link", link, k)
        _dedup_idx_add_mapa(idx, "photo", photo, k)
        _dedup_idx_add_mapa(idx, "file", file_id, k)
        for tok in tokens:
            _dedup_idx_add_mapa(idx, "token", tok, k)
        for gram in _dedup_idx_grams(norm):
            _dedup_idx_add_mapa(idx, "tri", gram, k)
        if norm and len(norm) < 3:
            idx.setdefault("norms_curtos", set()).add(k)
        if bucket is not None:
            _dedup_idx_add_mapa(idx, "preco", bucket, k)
            if len(tokens) <= 2:
                _dedup_idx_add_mapa(idx, "curto_preco", bucket, k)
        for al in aliases:
            _dedup_idx_add_mapa(idx, "alias", al, k)
    except Exception:
        return


def _dedup_idx_remover(store, chave, info):
    if not isinstance(store, _IndexedEnviadosDict):
        return
    idx = getattr(store, "_idx", None)
    if not isinstance(idx, dict):
        return
    k = str(chave)
    try:
        if isinstance(info, dict):
            norm, tokens, link, cid, photo, file_id, aliases, bucket = _dedup_idx_campos(info)
        else:
            norm, tokens, link, cid, photo, file_id, aliases, bucket = "", set(), "", "", "", "", set(), None
        mapa_alvos = (
            ("cid", cid), ("link", link), ("photo", photo), ("file", file_id),
        )
        for nome, valor in mapa_alvos:
            if not valor:
                continue
            mapa = idx.get(nome)
            if isinstance(mapa, dict) and valor in mapa:
                mapa[valor].discard(k)
                if not mapa[valor]:
                    mapa.pop(valor, None)
        for tok in tokens:
            mapa = idx.get("token")
            if isinstance(mapa, dict) and tok in mapa:
                mapa[tok].discard(k)
                if not mapa[tok]:
                    mapa.pop(tok, None)
        for gram in _dedup_idx_grams(norm):
            mapa = idx.get("tri")
            if isinstance(mapa, dict) and gram in mapa:
                mapa[gram].discard(k)
                if not mapa[gram]:
                    mapa.pop(gram, None)
        if bucket is not None:
            mapa = idx.get("preco")
            if isinstance(mapa, dict) and bucket in mapa:
                mapa[bucket].discard(k)
                if not mapa[bucket]:
                    mapa.pop(bucket, None)
            if len(tokens) <= 2:
                mapa = idx.get("curto_preco")
                if isinstance(mapa, dict) and bucket in mapa:
                    mapa[bucket].discard(k)
                    if not mapa[bucket]:
                        mapa.pop(bucket, None)
        idx.get("norms_curtos", set()).discard(k)
        for al in aliases:
            mapa = idx.get("alias")
            if isinstance(mapa, dict) and al in mapa:
                mapa[al].discard(k)
                if not mapa[al]:
                    mapa.pop(al, None)
    except Exception:
        return


def _dedup_idx_candidatos_locked(store, info_novo):
    _dedup_preparar_info(info_novo)
    if not isinstance(store, _IndexedEnviadosDict) or not isinstance(getattr(store, "_idx", None), dict):
        return [(str(k), info) for k, info in list(store.items())]
    idx = store._idx
    chaves = set()

    def _add_mapa(nome, valor):
        if valor is None or valor == "":
            return
        mapa = idx.get(nome)
        if isinstance(mapa, dict):
            achados = mapa.get(valor)
            if achados:
                chaves.update(achados)

    norm, tokens, link, cid, photo, file_id, _aliases, _bucket = _dedup_idx_campos(info_novo)
    _add_mapa("cid", cid)
    _add_mapa("link", link)
    _add_mapa("photo", photo)
    _add_mapa("file", file_id)
    for tok in tokens:
        _add_mapa("token", tok)
    for gram in _dedup_idx_grams(norm):
        _add_mapa("tri", gram)
    if norm and len(norm) < 3:
        chaves.update(idx.get("norms_curtos") or ())
    try:
        preco = float(info_novo.get("preco") or 0)
    except (TypeError, ValueError):
        preco = 0.0
    if preco > 0:
        base = int(round(preco * 100.0))
        mapa_preco = idx.get("preco" if len(tokens) <= 2 else "curto_preco")
        if isinstance(mapa_preco, dict):
            for b in range(base - 6, base + 7):
                achados = mapa_preco.get(b)
                if achados:
                    chaves.update(achados)
    return [(k, dict.__getitem__(store, k)) for k in chaves if dict.__contains__(store, k)]


def _dedup_idx_candidatos_aliases_locked(store, chaves):
    if not isinstance(store, _IndexedEnviadosDict) or not isinstance(getattr(store, "_idx", None), dict):
        busca = {str(c) for c in (chaves or []) if str(c or "").strip()}
        encontrados = {}
        for k, info in list(store.items()):
            if not isinstance(info, dict):
                continue
            if str(k) in busca or _dedup_aliases_info(info).intersection(busca):
                encontrados[str(k)] = info
        return list(encontrados.items())
    idx = store._idx
    busca = [str(c) for c in (chaves or []) if str(c or "").strip()]
    achadas = set()
    mapa_alias = idx.get("alias")
    for c in busca:
        if dict.__contains__(store, c):
            achadas.add(c)
        if isinstance(mapa_alias, dict):
            post = mapa_alias.get(c)
            if post:
                achadas.update(post)
    return [(k, dict.__getitem__(store, k)) for k in achadas if dict.__contains__(store, k)]


def _dedup_montar_info(titulo, preco, link="", canonical_id="", photo_hash="",
                       file_unique_id="", chat_id="", origem="", canal="", aliases=None,
                       preco_original=None):
    try:
        preco_num = float(preco) if preco is not None else 0.0
    except (TypeError, ValueError):
        preco_num = 0.0
    try:
        preco_orig_num = float(preco_original) if preco_original is not None else 0.0
    except (TypeError, ValueError):
        preco_orig_num = 0.0
    titulo_str = str(titulo or "")
    norm = normalizar_titulo_dedup(titulo_str)
    tokens = [tok for tok in norm.split() if len(tok) >= 2]
    unidades = list(extrair_unidades_dedup(titulo_str))
    link_str = str(link or "")
    link_limpo = url_limpa_dedup(link_str) if link_str else ""
    cid = _dedup_canonical_id(link_str, canonical_id)
    if not cid and len(tokens) <= 2 and link_str:
        try:
            cid = str(_extrair_identificador_link(link_str) or "").strip().lower()
        except Exception:
            cid = ""
    lista_aliases = []
    for a in [cid, ("url:" + link_limpo) if link_limpo else "", ("titulo:" + norm[:120]) if norm else "", ("titulo:" + " ".join(tokens[:8])) if tokens else ""] + list(aliases or []):
        a = str(a or "").strip()
        if a and a not in lista_aliases:
            lista_aliases.append(a)
    return {
        "titulo": titulo_str,
        "titulo_norm": norm,
        "tokens": tokens,
        "unidades": unidades,
        "preco": preco_num if preco_num > 0 else 0.0,
        "preco_original": preco_orig_num if preco_orig_num > 0 else 0.0,
        "link": link_str,
        "link_limpo": link_limpo,
        "canonical_id": cid,
        "photo_hash": str(photo_hash or "").strip(),
        "file_unique_id": str(file_unique_id or "").strip(),
        "chat_id": str(chat_id or "").strip(),
        "message_id": None,
        "dia": _hoje_br(),
        "ts": time.time(),
        "status": "RESERVADO",
        "origem": str(origem or ""),
        "canal": str(canal or ""),
        "aliases": lista_aliases,
        "_dedup_prep": True,
    }


def _dedup_encontrar_matches_locked(info_novo, ignorar_chave=None):
    encontrados = []
    ignorar = str(ignorar_chave or "").strip()
    _dedup_preparar_info(info_novo)
    candidatos = _dedup_idx_candidatos_locked(ENVIADOS_HOJE_UNICO, info_novo)
    for chave, info in candidatos:
        if ignorar and str(chave) == ignorar:
            continue
        if not isinstance(info, dict):
            continue
        if info.get("status") not in ("RESERVADO", "ENVIADO", "em_envio"):
            continue
        _dedup_preparar_info(info)
        if dedup_mesmo_produto(info_novo, info):
            encontrados.append((str(chave), info))
    return encontrados


def _dedup_analisar_matches(matches, preco_novo):
    precos = []
    msgs = []
    vistos_msg = set()
    for chave, info in matches:
        try:
            p = float(info.get("preco") or 0)
            if p > 0:
                precos.append(p)
        except (TypeError, ValueError):
            pass
        try:
            mid = int(info.get("message_id") or 0)
        except (TypeError, ValueError):
            mid = 0
        if mid:
            cid = str(info.get("chat_id") or "").strip()
            par = (cid, mid)
            if par not in vistos_msg:
                vistos_msg.add(par)
                msgs.append(par)
    preco_ant = min(precos) if precos else 0.0
    try:
        p_novo = float(preco_novo) if preco_novo is not None else 0.0
    except (TypeError, ValueError):
        p_novo = 0.0
    queda = (
        p_novo > 0
        and preco_ant > 0
        and p_novo <= preco_ant * 0.95 + 1e-9
    )
    return preco_ant, p_novo, queda, msgs


def _chaves_historico_preco(titulo, link="", canonical_id=""):
    chaves = []
    def _add(k):
        k = str(k or "").strip().lower()
        if k and k not in chaves:
            chaves.append(k)
    try:
        cid = _dedup_canonical_id(link or "", canonical_id or "")
        if cid:
            _add("id:" + cid)
    except Exception:
        pass
    try:
        cid2 = _gerar_canonical_product_id(str(titulo or ""), str(link or ""))
        if cid2:
            _add("id:" + cid2)
    except Exception:
        pass
    try:
        link_limpo = url_limpa_dedup(link or "")
        if link_limpo:
            _add("url:" + link_limpo)
    except Exception:
        pass
    try:
        tnorm = normalizar_titulo_dedup(titulo or "")
        if tnorm:
            _add("titulo:" + tnorm[:120])
    except Exception:
        pass
    try:
        assin = _assinatura_titulo_dedup(titulo or "")
        if assin:
            _add(assin)
    except Exception:
        pass
    return chaves


def _entrada_historico_preco(valor, padrao_dia=None):
    if not isinstance(valor, dict):
        return None
    try:
        preco = float(valor.get("preco") or 0)
        ts = float(valor.get("ts") or 0)
    except (TypeError, ValueError):
        return None
    if preco <= 0:
        return None
    dia = str(valor.get("dia") or "").strip()
    if not dia and ts > 0:
        try:
            dia = _dia_br_de_ts(ts)
        except Exception:
            dia = ""
    if not dia:
        dia = padrao_dia or _hoje_br()
    mid = valor.get("message_id")
    try:
        mid = int(mid) if mid else None
    except (TypeError, ValueError):
        mid = None
    return {
        "preco": preco,
        "ts": ts,
        "dia": dia,
        "message_id": mid,
        "chat_id": str(valor.get("chat_id") or "").strip(),
    }


def _carregar_historico_precos():
    dados = {}
    try:
        if HISTORICO_PRECOS_PATH.exists():
            raw = json.loads(HISTORICO_PRECOS_PATH.read_text(encoding="utf-8") or "{}")
            if isinstance(raw, dict):
                for k, v in raw.items():
                    entrada = _entrada_historico_preco(v)
                    if k and entrada:
                        dados[str(k)] = entrada
    except Exception as e:
        log.warning("Falha lendo historico_precos.json: %s", e)
    try:
        if PRODUTOS_PATH.exists():
            raw = json.loads(PRODUTOS_PATH.read_text(encoding="utf-8") or "{}")
            if isinstance(raw, dict):
                for k, v in raw.items():
                    entrada = _entrada_historico_preco(v)
                    if not entrada:
                        continue
                    chaves_migrar = []
                    kk = str(k or "").strip()
                    if kk.startswith("url|"):
                        lim = url_limpa_dedup(kk[4:])
                        if lim:
                            chaves_migrar.append("url:" + lim.lower())
                    elif kk.startswith("titulo:"):
                        chaves_migrar.append(kk.lower())
                        tn = normalizar_titulo_dedup(kk[7:])
                        if tn:
                            chaves_migrar.append("titulo:" + tn[:120])
                    elif kk:
                        tn = normalizar_titulo_dedup(kk)
                        if tn:
                            chaves_migrar.append("titulo:" + tn[:120])
                    for chave_m in chaves_migrar:
                        if chave_m and chave_m not in dados:
                            dados[chave_m] = dict(entrada)
    except Exception as e:
        log.debug("Falha migrando produtos_enviados.json para historico de precos: %s", e)
    if len(dados) > HISTORICO_PRECOS_MAX:
        ordenados = sorted(dados.items(), key=lambda kv: float(kv[1].get("ts") or 0))
        dados = dict(ordenados[-HISTORICO_PRECOS_MAX:])
    return dados


def _salvar_historico_precos(snapshot=None):
    try:
        if snapshot is None:
            with _HISTORICO_PRECOS_LOCK:
                snapshot = dict(HISTORICO_PRECOS)
                if len(snapshot) > HISTORICO_PRECOS_MAX:
                    ordenados = sorted(snapshot.items(), key=lambda kv: float(kv[1].get("ts") or 0))
                    snapshot = dict(ordenados[-HISTORICO_PRECOS_MAX:])
        tmp = HISTORICO_PRECOS_PATH.with_name(HISTORICO_PRECOS_PATH.name + ".tmp")
        tmp.write_text(json.dumps(snapshot, ensure_ascii=False, indent=2), encoding="utf-8")
        try:
            os.replace(tmp, HISTORICO_PRECOS_PATH)
        except Exception:
            tmp.replace(HISTORICO_PRECOS_PATH)
    except Exception as e:
        log.debug("Falha salvando historico_precos.json: %s", e)


def _preco_anterior_historico(titulo, link="", canonical_id=""):
    chaves = _chaves_historico_preco(titulo, link, canonical_id)
    if not chaves:
        return 0.0, {}
    achados = []
    with _HISTORICO_PRECOS_LOCK:
        for k in chaves:
            v = HISTORICO_PRECOS.get(k)
            if isinstance(v, dict):
                entrada = _entrada_historico_preco(v)
                if entrada:
                    achados.append(entrada)
    if not achados:
        return 0.0, {}
    achados.sort(key=lambda e: (float(e.get("ts") or 0), -float(e.get("preco") or 0)), reverse=True)
    principal = achados[0]
    menores = [e.get("preco") for e in achados if abs(float(e.get("ts") or 0) - float(principal.get("ts") or 0)) <= 1.0]
    preco_ant = min(menores) if menores else float(principal.get("preco") or 0)
    return float(preco_ant or 0.0), principal


def _registrar_preco_historico_info(info, message_id=None, chat_id=None):
    if not isinstance(info, dict):
        return
    try:
        preco = float(info.get("preco") or 0)
    except (TypeError, ValueError):
        preco = 0.0
    if preco <= 0:
        return
    titulo = info.get("titulo") or info.get("titulo_norm") or ""
    link = info.get("link") or info.get("link_limpo") or ""
    canonical_id = info.get("canonical_id") or ""
    chaves = _chaves_historico_preco(titulo, link, canonical_id)
    if not chaves:
        return
    agora = time.time()
    try:
        mid = int(message_id) if message_id else None
    except (TypeError, ValueError):
        mid = None
    entrada = {
        "preco": preco,
        "ts": agora,
        "dia": _hoje_br(),
        "message_id": mid,
        "chat_id": str(chat_id or info.get("chat_id") or "").strip(),
    }
    with _HISTORICO_PRECOS_LOCK:
        for k in chaves:
            HISTORICO_PRECOS[k] = dict(entrada)
        if len(HISTORICO_PRECOS) > HISTORICO_PRECOS_MAX:
            ordenados = sorted(HISTORICO_PRECOS.items(), key=lambda kv: float(kv[1].get("ts") or 0))
            for k_rem, _ in ordenados[:max(0, len(HISTORICO_PRECOS) - HISTORICO_PRECOS_MAX)]:
                HISTORICO_PRECOS.pop(k_rem, None)
        snapshot = dict(HISTORICO_PRECOS)
    _salvar_historico_precos(snapshot)


def _valor_preco_oferta(texto, preco=None):
    try:
        if preco is not None:
            p = float(preco)
            if p > 0:
                return p
    except (TypeError, ValueError):
        pass
    try:
        p_atual, _ = extrair_preco_atual_e_antigo(limpar_texto_para_analise(str(texto or "")))
        if p_atual is not None and float(p_atual) > 0:
            return float(p_atual)
    except Exception:
        pass
    try:
        p = extrair_preco(str(texto or ""))
        if p is not None and float(p) > 0:
            return float(p)
    except Exception:
        pass
    return 0.0


def _oferta_antiga_com_queda_historico(texto, preco=None, link="", titulo=""):
    try:
        p_atual = _valor_preco_oferta(texto, preco)
        titulo_ref = str(titulo or "").strip() or (limpar_nome_produto(str(texto or "")) or str(texto or ""))
        preco_ant, _entrada = _preco_anterior_historico(titulo_ref, link or "", "")
        if p_atual > 0 and preco_ant > 0 and p_atual <= preco_ant * 0.95 + 1e-9:
            return True, preco_ant, p_atual
    except Exception:
        pass
    return False, 0.0, 0.0


def _validar_data_oferta_para_envio(msg_date, titulo="", preco=None, link="", canonical_id=""):
    """Valida data de publicacao em America/Sao_Paulo.
    Retorna (permitido, motivo, queda_antiga, preco_anterior).
    """
    ts = _normalizar_timestamp_msg(msg_date)
    if ts is None:
        return True, "sem_data", False, 0.0
    try:
        dia_oferta = _dia_br_de_ts(ts)
    except Exception:
        return True, "sem_data", False, 0.0
    if dia_oferta == _hoje_br():
        return True, "hoje", False, 0.0
    try:
        p_atual = _valor_preco_oferta(titulo, preco)
        preco_ant, _entrada = _preco_anterior_historico(titulo, link or "", canonical_id or "")
        if p_atual > 0 and preco_ant > 0 and p_atual <= preco_ant * 0.95 + 1e-9:
            return True, "oferta_dia_anterior_queda_preco", True, preco_ant
    except Exception:
        pass
    return False, "oferta_dia_anterior", False, 0.0


def consultar_dedup_unico(titulo, link="", preco=None, canonical_id="",
                          photo_hash="", file_unique_id="", aliases=None,
                          preco_original=None, ignorar_chave=None):
    info_novo = _dedup_montar_info(
        titulo, preco, link=link, canonical_id=canonical_id,
        photo_hash=photo_hash, file_unique_id=file_unique_id, aliases=aliases,
        preco_original=preco_original,
    )
    _log_dedup = None
    with LOCK_ENVIO_GLOBAL:
        _dedup_limpar_dia_locked()
        matches = _dedup_encontrar_matches_locked(info_novo, ignorar_chave=ignorar_chave)
        if not matches:
            _resultado = {
                "permitido": True, "motivo": "novo", "queda": False,
                "preco_anterior": 0.0, "msg_antigas": [], "chaves_antigas": [],
            }
        else:
            preco_ant, p_novo, queda, msgs = _dedup_analisar_matches(matches, preco)
            chaves_antigas = [k for k, _ in matches]
            if not queda:
                _log_dedup = ("bloqueado", info_novo.get("titulo_norm", "")[:60], preco_ant, p_novo)
                _resultado = {
                    "permitido": False,
                    "motivo": "dedup_persistente_hoje",
                    "queda": False,
                    "preco_anterior": preco_ant,
                    "preco_atual": p_novo,
                    "msg_antigas": [],
                    "chaves_antigas": chaves_antigas,
                }
            else:
                _log_dedup = ("queda", info_novo.get("titulo_norm", "")[:60], preco_ant, p_novo)
                _resultado = {
                    "permitido": True,
                    "motivo": "queda_preco",
                    "queda": True,
                    "preco_anterior": preco_ant,
                    "preco_atual": p_novo,
                    "msg_antigas": msgs,
                    "chaves_antigas": chaves_antigas,
                }
    if _log_dedup:
        _tipo_log, _titulo_log, _preco_ant_log, _preco_novo_log = _log_dedup
        if _tipo_log == "bloqueado":
            log.info(
                "TRAVA DEDUP UNICO: bloqueado dedup_persistente_hoje '%s' (anterior R$ %.2f, atual R$ %.2f)",
                _titulo_log, _preco_ant_log, _preco_novo_log,
            )
        else:
            log.info(
                "TRAVA DEDUP UNICO: queda >=5%% confirmada '%s' de R$ %.2f para R$ %.2f",
                _titulo_log, _preco_ant_log, _preco_novo_log,
            )
    return _resultado


def reservar_oferta_dia_unico(titulo, preco=None, link="", canonical_id="",
                              photo_hash="", file_unique_id="", chat_id="",
                              origem="", canal="", aliases=None, preco_original=None):
    info_novo = _dedup_montar_info(
        titulo, preco, link=link, canonical_id=canonical_id,
        photo_hash=photo_hash, file_unique_id=file_unique_id,
        chat_id=chat_id, origem=origem, canal=canal, aliases=aliases,
        preco_original=preco_original,
    )
    preco_ant_hist, entrada_hist = _preco_anterior_historico(
        titulo, link or "", canonical_id or ""
    )
    _poda_itens = None
    _poda_remover = 0
    _recusa = None
    _recusa_log = None
    with LOCK_ENVIO_GLOBAL:
        _dedup_limpar_dia_locked()
        matches = _dedup_encontrar_matches_locked(info_novo)
        preco_ant = 0.0
        queda = False
        msgs = []
        chaves_antigas = []
        if matches:
            preco_ant, p_novo, queda, msgs = _dedup_analisar_matches(matches, preco)
            chaves_antigas = [k for k, _ in matches]
            if not queda:
                _recusa_log = (info_novo.get("titulo_norm", "")[:60], preco_ant, p_novo)
                _recusa = {
                    "permitido": False,
                    "motivo": "dedup_persistente_hoje",
                    "queda": False,
                    "preco_anterior": preco_ant,
                    "preco_atual": p_novo,
                    "msg_antigas": [],
                    "chaves_antigas": chaves_antigas,
                    "reserva": None,
                }
        else:
            p_novo = float(info_novo.get("preco") or 0)
            if (
                p_novo > 0
                and preco_ant_hist > 0
                and p_novo <= preco_ant_hist * 0.95 + 1e-9
            ):
                queda = True
                preco_ant = preco_ant_hist
                if (
                    isinstance(entrada_hist, dict)
                    and entrada_hist.get("dia") == _hoje_br()
                    and entrada_hist.get("message_id")
                ):
                    try:
                        msgs = [(
                            str(entrada_hist.get("chat_id") or chat_id or ""),
                            int(entrada_hist.get("message_id")),
                        )]
                    except (TypeError, ValueError):
                        msgs = []
        if _recusa is None:
            chave_nova = "unico:%s:%d:%s" % (_hoje_br(), time.time_ns(), uuid.uuid4().hex[:8])
            reserva = {
                "chave": chave_nova,
                "ts": info_novo["ts"],
                "anterior_chaves": chaves_antigas,
                "queda": bool(queda),
                "preco_anterior": preco_ant,
            }
            info_novo["status"] = "RESERVADO"
            info_novo["reserva_ts"] = info_novo["ts"]
            if queda:
                info_novo["preco_anterior"] = preco_ant
            ENVIADOS_HOJE_UNICO[chave_nova] = info_novo
            if len(ENVIADOS_HOJE_UNICO) > ENVIADOS_HOJE_UNICO_MAX:
                _poda_itens = list(ENVIADOS_HOJE_UNICO.items())
                _poda_remover = len(ENVIADOS_HOJE_UNICO) - ENVIADOS_HOJE_UNICO_MAX
    if _recusa is not None:
        log.info(
            "TRAVA DEDUP UNICO: reserva recusada dedup_persistente_hoje '%s' (anterior R$ %.2f, atual R$ %.2f)",
            _recusa_log[0], _recusa_log[1], _recusa_log[2],
        )
        return _recusa
    if _poda_itens is not None and _poda_remover > 0:
        ordenados = sorted(
            _poda_itens,
            key=lambda kv: float((kv[1] or {}).get("ts") or 0),
        )
        remover_chaves = [k for k, _ in ordenados[:_poda_remover]]
        with LOCK_ENVIO_GLOBAL:
            for k_rem in remover_chaves:
                ENVIADOS_HOJE_UNICO.pop(k_rem, None)
    _dedup_agendar_persistencia()
    if queda:
        log.info(
            "TRAVA DEDUP UNICO: queda >=5%% confirmada '%s' de R$ %.2f para R$ %.2f (msgs=%s)",
            info_novo.get("titulo_norm", "")[:60], preco_ant,
            float(info_novo.get("preco") or 0), msgs,
        )
    return {
        "permitido": True,
        "motivo": "queda_preco" if queda else "novo",
        "queda": bool(queda),
        "preco_anterior": preco_ant,
        "preco_atual": float(info_novo.get("preco") or 0),
        "msg_antigas": msgs,
        "chaves_antigas": chaves_antigas,
        "reserva": reserva,
    }


async def reservar_oferta_dia_unico_async(*args, **kwargs):
    async with LOCK_ENVIO_GLOBAL:
        return reservar_oferta_dia_unico(*args, **kwargs)


def _dedup_ref_reserva(reserva):
    if isinstance(reserva, dict) and isinstance(reserva.get("reserva"), dict):
        return reserva.get("reserva")
    return reserva if isinstance(reserva, dict) else {}


def revalidar_reserva_dia_unico(reserva, titulo, preco=None, link="", canonical_id="",
                                preco_original=None, photo_hash="", file_unique_id=""):
    ref = _dedup_ref_reserva(reserva)
    chave = str(ref.get("chave") or "").strip()
    if not chave:
        return {"permitido": True, "motivo": "sem_reserva"}
    info_novo = _dedup_montar_info(
        titulo, preco, link=link, canonical_id=canonical_id,
        photo_hash=photo_hash, file_unique_id=file_unique_id,
        preco_original=preco_original,
    )
    with LOCK_ENVIO_GLOBAL:
        _dedup_limpar_dia_locked()
        matches = [(k, v) for k, v in _dedup_encontrar_matches_locked(info_novo) if str(k) != chave]
        if matches:
            preco_ant, p_novo, queda, msgs = _dedup_analisar_matches(matches, preco)
            if not queda:
                ENVIADOS_HOJE_UNICO.pop(chave, None)
                return {
                    "permitido": False,
                    "motivo": "dedup_persistente_hoje",
                    "queda": False,
                    "preco_anterior": preco_ant,
                    "preco_atual": p_novo,
                    "msg_antigas": [],
                    "chaves_antigas": [k for k, _ in matches],
                }
        atual = ENVIADOS_HOJE_UNICO.get(chave)
        if isinstance(atual, dict):
            _antes_reval = dict(atual)
            atual["link"] = info_novo.get("link") or atual.get("link") or ""
            atual["link_limpo"] = info_novo.get("link_limpo") or atual.get("link_limpo") or ""
            if info_novo.get("canonical_id"):
                atual["canonical_id"] = info_novo.get("canonical_id")
            if info_novo.get("preco_original"):
                atual["preco_original"] = info_novo.get("preco_original")
            aliases = list(atual.get("aliases") or [])
            for a in info_novo.get("aliases") or []:
                if a not in aliases:
                    aliases.append(a)
            atual["aliases"] = aliases
            ENVIADOS_HOJE_UNICO.reindexar(chave, _antes_reval)
    return {"permitido": True, "motivo": "ok", "queda": False}


def confirmar_oferta_dia_unico(reserva, message_id=None, chat_id=None):
    ref = _dedup_ref_reserva(reserva)
    chave = str(ref.get("chave") or "").strip()
    if not chave:
        return False
    alterou = False
    with LOCK_ENVIO_GLOBAL:
        info = ENVIADOS_HOJE_UNICO.get(chave)
        if not isinstance(info, dict):
            return False
        try:
            if float(info.get("reserva_ts") or info.get("ts") or 0) != float(ref.get("ts") or info.get("reserva_ts") or info.get("ts") or 0):
                return False
        except (TypeError, ValueError):
            pass
        if info.get("status") != "RESERVADO":
            return False
        if ref.get("queda"):
            for ant in ref.get("anterior_chaves") or []:
                if str(ant) != chave:
                    ENVIADOS_HOJE_UNICO.pop(str(ant), None)
        info["status"] = "ENVIADO"
        info["message_id"] = int(message_id) if message_id else None
        if chat_id:
            info["chat_id"] = str(chat_id).strip()
        info["ts"] = time.time()
        info["reserva_ts"] = None
        info_snap = dict(info)
        alterou = True
    if alterou:
        _dedup_agendar_persistencia()
        try:
            _registrar_preco_historico_info(info_snap, message_id=message_id, chat_id=chat_id)
        except Exception as e:
            log.debug("Falha registrando preco no historico: %s", e)
    return alterou


def cancelar_oferta_dia_unico(reserva):
    ref = _dedup_ref_reserva(reserva)
    chave = str(ref.get("chave") or "").strip()
    if not chave:
        return False
    alterou = False
    with LOCK_ENVIO_GLOBAL:
        info = ENVIADOS_HOJE_UNICO.get(chave)
        if not isinstance(info, dict) or info.get("status") != "RESERVADO":
            return False
        try:
            ts_info = float(info.get("reserva_ts") or info.get("ts") or 0)
            ts_ref = float(ref.get("ts") or ts_info)
            if abs(ts_info - ts_ref) > 0.001:
                return False
        except (TypeError, ValueError):
            pass
        ENVIADOS_HOJE_UNICO.pop(chave, None)
        alterou = True
    if alterou:
        _dedup_agendar_persistencia()
    return alterou


def _dedup_snapshot_hoje():
    with LOCK_ENVIO_GLOBAL:
        _dedup_limpar_dia_locked()
        itens = dict(ENVIADOS_HOJE_UNICO)
    if len(itens) > ENVIADOS_HOJE_UNICO_MAX:
        ordenados = sorted(
            itens.items(),
            key=lambda kv: float((kv[1] or {}).get("ts") or 0),
        )
        itens = dict(ordenados[-ENVIADOS_HOJE_UNICO_MAX:])
    return {"data": _hoje_br(), "itens": itens}


def _dedup_gravar_snapshot(snapshot):
    try:
        dados = dict(snapshot or {})
        dia = dados.get("data") or _hoje_br()
        itens = dados.get("itens") if isinstance(dados.get("itens"), dict) else {}
        itens_ordenados = sorted(
            itens.items(),
            key=lambda kv: float((kv[1] or {}).get("ts") or 0),
        )
        if len(itens_ordenados) > ENVIADOS_HOJE_UNICO_MAX:
            itens_ordenados = itens_ordenados[-ENVIADOS_HOJE_UNICO_MAX:]
        itens = dict(itens_ordenados)
        ids = []
        try:
            if ALERTADOS_PATH.exists():
                atual = json.loads(ALERTADOS_PATH.read_text(encoding="utf-8") or "{}")
                if isinstance(atual, list):
                    ids = [str(x) for x in atual if x]
                elif isinstance(atual, dict) and atual.get("data") == dia:
                    ids = [str(x) for x in (atual.get("ids") or []) if x]
        except Exception:
            ids = []
        with _ENVIADOS_HOJE_FILE_LOCK:
            tmp_alert = ALERTADOS_PATH.with_name(ALERTADOS_PATH.name + ".unico.tmp")
            tmp_alert.write_text(
                json.dumps({"data": dia, "ids": ids, "itens": itens}, ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
            try:
                os.replace(tmp_alert, ALERTADOS_PATH)
            except Exception:
                tmp_alert.replace(ALERTADOS_PATH)
            tmp_env = ENVIADOS_HOJE_PATH.with_name(ENVIADOS_HOJE_PATH.name + ".unico.tmp")
            tmp_env.write_text(
                json.dumps({"data": dia, "itens": itens}, ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
            try:
                os.replace(tmp_env, ENVIADOS_HOJE_PATH)
            except Exception:
                tmp_env.replace(ENVIADOS_HOJE_PATH)
    except Exception as e:
        log.debug("Falha persistindo dedup unico: %s", e)


async def persistir_enviados_hoje_unico_async():
    snapshot = _dedup_snapshot_hoje()
    await asyncio.to_thread(_dedup_gravar_snapshot, snapshot)


def _agendar_persistencia(tipo):
    global _PERSIST_TIMER
    tipo = str(tipo or "")
    if tipo not in _PERSIST_PEND:
        return
    with _PERSIST_LOCK:
        _PERSIST_PEND[tipo] = int(_PERSIST_PEND.get(tipo, 0)) + 1
        atingiu_lote = _PERSIST_PEND[tipo] >= _PERSIST_MAX_OPS
        if _PERSIST_TIMER is None:
            atraso = 0.05 if atingiu_lote else _PERSIST_INTERVALO_SEG
            timer = threading.Timer(atraso, _executar_flush_persistencia)
            timer.daemon = True
            timer.name = "persist-debounce"
            _PERSIST_TIMER = timer
            timer.start()
        elif atingiu_lote:
            try:
                _PERSIST_TIMER.cancel()
            except Exception:
                pass
            timer = threading.Timer(0.05, _executar_flush_persistencia)
            timer.daemon = True
            timer.name = "persist-debounce"
            _PERSIST_TIMER = timer
            timer.start()


def _executar_flush_persistencia():
    global _PERSIST_TIMER, _PERSIST_SNAPSHOT_PRODUTOS
    with _PERSIST_IO_LOCK:
        with _PERSIST_LOCK:
            _PERSIST_TIMER = None
            pend = {k: int(v or 0) for k, v in _PERSIST_PEND.items()}
            for k in _PERSIST_PEND:
                _PERSIST_PEND[k] = 0
            snap_produtos = _PERSIST_SNAPSHOT_PRODUTOS
            _PERSIST_SNAPSHOT_PRODUTOS = None
        if pend.get("dedup"):
            try:
                _dedup_gravar_snapshot(_dedup_snapshot_hoje())
            except Exception as e:
                log.debug("Falha flush dedup: %s", e)
        if pend.get("produtos") and snap_produtos is not None:
            try:
                _gravar_snapshot_produtos_enviados(snap_produtos)
            except Exception as e:
                log.debug("Falha flush produtos: %s", e)
        if pend.get("historico"):
            try:
                with _HISTORICO_MEM_LOCK:
                    dados_hist = dict(_HISTORICO_MEM or {})
                _gravar_json_atomico(HISTORICO_ENVIADOS_PATH, dados_hist)
            except Exception as e:
                log.debug("Falha flush historico: %s", e)


def _flush_persistencias_pendentes():
    global _PERSIST_TIMER
    with _PERSIST_LOCK:
        timer = _PERSIST_TIMER
        _PERSIST_TIMER = None
        if timer is not None:
            try:
                timer.cancel()
            except Exception:
                pass
        tem_pend = any(int(v or 0) > 0 for v in _PERSIST_PEND.values())
    if tem_pend:
        _executar_flush_persistencia()
    else:
        with _PERSIST_IO_LOCK:
            pass


def _dedup_agendar_persistencia():
    _agendar_persistencia("dedup")


def _agendar_gravacao_produtos(snapshot):
    global _PERSIST_SNAPSHOT_PRODUTOS
    with _PERSIST_LOCK:
        _PERSIST_SNAPSHOT_PRODUTOS = snapshot
    _agendar_persistencia("produtos")


def _dedup_carregar_hoje():
    hoje = _hoje_br()
    dados = {}
    try:
        if ALERTADOS_PATH.exists():
            bruto = json.loads(ALERTADOS_PATH.read_text(encoding="utf-8") or "{}")
            itens = None
            if isinstance(bruto, dict) and bruto.get("data") == hoje and isinstance(bruto.get("itens"), dict):
                itens = bruto.get("itens")
            if isinstance(itens, dict):
                for chave, info in itens.items():
                    if isinstance(info, dict) and info.get("dia") == hoje:
                        info = dict(info)
                        if info.get("status") == "RESERVADO":
                            info["status"] = "ENVIADO"
                            info["reserva_ts"] = None
                        dados[str(chave)] = info
    except Exception as e:
        log.debug("Falha lendo itens do dedup unico em alertados.json: %s", e)
    try:
        if not dados and ENVIADOS_HOJE_PATH.exists():
            bruto = json.loads(ENVIADOS_HOJE_PATH.read_text(encoding="utf-8") or "{}")
            itens = None
            if isinstance(bruto, dict) and bruto.get("data") == hoje and isinstance(bruto.get("itens"), dict):
                itens = bruto.get("itens")
            elif isinstance(bruto, dict):
                itens = bruto
            if isinstance(itens, dict):
                for chave, info in itens.items():
                    if isinstance(info, dict) and info.get("dia") == hoje:
                        info = dict(info)
                        if info.get("status") == "RESERVADO":
                            info["status"] = "ENVIADO"
                            info["reserva_ts"] = None
                        dados[str(chave)] = info
    except Exception as e:
        log.debug("Falha lendo enviados_hoje.json no dedup unico: %s", e)
    if len(dados) > ENVIADOS_HOJE_UNICO_MAX:
        ordenados = sorted(dados.items(), key=lambda kv: float((kv[1] or {}).get("ts") or 0))
        dados = dict(ordenados[-ENVIADOS_HOJE_UNICO_MAX:])
    return dados


def _dedup_fmt_preco(valor):
    try:
        return ("%.2f" % float(valor)).replace(".", ",")
    except (TypeError, ValueError):
        return "0,00"


def aplicar_tag_baixou_preco(legenda, preco_anterior, preco_atual):
    corpo = str(legenda or "")
    corpo = corpo.replace("BAIXOU DE PREÇO HEIMM", TAG_CAIU_PRECO)
    corpo = corpo.replace("BAIXOU DE PREÇO HEIN", TAG_CAIU_PRECO)
    pa = pb = 0.0
    try:
        pa = float(preco_anterior or 0)
        pb = float(preco_atual or 0)
    except (TypeError, ValueError):
        pa = pb = 0.0
    houve_queda = pa > 0 and pb > 0 and pb <= pa * 0.95 + 1e-9
    if not houve_queda:
        if "ALERTA DE BUG ENCONTRADO" in corpo or "OFERTA ENCONTRADA" in corpo:
            return corpo
        if TAG_CAIU_PRECO in corpo:
            return corpo
    elif TAG_CAIU_PRECO in corpo and "De: R$" in corpo and "Por: R$" in corpo:
        return corpo
    topo = TAG_CAIU_PRECO
    if pa > 0 and pb > 0:
        pct_off = max(0.0, (pa - pb) / pa * 100.0)
        topo += "\nDe: R$ %s\nPor: R$ %s (%.0f%% OFF)" % (
            _dedup_fmt_preco(pa), _dedup_fmt_preco(pb), pct_off
        )
    if houve_queda:
        corpo = corpo.replace(TAG_CAIU_PRECO, "").lstrip()
    return topo + "\n\n" + corpo


ENVIADOS_HOJE_UNICO.update(_dedup_carregar_hoje())
HISTORICO_PRECOS.update(_carregar_historico_precos())


def _extrair_modelo_preco(texto):
    """Extrai modelo/codigo alfanumerico e preco do titulo para dedup atomico em RAM."""
    if not texto:
        return "", 0.0
    t = str(texto or "").lower()
    # Remover prefixos de promocao/Chamada
    t = re.sub(r"^(?:WAP TEM QUALIDADE|CORRE|IMPERDIVEL|PROMO(?:CAO)?|PRECO|OFERTA)\s+", " ", t, flags=re.IGNORECASE)
    t = re.sub(r"^(?:WAP\s+)\S+\s+", " ", t, flags=re.IGNORECASE)
    # Extrair preco
    preco_match = re.search(r"r\$\s*([0-9.,]+)", t)
    preco = 0.0
    if preco_match:
        try:
            preco = float(preco_match.group(1).replace(".", "").replace(",", "."))
        except ValueError:
            pass
    # Extrair codigo alfanumerico do modelo
    # Strategy: remove termos genericos de produto, depois extrai tokens que tenham
    # tanto letras quanto digitos (codigo de modelo típico: "wap bpf 12k3").
    # A chave e formada pela sequencia ordenada de todos os tokens modelo,
    # garantindo consistencia entre canais diferentes com titulos diferentes.
    
    # Remover termos de produto genericos que nao sao modelo
    # Incluir tensoes comuns de bateria para nao serem confundidas como codigo de modelo
    stop_modelo = {"para", "de", "e", "ou", "com", "por", "voce", "voc", "promocao", "oferta",
                   "bug", "urgente", "furadeira", "parafusadeira", "bateria", "kit", "bluetooth",
                   "original", "novo", "top", "melhor", "havia", "anto", "squeeze", "termico",
                   "co", "tipo", "modelo", "desc", "versao", "wap", "aviso", "promo",
                   "12v", "24v", "36v", "48v", "110v", "220v", "5v", "9v"}
    # Remover cada termo individualmente (substituir por espaco)
    for termo_remover in stop_modelo:
        t = re.sub(r"\b" + re.escape(termo_remover) + r"\b", " ", t, flags=re.IGNORECASE)
    t = re.sub(r"\s+", " ", t).strip()
    
    # Buscar todos os tokens
    tokens = re.findall(r"[a-z0-9]+", t)
    
    # Classificar tokens: modelo (tem tanto letra quanto numero) vs apenas numero vs apenas letra
    tokens_modelo = []  # tokens com ambas letras e digitos (codigos de modelo typicos)
    tokens_apenas_num = []
    tokens_apenas_let = []
    
    for tok in tokens:
        tem_letra = any(c.isalpha() for c in tok)
        tem_numero = any(c.isdigit() for c in tok)
        if tem_letra and tem_numero:
            tokens_modelo.append(tok)
        elif tem_numero and not tem_letra:
            tokens_apenas_num.append(tok)
        elif tem_letra and not tem_numero:
            tokens_apenas_let.append(tok)
    
    # Juntar todos os tokens modelo em uma chave sequencial
    # Isso garante que "wap bpf 12k3" e "wap bpf 12k3" geram a mesma chave
    # Mesmo que canais diferentes tenham titulos ligeiramente diferentes
    codigo = " ".join(tokens_modelo) if tokens_modelo else ""
    
    # Extrair preco final do texto
    preco_final = 0.0
    if preco_match:
        try:
            preco_final = float(preco_match.group(1).replace(".", "").replace(",", "."))
        except ValueError:
            pass
    
    return codigo, preco_final


def chave_dedup(texto, link=""):
    codigo_modelo, preco = _extrair_modelo_preco(texto)
    link_norm = normalizar_link_produto(link)
    # Chave primaria: modelo + preco (atomicamente em RAM, < 1ms)
    if codigo_modelo and preco > 0:
        base = f"modelo:{codigo_modelo}|preco:{preco:.2f}"
    elif link_norm:
        base = "url|" + link_norm
    else:
        nome = limpar_nome_produto(texto).lower()
        nome = re.sub(r"[^a-z0-9 ]+", " ", nome)
        nome = re.sub(r"\s+", " ", nome).strip()[:50]
        base = "titulo|" + nome
    return hashlib.sha1(base.encode("utf-8", errors="ignore")).hexdigest()


def _sem_acentos(texto):
    base = unicodedata.normalize("NFKD", str(texto or ""))
    return "".join(c for c in base if not unicodedata.combining(c))


def gerar_assinatura_produto(titulo):
    """Assinatura curta e normalizada do produto (5 primeiras palavras tecnicas)."""
    if not titulo:
        return ""
    texto = limpar_nome_produto(limpar_texto_para_analise(str(titulo)) or str(titulo))
    t = _sem_acentos(texto).lower()
    t = re.sub(r"r\$\s*[0-9.,]+", " ", t)
    t = re.sub(r"\b\d{1,2}\s*x\s*(?:de\s*)?(?:r\$\s*)?[0-9.,]+", " ", t)
    t = re.sub(r"[^a-z0-9]+", " ", t)
    tokens = t.split()
    codigos = []
    for token in tokens:
        if re.fullmatch(r"83(?:khs?|mms?)[a-z0-9]{3,}", token) and token not in codigos:
            codigos.append(token)
    chaves = list(codigos)
    tecnicos = 0
    for token in tokens:
        if token in codigos:
            continue
        if token in _PALAVRAS_GENERICAS_ASSINATURA:
            continue
        if re.fullmatch(r"\d{1,2}x|x", token):
            continue
        chaves.append(token)
        tecnicos += 1
        if tecnicos >= 5:
            break
    for unidade in extrair_unidades_dedup(str(titulo)):
        if unidade not in chaves:
            chaves.append(unidade)
    return " ".join(chaves)


def _carregar_produtos_enviados():
    dados = {}
    try:
        if PRODUTOS_PATH.exists():
            raw = json.loads(PRODUTOS_PATH.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                agora = time.time()
                for assinatura, info in raw.items():
                    if not assinatura or not isinstance(info, dict):
                        continue
                    try:
                        preco = float(info.get("preco"))
                        ts = float(info.get("ts") or 0)
                    except (TypeError, ValueError):
                        continue
                    if ts <= 0 or agora - ts > JANELA_PRODUTO_SEGUNDOS or not _timestamp_e_hoje(ts):
                        continue
                    dados[str(assinatura)] = {"preco": preco, "ts": ts}
    except Exception as e:
        log.warning("Falha ao ler produtos_enviados.json: %s", e)
    return dados


def _snapshot_produtos_enviados_locked():
    if len(PRODUTOS_ENVIADOS) > MAX_PRODUTOS_MEMORIA:
        ordenados = sorted(
            PRODUTOS_ENVIADOS.items(),
            key=lambda kv: float(kv[1].get("ts") or 0),
        )
        remover = len(PRODUTOS_ENVIADOS) - MAX_PRODUTOS_MEMORIA
        for assinatura, _ in ordenados[:remover]:
            PRODUTOS_ENVIADOS.pop(assinatura, None)
    return {k: (dict(v) if isinstance(v, dict) else v) for k, v in PRODUTOS_ENVIADOS.items()}


def _gravar_snapshot_produtos_enviados(snapshot):
    try:
        _gravar_json_atomico(PRODUTOS_PATH, snapshot)
    except Exception as e:
        log.warning("Falha ao salvar produtos_enviados.json: %s", e)


def _salvar_produtos_enviados():
    with PRODUTOS_LOCK:
        snapshot = _snapshot_produtos_enviados_locked()
    _gravar_snapshot_produtos_enviados(snapshot)


def _limpar_produtos_expirados_locked(agora):
    expirados = [
        assinatura
        for assinatura, info in PRODUTOS_ENVIADOS.items()
        if agora - float(info.get("ts") or 0) > JANELA_PRODUTO_SEGUNDOS
        or not _timestamp_e_hoje(info.get("ts"))
    ]
    for assinatura in expirados:
        PRODUTOS_ENVIADOS.pop(assinatura, None)
    return bool(expirados)


def _get_produtos_async_lock():
    return _obter_tg_send_async_lock()


def _namespace_produto_chat(chave, chat_id=None):
    if not chave:
        return chave
    cid = _normalizar_chat_id(chat_id)
    if cid and not _eh_id_principal_telegram(cid) and _grupo_convidado_ativo(cid):
        return f"chat:{cid}|{chave}"
    return chave


def reservar_envio_produto(texto, preco, link="", chat_id=None, janela_segundos=None, permitir_queda=True):
    """Decide e reserva o envio de forma atomica (trava dupla: URL limpa + assinatura).

    Retorna (deve_enviar, preco_anterior, assinatura, snapshot).
    - URL limpa OU assinatura ja enviada na janela (padrao 12h) bloqueia
    - permitir_queda=False bloqueia qualquer reenvio dentro da janela
    - produto/link novo ou queda real >= R$ 5: envia e reserva
    - chat_id de grupo convidado ativo isola a deduplicacao por grupo
    """
    try:
        preco_num = float(preco) if preco is not None else None
    except (TypeError, ValueError):
        preco_num = None

    assinatura = _namespace_produto_chat(gerar_assinatura_produto(texto), chat_id)
    url_limpa = url_limpa_dedup(link)
    chave_url = _namespace_produto_chat(f"url|{url_limpa}" if url_limpa else "", chat_id)
    chave_titulo = _namespace_produto_chat(_assinatura_titulo_dedup(texto), chat_id)
    if not assinatura and not chave_url and not chave_titulo:
        return True, None, "", None
    preco_ref = preco_num if preco_num is not None and preco_num > 0 else 0.0

    def _preco_entrada(entrada):
        try:
            return float(entrada.get("preco"))
        except (TypeError, ValueError):
            return 0.0

    def _ts_entrada(entrada):
        try:
            return float(entrada.get("ts") or 0)
        except (TypeError, ValueError):
            return 0.0

    try:
        janela = JANELA_PRODUTO_SEGUNDOS if janela_segundos is None else max(0.0, float(janela_segundos))
    except (TypeError, ValueError):
        janela = JANELA_PRODUTO_SEGUNDOS

    agora = time.time()
    _snapshot_prod_disco = None
    _resultado_bloqueio = None
    _chave_historico_salvar = ""
    snapshot = None
    preco_anterior_ref = None
    with PRODUTOS_LOCK:
        expirou = _limpar_produtos_expirados_locked(agora)
        entrada_sig = PRODUTOS_ENVIADOS.get(assinatura) if assinatura else None
        entrada_url = PRODUTOS_ENVIADOS.get(chave_url) if chave_url else None
        entrada_titulo = PRODUTOS_ENVIADOS.get(chave_titulo) if chave_titulo else None
        candidatas = [e for e in (entrada_url, entrada_sig, entrada_titulo) if e is not None]
        unidades_novo = set(extrair_unidades_dedup(str(texto or "")))
        encontrados = []
        for e in candidatas:
            if not (agora - _ts_entrada(e) <= janela and _timestamp_e_hoje(_ts_entrada(e))):
                continue
            unidades_e = set(e.get("unidades") or [])
            if unidades_novo and unidades_e and unidades_novo != unidades_e:
                continue
            encontrados.append(e)

        if encontrados:
            for entrada in encontrados:
                preco_anterior = _preco_entrada(entrada)
                queda_real = (
                    permitir_queda
                    and preco_num is not None
                    and preco_num > 0
                    and preco_anterior > 0
                    and preco_num <= preco_anterior * 0.95
                )
                if not queda_real:
                    if expirou:
                        _snapshot_prod_disco = _snapshot_produtos_enviados_locked()
                    _resultado_bloqueio = (False, preco_anterior, assinatura, None)
                    break

        if _resultado_bloqueio is None:
            preco_anterior_ref = _preco_entrada(encontrados[0]) if encontrados else None
            try:
                chave_historico = _gerar_chave_canonica(texto, preco_ref)
            except Exception:
                chave_historico = ""
            snapshot = {
                "anterior": dict(entrada_sig) if isinstance(entrada_sig, dict) else None,
                "anterior_url": dict(entrada_url) if isinstance(entrada_url, dict) else None,
                "anterior_titulo": dict(entrada_titulo) if isinstance(entrada_titulo, dict) else None,
                "chave_url": chave_url,
                "chave_titulo": chave_titulo,
                "chave_historico": chave_historico,
                "preco": preco_ref,
                "ts": agora,
            }
            dia_hoje = _hoje_br()
            unidades_lista = sorted(unidades_novo)
            if assinatura:
                PRODUTOS_ENVIADOS[assinatura] = {"preco": preco_ref, "ts": agora, "dia": dia_hoje, "unidades": unidades_lista}
            if chave_url:
                PRODUTOS_ENVIADOS[chave_url] = {"preco": preco_ref, "ts": agora, "dia": dia_hoje, "unidades": unidades_lista}
            if chave_titulo:
                PRODUTOS_ENVIADOS[chave_titulo] = {"preco": preco_ref, "ts": agora, "dia": dia_hoje, "unidades": unidades_lista}
            _snapshot_prod_disco = _snapshot_produtos_enviados_locked()
            _chave_historico_salvar = chave_historico
    if _snapshot_prod_disco is not None:
        _agendar_gravacao_produtos(_snapshot_prod_disco)
    # Salvar histórico de dedup blindado (24h) fora do PRODUTOS_LOCK
    if _chave_historico_salvar:
        try:
            historico_atual = _carregar_historico_enviados()
            historico_atual[_chave_historico_salvar] = agora
            _salvar_historico_enviados(historico_atual, adiar=True)
        except Exception:
            pass
    if _resultado_bloqueio is not None:
        return _resultado_bloqueio
    return True, preco_anterior_ref, assinatura, snapshot


def desfazer_reserva_produto(assinatura, snapshot):
    if not snapshot:
        return
    _snapshot_prod_disco = None
    with PRODUTOS_LOCK:
        chaves = []
        if assinatura:
            chaves.append((assinatura, snapshot.get("anterior")))
        chave_url = snapshot.get("chave_url")
        if chave_url:
            chaves.append((chave_url, snapshot.get("anterior_url")))
        chave_titulo = snapshot.get("chave_titulo")
        if chave_titulo:
            chaves.append((chave_titulo, snapshot.get("anterior_titulo")))
        for chave, anterior in chaves:
            atual = PRODUTOS_ENVIADOS.get(chave)
            if not atual:
                continue
            try:
                mesmo_preco = abs(float(atual.get("preco")) - float(snapshot.get("preco"))) <= 0.001
                mesmo_ts = abs(float(atual.get("ts")) - float(snapshot.get("ts"))) <= 0.001
            except (TypeError, ValueError):
                continue
            if not (mesmo_preco and mesmo_ts):
                continue
            if anterior is None:
                PRODUTOS_ENVIADOS.pop(chave, None)
            else:
                PRODUTOS_ENVIADOS[chave] = anterior
        _snapshot_prod_disco = _snapshot_produtos_enviados_locked()
    if _snapshot_prod_disco is not None:
        _agendar_gravacao_produtos(_snapshot_prod_disco)
    chave_historico = str(snapshot.get("chave_historico") or "").strip()
    if chave_historico:
        try:
            dados_hist = _carregar_historico_enviados()
            if isinstance(dados_hist, dict):
                try:
                    ts_snapshot = float(snapshot.get("ts") or 0)
                    ts_hist = float(dados_hist.get(chave_historico))
                except (TypeError, ValueError):
                    ts_snapshot = 0.0
                    ts_hist = None
                if ts_hist is not None and abs(ts_hist - ts_snapshot) <= 0.001:
                    dados_hist.pop(chave_historico, None)
                    _salvar_historico_enviados(dados_hist, adiar=True)
        except Exception as e:
            log.debug("Falha ao desfazer historico de envio: %s", e)


def produto_ja_enviado_recente(texto, preco, link="", chat_id=None, janela_segundos=None, permitir_queda=True):
    """Consulta sem reservar se o produto/URL ja foi enviado dentro da janela."""
    try:
        preco_num = float(preco) if preco is not None else None
    except (TypeError, ValueError):
        preco_num = None
    if preco_num is None:
        return False
    assinatura = _namespace_produto_chat(gerar_assinatura_produto(texto), chat_id)
    url_limpa = url_limpa_dedup(link)
    chave_url = _namespace_produto_chat(f"url|{url_limpa}" if url_limpa else "", chat_id)
    chave_titulo = _namespace_produto_chat(_assinatura_titulo_dedup(texto), chat_id)
    chaves = [k for k in (chave_url, assinatura, chave_titulo) if k]
    if not chaves:
        return False
    try:
        janela = JANELA_PRODUTO_SEGUNDOS if janela_segundos is None else max(0.0, float(janela_segundos))
    except (TypeError, ValueError):
        janela = JANELA_PRODUTO_SEGUNDOS
    agora = time.time()
    with PRODUTOS_LOCK:
        for chave in chaves:
            entrada = PRODUTOS_ENVIADOS.get(chave)
            if not isinstance(entrada, dict):
                continue
            try:
                ts = float(entrada.get("ts") or 0)
                preco_anterior = float(entrada.get("preco"))
            except (TypeError, ValueError):
                continue
            if agora - ts > janela or not _timestamp_e_hoje(ts):
                continue
            if not permitir_queda or preco_num > preco_anterior - QUEDA_MINIMA_PRODUTO:
                return True
    return False


# carrega dedup persistente por produto
PRODUTOS_ENVIADOS.update(_carregar_produtos_enviados())


def ja_enviado(chave):
    global _ENVIADOS_DIA
    with _HISTORICO_LOCK:
        historico = _carregar_historico_enviados()
    with ENVIADOS_LOCK:
        hoje = _hoje_br()
        if _ENVIADOS_DIA != hoje:
            ENVIADOS.clear()
            _ENVIADOS_DIA = hoje
        if chave in ENVIADOS:
            return True
        # Verifica dedup blindado por produto normalizado + preço (24h)
        try:
            # extrair titulo e preço da chave (formato: origem|identificador|texto)
            partes = chave.split("|", 2)
            if len(partes) >= 3:
                titulo_texto = partes[2]
                # tenta extrair preço do texto
                preco_match = re.search(r"r\$\s*([0-9.,]+)", titulo_texto)
                preco = preco_match.group(1) if preco_match else "0"
                chave_canonica = _gerar_chave_canonica(titulo_texto, preco)
                if chave_canonica in historico:
                    return True
        except Exception:
            pass
        return False


def chave_msg(origem, identificador, texto):
    # compat; dedup principal usa chave_dedup
    base = f"{origem}|{identificador}|{texto}".encode("utf-8", errors="ignore")
    return hashlib.sha1(base).hexdigest()


def _formato_imagem_bytes(dados):
    try:
        b = bytes(dados[:32])
    except Exception:
        return None
    if len(b) < 4:
        return None
    if b.startswith(b"\xff\xd8\xff"):
        return "image/jpeg", ".jpg"
    if b.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png", ".png"
    if b.startswith((b"GIF87a", b"GIF89a")):
        return "image/gif", ".gif"
    if len(b) >= 12 and b[:4] == b"RIFF" and b[8:12] == b"WEBP":
        return "image/webp", ".webp"
    return None


def _imagem_bytes_valida(dados, content_type=""):
    if not dados or len(dados) <= 1000:
        return False
    ct = (content_type or "").split(";")[0].strip().lower()
    if ct and not ct.startswith("image/"):
        return False
    return _formato_imagem_bytes(dados) is not None


def _extrair_imagem_mercadolivre_api(url, timeout=5):
    chave = str(url or "").strip()
    if not chave:
        return None
    agora = time.time()
    with _IMAGEM_ML_CACHE_LOCK:
        item = _IMAGEM_ML_CACHE.get(chave)
    if item and agora - item[0] <= _IMAGEM_ML_TTL:
        return item[1]
    resultado = _extrair_imagem_mercadolivre_api_impl(chave, timeout)
    with _IMAGEM_ML_CACHE_LOCK:
        if len(_IMAGEM_ML_CACHE) > 1500:
            for k in sorted(_IMAGEM_ML_CACHE, key=lambda x: _IMAGEM_ML_CACHE[x][0])[:300]:
                _IMAGEM_ML_CACHE.pop(k, None)
        _IMAGEM_ML_CACHE[chave] = (agora, resultado)
    return resultado


def _extrair_imagem_mercadolivre_api_impl(url, timeout=5):
    """v10.6: API direta api.mercadolibre.com DESLIGADA."""
    return None


def _extrair_imagem_og_pagina(url, timeout=6):
    u = str(url or "").strip()
    if not u.startswith(("http://", "https://")):
        return None
    chave = u
    agora = time.time()
    with _IMAGEM_OG_CACHE_LOCK:
        item = _IMAGEM_OG_CACHE.get(chave)
    if item and agora - item[0] <= _IMAGEM_OG_TTL:
        return item[1]
    resultado = _extrair_imagem_og_pagina_impl(u, timeout)
    with _IMAGEM_OG_CACHE_LOCK:
        if len(_IMAGEM_OG_CACHE) > 1500:
            for k in sorted(_IMAGEM_OG_CACHE, key=lambda x: _IMAGEM_OG_CACHE[x][0])[:300]:
                _IMAGEM_OG_CACHE.pop(k, None)
        _IMAGEM_OG_CACHE[chave] = (agora, resultado)
    return resultado


def _extrair_imagem_og_pagina_impl(url, timeout=6):
    if not url or not str(url).startswith(("http://", "https://")):
        return None
    try:
        from urllib.parse import urljoin
        r = requests.get(
            str(url),
            timeout=timeout,
            allow_redirects=True,
            headers={
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
                "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                "Accept-Language": "pt-BR,pt;q=0.9,en;q=0.8",
            },
        )
        if getattr(r, "status_code", 0) != 200:
            return None
        html_txt = str(getattr(r, "text", "") or "")
        padrao = r'<meta\b[^>]*(?:property|name)\s*=\s*["\'](?:og:image(?::secure_url)?|twitter:image(?::src)?)["\'][^>]*>'
        candidatos = []
        for tag in re.findall(padrao, html_txt, flags=re.IGNORECASE):
            m = re.search(r'content\s*=\s*["\']([^"\']+)["\']', tag, flags=re.IGNORECASE)
            if m:
                candidatos.append(m.group(1))
        for tag in re.findall(r'<meta\b[^>]*>', html_txt, flags=re.IGNORECASE):
            if re.search(r'(?:property|name)\s*=\s*["\'](?:og:image(?::secure_url)?|twitter:image(?::src)?)["\']', tag, flags=re.IGNORECASE):
                m = re.search(r'content\s*=\s*["\']([^"\']+)["\']', tag, flags=re.IGNORECASE)
                if m:
                    candidatos.append(m.group(1))
        base = getattr(r, "url", None) or str(url)
        # Fallbacks especificos: Amazon (hiRes/large/landingImage/data-old-hires) e JSON-LD
        try:
            for pat in (
                r'"hiRes"\s*:\s*"([^"]+)"',
                r'"large"\s*:\s*"([^"]+)"',
                r'data-old-hires\s*=\s*["\']([^"\']+)["\']',
                r'id\s*=\s*["\']landingImage["\'][^>]*\bsrc\s*=\s*["\']([^"\']+)["\']',
                r'<img[^>]*id\s*=\s*["\']landingImage["\'][^>]*\bsrc\s*=\s*["\']([^"\']+)["\']',
                r'"image"\s*:\s*"([^"]+)"',
                r'"image"\s*:\s*\[\s*"([^"]+)"',
                r'itemprop\s*=\s*["\']image["\'][^>]*\bcontent\s*=\s*["\']([^"\']+)["\']',
            ):
                for cand in re.findall(pat, html_txt, flags=re.IGNORECASE):
                    candidatos.append(html.unescape(str(cand or "")).replace("\\/", "/"))
        except Exception:
            pass
        for cand in candidatos:
            img = html.unescape(str(cand or "")).strip().replace("\\/", "/")
            if not img or img.startswith("data:"):
                continue
            img = urljoin(base, img)
            if img.startswith(("http://", "https://")):
                return img
    except Exception as e:
        log.debug("Falha ao extrair og:image de %s: %s", url, e)
    return None


def _extrair_precos_html_ml(html_texto):
    texto = str(html_texto or "")
    if not texto:
        return None, None
    atual = None
    original = None
    try:
        soup = BeautifulSoup(texto, "html.parser")
    except Exception:
        soup = None
    if soup is not None:
        for script in soup.find_all("script", attrs={"type": re.compile(r"ld\+json", re.I)}):
            try:
                dados = json.loads(script.string or script.get_text() or "")
            except Exception:
                continue

            def _visitar(obj):
                nonlocal atual
                if isinstance(obj, dict):
                    for chave in ("price", "lowPrice", "salePrice", "currentPrice"):
                        if chave in obj and atual is None:
                            v = _parse_brl(str(obj.get(chave)).replace("R$", "").strip())
                            if v is not None and v > 0:
                                atual = v
                                break
                    for v in obj.values():
                        _visitar(v)
                elif isinstance(obj, list):
                    for v in obj:
                        _visitar(v)

            _visitar(dados)
        for meta in soup.find_all("meta"):
            chave = (
                str(meta.get("property") or "") + " " +
                str(meta.get("name") or "") + " " +
                str(meta.get("itemprop") or "")
            ).lower()
            if any(x in chave for x in ("product:price:amount", "og:price:amount", "twitter:data1")) or chave.strip() == "price":
                conteudo = str(meta.get("content") or "").strip()
                v = _parse_brl(conteudo.replace("R$", "").strip())
                if v is not None and v > 0 and atual is None:
                    atual = v
        for el in soup.select(".andes-money-amount"):
            classes = " ".join(el.get("class") or []).lower()
            pai = el.find_parent(["s", "del"])
            eh_riscado = ("previous" in classes) or (el.name in ("s", "del")) or (pai is not None)
            frac_el = el.select_one(".andes-money-amount__fraction")
            cents_el = el.select_one(".andes-money-amount__cents")
            if not frac_el:
                continue
            inteiro = re.sub(r"\D", "", frac_el.get_text(" ", strip=True) or "")
            if not inteiro:
                continue
            centavos = re.sub(r"\D", "", (cents_el.get_text(" ", strip=True) if cents_el else "") or "")
            centavos = (centavos + "00")[:2]
            try:
                v = float(f"{inteiro}.{centavos}")
            except Exception:
                continue
            if v <= 0:
                continue
            if eh_riscado:
                if original is None:
                    original = v
            else:
                if atual is None:
                    atual = v
    if atual is None:
        for m in re.finditer(r'andes-money-amount__fraction[^>]*>\s*([0-9.]+)\s*<', texto, re.IGNORECASE):
            inteiro = re.sub(r"\D", "", m.group(1))
            if not inteiro:
                continue
            trecho = texto[m.end():m.end()+400]
            m_c = re.search(r'andes-money-amount__cents[^>]*>\s*([0-9]+)\s*<', trecho, re.IGNORECASE)
            centavos = (m_c.group(1) if m_c else "00")
            centavos = (centavos + "00")[:2]
            try:
                v = float(f"{inteiro}.{centavos}")
            except Exception:
                continue
            if v > 0:
                atual = v
                break
    if atual is None:
        visivel = html.unescape(re.sub(r"<[^>]+>", " ", texto))
        v = extrair_preco(visivel)
        if v is not None and v > 0:
            atual = v
    if original is not None and atual is not None and original <= atual:
        original = None
    return atual, original


def _extrair_preco_pagina(url, timeout=4):
    if not url or not str(url).startswith(("http://", "https://")):
        return None
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
        "Accept": "text/html,application/xhtml+xml,application/json;q=0.9,*/*;q=0.8",
        "Accept-Language": "pt-BR,pt;q=0.9,en;q=0.8",
    }
    def _num(valor):
        if valor is None:
            return None
        if isinstance(valor, (int, float)):
            return float(valor) if float(valor) > 0 else None
        bruto = str(valor).replace("R$", "").strip()
        if not bruto:
            return None
        v = _parse_brl(bruto)
        if v is None or v <= 0:
            return None
        return v

    # v10.6: API direta api.mercadolibre.com removida.

    try:
        r = requests.get(str(url), timeout=timeout, allow_redirects=True, headers=headers)
        if getattr(r, "status_code", 0) != 200:
            return None
        html_txt = str(getattr(r, "text", "") or "")
        _pc_ml, _po_ml = _extrair_precos_html_ml(html_txt)
        if _pc_ml is not None and _pc_ml > 0:
            return round(float(_pc_ml), 2)

        def _tentar_bruto(bruto):
            txt = str(bruto or "").replace("R$", "").strip()
            if not txt:
                return None
            v = _parse_brl(txt)
            if v is None or v <= 0 or v > 1_000_000.0:
                return None
            return v

        for tag in re.findall(r"<meta\b[^>]*>", html_txt, flags=re.IGNORECASE):
            if not re.search(
                r'(?:property|name|itemprop)\s*=\s*["\'](?:product:price:amount|og:price:amount|twitter:data1|price)["\']',
                tag,
                flags=re.IGNORECASE,
            ):
                continue
            m_content = re.search(r'content\s*=\s*["\']([^"\']+)["\']', tag, flags=re.IGNORECASE)
            if m_content:
                val = _tentar_bruto(m_content.group(1))
                if val is not None:
                    return round(val, 2)
        for pat in (
            r'"(?:price|priceAmount|priceToPay|salePrice|currentPrice|lowPrice)"\s*:\s*"([0-9]+(?:[.,][0-9]{1,2})?)"',
            r'"(?:price|priceAmount|priceToPay|salePrice|currentPrice|lowPrice)"\s*:\s*([0-9]+(?:[.,][0-9]{1,2})?)',
            r'"amount"\s*:\s*"([0-9]+(?:[.,][0-9]{1,2})?)"',
            r'data-price\s*=\s*["\']([0-9.,]+)["\']',
            r'class\s*=\s*["\'][^"\']*\ba-offscreen\b[^"\']*["\'][^>]*>\s*(?:R\$\s*)?([0-9.,]+)',
        ):
            for bruto in re.findall(pat, html_txt, flags=re.IGNORECASE):
                val = _tentar_bruto(bruto)
                if val is not None:
                    return round(val, 2)
        m_fracoes = re.findall(
            r'andes-money-amount__fraction[^>]*>\s*([0-9.]+)\s*<',
            html_txt,
            flags=re.IGNORECASE,
        )
        for bruto in m_fracoes:
            val = _tentar_bruto(bruto)
            if val is not None:
                return round(val, 2)
        for bruto in re.findall(r'R\$\s*([\d.]+(?:,\d{1,2})?)', html_txt):
            val = _tentar_bruto(bruto)
            if val is not None:
                return round(val, 2)
    except Exception as e:
        log.debug("Falha ao extrair preco da pagina %s: %s", url, e)
    return None


def _extrair_precos_pagina(url, timeout=4):
    if not url or not str(url).startswith(("http://", "https://")):
        return None, None
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
        "Accept": "text/html,application/xhtml+xml,application/json;q=0.9,*/*;q=0.8",
        "Accept-Language": "pt-BR,pt;q=0.9,en;q=0.8",
    }
    try:
        r = requests.get(str(url), timeout=timeout, allow_redirects=True, headers=headers)
        if getattr(r, "status_code", 0) == 200:
            atual, original = _extrair_precos_html_ml(getattr(r, "text", "") or "")
            if atual is not None and atual > 0:
                return round(float(atual), 2), (round(float(original), 2) if original else None)
    except Exception:
        pass
    return _extrair_preco_pagina(url, timeout=timeout), None


def _enriquecer_oferta_curta(texto="", link="", timeout=None):
    """Enriquecimento curto (3.0-3.5s, Semaphore(4)) para oferta sem preco ou meli.la//sec/."""
    limite = float(timeout if timeout is not None else _ENRIQUECIMENTO_TIMEOUT_SEGUNDOS)
    limite = max(3.0, min(3.5, limite))
    link_entrada = str(link or "").strip()
    link_final = link_entrada
    preco = None
    preco_original = None
    with _ENRIQUECIMENTO_SEMAFORO:
        candidatos = []
        if link_entrada:
            candidatos.append(link_entrada)
        try:
            if link_entrada:
                host = _host_url(link_entrada)
                if host.endswith("meli.la") or _eh_link_social_intermediario(link_entrada):
                    resolvido = _resolver_link_direto_global(link_entrada, timeout=min(3.0, limite))
                    if resolvido:
                        link_final = resolvido
                        if resolvido not in candidatos:
                            candidatos.insert(0, resolvido)
        except Exception:
            pass
        for alvo in candidatos:
            if not alvo:
                continue
            try:
                p, po = _extrair_precos_pagina(alvo, timeout=min(3.5, limite))
            except Exception:
                p, po = None, None
            if p is not None and float(p) > 0:
                preco = float(p)
                preco_original = float(po) if po else None
                break
    return {"preco": preco, "preco_original": preco_original, "link": link_final}


def _baixar_foto_fresca(url_foto, timeout=None, referer=None):
    """Baixa a imagem a cada envio, sem cache de bytes, para o Telegram nao reutilizar midia antiga."""
    u = str(url_foto or "").strip()
    if not u.startswith(("http://", "https://")):
        return None
    agora = time.time()
    with _FOTO_FALHA_CACHE_LOCK:
        ts_falha = _FOTO_FALHA_CACHE.get(u)
    if ts_falha and agora - ts_falha <= _FOTO_FALHA_TTL:
        return None
    dados = _baixar_foto_fresca_impl(u, timeout=timeout, referer=referer)
    if not dados:
        with _FOTO_FALHA_CACHE_LOCK:
            while len(_FOTO_FALHA_CACHE) >= _FOTO_FALHA_MAX:
                mais_antigo = min(_FOTO_FALHA_CACHE, key=lambda x: _FOTO_FALHA_CACHE[x])
                _FOTO_FALHA_CACHE.pop(mais_antigo, None)
            _FOTO_FALHA_CACHE[u] = agora
    return dados


def _baixar_foto_fresca_impl(url_foto, timeout=None, referer=None):
    try:
        u = str(url_foto or "").strip()
        if not u.startswith(("http://", "https://")):
            return None
        try:
            _timeout_req = float(timeout) if timeout is not None else 3.5
        except (TypeError, ValueError):
            _timeout_req = 3.5
        if _timeout_req <= 0:
            _timeout_req = 0.3
        _ref = str(referer or "").strip()
        if not _ref.startswith(("http://", "https://")):
            _p = urlparse(u)
            _ref = f"{_p.scheme}://{_p.netloc}/" if _p.scheme and _p.netloc else ""
        _headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
            "Accept": "image/webp,image/png,image/jpeg,image/*;q=0.8,*/*;q=0.5",
            "Cache-Control": "no-cache, no-store, max-age=0",
            "Pragma": "no-cache",
        }
        if _ref:
            _headers["Referer"] = _ref
        r = requests.get(
            u,
            timeout=min(_timeout_req, 3.5),
            headers=_headers,
        )
        if r.status_code != 200:
            return None
        ct = r.headers.get("Content-Type", "")
        dados = r.content
        if _imagem_bytes_valida(dados, ct):
            return bytes(dados)
        log.debug("Foto ignorada (conteudo invalido): ct=%s len=%s", ct, len(dados or b""))
    except Exception as e:
        log.debug("Falha ao baixar foto fresca %s: %s", url_foto, e)
    return None


def _capturar_foto_externa_com_limite(link, limite=3.5):
    """v9.8: og:image + API + download com limite rigido de 3.5s; sem foto valida a oferta e descartada."""
    if not link or not _eh_link_produto_direto(link):
        return None

    def _trabalho():
        img = None
        try:
            img = _extrair_imagem_og_pagina(link, timeout=limite)
        except Exception as e_og:
            log.debug("Falha og:image (%s): %s", link[:80], e_og)
            img = None
        if not img:
            try:
                img = _extrair_imagem_mercadolivre_api(link, timeout=limite)
            except Exception:
                img = None
        if not img:
            return None
        return _baixar_foto_fresca(img, timeout=limite, referer=link)

    executor = concurrent.futures.ThreadPoolExecutor(max_workers=1, thread_name_prefix="foto-externa")
    futuro = executor.submit(_trabalho)
    try:
        return futuro.result(timeout=limite)
    except concurrent.futures.TimeoutError:
        log.info("Foto externa abortada em %.1fs (%s); oferta descartada.", limite, str(link)[:100])
        return None
    except Exception as e_foto:
        log.debug("Falha na captura de foto externa (%s): %s", str(link)[:80], e_foto)
        return None
    finally:
        executor.shutdown(wait=False, cancel_futures=True)


def _dia_br_de_ts(ts=None):
    try:
        dt = datetime.fromtimestamp(float(ts), tz=timezone.utc) if ts is not None else datetime.now(timezone.utc)
    except Exception:
        dt = datetime.now(timezone.utc)
    return dt.astimezone(_TZ_BR).strftime("%Y-%m-%d")


def _normalizar_timestamp_msg(msg_date):
    if msg_date is None or msg_date == "":
        return None
    if isinstance(msg_date, datetime):
        dt = msg_date if msg_date.tzinfo is not None else msg_date.replace(tzinfo=timezone.utc)
        return float(dt.timestamp())
    if isinstance(msg_date, (int, float)):
        num = float(msg_date)
        return num / 1000.0 if num > 1e12 else num
    try:
        txt = str(msg_date).strip()
        if re.fullmatch(r"\d+(?:\.\d+)?", txt):
            num = float(txt)
            return num / 1000.0 if num > 1e12 else num
        dt = datetime.fromisoformat(txt.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return float(dt.timestamp())
    except Exception:
        return None


def _msg_data_valida_para_envio(msg_date):
    """v11.13: aceita somente ofertas do dia atual em America/Sao_Paulo."""
    ts = _normalizar_timestamp_msg(msg_date)
    if ts is None:
        return True, "sem_data"
    if _dia_br_de_ts(ts) != _hoje_br():
        return False, "oferta_dia_anterior"
    return True, "ok"


def _validar_url_online_disponivel(url, timeout=6.0):
    u = str(url or "").strip()
    if not u.startswith(("http://", "https://")):
        return False, "url_invalida"
    host = (urlparse(u).netloc or "").lower()
    if "t.me" in host or "telegram" in host or "telesco.pe" in host:
        return True, "url_telegram"
    chave = u.lower()
    agora = time.time()
    with _VALIDACAO_ONLINE_CACHE_LOCK:
        item = _VALIDACAO_ONLINE_CACHE.get(chave)
    if item and agora - item[0] <= _VALIDACAO_ONLINE_TTL:
        return item[1]
    resultado = _validar_url_online_disponivel_impl(u, timeout)
    with _VALIDACAO_ONLINE_CACHE_LOCK:
        if len(_VALIDACAO_ONLINE_CACHE) > 1500:
            for k in sorted(_VALIDACAO_ONLINE_CACHE, key=lambda x: _VALIDACAO_ONLINE_CACHE[x][0])[:300]:
                _VALIDACAO_ONLINE_CACHE.pop(k, None)
        _VALIDACAO_ONLINE_CACHE[chave] = (agora, resultado)
    return resultado


def _validar_url_online_disponivel_impl(url, timeout=6.0):
    """GET na URL da loja (follow_redirects=True, timeout=6s).
    Descarta se retornar erro HTTP ou indicar indisponibilidade/esgotamento."""
    u = str(url or "").strip()
    if not u.startswith(("http://", "https://")):
        return False, "url_invalida"
    host = (urlparse(u).netloc or "").lower()
    if "t.me" in host or "telegram" in host or "telesco.pe" in host:
        return True, "url_telegram"
    try:
        r = requests.get(
            u,
            allow_redirects=True,
            timeout=timeout,
            headers={
                "User-Agent": (
                    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                    "AppleWebKit/537.36 (KHTML, like Gecko) "
                    "Chrome/124.0.0.0 Safari/537.36"
                ),
                "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                "Accept-Language": "pt-BR,pt;q=0.9,en-US;q=0.8,en;q=0.7",
            },
        )
    except Exception as e:
        return True, f"anti_bot_ou_timeout:{type(e).__name__}"
    if r.status_code in (404, 410):
        if _eh_url_mercadolivre(u):
            return False, "pagina_indisponivel_404"
        return False, f"http_{r.status_code}"
    if r.status_code in (401, 403, 429, 500, 502, 503, 504):
        # v10.7: 403/500/timeout nao descartam oferta boa do Telegram
        return True, f"http_{r.status_code}_sem_bloqueio"
    corpo = (r.text or "")[:120000].lower()
    if _eh_url_mercadolivre(u):
        corpo_norm = _normalizar_para_termos_so_bug(corpo)
        if (
            "parece que esta pagina nao existe" in corpo_norm
            or "pagina nao existe" in corpo_norm
            or "pagina nao encontrada" in corpo_norm
        ):
            return False, "pagina_indisponivel_404"
    if re.search(r"p[aá]gina\s+n[aã]o\s+existe", corpo):
        return False, "pagina_indisponivel:pagina_nao_existe"
    return True, f"http_{r.status_code}"


def _extrair_titulo_e_preco_de_alerta(texto):
    """Extrai (titulo, preco) de um alerta HTML formatado ou texto bruto."""
    bruto = html.unescape(re.sub(r"<[^>]+>", " ", str(texto or "")))
    linhas = [re.sub(r"\s+", " ", ln).strip() for ln in bruto.splitlines()]
    linhas = [ln for ln in linhas if ln]
    titulo = ""
    for ln in linhas:
        ln = _limpar_titulo_repetido(ln)
        if not ln:
            continue
        low = normalizar(ln)
        if any(p in low for p in ("oferta encontrada", "alerta prioritario", "prioridade maxima")):
            continue
        if ln.startswith(("http://", "https://", "(Canal:", "(Fonte:", "Cupom:")):
            continue
        if re.fullmatch(r"r\$\s*[0-9.,]+(?:\s*\(.*\))?", low):
            continue
        if "de graca" in low:
            continue
        titulo = ln
        break
    preco = None
    if re.search(r"(?i)\bde\s+gra[cç]a\b", bruto):
        preco = 0.0
    else:
        try:
            preco = extrair_preco(bruto)
        except Exception:
            preco = None
    return titulo, preco


def _carregar_sent_catalog_disco():
    hoje = _dia_br_de_ts()
    resultado = {}
    fontes = []
    try:
        if SENT_CATALOG_PATH.exists():
            raw = json.loads(SENT_CATALOG_PATH.read_text(encoding="utf-8") or "{}")
            if isinstance(raw, dict):
                fontes.append(raw)
    except Exception as e:
        log.debug("Falha lendo sent_catalog.json: %s", e)
    try:
        if CONFIG_PATH.exists():
            cfg = json.loads(CONFIG_PATH.read_text(encoding="utf-8") or "{}")
            if isinstance(cfg, dict) and isinstance(cfg.get("sent_today"), dict):
                fontes.append(cfg["sent_today"])
    except Exception:
        pass
    for src in fontes:
        for cid, mapa in src.items():
            if not isinstance(mapa, dict):
                continue
            bucket = resultado.setdefault(str(cid), {})
            for canon, info in mapa.items():
                if not isinstance(info, dict):
                    continue
                if info.get("dia") != hoje:
                    continue
                try:
                    p = float(info.get("preco"))
                    mid = int(info.get("message_id") or 0) or None
                    ts = float(info.get("ts") or 0)
                except Exception:
                    continue
                aliases = [str(a) for a in (info.get("aliases") or []) if str(a).strip()]
                atual = bucket.get(canon)
                if atual is None or p < float(atual["preco"]):
                    bucket[canon] = {
                        "preco": p, "message_id": mid, "dia": hoje, "ts": ts,
                        "aliases": list(dict.fromkeys(aliases)),
                    }
                elif abs(p - float(atual["preco"])) < 0.005:
                    atuais = list(atual.get("aliases") or [])
                    for alias in aliases:
                        if alias not in atuais:
                            atuais.append(alias)
                    atual["aliases"] = atuais
                    if not atual.get("message_id") and mid:
                        atual["message_id"] = mid
    return resultado


def _salvar_sent_catalog_disco_locked():
    hoje = _dia_br_de_ts()
    limpo = {}
    for cid, mapa in _TG_SENT_CATALOG.items():
        if not isinstance(mapa, dict):
            continue
        itens_hoje = {k: v for k, v in mapa.items() if isinstance(v, dict) and v.get("dia") == hoje}
        if itens_hoje:
            limpo[str(cid)] = itens_hoje
        else:
            mapa.clear()
    try:
        SENT_CATALOG_PATH.write_text(json.dumps(limpo, ensure_ascii=False, indent=2), encoding="utf-8")
    except Exception as e:
        log.debug("Falha salvando sent_catalog.json: %s", e)
    try:
        if CONFIG_PATH.exists():
            cfg = json.loads(CONFIG_PATH.read_text(encoding="utf-8") or "{}")
            if isinstance(cfg, dict):
                cfg["sent_today"] = limpo
                CONFIG_PATH.write_text(json.dumps(cfg, ensure_ascii=False, indent=2), encoding="utf-8")
    except Exception as e:
        log.debug("Falha atualizando sent_today em config.json: %s", e)


with _TG_SENT_LOCK:
    _TG_SENT_CATALOG.update(_carregar_sent_catalog_disco())


async def _ler_ultimas_msgs_grupo_telethon(client, chat_id, limite=30):
    """Lê (somente leitura) as últimas 30 mensagens enviadas no grupo de destino."""
    registros = []
    hoje = _dia_br_de_ts()
    try:
        alvo = int(str(chat_id).strip())
    except Exception:
        return registros
    try:
        ent = await client.get_entity(alvo)
    except Exception:
        ent = alvo
    try:
        async for msg in client.iter_messages(ent, limit=limite):
            txt = (getattr(msg, "message", None) or getattr(msg, "raw_text", None) or getattr(msg, "caption", None) or "").strip()
            if not txt:
                continue
            data_msg = getattr(msg, "date", None)
            ts = _normalizar_timestamp_msg(data_msg)
            if ts is None or _dia_br_de_ts(ts) != hoje:
                continue
            titulo, preco = _extrair_titulo_e_preco_de_alerta(txt)
            if not titulo or preco is None:
                continue
            links_msg = _extrair_urls_mensagem_telethon(msg, txt)
            link_msg = next((u for u in links_msg if _eh_link_produto_direto(u)), "")
            if not link_msg:
                link_msg = next((u for u in links_msg if not _eh_url_telegram(u)), "")
            canon = _gerar_canonical_product_id(titulo, link_msg)
            if not canon:
                continue
            aliases = _aliases_canonical_titulo(titulo)
            registros.append({
                "canonical_id": canon,
                "aliases": aliases,
                "preco": float(preco),
                "message_id": int(getattr(msg, "id", 0) or 0) or None,
                "dia": hoje,
                "ts": float(ts),
            })
    except Exception as e:
        log.debug("Falha hidratando historico do grupo %s via Telethon: %s", chat_id, e)
    return registros


def _mesclar_registros_sent_catalog(chat_id, registros):
    cid = str(chat_id).strip()
    hoje = _dia_br_de_ts()
    with _TG_SENT_LOCK:
        bucket = _TG_SENT_CATALOG.setdefault(cid, {})
        # limpa dias anteriores
        for k in list(bucket.keys()):
            if bucket[k].get("dia") != hoje:
                bucket.pop(k, None)
        for reg in registros or []:
            canon = reg.get("canonical_id")
            if not canon:
                continue
            preco = float(reg["preco"])
            mid = reg.get("message_id")
            aliases = [str(a) for a in (reg.get("aliases") or []) if str(a).strip()]
            atual = bucket.get(canon)
            if atual is None or preco < float(atual["preco"]):
                bucket[canon] = {
                    "preco": preco,
                    "message_id": mid,
                    "dia": hoje,
                    "ts": float(reg.get("ts") or time.time()),
                    "aliases": list(dict.fromkeys(aliases)),
                }
            else:
                atuais = list(atual.get("aliases") or [])
                for alias in aliases:
                    if alias not in atuais:
                        atuais.append(alias)
                atual["aliases"] = atuais
                if abs(preco - float(atual["preco"])) < 0.005 and not atual.get("message_id") and mid:
                    atual["message_id"] = mid
        _TG_HYDRATED_AT[cid] = time.time()
        _salvar_sent_catalog_disco_locked()


def _hidratar_sent_catalog_do_telegram(chat_id, limite=30, forcar=False):
    cid = str(chat_id or "").strip()
    if not cid:
        return
    agora = time.time()
    with _TG_SENT_LOCK:
        ultimo = float(_TG_HYDRATED_AT.get(cid) or 0)
    if not forcar and ultimo and (agora - ultimo) < _TG_HYDRATE_TTL:
        return
    with _TELETHON_RUNTIME_LOCK:
        loop = _TELETHON_RUNTIME.get("loop")
        client = _TELETHON_RUNTIME.get("client")
    if loop is None or client is None or loop.is_closed():
        return
    try:
        # Evita deadlock caso ja estejamos dentro do proprio loop do Telethon
        try:
            running = asyncio.get_running_loop()
            if running is loop:
                return
        except RuntimeError:
            pass
        fut = asyncio.run_coroutine_threadsafe(
            _ler_ultimas_msgs_grupo_telethon(client, cid, limite=limite),
            loop,
        )
        registros = fut.result(timeout=6)
        _mesclar_registros_sent_catalog(cid, registros)
    except Exception as e:
        log.debug("Hidratacao Telegram dedup ignorada para %s: %s", cid, e)


def _apagar_mensagem_telegram(chat_id, message_id):
    if not chat_id or not message_id:
        return False
    cid = str(chat_id).strip()
    mid = int(message_id)
    token = os.getenv("TELEGRAM_TOKEN", "").strip()
    if token:
        try:
            r = requests.post(
                f"https://api.telegram.org/bot{token}/deleteMessage",
                json={"chat_id": cid, "message_id": mid},
                timeout=10,
            )
            if r.status_code == 200 and r.json().get("ok"):
                log.info("Mensagem anterior mais cara apagada (chat=%s msg_id=%s)", cid, mid)
                return True
        except Exception as e:
            log.debug("Falha deleteMessage Bot API (%s/%s): %s", cid, mid, e)
    with _TELETHON_RUNTIME_LOCK:
        loop = _TELETHON_RUNTIME.get("loop")
        client = _TELETHON_RUNTIME.get("client")
    if loop is not None and client is not None and not loop.is_closed():
        try:
            try:
                running = asyncio.get_running_loop()
                if running is loop:
                    asyncio.create_task(client.delete_messages(int(cid), [mid]))
                    return True
            except RuntimeError:
                pass
            fut = asyncio.run_coroutine_threadsafe(client.delete_messages(int(cid), [mid]), loop)
            fut.result(timeout=6)
            log.info("Mensagem anterior mais cara apagada via Telethon (chat=%s msg_id=%s)", cid, mid)
            return True
        except Exception as e:
            log.debug("Falha delete_messages Telethon (%s/%s): %s", cid, mid, e)
    return False


def _aliases_dedup_para_titulos(*titulos):
    saida = []
    for titulo in titulos:
        if not titulo:
            continue
        for alias in _aliases_canonical_titulo(titulo):
            if alias and alias not in saida:
                saida.append(alias)
        assinatura_modelo = _assinatura_modelo_dedup(titulo)
        if assinatura_modelo and assinatura_modelo not in saida:
            saida.append(assinatura_modelo)
        assinatura_titulo = _assinatura_titulo_dedup(titulo)
        if assinatura_titulo and assinatura_titulo not in saida:
            saida.append(assinatura_titulo)
    return saida


def _consultar_dedup_persistente_tg(chat_id, canonical_id, preco_num, aliases=None):
    """Retorna (permitido, old_msg_ids, chaves_anteriores).

    Considera o ID canonico principal e aliases (formato legado por titulo).
    """
    if not canonical_id:
        return True, [], []
    preco_atual = float(preco_num) if preco_num is not None else 0.0
    cid = str(chat_id).strip()
    _hidratar_sent_catalog_do_telegram(cid, limite=30)
    hoje = _dia_br_de_ts()
    chaves_busca = {str(canonical_id)}
    for alias in aliases or []:
        alias = str(alias or "").strip()
        if alias:
            chaves_busca.add(alias)
    with _TG_SENT_LOCK:
        bucket = _TG_SENT_CATALOG.setdefault(cid, {})
        for k in list(bucket.keys()):
            info = bucket.get(k)
            if not isinstance(info, dict) or info.get("dia") != hoje:
                bucket.pop(k, None)
        encontrados = []
        for k, info in bucket.items():
            if not isinstance(info, dict):
                continue
            aliases_info = {str(a) for a in (info.get("aliases") or []) if a}
            if str(k) in chaves_busca or aliases_info.intersection(chaves_busca):
                encontrados.append((str(k), info))
        if not encontrados:
            return True, [], []
        precos = []
        for _, info in encontrados:
            try:
                precos.append(float(info.get("preco")))
            except (TypeError, ValueError):
                continue
        if not precos:
            return True, [], []
        preco_anterior = min(precos)
        if preco_anterior > 0:
            queda_pct = (preco_anterior - preco_atual) / preco_anterior * 100.0
        else:
            queda_pct = 0.0
        queda_real = (
            preco_atual > 0
            and preco_anterior > 0
            and preco_atual <= preco_anterior * (1.0 - QUEDA_MINIMA_PRODUTO / 100.0) + 1e-9
        )
        if not queda_real or queda_pct + 1e-9 < QUEDA_MINIMA_PRODUTO:
            log.info(
                "TRAVA DEDUP TG: bloqueado_repetido_hoje '%s' ja enviado hoje por R$ %.2f (atual R$ %.2f, queda %.2f%%) -> bloqueado",
                canonical_id, preco_anterior, preco_atual, queda_pct,
            )
            return False, [], [k for k, _ in encontrados]
        ids_antigos = []
        for _, info in encontrados:
            try:
                mid = int(info.get("message_id") or 0)
            except (TypeError, ValueError):
                mid = 0
            if mid and mid not in ids_antigos:
                ids_antigos.append(mid)
        chaves_antigas = [k for k, _ in encontrados]
        log.info(
            "TRAVA DEDUP TG: '%s' caiu de R$ %.2f para R$ %.2f -> substituindo msgs=%s",
            canonical_id, preco_anterior, preco_num, ids_antigos,
        )
        return True, ids_antigos, chaves_antigas


def _reservar_envio_persistente_tg(chat_id, canonical_id, preco_num, aliases=None):
    if not canonical_id:
        return None
    preco_ref = float(preco_num) if preco_num is not None and float(preco_num) > 0 else 0.0
    cid = str(chat_id).strip()
    hoje = _dia_br_de_ts()
    aliases_limpos = []
    for alias in aliases or []:
        alias = str(alias or "").strip()
        if alias and alias != canonical_id and alias not in aliases_limpos:
            aliases_limpos.append(alias)
    reserva = {
        "chat_id": cid,
        "canonical_id": canonical_id,
        "ts": time.time(),
        "anterior": None,
    }
    with _TG_SENT_LOCK:
        bucket = _TG_SENT_CATALOG.setdefault(cid, {})
        anterior = bucket.get(canonical_id)
        reserva["anterior"] = dict(anterior) if isinstance(anterior, dict) else None
        bucket[canonical_id] = {
            "preco": preco_ref,
            "message_id": None,
            "dia": hoje,
            "ts": reserva["ts"],
            "aliases": aliases_limpos,
            "status": "em_envio",
        }
        _salvar_sent_catalog_disco_locked()
    return reserva


def _cancelar_reserva_envio_persistente_tg(reserva):
    if not reserva:
        return
    cid = str(reserva.get("chat_id") or "").strip()
    canonical_id = str(reserva.get("canonical_id") or "").strip()
    if not cid or not canonical_id:
        return
    with _TG_SENT_LOCK:
        bucket = _TG_SENT_CATALOG.setdefault(cid, {})
        atual = bucket.get(canonical_id)
        if not isinstance(atual, dict):
            return
        try:
            mesmo_ts = abs(float(atual.get("ts") or 0) - float(reserva.get("ts") or 0)) <= 0.001
        except (TypeError, ValueError):
            mesmo_ts = False
        if not mesmo_ts or atual.get("status") != "em_envio":
            return
        anterior = reserva.get("anterior")
        if isinstance(anterior, dict):
            bucket[canonical_id] = anterior
        else:
            bucket.pop(canonical_id, None)
        _salvar_sent_catalog_disco_locked()


def _verificar_dedup_persistente_tg(chat_id, canonical_id, preco_num, aliases=None):
    """Retorna (permitido, old_msg_id(s)_para_apagar)."""
    permitido, ids_antigos, _ = _consultar_dedup_persistente_tg(
        chat_id, canonical_id, preco_num, aliases=aliases
    )
    if not permitido:
        return False, None
    if not ids_antigos:
        return True, None
    if len(ids_antigos) == 1:
        return True, ids_antigos[0]
    return True, list(ids_antigos)


def _registrar_envio_persistente_tg(
    chat_id, canonical_id, preco_num, message_id, aliases=None, remover_chaves=None
):
    if not canonical_id:
        return
    preco_ref = float(preco_num) if preco_num is not None and float(preco_num) > 0 else 0.0
    cid = str(chat_id).strip()
    hoje = _dia_br_de_ts()
    aliases_limpos = []
    for alias in aliases or []:
        alias = str(alias or "").strip()
        if alias and alias != canonical_id and alias not in aliases_limpos:
            aliases_limpos.append(alias)
    universo = {str(canonical_id), *aliases_limpos}
    alvos = {str(k) for k in (remover_chaves or []) if k}
    with _TG_SENT_LOCK:
        bucket = _TG_SENT_CATALOG.setdefault(cid, {})
        for k in list(bucket.keys()):
            info = bucket.get(k)
            aliases_info = {str(a) for a in ((info or {}).get("aliases") or []) if a} if isinstance(info, dict) else set()
            if str(k) in universo or str(k) in alvos or aliases_info.intersection(universo):
                bucket.pop(k, None)
        bucket[canonical_id] = {
            "preco": preco_ref,
            "message_id": int(message_id) if message_id else None,
            "dia": hoje,
            "ts": time.time(),
            "aliases": aliases_limpos,
            "status": "enviado",
        }
        _salvar_sent_catalog_disco_locked()


# --------------------- v9.4: DICIONARIO DIARIO GLOBAL DE ENVIADOS ---------------------
def _chaves_dedup_hoje(titulo, link="", canonical_id=""):
    """Lei 2: exatamente 3 chaves de deduplicacao diaria (ID/URL/titulo)."""
    chaves = []
    candidatos = [
        str(canonical_id or "").strip(),
        ("url:" + url_limpa_dedup(link)) if link else "",
        _assinatura_titulo_dedup(titulo),
        _gerar_canonical_titulo(titulo, legado=False),
    ]
    for c in candidatos:
        c = str(c or "").strip()
        if c and c not in chaves:
            chaves.append(c)
        if len(chaves) >= 3:
            break
    return chaves


def _normalizar_palavras_chave(texto):
    """Normaliza titulo para comparacao de palavras-chave da Regra C.
    Remove acentos, pontuacao, emojis, percentuais, letras soltas (o, c) e stopwords/chamadas.
    Mantem tokens >= 2 chars ou numeros (16, 453g, 12v, 1tb).
    """
    if not texto:
        return set()
    t = str(texto).lower()
    # remove acentos
    rep = str.maketrans("áàâãéêíóôõúüç", "aaaaeeiooouuc")
    t = t.translate(rep)
    t = "".join(c for c in __import__('unicodedata').normalize("NFKD", t) if not __import__('unicodedata').combining(c))
    # remove emojis (mantem apenas ASCII alfanumerico e espacos)
    t = re.sub(r"[^\x20-\x7E]", " ", t)
    # remove percentuais (-24%, 20% etc)
    t = re.sub(r"\d+%", " ", t)
    # remove letras soltas isoladas (o, c) - apenas se isoladas, nao parte de palavras >= 2 chars
    t = re.sub(r"\b(o|c)\b", " ", t)
    # remove pontuacao
    t = re.sub(r"[^\w\s]", " ", t)
    # remove stopwords/chamadas e frases de dedup
    stop = {
        "de", "da", "do", "para", "com", "ou", "agr", "devolve", "potes", "que",
        "tu", "pegou", "sua", "pele", "seca", "linho", "confortavel", "cabelo",
        "liso", "wap", "tem", "qualidade", "corre", "imperdivel",
    }
    tokens = []
    for tok in t.split():
        # remove tokens que sao apenas a palavra stop
        if tok in stop:
            continue
        # mantem tokens >= 2 chars ou numeros puros
        if len(tok) >= 2 or tok.isdigit():
            tokens.append(tok)
    return set(tokens)


def _regras_dedup(titulo_novo, link_novo, preco_novo, canonical_id_novo,
                  titulo_antigo, link_antigo, preco_antigo, canonical_id_antigo):
    """Verifica Regras A, B, C para dedup_persistente_hoje.
    Retorna True se alguma regra bater (deve bloquear).
    """
    import re as _re

    # Regra A: mesmo ID canônico ou URL limpa
    if canonical_id_novo and canonical_id_novo == (canonical_id_antigo or ""):
        return True
    url_nova_limpa = url_limpa_dedup(link_novo) if link_novo else ""
    url_antiga_limpa = url_limpa_dedup(link_antigo) if link_antigo else ""
    if url_nova_limpa and url_nova_limpa == url_antiga_limpa:
        return True

    # Sub-regra A2: mesmo ASIN da Amazon (diferentes URLs, mesmo produto)
    def _extrair_asin(link):
        try:
            if "amazon." in link.lower():
                m = _re.search(r"/(?:dp|gp/product|gp/aw/d)/([A-Za-z0-9]{10})", link)
                if m:
                    return m.group(1).upper()
        except Exception:
            pass
        return ""

    asin_novo = _extrair_asin(link_novo)
    asin_antigo = _extrair_asin(link_antigo)
    if asin_novo and asin_antigo and asin_novo == asin_antigo:
        return True

    # Regra B: mesmo preço (tolerância R$ 0,05) + mesma foto (hash MD5)
    if preco_antigo is not None and preco_novo is not None:
        if abs(float(preco_novo) - float(preco_antigo)) <= 0.05:
            # Verificar mesma foto - para links amazon/meli/amzlink
            link_n = str(link_novo or "")
            link_a = str(link_antigo or "")
            has_foto_n = ("amazon." in link_n.lower() or "meli.la" in link_n.lower() or "amzlink" in link_n.lower())
            has_foto_a = ("amazon." in link_a.lower() or "meli.la" in link_a.lower() or "amzlink" in link_a.lower())
            if has_foto_n and has_foto_a:
                try:
                    import hashlib, requests as _r
                    resp_n = _r.get(link_n, timeout=3)
                    resp_a = _r.get(link_a, timeout=3)
                    if resp_n.status_code == 200 and resp_a.status_code == 200:
                        hash_n = hashlib.md5(resp_n.content[:32]).hexdigest()[:16]
                        hash_a = hashlib.md5(resp_a.content[:32]).hexdigest()[:16]
                        if hash_n == hash_a:
                            return True
                except Exception:
                    pass

    # Regra C: interseccao de palavras-chave (inddependente da ordem e foto)
    # So barra se preco for igual (tolerancia R$ 0,05)
    if preco_antigo is not None and preco_novo is not None:
        if abs(float(preco_novo) - float(preco_antigo)) <= 0.05:
            kw_n = _normalizar_palavras_chave(titulo_novo)
            kw_a = _normalizar_palavras_chave(titulo_antigo)
            comum = kw_n.intersection(kw_a)
            if len(comum) >= 4:
                return True
            # ou >= 65% das palavras do titulo menor presente no maior
            if len(kw_n) > 0 and len(kw_a) > 0:
                menor = kw_n if len(kw_n) <= len(kw_a) else kw_a
                maior = kw_a if len(kw_n) <= len(kw_a) else kw_n
                perc = len([t for t in menor if t in maior]) / len(menor) if len(menor) > 0 else 0
                if perc >= 0.65:
                    return True

    return False


def validar_dedup_diaria_3_chaves(titulo, link="", preco=None, canonical_id=""):
    t0 = time.perf_counter()
    chaves = _chaves_dedup_hoje(titulo, link, canonical_id)
    resultado = consultar_dedup_unico(titulo, link=link, preco=preco, canonical_id=canonical_id)
    permitido = bool(resultado.get("permitido"))
    msgs_antigas = list(resultado.get("msg_antigas") or [])
    chaves_antigas = list(resultado.get("chaves_antigas") or [])
    ms = (time.perf_counter() - t0) * 1000.0
    if ms > 1.0:
        log.warning("DEDUP DIARIA lenta: %.2fms chaves=%s", ms, chaves[:3])
    return permitido, msgs_antigas, chaves_antigas, chaves, ms


def _salvar_enviados_hoje_snapshot():
    _agendar_persistencia("dedup")


def _carregar_enviados_hoje():
    return _dedup_carregar_hoje()


def _enviados_hoje_consultar(chaves, preco_num):
    busca = {str(c) for c in (chaves or []) if str(c or "").strip()}
    if not busca:
        return True, [], []
    preco_atual = float(preco_num) if preco_num is not None else 0.0
    hoje = _hoje_br()
    chaves_antigas = []
    msgs = []
    _log_bloqueio = None
    with LOCK_ENVIO_GLOBAL:
        _dedup_limpar_dia_locked()
        encontrados = [
            (str(k), info)
            for k, info in _dedup_idx_candidatos_aliases_locked(ENVIADOS_HOJE_UNICO, busca)
            if isinstance(info, dict)
        ]
        if not encontrados:
            return True, [], []
        preco_anterior, p_novo, queda_real, msgs_achados = _dedup_analisar_matches(
            encontrados, preco_atual
        )
        chaves_antigas = [k for k, _ in encontrados]
        if not queda_real:
            _log_bloqueio = (chaves_antigas[0], preco_anterior, p_novo)
            _resultado = (False, [], chaves_antigas)
        else:
            msgs.extend(msgs_achados)
            _resultado = (True, msgs, chaves_antigas)
    if _log_bloqueio is not None:
        log.info(
            "TRAVA DEDUP UNICO: bloqueado dedup_persistente_hoje %s (anterior R$ %.2f, atual R$ %.2f)",
            _log_bloqueio[0], _log_bloqueio[1], _log_bloqueio[2],
        )
    return _resultado


def _enviados_hoje_reservar(chaves, preco_num, chat_id):
    """Reserva atomica: recusa duplicata diaria sem queda real >= 5% sob o lock."""
    if not chaves:
        return True, None
    principal = str(chaves[0])
    aliases = [str(c) for c in chaves[1:] if c and str(c) != principal]
    preco_ref = float(preco_num) if preco_num is not None and float(preco_num) > 0 else 0.0
    busca = {str(c) for c in chaves if str(c or "").strip()}
    hoje = _dia_br_de_ts()
    reserva = {"chave": principal, "ts": time.time(), "anterior": None}
    _recusa_log = None
    with LOCK_ENVIO_GLOBAL:
        encontrados = [
            info
            for _k, info in _dedup_idx_candidatos_aliases_locked(_ENVIADOS_HOJE, busca)
            if isinstance(info, dict)
        ]
        if encontrados:
            agora_ts = time.time()
            ha_pouco = False
            precos = []
            for info in encontrados:
                try:
                    precos.append(float(info.get("preco")))
                except (TypeError, ValueError):
                    continue
                try:
                    ts_info = float(info.get("ts") or 0)
                except (TypeError, ValueError):
                    ts_info = 0.0
                if ts_info > 0 and (agora_ts - ts_info) <= 60.0:
                    ha_pouco = True
            preco_anterior = min(precos) if precos else 0.0
            queda_real = (
                preco_ref > 0
                and preco_anterior > 0
                and preco_ref <= preco_anterior * 0.95
            )
            if not queda_real:
                _recusa_log = (principal, preco_anterior, preco_ref, ha_pouco)
        if _recusa_log is None:
            # Limpeza de entradas antigas fora do lock (nao critico para atomicidade)
            for k in list(_ENVIADOS_HOJE.keys()):
                info = _ENVIADOS_HOJE.get(k)
                if not isinstance(info, dict) or info.get("dia") != hoje:
                    _ENVIADOS_HOJE.pop(k, None)
            anterior = _ENVIADOS_HOJE.get(principal)
            reserva["anterior"] = dict(anterior) if isinstance(anterior, dict) else None
            _ENVIADOS_HOJE[principal] = {
                "preco": preco_ref,
                "message_id": None,
                "chat_id": str(chat_id or "").strip(),
                "dia": hoje,
                "ts": reserva["ts"],
                "aliases": aliases,
                "status": "em_envio",
            }
    if _recusa_log is not None:
        log.info(
            "TRAVA DEDUP HOJE: reserva recusada %s (anterior R$ %.2f, atual R$ %.2f, mesmo_minuto=%s)",
            _recusa_log[0], _recusa_log[1], _recusa_log[2], _recusa_log[3],
        )
        return False, None
    _salvar_enviados_hoje_snapshot()
    return True, reserva


def _enviados_hoje_cancelar(reserva):
    if not reserva:
        return
    chave = str(reserva.get("chave") or "")
    if not chave:
        return
    alterou = False
    with LOCK_ENVIO_GLOBAL:
        atual = _ENVIADOS_HOJE.get(chave)
        if not isinstance(atual, dict) or atual.get("status") != "em_envio":
            return
        try:
            if abs(float(atual.get("ts") or 0) - float(reserva.get("ts") or 0)) > 0.001:
                return
        except (TypeError, ValueError):
            return
        anterior = reserva.get("anterior")
        if isinstance(anterior, dict):
            _ENVIADOS_HOJE[chave] = anterior
        else:
            _ENVIADOS_HOJE.pop(chave, None)
        alterou = True
    if alterou:
        _salvar_enviados_hoje_snapshot()


def _titulo_normalizado_cola_segura(titulo):
    try:
        t = _normalizar_para_termos_so_bug(titulo)
    except Exception:
        t = re.sub(r"[^a-z0-9]+", " ", str(titulo or "").lower()).strip()
    return str(t or "")[:160]


def _consultar_cola_segura_ram(titulo, preco):
    chave = _titulo_normalizado_cola_segura(titulo)
    if not chave:
        return True, None
    try:
        p_atual = float(preco) if preco is not None else 0.0
    except (TypeError, ValueError):
        p_atual = 0.0
    with LOCK_ENVIO_GLOBAL:
        # enforce FIFO max 300 items
        if len(_COLA_SEGURA_RAM) >= _COLA_SEGURA_RAM_MAX:
            keys_to_remove = list(_COLA_SEGURA_RAM.keys())[:-_COLA_SEGURA_RAM_MAX//2]
            for k in keys_to_remove:
                _COLA_SEGURA_RAM.pop(k, None)
        reg = _COLA_SEGURA_RAM.get(chave)
        if not isinstance(reg, dict):
            return True, None
        try:
            p_ant = float(reg.get("preco") or 0.0)
        except (TypeError, ValueError):
            p_ant = 0.0
        # verificar TTL
        reg_ts = reg.get("ts")
        if reg_ts and time.time() - float(reg_ts) > _COLA_SEGURA_RAM_TTL:
            _COLA_SEGURA_RAM.pop(chave, None)
            return True, None
        queda = (
            p_atual > 0
            and p_ant > 0
            and p_atual <= p_ant * (1.0 - QUEDA_MINIMA_PRODUTO / 100.0) + 1e-9
        )
        if not queda:
            return False, dict(reg)
        return True, dict(reg)


def _reservar_cola_segura_ram(titulo, preco):
    chave = _titulo_normalizado_cola_segura(titulo)
    if not chave:
        return True, None
    try:
        p_atual = float(preco) if preco is not None else 0.0
    except (TypeError, ValueError):
        p_atual = 0.0
    with LOCK_ENVIO_GLOBAL:
        # enforce FIFO max 300 items
        if len(_COLA_SEGURA_RAM) >= _COLA_SEGURA_RAM_MAX:
            keys_to_remove = list(_COLA_SEGURA_RAM.keys())[:_COLA_SEGURA_RAM_MAX//10]
            for k in keys_to_remove:
                _COLA_SEGURA_RAM.pop(k, None)
        # verificar TTL
        reg_ts = _COLA_SEGURA_RAM.get(chave, {}).get("ts")
        if reg_ts and time.time() - float(reg_ts) > _COLA_SEGURA_RAM_TTL:
            _COLA_SEGURA_RAM.pop(chave, None)
        reg = _COLA_SEGURA_RAM.get(chave)
        if isinstance(reg, dict):
            try:
                p_ant = float(reg.get("preco") or 0.0)
            except (TypeError, ValueError):
                p_ant = 0.0
            queda = (
                p_atual > 0
                and p_ant > 0
                and p_atual <= p_ant * (1.0 - QUEDA_MINIMA_PRODUTO / 100.0) + 1e-9
            )
            if not queda:
                return False, None
        reserva = {
            "chave": chave,
            "preco": p_atual,
            "ts": time.time(),
            "status": "em_envio",
        }
        # manter maximo 300 itens - remove mais antigo se necessario
        if len(_COLA_SEGURA_RAM) >= _COLA_SEGURA_RAM_MAX:
            keys_to_remove = list(_COLA_SEGURA_RAM.keys())[:_COLA_SEGURA_RAM_MAX//10]
            for k in keys_to_remove:
                _COLA_SEGURA_RAM.pop(k, None)
        _COLA_SEGURA_RAM[chave] = reserva
    return True, reserva


def _confirmar_cola_segura_ram(reserva, message_id=None):
    if not isinstance(reserva, dict):
        return
    chave = str(reserva.get("chave") or "")
    if not chave:
        return
    with LOCK_ENVIO_GLOBAL:
        atual = _COLA_SEGURA_RAM.get(chave)
        if not isinstance(atual, dict) or atual.get("status") != "em_envio":
            return
        try:
            if abs(float(atual.get("ts") or 0) - float(reserva.get("ts") or 0)) > 0.001:
                return
        except (TypeError, ValueError):
            return
        _COLA_SEGURA_RAM[chave] = {
            "preco": float(reserva.get("preco") or 0.0),
            "ts": time.time(),
            "message_id": int(message_id) if message_id else None,
            "status": "enviado",
        }


def _cancelar_cola_segura_ram(reserva):
    if not isinstance(reserva, dict):
        return
    chave = str(reserva.get("chave") or "")
    if not chave:
        return
    with LOCK_ENVIO_GLOBAL:
        atual = _COLA_SEGURA_RAM.get(chave)
        if not isinstance(atual, dict) or atual.get("status") != "em_envio":
            return
        try:
            if abs(float(atual.get("ts") or 0) - float(reserva.get("ts") or 0)) > 0.001:
                return
        except (TypeError, ValueError):
            return
        anterior = reserva.get("anterior")
        if isinstance(anterior, dict):
            _COLA_SEGURA_RAM[chave] = anterior
        else:
            _COLA_SEGURA_RAM.pop(chave, None)


def _enviados_hoje_confirmar(chaves, preco_num, message_id, chat_id, remover_chaves=None):
    if not chaves:
        return
    principal = str(chaves[0])
    aliases = [str(c) for c in chaves[1:] if c and str(c) != principal]
    preco_ref = float(preco_num) if preco_num is not None and float(preco_num) > 0 else 0.0
    universo = {principal, *aliases}
    alvos = {str(k) for k in (remover_chaves or []) if k}
    with LOCK_ENVIO_GLOBAL:
        _ENVIADOS_HOJE[principal] = {
            "preco": preco_ref,
            "message_id": int(message_id) if message_id else None,
            "chat_id": str(chat_id or "").strip(),
            "dia": _dia_br_de_ts(),
            "ts": time.time(),
            "aliases": aliases,
            "status": "enviado",
        }
        remover_idx = {k for k, _ in _dedup_idx_candidatos_aliases_locked(_ENVIADOS_HOJE, universo)}
        remover_idx.update(universo)
        remover_idx.update(alvos)
        for k in list(remover_idx):
            _ENVIADOS_HOJE.pop(k, None)
    _salvar_enviados_hoje_snapshot()


def _registrar_retry_after_telegram(dados=None):
    espera = 0.0
    if isinstance(dados, dict):
        params = dados.get("parameters") if isinstance(dados.get("parameters"), dict) else {}
        try:
            espera = float(params.get("retry_after") or 0.0)
        except (TypeError, ValueError):
            espera = 0.0
        if dados.get("error_code") == 429 and espera <= 0:
            espera = 1.0
        if espera > 0:
            _RETRY_AFTER_ATE[0] = max(_RETRY_AFTER_ATE[0], time.time() + espera + 0.5)
            _RETRY_AFTER_ATE[0] = min(_RETRY_AFTER_ATE[0], time.time() + 30.0)
            try:
                _metricas_runtime_inc("retry_after")
            except Exception:
                pass
    return espera


def _post_send_photo_com_retry_leve(url, data, files, origem=""):
    """Retry leve de sendPhoto; roda em thread do worker, nunca no event loop."""
    timeout_tentativas = 0
    retry_after_tentativas = 0
    while True:
        try:
            r = requests.post(
                url,
                data=data,
                files=files,
                timeout=_RETRY_LEVE_TIMEOUT_SEGUNDOS,
            )
        except requests.exceptions.Timeout:
            timeout_tentativas += 1
            if timeout_tentativas >= 2:
                raise
            log.warning(
                "Timeout sendPhoto (%s); retry leve 2/2 em %.1fs",
                origem, _RETRY_LEVE_PAUSA_SEGUNDOS,
            )
            time.sleep(_RETRY_LEVE_PAUSA_SEGUNDOS)
            continue
        if r.status_code == 429:
            try:
                dados = r.json()
            except Exception:
                dados = {}
            espera = _registrar_retry_after_telegram(dados if isinstance(dados, dict) else {})
            espera = max(0.0, float(espera or 0.0))
            retry_after_tentativas += 1
            if retry_after_tentativas >= 3:
                log.warning(
                    "RetryAfter sendPhoto persistente (%s); ultima espera=%.1fs",
                    origem, espera,
                )
                return r
            pausa = espera + 0.5
            log.warning(
                "RetryAfter sendPhoto (%s); aguardando %.1fs antes do retry %d/2",
                origem, pausa, retry_after_tentativas,
            )
            time.sleep(pausa)
            continue
        return r


def _espera_rate_limit_envio_global():
    """Calcula espera em RAM (<1ms), sem sleep e sem rede/disco."""
    with _ENVIO_RATE_LOCK:
        espera_retry = max(0.0, _RETRY_AFTER_ATE[0] - time.time())
        espera_intervalo = 0.0
        mono = time.monotonic()
        if _ULTIMO_ENVIO_TG_TS[0] > 0:
            desde = mono - _ULTIMO_ENVIO_TG_TS[0]
            if desde < _ENVIO_INTERVALO_MINIMO_SEGUNDOS:
                espera_intervalo = _ENVIO_INTERVALO_MINIMO_SEGUNDOS - desde
        return max(espera_retry, espera_intervalo)


def _aplicar_rate_limit_envio_global():
    """Marca horario do envio em RAM (<1ms); espera fica no worker async."""
    with _ENVIO_RATE_LOCK:
        _ULTIMO_ENVIO_TG_TS[0] = time.monotonic()


async def worker_fila_envio(intervalo=1.2):
    """Worker unico da fila de envio: prioridade (bug=0) + 1.2s + RetryAfter."""
    _FILA_ENVIO_WORKER_LOOP[0] = asyncio.get_running_loop()
    _WORKER_FILA_ENVIO_ATIVO[0] = True

    def _resolver_futuro(fut, valor):
        try:
            if fut is not None and not fut.done():
                fut.get_loop().call_soon_threadsafe(fut.set_result, valor)
        except Exception:
            pass

    try:
        while True:
            _prioridade, _seq, job = await FILA_ENVIO.get()
            fut = job.get("future") if isinstance(job, dict) else None
            try:
                espera_rate = _espera_rate_limit_envio_global()
                if espera_rate > 0:
                    await asyncio.sleep(min(espera_rate, 30.0))
            except Exception:
                pass
            try:
                fn = job.get("fn") if isinstance(job, dict) else None
                resultado = False
                if callable(fn):
                    resultado = await asyncio.to_thread(
                        fn, *job.get("args", ()), **job.get("kwargs", {})
                    )
                _resolver_futuro(fut, resultado)
            except asyncio.CancelledError:
                _resolver_futuro(fut, False)
                raise
            except Exception as e:
                log.error("worker_fila_envio erro: %s", e)
                _resolver_futuro(fut, False)
            finally:
                try:
                    FILA_ENVIO.task_done()
                except Exception:
                    pass
            await asyncio.sleep(max(0.0, float(intervalo)))
    finally:
        _WORKER_FILA_ENVIO_ATIVO[0] = False


def motor_worker_fila_envio():
    try:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        loop.run_until_complete(worker_fila_envio(1.2))
    except Exception as e:
        _WORKER_FILA_ENVIO_ATIVO[0] = False
        log.error("Thread worker-fila-envio morreu: %s", e)


async def _enviar_pela_fila(prioridade=5, fn=None, *args, **kwargs):
    loop_atual = asyncio.get_running_loop()
    alvo = fn or enviar_oferta_blindada
    loop_worker = _FILA_ENVIO_WORKER_LOOP[0]
    if loop_worker is None or loop_worker.is_closed() or not _WORKER_FILA_ENVIO_ATIVO[0]:
        return await asyncio.to_thread(alvo, *args, **kwargs)
    fut = loop_atual.create_future()
    _FILA_ENVIO_SEQ[0] += 1
    job = {"fn": alvo, "args": args, "kwargs": kwargs, "future": fut}
    try:
        loop_worker.call_soon_threadsafe(
            FILA_ENVIO.put_nowait,
            (int(prioridade), _FILA_ENVIO_SEQ[0], job),
        )
    except Exception:
        return await asyncio.to_thread(alvo, *args, **kwargs)
    try:
        return await asyncio.wait_for(fut, timeout=60)
    except Exception:
        return False


_ENVIADOS_HOJE.update(_carregar_enviados_hoje())


def _obter_tg_send_async_lock():
    global _TG_SEND_ASYNC_LOCK
    if _TG_SEND_ASYNC_LOCK is None:
        with _TG_SEND_ASYNC_LOCK_CRIACAO:
            if _TG_SEND_ASYNC_LOCK is None:
                _TG_SEND_ASYNC_LOCK = asyncio.Lock()
    return _TG_SEND_ASYNC_LOCK


def _obter_tg_dedup_async_lock():
    return _obter_tg_send_async_lock()


def _prioridade_envio_kwargs(kwargs):
    tipo = str((kwargs or {}).get("tipo") or "").strip().lower()
    if tipo == "bug":
        return 0
    origem = str((kwargs or {}).get("origem") or "").strip().lower()
    canal = str((kwargs or {}).get("canal") or "").strip()
    if origem.startswith("telegram") or canal.startswith("@"):
        return 1
    return 2


def enviar_telegram(*args, **kwargs):
    prioridade = _prioridade_envio_kwargs(kwargs)
    loop_worker = _FILA_ENVIO_WORKER_LOOP[0]
    if loop_worker is not None and loop_worker.is_running() and _WORKER_FILA_ENVIO_ATIVO[0]:
        try:
            fut_c = asyncio.run_coroutine_threadsafe(
                _enviar_pela_fila(prioridade, enviar_oferta_blindada, *args, **kwargs),
                loop_worker,
            )
        except Exception:
            fut_c = None
        if fut_c is not None:
            try:
                return fut_c.result(timeout=20)
            except Exception:
                return False
    return enviar_oferta_blindada(*args, **kwargs)


async def enviar_telegram_async(*args, **kwargs):
    prioridade = kwargs.pop("prioridade", None)
    if prioridade is None:
        prioridade = _prioridade_envio_kwargs(kwargs)
    return await _enviar_pela_fila(prioridade, enviar_oferta_blindada, *args, **kwargs)


def enviar_oferta_blindada(
    texto=None,
    origem="",
    foto=None,
    caption=None,
    chat_id=None,
    msg_date=None,
    canal=None,
    titulo=None,
    link=None,
    preco=None,
    tipo=None,
    validar_online=None,
    _reserva_unica=None,
):
    _t_total_saida = time.perf_counter()
    token = os.getenv("TELEGRAM_TOKEN", "").strip()
    chat_id = str(chat_id).strip() if chat_id else ""
    chat_id = chat_id or os.getenv("TELEGRAM_CHAT_ID", "").strip()
    if not token or not chat_id:
        log.warning("TELEGRAM_TOKEN/TELEGRAM_CHAT_ID vazio; alerta nao enviado (%s)", origem)
        return False

    conteudo_msg = str(caption or texto or "")
    _canal_log = str(canal or origem or chat_id or "?").replace("\n", " ")[:60]
    _titulo_log = str(titulo or conteudo_msg or "").replace("\n", " ")[:60]
    _reserva_unica_info = _reserva_unica

    def _cancelar_unica_ativa():
        if _reserva_unica_info and not _reserva_unica_info.get("_finalizada"):
            _reserva_unica_info["_finalizada"] = True
            try:
                cancelar_oferta_dia_unico(_reserva_unica_info.get("reserva") or _reserva_unica_info)
            except Exception:
                pass

    def _confirmar_unica_ativa(mid):
        if _reserva_unica_info and not _reserva_unica_info.get("_finalizada"):
            _reserva_unica_info["_finalizada"] = True
            try:
                confirmar_oferta_dia_unico(_reserva_unica_info.get("reserva") or _reserva_unica_info, mid, chat_id)
            except Exception:
                pass

    def _fluxo_barrar(motivo):
        _cancelar_unica_ativa()
        log.info(
            "[FLUXO] Canal=%s | Titulo=%s | Status=BARRADO: %s",
            _canal_log, _titulo_log, motivo,
        )
        return False

    def _barrar_sem_foto():
        _registrar_falha_item("sem_foto_valida", link=link_eff, titulo=titulo_eff)
        _cancelar_dedup_envio()
        log.info("Sem foto valida (%s); oferta descartada silenciosamente.", origem)
        return _fluxo_barrar("sem_foto_valida")

    # TRAVA v9.4: bloqueio de origem propria / loop (@Promos e grupos de destino)
    if _nome_eh_destino_bot(origem, canal):
        log.info("TRAVA AUTO-LEITURA (enviar_oferta_blindada): origem de grupo de destino ignorada (%s)", origem or canal)
        return _fluxo_barrar("origem_grupo_destino")
    if "(canal: @promos)" in normalizar(conteudo_msg):
        log.info("TRAVA AUTO-LEITURA (enviar_oferta_blindada): legenda de grupo de destino ignorada")
        return _fluxo_barrar("legenda_grupo_destino")

    # TRAVA OBRIGATORIA 1A: Bloqueio definitivo @EconoMister em qualquer campo
    if _esta_canal_banido(origem, canal, titulo, texto, caption, link):
        log.warning("TRAVA SAIDA: Bloqueado @EconoMister (origem=%s canal=%s)", origem, canal)
        return _fluxo_barrar("canal_banido")

    eh_teste_manual = str(origem or "").strip().lower() == "teste-manual"

    # Extracao auxiliar de titulo, preco e link para travas de validacao e dedup
    titulo_eff = str(titulo or "").strip()
    preco_eff = preco
    if not eh_teste_manual and (not titulo_eff or preco_eff is None):
        t_ext, p_ext = _extrair_titulo_e_preco_de_alerta(conteudo_msg)
        if not titulo_eff:
            titulo_eff = t_ext
        if preco_eff is None:
            preco_eff = p_ext
    try:
        preco_num = float(preco_eff) if preco_eff is not None else None
    except (TypeError, ValueError):
        preco_num = None
    link_eff = str(link or "").strip() or extrair_primeiro_link(conteudo_msg)
    eh_telegram = _eh_origem_telegram_app(origem, canal)
    _preco_orig_reserva = None
    try:
        _pc_res, _po_res = extrair_preco_atual_e_antigo(conteudo_msg or titulo_eff)
        if _po_res is not None and (_pc_res is None or _po_res > _pc_res):
            _preco_orig_reserva = _po_res
    except Exception:
        _preco_orig_reserva = None

    _validacao_previa_saida = {"apenas_bug_cache": {}}
    _bloq_apenas_bug, _motivo_apenas_bug = _filtrar_apenas_bug_real(
        f"{titulo_eff} {conteudo_msg}", preco_num, _preco_orig_reserva
    )
    try:
        _preco_prev_key = float(preco_num) if preco_num is not None else None
    except (TypeError, ValueError):
        _preco_prev_key = None
    _validacao_previa_saida["apenas_bug_cache"][
        (f"{str(titulo_eff or '').strip()} {str(conteudo_msg or '')}".strip(), _preco_prev_key, _preco_orig_reserva)
    ] = (_bloq_apenas_bug, _motivo_apenas_bug)
    if _bloq_apenas_bug:
        log.info("FILTRO APENAS BUG: bloqueado (%s) origem=%s", _motivo_apenas_bug, origem)
        return _fluxo_barrar(str(_motivo_apenas_bug or "apenas_bug"))
    if _motivo_apenas_bug:
        log.info("FILTRO APENAS BUG: liberado por BUG real (%s) origem=%s", _motivo_apenas_bug, origem)

    # TRAVA OBRIGATORIA 1B: somente ofertas de hoje (America/Sao_Paulo)
    _queda_antiga = False
    _preco_antigo_hist = 0.0
    if not eh_teste_manual and msg_date is not None:
        data_ok, motivo_data, _queda_antiga, _preco_antigo_hist = _validar_data_oferta_para_envio(
            msg_date, titulo_eff, preco_num, link=link_eff
        )
        if not data_ok:
            log.info("TRAVA SAIDA: Mensagem descartada por data (%s) origem=%s", motivo_data, origem)
            return _fluxo_barrar("oferta_dia_anterior")
        if _queda_antiga:
            log.info(
                "[FLUXO] Canal=%s | Titulo=%s | Status=APROVADO: oferta_dia_anterior_queda_preco De=R$ %.2f Por=R$ %.2f",
                _canal_log, _titulo_log, _preco_antigo_hist, preco_num or 0.0,
            )

    _dedup_previa_saida = False
    if _reserva_unica_info is None and (titulo_eff or link_eff):
        _res_un = reservar_oferta_dia_unico(
            titulo_eff, preco_num, link=link_eff,
            chat_id=chat_id, origem=origem, canal=canal or "",
            preco_original=_preco_orig_reserva,
        )
        if not _res_un.get("permitido"):
            return _fluxo_barrar(_res_un.get("motivo") or "dedup_persistente_hoje")
        _dedup_previa_saida = True
        if _queda_antiga and not _res_un.get("queda"):
            _res_un["queda"] = True
            _res_un["preco_anterior"] = _preco_antigo_hist
            _res_un["preco_atual"] = preco_num or float(_res_un.get("preco_atual") or 0)
            try:
                _ref_res = _dedup_ref_reserva(_res_un)
                _ref_res["queda"] = True
                with LOCK_ENVIO_GLOBAL:
                    _info_res = ENVIADOS_HOJE_UNICO.get(str(_ref_res.get("chave") or ""))
                    if isinstance(_info_res, dict):
                        _info_res["preco_anterior"] = _preco_antigo_hist
            except Exception:
                pass
        _reserva_unica_info = _res_un

    # Enriquecimento curto (3.0-3.5s, Semaphore(4)): sem preco ou link meli.la / /sec/
    # Telegram (copia e cola seguro): NUNCA desencurtar/reescrever link antes do envio.
    if not eh_teste_manual and not eh_telegram:
        _precisa_enriquecer = (preco_num is None or not (preco_num > 0))
        if not _precisa_enriquecer and link_eff:
            try:
                _host_enr = _host_url(link_eff)
                _path_enr = (urlparse(link_eff).path or "").lower()
                if _host_enr.endswith("meli.la") or "/sec/" in _path_enr or _eh_link_social_intermediario(link_eff):
                    _precisa_enriquecer = True
            except Exception:
                pass
        if _precisa_enriquecer and link_eff:
            try:
                _enr = _enriquecer_oferta_curta(conteudo_msg, link_eff)
                _preco_enr = None
                try:
                    if _enr and _enr.get("preco") is not None and float(_enr.get("preco")) > 0:
                        _preco_enr = float(_enr.get("preco"))
                except (TypeError, ValueError):
                    _preco_enr = None
                if _preco_enr is not None:
                    preco_num = _preco_enr
                    preco_eff = _preco_enr
                try:
                    _po_enr = float((_enr or {}).get("preco_original") or 0) if isinstance(_enr, dict) else 0.0
                    if _po_enr > 0 and (_preco_orig_reserva is None or _po_enr > _preco_orig_reserva):
                        _preco_orig_reserva = _po_enr
                except (TypeError, ValueError):
                    pass
                _link_enr = str(_enr.get("link") or "").strip() if isinstance(_enr, dict) else ""
                if _link_enr and _link_enr != link_eff and _eh_link_produto_direto(_link_enr):
                    link_eff = _link_enr
                log.info("ENRIQUECIMENTO curto: preco=%s link=%s (%s)", preco_num, link_eff[:100], origem)
            except Exception as e:
                log.debug("Falha enriquecimento curto (%s): %s", origem, e)
    if not eh_teste_manual and (preco_num is None or not (preco_num > 0)):
        log.info("TRAVA PRECO OBRIGATORIO: oferta sem preco valido descartada (%s)", origem)
        return _fluxo_barrar("sem_preco_valido")

    # v9.6: filtro rapido em 0ms ANTES de qualquer HTTP (travas + dedup diario)
    if not eh_teste_manual:
        _preco_orig_early = None
        try:
            _pc_early, _po_early = extrair_preco_atual_e_antigo(conteudo_msg or titulo_eff)
            if _po_early is not None and (_pc_early is None or _po_early > _pc_early):
                _preco_orig_early = _po_early
        except Exception:
            _preco_orig_early = None
        _bloq_early, _motivo_early = validar_travas_e_bloqueios(
            titulo_eff, preco_num, _preco_orig_early, link=link_eff,
            origem=origem, canal=canal, texto_completo=conteudo_msg,
            validacao_previa=_validacao_previa_saida,
        )
        if _bloq_early:
            log.info(
                "TRAVA v9.4 bloqueada (rapido): %s - %s",
                _motivo_early, titulo_eff[:80] if titulo_eff else "",
            )
            return _fluxo_barrar("trava:" + str(_motivo_early or "bloqueado"))
        if not _bloq_early:
            try:
                titulo_eff = reagrupar_palavras_picotadas(titulo_eff, link_eff) or titulo_eff
            except Exception:
                pass
        _txt_saida_early = f"{titulo_eff} {conteudo_msg}".strip()
        if (
            item_de_jogo_bloqueado(_txt_saida_early)
            and not _filtro_em_override("jogos / midia fisica", chat_id=None)
            and not _jogo_pode_passar(_txt_saida_early, preco_num)
        ):
            log.info(
                "TRAVA JOGOS (saida rapida): bloqueado '%s' preco=%s origem=%s",
                titulo_eff, preco_num, origem,
            )
            return _fluxo_barrar("jogos_midia_fisica")
        _bloq_saida_early, _motivo_saida_early = aplicar_filtros_dinamicos(
            _txt_saida_early, preco_num, None, chat_id=None
        )
        if _bloq_saida_early:
            log.info(
                "TRAVA DINAMICA (saida rapida): bloqueado '%s' (%s) origem=%s",
                titulo_eff, _motivo_saida_early, origem,
            )
            return _fluxo_barrar(str(_motivo_saida_early or "filtro_dinamico"))
        if (titulo_eff or link_eff) and not _dedup_previa_saida:
            _ignorar_chave_dedup = ""
            if _reserva_unica_info is not None:
                try:
                    _ignorar_chave_dedup = str(
                        _dedup_ref_reserva(_reserva_unica_info).get("chave") or ""
                    ).strip()
                except Exception:
                    _ignorar_chave_dedup = ""
            _consulta_early = consultar_dedup_unico(
                titulo_eff, link=link_eff, preco=preco_num,
                preco_original=_preco_orig_reserva,
                ignorar_chave=_ignorar_chave_dedup,
            )
            if not _consulta_early.get("permitido"):
                return _fluxo_barrar(
                    "dedup_persistente_hoje" if eh_telegram else "repetido_hoje_rapido"
                )

    # v8.9: trava global de link - somente URL direta de produto em loja oficial
    titulo_antes_link = titulo_eff
    if not eh_teste_manual:
        if not link_eff:
            _registrar_link_bloqueado(origem, conteudo_msg, "sem_link_produto")
            return _fluxo_barrar("sem_link_produto")
        if _eh_url_telegram(link_eff):
            _registrar_link_bloqueado(origem, link_eff, "bloqueado_link_nao_resolvido")
            return _fluxo_barrar("link_telegram_nao_resolvido")
        if not _host_url(link_eff):
            _registrar_link_bloqueado(origem, link_eff, "sem_link_produto")
            return _fluxo_barrar("link_sem_host")
        if _eh_url_aliexpress(link_eff):
            _registrar_link_bloqueado(origem, link_eff, "loja_removida_aliexpress")
            return _fluxo_barrar("loja_removida_aliexpress")
        if eh_telegram:
            link_original = _link_telegram_copia_e_cola(link_eff)
            if not link_original:
                _registrar_link_bloqueado(origem, link_eff, "link_telegram_bloqueado")
                return _fluxo_barrar("link_nao_direto")
            _precisa_resolver_tg = False
            try:
                _host_tg = _host_url(link_original)
                _path_tg = (urlparse(link_original).path or "").lower()
                if (
                    _host_tg.endswith("meli.la")
                    or "/social/" in _path_tg or _path_tg.startswith("/social")
                    or "/sec/" in _path_tg or _path_tg.startswith("/sec")
                    or _eh_host_encurtador_loja(_host_tg)
                    or _eh_link_social_intermediario(link_original)
                ):
                    _precisa_resolver_tg = True
            except Exception:
                _precisa_resolver_tg = False
            if _precisa_resolver_tg:
                _link_res_tg = _limpar_link_para_envio(link_original, origem=origem)
                if not _link_res_tg or not _eh_link_produto_direto(_link_res_tg):
                    return _fluxo_barrar("link_nao_direto")
                link_original = _link_res_tg
            if link_original != link_eff:
                conteudo_msg = _substituir_link_no_conteudo(conteudo_msg, link_eff, link_original)
            link_eff = link_original
        else:
            link_direto = _limpar_link_para_envio(link_eff, origem=origem)
            if not link_direto or not _eh_link_produto_direto(link_direto):
                return _fluxo_barrar("link_nao_direto")
            if link_direto != link_eff:
                conteudo_msg = _substituir_link_no_conteudo(conteudo_msg, link_eff, link_direto)
            link_eff = link_direto
            if _titulo_link_eh_generico(titulo_eff):
                titulo_real = _extrair_titulo_real_do_link(link_eff)
                if titulo_real:
                    if titulo_eff:
                        conteudo_msg = _substituir_titulo_no_conteudo(conteudo_msg, titulo_eff, titulo_real)
                    titulo_eff = titulo_real
        if _reserva_unica_info is not None:
            try:
                _reval = revalidar_reserva_dia_unico(
                    _reserva_unica_info, titulo_eff, preco_num, link=link_eff,
                    canonical_id=_gerar_canonical_product_id(titulo_eff, link_eff),
                    preco_original=_preco_orig_reserva,
                )
                if not _reval.get("permitido"):
                    return _fluxo_barrar(_reval.get("motivo") or "dedup_persistente_hoje")
            except Exception:
                pass

    # v9.4: PRIORIDADE ABSOLUTA - TRAVA & BLOQUEIOS (funcao unica)
    # Verifica 29 travas + filtros dinamicos antes de enviar qualquer oferta
    if not eh_teste_manual:
        _preco_orig_trava = None
        try:
            _pc_trava, _po_trava = extrair_preco_atual_e_antigo(conteudo_msg or titulo_eff)
            if _po_trava is not None and (_pc_trava is None or _po_trava > _pc_trava):
                _preco_orig_trava = _po_trava
        except Exception:
            _preco_orig_trava = None
        bloqueado, motivo = validar_travas_e_bloqueios(
            titulo_eff, preco_num, _preco_orig_trava, link=link_eff,
            origem=origem, canal=canal, texto_completo=conteudo_msg,
            validacao_previa=_validacao_previa_saida,
        )
        if bloqueado:
            log.info("TRAVA v9.4 bloqueada: %s - %s", motivo, titulo_eff[:80] if titulo_eff else "")
            return _fluxo_barrar("trava:" + str(motivo or "bloqueado"))

    # v8.7: trava de saida global - jogos bloqueados (so gratis) + filtros dinamicos obrigatorios
    if not eh_teste_manual:
        _txt_trava_saida = f"{titulo_eff} {conteudo_msg}".strip()
        if (
            item_de_jogo_bloqueado(_txt_trava_saida)
            and not _filtro_em_override("jogos / midia fisica", chat_id=None)
            and not _jogo_pode_passar(_txt_trava_saida, preco_num)
        ):
            log.info("TRAVA JOGOS (saida): bloqueado '%s' preco=%s origem=%s", titulo_eff, preco_num, origem)
            return _fluxo_barrar("jogos_midia_fisica")
        _bloq_saida, _motivo_saida = aplicar_filtros_dinamicos(_txt_trava_saida, preco_num, None, chat_id=None)
        if _bloq_saida:
            log.info("TRAVA DINAMICA (saida): bloqueado '%s' (%s) origem=%s", titulo_eff, _motivo_saida, origem)
            return _fluxo_barrar(str(_motivo_saida or "filtro_dinamico"))

    # TRAVA OBRIGATORIA 3: Validacao online antes de disparar bug ou preco muito baixo
    if not eh_teste_manual and not eh_telegram and link_eff and _eh_link_produto_direto(link_eff):
        texto_low = normalizar(conteudo_msg)
        eh_bug_ou_baixo = (
            str(tipo or "").lower() == "bug"
            or "erro de preco" in texto_low
            or "preco errado" in texto_low
            or "bugou" in texto_low
            or "de graca" in texto_low
            or (preco_num is not None and preco_num <= 150.0)
        )
        deve_validar = bool(validar_online) if validar_online is not None else eh_bug_ou_baixo
        if deve_validar:
            online_ok, online_motivo = _validar_url_online_disponivel(link_eff, timeout=3.5)
            if not online_ok:
                log.info(
                    "TRAVA ONLINE: Bug/oferta descartada (%s) url=%s origem=%s",
                    online_motivo, link_eff[:120], origem,
                )
                return _fluxo_barrar("online:" + str(online_motivo))

    def _confirmar_dedup_envio(mid):
        _confirmar_unica_ativa(mid)

    def _cancelar_dedup_envio():
        _cancelar_unica_ativa()

    # Sempre envia bytes frescos como upload multipart (nunca URL direta, evita cache do Telegram).
    _t_img_saida = time.perf_counter()
    foto_bytes = None
    if foto:
        if isinstance(foto, (bytes, bytearray)):
            dados = bytes(foto)
            if _imagem_bytes_valida(dados):
                foto_bytes = dados
            else:
                log.debug("Foto bytes ignorada por formato invalido (%s)", origem)
        else:
            foto_bytes = _baixar_foto_fresca(foto, referer=link_eff)

    if not foto_bytes and not eh_teste_manual and not eh_telegram and link_eff and _eh_link_produto_direto(link_eff):
        _t0_foto = time.monotonic()
        foto_bytes = _capturar_foto_externa_com_limite(link_eff, limite=3.5)
        if foto_bytes:
            log.info("Foto externa recuperada em %.2fs (%s)", time.monotonic() - _t0_foto, origem)
        else:
            log.info("Foto externa abortada/ausente em %.2fs (%s)", time.monotonic() - _t0_foto, origem)
    log.info(
        "[TEMPO] origem=%s etapa=download_midia_saida ms=%d",
        origem or canal or "?", int((time.perf_counter() - _t_img_saida) * 1000),
    )
    # v9.8: Lei Petrea 4 - toda oferta no grupo DEVE ter foto; sem foto valida descarta silenciosamente.
    if not foto_bytes:
        return _barrar_sem_foto()

    # --- DEFENSIVE CHECK: validacao final de travas antes do envio real no Telegram ---
    if not eh_teste_manual:
        _pc_def, _po_def = extrair_preco_atual_e_antigo(conteudo_msg or titulo_eff)
        _bloq_def, _motivo_def = validar_travas_e_bloqueios(
            titulo_eff, preco_num, _po_def, link=link_eff, origem=origem, canal=canal,
            texto_completo=conteudo_msg, categoria="",
            validacao_previa=_validacao_previa_saida,
        )
        if _bloq_def:
            log.info(
                "[FLUXO] Canal=%s | Titulo=%s | Status=BARRADO: defesa_trava:%s",
                _canal_log, _titulo_log, _motivo_def or "bloqueado",
            )
            _cancelar_dedup_envio()
            return _fluxo_barrar("trava_defensiva:" + str(_motivo_def or "bloqueado"))
    # ----------------------------------------------------------------

    # v10.8: foto 100% obrigatoria - PROIBIDO fallback para sendMessage sem foto.
    if not foto_bytes:
        return _barrar_sem_foto()

    if _reserva_unica_info and _reserva_unica_info.get("queda"):
        for cid_antigo, mid_antigo in _reserva_unica_info.get("msg_antigas") or []:
            if mid_antigo:
                try:
                    _apagar_mensagem_telegram(cid_antigo or chat_id, mid_antigo)
                except Exception:
                    pass
        conteudo_msg = aplicar_tag_baixou_preco(
            conteudo_msg,
            _reserva_unica_info.get("preco_anterior"),
            _reserva_unica_info.get("preco_atual"),
        )

    envio_confirmado = False
    _t_post_saida = time.perf_counter()
    url = f"https://api.telegram.org/bot{token}/sendPhoto"
    mime, ext = _formato_imagem_bytes(foto_bytes) or ("image/jpeg", ".jpg")
    try:
        files = {"photo": (f"foto{ext}", foto_bytes, mime)}
        data = {
            "chat_id": chat_id,
            "caption": conteudo_msg[:1024],
            "parse_mode": "HTML",
        }
        with _ENVIO_SEMAFORO:
            _aplicar_rate_limit_envio_global()
            r = _post_send_photo_com_retry_leve(url, data, files, origem=origem)
        resp_json = r.json() if r.status_code == 200 else {}
        if r.status_code == 200 and resp_json.get("ok"):
            envio_confirmado = True
            new_mid = (resp_json.get("result") or {}).get("message_id")
            log.info("Alerta enviado com foto fresca (%s) msg_id=%s", origem, new_mid)
            _confirmar_dedup_envio(new_mid)
            _registrar_oferta_postada_telemetria(conteudo_msg)
            log.info(
                "[FLUXO] Canal=%s | Titulo=%s | Status=ENVIADO message_id=%s",
                _canal_log, _titulo_log, new_mid,
            )
            log.info(
                "[TEMPO] origem=%s etapa=envio_telegram ms=%d",
                origem or canal or "?", int((time.perf_counter() - _t_post_saida) * 1000),
            )
            log.info(
                "[TEMPO] origem=%s etapa=total_saida ms=%d",
                origem or canal or "?", int((time.perf_counter() - _t_total_saida) * 1000),
            )
            return True
        log.warning("sendPhoto upload falhou (%s): %s", origem, (r.text or "")[:200])
    except Exception as e:
        if envio_confirmado:
            log.warning("Erro pos-envio sendPhoto (%s): %s", origem, e)
            log.info(
                "[FLUXO] Canal=%s | Titulo=%s | Status=ENVIADO message_id=confirmado",
                _canal_log, _titulo_log,
            )
            log.info(
                "[TEMPO] origem=%s etapa=envio_telegram ms=%d",
                origem or canal or "?", int((time.perf_counter() - _t_post_saida) * 1000),
            )
            return True
        log.warning("Erro sendPhoto upload (%s): %s", origem, e)

    # v10.8: upload de foto falhou -> cancela reserva e descarta (sem fallback de texto).
    log.info(
        "[TEMPO] origem=%s etapa=envio_telegram ms=%d status=BARRADO",
        origem or canal or "?", int((time.perf_counter() - _t_post_saida) * 1000),
    )
    return _barrar_sem_foto()


def formatar_preco(preco):
    return f"R$ {preco:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")


def _limpar_nome_canal(canal=None, origem=""):
    bruto = str(canal or origem or "").strip()
    if not bruto:
        return ""
    if bruto.lower().startswith("fonte:"):
        return bruto
    if bruto.startswith("Telegram web @"):
        bruto = "@" + bruto.replace("Telegram web @", "", 1)
    elif bruto.startswith("Telegram @"):
        bruto = "@" + bruto.replace("Telegram @", "", 1)
    elif bruto.startswith("https://t.me/s/"):
        bruto = "@" + bruto.rsplit("/", 1)[-1]
    elif bruto.startswith("https://t.me/"):
        part = bruto.rsplit("/", 1)[-1]
        bruto = "@" + part if not part.startswith("+") else bruto
    bruto = re.sub(r"[^\w\s@.-]", " ", bruto, flags=re.UNICODE)
    bruto = re.sub(r"\s+", " ", bruto).strip()
    if not bruto:
        return ""
    if bruto.startswith("@"):
        resto = bruto[1:].strip()
        if re.fullmatch(r"[A-Za-z0-9_]{2,64}", resto):
            return "@" + resto
        return resto.strip(" -|:;,.")
    if " " not in bruto and re.fullmatch(r"[A-Za-z0-9_]{2,64}", bruto):
        return "@" + bruto
    return bruto.strip(" -|:;,.")


def _nome_canal(canal=None, origem=""):
    canal_nome = _limpar_nome_canal(canal, origem)
    if not canal_nome:
        m = re.search(r"@([A-Za-z0-9_]+)", str(origem or ""))
        if m:
            canal_nome = "@" + m.group(1)
    return canal_nome


def montar_alerta(texto, link, preco, origem, tipo=None, cupom=None, link_cupom=None, canal=None, preco_antigo=None, preco_anterior_produto=None):
    try:
        preco_val = float(preco) if preco is not None else None
    except (TypeError, ValueError):
        preco_val = None
    if preco_val is None or not (preco_val > 0):
        return ""
    texto_original = str(texto or "")
    # remove frases indesejadas do título
    for substr in ["Compre aqui", "Loja na Amazon", "Canal exclusivo", "Link do produto", "Preço ate"]:
        if substr in texto:
            idx = texto.index(substr)
            texto = texto[:idx].strip()
    nome = limpar_nome_produto(limpar_texto_para_analise(texto) or texto)
    nome = _limpar_titulo_repetido(nome) or nome
    vip_notebook = eh_notebook_vip(nome)
    link_produto = limpar_url_produto(link)
    if link_produto:
        link_produto = normalizar_link_produto(link_produto) or link_produto
    canal_nome = _nome_canal(canal, origem)
    rotulo_origem = "Fonte" if str(canal_nome).lower().startswith("fonte:") else "Canal"

    _preco_hist = preco_anterior_produto if (preco_anterior_produto is not None and preco is not None and preco_anterior_produto > preco) else None
    eh_alerta_bug = (not vip_notebook) and _eh_bug_real_para_titulo(
        texto_original, preco,
        preco_antigo=_preco_hist if _preco_hist is not None else preco_antigo,
        preco_antigo_confirmado=(_preco_hist is not None),
    )
    bug60, desconto_pct, preco_orig_bug, preco_atual_bug = _desconto_bug_comprovado(
        texto_original, preco, _preco_hist
    )
    eh_layout_cupons = (
        str(tipo or "").strip().lower() == "cupons"
        or (bool(cupom) and not nome_produto_valido(texto_original))
        or "cupons ativos" in normalizar(texto_original)
    )
    linhas = []
    if eh_layout_cupons:
        linhas.append(TITULO_CUPONS_ATIVOS)
        if nome:
            linhas.append(html.escape(nome))
        linhas.append("")
        if cupom:
            linhas.append(f"Cupom: <code>{html.escape(str(cupom).strip())}</code>")
        else:
            linhas.append(formatar_preco(preco))
        if link_produto:
            linhas.append("")
            linhas.append(html.escape(link_produto))
        linhas.append("")
        if canal_nome:
            if rotulo_origem == "Fonte":
                linhas.append(f"({html.escape(canal_nome)})")
            else:
                linhas.append(f"(Canal: {html.escape(canal_nome)})")
        return "\n".join(linhas)

    if vip_notebook:
        linhas.append(TITULO_ALERTA_VIP)
    elif eh_alerta_bug:
        linhas.append(TITULO_ALERTA_BUG)
    else:
        linhas.append(TITULO_OFERTA_NORMAL)
    linhas.append(html.escape(nome))
    linhas.append("")
    if vip_notebook:
        preco_ref = None
        if preco is not None:
            if preco_anterior_produto is not None and preco_anterior_produto > preco:
                preco_ref = preco_anterior_produto
            elif preco_antigo is not None and preco_antigo > preco:
                preco_ref = preco_antigo
        if preco is not None and preco_ref is not None and preco_ref > 0:
            pct = (preco_ref - preco) / preco_ref * 100.0
            linhas.append(f"{formatar_preco(preco)} (era {formatar_preco(preco_ref)} • -{pct:.0f}% OFF)")
        else:
            linhas.append(formatar_preco(preco))
    elif eh_alerta_bug and bug60 and preco_orig_bug is not None and preco_atual_bug is not None:
        linhas.append(f"De: {formatar_preco(preco_orig_bug)}")
        linhas.append(f"Por: {formatar_preco(preco_atual_bug)} (-{desconto_pct:.0f}% OFF)")
    elif eh_alerta_bug:
        if preco is not None and preco <= 0:
            linhas.append("DE GRAÇA (R$ 0,00)")
        else:
            linhas.append(formatar_preco(preco))
    elif preco is not None and preco_anterior_produto is not None and preco_anterior_produto > preco:
        linhas.append(f"{formatar_preco(preco)} (baixou de {formatar_preco(preco_anterior_produto)})")
    elif preco is not None and preco_antigo is not None and preco_antigo > preco:
        linhas.append(f"{formatar_preco(preco)} (era {formatar_preco(preco_antigo)})")
    else:
        linhas.append(formatar_preco(preco))
    if cupom:
        linhas.append(f"Cupom: <code>{html.escape(str(cupom).strip())}</code>")
    linhas.append("")
    if link_produto:
        linhas.append(html.escape(link_produto))
    linhas.append("")
    if canal_nome:
        if rotulo_origem == "Fonte":
            linhas.append(f"({html.escape(canal_nome)})")
        else:
            linhas.append(f"(Canal: {html.escape(canal_nome)})")
    return "\n".join(linhas)

def formatar_alerta_telegram(texto, link, preco, origem, tipo=None, cupom=None, link_cupom=None, canal=None, preco_antigo=None, preco_anterior_produto=None):
    return montar_alerta(texto, link, preco, origem, tipo=tipo, cupom=cupom, link_cupom=link_cupom, canal=canal, preco_antigo=preco_antigo, preco_anterior_produto=preco_anterior_produto)


# --------------------- MOTOR 1: TELEGRAM TEMPO REAL (MTProto) ---------------------

def _nome_entidade_tg(ent):
    username = getattr(ent, "username", None)
    if username:
        return f"@{username}"
    titulo = getattr(ent, "title", None) or getattr(ent, "first_name", None) or str(getattr(ent, "id", "desconhecido"))
    return str(titulo)


def _obter_telethon_io_lock():
    global _TELETHON_IO_LOCK
    if _TELETHON_IO_LOCK is None:
        with _TELETHON_IO_LOCK_CRIACAO:
            if _TELETHON_IO_LOCK is None:
                _TELETHON_IO_LOCK = asyncio.Lock()
    return _TELETHON_IO_LOCK


@contextlib.asynccontextmanager
async def _telethon_io_guard(timeout=None):
    espera = float(timeout if timeout is not None else _TELETHON_IO_TIMEOUT_SEGUNDOS)
    lock = _obter_telethon_io_lock()
    try:
        await asyncio.wait_for(lock.acquire(), timeout=max(1.0, espera))
    except asyncio.TimeoutError:
        log.warning("TELETHON IO LOCK: timeout de %ss aguardando acesso seguro.", espera)
        yield False
        return
    except Exception as e:
        log.warning("TELETHON IO LOCK: falha ao adquirir lock: %s", e)
        yield False
        return
    try:
        yield True
    finally:
        try:
            lock.release()
        except Exception:
            pass


async def _obter_todos_dialogs_telethon(client, timeout=None):
    dialogs = []
    vistos = set()
    async with _telethon_io_guard(timeout=timeout) as ok:
        if not ok:
            return []
        for folder in (0, 1):
            try:
                lista = await client.get_dialogs(limit=None, folder=folder)
            except TypeError:
                lista = await client.get_dialogs(limit=None) if folder == 0 else []
            except Exception as e:
                log.warning("Falha get_dialogs(folder=%s): %s", folder, e)
                continue
            for d in lista or []:
                ent = getattr(d, "entity", None)
                eid = getattr(ent, "id", None) or id(d)
                if eid in vistos:
                    continue
                vistos.add(eid)
                dialogs.append(d)
    return dialogs


async def descobrir_canais_telegram(client):
    """Descobre TODOS os canais e grupos da conta (pastas 0 e 1, inclusive silenciados/arquivados).
    Exclui apenas @EconoMister e os proprios destinos de envio.
    """
    destino_ids = ids_chats_destino_telegram()
    obrigatorios = ["https://t.me/+Dr5KrI3MH4g1ZmVh", "alertashark_bot"] + list(CANAIS_NOTEBOOKS_OBRIGATORIOS)
    selecionados = {}

    dialogs = await _obter_todos_dialogs_telethon(client, timeout=60)
    if not dialogs:
        try:
            dialogs = await client.get_dialogs(limit=None)
        except Exception as e:
            log.error("Falha ao listar dialogs do Telegram: %s", e)
            dialogs = []

    for d in dialogs:
        ent = getattr(d, "entity", None)
        if ent is None:
            continue
        try:
            eid = getattr(ent, "id", None)
            if eid is None:
                continue
            titulo = (getattr(ent, "title", "") or getattr(ent, "first_name", "") or "").strip()
            username_ent = (getattr(ent, "username", "") or "").strip()
            if chat_id_esta_em_destinos(eid, destino_ids):
                continue
            if _eh_entidade_notebooks_vip(ent):
                continue
            if _esta_canal_banido(username_ent, titulo):
                log.info("Canal/grupo BANIDO excluido: %s (@%s)", titulo, username_ent)
                continue
            tipo_ent = type(ent).__name__
            if tipo_ent == "User" or getattr(ent, "bot", False):
                continue
            is_group = bool(
                getattr(ent, "broadcast", False)
                or getattr(ent, "megagroup", False)
                or getattr(ent, "gigagroup", False)
                or tipo_ent in ("Channel", "Chat")
            )
            if is_group:
                selecionados[eid] = ent
        except Exception as e:
            log.debug("Ignorando dialog na descoberta: %s", e)

    extras = await resolver_canais(client, obrigatorios)
    for ent in extras:
        try:
            eid = getattr(ent, "id", id(ent))
            if chat_id_esta_em_destinos(eid, destino_ids):
                continue
            titulo = (getattr(ent, "title", "") or getattr(ent, "first_name", "") or "").strip()
            username_ent = (getattr(ent, "username", "") or "").strip()
            if _esta_canal_banido(username_ent, titulo):
                continue
            selecionados[eid] = ent
        except Exception:
            pass

    finais = list(selecionados.values())
    nomes = []
    seen = set()
    for ent in finais:
        n = _nome_entidade_tg(ent)
        k = str(n).lower()
        if k in seen:
            continue
        seen.add(k)
        nomes.append(n)
    log.info("Canais Telegram conectados ao vivo (%d): %s", len(nomes), " | ".join(nomes))
    return finais


async def resolver_canais(client, canais):
    entidades = []
    dialogs_cache = []

    async def _carregar_dialogs():
        nonlocal dialogs_cache
        if dialogs_cache:
            return dialogs_cache
        try:
            dialogs_cache = await _obter_todos_dialogs_telethon(client, timeout=60) or []
        except Exception:
            dialogs_cache = []
        if not dialogs_cache:
            try:
                dialogs_cache = await client.get_dialogs(limit=None) or []
            except Exception:
                dialogs_cache = []
        return dialogs_cache

    async def _procurar_entidade_nos_dialogs(alvos):
        for alvo in alvos:
            if alvo in (None, ""):
                continue
            alvo_txt = str(alvo).strip()
            alvo_chave = _normalizar_chave_canal_tg(alvo_txt)
            alvo_termos = _normalizar_para_termos(alvo_txt)
            alvo_id = alvo_txt if re.fullmatch(r"-?\d+", alvo_txt) else ""
            for d in await _carregar_dialogs():
                ent = getattr(d, "entity", None)
                if ent is None:
                    continue
                titulo = getattr(ent, "title", "") or getattr(ent, "first_name", "") or ""
                username_ent = getattr(ent, "username", "") or ""
                eid = getattr(ent, "id", None)
                if alvo_id and eid is not None and str(abs(int(eid))) == alvo_id.lstrip("-"):
                    return ent
                chaves_ent = {
                    _normalizar_chave_canal_tg(titulo),
                    _normalizar_chave_canal_tg(username_ent),
                }
                if alvo_chave and alvo_chave in chaves_ent:
                    return ent
                if alvo_termos and alvo_termos in {
                    _normalizar_para_termos(titulo),
                    _normalizar_para_termos(username_ent),
                }:
                    return ent
        return None

    for canal in canais:
        try:
            if isinstance(canal, dict):
                info = canal
                c = str(info.get("username") or info.get("titulo") or info.get("id") or "").strip()
            else:
                c = str(canal).strip()
                info = _info_canal_notebooks_obrigatorio(c)
            if not c:
                continue
            if _esta_canal_banido(c):
                log.info("Canal BANIDO ignorado em resolver_canais: %s", c)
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

            tentativas = []
            alvos_dialogo = []
            if isinstance(info, dict):
                username_info = str(info.get("username") or "").strip()
                titulo_info = str(info.get("titulo") or "").strip()
                id_info = info.get("id")
                if username_info:
                    tentativas.extend([username_info, "@" + username_info])
                if id_info not in (None, ""):
                    try:
                        tentativas.append(int(id_info))
                    except (TypeError, ValueError):
                        pass
                if titulo_info:
                    tentativas.append(titulo_info)
                alvos_dialogo = [titulo_info, username_info, id_info]
            tentativas.append(c)
            if re.fullmatch(r"-?\d+", c):
                try:
                    tentativas.insert(0, int(c))
                except (TypeError, ValueError):
                    pass
            if c.lower().startswith(("https://t.me/", "http://t.me/", "t.me/")):
                limpo_link = re.sub(r"^https?://", "", c)
                limpo_link = re.sub(r"^t\.me/", "", limpo_link).strip("/")
                if limpo_link and not limpo_link.startswith("+"):
                    tentativas.append(limpo_link)
            alvos_dialogo.append(c)

            entidade = None
            vistos_tent = set()
            for tent in tentativas:
                chave_tent = f"{type(tent).__name__}:{tent}"
                if chave_tent in vistos_tent:
                    continue
                vistos_tent.add(chave_tent)
                try:
                    entidade = await client.get_entity(tent)
                    if entidade is not None:
                        break
                except Exception:
                    entidade = None
            if entidade is None:
                entidade = await _procurar_entidade_nos_dialogs(alvos_dialogo)
            if entidade is None:
                log.warning("Nao consegui acessar canal '%s': nao resolvido por titulo/username/ID", c)
                continue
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


def _id_entidade_telegram(ent):
    valor = ent if isinstance(ent, int) else getattr(ent, "id", None)
    try:
        return str(int(valor))
    except (TypeError, ValueError):
        return ""


def _eh_entidade_notebooks_vip(ent):
    try:
        eid = _id_entidade_telegram(ent)
        vip = _normalizar_chat_id(chat_id_notebooks_vip())
        if eid and vip and abs(int(eid)) == abs(int(vip)):
            return True
    except (TypeError, ValueError):
        pass
    titulo = (getattr(ent, "title", "") or getattr(ent, "first_name", "") or "").strip()
    return "notebooks vip" in normalizar(titulo)


def _canal_telegram_permitido_para_leitura(ent, destino_ids=None):
    if ent is None:
        return False
    if _eh_entidade_notebooks_vip(ent):
        return False
    destino_ids = destino_ids if destino_ids is not None else ids_chats_destino_telegram()
    try:
        eid = getattr(ent, "id", ent if isinstance(ent, int) else None)
        if eid is None or chat_id_esta_em_destinos(eid, destino_ids):
            return False
    except Exception:
        return False
    titulo = normalizar(getattr(ent, "title", "") or getattr(ent, "first_name", "") or "")
    username_ent = (getattr(ent, "username", "") or "").strip()
    if _esta_canal_banido(username_ent, titulo):
        return False
    if _nome_eh_destino_bot(username_ent, titulo, getattr(ent, "title", ""), getattr(ent, "first_name", "")):
        return False
    return True


def _registrar_runtime_telethon(loop, client, entidades):
    with _TELETHON_RUNTIME_LOCK:
        _TELETHON_RUNTIME["loop"] = loop
        _TELETHON_RUNTIME["client"] = client
        _TELETHON_RUNTIME["entidades"] = list(entidades or [])


def _limpar_runtime_telethon(client=None):
    with _TELETHON_RUNTIME_LOCK:
        atual = _TELETHON_RUNTIME.get("client")
        if client is not None and atual is not None and atual is not client:
            return
        _TELETHON_RUNTIME["loop"] = None
        _TELETHON_RUNTIME["client"] = None
        _TELETHON_RUNTIME["entidades"] = []


def _texto_mensagem_telethon(msg):
    partes = []
    for attr in ("message", "raw_text", "caption", "text"):
        valor = getattr(msg, attr, None)
        if isinstance(valor, str):
            limpo = valor.strip()
            if limpo and limpo not in partes:
                partes.append(limpo)
    if not partes:
        return ""
    return max(partes, key=len)


def _extrair_urls_mensagem_telethon(msg, texto=""):
    urls = []
    vistos = set()
    def _add(u):
        s = str(u or "").strip().rstrip(".,;)")
        if not s.startswith(("http://", "https://")):
            return
        if _eh_url_telegram(s):
            return
        if s not in vistos:
            vistos.add(s)
            urls.append(s)
    for u in re.findall(r"https?://[^\s)>\"]+", str(texto or "")):
        _add(u)
    try:
        for ent in (getattr(msg, "entities", None) or []):
            u = getattr(ent, "url", None)
            if u:
                _add(u)
    except Exception:
        pass
    try:
        rm = getattr(msg, "reply_markup", None)
        for row in (getattr(rm, "rows", None) or []):
            for btn in (getattr(row, "buttons", None) or []):
                u = getattr(btn, "url", None)
                if u:
                    _add(u)
    except Exception:
        pass
    try:
        botoes = getattr(msg, "buttons", None) or []
        for linha in botoes:
            itens = linha if isinstance(linha, (list, tuple)) else [linha]
            for btn in itens:
                u = getattr(btn, "url", None)
                if u:
                    _add(u)
    except Exception:
        pass
    return urls


async def _baixar_foto_nativa_telethon(client, msg):
    try:
        if not (getattr(msg, "photo", None) or getattr(msg, "media", None)):
            return None
        b = None
        try:
            buf = io.BytesIO()
            await asyncio.wait_for(
                client.download_media(msg, file=buf),
                timeout=_FOTO_NATIVA_TIMEOUT,
            )
            b = buf.getvalue()
        except asyncio.TimeoutError:
            log.debug("Timeout foto nativa Telegram MTProto (%.1fs)", _FOTO_NATIVA_TIMEOUT)
            return None
        except Exception:
            b = await asyncio.wait_for(
                client.download_media(msg, file=bytes),
                timeout=_FOTO_NATIVA_TIMEOUT,
            )
        if b and len(b) > 1000 and _imagem_bytes_valida(b):
            return bytes(b)
    except Exception as e:
        log.debug("Sem foto no Telegram MTProto: %s", e)
    return None


async def _id_conta_logada(client):
    global _CONTA_LOGADA_ID
    if _CONTA_LOGADA_ID is not None:
        return _CONTA_LOGADA_ID
    try:
        me = await client.get_me()
        _CONTA_LOGADA_ID = getattr(me, "id", None)
    except Exception:
        return None
    return _CONTA_LOGADA_ID


async def _mensagem_do_proprio_bot(client, msg):
    if getattr(msg, "out", False):
        return True
    remetente = getattr(msg, "sender_id", None) or getattr(msg, "from_id", None)
    remetente = getattr(remetente, "user_id", remetente)
    if remetente is None:
        return False
    me_id = await _id_conta_logada(client)
    try:
        return me_id is not None and int(remetente) == int(me_id)
    except (TypeError, ValueError):
        return False


async def _processar_mensagem_telegram_recebida(client, chat, msg, texto, foto_bytes=None):
    _t_inicio = time.perf_counter()
    _t_etapa = _t_inicio

    def _tempo_etapa(etapa, status=""):
        nonlocal _t_etapa
        _agora = time.perf_counter()
        _ms = int((_agora - _t_etapa) * 1000)
        _t_etapa = _agora
        try:
            log.info(
                "[TEMPO] msg_id=%s etapa=%s ms=%d%s",
                getattr(msg, "id", None), etapa, _ms,
                (" status=" + str(status)) if status else "",
            )
        except Exception:
            pass

    try:
        chat_id_ev = getattr(chat, "id", None)
        try:
            if chat_id_esta_em_destinos(chat_id_ev, ids_chats_destino_telegram()):
                return False
        except Exception:
            pass
        username_ev0 = getattr(chat, "username", None)
        titulo_ev0 = getattr(chat, "title", None) or getattr(chat, "first_name", None)
        if _nome_eh_destino_bot(username_ev0, titulo_ev0):
            log.info("TRAVA AUTO-LEITURA: mensagem do proprio grupo de destino ignorada (%s)", titulo_ev0 or username_ev0)
            return False
        if _eh_mensagem_propria_bot(texto):
            log.info("TRAVA AUTO-LEITURA: mensagem propria do bot ignorada (%s)", titulo_ev0 or username_ev0)
            return False
        if await _mensagem_do_proprio_bot(client, msg):
            log.info("TRAVA AUTO-LEITURA: mensagem enviada pela propria conta ignorada (%s)", titulo_ev0 or username_ev0)
            return False
        if not _canal_telegram_permitido_para_leitura(chat):
            return False

        username_hist = getattr(chat, "username", None)
        titulo_hist = getattr(chat, "title", None) or getattr(chat, "first_name", None)
        origem_hist = f"Telegram @{username_hist}" if username_hist else f"Telegram {titulo_hist or 'canal'}"
        canal_hist = f"@{username_hist}" if username_hist else (titulo_hist or "canal")
        if _esta_canal_banido(username_hist, titulo_hist, origem_hist, canal_hist):
            log.info("TRAVA: mensagem de canal banido descartada (%s)", origem_hist)
            return False
        _tempo_etapa("leitura_mensagem")
        _bloq_apenas_bug, _motivo_apenas_bug = _filtrar_apenas_bug_real(texto)
        if _bloq_apenas_bug:
            _tempo_etapa("filtro_apenas_bug", "BARRADO")
            log.info(
                "[CANAL] %s -> BARRADO: %s (apenas_bug)",
                titulo_hist or username_hist or "canal", _motivo_apenas_bug,
            )
            return False
        _tempo_etapa("filtro_apenas_bug")
        if _motivo_apenas_bug:
            log.info(
                "[APENAS_BUG] %s liberado por BUG real (%s)",
                titulo_hist or username_hist or "canal", _motivo_apenas_bug,
            )
        urls_registro = _extrair_urls_externas_texto(texto)
        data_msg_entrada = getattr(msg, "date", None)
        _link_data_entrada = urls_registro[0] if urls_registro else ""
        data_ok_entrada, motivo_entrada, _queda_entrada, _preco_ant_entrada = _validar_data_oferta_para_envio(
            data_msg_entrada,
            limpar_nome_produto(texto) or texto,
            _valor_preco_oferta(texto),
            link=_link_data_entrada,
        )
        if not data_ok_entrada:
            _tempo_etapa("validacao_data", "BARRADO")
            log.info(
                "[FLUXO] Canal=%s | Titulo=%s | Status=BARRADO: oferta_dia_anterior",
                titulo_hist or username_hist or "canal",
                (limpar_nome_produto(texto) or texto or "")[:60].replace("\n", " "),
            )
            return False
        _tempo_etapa("validacao_data")
        if _queda_entrada:
            log.info(
                "[FLUXO] Canal=%s | Titulo=%s | Status=APROVADO: oferta_dia_anterior_queda_preco De=R$ %.2f",
                titulo_hist or username_hist or "canal",
                (limpar_nome_produto(texto) or texto or "")[:60].replace("\n", " "),
                _preco_ant_entrada,
            )
        registro = {
            "texto": texto,
            "link": urls_registro[0] if urls_registro else "",
            "origem": origem_hist,
            "canal": canal_hist,
            "msg_id": getattr(msg, "id", None),
            "ts": time.time(),
        }
        _t_etapa = time.perf_counter()
        if not _registrar_historico_telegram(registro):
            _tempo_etapa("historico_telegram", "BARRADO")
            log.info("[CANAL] %s -> BARRADO: historico duplicado", titulo_hist or username_hist or "canal")
            return False
        _tempo_etapa("historico_telegram")

        username = getattr(chat, "username", None)
        if username:
            link = f"https://t.me/{username}/{msg.id}"
            origem = f"Telegram @{username}"
            canal = f"@{username}"
        else:
            titulo = getattr(chat, "title", "canal")
            link = ""
            origem = f"Telegram {titulo}"
            canal = str(titulo or origem)
        urls_msg = _extrair_urls_mensagem_telethon(msg, texto)
        link_cupom = extrair_link_cupom(texto)
        cupom = extrair_cupom(texto)
        candidatos_url = []
        for u in list(urls_msg) + list(urls_registro):
            if u and u not in candidatos_url:
                candidatos_url.append(u)
        if link_cupom and link_cupom in candidatos_url:
            candidatos_url = [u for u in candidatos_url if u != link_cupom] + [link_cupom]

        def _preco_invalido(valor):
            try:
                return valor is None or not (float(valor) > 0)
            except (TypeError, ValueError):
                return True

        _link_early = candidatos_url[0] if candidatos_url else ""

        # v9.6: travas e dedup diario em 0ms ANTES de qualquer HTTP
        _t_etapa = time.perf_counter()
        _texto_limpo_rapido = limpar_texto_para_analise(texto)
        preco_atual_q, preco_antigo_q = extrair_preco_atual_e_antigo(_texto_limpo_rapido)
        ok, preco, motivo, tipo = mensagem_elegivel(texto)
        if (not ok) and motivo in _MOTIVOS_BLOQUEIO_RAPIDO_SEM_PRECO:
            _tempo_etapa("validacao_preco_dedup_rapido", "BARRADO")
            log.info(
                "[CANAL] %s -> BARRADO: %s (rapido)",
                titulo_hist or username_hist or "canal", motivo,
            )
            return False
        _preco_rapido = preco if not _preco_invalido(preco) else preco_atual_q
        _titulo_norm_rapido = limpar_nome_produto(texto) or texto
        if not _preco_invalido(_preco_rapido):
            _bloq_early, _motivo_early = validar_travas_e_bloqueios(
                texto, _preco_rapido, preco_antigo_q, link=_link_early
            )
            if _bloq_early:
                _tempo_etapa("validacao_preco_dedup_rapido", "BARRADO")
                log.info(
                    "[CANAL] %s -> BARRADO: trava %s (rapido)",
                    titulo_hist or username_hist or "canal", _motivo_early,
                )
                return False
        if texto or _link_early:
            _consulta_early = consultar_dedup_unico(
                _titulo_norm_rapido,
                link=_link_early, preco=_preco_rapido,
                preco_original=preco_antigo_q,
            )
            if not _consulta_early.get("permitido"):
                _tempo_etapa("validacao_preco_dedup_rapido", "BARRADO")
                log.info(
                    "[CANAL] %s -> BARRADO: dedup_persistente_hoje (rapido)",
                    titulo_hist or username_hist or "canal",
                )
                return False
        _tempo_etapa("validacao_preco_dedup_rapido")

        link_prod = ""
        link_envio = ""
        for cand in candidatos_url:
            limpo = _link_telegram_copia_e_cola(cand)
            if limpo:
                link_prod = cand
                link_envio = limpo
                break
        if not link_envio:
            if not candidatos_url:
                _registrar_link_bloqueado(origem, texto[:180], "sem_link_produto")
            _tempo_etapa("resolucao_link", "BARRADO")
            log.info(
                "[CANAL] %s -> BARRADO: sem link valido de loja (%s)",
                titulo_hist or username_hist or "canal", (candidatos_url[:1] or [""])[0],
            )
            return False
        _precisa_resolver_link = False
        try:
            _host_le = _host_url(link_envio)
            _path_le = (urlparse(link_envio).path or "").lower()
            if (
                _host_le.endswith("meli.la")
                or "/social/" in _path_le or _path_le.startswith("/social")
                or "/sec/" in _path_le or _path_le.startswith("/sec")
                or _eh_host_encurtador_loja(_host_le)
                or _eh_link_social_intermediario(link_envio)
            ):
                _precisa_resolver_link = True
        except Exception:
            _precisa_resolver_link = False
        if _precisa_resolver_link:
            _link_resolvido = await asyncio.to_thread(_limpar_link_para_envio, link_envio, origem=origem)
            if not _link_resolvido or not _eh_link_produto_direto(_link_resolvido):
                _tempo_etapa("resolucao_link", "BARRADO")
                log.info("[CANAL] %s -> BARRADO: link_nao_direto", titulo_hist or username_hist or "canal")
                return False
            link_prod = _link_resolvido
            link_envio = _link_resolvido

        if _preco_invalido(preco):
            try:
                preco_pagina = await asyncio.to_thread(_extrair_preco_pagina, link_envio, 3.2)
            except Exception:
                preco_pagina = None
            if preco_pagina is not None and not _preco_invalido(preco_pagina):
                ok_pg, preco_pg, motivo_pg, tipo_pg = avaliar_oferta(
                    texto, preco=preco_pagina, preco_antigo=preco_antigo_q
                )
                ok, preco, motivo, tipo = ok_pg, preco_pg, motivo_pg, tipo_pg
            else:
                ok, preco, motivo, tipo = False, None, "sem_preco_valido", None
        if (not ok) or _preco_invalido(preco):
            _tempo_etapa("resolucao_link", "BARRADO")
            log.info(
                "[CANAL] %s -> BARRADO: %s",
                titulo_hist or username_hist or "canal", motivo or "sem_preco_valido",
            )
            return False
        _tempo_etapa("resolucao_link")

        _t_etapa = time.perf_counter()
        chave = chave_dedup(texto, link_prod or link_envio)
        _bloq_travas, _motivo_travas = validar_travas_e_bloqueios(texto, preco, preco_antigo_q, link=link_envio)
        if _bloq_travas:
            _tempo_etapa("dedup_reserva", "BARRADO")
            log.info("[CANAL] %s -> BARRADO: trava %s", titulo_hist or username_hist or "canal", _motivo_travas)
            log.info("TRAVA v9.4 (Telethon): bloqueado (%s) origem=%s", _motivo_travas, origem)
            return False
        _canonical_final = _gerar_canonical_product_id(texto, link_prod or link_envio)
        if texto or link_prod or link_envio:
            _consulta_final = consultar_dedup_unico(
                limpar_nome_produto(texto) or texto,
                link=link_prod or link_envio, preco=preco,
                preco_original=preco_antigo_q,
            )
            if not _consulta_final.get("permitido"):
                _tempo_etapa("dedup_reserva", "BARRADO")
                log.info("[CANAL] %s -> BARRADO: dedup_persistente_hoje", titulo_hist or username_hist or "canal")
                return False
        _reserva_unica_info = None
        async with _get_produtos_async_lock():
            deve_enviar, preco_anterior_prod, assinatura_prod, reserva_prod = await asyncio.to_thread(
                reservar_envio_produto, texto, preco, link_prod or link_envio
            )
            if not deve_enviar:
                _tempo_etapa("dedup_reserva", "BARRADO")
                log.info("[CANAL] %s -> BARRADO: repetido/bloqueado dedup", titulo_hist or username_hist or "canal")
                return False
            if not assinatura_prod and ja_enviado(chave):
                await asyncio.to_thread(desfazer_reserva_produto, assinatura_prod, reserva_prod)
                _tempo_etapa("dedup_reserva", "BARRADO")
                log.info("[CANAL] %s -> BARRADO: ja enviado", titulo_hist or username_hist or "canal")
                return False
            alerta = formatar_alerta_telegram(
                texto, link_envio, preco, origem, tipo=tipo, cupom=cupom,
                link_cupom=link_cupom if link_cupom != link_envio else None, canal=canal,
                preco_antigo=preco_antigo_q, preco_anterior_produto=preco_anterior_prod,
            )

        _destino_unico = destino_telegram_para(texto)
        _reserva_unica_info = reservar_oferta_dia_unico(
            limpar_nome_produto(texto) or texto, preco,
            link=link_prod or link_envio, canonical_id=_canonical_final,
            chat_id=_destino_unico, origem=origem, canal=canal,
            preco_original=preco_antigo_q,
        )
        if not _reserva_unica_info.get("permitido"):
            await asyncio.to_thread(desfazer_reserva_produto, assinatura_prod, reserva_prod)
            _tempo_etapa("dedup_reserva", "BARRADO")
            log.info("[CANAL] %s -> BARRADO: dedup_persistente_hoje", titulo_hist or username_hist or "canal")
            return False
        _tempo_etapa("dedup_reserva")

        _t_etapa = time.perf_counter()
        foto = foto_bytes
        if foto is None:
            try:
                async with _telethon_io_guard(timeout=4.5) as _ok_foto_tg:
                    if _ok_foto_tg:
                        foto = await _baixar_foto_nativa_telethon(client, msg)
            except Exception as e:
                log.debug("Sem foto no Telegram MTProto: %s", e)
                foto = None
        _tempo_etapa("download_midia")

        _t_etapa = time.perf_counter()
        destino = _destino_unico
        if not await enviar_telegram_async(
            caption=alerta,
            origem=origem,
            foto=foto,
            chat_id=destino,
            msg_date=getattr(msg, "date", None),
            canal=canal,
            titulo=(limpar_nome_produto(texto) or "")[:200],
            link=link_envio,
            preco=preco,
            tipo=tipo,
            _reserva_unica=_reserva_unica_info,
        ):
            cancelar_oferta_dia_unico(_reserva_unica_info)
            await asyncio.to_thread(desfazer_reserva_produto, assinatura_prod, reserva_prod)
            _tempo_etapa("envio_telegram", "BARRADO")
            log.info("[CANAL] %s -> BARRADO: falha envio/foto obrigatoria", titulo_hist or username_hist or "canal")
            return False
        _tempo_etapa("envio_telegram")
        log.info(
            "[TEMPO] msg_id=%s etapa=total ms=%d",
            getattr(msg, "id", None), int((time.perf_counter() - _t_inicio) * 1000),
        )
        return True
    except Exception as e:
        log.error("Erro no processamento de mensagem Telegram: %s", e)
        return False


KABUM_INTERVALO_SEGUNDOS = 240
KABUM_TIMEOUT = 10.0


async def _processar_item_kabum_app(item):
    """v9.0: processa oferta KaBuM pelo mesmo pipeline de travas/dedup do app."""
    try:
        titulo = str(item.get("title") or "").strip()
        if not titulo:
            return False
        try:
            preco = float(item.get("price"))
        except (TypeError, ValueError):
            return False
        try:
            preco_antigo = float(item.get("original_price"))
        except (TypeError, ValueError):
            preco_antigo = None
        link = str(item.get("url") or "").strip() or f"https://www.kabum.com.br/produto/{item.get('codigo')}"
        origem = "KaBuM!"
        canal = "Fonte: KaBuM!"
        ok, preco_aval, motivo, tipo = avaliar_oferta(
            titulo, preco=preco, preco_antigo=preco_antigo, chat_id=None
        )
        if not ok:
            log.debug("Oferta KaBuM descartada (%s): %s", motivo, titulo[:90])
            return False
        link_envio = await asyncio.to_thread(_limpar_link_para_envio, link, origem=origem)
        if not link_envio:
            return False
        texto_chave = f"{titulo} R$ {preco:.2f}"
        bloq_kabum, motivo_kabum = validar_travas_e_bloqueios(titulo, preco_aval, preco_antigo, link=link_envio)
        if bloq_kabum:
            log.info("TRAVA v9.4 (KaBuM): bloqueado (%s) %s", motivo_kabum, titulo[:90])
            return False
        async with _get_produtos_async_lock():
            deve_enviar, preco_anterior_prod, assinatura_prod, reserva_prod = await asyncio.to_thread(
                reservar_envio_produto, texto_chave, preco_aval, link_envio
            )
            if not deve_enviar:
                return False
            alerta = formatar_alerta_telegram(
                titulo, link_envio, preco_aval, origem, tipo=tipo, canal=canal,
                preco_antigo=preco_antigo, preco_anterior_produto=preco_anterior_prod,
            )
        foto = item.get("foto") or item.get("image")
        destino = destino_telegram_para(titulo)
        if not await enviar_telegram_async(
            caption=alerta,
            origem=origem,
            foto=foto,
            chat_id=destino,
            canal=canal,
            titulo=titulo[:200],
            link=link_envio,
            preco=preco_aval,
            tipo=tipo,
        ):
            desfazer_reserva_produto(assinatura_prod, reserva_prod)
            return False
        return True
    except Exception as e:
        log.debug("Erro processando oferta KaBuM: %s", e)
        return False


async def _loop_coletor_kabum_app():
    """v10.6: KaBuM! direto DESLIGADO (sem coleta/API/HTML direto)."""
    log.info("[LOJAS] Coletor KaBuM direto desligado.")
    return


def _executar_ciclo_mercadolivre_app():
    """v10.6: Mercado Livre direto DESLIGADO (sem coleta/API/HTML direto)."""
    return 0, 0


async def _loop_mercadolivre_app():
    """v10.6: loop Mercado Livre direto DESLIGADO (sem coleta/API/HTML direto)."""
    log.info("[LOJAS] Coletor Mercado Livre direto desligado.")
    return


async def _coletar_mensagens_recentes_canais(client, entidades, limite_por_canal=25, janela_segundos=None):
    out = []
    destino_ids = ids_chats_destino_telegram()
    janela = float(janela_segundos) if janela_segundos is not None else float(VARREDURA_MANUAL_JANELA_SEGUNDOS)
    agora = time.time()
    for ent in entidades or []:
        if not _canal_telegram_permitido_para_leitura(ent, destino_ids):
            continue
        try:
            async with _telethon_io_guard(timeout=15) as lock_ok:
                if not lock_ok:
                    continue
                mensagens = []
                async for msg in client.iter_messages(ent, limit=limite_por_canal):
                    mensagens.append(msg)
            for msg in reversed(mensagens):
                texto = _texto_mensagem_telethon(msg)
                if not texto:
                    continue
                if _eh_mensagem_propria_bot(texto):
                    continue
                username = getattr(ent, "username", None)
                titulo = getattr(ent, "title", None) or getattr(ent, "first_name", None) or "canal"
                origem = f"Telegram @{username}" if username else f"Telegram {titulo}"
                canal = f"@{username}" if username else titulo
                if _esta_canal_banido(username, titulo, origem, canal):
                    continue
                data_msg = getattr(msg, "date", None)
                ts_msg = _normalizar_timestamp_msg(data_msg)
                urls_msg = _extrair_urls_mensagem_telethon(msg, texto)
                link = (urls_msg[0] if urls_msg else "") or ""
                if ts_msg is not None:
                    if (agora - ts_msg) > janela:
                        _manter_antiga = False
                        if _dia_br_de_ts(ts_msg) != _hoje_br():
                            _manter_antiga, _pa_scan, _pc_scan = _oferta_antiga_com_queda_historico(
                                texto, None, link=link
                            )
                        if not _manter_antiga:
                            continue
                else:
                    ts_msg = agora
                link_msg = f"https://t.me/{username}/{getattr(msg, 'id', '')}" if username else ""
                link_cupom = extrair_link_cupom(texto)
                if link_cupom and _eh_url_telegram(link_cupom):
                    link_cupom = ""
                foto_msg = None
                if getattr(msg, "photo", None) or getattr(msg, "media", None):
                    try:
                        async with _telethon_io_guard(timeout=4.5) as _ok_foto_scan:
                            if _ok_foto_scan:
                                foto_msg = await _baixar_foto_nativa_telethon(client, msg)
                    except Exception:
                        foto_msg = None
                out.append({
                    "texto": texto,
                    "link": link,
                    "link_msg": link_msg,
                    "link_cupom": link_cupom,
                    "cupom": extrair_cupom(texto),
                    "foto": foto_msg,
                    "origem": origem,
                    "canal": canal,
                    "msg_id": getattr(msg, "id", None),
                    "ts": ts_msg,
                })
                continue
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.warning("Falha lendo mensagens recentes do canal Telegram: %s", e)
    return out


async def _varrer_canais_recentes_uma_vez(client, entidades, limite_por_canal=25, janela_segundos=None, vistas=None):
    enviados = 0
    lidas = 0
    canais_lidos = 0
    destino_ids = ids_chats_destino_telegram()
    agora_ref = time.time()
    for ent in entidades or []:
        if not _canal_telegram_permitido_para_leitura(ent, destino_ids):
            continue
        try:
            async with _telethon_io_guard(timeout=45) as lock_ok:
                if not lock_ok:
                    continue
                mensagens = []
                async for msg in client.iter_messages(ent, limit=limite_por_canal):
                    mensagens.append(msg)
            canais_lidos += 1
            for msg in reversed(mensagens):
                texto = _texto_mensagem_telethon(msg)
                if not texto:
                    continue
                chave_msg = (getattr(ent, "id", None), getattr(msg, "id", None))
                if vistas is not None:
                    if chave_msg in vistas:
                        continue
                if janela_segundos is not None:
                    ts_scan = _normalizar_timestamp_msg(getattr(msg, "date", None))
                    if ts_scan is not None and (agora_ref - ts_scan) > float(janela_segundos):
                        _manter_antiga_scan = False
                        if _dia_br_de_ts(ts_scan) != _hoje_br():
                            _urls_scan = _extrair_urls_mensagem_telethon(msg, texto)
                            _link_scan = _urls_scan[0] if _urls_scan else ""
                            _manter_antiga_scan, _pa_s, _pc_s = _oferta_antiga_com_queda_historico(
                                texto, None, link=_link_scan
                            )
                        if not _manter_antiga_scan:
                            continue
                if vistas is not None:
                    vistas.add(chave_msg)
                lidas += 1
                if await _processar_mensagem_telegram_recebida(client, ent, msg, texto):
                    enviados += 1
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.warning("Erro no varredor ativo de canais Telegram: %s", e)
    log.info("Varredor Telethon: %d canal(is), %d msg lida(s), %d oferta(s) enviada(s).", canais_lidos, lidas, enviados)
    return enviados


async def _loop_reforco_historico_canais(client, entidades):
    """v9.7: reforco leve a cada 60s (4 mensagens por canal), sem competir com a escuta ao vivo."""
    vistas = set()
    while True:
        try:
            await asyncio.sleep(60)
            await _varrer_canais_recentes_uma_vez(
                client, entidades, limite_por_canal=4, janela_segundos=60, vistas=vistas
            )
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.warning("Reforco historico canais falhou: %s", e)


async def loop_varredor_canais_ativos(client, entidades, limite_por_canal=25):
    while True:
        try:
            await _varrer_canais_recentes_uma_vez(client, entidades, limite_por_canal=limite_por_canal)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.error("Varredor ativo de canais falhou: %s", e)
        await asyncio.sleep(CICLO_VARREDURA_SEGUNDOS)


async def watchdog_pesquisa_24h(tarefas, client=None, reiniciadores=None, intervalo=30.0):
    """v9.5: supervisor 24h; reinicia tasks de pesquisa/keepalive/Telethon que cairem."""
    while True:
        try:
            await asyncio.sleep(max(5.0, float(intervalo or 30.0)))
            if client is not None:
                try:
                    conectado = client.is_connected()
                except Exception:
                    conectado = False
                if not conectado:
                    log.warning("[WATCHDOG 24H] Telethon desconectado. Reconectando...")
                    try:
                        await client.connect()
                        if await client.is_user_authorized():
                            async with _telethon_io_guard(timeout=45) as ok_wd:
                                total_dlg = 0
                                if ok_wd:
                                    dlg_wd = await client.get_dialogs(limit=None)
                                    total_dlg = len(dlg_wd or [])
                            log.info("[WATCHDOG 24H] Telethon reconectado (dialogs=%d).", total_dlg)
                        else:
                            log.error("[WATCHDOG 24H] Sessao Telethon nao autorizada apos reconexao.")
                    except Exception as e_wd:
                        log.error("[WATCHDOG 24H] Falha ao reconectar Telethon: %s", e_wd)
            for nome_tarefa, task_ref in list(tarefas.items()):
                try:
                    if task_ref is not None and not task_ref.done():
                        continue
                    if task_ref is not None and task_ref.done() and not task_ref.cancelled():
                        try:
                            exc = task_ref.exception()
                            if exc:
                                log.warning("[WATCHDOG 24H] Task %s caiu: %s", nome_tarefa, exc)
                        except Exception:
                            pass
                    fabrica = (reiniciadores or {}).get(nome_tarefa)
                    if fabrica is None:
                        continue
                    tarefas[nome_tarefa] = asyncio.create_task(
                        fabrica(),
                        name=f"watchdog-24h-{nome_tarefa}",
                    )
                    _metricas_runtime_inc("watchdog_reinicios")
                    with _RUNTIME_METRICS_LOCK:
                        _RUNTIME_METRICS["ultimo_reinicio_watchdog"] = f"{nome_tarefa}: {type(exc).__name__ if 'exc' in locals() and exc else 'done'}"
                    log.warning("[WATCHDOG] reiniciando %s motivo=%s", nome_tarefa, _RUNTIME_METRICS.get("ultimo_reinicio_watchdog"))
                except Exception as e_restart:
                    log.error("[WATCHDOG 24H] Falha reiniciando task %s: %s", nome_tarefa, e_restart)
        except asyncio.CancelledError:
            raise
        except Exception as e_wdg:
            log.error("[WATCHDOG 24H] Erro no supervisor: %s", e_wdg)


async def motor_telegram():
    global _TELETHON_IO_LOCK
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
        tarefas = {}
        task_watchdog = None
        try:
            with _TELETHON_IO_LOCK_CRIACAO:
                _TELETHON_IO_LOCK = asyncio.Lock()
            client = TelegramClient(StringSession(session_str), api_id_int, api_hash)
            await client.connect()
            if not await client.is_user_authorized():
                log.error("TELETHON_SESSION invalida/expirada. Gere uma nova com gerar_sessao.py.")
                await client.disconnect()
                return
            log.info("Telethon conectado e autorizado (is_user_authorized=True).")

            # v9.6: forca get_dialogs(limit=150) logo apos conectar para registrar
            # todos os canais ativos na memoria do Telethon.
            try:
                _dialogs150 = await asyncio.wait_for(client.get_dialogs(limit=150), timeout=30)
                log.info("Telethon get_dialogs(limit=150) carregou %d dialogo(s).", len(_dialogs150 or []))
            except Exception as e_d150:
                log.warning("Falha no get_dialogs(limit=150) inicial: %s", e_d150)

            try:
                dialogs = await _obter_todos_dialogs_telethon(client, timeout=60)
                log.info(
                    "Telethon get_dialogs(limit=None, folders=0+1) carregou %d dialogo(s) (inclui silenciados/arquivados).",
                    len(dialogs),
                )
            except Exception as e_dlg:
                log.warning("Falha no get_dialogs() inicial: %s", e_dlg)

            entidades = await descobrir_canais_telegram(client)
            if not entidades:
                log.warning("Nenhum canal Telegram descoberto. Usando fallback de dialogs/canais do config.")
                entidades = await resolver_canais(client, CONFIG.get("canais_telegram", []))
                if entidades:
                    log.info("Fallback config: monitorando %d canal(is).", len(entidades))
            else:
                log.info("Monitoramento ao vivo ativo em %d canal(is)/grupo(s) descobertos.", len(entidades))

            # v9.7: registra os canais na memoria do Telethon e le apenas o reforco leve:
            # ultimas 4 mensagens de cada canal dentro de 60 segundos.
            try:
                _registrar_runtime_telethon(asyncio.get_running_loop(), client, entidades)
            except Exception as e_rt:
                log.warning("Falha registrando runtime Telethon no boot: %s", e_rt)
            if entidades:
                try:
                    _envio_imediato = await _varrer_canais_recentes_uma_vez(
                        client, entidades, limite_por_canal=4, janela_segundos=60, vistas=set()
                    )
                    log.info(
                        "Leitura imediata pos-conexao: ultimas 4 msg (janela 60s) de %d canal(is) -> %d oferta(s) enviada(s).",
                        len(entidades), int(_envio_imediato or 0),
                    )
                except Exception as e_scan4:
                    log.warning("Falha na leitura imediata das ultimas 4 msg: %s", e_scan4)

            destino_ids = ids_chats_destino_telegram()

            # Hidratar dedup persistente do grupo de destino ANTES de registrar handler
            for cid_alvo in sorted(ids_chats_destino_telegram()):
                try:
                    _hidratar_sent_catalog_do_telegram(str(cid_alvo), limite=30, forcar=True)
                except Exception as e:
                    log.debug("Hidratacao inicial dedup falhou (%s): %s", cid_alvo, e)

            _CHAT_CACHE_TG = {}
            _CHAT_CACHE_TTL_S = 1800.0
            _CHAT_CACHE_MAX = 512

            async def _obter_chat_em_cache(ev):
                cid_cache = getattr(ev, "chat_id", None)
                if cid_cache is None:
                    return await ev.get_chat()
                agora = time.monotonic()
                item = _CHAT_CACHE_TG.get(cid_cache)
                if item is not None and (agora - item[1]) < _CHAT_CACHE_TTL_S:
                    return item[0]
                chat = await ev.get_chat()
                _CHAT_CACHE_TG[cid_cache] = (chat, agora)
                if len(_CHAT_CACHE_TG) > _CHAT_CACHE_MAX:
                    cutoff = agora - _CHAT_CACHE_TTL_S
                    for chave_cache, valor_cache in list(_CHAT_CACHE_TG.items()):
                        if valor_cache[1] < cutoff:
                            _CHAT_CACHE_TG.pop(chave_cache, None)
                return chat

            async def _processar_evento_ao_vivo(event):
                try:
                    if getattr(event, "out", False):
                        return
                    msg = event.message
                    texto = (msg.message or msg.raw_text or "").strip()
                    if not texto:
                        texto = str(getattr(msg, "caption", "") or "").strip()
                    if not texto:
                        try:
                            action = getattr(msg, "action", None)
                            if action is not None and type(action).__name__ in (
                                "MessageActionPinMessage", "MessageActionUnpinMessage",
                            ):
                                chat_svc = await _obter_chat_em_cache(event)
                                cid_svc = getattr(chat_svc, "id", None)
                                if cid_svc is not None and chat_id_esta_em_destinos(
                                    cid_svc, ids_chats_destino_telegram()
                                ):
                                    await client.delete_messages(chat_svc, [msg.id])
                                    log.info("[CANAL] mensagem de servico de fixacao removida do grupo.")
                        except Exception as e_svc:
                            log.debug("Falha removendo mensagem de servico de fixacao: %s", e_svc)
                        return
                    if _eh_mensagem_propria_bot(texto):
                        return
                    chat_ev = await _obter_chat_em_cache(event)
                    tipo_chat = type(chat_ev).__name__
                    username_ev = getattr(chat_ev, "username", None)
                    titulo_ev = getattr(chat_ev, "title", None) or getattr(chat_ev, "first_name", None) or "canal"
                    if tipo_chat == "User" or getattr(chat_ev, "bot", False):
                        log.debug("[CANAL] %s -> BARRADO: chat privado/bot", titulo_ev)
                        return
                    origem_ev = f"Telegram @{username_ev}" if username_ev else f"Telegram {titulo_ev}"
                    if _esta_canal_banido(username_ev, titulo_ev, origem_ev):
                        log.info("[CANAL] %s -> BARRADO: canal banido", titulo_ev)
                        return
                    if _nome_eh_destino_bot(username_ev, titulo_ev):
                        log.info("[CANAL] %s -> BARRADO: grupo de destino", titulo_ev)
                        return
                    if not _canal_telegram_permitido_para_leitura(chat_ev):
                        log.info("[CANAL] %s -> BARRADO: canal nao permitido", titulo_ev)
                        return
                    enviado = await _processar_mensagem_telegram_recebida(client, chat_ev, msg, texto)
                    if enviado:
                        log.info("[CANAL] %s -> ENVIADO", titulo_ev)
                    else:
                        log.info("[CANAL] %s -> BARRADO", titulo_ev)
                except Exception as e:
                    log.error("Erro no processamento de evento Telegram: %s", e)

            _tarefas_eventos_tg = set()

            async def _executar_evento_ao_vivo_com_semaforo(ev):
                async with SEMAFORO_TELETHON:
                    await _processar_evento_ao_vivo(ev)

            @client.on(events.NewMessage(incoming=True))
            async def handler(event):
                # v10.6: escuta ao vivo com SEMAFORO_TELETHON (max 8) em task propria.
                try:
                    _tarefa_evento = asyncio.create_task(_executar_evento_ao_vivo_com_semaforo(event))
                    _tarefas_eventos_tg.add(_tarefa_evento)
                    _tarefa_evento.add_done_callback(_tarefas_eventos_tg.discard)
                except Exception as e_task:
                    log.error("Erro agendando evento Telegram: %s", e_task)

            async def _loop_automatico_unificado_30s():
                while True:
                    try:
                        await asyncio.sleep(30)
                        await asyncio.to_thread(_executar_varredura_unificada_automatica)
                        gc.collect()
                    except asyncio.CancelledError:
                        raise
                    except Exception as e_scan:
                        log.warning("Erro no ciclo automatico unificado 30s (isolado): %s", e_scan)
                        gc.collect()

            reiniciadores = {
                "scanner": lambda: _loop_automatico_unificado_30s(),
                "reforco": lambda: _loop_reforco_historico_canais(client, entidades),
                "keepalive": lambda: _loop_keepalive_render(),
            }

            tarefas["scanner"] = asyncio.create_task(
                _loop_automatico_unificado_30s(),
                name="ciclo-auto-unificado-30s",
            )
            tarefas["reforco"] = asyncio.create_task(
                _loop_reforco_historico_canais(client, entidades),
                name="reforco-historico-60s",
            )
            tarefas["keepalive"] = asyncio.create_task(
                _loop_keepalive_render(),
                name="keepalive-render-async",
            )
            task_watchdog = asyncio.create_task(
                watchdog_pesquisa_24h(
                    tarefas,
                    client=client,
                    reiniciadores=reiniciadores,
                    intervalo=30,
                ),
                name="watchdog-pesquisa-24h",
            )
            _registrar_runtime_telethon(asyncio.get_running_loop(), client, entidades)
            _definir_status_telethon("conectado")
            log.info(
                "Motor Telegram MTProto ATIVO (escuta ao vivo com SEMAFORO_TELETHON=8) + ciclo automatico 30s (6 agregadores com SEMAFORO_SCRAPERS=4) + reforco historico 60s/4 msgs + watchdog + keep-alive. 5 lojas diretas desligadas."
            )
            await client.run_until_disconnected()
        except asyncio.CancelledError:
            _definir_status_telethon("reconectando")
            raise
        except Exception as e:
            _definir_status_telethon("reconectando")
            log.error("Motor Telegram MTProto caiu: %s. Reconectando automaticamente em 3s...", e)
            await asyncio.sleep(3)
        finally:
            for task_ref in list(tarefas.values()):
                try:
                    if task_ref:
                        task_ref.cancel()
                        await task_ref
                except Exception:
                    pass
            try:
                if task_watchdog:
                    task_watchdog.cancel()
                    await task_watchdog
            except Exception:
                pass
            try:
                if client:
                    await client.disconnect()
            except Exception:
                pass
            _limpar_runtime_telethon(client)
            with _TELETHON_IO_LOCK_CRIACAO:
                _TELETHON_IO_LOCK = None


# --------------------- MOTOR 2: BUSCA PARALELA (Pelando + Promobit) ---------------------

PORTAL_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
    "Accept-Language": "pt-BR,pt;q=0.9,en-US;q=0.8,en;q=0.7",
    "Cache-Control": "no-cache",
    "Pragma": "no-cache",
    "Connection": "keep-alive",
    "Upgrade-Insecure-Requests": "1",
    "sec-ch-ua": '"Chromium";v="124", "Google Chrome";v="124", "Not-A.Brand";v="99"',
    "sec-ch-ua-mobile": "?0",
    "sec-ch-ua-platform": '"Windows"',
    "Sec-Fetch-Dest": "document",
    "Sec-Fetch-Mode": "navigate",
    "Sec-Fetch-Site": "none",
    "Sec-Fetch-User": "?1",
}


def _headers_portal_chrome(referer="", accept=""):
    headers = dict(PORTAL_HEADERS)
    if referer:
        headers["Referer"] = str(referer)
    if accept:
        headers["Accept"] = str(accept)
    return headers


DOMINIOS_IGNORADOS_OFERTA = {
    "pelando.com.br", "promobit.com.br", "promoby.me", "gatry.com",
    "whatsapp.com", "wa.me", "telegram.me", "t.me", "telesco.pe", "telegram.dog",
    "telegram.org", "facebook.com", "instagram.com", "twitter.com", "x.com",
    "youtube.com", "tiktok.com", "linkedin.com", "pinterest.com",
    "google.com", "play.google.com", "apps.apple.com", "gstatic.com",
    "cloudflare.com", "doubleclick.net", "google-analytics.com",
    "promoninja.com", "promoninja.com.ar", "ideas.userback.io",
    "melhorplano.net", "linksynergy.com", "supix.promobit.com.br", "awin1.com", "admitad.com",
}
HOSTS_AGREGADORES_OFERTA = {
    "gatry.com", "pelando.com.br", "promobit.com.br", "promoby.me",
    "pelando.com", "promobit.com", "hardmob.com.br",
}
HOSTS_TELEGRAM_BLOQUEADOS = {"t.me", "telegram.me", "telegram.dog", "telesco.pe", "telegram.org"}
HOSTS_SOCIAIS_BLOQUEADOS = HOSTS_TELEGRAM_BLOQUEADOS | {
    "whatsapp.com", "wa.me", "facebook.com", "instagram.com", "twitter.com",
    "x.com", "youtube.com", "tiktok.com", "linkedin.com", "pinterest.com",
}
HOSTS_ENCURTADORES_LOJA = {
    "amzlink.to", "amzn.to", "amzn.xetlinks.com", "xetlinks.com", "meli.la",
    "bit.ly", "t.co", "tinyurl.com", "encurtador.com.br", "encurtos.com",
    "encurta.link", "encurta.ai", "encurta.net", "cutt.ly", "ofertou.ai",
    "linktr.ee", "shope.ee", "s.shopee.com.br",
    "divulgador.magalu.com", "link.amazon", "a.co", "amzn.com",
}
_RESOLUCAO_LINK_CACHE = {}
_RESOLUCAO_LINK_CACHE_LOCK = threading.Lock()
_ML_VALIDACAO_CACHE = {}
_ML_VALIDACAO_CACHE_LOCK = threading.Lock()
_ML_VALIDACAO_TTL_SEGUNDOS = 3600
_RESOLUCAO_LINK_TTL = 1200.0
_RESOLUCAO_LINK_ERRO_TTL = 1200.0
_TITULO_LINK_CACHE = {}
_TITULO_LINK_CACHE_LOCK = threading.Lock()
_TITULO_LINK_TTL = 600.0
_RESOLUCAO_PORTAL_CACHE = {}
_RESOLUCAO_PORTAL_CACHE_LOCK = threading.Lock()
_RESOLUCAO_PORTAL_TTL = 600.0
_VALIDACAO_ONLINE_CACHE = {}
_VALIDACAO_ONLINE_CACHE_LOCK = threading.Lock()
_VALIDACAO_ONLINE_TTL = 600.0
_IMAGEM_OG_CACHE = {}
_IMAGEM_OG_CACHE_LOCK = threading.Lock()
_IMAGEM_OG_TTL = 600.0
_IMAGEM_ML_CACHE = {}
_IMAGEM_ML_CACHE_LOCK = threading.Lock()
_IMAGEM_ML_TTL = 600.0
_FOTO_FALHA_CACHE = {}
_FOTO_FALHA_CACHE_LOCK = threading.Lock()
_FOTO_FALHA_TTL = 900.0
_ITEM_FALHA_CACHE = {}
_ITEM_FALHA_CACHE_LOCK = threading.Lock()
_ITEM_FALHA_TTL = 900.0
_ITEM_FALHA_MAX = 2000


def _chaves_falha_item(link="", titulo="", texto=""):
    chaves = []
    try:
        link_limpo = url_limpa_dedup(link) if link else ""
    except Exception:
        link_limpo = ""
    if link_limpo:
        chaves.append("link:" + link_limpo)
    base = str(titulo or "").strip() or str(texto or "")
    if base:
        try:
            titulo_norm = normalizar_titulo_dedup(base)[:160]
        except Exception:
            titulo_norm = ""
        if titulo_norm:
            chaves.append("titulo:" + titulo_norm)
    return chaves


def _registrar_falha_item(motivo, link="", titulo="", texto=""):
    try:
        chaves = _chaves_falha_item(link=link, titulo=titulo, texto=texto)
        if not chaves:
            return
        agora = time.time()
        with _ITEM_FALHA_CACHE_LOCK:
            if len(_ITEM_FALHA_CACHE) >= _ITEM_FALHA_MAX:
                for k in sorted(
                    _ITEM_FALHA_CACHE, key=lambda x: _ITEM_FALHA_CACHE[x][0]
                )[:_ITEM_FALHA_MAX // 4]:
                    _ITEM_FALHA_CACHE.pop(k, None)
            for chave in chaves:
                _ITEM_FALHA_CACHE[chave] = (agora, str(motivo or ""))
    except Exception:
        pass


def _item_falha_recente(link="", titulo="", texto=""):
    try:
        chaves = _chaves_falha_item(link=link, titulo=titulo, texto=texto)
        if not chaves:
            return False
        agora = time.time()
        with _ITEM_FALHA_CACHE_LOCK:
            for chave in chaves:
                item = _ITEM_FALHA_CACHE.get(chave)
                if not item:
                    continue
                ts, _motivo = item
                if agora - float(ts or 0) <= _ITEM_FALHA_TTL:
                    return True
                _ITEM_FALHA_CACHE.pop(chave, None)
        return False
    except Exception:
        return False


def _host_em_lista(host, dominios):
    h = (host or "").lower()
    for d in dominios:
        if h == d or h.endswith("." + d):
            return True
    return False


def _eh_host_agregador_ou_social(host):
    return _host_em_lista(host, HOSTS_AGREGADORES_OFERTA | HOSTS_SOCIAIS_BLOQUEADOS)


def _eh_host_encurtador_loja(host):
    h = (host or "").lower()
    if not h:
        return False
    if _host_em_lista(h, HOSTS_ENCURTADORES_LOJA):
        return True
    if h.endswith((".to", ".la", ".ee")) or h.startswith("s.click."):
        return True
    return h.endswith(".xetlinks.com") or h.endswith(".meli.la")


def _eh_url_telegram(url):
    host = _host_url(url)
    return bool(host and _host_em_lista(host, HOSTS_TELEGRAM_BLOQUEADOS))


def _extrair_urls_externas_texto(texto):
    urls = []
    for m in re.finditer(r"https?://[^\s)>\"]+", str(texto or "")):
        u = m.group(0).rstrip(".,;)")
        if not u.startswith(("http://", "https://")):
            continue
        if _eh_url_telegram(u):
            continue
        if u not in urls:
            urls.append(u)
    return urls
EXTENSOES_IGNORADAS_OFERTA = (
    ".png", ".jpg", ".jpeg", ".gif", ".webp", ".svg", ".ico",
    ".css", ".js", ".woff", ".woff2", ".ttf",
)
CUPONS_GENERICOS = {
    "CUPOM", "CUPONS", "COPIAR", "COPIE", "COLE", "VER", "PEGAR", "PEGUE",
    "CODIGO", "CODE", "COUPON", "COUPONCODE", "CUPOMCODE", "DESCONTO",
    "PROMO", "PROMOCAO", "OFERTA", "OFERTAS", "GRATIS", "CLIQUE", "LINK",
    "ATIVAR", "USAR", "USE", "APLICAR", "APLIQUE", "RESGATE", "AQUI",
    "ESSE", "ESTE", "NULL", "TRUE", "FALSE", "NENHUM", "INDISPONIVEL",
    "DISPONIVEL", "VALOR", "TOTAL", "PROMOCODE", "CUPOMDESCONTO",
    "HTML", "HTTP", "HTTPS", "JSON",
}


def _host_url(url):
    try:
        host = (urlparse(str(url or "")).netloc or "").lower().split("@")[-1].split(":")[0]
        if host.startswith("www."):
            host = host[4:]
        return host
    except Exception:
        return ""


def _eh_url_aliexpress(url):
    try:
        host = _host_url(url)
    except Exception:
        return False
    if not host:
        return False
    return any(
        host == d or host.endswith("." + d)
        for d in ("aliexpress.com", "pt.aliexpress.com", "s.click.aliexpress.com", "a.aliexpress.com")
    )


def _host_loja_permitida(host):
    host = (host or "").lower().strip()
    if host.startswith("www."):
        host = host[4:]
    if not host:
        return False
    if any(t in host for t in ("shopeemobile", "trackingsdk", "pelando", "promobit", "gatry", "hardmob", "promoby", "encurt", "telegram", "telesco")):
        return False
    if host in {"t.me", "wa.me", "whatsapp.com", "facebook.com", "instagram.com", "bit.ly", "tinyurl.com", "cutt.ly", "linktr.ee", "amzn.to", "meli.la", "shope.ee", "s.shopee.com.br", "divulgador.magalu.com"} or _eh_host_encurtador_loja(host):
        return False
    return any(
        host == d or host.endswith("." + d)
        for d in (
            "amazon.com.br", "amazon.com", "mercadolivre.com.br", "mercadolivre.com",
            "mercadolibre.com", "shopee.com.br", "shopee.com", "kabum.com.br",
            "magazineluiza.com.br", "magazinevoce.com.br", "magalu.com",
            "casasbahia.com.br", "extra.com.br", "pontofrio.com.br", "americanas.com.br",
            "carrefour.com.br", "fastshop.com.br", "terabyteshop.com.br", "pichau.com.br",
            "samsung.com", "lg.com", "dell.com", "lenovo.com", "acer.com", "hp.com",
            "positivo.com.br", "motorola.com.br", "motorola.com", "xiaomi.com", "mi.com",
            "netshoes.com.br", "centauro.com.br", "nike.com.br", "adidas.com.br",
            "renner.com.br", "riachuelo.com.br", "shein.com",
        )
    )


def _dominio_ignorado_oferta(host):
    host = (host or "").lower()
    for d in DOMINIOS_IGNORADOS_OFERTA:
        if host == d or host.endswith("." + d):
            return True
    return False


def _eh_link_redirecionamento_portal(url):
    try:
        host = _host_url(url)
        if not host:
            return False
        if host == "promoby.me" or host.endswith(".promoby.me"):
            return True
        p = urlparse(str(url))
        segmentos = [s for s in (p.path or "").lower().split("/") if s]
        if host.startswith(("dpl.", "click.", "links.", "redirect.", "out.")) and (
            host.endswith("pelando.com.br") or host.endswith("promobit.com.br")
        ):
            return True
        if host.endswith("pelando.com.br") or host.endswith("promobit.com.br"):
            if segmentos and segmentos[0] in {"ir", "out", "go", "r", "redirect", "click", "clickout"}:
                return True
    except Exception:
        pass
    return False


def _eh_url_portal(url):
    host = _host_url(url)
    return bool(host and (host.endswith("pelando.com.br") or host.endswith("promobit.com.br")))


def _eh_link_social_intermediario(url):
    """True para links /social/ do Mercado Livre e hosts social.* equivalentes."""
    try:
        host = _host_url(url)
        if not host:
            return False
        path = (urlparse(str(url)).path or "").lower()
        if path == "/social" or path.startswith("/social/") or "/social/" in path:
            return True
        if path == "/sec" or path.startswith("/sec/") or "/sec/" in path:
            return True
        hosts_ml = ("mercadolivre.com.br", "mercadolivre.com", "mercadolibre.com")
        if any(host == h or host.endswith("." + h) for h in hosts_ml):
            if host.startswith("social."):
                return True
    except Exception:
        pass
    return False


def _eh_host_redirecionador_loja(url):
    try:
        if _eh_link_redirecionamento_portal(url) or _eh_link_social_intermediario(url):
            return True
        host = _host_url(url)
        if not host:
            return False
        if _eh_host_encurtador_loja(host) or host == "promoby.me" or host.endswith(".promoby.me"):
            return True
        return False
    except Exception:
        return False


def _eh_link_produto_direto(url):
    """Valida URL final de produto em loja, rejeitando portal e /social/."""
    try:
        if not url or not str(url).lower().startswith(("http://", "https://")):
            return False
        if _eh_url_portal(url) or _eh_link_redirecionamento_portal(url):
            return False
        if _eh_link_social_intermediario(url):
            return False
        host = _host_url(url)
        if not host or _dominio_ignorado_oferta(host):
            return False
        if not (_host_loja_permitida(host) or host == "eudora.com.br" or host.endswith(".eudora.com.br")):
            return False
        if "shopeemobile" in host or "trackingsdk" in host:
            return False
        if _eh_host_agregador_ou_social(host) or _eh_host_encurtador_loja(host):
            return False
        p = urlparse(str(url))
        path = (p.path or "").lower()
        if not path or path == "/":
            return False
        if any(x in path for x in ("/login", "/cadastro", "/entrar", "/register", "/carrinho", "/cart")):
            return False
        if any(x in path for x in ("/busca", "/search", "/pesquisa", "/categoria", "/categorias")):
            return False
        if host.endswith("mercadolivre.com.br") or host == "mercadolivre.com" or host.endswith(".mercadolivre.com"):
            if host.startswith("produto.") and "mlb" in path:
                return True
            if path.startswith("/p/") or "/p/mlb" in path or path.startswith("/up/"):
                return True
            return re.search(r"/(?:up/)?mlbu?-?\d+", path) is not None
        if host.endswith("amazon.com.br") or host == "amazon.com" or host.endswith(".amazon.com"):
            return re.search(r"/(?:dp|gp/product|gp/aw/d)/[a-z0-9]{10}(?:/|$)", path) is not None
        if host.endswith("shopee.com.br"):
            return bool(re.search(r"/(?:product/\d+/\d+|[^/]+-i\.\d+\.\d+)", path))
        if host.endswith("magazineluiza.com.br"):
            return path.startswith("/p/") or "/produto/" in path or "/p/" in path
        if host.endswith("kabum.com.br"):
            return "/produto/" in path
        if host.endswith("terabyteshop.com.br"):
            return "/produto/" in path
        return bool(path.strip("/"))
    except Exception:
        return False


def _eh_url_mercadolivre(url):
    host = _host_url(url)
    return bool(
        host
        and (
            host == "mercadolivre.com.br"
            or host.endswith(".mercadolivre.com.br")
            or host == "mercadolivre.com"
            or host.endswith(".mercadolivre.com")
            or host == "mercadolibre.com"
            or host.endswith(".mercadolibre.com")
        )
    )


def _mercadolivre_link_quebrado(url, timeout=1.5):
    """v10.8: HTML do ML com HTTP 404 ou 'Parece que esta pagina nao existe' => pagina_indisponivel_404.
    HTTP 403 / anti-bot / timeout da API NUNCA descartam a oferta.
    """
    if not _eh_url_mercadolivre(url):
        return False
    chave = url_limpa_dedup(url) or str(url)
    agora = time.time()
    with _ML_VALIDACAO_CACHE_LOCK:
        item = _ML_VALIDACAO_CACHE.get(chave)
    if item and agora - float(item[0] or 0) <= _ML_VALIDACAO_TTL_SEGUNDOS:
        return bool(item[1])
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
        "Accept": "text/html,application/xhtml+xml,application/json;q=0.9,*/*;q=0.8",
        "Accept-Language": "pt-BR,pt;q=0.9,en;q=0.8",
    }
    resultado = False
    try:
        r = requests.get(str(url), timeout=timeout, allow_redirects=True, headers=headers)
        status = int(getattr(r, "status_code", 0) or 0)
        if status in (404, 410):
            resultado = True
        elif status == 200:
            texto_norm = _normalizar_para_termos_so_bug(getattr(r, "text", "") or "")[:200000]
            if (
                "parece que esta pagina nao existe" in texto_norm
                or "pagina nao existe" in texto_norm
                or "pagina nao encontrada" in texto_norm
                or "nao encontramos a pagina" in texto_norm
            ):
                resultado = True
        # 403, 429, 5xx, timeout ou anti-bot: NUNCA descarta a oferta
    except Exception:
        resultado = False
    with _ML_VALIDACAO_CACHE_LOCK:
        if len(_ML_VALIDACAO_CACHE) > 2000:
            for k in sorted(_ML_VALIDACAO_CACHE, key=lambda x: _ML_VALIDACAO_CACHE[x][0])[:400]:
                _ML_VALIDACAO_CACHE.pop(k, None)
        _ML_VALIDACAO_CACHE[chave] = (agora, bool(resultado))
    return bool(resultado)


def _urls_do_next_data(html_texto):
    """Extrai URLs de produto de dentro do JSON __NEXT_DATA__ do Pelando."""
    urls = []
    try:
        m = re.search(
            r'<script[^>]+id=["\']__NEXT_DATA__["\'][^>]*>(.*?)</script>',
            html_texto or "",
            re.IGNORECASE | re.DOTALL,
        )
        if not m:
            return urls
        dados = json.loads(html.unescape(m.group(1)).strip())
    except Exception:
        return urls

    chaves_url = ("url", "link", "href", "redirect", "store", "offer", "destination", "clickout")

    def visitar(obj):
        if len(urls) >= 500:
            return
        if isinstance(obj, dict):
            for k, v in obj.items():
                kl = str(k).lower()
                if isinstance(v, str):
                    if any(t in kl for t in chaves_url):
                        u = _desescapar_url_json(v)
                        if u.startswith(("http://", "https://", "//", "/")):
                            urls.append(u)
                else:
                    visitar(v)
        elif isinstance(obj, list):
            for v in obj:
                visitar(v)
        elif isinstance(obj, str):
            u = _desescapar_url_json(obj)
            if u.startswith(("http://", "https://")):
                urls.append(u)

    visitar(dados)
    return urls


def _desescapar_url_json(valor):
    v = str(valor or "").strip()
    if not v:
        return ""
    v = v.replace("\\/", "/").replace("\\u0026", "&").replace("\\u002F", "/").replace("\\u002f", "/")
    v = re.sub(r"\\u([0-9a-fA-F]{4})", lambda m: chr(int(m.group(1), 16)), v)
    return html.unescape(v).strip()


def _url_candidata_loja(url, base_url=""):
    url = _desescapar_url_json(url)
    if not url:
        return ""
    if url.startswith("//"):
        url = "https:" + url
    elif url.startswith("/"):
        try:
            url = urljoin(base_url or "", url)
        except Exception:
            return ""
    if not url.lower().startswith(("http://", "https://")):
        return ""
    host = _host_url(url)
    if not host:
        return ""
    path = (urlparse(url).path or "").lower()
    if path.endswith(EXTENSOES_IGNORADAS_OFERTA):
        return ""
    if _eh_link_social_intermediario(url):
        return ""
    if _eh_link_redirecionamento_portal(url):
        return url
    if _dominio_ignorado_oferta(host):
        return ""
    if any(x in path for x in ("/login", "/cadastro", "/entrar", "/register")):
        return ""
    return url


def _validar_codigo_cupom(valor):
    if valor is None:
        return ""
    code = str(valor).strip().strip("\"'`")
    if not code or " " in code or "\n" in code or "\t" in code:
        return ""
    if not (4 <= len(code) <= 20):
        return ""
    if not re.fullmatch(r"[A-Za-z0-9]+", code):
        return ""
    up = code.upper()
    if up in CUPONS_GENERICOS or up.isdigit():
        return ""
    if not any(ch.isalpha() for ch in up):
        return ""
    return up


def _extrair_cupom_pagina(html_texto, soup=None):
    texto = html.unescape(html_texto or "")
    padroes = [
        r'"(?:couponCode|coupon_code|coupon|cupomCode|cupom_code|cupom)"\s*:\s*\[\s*\d+\s*,\s*"([^"]{2,40})"',
        r'"(?:couponCode|coupon_code|coupon|cupomCode|cupom_code|cupom)"\s*:\s*"([^"]{2,40})"',
        r'(?i)\b(?:couponCode|coupon_code|coupon|cupomCode|cupom_code|cupom)\b\s*[:=]\s*["\']([^"\']{2,40})["\']',
    ]
    for pat in padroes:
        for m in re.finditer(pat, texto):
            cand = _validar_codigo_cupom(m.group(1))
            if cand:
                return cand
    if soup is not None:
        for el in soup.find_all(True):
            attrs = getattr(el, "attrs", None) or {}
            for k, v in attrs.items():
                kl = str(k).lower()
                if "coupon" not in kl and "cupom" not in kl:
                    continue
                vals = v if isinstance(v, (list, tuple)) else [v]
                for val in vals:
                    cand = _validar_codigo_cupom(val)
                    if cand:
                        return cand
        for el in soup.find_all(True):
            ident = " ".join(
                list(el.get("class") or [])
                + [str(el.get("id") or ""), str(el.get("name") or "")]
            ).lower()
            if "coupon" not in ident and "cupom" not in ident:
                continue
            tem_marca_codigo = any(
                x in ident for x in ("code", "codigo", "copy", "copiar", "clipboard")
            )
            data_copy = (
                el.get("data-clipboard-text")
                or el.get("data-copy")
                or el.get("data-code")
            )
            if not tem_marca_codigo and not data_copy:
                continue
            for attr in ("data-clipboard-text", "data-code", "data-copy", "data-text", "value"):
                val = el.get(attr)
                if val:
                    cand = _validar_codigo_cupom(val)
                    if cand:
                        return cand
            if tem_marca_codigo:
                for code_el in el.find_all(["code", "span", "strong", "b"]):
                    cand = _validar_codigo_cupom(code_el.get_text(" ", strip=True))
                    if cand:
                        return cand
        texto_visivel = soup.get_text(" ", strip=True)
        for m in re.finditer(
            r"(?i)\b(?:cupom|c[oó]digo)\s*(?:de\s+desconto)?\s*[:\-]?\s*([A-Za-z0-9]{4,20})\b",
            texto_visivel,
        ):
            cand = _validar_codigo_cupom(m.group(1))
            if cand:
                return cand
    return ""


def _extrair_candidatos_url_pagina(html_texto, soup, base_url):
    prioritarios = []
    secundarios = []

    def adicionar(destino, url, prioridade=False):
        u = _url_candidata_loja(url, base_url)
        if not u:
            return
        alvo = prioritarios if prioridade else secundarios
        if u not in alvo and u not in prioritarios:
            alvo.append(u)

    if soup is not None:
        for a in soup.find_all("a", href=True):
            href = a.get("href") or ""
            txt = normalizar(a.get_text(" ", strip=True))
            attrs = getattr(a, "attrs", None) or {}
            marcas = " ".join(str(k).lower() for k in attrs.keys())
            eh_cta = (
                "clickout" in marcas
                or "redirect" in marcas
                or any(t in txt for t in (
                    "ir para loja", "ir a loja", "ir para produto", "ir para o produto",
                    "ver produto", "ver oferta", "abrir oferta", "acessar produto",
                    "acessar oferta", "ver promo", "comprar agora", "comprar", "aproveitar",
                ))
            )
            adicionar("a", href, prioridade=eh_cta)
        for el in soup.find_all(True):
            for attr in (
                "data-href", "data-url", "data-redirect-url", "data-offer-url",
                "data-store-url", "data-link", "data-destination-url", "data-clickout-url",
            ):
                val = el.get(attr)
                if val:
                    adicionar("attr", val, prioridade=True)

    texto = html.unescape(html_texto or "")
    for url_next in _urls_do_next_data(html_texto):
        adicionar("next_data", url_next, prioridade=True)

    chaves_prioritarias = (
        "storeUrl", "offerUrl", "redirectUrl", "destinationUrl",
        "store_url", "offer_url", "redirect_url", "destination_url",
    )
    for chave in chaves_prioritarias:
        for m in re.finditer(rf'"{chave}"\s*:\s*(?:\[\s*\d+\s*,\s*)?"([^"]+)"', texto):
            adicionar("json", _desescapar_url_json(m.group(1)), prioridade=True)
    for m in re.finditer(r'"url"\s*:\s*(?:\[\s*\d+\s*,\s*)?"([^"]+)"', texto):
        adicionar("json-url", _desescapar_url_json(m.group(1)), prioridade=False)

    todos = prioritarios + secundarios
    diretos = [u for u in todos if _eh_link_produto_direto(u)]
    redirects = [u for u in todos if _eh_link_redirecionamento_portal(u) and u not in diretos]
    outros = [u for u in todos if u not in diretos and u not in redirects]
    return diretos + redirects + outros


def _url_do_token_redirect(url):
    try:
        import base64

        p = urlparse(str(url or ""))
        m = re.search(r"/(?:r|ir|out|go)/([A-Za-z0-9_\-\.]+)", p.path or "")
        if not m:
            return ""
        token = m.group(1)
        if token.count(".") < 2:
            return ""
        payload_b64 = token.split(".")[1]
        payload_b64 += "=" * (-len(payload_b64) % 4)
        raw = base64.urlsafe_b64decode(payload_b64.encode("ascii"))
        data = json.loads(raw.decode("utf-8", errors="ignore"))
        if isinstance(data, dict):
            for k in ("url", "storeUrl", "offerUrl", "redirectUrl", "destinationUrl"):
                v = data.get(k)
                if isinstance(v, str) and v.startswith(("http://", "https://")):
                    return v
    except Exception:
        pass
    return ""


def _url_absoluta_simples(url, base_url=""):
    u = _desescapar_url_json(url)
    if not u:
        return ""
    if u.startswith("//"):
        u = "https:" + u
    elif u.startswith("/"):
        try:
            u = urljoin(base_url or "", u)
        except Exception:
            return ""
    if not u.lower().startswith(("http://", "https://")):
        return ""
    return u


def _extrair_url_direta_de_social(url_social, session, timeout=5):
    """Tenta resolver um intermediario /social/ ate a URL direta do produto."""
    if not url_social or not _eh_link_social_intermediario(url_social):
        return ""
    try:
        for _, v in parse_qsl(urlparse(str(url_social)).query, keep_blank_values=True):
            cand = _url_absoluta_simples(v)
            if cand and _eh_link_produto_direto(cand):
                return normalizar_link_produto(cand)
    except Exception:
        pass
    try:
        r = session.get(
            url_social,
            headers=PORTAL_HEADERS,
            timeout=timeout,
            allow_redirects=True,
        )
        final = getattr(r, "url", "") or ""
        html_social = getattr(r, "text", "") or ""
        try:
            r.close()
        except Exception:
            pass
        if _eh_link_produto_direto(final):
            return normalizar_link_produto(final)
        if html_social:
            base_social = final or url_social
            soup_social = BeautifulSoup(html_social, "html.parser")
            for a_social in soup_social.find_all("a", href=True):
                txt_social = normalizar(a_social.get_text(" ", strip=True))
                if any(t in txt_social for t in ("ir para produto", "ir para o produto", "ver produto", "comprar agora", "acessar produto")):
                    cand_cta = _url_absoluta_simples(a_social.get("href") or "", base_social)
                    if cand_cta and _eh_link_produto_direto(cand_cta):
                        return normalizar_link_produto(cand_cta)
            ml_id_social = _extrair_ml_id_de_texto(html_social) or _extrair_ml_id_de_texto(final)
            cand_ml_social = _extrair_url_ml_real_de_html(html_social, base_social, ml_id_social)
            if cand_ml_social and _eh_link_produto_direto(cand_ml_social):
                return normalizar_link_produto(cand_ml_social)
            for cand in _extrair_candidatos_url_pagina(html_social, soup_social, base_social):
                if _eh_link_produto_direto(cand):
                    return normalizar_link_produto(cand)
            for meta in soup_social.find_all("meta"):
                conteudo = _url_absoluta_simples(meta.get("content") or "", base_social)
                if conteudo and _eh_link_produto_direto(conteudo):
                    return normalizar_link_produto(conteudo)
    except Exception as e:
        log.debug("Falha ao resolver link social %s: %s", url_social, e)
    return ""


def _urls_diretas_de_html_redirect(html_redirect, base_url="", session=None, timeout=5):
    if not html_redirect:
        return ""
    try:
        texto = html.unescape(str(html_redirect))
    except Exception:
        texto = str(html_redirect)
    urls = []
    for m in re.finditer(r'https?://[^\s"\'<>\\]+', texto):
        u = _url_absoluta_simples(m.group(0).rstrip(".,;)]}\"'"), base_url)
        if u and u not in urls:
            urls.append(u)
    for cand in urls:
        if _eh_link_produto_direto(cand):
            return normalizar_link_produto(cand)
    for cand in urls:
        if cand == base_url:
            continue
        if _eh_host_redirecionador_loja(cand) and session is not None:
            try:
                r2 = session.get(cand, headers=PORTAL_HEADERS, timeout=timeout, allow_redirects=True)
                final2 = getattr(r2, "url", "") or ""
                corpo2 = _texto_html_resposta_v6(r2) if getattr(r2, "status_code", 0) == 200 else ""
                try:
                    r2.close()
                except Exception:
                    pass
                if _eh_link_produto_direto(final2):
                    return normalizar_link_produto(final2)
                if _eh_link_social_intermediario(final2):
                    direto_social = _extrair_url_direta_de_social(final2, session, timeout=timeout)
                    if direto_social:
                        return direto_social
                achou = _urls_diretas_de_html_redirect(corpo2, final2 or cand, None, timeout=timeout)
                if achou:
                    return achou
            except Exception:
                continue
    return ""


def _resolver_url_loja(candidato, session, timeout=2.0):
    if _eh_host_redirecionador_loja(candidato):
        final = ""
        html_redirect = ""
        try:
            r = session.get(
                candidato,
                headers=PORTAL_HEADERS,
                timeout=_timeout_http(timeout),
                allow_redirects=True,
                stream=True,
            )
            final = getattr(r, "url", "") or ""
            try:
                if final and (_eh_link_redirecionamento_portal(final) or _eh_host_redirecionador_loja(final)):
                    content = getattr(r, "content", None)
                    if content:
                        html_redirect = content.decode("utf-8", errors="replace")
                    else:
                        html_redirect = getattr(r, "text", "") or ""
            except Exception:
                html_redirect = ""
            try:
                r.close()
            except Exception:
                pass
        except Exception:
            final = ""
        if final and _eh_link_produto_direto(final):
            return normalizar_link_produto(final)
        if final and _eh_link_social_intermediario(final):
            direto_social = _extrair_url_direta_de_social(final, session, timeout=timeout)
            if direto_social:
                return direto_social
        if html_redirect:
            achou = _urls_diretas_de_html_redirect(html_redirect, final or candidato, session, timeout=timeout)
            if achou:
                return achou
        url_token = _url_do_token_redirect(candidato)
        if url_token:
            limpa = normalizar_link_produto(url_token)
            if _eh_link_produto_direto(limpa):
                return limpa
            if _eh_link_social_intermediario(limpa):
                direto_social = _extrair_url_direta_de_social(limpa, session, timeout=timeout)
                if direto_social:
                    return direto_social
        return ""
    limpa = normalizar_link_produto(candidato)
    if _eh_link_produto_direto(limpa):
        return limpa
    return ""


def _eh_url_gatry(url):
    host = _host_url(url)
    return bool(host and _host_em_lista(host, {"gatry.com"}))


def _extrair_ml_id_de_texto(texto):
    bruto = unquote(html.unescape(str(texto or "")))
    if not bruto:
        return ""
    padroes = (
        r'item_id["\']?\s*[:=]\s*["\']?(MLB\d{6,})',
        r'item_id(?:%3A|\\u003[aA]|\\u003A|[:=])+["\']?(MLB\d{6,})',
        r'"itemId"\s*:\s*"(MLB\d{6,})"',
        r'/p/(MLB\d{6,})',
    )
    for pat in padroes:
        m = re.search(pat, bruto, flags=re.IGNORECASE)
        if m:
            return m.group(1).upper()
    return ""


def _eh_link_ml_curto_seguro(url):
    """Lei 5: meli.la, /sec/ e /social/ nunca podem ser publicados crus sem resolucao."""
    return False


def _extrair_url_ml_real_de_html(html_texto, base_url="", ml_id=""):
    """v10.9: extrai URL real de produto ML do HTML (JSON/meta/links), sem montar /p/MLB."""
    bruto = _desescapar_url_json(html_texto)
    if not bruto:
        return ""
    alvo = re.sub(r"\D", "", str(ml_id or ""))
    candidatos = []

    def _add(valor):
        v = str(valor or "").strip().strip("\"'")
        if not v:
            return
        v = v.replace("\\/", "/")
        if v.startswith("//"):
            v = "https:" + v
        elif not v.lower().startswith(("http://", "https://")):
            if re.match(r"^(?:www\.|produto\.)?mercadolivr[eo]\.com(?:\.br)?/", v, re.IGNORECASE):
                v = "https://" + v
            elif v.startswith("/") and base_url:
                v = _url_absoluta_simples(v, base_url)
            else:
                return
        if not v or not _eh_url_mercadolivre(v):
            return
        path = (urlparse(v).path or "").lower()
        if not re.search(r"/(?:p/)?mlb-?\d+", path):
            return
        if any(x in path for x in ("/social", "/sec", "/gz", "/jm/", "/acessibilidade", "/c/")):
            return
        if not _eh_link_produto_direto(v):
            return
        if v not in candidatos:
            candidatos.append(v)

    for m in re.finditer(r'<a\b[^>]*href\s*=\s*["\']([^"\']+)["\'][^>]*>(.*?)</a>', bruto, flags=re.IGNORECASE | re.DOTALL):
        rotulo = normalizar(re.sub(r"<[^>]+>", " ", m.group(2)))
        if any(t in rotulo for t in ("ir para produto", "ir para o produto", "ver produto", "comprar agora", "acessar produto")):
            _add(m.group(1))
    for m in re.finditer(r'https?://[^\s"\'<>\\]+', bruto, flags=re.IGNORECASE):
        _add(m.group(0))
    for m in re.finditer(r'(?:www\.|produto\.)?mercadolivr[eo]\.com(?:\.br)?/[^\s"\'<>\\]+', bruto, flags=re.IGNORECASE):
        _add(m.group(0))
    for m in re.finditer(r'"url"\s*:\s*"([^"]+)"', bruto, flags=re.IGNORECASE):
        _add(m.group(1))
    for m in re.finditer(r'<meta[^>]+content=["\']([^"\']+)["\']', bruto, flags=re.IGNORECASE):
        _add(m.group(1))
    for m in re.finditer(r'<link[^>]+href=["\']([^"\']+)["\']', bruto, flags=re.IGNORECASE):
        _add(m.group(1))
    if not candidatos:
        return ""
    if alvo:
        for c in candidatos:
            if re.search(rf"mlb-?{re.escape(alvo)}(?:\D|$)", c, flags=re.IGNORECASE):
                return c
        return ""
    return candidatos[0]


def _resolver_link_gatry(url, session=None, timeout=1.5):
    try:
        path = urlparse(str(url or "")).path or ""
        m = re.search(r"/(?:promocoes|promotion|promotions)/([0-9a-fA-F-]{16,})", path)
        if not m:
            m = re.search(r"([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})", path)
        if not m:
            return ""
        promo_id = m.group(1)
        api_url = f"https://www.gatry.com/v1/promotions/{promo_id}"
        headers = dict(PORTAL_HEADERS)
        headers["Accept"] = "application/json, text/plain, */*"
        headers["Referer"] = "https://www.gatry.com/promocoes"
        sessao = session
        try:
            timeout = min(float(timeout or 1.5), 1.5)
        except Exception:
            timeout = 1.5
        if sessao is None:
            sessao = requests.Session()
            sessao.headers.update(PORTAL_HEADERS)
        try:
            r = sessao.get(api_url, headers=headers, timeout=_timeout_http(timeout), allow_redirects=True)
            status = getattr(r, "status_code", 0)
            corpo = getattr(r, "text", "") or ""
        finally:
            if session is None:
                try:
                    sessao.close()
                except Exception:
                    pass
        if status != 200 or not corpo.strip():
            return ""
        try:
            dados = json.loads(corpo)
        except Exception:
            return ""

        chaves_preferidas = (
            "url", "storeUrl", "store_url", "offerUrl", "offer_url",
            "destinationUrl", "destination_url", "redirectUrl", "redirect_url", "link",
        )

        def _buscar_url(obj, profundidade=0):
            if profundidade > 6 or obj is None:
                return ""
            if isinstance(obj, dict):
                for chave in chaves_preferidas:
                    valor = obj.get(chave)
                    if isinstance(valor, str):
                        u = _desescapar_url_json(valor)
                        if u.startswith(("http://", "https://")) and not _eh_url_gatry(u):
                            return u
                for valor in obj.values():
                    achou = _buscar_url(valor, profundidade + 1)
                    if achou:
                        return achou
            elif isinstance(obj, list):
                for valor in obj:
                    achou = _buscar_url(valor, profundidade + 1)
                    if achou:
                        return achou
            elif isinstance(obj, str):
                u = _desescapar_url_json(obj)
                if u.startswith(("http://", "https://")) and not _eh_url_gatry(u):
                    return u
            return ""

        return _buscar_url(dados)
    except Exception as e:
        log.debug("Falha resolvendo link Gatry %s: %s", url, e)
        return ""


def _extrair_url_produto_do_html(html_texto, base_url=""):
    texto = str(html_texto or "")
    if not texto:
        return ""
    candidatos = []

    def _add(valor, prioridade=1):
        u = _url_absoluta_simples(valor, base_url)
        if not u:
            return
        if u in candidatos:
            return
        host = _host_url(u)
        if not host:
            return
        path = (urlparse(u).path or "").lower()
        if path.endswith(EXTENSOES_IGNORADAS_OFERTA):
            return
        if _eh_host_agregador_ou_social(host):
            return
        if any(x in path for x in ("/login", "/cadastro", "/entrar", "/register", "/checkout")):
            return
        candidatos.append((prioridade, u))

    for m in re.finditer(
        r'<meta[^>]+http-equiv=["\']?refresh["\']?[^>]+content=["\'][^"\']*?url=([^"\';\s>]+)',
        texto,
        flags=re.IGNORECASE,
    ):
        _add(m.group(1), 0)
    for m in re.finditer(
        r'<meta[^>]+content=["\'][^"\']*?url=([^"\';\s>]+)[^>]*http-equiv=["\']?refresh',
        texto,
        flags=re.IGNORECASE,
    ):
        _add(m.group(1), 0)
    for m in re.finditer(
        r'<meta[^>]+(?:property|name)=["\'](?:og:url|twitter:url)["\'][^>]+content=["\']([^"\']+)["\']',
        texto,
        flags=re.IGNORECASE,
    ):
        _add(m.group(1), 1)
    for m in re.finditer(
        r'<link[^>]+rel=["\']canonical["\'][^>]+href=["\']([^"\']+)["\']',
        texto,
        flags=re.IGNORECASE,
    ):
        _add(m.group(1), 1)
    for m in re.finditer(
        r'(?:window\.)?location(?:\.href)?\s*=\s*["\']([^"\']+)["\']|'
        r'location\.(?:replace|assign)\(\s*["\']([^"\']+)["\']',
        texto,
        flags=re.IGNORECASE,
    ):
        _add(m.group(1) or m.group(2), 0)
    for m in re.finditer(r'https?:(?:\\?/){2}[^\s"\'<>\\]+', texto, flags=re.IGNORECASE):
        bruto = _desescapar_url_json(m.group(0).replace("\\/", "/"))
        _add(bruto, 2)

    for _, u in sorted(candidatos, key=lambda x: x[0]):
        if _eh_link_produto_direto(u):
            return normalizar_link_produto(u)
    for _, u in sorted(candidatos, key=lambda x: x[0]):
        host = _host_url(u)
        if _eh_host_encurtador_loja(host) or _eh_link_social_intermediario(u) or _eh_url_portal(u) or _eh_url_gatry(u):
            return u
    return ""


def _resolver_link_direto_global_impl(url, origem="", session=None, timeout=2.0, visited=None, _deadline=None):
    bruto = str(url or "").strip()
    if not bruto:
        return ""
    if bruto.startswith("//"):
        bruto = "https:" + bruto
    elif not bruto.lower().startswith(("http://", "https://")):
        bruto = "https://" + bruto.lstrip("/")
    try:
        try:
            timeout = min(float(timeout or 2.0), 2.5)
        except Exception:
            timeout = 2.0
        if _deadline is None:
            _deadline = time.monotonic() + max(0.3, float(timeout))
        if time.monotonic() >= float(_deadline):
            return ""
        host = _host_url(bruto)
        if not host:
            return ""
        chave_visita = url_limpa_dedup(bruto) or bruto.lower()
        vistos = set(visited or ())
        if chave_visita in vistos:
            return ""
        vistos.add(chave_visita)
        timeout_restante = max(0.2, min(float(timeout), float(_deadline) - time.monotonic()))

        limpo = normalizar_link_produto(bruto) or bruto
        if _eh_link_produto_direto(limpo):
            if _eh_url_mercadolivre(limpo):
                _restam_ml = float(_deadline) - time.monotonic()
                if _restam_ml > 0.15 and _mercadolivre_link_quebrado(
                    limpo, timeout=min(1.5, _restam_ml)
                ):
                    _registrar_link_bloqueado(origem, limpo, "pagina_indisponivel_404")
                    return ""
            return limpo

        if _eh_url_gatry(limpo):
            destino = _resolver_link_gatry(limpo, session=session, timeout=timeout_restante)
            if destino:
                return _resolver_link_direto_global_impl(
                    destino, origem=origem, session=session, timeout=timeout_restante, visited=vistos, _deadline=_deadline
                )

        if _eh_url_portal(limpo) and not _eh_link_redirecionamento_portal(limpo):
            sessao = session
            if sessao is None:
                try:
                    sessao = requests.Session()
                    sessao.headers.update(PORTAL_HEADERS)
                except Exception:
                    sessao = None
            try:
                if sessao is not None:
                    destino, _ = resolver_oferta_portal(limpo, origem=origem, session=sessao, timeout=timeout_restante)
                else:
                    destino, _ = resolver_oferta_portal(limpo, origem=origem, session=None, timeout=timeout_restante)
            finally:
                if session is None and sessao is not None:
                    try:
                        sessao.close()
                    except Exception:
                        pass
            if destino and _eh_link_produto_direto(destino):
                return normalizar_link_produto(destino)
            return ""

        if (
            _host_em_lista(host, HOSTS_SOCIAIS_BLOQUEADOS)
            and not _eh_link_social_intermediario(limpo)
        ):
            return ""

        precisa_http = (
            _eh_host_encurtador_loja(host)
            or _host_em_lista(host, HOSTS_AGREGADORES_OFERTA)
            or _eh_url_gatry(limpo)
            or _eh_link_social_intermediario(limpo)
            or _eh_link_redirecionamento_portal(limpo)
        )
        if not precisa_http:
            return ""

        sessao = session
        sessao_propria = False
        if sessao is None:
            try:
                sessao = requests.Session()
                sessao.headers.update(PORTAL_HEADERS)
                sessao_propria = True
            except Exception:
                return ""
        try:
            try:
                if time.monotonic() >= float(_deadline):
                    return ""
                r = sessao.get(
                    limpo,
                    headers=PORTAL_HEADERS,
                    timeout=_timeout_http(min(timeout_restante, max(0.2, float(_deadline) - time.monotonic()))),
                    allow_redirects=True,
                )
            except Exception as e:
                log.debug("Falha seguindo redirecionamento %s: %s", limpo, e)
                return ""
            try:
                final = getattr(r, "url", "") or ""
                html_texto = getattr(r, "text", "") or ""
                status = getattr(r, "status_code", 0)
            finally:
                try:
                    r.close()
                except Exception:
                    pass

            ml_contexto = (
                "mercadolivre" in host or "mercadolibre" in host or "meli.la" in host
                or "mercadolivre" in _host_url(final) or "mercadolibre" in _host_url(final)
                or _eh_link_social_intermediario(limpo) or _eh_link_social_intermediario(final)
            )
            if ml_contexto:
                ml_id = _extrair_ml_id_de_texto(html_texto) or _extrair_ml_id_de_texto(final)
                url_ml_html = _extrair_url_ml_real_de_html(html_texto, final or limpo, ml_id)
                candidatos_ml = []
                if url_ml_html:
                    candidatos_ml.append(url_ml_html)
                if final and _eh_link_produto_direto(final) and _eh_url_mercadolivre(final):
                    candidatos_ml.append(final)
                for cand_ml in candidatos_ml:
                    cand_norm = normalizar_link_produto(cand_ml)
                    if not cand_norm or not _eh_link_produto_direto(cand_norm):
                        continue
                    _restam_ml = float(_deadline) - time.monotonic()
                    if _restam_ml > 0.15 and _mercadolivre_link_quebrado(
                        cand_norm, timeout=min(1.5, _restam_ml)
                    ):
                        _registrar_link_bloqueado(origem, cand_norm, "pagina_indisponivel_404")
                        continue
                    return cand_norm
                return ""

            if final and final != limpo and _eh_link_produto_direto(final):
                return normalizar_link_produto(final)

            if final and final != limpo and (
                _eh_url_gatry(final) or _eh_url_portal(final)
                or _host_em_lista(_host_url(final), HOSTS_AGREGADORES_OFERTA)
                or _eh_host_encurtador_loja(_host_url(final))
                or _eh_link_social_intermediario(final)
            ):
                _restante = max(0.2, float(_deadline) - time.monotonic())
                achou = _resolver_link_direto_global_impl(
                    final, origem=origem, session=sessao, timeout=min(timeout, _restante),
                    visited=vistos, _deadline=_deadline
                )
                if achou:
                    return achou

            if status == 200 and html_texto and not ml_contexto:
                candidato = _extrair_url_produto_do_html(html_texto, final or limpo)
                if candidato:
                    if _eh_link_produto_direto(candidato):
                        return normalizar_link_produto(candidato)
                    _restante = max(0.2, float(_deadline) - time.monotonic())
                    achou = _resolver_link_direto_global_impl(
                        candidato, origem=origem, session=sessao, timeout=min(timeout, _restante),
                        visited=vistos, _deadline=_deadline
                    )
                    if achou:
                        return achou

            token_url = _url_do_token_redirect(limpo)
            if token_url:
                if _eh_link_produto_direto(token_url):
                    return normalizar_link_produto(token_url)
                _restante = max(0.2, float(_deadline) - time.monotonic())
                achou = _resolver_link_direto_global_impl(
                    token_url, origem=origem, session=sessao, timeout=min(timeout, _restante),
                    visited=vistos, _deadline=_deadline
                )
                if achou:
                    return achou
            return ""
        finally:
            if sessao_propria:
                try:
                    sessao.close()
                except Exception:
                    pass
    except Exception as e:
        log.debug("Falha resolvendo link direto global %s: %s", url, e)
        return ""


def _resolver_link_direto_global(url, origem="", session=None, timeout=2.0, _visited=None, _deadline=None):
    if _visited is not None:
        return _resolver_link_direto_global_impl(
            url, origem=origem, session=session, timeout=timeout, visited=_visited, _deadline=_deadline
        )
    chave = str(url or "").strip()
    if not chave:
        return ""
    agora = time.time()
    with _RESOLUCAO_LINK_CACHE_LOCK:
        item = _RESOLUCAO_LINK_CACHE.get(chave)
    if item:
        ts, valor = item
        ttl = _RESOLUCAO_LINK_TTL if valor else _RESOLUCAO_LINK_ERRO_TTL
        if agora - ts <= ttl:
            return valor
    resultado = _resolver_link_direto_global_impl(
        chave, origem=origem, session=session, timeout=timeout, visited=set(), _deadline=_deadline
    )
    with _RESOLUCAO_LINK_CACHE_LOCK:
        if len(_RESOLUCAO_LINK_CACHE) >= 300:
            for k in sorted(_RESOLUCAO_LINK_CACHE, key=lambda x: _RESOLUCAO_LINK_CACHE[x][0])[:100]:
                _RESOLUCAO_LINK_CACHE.pop(k, None)
        _RESOLUCAO_LINK_CACHE[chave] = (agora, resultado)
    return resultado


def _registrar_link_bloqueado(origem, link, motivo=""):
    log.info(
        "bloqueado_link_agregador origem=%s link=%s%s",
        origem or "?",
        str(link or "sem_link")[:260],
        f" motivo={motivo}" if motivo else "",
    )


def _eh_origem_telegram_app(origem="", canal=""):
    o = str(origem or "").strip().lower()
    if o.startswith("telegram"):
        return True
    c = str(canal or "").strip()
    if o.startswith("canal:") and ("telegram" in o or c.startswith("@")):
        return True
    return False


def _link_telegram_copia_e_cola(url):
    """Modo copia e cola seguro (Telegram): link original intacto; bloqueia so lixo obvio."""
    try:
        u = str(url or "").strip().strip("<>\"'")
        u = u.rstrip(".,;)]}")
        if not u.lower().startswith(("http://", "https://")):
            return ""
        host = _host_url(u)
        if not host:
            return ""
        if host in HOSTS_TELEGRAM_BLOQUEADOS or host.endswith(".t.me") or host.endswith(".telegram.me"):
            return ""
        if "shopeemobile" in host or "trackingsdk" in host:
            return ""
        return u
    except Exception:
        return ""


def _limpar_link_para_envio(url, origem="", _deadline=None):
    """Retorna somente URL direta de produto em loja oficial; caso contrario, vazio."""
    u = limpar_url_produto(url)
    if not u:
        _registrar_link_bloqueado(origem, url or "sem_link", "link_vazio")
        return ""
    if not u.lower().startswith(("http://", "https://")):
        u = "https://" + u.lstrip("/")
    _limite_total = time.monotonic() + 2.2
    if _deadline is not None:
        try:
            _limite_total = min(_limite_total, float(_deadline))
        except (TypeError, ValueError):
            pass
    _restante = max(0.2, _limite_total - time.monotonic())
    direto = _resolver_link_direto_global(
        u, origem=origem, timeout=min(1.8, _restante), _deadline=_limite_total
    )
    if direto:
        direto = normalizar_link_produto(direto) or direto
        if direto and _eh_link_produto_direto(direto):
            if _eh_url_mercadolivre(direto):
                _restam_ml = _limite_total - time.monotonic()
                if _restam_ml > 0.15 and _mercadolivre_link_quebrado(
                    direto, timeout=min(1.5, _restam_ml)
                ):
                    _registrar_link_bloqueado(origem, direto, "pagina_indisponivel_404")
                    return ""
            return direto
    # Fallback: URL ja limpa/normalizada pode ser produto direto (ex.: Amazon com ?tag=...)
    u_norm = normalizar_link_produto(u) or u
    if u_norm and _eh_link_produto_direto(u_norm):
        if _eh_url_mercadolivre(u_norm):
            _restam_ml = _limite_total - time.monotonic()
            if _restam_ml > 0.15 and _mercadolivre_link_quebrado(
                u_norm, timeout=min(1.5, _restam_ml)
            ):
                _registrar_link_bloqueado(origem, u_norm, "pagina_indisponivel_404")
                return ""
        return u_norm
    host_orig = _host_url(u_norm or u)
    encurtadores_oficiais_preservar = {
        "meli.la", "s.shopee.com.br", "amzn.to", "a.co", "shope.ee", "shp.ee",
    }
    if host_orig in encurtadores_oficiais_preservar or (host_orig and host_orig.endswith(".meli.la")):
        # Copia e Cola Seguro: sem redirect resolvido, preserva link curto oficial original
        return u_norm or u
    if _eh_host_encurtador_loja(host_orig):
        _registrar_link_bloqueado(origem, u, "bloqueado_link_nao_resolvido")
    elif (
        _eh_host_agregador_ou_social(host_orig)
        or _eh_link_redirecionamento_portal(u)
        or _eh_link_social_intermediario(u)
    ):
        _registrar_link_bloqueado(origem, u, "bloqueado_link_nao_resolvido")
    else:
        _registrar_link_bloqueado(origem, u, "sem_url_direta_de_loja")
    return ""


def _titulo_link_eh_generico(titulo):
    nome = limpar_nome_produto(str(titulo or ""))
    if not nome or not _titulo_produto_real(nome):
        return True
    return False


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


def resolver_oferta_portal(url_oferta, origem="", session=None, timeout=3.5):
    chave = str(url_oferta or "").strip()
    if not chave:
        return "", ""
    agora = time.time()
    with _RESOLUCAO_PORTAL_CACHE_LOCK:
        item = _RESOLUCAO_PORTAL_CACHE.get(chave)
    if item and agora - item[0] <= _RESOLUCAO_PORTAL_TTL:
        return item[1]
    resultado = _resolver_oferta_portal_impl(
        chave, origem=origem, session=session, timeout=timeout
    )
    with _RESOLUCAO_PORTAL_CACHE_LOCK:
        if len(_RESOLUCAO_PORTAL_CACHE) > 300:
            for k in sorted(_RESOLUCAO_PORTAL_CACHE, key=lambda x: _RESOLUCAO_PORTAL_CACHE[x][0])[:100]:
                _RESOLUCAO_PORTAL_CACHE.pop(k, None)
        _RESOLUCAO_PORTAL_CACHE[chave] = (agora, resultado)
    return resultado


def _resolver_oferta_portal_impl(url_oferta, origem="", session=None, timeout=3.5):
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
    try:
        timeout = min(max(0.5, float(timeout or 2.0)), 2.5)
    except (TypeError, ValueError):
        timeout = 2.0
    _deadline_portal = time.monotonic() + timeout

    def _restante_portal():
        return max(0.0, _deadline_portal - time.monotonic())

    if not _eh_url_portal(fallback):
        _rest = _restante_portal()
        direto = _resolver_link_direto_global(
            fallback, origem=origem, session=session,
            timeout=max(0.2, min(timeout, _rest)), _deadline=_deadline_portal,
        )
        if direto and _eh_link_produto_direto(direto):
            return normalizar_link_produto(direto), ""
        # Fallback HTTP Location manual (max 4 saltos, dentro do mesmo orcamento) para encurtadores oficiais de loja
        host_fb = _host_url(fallback)
        eh_encurtador_oficial = any(host_fb == d or host_fb.endswith("." + d) for d in ("s.shopee.com.br", "meli.la"))
        if eh_encurtador_oficial:
            atual_url = fallback
            status_final = None
            sess_loc = session or requests
            hdrs_loc = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/126.0.0.0 Safari/537.36"}
            try:
                for _ in range(4):
                    _rest = _restante_portal()
                    if _rest <= 0.2:
                        break
                    resp_loc = sess_loc.get(atual_url, allow_redirects=False, timeout=min(1.5, _rest), headers=hdrs_loc)
                    status_final = resp_loc.status_code
                    if status_final in (301, 302, 303, 307, 308):
                        loc = (resp_loc.headers.get("Location") or "").strip()
                        if not loc:
                            break
                        if loc.startswith("/"):
                            from urllib.parse import urljoin
                            loc = urljoin(atual_url, loc)
                        atual_url = loc
                        if _eh_link_produto_direto(atual_url):
                            return normalizar_link_produto(atual_url), ""
                    else:
                        break
            except Exception:
                status_final = 0
            if status_final != 404:
                return fallback, ""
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
                _rest = _restante_portal()
                if _rest <= 0.2:
                    return "", ""
                resp = session.get(
                    fallback,
                    headers=PORTAL_HEADERS,
                    timeout=min(timeout, _rest),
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
                _rest = _restante_portal()
                if _rest > 0.2:
                    direto_social = _resolver_link_direto_global(
                        base_url, origem=origem, session=session,
                        timeout=min(timeout, _rest), _deadline=_deadline_portal,
                    )
                    if direto_social and _eh_link_produto_direto(direto_social):
                        link_loja = normalizar_link_produto(direto_social)
            elif _eh_link_redirecionamento_portal(base_url):
                _rest = _restante_portal()
                if _rest > 0.2:
                    direto_redir = _resolver_link_direto_global(
                        base_url, origem=origem, session=session,
                        timeout=min(timeout, _rest), _deadline=_deadline_portal,
                    )
                    if direto_redir and _eh_link_produto_direto(direto_redir):
                        link_loja = normalizar_link_produto(direto_redir)
            if not link_loja:
                candidatos_pagina = _extrair_candidatos_url_pagina(html_texto, soup, base_url)
                candidatos_pagina = [u for u in candidatos_pagina if _eh_link_redirecionamento_portal(u)] + [
                    u for u in candidatos_pagina if not _eh_link_redirecionamento_portal(u)
                ]
                for cand in candidatos_pagina:
                    _rest = _restante_portal()
                    if _rest <= 0.2:
                        break
                    if _eh_url_portal(cand) and not _eh_link_redirecionamento_portal(cand):
                        continue
                    link = _resolver_link_direto_global(
                        cand, origem=origem, session=session,
                        timeout=min(timeout, _rest), _deadline=_deadline_portal,
                    )
                    if link and _eh_link_produto_direto(link):
                        link_loja = normalizar_link_produto(link)
                        break
            if not link_loja:
                for u in _urls_do_next_data(html_texto):
                    _add_social(u)
                for a in soup.find_all("a", href=True):
                    _add_social(a.get("href"))
                for s in sociais:
                    _rest = _restante_portal()
                    if _rest <= 0.2:
                        break
                    direto_social = _resolver_link_direto_global(
                        s, origem=origem, session=session,
                        timeout=min(timeout, _rest), _deadline=_deadline_portal,
                    )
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
    if _eh_link_ml_curto_seguro(u):
        return normalizar_link_produto(u) or u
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
_PORTAL_CICLO_LOCK = threading.Lock()
_PORTAL_CICLO_EM_ANDAMENTO = False
_PORTAL_CICLO_ULTIMO_TS = 0.0
_PORTAL_CICLO_COOLDOWN_SEG = 20.0
_CACHE_PORTAL_BARRADOS = {}
_CACHE_PORTAL_BARRADOS_LOCK = threading.Lock()
_CACHE_PORTAL_BARRADOS_TTL = 900.0
_CACHE_PORTAL_BARRADOS_MAX = 500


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


def _timestamp_de_campo_data(valor, agora=None):
    """Converte data/hora de portal ou mensagem em timestamp epoch."""
    if valor is None or valor == "":
        return None
    base = time.time() if agora is None else float(agora)
    if isinstance(valor, bool):
        return None
    if isinstance(valor, (int, float)):
        try:
            num = float(valor)
        except (TypeError, ValueError):
            return None
        if num <= 0:
            return None
        return num / 1000.0 if num > 1e12 else num
    txt = str(valor).strip()
    if not txt:
        return None
    if re.fullmatch(r"\d+(?:\.\d+)?", txt):
        try:
            num = float(txt)
            if num <= 0:
                return None
            return num / 1000.0 if num > 1e12 else num
        except ValueError:
            return None
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", txt):
        try:
            return datetime.strptime(txt, "%Y-%m-%d").replace(tzinfo=_TZ_BR).timestamp()
        except ValueError:
            pass
    for fmt in ("%d/%m/%Y", "%d-%m-%Y", "%d/%m/%y", "%d-%m-%y"):
        try:
            return datetime.strptime(txt[:10], fmt).replace(tzinfo=_TZ_BR).timestamp()
        except ValueError:
            continue
    try:
        dt = datetime.fromisoformat(txt.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp()
    except (TypeError, ValueError):
        pass
    try:
        from email.utils import parsedate_to_datetime
        dt = parsedate_to_datetime(txt)
        if dt is not None:
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt.timestamp()
    except Exception:
        pass
    try:
        if re.search(r"\b(?:ha|hoje|ontem|anteontem|agora)\b", _normalizar_para_termos(txt)):
            return _timestamp_relativo_oferta(txt, agora=base)
    except Exception:
        pass
    return None


def _timestamp_de_dict_portal(d):
    if not isinstance(d, dict):
        return None
    for chave in (
        "created_at", "createdAt", "published_at", "publishedAt",
        "firstApprovedAt", "approved_at", "offerDate", "data_publicacao",
        "timestamp", "date", "ts", "startDate", "updated_at",
    ):
        if chave not in d:
            continue
        ts = _timestamp_de_campo_data(d.get(chave))
        if ts:
            return ts
    return None


def _timestamp_relativo_oferta(texto, agora=None):
    base = time.time() if agora is None else float(agora)
    bruto = str(texto or "")
    m_abs = re.search(r"\b(\d{1,2})[/-](\d{1,2})[/-](\d{2,4})\b", bruto)
    if m_abs:
        dia, mes, ano = int(m_abs.group(1)), int(m_abs.group(2)), int(m_abs.group(3))
        if ano < 100:
            ano += 2000
        if 1 <= dia <= 31 and 1 <= mes <= 12 and 2000 <= ano <= 2100:
            try:
                return datetime(ano, mes, dia, tzinfo=_TZ_BR).timestamp()
            except ValueError:
                pass
    t = _normalizar_para_termos(texto)
    m = re.search(r"\bha\s+(\d+)\s*(min|minuto|minutos|h|hora|horas|d|dia|dias)\b", t)
    if m:
        qtd = max(0, int(m.group(1)))
        unidade = m.group(2)
        if unidade.startswith("min"):
            segundos = qtd * 60
        elif unidade.startswith("h"):
            segundos = qtd * 3600
        else:
            segundos = qtd * 86400
        return base - segundos
    if re.search(r"\banteontem\b", t):
        return base - 2 * 86400
    if re.search(r"\bontem\b", t):
        return base - 86400
    if re.search(r"\b(?:agora|recem|recem postado|recem publicado|hoje)\b", t):
        return base
    return base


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
                "ts": _timestamp_de_dict_portal(d) or time.time(),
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
        foto = ""
        for chave_img in ("imageUrl", "image", "thumbnail", "imageSrcset"):
            valor_img = deal.get(chave_img)
            if isinstance(valor_img, list) and valor_img:
                ultimo = valor_img[-1]
                valor_img = ultimo.get("url") if isinstance(ultimo, dict) else ultimo
            if isinstance(valor_img, dict):
                valor_img = valor_img.get("url") or valor_img.get("src") or ""
            if isinstance(valor_img, str) and valor_img.strip():
                foto = valor_img.strip()
                break
        link_deal = str(deal.get("sourceUrl") or "").strip()
        if not link_deal.startswith(("http://", "https://")) or "pelando.com" in urlparse(link_deal).netloc.lower():
            link_deal = f"https://www.pelando.com.br/d/{slug}"
        ts_deal = _timestamp_de_dict_portal(deal)
        if ts_deal is None and deal.get("date"):
            ts_deal = _timestamp_relativo_oferta(str(deal.get("date") or ""))
        itens.append({
            "texto": texto,
            "titulo": titulo,
            "preco": preco,
            "link": link_deal,
            "link_cupom": "",
            "cupom": "",
            "foto": foto or None,
            "origem": "Pelando",
            "canal": "Fonte: Pelando",
            "loja": loja,
            "ts": ts_deal or time.time(),
        })
        if len(itens) >= max_items:
            break
    if itens:
        log.info("Pelando API fallback: %d item(ns) extraido(s)", len(itens))
    return itens


def _buscar_promobit_api_feed(max_items=40):
    try:
        for url_promobit in (
            "https://www.promobit.com.br/promocoes/",
            "https://www.promobit.com.br/promocoes/mais-recentes/",
        ):
            r = requests.get(
                url_promobit,
                headers=_headers_portal_chrome("https://www.promobit.com.br/"),
                timeout=3.5,
            )
            if getattr(r, "status_code", 0) == 200 and getattr(r, "content", None):
                return _extrair_itens_promobit(
                    _texto_html_resposta_v6(r), "https://www.promobit.com.br", max_items=max_items
                )
            log.warning("Promobit HTTP %s (%s)", getattr(r, "status_code", "?"), url_promobit)
    except Exception as e:
        log.warning("Falha Promobit: %s", e)
    return []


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



def _portal_item_chave_cache(item, texto=""):
    try:
        link = str((item or {}).get("link") or extrair_primeiro_link(texto or (item or {}).get("texto") or "") or "").strip()
        link_n = url_limpa_dedup(link) or normalizar_link_produto(link) or link.lower()
        if link_n:
            return f"link:{link_n[:220]}"
        titulo = limpar_nome_produto(texto or (item or {}).get("texto") or (item or {}).get("titulo") or "")
        tnorm = normalizar(titulo)[:120]
        origem = str((item or {}).get("origem") or "").strip().lower()
        if tnorm:
            return f"tit:{origem}:{tnorm}"
    except Exception:
        pass
    return ""


def _portal_item_barrado_recente(item, texto=""):
    chave = _portal_item_chave_cache(item, texto=texto)
    if not chave:
        return False
    agora = time.time()
    with _CACHE_PORTAL_BARRADOS_LOCK:
        ts = _CACHE_PORTAL_BARRADOS.get(chave)
        if ts and (agora - float(ts or 0)) <= _CACHE_PORTAL_BARRADOS_TTL:
            return True
        if ts:
            _CACHE_PORTAL_BARRADOS.pop(chave, None)
        # poda oportunista
        if len(_CACHE_PORTAL_BARRADOS) > _CACHE_PORTAL_BARRADOS_MAX:
            corte = agora - _CACHE_PORTAL_BARRADOS_TTL
            velhas = [k for k, v in _CACHE_PORTAL_BARRADOS.items() if float(v or 0) < corte]
            for k in velhas:
                _CACHE_PORTAL_BARRADOS.pop(k, None)
            if len(_CACHE_PORTAL_BARRADOS) > _CACHE_PORTAL_BARRADOS_MAX:
                for k in list(_CACHE_PORTAL_BARRADOS.keys())[: max(0, len(_CACHE_PORTAL_BARRADOS) - _CACHE_PORTAL_BARRADOS_MAX)]:
                    _CACHE_PORTAL_BARRADOS.pop(k, None)
    return False


def _portal_marcar_barrado(item, texto="", motivo=""):
    chave = _portal_item_chave_cache(item, texto=texto)
    if not chave:
        return
    agora = time.time()
    with _CACHE_PORTAL_BARRADOS_LOCK:
        _CACHE_PORTAL_BARRADOS[chave] = agora
        if len(_CACHE_PORTAL_BARRADOS) > _CACHE_PORTAL_BARRADOS_MAX:
            # remove mais antigos
            itens = sorted(_CACHE_PORTAL_BARRADOS.items(), key=lambda kv: float(kv[1] or 0))
            for k, _v in itens[: max(1, len(_CACHE_PORTAL_BARRADOS) - _CACHE_PORTAL_BARRADOS_MAX)]:
                _CACHE_PORTAL_BARRADOS.pop(k, None)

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
                    timeout=3.5,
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
        return pelando, promobit, por_loja


def _extrair_itens_gatry_api(dados, max_items=40):
    """v10.2: API oficial do Gatry traz foto (image_keys) e link direto da loja."""
    itens = []
    vistos = set()
    promos = dados.get("promotions") if isinstance(dados, dict) else None
    if not isinstance(promos, list):
        return itens
    base_img = "https://d3h0muvr7057ky.cloudfront.net/"
    for promo in promos:
        if not isinstance(promo, dict):
            continue
        promo_id = str(promo.get("id") or "").strip()
        titulo = _limpar_titulo_card(str(promo.get("title") or "").strip())
        if not promo_id or not titulo or len(titulo) < 6:
            continue
        chave = promo_id
        if chave in vistos:
            continue
        try:
            preco = round(float(promo.get("price_cents")) / 100.0, 2)
            antigo_bruto = promo.get("old_price_cents")
            antigo = round(float(antigo_bruto) / 100.0, 2) if antigo_bruto is not None else None
        except (TypeError, ValueError):
            continue
        if preco is None or preco <= 0:
            continue
        if antigo is not None and antigo <= preco:
            antigo = None
        loja_txt = str(promo.get("store_name") or promo.get("store_domain") or "").strip()
        loja = _detectar_loja_oferta(f"{loja_txt} {titulo}")
        valores = [antigo, preco] if antigo is not None else [preco]
        texto = _montar_texto_card(titulo, valores, "", loja)
        link = str(promo.get("url") or "").strip()
        if not link.startswith(("http://", "https://")) or _eh_url_gatry(link):
            slug = str(promo.get("slug") or "").strip()
            link = f"https://www.gatry.com/promocoes/{promo_id}" + (f"/{slug}" if slug else "")
        foto = None
        for chave_img in (promo.get("image_keys") or []):
            if isinstance(chave_img, str) and chave_img.strip():
                foto = base_img + chave_img.strip().lstrip("/")
                break
        cupom = str(promo.get("code") or "").strip()
        vistos.add(chave)
        itens.append({
            "texto": texto,
            "titulo": titulo,
            "preco": preco,
            "link": link,
            "link_cupom": link if cupom else "",
            "cupom": cupom,
            "foto": foto,
            "origem": "Gatry",
            "canal": "Fonte: Gatry",
            "loja": loja,
            "ts": _timestamp_de_dict_portal(promo) or time.time(),
        })
        if len(itens) >= max_items:
            break
    return itens


def _extrair_itens_gatry(html_texto, base_url="https://www.gatry.com", max_items=40):
    return []


def buscar_gatry(max_items=40):
    itens = []
    vistos_info = set()
    paginas_vazias = 0
    try:
        max_paginas = min(6, max(1, (int(max_items) + 9) // 10))
        for pagina in range(max_paginas):
            r_api = requests.get(
                f"https://www.gatry.com/v1/promotions?offset={pagina * 10}",
                headers=_headers_portal_chrome("https://www.gatry.com/promocoes"),
                timeout=3.5,
            )
            if getattr(r_api, "status_code", 0) != 200 or not getattr(r_api, "content", None):
                log.warning("Gatry API HTTP %s", getattr(r_api, "status_code", "?"))
                break
            lote = _extrair_itens_gatry_api(r_api.json(), max_items=max_items - len(itens))
            novos = 0
            for item in lote:
                chave_item = url_limpa_dedup(item.get("link") or "") or item.get("link") or item.get("titulo")
                if not chave_item or chave_item in vistos_info:
                    continue
                vistos_info.add(chave_item)
                itens.append(item)
                novos += 1
                if len(itens) >= max_items:
                    break
            if len(itens) >= max_items:
                break
            if novos == 0:
                paginas_vazias += 1
                if paginas_vazias >= 2:
                    break
            else:
                paginas_vazias = 0
    except Exception as e:
        log.warning("Falha Gatry API: %s", e)
        itens = []
    if not itens:
        for url_gatry in ("https://www.gatry.com/promocoes", "https://www.gatry.com/"):
            try:
                r = requests.get(
                    url_gatry,
                    headers=_headers_portal_chrome("https://www.gatry.com/promocoes"),
                    timeout=3.5,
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
            pub_data = (
                node.findtext("pubDate") or node.findtext("published")
                or node.findtext("updated") or node.findtext("date")
            )
            ts_pub = _timestamp_de_campo_data(pub_data)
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
                "ts": ts_pub or time.time(),
            })
            if len(itens) >= max_items:
                break
        except Exception as e:
            log.debug("Erro extraindo item RSS Hardmob: %s", e)
            continue
    return itens


HARDBMOB_ATIVO = False
_PROMOBIT_ATIVO = False
_PROMOBIT_DESATIVADO_AVISOADO = [False]
_HARDMOB_BACKOFF = {"until": 0.0, "step": 0}
_HARDMOB_BACKOFF_STEPS = (1200, 1800, 1800, 1800)
_HARDMOB_DESATIVADO_AVISADO = [False]


def buscar_hardmob(max_items=40):
    if not HARDBMOB_ATIVO:
        if not _HARDMOB_DESATIVADO_AVISADO[0]:
            log.warning(
                "Hardmob coleta automatica DESATIVADA temporariamente (HARDBMOB_ATIVO=False); motivo: HTTP 403 persistente."
            )
            _HARDMOB_DESATIVADO_AVISADO[0] = True
        return []
    agora = time.time()
    if agora < _HARDMOB_BACKOFF["until"]:
        return []
    itens = []
    teve_403 = False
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
                    _HARDMOB_BACKOFF["until"] = 0.0
                    _HARDMOB_BACKOFF["step"] = 0
                    break
            else:
                if getattr(r, "status_code", 0) == 403:
                    teve_403 = True
                    log.warning("Hardmob HTTP %s (%s)", getattr(r, "status_code", "?"), url_hardmob)
                    break
                log.warning("Hardmob HTTP %s (%s)", getattr(r, "status_code", "?"), url_hardmob)
        except Exception as e:
            log.warning("Falha Hardmob: %s", e)
    if not itens and not teve_403:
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
                    _HARDMOB_BACKOFF["until"] = 0.0
                    _HARDMOB_BACKOFF["step"] = 0
                    log.info("Hardmob RSS fallback: %d item(ns) extraido(s)", len(itens))
            else:
                if getattr(r, "status_code", 0) == 403:
                    teve_403 = True
                log.warning("Hardmob RSS HTTP %s", getattr(r, "status_code", "?"))
        except Exception as e:
            log.warning("Falha Hardmob RSS: %s", e)
    if teve_403 and not itens:
        idx = min(_HARDMOB_BACKOFF["step"], len(_HARDMOB_BACKOFF_STEPS) - 1)
        espera = _HARDMOB_BACKOFF_STEPS[idx]
        _HARDMOB_BACKOFF["until"] = time.time() + espera
        _HARDMOB_BACKOFF["step"] = min(idx + 1, len(_HARDMOB_BACKOFF_STEPS) - 1)
        log.warning("Hardmob backoff 403 ativo por %ds.", espera)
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
    # v10.6: Shopee direta DESLIGADA (sem coleta/API/HTML direto).
    return []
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
    # v10.6: Mercado Livre direto DESLIGADO (sem API/HTML direto).
    return []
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
    # v10.6: HTML direto do Mercado Livre DESLIGADO.
    return []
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
    # v10.6: Amazon direta DESLIGADA (sem coleta/HTML direto).
    return []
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
    # v10.6: Magalu direta DESLIGADA (sem coleta/HTML direto).
    return []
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
    """v10.6: Shopee direta DESLIGADA."""
    return []


def buscar_mercado_livre_ofertas(max_items=20):
    """v10.6: Mercado Livre direto DESLIGADO."""
    return []


def buscar_amazon_ofertas(max_items=20):
    """v10.6: Amazon direta DESLIGADA."""
    return []


def buscar_magalu_ofertas(max_items=20):
    """v10.6: Magalu direta DESLIGADA."""
    return []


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
    # v10.6: varredura manual Mercado Livre DESLIGADA.
    return []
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
        log.warning("Varredura ML manual: timeout interno de 3s.")
    finally:
        executor.shutdown(wait=False, cancel_futures=True)
    return itens


def _coletar_kabum_varredura_manual(max_items=30):
    # v10.6: varredura manual KaBuM! DESLIGADA.
    return []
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


def _converter_itens_externos_varredura(brutos, origem, loja, max_items=30):
    """v9.7: converte itens de coletores externos (RSS/HTML) para o formato da varredura."""
    itens = []
    vistos = set()
    for bruto in brutos or []:
        if not isinstance(bruto, dict):
            continue
        titulo = str(bruto.get("title") or bruto.get("titulo") or "").strip()
        link = str(bruto.get("link") or bruto.get("permalink") or bruto.get("url") or "").strip()
        if not titulo or not link:
            continue
        chave = url_limpa_dedup(link) or link
        if chave in vistos:
            continue
        preco = bruto.get("price")
        try:
            preco = float(preco) if preco is not None else extrair_preco(titulo)
        except (TypeError, ValueError):
            preco = extrair_preco(titulo)
        if preco is None or preco <= 0:
            continue
        try:
            original = float(bruto.get("original_price")) if bruto.get("original_price") is not None else None
        except (TypeError, ValueError):
            original = None
        valores = [v for v in (original, preco) if v is not None]
        texto = _montar_texto_card(titulo, valores, "", origem)
        vistos.add(chave)
        ts_bruto = _timestamp_de_dict_portal(bruto) or _timestamp_relativo_oferta(titulo)
        itens.append({
            "texto": texto,
            "titulo": titulo,
            "preco": preco,
            "link": link,
            "link_cupom": "",
            "cupom": "",
            "foto": bruto.get("image") or bruto.get("foto"),
            "origem": origem,
            "canal": f"Fonte: {origem}",
            "loja": loja,
            "ts": ts_bruto or time.time(),
        })
        if len(itens) >= max_items:
            break
    return itens


def _coletar_adrenaline_app(max_items=30):
    try:
        import monitor as _monitor_adr
        brutos = _monitor_adr.coletar_ofertas_adrenaline()
    except Exception as e:
        log.debug("Adrenaline indisponivel: %s", e)
        return []
    return _converter_itens_externos_varredura(brutos, "Adrenaline For Sale", "adrenaline", max_items)


def _coletar_pechinchou_app(max_items=30):
    try:
        import monitor as _monitor_pec
        brutos = _monitor_pec.coletar_ofertas_pechinchou()
    except Exception as e:
        log.debug("Pechinchou indisponivel: %s", e)
        return []
    return _converter_itens_externos_varredura(brutos, "Pechinchou", "pechinchou", max_items)


_SCRAPER_LOOP_LOCK = threading.Lock()
_SCRAPER_LOOP = None


def _obter_loop_scrapers():
    global _SCRAPER_LOOP
    with _SCRAPER_LOOP_LOCK:
        loop = _SCRAPER_LOOP
        if loop is not None and not loop.is_closed() and loop.is_running():
            return loop
        loop = asyncio.new_event_loop()

        def _rodar_loop_scrapers():
            asyncio.set_event_loop(loop)
            loop.run_forever()

        threading.Thread(
            target=_rodar_loop_scrapers, name="loop-scrapers-agregadores", daemon=True
        ).start()
        for _ in range(200):
            if loop.is_running():
                break
            time.sleep(0.01)
        _SCRAPER_LOOP = loop
        return loop


def _executar_no_loop_scrapers(coro):
    loop = _obter_loop_scrapers()
    futuro = asyncio.run_coroutine_threadsafe(coro, loop)
    return futuro.result(timeout=60)


async def _buscar_ofertas_ciclo_rapido_async(fontes, timeouts):
    """v10.6: agregadores em paralelo com SEMAFORO_SCRAPERS=4 em loop persistente."""
    loop = asyncio.get_running_loop()
    executor = concurrent.futures.ThreadPoolExecutor(
        max_workers=max(1, len(fontes)), thread_name_prefix="ciclo-ofertas"
    )

    async def _executar(nome, fn, espera):
        try:
            async with SEMAFORO_SCRAPERS:
                retorno = await asyncio.wait_for(loop.run_in_executor(executor, fn), timeout=espera)
            return nome, retorno or [], None
        except asyncio.TimeoutError:
            return nome, [], f"timeout {espera:g}s"
        except Exception as e:
            return nome, [], str(e)

    try:
        resultados = await asyncio.gather(
            *[_executar(nome, fn, timeouts.get(nome, 4.0)) for nome, fn in fontes],
            return_exceptions=True,
        )
    finally:
        executor.shutdown(wait=False, cancel_futures=True)
    itens = []
    for pos, res in enumerate(resultados):
        if isinstance(res, BaseException):
            nome = fontes[pos][0] if pos < len(fontes) else "fonte"
            log.warning("Ciclo rapido: fonte %s falhou: %s", nome, res)
            continue
        nome, brutos, erro = res
        if erro:
            log.warning("Ciclo rapido: fonte %s sem retorno (%s)", nome, erro)
            continue
        itens.extend(brutos or [])
    return itens


def buscar_pelando(max_items=40):
    try:
        fn = globals().get("_buscar_pelando_api_feed")
        return fn(max_items=max_items) if callable(fn) else []
    except Exception as e:
        log.warning("buscar_pelando fallback: %s", e)
        return []


def buscar_promobit(max_items=40):
    if not _PROMOBIT_ATIVO:
        if not _PROMOBIT_DESATIVADO_AVISOADO[0]:
            log.warning(
                "Promobit coleta automatica DESATIVADA temporariamente (_PROMOBIT_ATIVO=False); motivo: HTTP 403 persistente."
            )
            _PROMOBIT_DESATIVADO_AVISOADO[0] = True
        return []
    try:
        fn = globals().get("_buscar_promobit_api_feed")
        return fn(max_items=max_items) if callable(fn) else []
    except Exception as e:
        log.warning("buscar_promobit fallback: %s", e)
        return []


def buscar_ofertas_ciclo_rapido(max_items=40):
    # v10.6: somente agregadores (KaBuM, ML, Amazon, Magalu e Shopee desligados).
    fontes = [
        ("Gatry", lambda: buscar_gatry(max_items=max_items)),
        ("Pelando", lambda: buscar_pelando(max_items=max_items)),
        ("Promobit", lambda: buscar_promobit(max_items=max_items)),
        ("Hardmob", lambda: buscar_hardmob(max_items=max_items)),
        ("Adrenaline For Sale", lambda: _coletar_adrenaline_app(max_items=max_items)),
            ("Pechinchou", lambda: _coletar_pechinchou_app(max_items=max_items)),
    ]
    timeouts = {nome: (3.5 if nome == "Gatry" else 9.0) for nome, _fn in fontes}
    try:
        return _executar_no_loop_scrapers(_buscar_ofertas_ciclo_rapido_async(fontes, timeouts))
    except Exception as e:
        log.warning("Ciclo rapido: falha na coleta paralela: %s", e)
        return []


def processar_e_enviar_portais(itens, limite_envio=None):
    enviados = []
    novos = 0
    avaliados = []
    for ordem, item in enumerate(itens):
        try:
            texto = (item.get("texto") or "").strip()
            if not texto:
                continue
            if _portal_item_barrado_recente(item, texto=texto):
                continue
            link_cand = item.get("link") or extrair_primeiro_link(texto)
            if _item_falha_recente(
                link=link_cand,
                titulo=(limpar_nome_produto(texto) or "")[:200],
            ):
                _portal_marcar_barrado(item, texto=texto, motivo="falha_recente")
                continue
            # pre-barra data/oferta antiga ANTES de resolver link HTTP
            data_ok_item, motivo_item, _queda_item, _preco_ant_item = _validar_data_oferta_para_envio(
                item.get("ts"), limpar_nome_produto(texto) or texto,
                _valor_preco_oferta(texto), link=link_cand,
            )
            if not data_ok_item:
                _portal_marcar_barrado(item, texto=texto, motivo=motivo_item)
                continue
            resultados = _resultados_oferta_por_destino(texto)
            if not resultados:
                _portal_marcar_barrado(item, texto=texto, motivo="sem_resultado")
                continue
            # trava/dedup r?pida antes de resolver link (evita HTTP em condenado)
            preco_atual_q, preco_antigo_q = extrair_preco_atual_e_antigo(limpar_texto_para_analise(texto))
            titulo_norm_portal = limpar_nome_produto(texto) or texto
            preco_ref = None
            for _r in resultados:
                _pv = _r.get("preco")
                if _pv is not None:
                    preco_ref = _pv
                    break
            if preco_ref is None:
                preco_ref = preco_atual_q
            _bloq_pre, _motivo_pre = False, ""
            if preco_ref is not None:
                _bloq_pre, _motivo_pre = validar_travas_e_bloqueios(
                    texto, preco_ref, preco_antigo_q, link=link_cand,
                    origem=item.get("origem") or "Portal", canal=item.get("canal") or f"Fonte: {item.get('origem') or 'Portal'}",
                )
            if not _bloq_pre:
                _consulta_pre = consultar_dedup_unico(
                    titulo_norm_portal, link=link_cand or "", preco=preco_ref,
                    preco_original=preco_antigo_q,
                )
                if not _consulta_pre.get("permitido"):
                    _bloq_pre, _motivo_pre = True, str(_consulta_pre.get("motivo") or "dedup_persistente_hoje")
            if _bloq_pre:
                _portal_marcar_barrado(item, texto=texto, motivo=_motivo_pre)
                continue
            prioridade = _prioridade_resultados_oferta(texto, resultados)
            avaliados.append((prioridade, ordem, item, texto, resultados, preco_atual_q, preco_antigo_q, link_cand, titulo_norm_portal))
        except Exception as e:
            log.debug("Erro avaliando portal: %s", e)
    avaliados.sort(key=lambda x: (x[0], x[1]))
    for _, _, item, texto, resultados, preco_atual_q, preco_antigo_q, link_prod, titulo_norm_portal in avaliados:
        try:
            chave = chave_dedup(texto, link_prod or "")
            nao_resolvido = object()
            resolvido = nao_resolvido
            origem = item.get("origem") or "Portal"
            canal = item.get("canal") or f"Fonte: {origem}"
            for resultado in resultados:
                destino = resultado.get("chat_id")
                escopo = resultado.get("escopo")
                preco = resultado.get("preco")
                tipo = resultado.get("tipo")
                _preco_trava_portal = preco if preco is not None else preco_atual_q
                _bloq_portal, _motivo_portal = validar_travas_e_bloqueios(
                    texto, _preco_trava_portal, preco_antigo_q, link=link_prod,
                    origem=origem, canal=canal,
                )
                if _bloq_portal:
                    log.info(
                        "TRAVA v9.4 (Portal rapido): bloqueado (%s) origem=%s",
                        _motivo_portal, origem,
                    )
                    _portal_marcar_barrado(item, texto=texto, motivo=_motivo_portal)
                    continue
                _canonical_portal = _gerar_canonical_product_id(texto, link_prod or "")
                _consulta_portal = consultar_dedup_unico(
                    titulo_norm_portal,
                    link=link_prod or "", preco=_preco_trava_portal,
                    preco_original=preco_antigo_q,
                )
                if not _consulta_portal.get("permitido"):
                    _portal_marcar_barrado(item, texto=texto, motivo=str(_consulta_portal.get('motivo') or 'dedup'))
                    continue
                deve_enviar, preco_anterior_prod, assinatura_prod, reserva_prod = reservar_envio_produto(
                    texto, preco, link_prod or "", chat_id=escopo
                )
                if not deve_enviar:
                    _portal_marcar_barrado(item, texto=texto, motivo="reserva_produto")
                    continue
                if not assinatura_prod and ja_enviado(_namespace_produto_chat(chave, escopo)):
                    desfazer_reserva_produto(assinatura_prod, reserva_prod)
                    _portal_marcar_barrado(item, texto=texto, motivo="ja_enviado")
                    continue
                _deadline_item = time.monotonic() + 2.5
                if resolvido is nao_resolvido:
                    resolvido = resolver_oferta_portal(
                        link_prod or "", origem=origem,
                        timeout=max(0.4, min(2.0, _deadline_item - time.monotonic())),
                    )
                link_destino, cupom_pagina = resolvido
                link_destino = _limpar_link_para_envio(
                    link_destino, origem=origem, _deadline=_deadline_item
                )
                if not link_destino or not _eh_link_produto_direto(link_destino):
                    fallback_link = _link_fallback_oferta(link_prod, item)
                    if fallback_link:
                        link_destino = fallback_link
                        log.info("Oferta de portal: resolvedor falhou, usando URL original limpa (%s): %s", origem, link_destino)
                    else:
                        log.info("Oferta de portal descartada sem URL direta de loja (%s): %s", origem, link_prod)
                        _registrar_falha_item(
                            "link_invalido",
                            link=link_prod,
                            titulo=(limpar_nome_produto(texto) or "")[:200],
                        )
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
    global _PORTAL_CICLO_EM_ANDAMENTO, _PORTAL_CICLO_ULTIMO_TS
    log.info("Ciclo continuo %s ATIVO (a cada 8s, 6 agregadores com SEMAFORO_SCRAPERS=4; 5 lojas diretas desligadas).", BOT_VERSION)
    while True:
        iniciou = False
        try:
            agora = time.time()
            with _PORTAL_CICLO_LOCK:
                if _PORTAL_CICLO_EM_ANDAMENTO:
                    log.info("Ciclo continuo v6: ciclo anterior ainda em andamento; pulando sobreposicao.")
                elif (agora - float(_PORTAL_CICLO_ULTIMO_TS or 0)) < _PORTAL_CICLO_COOLDOWN_SEG:
                    pass
                else:
                    _PORTAL_CICLO_EM_ANDAMENTO = True
                    _PORTAL_CICLO_ULTIMO_TS = agora
                    iniciou = True
            if iniciou:
                try:
                    novos, total = executar_ciclo_rapido_uma_vez()
                    if novos:
                        log.info("Ciclo continuo v6: %d alerta(s) novo(s) de %d item(ns).", novos, total)
                    else:
                        log.info("Ciclo continuo v6: ciclo sem alertas novos (extraidos=%d).", total)
                finally:
                    with _PORTAL_CICLO_LOCK:
                        _PORTAL_CICLO_EM_ANDAMENTO = False
                    try:
                        gc.collect()
                    except Exception:
                        pass
        except Exception as e:
            log.error("Erro no ciclo continuo v6 (isolado): %s", e)
            with _PORTAL_CICLO_LOCK:
                _PORTAL_CICLO_EM_ANDAMENTO = False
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
            async def _rodar_fonte():
                return await asyncio.wait_for(
                    loop.run_in_executor(executor, fn),
                    timeout=espera,
                )
            if nome == "Canais Telegram":
                retorno = await _rodar_fonte()
            else:
                async with SEMAFORO_SCRAPERS:
                    retorno = await _rodar_fonte()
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
            ("Gatry", lambda: buscar_gatry(max_items=max_por_fonte)),
            ("Pelando", lambda: buscar_pelando(max_items=max_por_fonte)),
            ("Promobit", lambda: buscar_promobit(max_items=max_por_fonte)),
            ("Hardmob", lambda: buscar_hardmob(max_items=max_por_fonte)),
            ("Adrenaline For Sale", lambda: _coletar_adrenaline_app(max_items=max_por_fonte)),
            ("Pechinchou", lambda: _coletar_pechinchou_app(max_items=max_por_fonte)),
        ]
        timeouts = {nome: (3.5 if nome == "Gatry" else 12.0) for nome, _fn in fontes}
    else:
        # v10.6: somente agregadores (5 lojas diretas desligadas).
        fontes = [
            ("Gatry", lambda: buscar_gatry(max_items=max_por_fonte)),
            ("Pelando", lambda: buscar_pelando(max_items=max_por_fonte)),
            ("Promobit", lambda: buscar_promobit(max_items=max_por_fonte)),
            ("Hardmob", lambda: buscar_hardmob(max_items=max_por_fonte)),
            ("Adrenaline For Sale", lambda: _coletar_adrenaline_app(max_items=max_por_fonte)),
            ("Pechinchou", lambda: _coletar_pechinchou_app(max_items=max_por_fonte)),
        ]
        timeouts = {nome: (3.5 if nome == "Gatry" else 9.0) for nome, _fn in fontes}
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
        saida_async = _executar_no_loop_scrapers(_coletar_ofertas_completas_async(fontes, timeouts))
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
                if _dia_br_de_ts(ts_item) != _hoje_br():
                    _link_it = str(item.get("link") or extrair_primeiro_link(texto) or "").strip()
                    _ok_q, _pq, _pcq = _oferta_antiga_com_queda_historico(
                        texto, item.get("preco"), link=_link_it,
                        titulo=str(item.get("titulo") or ""),
                    )
                    if not _ok_q:
                        por_fonte[nome]["fora_janela"] += 1
                        log.info(
                            "[FLUXO] Canal=%s | Titulo=%s | Status=BARRADO: oferta_dia_anterior",
                            nome, (limpar_nome_produto(texto) or texto)[:60].replace("\n", " "),
                        )
                        continue
                else:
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
        if _item_falha_recente(
            link=item.get("link") or extrair_primeiro_link(texto),
            titulo=(limpar_nome_produto(texto) or "")[:200],
        ):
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
                    link_limpo_item = _link_telegram_copia_e_cola(link_bruto_item)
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
                    texto, _preco_trava, preco_antigo_q, link=link_prod,
                    origem=origem, canal=canal,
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
                eh_item_telegram = (
                    frente == "Canais Telegram"
                    or _eh_origem_telegram_app(origem, canal)
                    or str(item.get("origem") or "").strip().lower().startswith("telegram")
                )
                if eh_item_telegram:
                    link_destino = _link_telegram_copia_e_cola(link_prod)
                    cupom_pagina = ""
                    if not link_destino:
                        log.info("Varredura: oferta Telegram sem link original valido (%s): %s", origem, link_prod)
                        _registrar_falha_item(
                            "link_invalido",
                            link=link_prod,
                            titulo=(limpar_nome_produto(texto) or "")[:200],
                        )
                        desfazer_reserva_produto(assinatura_prod, reserva_prod)
                        falhou_link = True
                        continue
                else:
                    _deadline_item = time.monotonic() + 2.5
                    if resolvido is nao_resolvido:
                        resolvido = resolver_oferta_portal(
                            link_prod or "", origem=origem,
                            timeout=max(0.4, min(2.0, _deadline_item - time.monotonic())),
                        )
                    link_destino, cupom_pagina = resolvido
                    link_destino = _limpar_link_para_envio(
                        link_destino, origem=origem, _deadline=_deadline_item
                    )
                    if not link_destino or not _eh_link_produto_direto(link_destino):
                        fallback_link = _link_fallback_oferta(link_prod, item)
                        if fallback_link:
                            link_destino = fallback_link
                            log.info("Varredura: resolvedor falhou, usando URL original limpa (%s): %s", origem, link_destino)
                        else:
                            log.info("Varredura: oferta sem URL direta de loja (%s): %s", origem, link_prod)
                            _registrar_falha_item(
                                "link_invalido",
                                link=link_prod,
                                titulo=(limpar_nome_produto(texto) or "")[:200],
                            )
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
                    if not link:
                        continue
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
    # v10.6: API direta api.mercadolibre.com DESLIGADA.
    return []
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
    # v10.6: HTML/API direto do Mercado Livre DESLIGADO.
    return []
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
            permalink = str(item.get("permalink") or "").strip()
            if not permalink:
                log.info("Oferta ML descartada sem permalink real (nao montar link manual): id=%s", item_id)
                continue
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
                    desfazer_reserva_produto(assinatura_prod, reserva_prod)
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
                    time_node = wrap.select_one("time[datetime]")
                    data_iso_msg = time_node.get("datetime") if time_node else ""
                    ts_msg_web = _timestamp_de_campo_data(data_iso_msg) or time.time()
                    encontrados.append({
                        "canal": canal,
                        "texto": texto,
                        "link": link_produto,
                        "link_cupom": (link_cupom if link_cupom and link_cupom != link_produto else ""),
                        "cupom": extrair_cupom(texto),
                        "id": data_post or hashlib.sha1(texto.encode("utf-8", errors="ignore")).hexdigest()[:16],
                        "foto": foto,
                        "ts": ts_msg_web,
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
            link_envio = _link_telegram_copia_e_cola(link)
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
                    desfazer_reserva_produto(assinatura_prod, reserva_prod)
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
    log.info("Motor Mercado Livre direto DESLIGADO (v10.6).")
    return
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
        or os.getenv("ADMIN_USER_ID", "").strip()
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
        # Resiliente a nova mensagem fixada: sempre confere o pinned atual antes de editar.
        msg_id = None
        try:
            info = _bot_api("getChat", {"chat_id": str(chat_id)}, timeout=10)
            pinned = info.get("pinned_message") if isinstance(info, dict) else None
            if isinstance(pinned, dict):
                pin_id = int(pinned.get("message_id") or 0) or None
                texto_pin = str(pinned.get("text") or pinned.get("caption") or "")
                if pin_id and "BACKUP_FILTROS_DINAMICOS" in texto_pin:
                    msg_id = pin_id
                    _BACKUP_MSG_ID = pin_id
                    _BACKUP_MSG_CHAT_ID = str(chat_id)
        except Exception:
            msg_id = None
        if not msg_id and str(_BACKUP_MSG_CHAT_ID or "") == str(chat_id) and _BACKUP_MSG_ID:
            msg_id = int(_BACKUP_MSG_ID)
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
                _BACKUP_MSG_ID = int(msg_id)
                _BACKUP_MSG_CHAT_ID = str(chat_id)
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
        dados = json.loads(FILTROS_DINAMICOS_PATH.read_text(encoding="utf-8-sig") or "{}")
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
    liberados = {_normalizar_para_termos(t) for t in (escopo.get("liberados_override") or [])}
    dyn = {_normalizar_para_termos(t) for t in (escopo.get("bloqueados_total") or [])}
    for chave in ("bloqueados_ate", "bloqueados_acima"):
        for entrada in escopo.get(chave) or []:
            if isinstance(entrada, dict):
                dyn.add(_normalizar_para_termos(entrada.get("termo")))
    so_bug = _normalizar_lista_travas_so_bug(escopo.get("travas_so_bug") or [])
    escopo["travas_so_bug"] = so_bug
    so_bug_norm = {_normalizar_para_termos(x) for x in so_bug}
    alterou = False
    for entrada in escopo.get("bloqueados_ate") or []:
        if not isinstance(entrada, dict) or entrada.get("ativo") is False:
            continue
        if not _eh_relogio_smartwatch_so_bug(entrada.get("termo") or ""):
            continue
        try:
            if float(entrada.get("valor")) + 1e-9 < PRECO_MAX_RELOGIO_BUG:
                entrada["valor"] = PRECO_MAX_RELOGIO_BUG
                alterou = True
        except (TypeError, ValueError):
            entrada["valor"] = PRECO_MAX_RELOGIO_BUG
            alterou = True
    for padrao in _TRAVAS_SISTEMA_PADRAO:
        termo = str(padrao.get("termo") or "").strip()
        tn = _normalizar_para_termos(termo)
        if not tn or tn in liberados or tn in dyn or tn in so_bug_norm:
            continue
        if padrao.get("modo") == "ate":
            escopo.setdefault("bloqueados_ate", []).append({
                "termo": termo,
                "valor": float(padrao.get("valor") or 0),
                "ativo": True,
            })
            dyn.add(tn)
            alterou = True
        elif padrao.get("modo") == "total":
            escopo.setdefault("bloqueados_total", []).append(termo)
            dyn.add(tn)
            alterou = True
        elif padrao.get("modo") == "bug":
            so_bug.append(termo)
            so_bug_norm.add(tn)
            alterou = True
    escopo["travas_so_bug"] = so_bug
    return alterou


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
    texto_pin = str(pinned.get("text") or pinned.get("caption") or "")
    if "BACKUP_FILTROS_DINAMICOS" not in texto_pin:
        return False
    dados = _extrair_json_do_backup(texto_pin)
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
    elif not (
        _eh_link_redirecionamento_portal(link) or _eh_url_portal(link) or _eh_link_ml_curto_seguro(link)
    ):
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
    # v10.6: busca direta Mercado Livre DESLIGADA.
    return []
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
    # v10.6: busca direta Amazon DESLIGADA.
    return []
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
    # v10.6: busca direta Magalu DESLIGADA.
    return []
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
    # v10.6: busca direta Shopee DESLIGADA.
    return []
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
        "text": "🔔 Qual produto você quer monitorar?\n• Com limite de preço: ex: notebook loq até 4500 ou samsung tv ate 4000\n• Sem limite (qualquer valor): ex: mesa de jantar",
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
    _sincronizar_travas_ativas(chat_id)
    itens = []
    for indice, entrada in enumerate(list(TRAVAS_ATIVAS)):
        if not isinstance(entrada, dict):
            continue
        termo = str(entrada.get("termo") or "").strip()
        if not termo:
            continue
        modo = entrada.get("modo")
        valor = entrada.get("valor")
        ativo = bool(entrada.get("ativo", True))
        if not ativo:
            icone, regra = "⏸️", "Inativa"
        elif modo == "ate" and valor is not None:
            icone, regra = "🚫", f"Máx. R$ {_valor_formatado_simples(valor)}"
        elif modo == "acima" and valor is not None:
            icone, regra = "🚫", f"Bloq. acima R$ {_valor_formatado_simples(valor)}"
        elif modo == "total":
            icone, regra = "⛔", "Bloq. Total"
        else:
            icone, regra = "🚨", "Só Bug"
        fid = entrada.get("fid") or _fid_filtro(termo)
        itens.append({
            "origem": entrada.get("origem") or "padrao",
            "id": fid,
            "fid": fid,
            "indice": indice,
            "termo": termo,
            "modo": modo,
            "valor": valor,
            "ativo": ativo,
            "icone": icone,
            "regra": regra,
            "edit_cb": f"edit_trava:{indice}",
            "del_cb": f"del_trava:{indice}",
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


TRAVAS_POR_PAGINA = 12


def _montar_aba_travas_bloqueios(chat_id=None, pagina=1):
    itens = _montar_itens_travas_e_bloqueios(chat_id)
    total = len(itens)
    ativas = sum(1 for it in itens if it.get("ativo", True))
    total_paginas = max(1, (total + TRAVAS_POR_PAGINA - 1) // TRAVAS_POR_PAGINA)
    try:
        pag = int(pagina)
    except (TypeError, ValueError):
        pag = 1
    pag = max(1, min(pag, total_paginas))
    inicio = (pag - 1) * TRAVAS_POR_PAGINA
    fim = min(total, inicio + TRAVAS_POR_PAGINA)
    fatia = list(enumerate(itens))[inicio:fim]
    linhas = [
        f"🔒 <b>TRAVAS &amp; BLOQUEIOS ATIVOS ({ativas}/{total})</b> <code>[{BOT_VERSION}]</code>",
        f"Página {pag}/{total_paginas}",
        "",
    ]
    for indice, it in fatia:
        linha = f"{indice + 1}. {it['icone']} <b>{html.escape(str(it['termo']))}</b> — {html.escape(str(it['regra']))}"
        if not it.get("ativo", True):
            linha += " (inativa)"
        linhas.append(linha)
    if not fatia:
        linhas.append("Nenhuma trava ativa.")
    linhas.append("")
    linhas.append("Toque em ✏️ para editar (valor, <code>bug</code>, <code>total</code> ou <code>liberar</code>) ou em 🗑️ para remover:")
    texto = "\n".join(linhas)
    if len(texto) > 4096:
        texto = texto[:4093].rstrip() + "…"
    teclado = []
    for indice, it in fatia:
        rotulo = _truncar_texto_botao(f"{it['icone']} {it['termo']} ({it['regra']}) • ✏️")
        teclado.append([
            {"text": rotulo, "callback_data": f"edit_trava:{indice}"},
            {"text": "🗑️", "callback_data": f"del_trava:{indice}"},
        ])
    nav = []
    if pag > 1:
        nav.append({"text": "⬅️ Anterior", "callback_data": f"travas_pg:{pag - 1}"})
    if pag < total_paginas:
        nav.append({"text": "Próxima ➡️", "callback_data": f"travas_pg:{pag + 1}"})
    if nav:
        teclado.append(nav)
    teclado.append([
        {"text": "🔙 Voltar ao Painel", "callback_data": "voltar_painel_comandos"},
    ])
    return texto, {"inline_keyboard": teclado}


def _montar_painel_comandos(chat_id=None):
    alertas = _montar_itens_alertas_painel(chat_id)
    alertas_monitorados = [a for a in alertas if not a.get("apenas_bug")]
    travas_itens = _montar_itens_travas_e_bloqueios(chat_id)
    travas_ativas = sum(1 for it in travas_itens if it.get("ativo", True))

    texto = (
        f"⚙️ <b>PAINEL DE FILTROS E ALERTAS</b> <code>[{BOT_VERSION}]</code>\n\n"
        f"🔔 <b>Alertas monitorados:</b> {len(alertas_monitorados)}\n"
        f"🔒 <b>Travas & Bloqueios ativos:</b> {travas_ativas}\n\n"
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
        {"text": f"🔒 Travas & Bloqueios ({travas_ativas})", "callback_data": "abrir_travas_bloqueios"},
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
    if data.startswith("travas_pg:"):
        try:
            try:
                pagina_alvo = int(data.split(":", 1)[1])
            except (TypeError, ValueError):
                pagina_alvo = 1
            texto_aba, teclado_aba = _montar_aba_travas_bloqueios(escopo, pagina=pagina_alvo)
            editado = False
            if message_id:
                editado = _editar_mensagem_painel(chat_id, message_id, texto_aba, teclado_aba)
            if not editado:
                _bot_enviar_mensagem(chat_id, texto_aba, reply_markup=teclado_aba)
        except Exception as e:
            log.exception("Falha ao paginar Travas & Bloqueios: %s", e)
            responder("❌ Não foi possível abrir a página. Use /comandos novamente.", destaque=True)
        return
    if data == "abrir_travas_bloqueios":
        try:
            texto_aba, teclado_aba = _montar_aba_travas_bloqueios(escopo, pagina=1)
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
                            _metricas_runtime_inc("watchdog_reinicios")
                            with _RUNTIME_METRICS_LOCK:
                                _RUNTIME_METRICS["ultimo_reinicio_watchdog"] = f"{nome}: thread_morta"
                            log.warning("[WATCHDOG] reiniciando %s motivo=thread_morta", nome)
                        except Exception as e_th:
                            log.error("[WATCHDOG 24H THREAD] Falha reiniciando %s: %s", nome, e_th)
            except Exception as e_sup:
                log.error("[WATCHDOG 24H THREAD] Erro no supervisor: %s", e_sup)
                time.sleep(5)

    # v10.4: worker unico da fila de envio sempre ativo (cadencia 1.2s)
    _iniciar_thread_supervisionada("worker-fila-envio", motor_worker_fila_envio)

    if not telethon_ativo:
        with _KEEPALIVE_LOCK:
            if not _KEEPALIVE_THREAD_INICIADA:
                _KEEPALIVE_THREAD_INICIADA = True
                _iniciar_thread_supervisionada("keepalive-render", motor_keepalive_render)
        # v10.6: motor Mercado Livre direto desligado.
    else:
        log.info("Keep-alive Render assincrono ativo no loop Telethon (thread sincrona nao duplicada).")

    # Ciclo continuo v7.1-TURBO: roda em thread propria, independente do Telethon.
    _iniciar_thread_supervisionada("motor-ciclo-v6", motor_pelando_promobit)

    # fallback web publico so quando Telethon nao estiver ativo
    if not telethon_ativo:
        _iniciar_thread_supervisionada("motor-tg-web", motor_telegram_web)
        log.info("Motor Telegram Web habilitado (fallback, sem Telethon ativo).")
    else:
        log.info("Telethon ativo: fallback web t.me/s desativado (modo tempo real).")

    def run_tg():
        try:
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
            loop.run_until_complete(motor_telegram())
        except Exception as e:
            log.error("Thread Telegram MTProto morreu: %s", e)

    _iniciar_thread_supervisionada("motor-telegram", run_tg)
    if os.getenv("TELEGRAM_TOKEN", "").strip():
        _iniciar_thread_supervisionada("motor-comandos-bot", motor_comandos_telegram)
        _iniciar_thread_supervisionada("motor-alertas-monitorados", motor_alertas_monitorados)

    _iniciar_thread_supervisionada("watchdog-pesquisa-24h-threads", _supervisor_threads_24h)
    log.info("Motores %s iniciados (ciclo 8s + keepalive + TG MTProto + painel + watchdog 24h).", BOT_VERSION)


atexit.register(_flush_persistencias_pendentes)


if __name__ == "__main__":
    try:
        iniciar_motores()
        port = int(os.getenv("PORT", "8080"))
        try:
            app.run(host="0.0.0.0", port=port, debug=False, use_reloader=False)
        finally:
            _flush_persistencias_pendentes()
    except Exception as e:
        log.error("Falha fatal no boot: %s", e)
        _flush_persistencias_pendentes()
        while True:
            time.sleep(60)

