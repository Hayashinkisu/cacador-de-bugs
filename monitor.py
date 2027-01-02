import asyncio
import concurrent.futures
import gc
import html
import json
import os
import re
import sys
import threading
import time
import unicodedata
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import unquote, urljoin, urlparse
from zoneinfo import ZoneInfo

import requests
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent
CONFIG_PATH = BASE_DIR / "config.json"
ALERTADOS_PATH = BASE_DIR / "alertados.json"
SENT_CATALOG_PATH = BASE_DIR / "sent_catalog.json"
ENVIADOS_HOJE_PATH = BASE_DIR / "enviados_hoje.json"
BOT_VERSION = "v11.22"
_TZ_BR = ZoneInfo("America/Sao_Paulo")
_FOTO_FALHA_CACHE_MON = {}
_FOTO_FALHA_CACHE_MON_LOCK = threading.Lock()
_FOTO_FALHA_TTL_MON = 900.0
_FOTO_FALHA_MAX_MON = 300
_RETRY_LEVE_PAUSA_MON = 0.6
_FOTO_TIMEOUT_MON = 3.5


def _timeout_http_mon(timeout=None, padrao=2.0):
    if isinstance(timeout, tuple):
        return timeout
    try:
        limite = float(timeout if timeout is not None else padrao)
    except (TypeError, ValueError):
        limite = padrao
    if limite <= 0:
        limite = padrao
    return (min(1.5, limite), min(limite, 2.0))

# Cache em memória para títulos e @username dos canais (evita event.get_chat() a cada mensagem)
# Tamanho limitado com TTL para evitar crescimento infinito de RAM
_cache_titulos_canais = {}
_cache_titulos_max = 200  # máximo de entradas no cache
_cache_titulos_ttl = {}  # timestamp por chave para TTL 6h


def _obter_titulo_canal(chat_id, titulo="", username=""):
    """Retorna título do canal usando cache, evitando get_chat() repetido."""
    if chat_id in _cache_titulos_canais:
        reg = _cache_titulos_canais[chat_id]
        ts = _cache_titulos_ttl.get(chat_id)
        if ts and time.time() - ts > 21600:  # 6h em segundos
            _cache_titulos_canais.pop(chat_id, None)
            _cache_titulos_ttl.pop(chat_id, None)
            return titulo, username
        return reg.get("titulo", titulo), reg.get("@username", username)
    # Cache miss - armazenar o que temos
    _cache_titulos_canais[chat_id] = {"titulo": titulo, "@username": username}
    _cache_titulos_ttl[chat_id] = time.time()
    return titulo, username


def _atualizar_cache_titulo(chat_id, titulo, username):
    """Atualiza cache após recebimento de mensagem."""
    if len(_cache_titulos_canais) >= _cache_titulos_max:
        # Remove primeira entrada (FIFO) para manter tamanho limitado
        primeiro_key = next(iter(_cache_titulos_canais))
        del _cache_titulos_canais[primeiro_key]
        _cache_titulos_ttl.pop(primeiro_key, None)
    _cache_titulos_canais[chat_id] = {"titulo": titulo, "@username": username}
    _cache_titulos_ttl[chat_id] = time.time()


def _hoje_br():
    return datetime.now(_TZ_BR).strftime("%Y-%m-%d")


_BUSCA_INTERNET_CONTAGEM = {
    "ML": 0, "KaBuM": 0, "Pelando": 0, "Gatry": 0, "Promobit": 0, "Hardmob": 0,
}


def _registrar_busca_internet_mon(fonte, quantidade):
    chave = str(fonte or "").strip()
    if chave not in _BUSCA_INTERNET_CONTAGEM:
        return
    try:
        total = int(quantidade or 0)
    except (TypeError, ValueError):
        total = 0
    _BUSCA_INTERNET_CONTAGEM[chave] = max(0, total)


def _log_busca_internet_mon():
    c = _BUSCA_INTERNET_CONTAGEM
    print(
        f"[BUSCA INTERNET] ML: {c.get('ML', 0)} | KaBuM: {c.get('KaBuM', 0)} | "
        f"Pelando: {c.get('Pelando', 0)} | Gatry: {c.get('Gatry', 0)} | "
        f"Promobit: {c.get('Promobit', 0)} | Hardmob: {c.get('Hardmob', 0)}",
        flush=True,
    )

REEFAPI_URL = "https://api.reefapi.com/mercadolibre/v1/{action}"
TELEGRAM_API_URL = "https://api.telegram.org/bot{token}/{metodo}"

PROMOBIT_BASE = "https://www.promobit.com.br"
PROMOBIT_LOJAS = {
    "Amazon": "amazon",
    "Mercado Livre": "mercado-livre",
    "Magazine Luiza": "magazine-luiza",
    "Shopee": "shopee",
    "KaBuM": "kabum",
}
PROMOBIT_CATEGORIAS = {
    2: "smartphones-tablets-e-telefones",
    1: "informatica",
    3: "eletronicos-audio-e-video",
}

PELANDO_BASE = "https://www.pelando.com.br"
PELANDO_API_URL = (
    "https://api-web.pelando.com.br/feed/v2/recents?limit=50&hideExpired=true"
)

TELEGRAM_CANAIS_PADRAO = [
    "leedpromocoes",
    "promotopzeratododia",
    "ofertaperfeita",
    "pelandobr",
    "jptechofertasgerais",
    "jptechnotebooks",
]
TELEGRAM_CANAIS_ALIASES = {
    "jptechofertasgerais": "jptechofertasgerais",
    "jptechofertasnotebooks": "jptechnotebooks",
    "leedpromocoes": "leedpromocoes",
}
CANAIS_NOTEBOOKS_OBRIGATORIOS_MON = (
    "jptechofertasgerais",
    "jptechnotebooks",
    "leedpromocoes",
)
TELEGRAM_PUBLICO_URL = "https://t.me/s/{canal}"


def _resolver_canal_telegram_web(valor):
    bruto = str(valor or "").strip()
    if not bruto:
        return ""
    limpo = re.sub(r"^https?://t\.me/(?:s/)?", "", bruto, flags=re.IGNORECASE)
    limpo = re.sub(r"^t\.me/(?:s/)?", "", limpo, flags=re.IGNORECASE)
    limpo = limpo.lstrip("@").strip("/")
    chave = unicodedata.normalize("NFKD", limpo.lower())
    chave = "".join(c for c in chave if not unicodedata.combining(c))
    chave = re.sub(r"[^a-z0-9]", "", chave)
    if chave in TELEGRAM_CANAIS_ALIASES:
        return TELEGRAM_CANAIS_ALIASES[chave]
    if re.fullmatch(r"[A-Za-z0-9_]+", limpo):
        return limpo
    return ""


def chat_id_notebooks_mon():
    admin = os.getenv("ADMIN_USER_ID", "").strip()
    if admin:
        return admin
    return os.getenv("TELEGRAM_CHAT_ID_NOTEBOOKS", "").strip() or "-5394310388"

TIMEOUT = 3.5
PAGINA_TIMEOUT = 2.0

LOCK = asyncio.Lock()


def _obter_modulo_unico():
    for nome in ("app", "__main__"):
        mod = sys.modules.get(nome)
        if mod is not None and hasattr(mod, "ENVIADOS_HOJE_UNICO"):
            return mod
    import importlib
    return importlib.import_module("app")


_MOD_DEDUP_UNICO = _obter_modulo_unico()
ENVIADOS_HOJE_UNICO = _MOD_DEDUP_UNICO.ENVIADOS_HOJE_UNICO
LOCK_ENVIO_GLOBAL = _MOD_DEDUP_UNICO.LOCK_ENVIO_GLOBAL
_ENVIO_LOCK = LOCK_ENVIO_GLOBAL
_ENVIADOS_HOJE = ENVIADOS_HOJE_UNICO
_COLA_SEGURA_RAM = getattr(_MOD_DEDUP_UNICO, "_COLA_SEGURA_RAM", {})
ENVIADOS_HOJE_MON_PATH = ENVIADOS_HOJE_PATH
QUEDA_MINIMA_PRODUTO = 5.0
_ENVIADOS_HOJE_FILE_LOCK = threading.Lock()
_ENVIO_RATE_LOCK = threading.Lock()
_ENVIO_SEMAFORO = threading.Semaphore(4)
_ULTIMO_ENVIO_TG_TS = [0.0]
_semaphore_envio = asyncio.Semaphore(4)
_fila_envio = asyncio.Queue()
_RATE_LIMITE_ENVIO_SEGUNDOS = 0.8


def reservar_oferta_dia_unico(*args, **kwargs):
    return _MOD_DEDUP_UNICO.reservar_oferta_dia_unico(*args, **kwargs)


def consultar_dedup_unico(*args, **kwargs):
    return _MOD_DEDUP_UNICO.consultar_dedup_unico(*args, **kwargs)


def confirmar_oferta_dia_unico(*args, **kwargs):
    return _MOD_DEDUP_UNICO.confirmar_oferta_dia_unico(*args, **kwargs)


def cancelar_oferta_dia_unico(*args, **kwargs):
    return _MOD_DEDUP_UNICO.cancelar_oferta_dia_unico(*args, **kwargs)


def aplicar_tag_baixou_preco(*args, **kwargs):
    return _MOD_DEDUP_UNICO.aplicar_tag_baixou_preco(*args, **kwargs)

CONFIG_FONTES = [
    "promobit", "pelando", "reefapi", "telegram", "kabum",
    "kabum_ofertas", "pichau", "terabyte", "casas_bahia", "ponto",
    "extra", "fast_shop", "nike", "adidas", "netshoes", "centauro",
]

PALAVRAS_BUG = re.compile(
    r"\b(?:bug|erro|relampago|imperdivel|menor preco)\b"
)
DESCONTO_GERAL_MINIMO = 0.0
PRECO_ORIGINAL_MINIMO = 0.0
DESCONTO_PRIORIDADE_NOTEBOOK = 50.0
ECONOMIA_PRIORIDADE_NOTEBOOK = 1500.0

TIMEOUT = 3.5
PAUSA_TELEGRAM = 0.3
PAGINA_TIMEOUT = 2.0
PROMOBIT_LINK_TIMEOUT = 4

PADROES_CONFIG = {
    "desconto_minimo_percentual": 0.0,
    "preco_original_minimo": 0.0,
    "preco_minimo_seguranca": 1.0,
    "nota_minima_produto": 4.5,
    "avaliacoes_minimas": 50.0,
    "reefapi_max_pages": 5.0,
    "max_candidatos_por_execucao": 5.0,
    "max_alertas_por_execucao": 5.0,
}

PADRAO_IGNORADO = re.compile(
    r"\b(?:capas?|fontes?|carregador(?:es)?|peliculas?|suportes?|cabos?|"
    r"coolers?|water\s*-?\s*coolers?|"
    r"adaptador(?:es)?|pecas?|defeitos?|sucatas?|usados?|vitrines?|"
    r"reembalad[oa]s?|seminov[oa]s?|mostruarios?|open[\s-]?box|"
    r"controles?[\s-]+remotos?)\b"
)

TITULOS_GENERICOS = {
    "monitorar esse produto",
    "abrir oferta",
    "bug",
    "promocao",
}

TERMOS_TECLADO = ("teclado", "keyboard")
TERMOS_RELOGIO = (
    "relogio",
    "smartwatch",
    "smartband",
    "galaxy fit",
    "mi band",
    "watch",
)
TERMOS_AUDIO = ("headset", "headphone")
PADRAO_FONE = re.compile(r"\b(?:fones?|earbuds?|tws)\b")
PADRAO_MOUSE = re.compile(r"\bmouses?\b")
PADRAO_MOUSEPAD = re.compile(r"\bmouses?\s*-?\s*pads?\b")
TERMOS_CONTROLE = ("controle", "joystick", "gamepad")
EXCECOES_CONTROLE = ("controle remoto", "ar condicionado", "tv")
TERMOS_PLACA_MAE = (
    "placa mae", "placa-mae", "motherboard", "b450", "b550", "b650", "b850",
    "a520", "h610", "b760", "z790", "am4", "am5", "lga 1700", "lga 1851",
)
TERMOS_AR_CONDICIONADO = (
    "ar condicionado", "ar-condicionado", "split", "inverter", "btus", "maxcomfort",
)
TERMOS_BRINQUEDO = (
    "brinquedo", "brinquedos", "boneco", "boneca", "lego", "hot wheels",
    "nerf", "funko", "hasbro", "mattel", "barbie", "pelucia",
    "mini moto", "moto eletrica infantil", "triciclo infantil",
    "carrinho eletrico", "playmobil", "pista infantil", "jogo de tabuleiro",
    "blocos de montar", "bloco de montar", "brick shop", "brick", "mega construx",
    "mega bloks", "action figure", "massa de modelar", "play-doh", "quebra-cabeca",
    "quebra cabeça", "jogo de tabuleiro", "bicicleta aro 12", "bicicleta aro 14",
    "bicicleta aro 16",
)
TERMOS_PROCESSADOR = (
    "processador", "cpu", "ryzen", "intel core", "core i3", "core i5",
    "core i7", "core i9", "core ultra", "xeon",
)
TERMOS_RAM = ("memoria ram", "ddr4", "ddr5", "dimm")
TERMOS_RAM_NOTEBOOK = ("notebook", "laptop", "sodimm")
TERMOS_PECA_PC = (
    "placa de video",
    "placa de vídeo",
    "rtx",
    "gtx",
    "rx ",
    "radeon",
    "geforce",
    "gabinete",
    "monitor",
)
LIMITE_TECLADO = 50.0
LIMITE_RELOGIO = 350.0
LIMITE_AUDIO = 50.0
LIMITE_FONE = 40.0
LIMITE_MOUSE = 50.0
LIMITE_RAM_DESKTOP = 50.0
LIMITE_PECA_PC = 50.0
LIMITE_CONTROLE = 20.0
LIMITE_PLACA_MAE = 30.0
LIMITE_MICROONDAS = 100.0
LIMITE_LIQUIDIFICADOR = 100.0
LIMITE_PARFUM = 100.0
TERMOS_MICROONDAS = ("micro-ondas", "microondas", "micro ondas", "forno de microondas")
TERMOS_LIQUIDIFICADOR = ("liquidificador", "liquidificadores", "mixer", "blender")
TERMOS_PARFUM = ("parfum", "parfuns", "perfume", "perfumes")
TERMO_TRAVA_BRINQUEDOS_AGRUPADA = (
    "Brinquedo, lego, hot wheels, infantil, boneca, boneco, mini moto, "
    "triciclo, carrinho elétrico, nerf, pelúcia, skatenet, patinete, skate, "
    "patins, roller, bicicleta infantil, hoverboard, velocipede, gangorra, "
    "escorregador, piscina infantil, barraca infantil"
)
TRAVAS_SISTEMA_PADRAO = [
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

TRAVAS_ATIVAS = _MOD_DEDUP_UNICO.TRAVAS_ATIVAS
# Termos para "Peças Moto" (junto com Peças Auto em modo Só Bug)
_TERMOS_PECAS_MOTO = (
    "moto", "cg titan", "escapamento", "ponteira", "kit relacao", "capacete",
    "bauleto", "carenagem", "guidão", "pecas auto", "peca auto", "autopecas",
    "automotivo", "carro", "caminhao", "amortecedor", "pastilha de freio",
    "bateria automotiva", "oleo motor", "oleo de motor", "pneu", "pneus",
    "desforcimetro", "torqueador", "torquimetro", "soquete", "soquetes",
    "chave de roda", "macaco hidraulico", "retrovisor",
    "farol", "lente", "vidro", "espelho", "pneu moto", "kit corrente",
)
# Novos termos expandidos para reconhecer jogos de console/PC em modo Só Bug
_SINONIMOS_JOGOS_CONSOLE = (
    "ps5", "ps4", "playstation", "xbox", "series x", "series s", "nintendo switch",
    "switch 2", "midia fisica", "mídia física", "edicao padrao", "edição padrão",
    "deluxe edition", "steelbook", "jogo ", "game ", "ascensao do ronin",
    "ascensão do ronin", "rise of the ronin", "god of war", "spider-man",
    "the last of us", "horizon", "elden ring", "ea sports fc", "fifa", "gta",
    "resident evil", "final fantasy", "gran turismo", "zelda", "mario",
    "pokémon", "pokemon",
)

TRAVAS_BACKUP_PATH_MON = BASE_DIR / "REATOR" / "filtros_ativos_backup.json"
_TRAVAS_BACKUP_CACHE_MON = {"mtime": None, "dados": None, "ts": None}


def _carregar_backup_travas_mon():
    try:
        if not TRAVAS_BACKUP_PATH_MON.exists():
            return {}
        mtime = TRAVAS_BACKUP_PATH_MON.stat().st_mtime
        agora = time.time()
        cache_ts = _TRAVAS_BACKUP_CACHE_MON.get("ts")
        ttl_ultima_atualizacao = 600  # 10 minutos em segundos
        cache_vencido = cache_ts is not None and (agora - cache_ts) > ttl_ultima_atualizacao
        if _TRAVAS_BACKUP_CACHE_MON.get("mtime") == mtime and _TRAVAS_BACKUP_CACHE_MON.get("dados") is not None and not cache_vencido:
            return _TRAVAS_BACKUP_CACHE_MON["dados"]
        bruto = json.loads(TRAVAS_BACKUP_PATH_MON.read_text(encoding="utf-8-sig") or "{}")
        if not isinstance(bruto, dict):
            bruto = {}
        _TRAVAS_BACKUP_CACHE_MON["mtime"] = mtime
        _TRAVAS_BACKUP_CACHE_MON["dados"] = bruto
        _TRAVAS_BACKUP_CACHE_MON["ts"] = agora
        return bruto
    except Exception as e:
        log.warning("Falha ao ler backup de travas monitor %s: %s", TRAVAS_BACKUP_PATH_MON, e)
        return {}


FILTROS_DINAMICOS_PATH_MON = BASE_DIR / "filtros_dinamicos.json"
_FILTROS_DINAMICOS_CACHE_MON = {"mtime": None, "dados": None, "ts": None}


def _carregar_filtros_dinamicos_mon():
    """v11.0: le o mesmo filtros_dinamicos.json editado pelo painel do Telegram."""
    try:
        if not FILTROS_DINAMICOS_PATH_MON.exists():
            return {}
        mtime = FILTROS_DINAMICOS_PATH_MON.stat().st_mtime
        agora = time.time()
        cache_ts = _FILTROS_DINAMICOS_CACHE_MON.get("ts")
        ttl_ultima_atualizacao = 300  # 5 minutos em segundos
        cache_vencido = cache_ts is not None and (agora - cache_ts) > ttl_ultima_atualizacao
        if _FILTROS_DINAMICOS_CACHE_MON.get("mtime") == mtime and _FILTROS_DINAMICOS_CACHE_MON.get("dados") is not None and not cache_vencido:
            return _FILTROS_DINAMICOS_CACHE_MON["dados"]
        bruto = json.loads(FILTROS_DINAMICOS_PATH_MON.read_text(encoding="utf-8-sig") or "{}")
        if not isinstance(bruto, dict):
            bruto = {}
        _FILTROS_DINAMICOS_CACHE_MON["mtime"] = mtime
        _FILTROS_DINAMICOS_CACHE_MON["dados"] = bruto
        _FILTROS_DINAMICOS_CACHE_MON["ts"] = agora
        return bruto
    except Exception as e:
        log.warning("Falha ao ler filtros_dinamicos.json monitor %s: %s", FILTROS_DINAMICOS_PATH_MON, e)
        return {}


def _limpar_sufixo_regra_trava_mon(termo):
    t = str(termo or "").strip()
    t = re.sub(r"\s*\(\s*s[oó]\s*bug\s*\)\s*$", "", t, flags=re.IGNORECASE)
    t = re.sub(r"\s*\(\s*bloqueado[^)]*\)\s*$", "", t, flags=re.IGNORECASE)
    t = re.sub(r"\s*(?:bloq\.?\s*total|bloqueio\s+total|bloqueado\s+total)\s*$", "", t, flags=re.IGNORECASE)
    return t.strip()


def _listas_travas_unificadas_mon():
    total, ate, acima, so_bug = [], [], [], []
    vistos = set()
    try:
        _MOD_DEDUP_UNICO._sincronizar_travas_ativas(None)
        entradas = list(getattr(_MOD_DEDUP_UNICO, "TRAVAS_ATIVAS", []) or [])
    except Exception:
        entradas = []
    for entrada in entradas:
        if not isinstance(entrada, dict) or not entrada.get("ativo", True):
            continue
        termo = str(entrada.get("termo") or "").strip()
        tn = _norm_so_bug_mon(_limpar_sufixo_regra_trava_mon(termo))
        if not tn:
            continue
        modo = str(entrada.get("modo") or "bug").strip().lower()
        if modo == "total":
            if ("total", tn) not in vistos:
                vistos.add(("total", tn))
                total.append(tn)
        elif modo in ("ate", "acima"):
            lista = ate if modo == "ate" else acima
            lista.append({"termo": termo, "valor": entrada.get("valor"), "ativo": True})
        else:
            if ("bug", tn) not in vistos:
                vistos.add(("bug", tn))
                so_bug.append(tn)
    return {"total": total, "ate": ate, "acima": acima, "so_bug": so_bug}


PALAVRAS_VAZIAS = {
    "a",
    "as",
    "com",
    "da",
    "das",
    "de",
    "do",
    "dos",
    "e",
    "em",
    "o",
    "os",
    "para",
}

PALAVRAS_PRODUTO_IGNORADAS = {
    "bug",
    "erro",
    "relampago",
    "imperdivel",
    "menor",
    "preco",
    "promocao",
    "promo",
    "oferta",
    "achado",
    "achadinho",
    "corre",
    "urgente",
    "monitorar",
    "produto",
    "abrir",
    "clique",
    "compre",
    "confira",
    "acesse",
    "link",
}

CHROME_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    ),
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

REEF_SESSION = requests.Session()
REEF_SESSION.headers.update(
    {
        "User-Agent": "MonitorBugsMercadoLivre/2.0",
        "Accept": "application/json",
    }
)

TELEGRAM_SESSION = requests.Session()

PROMOBIT_SESSION = requests.Session()
PROMOBIT_SESSION.headers.update(
    {
        **CHROME_HEADERS,
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Referer": "https://www.promobit.com.br/",
    }
)

PAGE_SESSION = requests.Session()
PAGE_SESSION.headers.update(
    {
        **CHROME_HEADERS,
        "Referer": "https://www.google.com/",
    }
)

PELANDO_SESSION = requests.Session()
PELANDO_SESSION.headers.update(
    {
        **CHROME_HEADERS,
        "Accept": "application/json, text/plain, */*",
        "Referer": "https://www.pelando.com.br/",
    }
)

TELEGRAM_PUBLICO_SESSION = requests.Session()
TELEGRAM_PUBLICO_SESSION.headers.update(
    {
        **CHROME_HEADERS,
        "Referer": "https://t.me/",
    }
)


def normalizar(texto):
    texto = unicodedata.normalize("NFKD", str(texto or ""))
    return "".join(c for c in texto if not unicodedata.combining(c)).lower()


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


def _compactar_para_trava_mon(texto):
    return re.sub(r"[^a-z0-9]", "", normalizar(texto))


def _titulo_eh_perfume(texto):
    norm = re.sub(r"[^a-z0-9]+", " ", normalizar(texto)).strip()
    if not norm:
        return False
    compacto = _compactar_para_trava_mon(norm)
    for termo in TERMOS_PARFUM_DIRETOS:
        tn = re.sub(r"[^a-z0-9]+", " ", normalizar(termo)).strip()
        if not tn:
            continue
        if re.search(r"(?<![a-z0-9])" + re.escape(tn) + r"(?:s|es)?(?![a-z0-9])", norm):
            return True
        tn_compacto = _compactar_para_trava_mon(tn)
        if len(tn_compacto) >= 4 and tn_compacto in compacto:
            return True
    if "perfumaria" in compacto or "parfumaria" in compacto:
        return True
    if re.search(r"\b\d+\s*(?:ml|mililitros?)\b", norm):
        for termo in TERMOS_PARFUM_MARCAS:
            tn = re.sub(r"[^a-z0-9]+", " ", normalizar(termo)).strip()
            if not tn:
                continue
            if re.search(r"(?<![a-z0-9])" + re.escape(tn) + r"(?:s|es)?(?![a-z0-9])", norm):
                return True
            tn_compacto = _compactar_para_trava_mon(tn)
            if len(tn_compacto) >= 4 and tn_compacto in compacto:
                return True
    return False


def para_numero(valor):
    if valor is None or isinstance(valor, bool):
        return None
    try:
        return float(valor)
    except (TypeError, ValueError):
        return None


def formatar_moeda(valor):
    numero = para_numero(valor)
    if numero is None:
        return "Não informado"
    texto = f"{numero:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")
    return f"R$ {texto}"


def _eh_numero_monetario_contexto(texto_ao_lado):
    """Verifica se um número está em contexto monetário (com R$, por, à vista, etc.).
    Retorna True se o número deve ser tratado como preço, False se é algo como polegadas."""
    if not texto_ao_lado:
        return False
    t = normalizar(texto_ao_lado)
    # Palavras que indicam que NÃO é preço (unidades técnicas / especificações de produto)
    nao_preco = ["pol", "polegada", "pol", "polegadas", "hz", "mp", "mah", "w", "gb", "tb", "ml", "l", "g", "kg", "cm", "mm", "v", "volts", "btus",
                 "tela", "display", "amoled", "oled", "ips", "screen", "monitor", "processador", "cpu", "ram", "ssd",
                 "bateria", "câmera", "camera", "zooom", "foco", "resolucao", "resolution", "refresh", "hz"]
    # Indicadores monetários que DEVEM aparecer para ser aceito como preço
    monetario_exigente = ["r$", "brl", "por ", "a partir de ", "por R$", "por BRL", "sai por", "fica por", "agora por"]
    # Palavras que indicam que não é preço (unidades técnicas isoladas)
    nao_preco_simples = ["pol", "polegada", "hz", "mp", "mah", "w", "gb", "tb", "ml", "l", "g", "kg", "cm", "mm", "v", "btus"]
    tem_tecnico = any(palavra in t for palavra in nao_preco_simples)
    # Verificar se há indicador monetário explícito EM QUALQUER LUGAR do texto
    tem_monetario_explicito = any(palavra in t for palavra in monetario_exigente)
    # Verificar se o número está próximo a especificação técnica (sem indicador monetário)
    # Padrões onde número vem após palavras de especificação
    padroes_especificacao = [
        r"(?<![a-z])(?:tela|display|screen|monitor)\s+r?\$?\s*\d",  # "tela R$ 6.59" ou "tela 6.59"
        r"(?<![a-z])(?:amoled|oled|ips)\s+r?\$?\s*\d",  # "amoled R$ 6.59"
        r"(?<![a-z])(?:polegadas|pol)\s+r?\$?\s*\d",  # "polegadas 6.59"
        r"(?<![a-z])(?:hz|mp|mah|gb|tb|w|watts|kg|litros|cm|mm|metros|v)\s+r?\$?\s*\d",  # specs with units
    ]
    # Se tem indicador monetário explícito, trata como preço (desde que nao seja espec de tela/medida pura)
    if tem_monetario_explicito:
        # Ainda verificar se nao eh especificacao tecnica pura sem contexto de preco
        for padrao in padroes_especificacao:
            if re.search(padrao, t):
                return False
        return True
    # Se tem palavra de unidade tecnica proxima SEM indicador monetario -> nao e preco
    if tem_tecnico and not tem_monetario_explicito:
        return False
    # Se e numero isolado sem contexto monetario claro -> nao captura
    return False


def carregar_json(caminho, padrao):
    if not caminho.exists():
        return padrao
    try:
        with caminho.open("r", encoding="utf-8") as arquivo:
            return json.load(arquivo)
    except (OSError, json.JSONDecodeError) as erro:
        print(f"[AVISO] Não foi possível ler {caminho.name}: {erro}", file=sys.stderr)
        return padrao


def carregar_config():
    global DESCONTO_GERAL_MINIMO, PRECO_ORIGINAL_MINIMO
    dados = carregar_json(CONFIG_PATH, {})
    if not isinstance(dados, dict):
        raise ValueError("config.json deve conter um objeto com as categorias")

    categorias_brutas = dados.get("categorias")
    if not isinstance(categorias_brutas, list):
        categorias_brutas = dados.get("ml_categorias_cobertura")
    if not isinstance(categorias_brutas, list):
        categorias_brutas = []

    categorias = []
    for item in categorias_brutas:
        if not isinstance(item, dict):
            continue
        category_id = str(item.get("id") or item.get("category_id") or "").strip()
        nome = str(item.get("nome") or category_id).strip()
        if not category_id:
            print(f"[AVISO] Categoria inválida ignorada: {item}", file=sys.stderr)
            continue
        categorias.append({"id": category_id, "nome": nome})

    if not categorias:
        categorias = [{"id": "MLB1000", "nome": "Eletrônicos"}]

    config = {"categorias": categorias}
    for chave, padrao in PADROES_CONFIG.items():
        valor = para_numero(dados.get(chave))
        if valor is None:
            valor = padrao
            print(f"[AVISO] Usando valor padrão para {chave}: {padrao}", file=sys.stderr)
        config[chave] = valor

    fontes_brutas = dados.get("fontes")
    if isinstance(fontes_brutas, list):
        fontes = [str(item).strip().lower() for item in fontes_brutas if str(item).strip()]
    else:
        fontes = ["promobit", "telegram"]
    fontes = [
        fonte
        for fonte in fontes
        if fonte in {"promobit", "pelando", "telegram", "reefapi", "kabum_ofertas", "pichau", "terabyte", "casas_bahia", "ponto", "extra", "fast_shop", "nike", "adidas", "netshoes", "centauro"}
    ]
    config["fontes"] = list(dict.fromkeys(fontes)) or ["promobit", "telegram"]

    canais_brutos = dados.get("telegram_canais")
    if not isinstance(canais_brutos, list):
        canais_brutos = dados.get("canais_telegram")
    if isinstance(canais_brutos, list):
        canais = []
        for item in canais_brutos:
            canal = _resolver_canal_telegram_web(item)
            if canal:
                canais.append(canal)
    else:
        canais = list(TELEGRAM_CANAIS_PADRAO)
    for canal_obrig in CANAIS_NOTEBOOKS_OBRIGATORIOS_MON:
        if canal_obrig not in canais:
            canais.append(canal_obrig)
    config["telegram_canais"] = list(dict.fromkeys(canais)) or list(TELEGRAM_CANAIS_PADRAO)

    categorias_promobit = dados.get("promobit_categorias")
    ids_promobit = []
    if isinstance(categorias_promobit, list):
        for item in categorias_promobit:
            try:
                ids_promobit.append(int(item))
            except (TypeError, ValueError):
                continue
    config["promobit_categorias"] = ids_promobit or [2, 1, 3]

    lojas_promobit = dados.get("promobit_lojas")
    if not isinstance(lojas_promobit, list):
        lojas_promobit = list(PROMOBIT_LOJAS)
    config["promobit_lojas"] = [
        str(item).strip()
        for item in lojas_promobit
        if str(item).strip() in PROMOBIT_LOJAS
    ] or list(PROMOBIT_LOJAS)

    config["fonte_dados"] = str(dados.get("fonte_dados") or "automático").strip()
    config["reefapi_site_id"] = str(dados.get("reefapi_site_id") or "MLB").strip().upper()
    config["reefapi_max_pages"] = max(1, min(10, int(config["reefapi_max_pages"])))
    config["max_candidatos_por_execucao"] = max(1, int(config["max_candidatos_por_execucao"]))
    config["max_alertas_por_execucao"] = max(1, int(config["max_alertas_por_execucao"]))

    if not 0 <= config["desconto_minimo_percentual"] <= 100:
        raise ValueError("desconto_minimo_percentual deve estar entre 0 e 100")
    if config["preco_original_minimo"] < 0 or config["preco_minimo_seguranca"] < 0:
        raise ValueError("Os preços mínimos não podem ser negativos")
    if not 0 <= config["nota_minima_produto"] <= 5:
        raise ValueError("nota_minima_produto deve estar entre 0 e 5")
    if config["avaliacoes_minimas"] < 0:
        raise ValueError("avaliacoes_minimas não pode ser negativo")

    DESCONTO_GERAL_MINIMO = float(config["desconto_minimo_percentual"])
    PRECO_ORIGINAL_MINIMO = float(config["preco_original_minimo"])
    return config


def carregar_alertados():
    dados = carregar_json(ALERTADOS_PATH, {})
    hoje = _hoje_br()
    if (
        isinstance(dados, dict)
        and dados.get("data") == hoje
        and isinstance(dados.get("ids"), list)
    ):
        return {str(item) for item in dados.get("ids") if item is not None}
    return set()


def salvar_alertados(ids):
    temporario = ALERTADOS_PATH.with_name(ALERTADOS_PATH.name + ".tmp")
    with temporario.open("w", encoding="utf-8") as arquivo:
        json.dump(
            {"data": _hoje_br(), "ids": sorted(str(i) for i in ids if i is not None)},
            arquivo,
            ensure_ascii=False,
            indent=2,
        )
        arquivo.write("\n")
    temporario.replace(ALERTADOS_PATH)


def _carregar_enviados_hoje_mon():
    hoje = _hoje_sao_paulo_mon()
    snap_fn = getattr(_MOD_DEDUP_UNICO, "_dedup_snapshot_hoje", None)
    if callable(snap_fn):
        try:
            snap = snap_fn()
            if isinstance(snap, dict) and isinstance(snap.get("itens"), dict):
                dados_snap = dict(snap)
                if dados_snap.get("data") != hoje:
                    dados_snap["data"] = hoje
                return dados_snap
        except Exception:
            pass
    dados = carregar_json(ENVIADOS_HOJE_PATH, {})
    if not isinstance(dados, dict) or dados.get("data") != hoje:
        return {"data": hoje, "itens": {}}
    if not isinstance(dados.get("itens"), dict):
        return {"data": hoje, "itens": {}}
    return dados


def _hoje_sao_paulo_mon():
    return datetime.now(_TZ_BR).strftime("%Y-%m-%d")


FRASES_CALLING_MON = (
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

def _remover_frases_chamada_mon(titulo):
    t = str(titulo or "")
    for frase in FRASES_CALLING_MON:
        t = t.replace(frase, "")
    t = re.sub(r"[^a-z0-9\s]", " ", t.lower())
    t = re.sub(r"\s+", " ", t).strip()
    return t

def _hash_foto_primeiros_bytes_mon(link, n=32):
    try:
        import hashlib
        import requests
        resp = requests.get(link, timeout=3)
        if resp.status_code == 200 and len(resp.content) >= n:
            return hashlib.md5(resp.content[:n]).hexdigest()[:16]
    except Exception:
        pass
    return ""

def _normalizar_palavras_chave_mon(texto):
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
    # remove letras soltas isoladas (o, c)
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
        if tok in stop:
            continue
        if len(tok) >= 2 or tok.isdigit():
            tokens.append(tok)
    return set(tokens)


def _regras_dedup_mon(titulo_novo, link_novo, preco_novo, titulo_antigo, link_antigo, preco_antigo):
    """Verifica Regras A, B, C para dedup_persistente_hoje no monitor.
    Retorna True se alguma regra bater (deve bloquear).
    """
    # Regra A: mesmo ID canônico ou URL limpa
    url_nova = url_limpa_dedup_mon(link_novo) if link_novo else ""
    url_ant = url_limpa_dedup_mon(link_antigo) if link_antigo else ""
    if url_nova and url_ant and url_nova == url_ant:
        return True

    # Regra B: mesmo preço (tolerância R$ 0,05) + mesma foto
    if preco_antigo is not None and preco_novo is not None:
        if abs(float(preco_novo) - float(preco_antigo)) <= 0.05:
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

    # Regra C: interseccao de palavras-chave
    if preco_antigo is not None and preco_novo is not None:
        if abs(float(preco_novo) - float(preco_antigo)) <= 0.05:
            kw_n = _normalizar_palavras_chave_mon(titulo_novo)
            kw_a = _normalizar_palavras_chave_mon(titulo_antigo)
            comum = kw_n.intersection(kw_a)
            if len(comum) >= 4:
                return True
            if len(kw_n) > 0 and len(kw_a) > 0:
                menor = kw_n if len(kw_n) <= len(kw_a) else kw_a
                maior = kw_a if len(kw_n) <= len(kw_a) else kw_n
                perc = len([t for t in menor if t in maior]) / len(menor) if len(menor) > 0 else 0
                if perc >= 0.65:
                    return True

    return False


def _chaves_dedup_mon(link, titulo=""):
    """Gera chaves de deduplicacao compatíveis com o sistema: amazon:<ASIN>, url:..., titulo:...".
    Retorna lista de chaves para verificar repeticao diaria.
    Inclui dedup por mesmo preço + palavras-chave similares.
    """
    import re as _re
    from urllib.parse import urlparse, parse_qsl
    
    chaves = []
    
    # Preco do item
    preco_item = None
    try:
        preco_item = float(link) if link else None
    except (TypeError, ValueError):
        pass
    
    # --- DEDUP POR MESMO PRECO + PALAVRAS-CHAVE SIMILAR (remover frases de chamada) ---
    preco_exato = round(preco_item, 2) if preco_item is not None and preco_item > 0 else None
    titulo_sem_chamada = _remover_frases_chamada_mon(titulo)
    titulo_norm = re.sub(r"[^a-z0-9]+", " ", titulo_sem_chamada).strip()
    tokens = [t for t in titulo_norm.split() if len(t) >= 3]
    titulo_key = "_".join(tokens[:6]) if tokens else ""
    
    # --- DEDUP POR MESMO PRECO + MESMA FOTO (hash MD5 dos primeiros bytes) ---
    hash_foto = ""
    if link and ("amazon." in link.lower() or "meli.la" in link.lower() or "amzlink" in link.lower()):
        hash_foto = _hash_foto_primeiros_bytes_mon(link)
    
    # Verificar Amazon ASIN
    if "amazon." in (link or "").lower():
        m = _re.search(r"/(?:dp|gp/product|gp/aw/d)/([A-Za-z0-9]{10})", link)
        if m:
            asin = m.group(1).upper()
            chaves.append(f"amazon:{asin}")
    
    # URL limpa (remover params de rastreamento)
    url_limpa = link or ""
    if url_limpa:
        try:
            p = urlparse(url_limpa)
            params_uteis = [(k, v) for k, v in parse_qsl(p.query, keep_blank_values) 
                          if k not in ("ref", "refinement_over", "language", "campaign", "utm_source", "utm_medium", "utm_campaign")]
            query_limpa = "&".join(f"{k}={v}" for k, v in params_uteis) if params_uteis else ""
            url_limpa = f"{p.scheme}://{p.netloc}{p.path}?{query_limpa}" if query_limpa else f"{p.scheme}://{p.netloc}{p.path}"
            if url_limpa not in chaves:
                chaves.append(f"url:{url_limpa}")
        except Exception:
            pass
    
    # Titulo normalizado (já com frases de chamada removidas)
    titulo_norm = (titulo or "").lower()
    titulo_norm = re.sub(r"[^a-z0-9]+", " ", titulo_norm).strip()
    tokens = [t for t in titulo_norm.split() if len(t) >= 3]
    titulo_simplificado = "_".join(tokens[:6]) if tokens else ""
    if titulo_simplificado:
        chaves.append(f"titulo:{titulo_simplificado[:120]}")
    
    # Chave de preco+titulo para dedup persistente hoje
    if preco_exato is not None and titulo_key:
        chaves.append(f"dedup_persistente_hoje:preco:{preco_exato:.2f}|titulo:{titulo_key}")
    if preco_exato is not None and hash_foto:
        chaves.append(f"dedup_persistente_hoje:preco:{preco_exato:.2f}|foto:{hash_foto}")
    
    return chaves


def _ja_enviado_hoje_canonico(chave):
    """Verificação rápida em memoria de enviados_hoje (< 1ms).
    APENAS verifica dicionario, Nao contem operacoes de rede.
    Retorna True se a chave ja foi enviada hoje.
    """
    with _ENVIO_LOCK:
        dados_hoje = _carregar_enviados_hoje_mon()
        itens_hoje = dados_hoje.get("itens") or {}
        return chave in itens_hoje


def _ja_enviado_hoje_canonico_rapido(chaves, itens_hoje):
    """Verifica rapidamente se alguma das chaves ja foi enviada hoje.
    Faz reload do dados_hoje para garantir visao mais atual.
    """
    with _ENVIO_LOCK:
        dados_hoje = _carregar_enviados_hoje_mon()
        itens_hoje_atual = dados_hoje.get("itens") or {}
        return any(c in itens_hoje_atual for c in chaves)


def _checar_repetido_hoje_mon(chaves, preco_val, chat_id=""):
    """Checa repeticao diaria em memoria/disco (<1ms), sem HTTP.
    Retorna (bloqueado, dados_hoje, itens_hoje, msgs_antigas).
    """
    chaves = [str(c) for c in (chaves or []) if c]
    with _ENVIO_LOCK:
        dados_hoje = _carregar_enviados_hoje_mon()
        itens_hoje = dados_hoje.get("itens") or {}
        chaves_antigas = [c for c in chaves if c in itens_hoje]
    if not chaves_antigas:
        return False, dados_hoje, itens_hoje, []
    registro_antigo = itens_hoje.get(chaves_antigas[0]) or {}
    preco_antigo = registro_antigo.get("preco")
    try:
        preco_antigo_num = float(preco_antigo) if preco_antigo is not None else None
    except (TypeError, ValueError):
        preco_antigo_num = None
    try:
        preco_atual_num = float(preco_val) if preco_val is not None else None
    except (TypeError, ValueError):
        preco_atual_num = None
    preco_val_limpo = preco_atual_num if preco_atual_num is None or preco_atual_num >= 50 else None
    preco_antigo_limpo = preco_antigo_num if preco_antigo_num is None or preco_antigo_num >= 50 else None
    pode_reenviar = (
        preco_val_limpo is not None and preco_val_limpo > 0
        and preco_antigo_limpo is not None and preco_antigo_limpo > 0
        and preco_val_limpo <= preco_antigo_limpo * 0.95
    )
    # v11.0: nunca repetir a mesma oferta dentro de 60 segundos (mesmo minuto)
    agora_ts = time.time()
    for chave_ant in chaves_antigas:
        reg_ant = itens_hoje.get(chave_ant) or {}
        try:
            ts_ant = float(reg_ant.get("ts") or 0)
        except (TypeError, ValueError):
            ts_ant = 0.0
        if ts_ant > 0 and (agora_ts - ts_ant) <= 60.0:
            pode_reenviar = False
            break
    if not pode_reenviar:
        return True, dados_hoje, itens_hoje, []
    msgs_antigas = []
    vistos = set()
    for chave_ant in chaves_antigas:
        reg_ant = itens_hoje.get(chave_ant) or {}
        par = (str(reg_ant.get("chat_id") or chat_id), reg_ant.get("message_id"))
        if par[1] and par not in vistos:
            vistos.add(par)
            msgs_antigas.append(par)
    return False, dados_hoje, itens_hoje, msgs_antigas


def _aplicar_rate_limit_envio_mon():
    with _ENVIO_RATE_LOCK:
        espera = _RATE_LIMITE_ENVIO_SEGUNDOS - (
            time.monotonic() - float(_ULTIMO_ENVIO_TG_TS[0] or 0.0)
        )
        if espera > 0:
            time.sleep(min(espera, _RATE_LIMITE_ENVIO_SEGUNDOS))
        _ULTIMO_ENVIO_TG_TS[0] = time.monotonic()


def _filtro_rapido_item_mon(item, chat_id=""):
    """Filtro de travas + repeticao do dia em 0ms, antes de qualquer HTTP."""
    if not isinstance(item, dict):
        return False, ""
    titulo = str(item.get("title") or item.get("titulo") or "").strip()
    preco = item.get("price")
    preco_original = item.get("original_price")
    link = str(item.get("permalink") or item.get("link") or item.get("url") or "").strip()
    bloq, motivo = validar_travas_e_bloqueios(titulo, preco, preco_original, link=link)
    if bloq:
        return True, f"trava:{motivo}"
    res = consultar_dedup_unico(titulo, link=link, preco=preco, preco_original=preco_original)
    if not res.get("permitido"):
        return True, res.get("motivo") or "dedup_persistente_hoje"
    return False, ""


def _salvar_enviados_hoje_mon(dados):
    try:
        if not isinstance(dados, dict):
            dados = {"data": _hoje_br(), "itens": {}}
        dados["data"] = _hoje_br()
        temporario = ENVIADOS_HOJE_MON_PATH.with_name(ENVIADOS_HOJE_MON_PATH.name + ".tmp")
        with temporario.open("w", encoding="utf-8") as arquivo:
            json.dump(dados, arquivo, ensure_ascii=False, indent=2)
            arquivo.write("\n")
        temporario.replace(ENVIADOS_HOJE_MON_PATH)
    except OSError as erro:
        print(f"[ERRO] Salvar enviados_hoje_monitor.json: {erro}", file=sys.stderr)


def _apagar_mensagem_monitor(token, chat_id, message_id):
    if not message_id:
        return False
    try:
        url = TELEGRAM_API_URL.format(token=token, metodo="deleteMessage")
        r = TELEGRAM_SESSION.post(
            url,
            json={"chat_id": chat_id, "message_id": int(message_id)},
            timeout=TIMEOUT,
        )
        dados = r.json() if r.status_code == 200 else {}
        return bool(dados.get("ok"))
    except Exception as erro:
        print(f"[AVISO] deleteMessage monitor: {erro}", file=sys.stderr)
        return False


def _chaves_envio_monitor(titulo_val, link_direto):
    chaves = []
    try:
        cid = chave_id_canonico_loja(link_direto)
        if cid:
            chaves.append(cid)
    except Exception:
        pass
    try:
        cu = chave_link(link_direto)
        if cu:
            chaves.append(cu)
    except Exception:
        pass
    try:
        norm_titulo = normalizar(titulo_val)
        norm_titulo = re.sub(r"[^a-z0-9]+", " ", norm_titulo).strip()
        if norm_titulo:
            chaves.append("titulo:" + norm_titulo[:120])
    except Exception:
        pass
    return chaves


def titulo_ignorado(titulo):
    normal = normalizar(titulo)
    if not normal:
        return True
    # Bloqueio temporal: descarte de resumo/recap da semana
    palavras_recap = (
        "resumo da semana",
        "bugs da semana",
        "melhores da semana",
        "retrospectiva",
        "já acabou",
        "encerrado",
        "esgotado",
    )
    for p in palavras_recap:
        if p in normal:
            return True
    return bool(PADRAO_IGNORADO.search(normal))


def titulo_generico(titulo):
    normal = re.sub(r"[^a-z0-9]+", " ", normalizar(titulo)).strip()
    if not normal:
        return True
    return normal in TITULOS_GENERICOS


def classificar_regras(titulo):
    normal = normalizar(titulo)
    prioridade_notebook = any(termo in normal for termo in TERMOS_RAM_NOTEBOOK)

    limites = []
    if any(termo in normal for termo in TERMOS_TECLADO):
        limites.append(LIMITE_TECLADO)
    if any(termo in normal for termo in TERMOS_RELOGIO):
        limites.append(LIMITE_RELOGIO)
    if any(termo in normal for termo in TERMOS_AUDIO):
        limites.append(LIMITE_AUDIO)
    if PADRAO_FONE.search(normal):
        limites.append(LIMITE_FONE)
    if PADRAO_MOUSE.search(normal) and not PADRAO_MOUSEPAD.search(normal):
        limites.append(LIMITE_MOUSE)
    if any(termo in normal for termo in TERMOS_RAM) and not prioridade_notebook:
        limites.append(LIMITE_RAM_DESKTOP)
    if any(termo in normal for termo in TERMOS_PECA_PC):
        limites.append(LIMITE_PECA_PC)
    if any(termo in normal for termo in TERMOS_CONTROLE) and not any(
        exc in normal for exc in EXCECOES_CONTROLE
    ):
        limites.append(LIMITE_CONTROLE)
    if any(termo in normal for termo in TERMOS_PLACA_MAE):
        limites.append(LIMITE_PLACA_MAE)
    if any(termo in normal for termo in TERMOS_AR_CONDICIONADO):
        limites.append(650.0)
    if any(termo in normal for termo in TERMOS_BRINQUEDO):
        limites.append(1.50)
    if any(termo in normal for termo in TERMOS_MICROONDAS):
        limites.append(LIMITE_MICROONDAS)
    if any(termo in normal for termo in TERMOS_LIQUIDIFICADOR):
        limites.append(LIMITE_LIQUIDIFICADOR)
    if _titulo_eh_perfume(titulo) or any(termo in normal for termo in TERMOS_PARFUM):
        limites.append(LIMITE_PARFUM)

    return prioridade_notebook, (min(limites) if limites else None)


_SINONIMOS_TRAVAS_MONITOR = {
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
    "sanduicheira": ("sanduicheira", "sanduicheiras", "grill sanduicheira", "sanduicheira grill"),
    "ferro de passar": ("ferro de passar", "ferro de passar roupa", "ferro a vapor", "ferro seco", "passadeira a vapor"),
    "grill": ("grill", "grill eletrico", "grill elétrico", "churrasqueira grill", "george foreman"),
}


def _titulo_casa_trava_sistema(titulo, normal=None):
    tnorm = re.sub(r"[^a-z0-9]+", " ", normal if normal is not None else normalizar(titulo)).strip()
    if not tnorm:
        return False
    for padrao in TRAVAS_SISTEMA_PADRAO:
        termo_raw = str(padrao.get("termo") or "").strip()
        termo = re.sub(r"[^a-z0-9]+", " ", normalizar(termo_raw)).strip()
        candidatos = [termo] if termo else []
        candidatos.extend(_SINONIMOS_TRAVAS_MONITOR.get(termo, ()))
        for cand in candidatos:
            c = re.sub(r"[^a-z0-9]+", " ", normalizar(cand)).strip()
            if c and re.search(r"(?<![a-z0-9])" + re.escape(c) + r"(?![a-z0-9])", tnorm):
                return True
    # Verificar jogos de console/PC expandidos
    for termo in _SINONIMOS_JOGOS_CONSOLE:
        t = str(termo).lower().strip()
        if t and re.search(r"(?<![a-z0-9])" + re.escape(t) + r"(?![a-z0-9])", tnorm):
            return True
    # Verificar Pecas Moto (junto com Pecas Auto)
    for termo in _TERMOS_PECAS_MOTO:
        t = str(termo).lower().strip()
        if t and re.search(r"(?<![a-z0-9])" + re.escape(t) + r"(?![a-z0-9])", tnorm):
            return True
    return False

PRECO_MAXIMO_NORMAL_MON = 4000.0
PRECO_MAXIMO_NOTEBOOK_MON = 5000.0
_TERMOS_NOTEBOOK_COMPUTADOR_MON = (
    "notebook", "notebooks", "laptop", "laptops", "macbook", "chromebook",
    "computador", "computadores", "desktop", "pc gamer", "all in one", "mini pc",
    "mac mini", "mac studio", "ideapad", "vivobook", "thinkpad", "inspiron",
    "aspire", "zenbook", "galaxy book", "nitro",
)


def _eh_notebook_ou_computador_mon(texto):
    tn = re.sub(r"[^a-z0-9]+", " ", normalizar(texto)).strip()
    if not tn:
        return False
    for termo in _TERMOS_NOTEBOOK_COMPUTADOR_MON:
        t = re.sub(r"[^a-z0-9]+", " ", normalizar(termo)).strip()
        if t and re.search(r"(?<![a-z0-9])" + re.escape(t) + r"(?:s|es)?(?![a-z0-9])", tn):
            return True
    return False


def preco_dentro_limite(titulo, preco):
    _, limite = classificar_regras(titulo)
    if limite is None:
        return True
    valor = para_numero(preco)
    if valor is None:
        return False
    return valor <= limite


def aceitar_oferta(item, desconto=None):
    titulo = str(item.get("title") or "").strip()
    if not titulo or titulo_ignorado(titulo) or titulo_generico(titulo):
        return None

    preco = para_numero(item.get("price"))
    original = para_numero(item.get("original_price"))
    if preco is None or preco <= 0:
        return None

    _link_item = str(item.get("permalink") or item.get("link") or item.get("url") or "").strip()
    _bloq_strict, _motivo_strict = validar_travas_e_bloqueios(
        titulo, preco, original, link=_link_item
    )
    if _bloq_strict:
        return None

    calculado = calcular_desconto(item)
    if calculado is not None:
        desconto = calculado

    economia = None
    if original is not None and original > preco:
        economia = original - preco

    normal = normalizar(titulo)
    eh_notebook = _eh_notebook_ou_computador_mon(titulo)
    bug60 = desconto is not None and desconto + 1e-9 >= LIMIAR_DESCONTO_SO_BUG_MONITOR
    if eh_notebook:
        if preco > PRECO_MAXIMO_NOTEBOOK_MON + 1e-9:
            return None
    elif preco > PRECO_MAXIMO_NORMAL_MON + 1e-9 and not bug60:
        return None

    # --- MODOS DE TRAVA "SÓ BUG" ---
    # Verificar categorias restritas com limites de preço
    # Ar Condicionado nunca acima de R$ 650
    # Placa-Mãe nunca acima de R$ 220
    # Se nao houver preco original ou desconto < 65%, bloqueia
    
    # Verificar Placa-Mãe com limite de R$ 220
    if any(termo in normal for termo in TERMOS_PLACA_MAE) and preco > 220.0:
        return None
    
    # Verificar Ar Condicionado com limite de R$ 650
    if any(termo in normal for termo in TERMOS_AR_CONDICIONADO) and preco > 650.0:
        return None
    
    # Calcular desconto real se nao foi calculado ainda
    if calculado is None:
        calc_desc = calcular_desconto(item)
        if calc_desc is not None:
            desconto = calc_desc

    bug = bool(PALAVRAS_BUG.search(normal))
    prioridade, limite = classificar_regras(titulo)
    trava_sistema = _titulo_casa_trava_sistema(titulo, normal)
    
    # Bloqueio expandido: jogos de console/PC em preço normal (sem bug)
    # Se o título contiver termos de jogos de console/PC, bloqueia imediatamente
    normal_lower = normal.lower()
    termos_bloqueio_jogo = [
        "ps5", "ps4", "playstation", "xbox", "series x", "series s",
        "nintendo switch", "switch 2", "midia fisica", "mídia física",
        "god of war", "spider-man", "the last of us", "horizon",
        "elden ring", "ea sports fc", "fifa", "gta", "resident evil",
        "final fantasy", "gran turismo", "zelda", "mario", "pokémon", "pokemon",
        "ascensao do ronin", "ascensão do ronin", "rise of the ronin",
    ]
    tem_jogo = any(termo in normal_lower for termo in termos_bloqueio_jogo)
    if tem_jogo and not prioridade and limite is None and not bug60:
        # Jogo em preco normal sem prioridade/limite e sem bug >= 60% -> bloqueia imediatamente
        return None
    
    promocao_geral_livre = not (prioridade or limite is not None or trava_sistema)

    if promocao_geral_livre or eh_notebook:
        if PRECO_ORIGINAL_MINIMO > 0 and (original is None or original < PRECO_ORIGINAL_MINIMO):
            return None
        if DESCONTO_GERAL_MINIMO > 0 and (desconto is None or desconto + 1e-9 < DESCONTO_GERAL_MINIMO):
            return None
    else:
        # Travas e regras especificas: modo estrito SO BUG exige >= 60%.
        if original is None or original <= 0:
            return None
        if desconto is not None and desconto < LIMIAR_DESCONTO_SO_BUG_MONITOR:
            return None

    if prioridade:
        criterio_prioridade = (
            bug
            or (desconto is not None and desconto >= DESCONTO_PRIORIDADE_NOTEBOOK)
            or (economia is not None and economia >= ECONOMIA_PRIORIDADE_NOTEBOOK)
        )
        if eh_notebook or criterio_prioridade:
            item["prioridade_maxima"] = bool(criterio_prioridade)
            item["desconto_real"] = desconto
            return item
        return None

    if limite is not None:
        if preco <= limite:
            item["prioridade_maxima"] = False
            item["desconto_real"] = desconto
            return item
        return None

    if promocao_geral_livre or bug or (desconto is not None and desconto >= DESCONTO_GERAL_MINIMO):
        item["prioridade_maxima"] = False
        item["desconto_real"] = desconto
        return item

    return None


def calcular_desconto(item):
    original = para_numero(item.get("original_price"))
    preco = para_numero(item.get("price"))
    if original is None or preco is None or original <= 0 or preco >= original:
        return None
    return (original - preco) / original * 100


def minuto_permite_reefapi():
    return datetime.now(timezone.utc).minute < 5


def chave_link(link):
    link = str(link or "").strip()
    if not link:
        return None
    try:
        norm = normalizar_link_canonico_loja(link)
    except Exception:
        norm = link
    if not norm:
        return None
    partes = urlparse(norm)
    host = partes.netloc.lower()
    if host.startswith("www."):
        host = host[4:]
    caminho = partes.path.rstrip("/")
    if not host:
        return None
    return f"url:{host}{caminho}"


def chave_id_canonico_loja(link):
    link = str(link or "").strip()
    if not link:
        return None
    try:
        norm = normalizar_link_canonico_loja(link) or link
        p = urlparse(norm)
        host = (p.netloc or "").lower()
        if host.startswith("www."):
            host = host[4:]
        path = unquote(p.path or "")
        if "amazon." in host or host == "amzn.to":
            m = re.search(r"/(?:dp|gp/product|gp/aw/d)/([A-Za-z0-9]{10})", path, re.IGNORECASE)
            if m:
                return f"amazon:{m.group(1).upper()}"
        if "shopee" in host:
            m = re.search(r"/product/(\d+)/(\d+)", path) or re.search(r"-i\.(\d+)\.(\d+)", path)
            if m:
                return f"shopee:{m.group(1)}_{m.group(2)}"
        if "mercadolivre" in host or "mercadolibre" in host or "meli.la" in host:
            m = re.search(r"(MLB-?\d+)", path, re.IGNORECASE)
            if m:
                uid = "MLB" + re.sub(r"\D", "", m.group(1))
                return f"ml:{uid}"
        if "aliexpress" in host:
            m = re.search(r"/item/(?:[^/]*?-)?(\d+)\.html", path, re.IGNORECASE) or re.search(r"/item/(\d+)", path)
            if m:
                return f"ali:{m.group(1)}"
        if "kabum.com.br" in host:
            m = re.search(r"/produto/(\d+)", path)
            if m:
                return f"kabum:{m.group(1)}"
        if "magazineluiza" in host or "magazinevoce" in host or "magalu" in host:
            m = re.search(r"/p/([A-Za-z0-9_-]+)", path) or re.search(r"/produto/([A-Za-z0-9_-]+)", path)
            if m:
                return f"magalu:{m.group(1)}"
    except Exception:
        pass
    return None


def chave_cupom_preco(item):
    cupom = re.sub(r"[^a-z0-9]+", "", normalizar(item.get("coupon") or ""))
    preco = para_numero(item.get("price"))
    if not cupom or preco is None:
        return None
    return f"cupompreco:{cupom}:{preco:.2f}"


def chave_produto_item(item):
    tokens = re.findall(r"[a-z0-9]+", normalizar(item.get("title")))
    relevantes = []
    for token in tokens:
        if token in PALAVRAS_VAZIAS or token in PALAVRAS_PRODUTO_IGNORADAS:
            continue
        if len(token) < 3 and not token.isdigit():
            continue
        relevantes.append(token)
        if len(relevantes) >= 12:
            break
    if not relevantes:
        return None
    return "produto:" + "|".join(sorted(set(relevantes)))


_FRASES_PROMO_TITULO = (
    "pra voce que empresta",
    "pra voce que esta esperando",
    "oferta exclusiva",
    "promocao exclusiva",
    "corre que acaba",
    "aproveite agora",
)


def assinatura_titulo_item(item):
    if isinstance(item, dict):
        bruto = item.get("title") or item.get("titulo") or item.get("name") or ""
    else:
        bruto = item or ""
    t = normalizar(bruto)
    if not t:
        return None
    t = re.sub(r"\(\s*-?\s*\d+(?:[.,]\d+)?\s*%\s*(?:off)?\s*\)", " ", t)
    t = re.sub(r"-?\b\d+(?:[.,]\d+)?\s*%\s*(?:off)?\b", " ", t)
    t = re.sub(r"^(?:oferta|promocao)\s+exclusiva\s*[:\-]?\s*", " ", t)
    for frase in _FRASES_PROMO_TITULO:
        t = re.sub(r"\b" + re.escape(frase) + r"\b.*$", " ", t)
    tokens = re.findall(r"[a-z0-9]+", t)
    relevantes = [
        tok for tok in tokens
        if tok and tok not in PALAVRAS_VAZIAS
        and tok not in PALAVRAS_PRODUTO_IGNORADAS
        and (len(tok) >= 3 or tok.isdigit())
    ]
    if not relevantes:
        return None
    return "titulo:" + " ".join(relevantes[:8])


def tokens_chave_produto(chave):
    if not isinstance(chave, str) or not chave.startswith("produto:"):
        return set()
    return {token for token in chave[len("produto:"):].split("|") if token}


def numeros_modelo(tokens):
    numeros = set()
    for token in tokens:
        numeros.update(re.findall(r"\d+", token))
    return numeros


def produto_similar(item, alertados):
    tokens = tokens_chave_produto(chave_produto_item(item) or "")
    if not tokens:
        return False

    numeros_item = numeros_modelo(tokens)
    for registrado in alertados:
        outros = tokens_chave_produto(registrado)
        if not outros:
            continue

        numeros_outros = numeros_modelo(outros)
        if numeros_item and numeros_outros and not (
            numeros_item <= numeros_outros or numeros_outros <= numeros_item
        ):
            continue

        intersecao = tokens & outros
        if not intersecao:
            continue

        menor = min(len(tokens), len(outros))
        uniao = len(tokens | outros)
        if not uniao:
            continue
        if len(intersecao) / uniao >= 0.7:
            if len(intersecao) >= 2 or menor <= 1:
                return True
    return False


def assinaturas_item(item):
    chaves = []
    for chave in (
        chave_id_canonico_loja(item.get("permalink")),
        chave_cupom_preco(item), chave_produto_item(item), assinatura_titulo_item(item),
    ):
        if chave:
            chaves.append(chave)
    return chaves


def ja_alertado(item, alertados):
    item_id = str(item.get("id") or "").strip()
    if item_id and item_id in alertados:
        return True
    chave = chave_link(item.get("permalink"))
    if chave and chave in alertados:
        return True
    if any(assinatura in alertados for assinatura in assinaturas_item(item)):
        return True
    return produto_similar(item, alertados)


def registrar_alertado(item, alertados):
    item_id = str(item.get("id") or "").strip()
    if item_id:
        alertados.add(item_id)
    chave = chave_link(item.get("permalink"))
    if chave:
        alertados.add(chave)
    alertados.update(assinaturas_item(item))


def enviar_oferta_alertada(token, chat_id, item, mensagem, imagem, alertados, origem="", canal=""):
    mid = enviar_oferta_blindada(
        token, chat_id, mensagem, imagem, item=item, alertados=alertados,
        origem=origem, canal=canal,
    )
    return bool(mid)


def converter_preco_br(valor):
    texto = str(valor or "").strip()
    if not texto:
        return None
    if "," in texto:
        texto = texto.replace(".", "").replace(",", ".")
    else:
        partes = texto.split(".")
        if len(partes) == 2 and len(partes[1]) in (1, 2):
            pass
        else:
            texto = texto.replace(".", "")
    try:
        return float(texto)
    except ValueError:
        return None


def preco_flexivel(valor):
    numero = para_numero(valor)
    if numero is not None:
        return numero
    return converter_preco_br(str(valor or "").strip())


def normalizar_imagem(valor, base=None):
    url = str(valor or "").strip()
    if not url:
        return None
    url = html.unescape(url)
    if url.startswith("//"):
        return "https:" + url
    if url.startswith("/"):
        if not base:
            return None
        return base.rstrip("/") + url
    if not url.startswith("http://") and not url.startswith("https://"):
        return None
    return url


def corrigir_imagem_promobit(imagem):
    if not imagem:
        return None
    partes = urlparse(imagem)
    host = partes.netloc.lower()
    if host in {"promobit.com.br", "www.promobit.com.br"} and not partes.path.startswith(
        "/static/"
    ):
        url = "https://i.promobit.com.br" + partes.path
        if partes.query:
            url += "?" + partes.query
        return url
    return imagem


def normalizar_imagem_promobit(valor):
    return corrigir_imagem_promobit(normalizar_imagem(valor, PROMOBIT_BASE))


def extrair_imagem_fonte(dados):
    if not isinstance(dados, dict):
        return None

    for chave in (
        "image",
        "imageUrl",
        "image_url",
        "thumbnail",
        "thumbnailUrl",
        "thumbnail_url",
        "secure_thumbnail",
        "picture",
        "photo",
        "offerPhoto",
        "img",
    ):
        valor = dados.get(chave)
        if isinstance(valor, str) and valor.strip():
            return valor.strip()

    for chave in ("pictures", "images", "photos"):
        lista = dados.get(chave)
        if not isinstance(lista, list) or not lista:
            continue
        primeiro = lista[0]
        if isinstance(primeiro, str) and primeiro.strip():
            return primeiro.strip()
        if isinstance(primeiro, dict):
            for subchave in ("secure_url", "url", "src", "source"):
                valor = primeiro.get(subchave)
                if isinstance(valor, str) and valor.strip():
                    return valor.strip()

    return None


def buscar_chave_recursiva(dados, chave):
    if isinstance(dados, dict):
        valor = dados.get(chave)
        if isinstance(valor, str) and valor.strip():
            return valor.strip()
        for item in dados.values():
            achado = buscar_chave_recursiva(item, chave)
            if achado:
                return achado
    elif isinstance(dados, list):
        for item in dados:
            achado = buscar_chave_recursiva(item, chave)
            if achado:
                return achado
    return None


def extrair_og_image_html(texto, base=None):
    for tag in re.findall(r"<meta\b[^>]*>", str(texto or ""), re.IGNORECASE | re.DOTALL):
        if not re.search(
            r'(?:property|name)\s*=\s*["\'](?:og:image(?::secure_url)?|twitter:image)["\']',
            tag,
            re.IGNORECASE,
        ):
            continue
        conteudo = re.search(r'content\s*=\s*["\']([^"\']+)["\']', tag, re.IGNORECASE)
        if conteudo:
            imagem = normalizar_imagem(conteudo.group(1), base)
            if imagem:
                return imagem
    return None


def extrair_imagem_next_data(texto):
    dados = promobit_extrair_next_data(texto)
    if not dados:
        return None
    for chave in (
        "offerPhoto",
        "image",
        "imageUrl",
        "image_url",
        "thumbnail",
        "thumbnailUrl",
        "secure_thumbnail",
        "picture",
        "photo",
    ):
        imagem = normalizar_imagem_promobit(buscar_chave_recursiva(dados, chave))
        if imagem:
            return imagem
    return None


def _extrair_imagem_mercadolivre_api(url, timeout=1.5):
    """v10.6: API direta api.mercadolibre.com DESLIGADA."""
    return None


def extrair_imagem_pagina(link, timeout=1.5):
    link = str(link or "").strip()
    if not link.startswith(("http://", "https://")):
        return None
    try:
        limite = min(float(timeout or 1.5), 1.5)
    except (TypeError, ValueError):
        limite = 1.5
    if limite <= 0:
        limite = 0.3
    inicio = time.monotonic()
    resposta = None
    try:
        resposta = PAGE_SESSION.get(link, timeout=limite, allow_redirects=True)
    except (requests.RequestException, OSError) as erro:
        print(f"[AVISO] Imagem da página {link}: {erro}", file=sys.stderr)

    if resposta is not None and getattr(resposta, "status_code", 0) == 200:
        base = resposta.url or link
        texto = resposta.text or ""
        for imagem in (
            corrigir_imagem_promobit(extrair_og_image_html(texto, base)),
            extrair_imagem_next_data(texto),
        ):
            if imagem:
                return imagem
    elif resposta is not None:
        print(f"[AVISO] Imagem da página {link}: HTTP {resposta.status_code}", file=sys.stderr)

    # v10.6: API direta api.mercadolibre.com removida.
    return None


def _foto_falha_recente_mon(url):
    chave = str(url or "").strip()
    if not chave:
        return False
    agora = time.time()
    with _FOTO_FALHA_CACHE_MON_LOCK:
        ts = _FOTO_FALHA_CACHE_MON.get(chave)
        if ts and agora - ts <= _FOTO_FALHA_TTL_MON:
            return True
        if ts:
            _FOTO_FALHA_CACHE_MON.pop(chave, None)
    return False


def _marcar_foto_falha_mon(url):
    chave = str(url or "").strip()
    if not chave:
        return
    agora = time.time()
    with _FOTO_FALHA_CACHE_MON_LOCK:
        while len(_FOTO_FALHA_CACHE_MON) >= _FOTO_FALHA_MAX_MON:
            mais_antigo = min(_FOTO_FALHA_CACHE_MON, key=lambda x: _FOTO_FALHA_CACHE_MON[x])
            _FOTO_FALHA_CACHE_MON.pop(mais_antigo, None)
        _FOTO_FALHA_CACHE_MON[chave] = agora


def _capturar_imagem_pagina_com_limite(link, limite=_FOTO_TIMEOUT_MON):
    """v9.8: aborta a captura de og:image ao passar de 3.5s; sem imagem a oferta e descartada."""
    if _foto_falha_recente_mon(link):
        return None
    limite = min(float(limite or _FOTO_TIMEOUT_MON), _FOTO_TIMEOUT_MON)
    executor = concurrent.futures.ThreadPoolExecutor(max_workers=1, thread_name_prefix="foto-monitor")
    futuro = executor.submit(extrair_imagem_pagina, link, limite)
    try:
        imagem = futuro.result(timeout=limite)
        if not imagem:
            _marcar_foto_falha_mon(link)
        return imagem
    except concurrent.futures.TimeoutError:
        print(f"[AVISO] Imagem externa abortada em {limite:.1f}s: {link}", file=sys.stderr)
        _marcar_foto_falha_mon(link)
        return None
    except Exception:
        _marcar_foto_falha_mon(link)
        return None
    finally:
        executor.shutdown(wait=False, cancel_futures=True)


def resolver_imagem(item):
    imagem = item.get("image")
    if imagem:
        imagem = normalizar_imagem(imagem)
        if imagem:
            return corrigir_imagem_promobit(imagem)
    # Se nao tem foto nativa do Telegram, tenta og/image da fonte (fallback)
    # Nao fazer isso quando ja houver foto nativa (item["image"] nao e None)
    link = item.get("permalink") or ""
    if link:
        try:
            return _capturar_imagem_pagina_com_limite(link, limite=3.5)
        except Exception:
            return None
    return None


def extrair_imagem_telegram(bloco):
    achado = re.search(
        r'class="tgme_widget_message_(?:photo|video)_wrap[^"]*"[^>]*'
        r'style="[^"]*background-image:\s*url\(([^)]+)\)',
        bloco,
        re.IGNORECASE | re.DOTALL,
    )
    if not achado:
        return None

    url = html.unescape(achado.group(1)).strip().strip("'\"")
    return normalizar_imagem(url)


PALAVRAS_NOME_IGNORADAS = {
    "bug",
    "erro",
    "relampago",
    "imperdivel",
    "menor preco",
    "promocao",
    "promo",
    "oferta",
    "achado",
    "achadinho",
    "corre",
    "urgente",
}


def linha_ignorada_nome(linha):
    normal = normalizar(linha)
    if not normal:
        return True
    if re.search(r"https?://|www\.|t\.me/", normal):
        return True
    if re.search(r"\br\$\s*\d", normal):
        return True
    if re.search(r"(?i)\b(?:por|apenas|a\s*vista|à\s*vista|sai\s+por|fica\s+por)\s*:?\s*\d", normal):
        return True
    if re.search(r"(?i)\b\d+[,.]\d{2}\s*(?:a|à)\s*vista\b", normal):
        return True
    if re.search(r"\d+\s*%", normal):
        return True
    if re.search(
        r"\b(?:cupom|cupons|pix|parcelad[oa]|parcelas?|juros|frete|off|"
        r"desconto|preco|valor)\b",
        normal,
    ):
        return True
    if re.search(
        r"\b(?:link|resgate|confira|compre|clique|acesse|siga|canal|grupo|"
        r"telegram|whatsapp|anuncio|oferta perfeita|alerta perfeito|"
        r"by setup|vendido por|loja)\b",
        normal,
    ):
        return True

    sem_simbolos = re.sub(r"[^a-z0-9]+", " ", normal).strip()
    if not sem_simbolos:
        return True
    return sem_simbolos in PALAVRAS_NOME_IGNORADAS


def nome_produto_telegram(texto, link_loja=""):
    partes = []
    for linha in str(texto or "").splitlines():
        linha = " ".join(linha.split()).strip(" -|•")
        if not linha:
            continue
        if linha_ignorada_nome(linha) or titulo_generico(linha) or _linha_titulo_teaser_mon(linha):
            if partes:
                break
            continue
        partes.append(linha)
        if len(" ".join(partes)) >= 180:
            break

    nome = " ".join(partes).strip()
    nome = sanitizar_titulo(nome)
    
    # Regra 3: Se titulo vazio, curto ou lixo, extrair da URL da loja
    if not nome or len(nome) < 6 or titulo_generico(nome):
        # Verificar se tem link da loja para extrair titulo
        if link_loja:
            titulo_loja = _extrair_titulo_loja(link_loja)
            if titulo_loja:
                nome = titulo_loja
    
    if not nome or titulo_generico(nome):
        return ""
    return nome[:200]


def _contexto_tem_palavra_tela(texto_normalizado):
    """Verifica se o contexto tem palavras de especificação de tela/polegada."""
    palavras_tela = [
        "amoled", "display", "tela", "inch", "pol", "hd", "fhd",
        "watch", "smartwatch", "celular", "smartphone", "tablet", "tv", "monitor"
    ]
    for palavra in palavras_tela:
        if palavra in texto_normalizado:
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
        if re.search(rf"(?<![a-z0-9]){re.escape(p)}(?![a-z0-9])", t):
            return True
    
    # Peso/Volume: g, kg, mg, ml, l, litro, litros
    palavras_peso = ["g", "kg", "mg", "ml", "l", "litro", "litros"]
    for p in palavras_peso:
        if re.search(rf"\b\d+\s*{re.escape(p)}\b", t):
            return True
        if f" {p} " in t or f"{p} " in t:
            return True
    
    # Hardware/Energia: gb, tb, mb, hz, khz, w, watts, kw, v, volts, mah, btu, mp, fps, rpm, db
    palavras_hardware = ["gb", "tb", "mb", "hz", "khz", "w", "watts", "kw", "v", "volts", "mah", "btu", "btps", "mp", "fps", "rpm", "db"]
    for p in palavras_hardware:
        if re.search(rf"\b{re.escape(p)}\b", t):
            return True
    
    # Parcelas/Qtd: "10x", "12x" - numero seguido de x
    if re.search(r"\b\d+\s*x\b", t):
        return True
    # Unidades: "un", "unidades", "pares", "pecas", "peças", "capsulas", "cápsulas"
    palavras_qtd = ["un", "unidades", "pares", "pecas", "peças", "capsulas", "cápsulas"]
    for p in palavras_qtd:
        if re.search(rf"\b{re.escape(p)}\b", t):
            return True
    
    return False


def _remover_preco_unitario(texto):
    mod = _MOD_DEDUP_UNICO
    if hasattr(mod, "_remover_ruido_preco"):
        try:
            return mod._remover_ruido_preco(texto)
        except Exception:
            pass
    t = str(texto or "")
    num = r"[0-9]{1,3}(?:\.[0-9]{3})+(?:,[0-9]{1,2})?|[0-9]+(?:[.,][0-9]{1,2})?"
    t = re.sub(rf"(?i)\b(?:em\s+)?(?:at[eé]\s+)?\d{{1,2}}\s*x\b(?:\s+(?:sem\s+juros|s/\s*juros|de|por|apenas|no\s+cart[aã]o|no\s+pix)){{0,5}}\s*:?\s*(?:apenas\s+)?(?:r\$\s*)?(?:{num})", " ", t)
    t = re.sub(rf"(?i)(?<![\d.,])(?:{num})\s*(?:mm|cm|m)?\s*[x×]\s*(?:{num})\s*(?:mm|cm|m)?(?:\s*[x×]\s*(?:{num})\s*(?:mm|cm|m)?)?\s*(?:mm³|cm³|m³|mm3|cm3|m3|mm|cm|m)?", " ", t)
    t = re.sub(rf"(?i)(?<![\d.,])(?:{num})\s*(?:ghz|mhz|khz|hz|tb|gb|mb|mah|ah|mm³|cm³|m³|mm3|cm3|m3|mm|cm|kg|ml|litros?|gramas?|watts?|kw|volts?|btus?|polegadas?|pol|inch|dias?|horas?|min|rpm|fps|db|nm|un|pcs|pe[cç]as?|mp|\"|”|″|''|★)(?![a-z0-9])", " ", t)
    t = re.sub(rf"(?i)(?<![\d.,])(?:{num})(?:a|v|w|g|l|m|h)(?![a-z0-9])", " ", t)
    t = re.sub(rf"(?i)\b(?:tela(?:\s+(?:hd|fhd|full\s+hd|amoled|oled|ips|lcd))?|display|visor|amoled|oled|ips|lcd|vers[aã]o|version|bluetooth|bt|ip|gera[cç][aã]o|gen|nota|avalia[cç][aã]o|estrelas|modelo|s[eé]rie|ano|usb|hdmi|wi-?fi)\s*[:=]?\s*(?:{num})(?:\s*(?:ghz|mhz|khz|hz|tb|gb|mb|mah|ah|mm³|cm³|m³|mm3|cm3|m3|mm|cm|kg|ml|litros?|gramas?|watts?|kw|volts?|btus?|polegadas?|pol|inch|dias?|horas?|min|rpm|fps|db|nm|un|pcs|pe[cç]as?|mp|\"|”|″|''|★))?", " ", t)
    return t


def _limpar_linhas_nao_preco_mon(texto):
    linhas_ok = []
    kw_ignorar = ("cupom", "ative o cupom", "off", "%", "frete", "1a compra", "1ª compra", "primeira compra", "parcel", "10x", "12x", "juros")
    for linha in str(texto or "").splitlines():
        ll = linha.lower()
        if any(k in ll for k in kw_ignorar):
            continue
        linhas_ok.append(linha)
    return "\n".join(linhas_ok)


def precos_texto(texto):
    mod = _MOD_DEDUP_UNICO
    if hasattr(mod, "_extrair_todos_precos"):
        try:
            return [v for _, v in mod._extrair_todos_precos(texto) if v is not None and v > 0]
        except Exception:
            pass
    normal = _remover_preco_unitario(normalizar(_limpar_linhas_nao_preco_mon(texto)))
    achados = re.findall(
        r"(?:r\$|brl)\s*([0-9]{1,3}(?:\.[0-9]{3})+(?:,[0-9]{1,2})?|[0-9]+(?:,[0-9]{1,2})?|[0-9]+(?:\.[0-9]{1,2})?)",
        normal,
    )
    valores = []
    vistos = set()
    for achado in achados:
        valor = converter_preco_br(achado)
        if valor is not None and valor > 0 and valor not in vistos:
            vistos.add(valor)
            valores.append(valor)
    return valores


def preco_e_original(texto):
    mod = _MOD_DEDUP_UNICO
    if hasattr(mod, "extrair_preco_atual_e_antigo") and hasattr(mod, "extrair_preco"):
        try:
            atual, original = mod.extrair_preco_atual_e_antigo(texto)
            if atual is not None:
                return atual, original
            return mod.extrair_preco(texto), original
        except Exception:
            pass
    normal = _remover_preco_unitario(normalizar(_limpar_linhas_nao_preco_mon(texto)))
    encontrado = re.search(
        r"de\s*:?\s*(?:r\$|brl)\s*([0-9.,]+).{0,80}?(?:por|sai por|fica por|agora)\s*:?\s*(?:r\$|brl)\s*([0-9.,]+)",
        normal,
        re.DOTALL,
    )
    if encontrado:
        original = converter_preco_br(encontrado.group(1))
        preco = converter_preco_br(encontrado.group(2))
        if original is not None and preco is not None and original > preco:
            return preco, original
    m_price = re.search(r"(?i)\br\$\s*([0-9.,]+)", normal)
    if m_price and preco is None:
        preco = converter_preco_br(m_price.group(1))
    valores = precos_texto(texto)
    if valores:
        return valores[0], None
    return preco, None


def desconto_de_texto(texto):
    normal = normalizar(texto)
    percentuais = []
    for achado in re.findall(r"(\d{1,3})\s*%", normal):
        valor = para_numero(achado)
        if valor is not None and 0 <= valor <= 100:
            percentuais.append(valor)

    preco, original = preco_e_original(texto)
    if preco is not None and original is not None:
        calculado = calcular_desconto({"price": preco, "original_price": original})
        if calculado is not None:
            percentuais.append(calculado)

    return max(percentuais) if percentuais else None


def link_valido(link):
    link = str(link or "").strip()
    if not link:
        return None
    if link.startswith("//"):
        link = "https:" + link
    if not link.startswith("http://") and not link.startswith("https://"):
        return None
    host = urlparse(link).netloc.lower()
    if not host:
        return None
    if host.endswith("t.me") or "telegram" in host or "telesco.pe" in host:
        return None
    return link


def _link_telegram_copia_e_cola_mon(url):
    u = html.unescape(str(url or "")).strip().strip("<>\"'")
    u = u.rstrip(".,;)]}")
    if not u.lower().startswith(("http://", "https://")):
        return ""
    host = (urlparse(u).netloc or "").lower().split("@")[-1].split(":")[0]
    if not host:
        return ""
    if host == "t.me" or host.endswith(".t.me") or host.endswith(".telegram.me") or "telegram" in host or "telesco.pe" in host:
        return ""
    if "shopeemobile" in host or "trackingsdk" in host:
        return ""
    return u


def _item_eh_telegram_mon(item=None, origem="", canal=""):
    o = str(origem or "").strip().lower()
    if o.startswith("telegram") or "telegram @" in o or "telegram web" in o:
        return True
    c = str(canal or "").strip().lower()
    if c.startswith("@") and "telegram" in o:
        return True
    if isinstance(item, dict):
        item_id = str(item.get("id") or "").strip().lower()
        if item_id.startswith("telegram:"):
            return True
        for chave in ("origem", "store", "canal", "channel", "fonte"):
            v = str(item.get(chave) or "").strip().lower()
            if "telegram" in v:
                return True
    return False


def _titulo_normalizado_cola_segura_mon(titulo):
    return re.sub(r"[^a-z0-9]+", " ", normalizar(str(titulo or ""))).strip()[:160]


def _consultar_cola_segura_ram_mon(titulo, preco):
    chave = _titulo_normalizado_cola_segura_mon(titulo)
    if not chave:
        return True, None
    try:
        p_atual = float(preco) if preco is not None else 0.0
    except (TypeError, ValueError):
        p_atual = 0.0
    with LOCK_ENVIO_GLOBAL:
        reg = _COLA_SEGURA_RAM.get(chave)
        if not isinstance(reg, dict):
            return True, None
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
            return False, dict(reg)
        return True, dict(reg)


def _reservar_cola_segura_ram_mon(titulo, preco):
    chave = _titulo_normalizado_cola_segura_mon(titulo)
    if not chave:
        return True, None
    try:
        p_atual = float(preco) if preco is not None else 0.0
    except (TypeError, ValueError):
        p_atual = 0.0
    with LOCK_ENVIO_GLOBAL:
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
            "anterior": dict(reg) if isinstance(reg, dict) else None,
        }
        _COLA_SEGURA_RAM[chave] = {
            "preco": p_atual,
            "ts": reserva["ts"],
            "status": "em_envio",
        }
    return True, reserva


def _confirmar_cola_segura_ram_mon(reserva, message_id=None):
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


def _cancelar_cola_segura_ram_mon(reserva):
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
	for _ in range(3):
		t = re.sub(r"\(\s*\)", "", t)
		t = re.sub(r"\[\s*\]", "", t)
		t = re.sub(r"(?i)\br\$\s*[0-9][0-9.,]*", " ", t)
		t = re.sub(r"(?i)\bfrete\s+gr[ao]tis\s*$", "", t.strip())
		t = re.sub(r"\b(?:ou\s+em\s+at[eé]\s*(?:\d+\s*x)?|ou\s+em\s*(?:\d+\s*x)?|em\s+at[eé]\s*(?:\d+\s*x)?|em\s+at[eé]|ou\s+em)\b.*$", "", t).strip()
		t = re.sub(r"\b(?:ou\s+em\s+at[eé]|ou\s+em|em\s+at[eé])\b\s*$", "", t).strip()
		t = re.sub(r"\b(?:programe\s+e\s+poupe|cancele\s+quando\s+quiser|no\s+pix)\b.*$", "", t).strip()
		t = re.sub(r"\b(?:coloque\s+no|use\s+o|se\s+der\s+erro)\b.*$", "", t).strip()
		t = re.sub(r"\s+", " ", t).strip(" -|:;,.")
	t = re.sub(r"\b(DE|POR)\s*:?\s*(R\$\s*)?\d+([.,]\d{1,2})?\s*$", "", t)
	t = re.sub(r"(?i)\b(?:de|por)\s*:?\s*$", "", t).strip(" -|:;,.")
	t = re.sub(r"\(\s*-\s*\d+%\s*\)", "", t)
	t = re.sub(r"^[A-ZÀ-Ú][^,]*,\s*no\s+precinho\s+", "", t)
	t = re.sub(r"\s+", " ", t).strip(" -|:;,.")
	return t


def _linha_titulo_teaser_mon(linha):
    t = sanitizar_titulo(linha)
    t_limpo = re.sub(r"[^\w\s]", " ", t, flags=re.UNICODE)
    t_limpo = re.sub(r"\s+", " ", t_limpo).strip()
    if not t_limpo:
        return True
    tokens = t_limpo.split()
    letras = [c for c in t_limpo if c.isalpha()]
    tudo_maiusculo = bool(letras) and all(c.isupper() for c in letras)
    if len(tokens) <= 1:
        return True
    if len(tokens) <= 4 and len(tokens[-1]) == 1 and tokens[-1].isalpha():
        return True
    if tudo_maiusculo and len(tokens) <= 2:
        return True
    if tudo_maiusculo and len(tokens) <= 3 and any(
        w in normalizar(t_limpo)
        for w in ("corre", "promo", "oferta", "imperdivel", "aproveita", "confira", "clique", "compre", "garanta", "siga", "achadinhos", "achados")
    ):
        return True
    return False


def titulo_da_mensagem(texto, limite=140):
    primeira = ""
    for linha in str(texto or "").splitlines():
        linha = sanitizar_titulo(linha)
        linha = " ".join(linha.split()).strip(" -|•")
        if not linha:
            continue
        if not primeira:
            primeira = linha
        if _linha_titulo_teaser_mon(linha):
            continue
        return linha[:limite]
    return (primeira or "Oferta sem título")[:limite]


def promobit_requisitar(url):
    try:
        resposta = PROMOBIT_SESSION.get(url, timeout=TIMEOUT)
    except requests.RequestException as erro:
        print(f"[ERRO] Promobit {url}: {erro}", file=sys.stderr)
        return None

    if resposta.status_code != 200:
        print(f"[ERRO] Promobit {url}: HTTP {resposta.status_code}", file=sys.stderr)
        return None

    return resposta.text


def promobit_extrair_next_data(texto):
    for encontrado in re.finditer(
        r'<script\b([^>]*)>(.*?)</script>',
        str(texto or ""),
        re.DOTALL | re.IGNORECASE,
    ):
        attrs = encontrado.group(1).lower()
        if "__next_data__" not in attrs and "application/json" not in attrs:
            continue
        try:
            return json.loads(encontrado.group(2).strip())
        except json.JSONDecodeError as erro:
            print(f"[ERRO] Promobit JSON inválido: {erro}", file=sys.stderr)
            continue
    return None


def _scripts_json_monitor(texto):
    dados = []
    for encontrado in re.finditer(
        r'<script\b([^>]*)>(.*?)</script>',
        str(texto or ""),
        re.DOTALL | re.IGNORECASE,
    ):
        attrs = encontrado.group(1).lower()
        if "ld+json" not in attrs and "__next_data__" not in attrs:
            continue
        corpo = encontrado.group(2).strip()
        if not corpo:
            continue
        try:
            obj = json.loads(corpo)
        except json.JSONDecodeError:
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


def _preco_json_mon(valor):
    if isinstance(valor, bool) or valor is None:
        return None
    if isinstance(valor, dict):
        for chave in ("price", "amount", "value", "salePrice", "currentPrice", "lowPrice"):
            preco = _preco_json_mon(valor.get(chave))
            if preco is not None:
                return preco
        return None
    if isinstance(valor, (int, float)):
        return float(valor) if float(valor) > 0 else None
    preco = converter_preco_br(str(valor))
    return preco if preco is not None and preco > 0 else None


def _extrair_ofertas_promobit_json_alternativo(texto):
    ofertas = []
    vistos = set()
    for raiz in _scripts_json_monitor(texto):
        for d in _percorrer_dicts_json(raiz):
            titulo = str(d.get("offerTitle") or d.get("title") or d.get("name") or "").strip()
            if len(titulo) < 6:
                continue
            preco = None
            for chave in ("offerPrice", "price", "offers", "preco", "salePrice"):
                preco = _preco_json_mon(d.get(chave))
                if preco is not None:
                    break
            if preco is None:
                continue
            slug = str(d.get("offerSlug") or d.get("slug") or "").strip()
            url = str(d.get("permalink") or d.get("url") or d.get("offerUrl") or "").strip()
            if not slug and url:
                m_slug = re.search(r"/oferta/([^/?#]+)", url)
                if m_slug:
                    slug = m_slug.group(1)
            if not slug:
                continue
            oferta_id = str(d.get("offerId") or d.get("id") or slug).strip()
            if not oferta_id or oferta_id in vistos:
                continue
            vistos.add(oferta_id)
            antigo = None
            for chave in ("offerOldPrice", "originalPrice", "oldPrice", "listPrice"):
                antigo = _preco_json_mon(d.get(chave))
                if antigo is not None:
                    break
            loja_nome = str(d.get("storeName") or d.get("store") or d.get("merchant") or "").strip()
            loja_slug = str(d.get("storeParam") or d.get("storeSlug") or "").strip().lower()
            if not loja_slug:
                for nome, slug_loja in PROMOBIT_LOJAS.items():
                    if loja_nome and nome.lower() in loja_nome.lower():
                        loja_slug = slug_loja
                        loja_nome = nome
                        break
            foto = d.get("offerPhoto") or d.get("image") or d.get("photo") or ""
            if isinstance(foto, dict):
                foto = foto.get("url") or foto.get("src") or ""
            ofertas.append({
                "offerId": oferta_id,
                "offerTitle": titulo,
                "offerPrice": preco,
                "offerOldPrice": antigo,
                "offerSlug": slug,
                "offerPhoto": foto,
                "storeName": loja_nome,
                "storeParam": loja_slug,
                "categoryId": d.get("categoryId"),
                "categoryName": d.get("categoryName") or "Categoria não informada",
                "offerStatusName": d.get("offerStatusName") or "ativa",
                "offerPriceType": d.get("offerPriceType") or "NORMAL",
                "offerCoupon": d.get("offerCoupon") or d.get("coupon") or "",
            })
    return ofertas


def urls_promobit(config):
    urls = [
        f"{PROMOBIT_BASE}/promocoes/mais-recentes/",
        f"{PROMOBIT_BASE}/",
        f"{PROMOBIT_BASE}/promocoes/menor-preco/",
        f"{PROMOBIT_BASE}/promocoes/em-alta/",
    ]
    for nome in config["promobit_lojas"]:
        slug = PROMOBIT_LOJAS.get(nome)
        if slug:
            urls.append(f"{PROMOBIT_BASE}/promocoes/loja/{slug}/")
    for categoria_id in config["promobit_categorias"]:
        slug = PROMOBIT_CATEGORIAS.get(categoria_id)
        if slug:
            urls.append(f"{PROMOBIT_BASE}/promocoes/{slug}/")
    return list(dict.fromkeys(urls))


def coletar_ofertas_promobit(config):
    ofertas = []
    vistos = set()

    for url in urls_promobit(config):
        texto = promobit_requisitar(url)
        if not texto:
            continue

        total_pagina = 0
        dados = promobit_extrair_next_data(texto)
        if isinstance(dados, dict):
            props = dados.get("props")
            if not isinstance(props, dict):
                props = {}
            page_props = props.get("pageProps")
            if not isinstance(page_props, dict):
                page_props = {}

            grupos = []
            server_offers = page_props.get("serverOffers")
            if isinstance(server_offers, dict):
                grupos.append(server_offers.get("offers"))
            grupos.append(page_props.get("serverFeaturedOffers"))

            for grupo in grupos:
                if not isinstance(grupo, list):
                    continue
                for oferta in grupo:
                    if not isinstance(oferta, dict):
                        continue
                    oferta_id = str(oferta.get("offerId") or "").strip()
                    if not oferta_id or oferta_id in vistos:
                        continue
                    vistos.add(oferta_id)
                    ofertas.append(oferta)
                    total_pagina += 1

        if total_pagina == 0:
            for oferta in _extrair_ofertas_promobit_json_alternativo(texto):
                oferta_id = str(oferta.get("offerId") or "").strip()
                if not oferta_id or oferta_id in vistos:
                    continue
                vistos.add(oferta_id)
                ofertas.append(oferta)
                total_pagina += 1

        if total_pagina == 0:
            print(f"[AVISO] Promobit sem __NEXT_DATA__/JSON-LD: {url}", file=sys.stderr)
        print(f"[INFO] Promobit {url}: {total_pagina} oferta(s)")

    return ofertas


def avaliar_oferta_promobit(oferta, config):
    lojas_permitidas = {
        PROMOBIT_LOJAS[nome]
        for nome in config["promobit_lojas"]
        if nome in PROMOBIT_LOJAS
    }
    loja_slug = str(oferta.get("storeParam") or "").strip().lower()
    loja_nome = str(oferta.get("storeName") or "").strip()
    if loja_slug not in lojas_permitidas and loja_nome not in config["promobit_lojas"]:
        return None

    try:
        categoria_id = int(oferta.get("categoryId"))
    except (TypeError, ValueError):
        categoria_id = None
    if categoria_id not in config["promobit_categorias"]:
        return None

    status = normalizar(oferta.get("offerStatusName"))
    if any(trecho in status for trecho in ("expirad", "bloquead", "removid")):
        return None

    tipo_preco = str(oferta.get("offerPriceType") or "").strip().upper()
    if tipo_preco and tipo_preco != "NORMAL":
        return None

    titulo = html.unescape(str(oferta.get("offerTitle") or "")).strip()
    if not titulo:
        return None

    original = para_numero(oferta.get("offerOldPrice"))
    preco = para_numero(oferta.get("offerPrice"))
    desconto = para_numero(oferta.get("offerDiscontPercentage"))
    if preco is None:
        return None

    slug = str(oferta.get("offerSlug") or "").strip()
    if not slug:
        return None

    nome_loja = next(
        (nome for nome, slug_loja in PROMOBIT_LOJAS.items() if slug_loja == loja_slug),
        loja_nome or "Loja não informada",
    )
    categoria_nome = str(oferta.get("categoryName") or "Categoria não informada").strip()

    cupom = str(
        oferta.get("offerCoupon")
        or oferta.get("coupon")
        or oferta.get("offerCouponCode")
        or ""
    ).strip()

    item = {
        "id": f"promobit:{oferta.get('offerId')}",
        "title": titulo,
        "store": nome_loja,
        "category": categoria_nome,
        "price": preco,
        "original_price": original,
        "coupon": cupom,
        "permalink": f"{PROMOBIT_BASE}/oferta/{slug}/",
        "image": normalizar_imagem_promobit(oferta.get("offerPhoto")),
        "data_publicacao": (
            oferta.get("offerDate") or oferta.get("createdAt")
            or oferta.get("created_at") or oferta.get("publishedAt") or ""
        ),
    }
    item = aceitar_oferta(item, desconto)
    if item is None:
        return None
    return item, categoria_nome, item.get("desconto_real")


def limpar_html(texto):
    texto = re.sub(r"<br\s*/?>", "\n", str(texto or ""), flags=re.IGNORECASE)
    texto = re.sub(r"<[^>]+>", "", texto)
    return html.unescape(texto).strip()


def pelando_requisitar():
    try:
        resposta = PELANDO_SESSION.get(PELANDO_API_URL, timeout=TIMEOUT)
    except requests.RequestException as erro:
        print(f"[ERRO] Pelando API: {erro}", file=sys.stderr)
        return None

    if resposta.status_code != 200:
        print(f"[ERRO] Pelando API: HTTP {resposta.status_code}", file=sys.stderr)
        return None

    try:
        return resposta.json()
    except ValueError as erro:
        print(f"[ERRO] Pelando API: JSON inválido: {erro}", file=sys.stderr)
        return None


def coletar_ofertas_pelando():
    dados = pelando_requisitar()
    if not isinstance(dados, dict):
        return []

    conteudo = dados.get("data")
    if not isinstance(conteudo, dict):
        conteudo = {}
    itens = conteudo.get("deals")
    if not isinstance(itens, list):
        print("[ERRO] Pelando API: resposta sem lista de deals", file=sys.stderr)
        return []

    ofertas = []
    vistos = set()
    for deal in itens:
        if not isinstance(deal, dict):
            continue

        deal_id = str(deal.get("id") or "").strip()
        titulo = str(deal.get("title") or "").strip()
        slug = str(deal.get("slug") or "").strip()
        if not deal_id or not titulo or not slug or deal_id in vistos:
            continue
        vistos.add(deal_id)

        preco = preco_flexivel(deal.get("price"))
        if preco is None or preco <= 0:
            continue

        loja = "Pelando"
        loja_obj = deal.get("store")
        if isinstance(loja_obj, dict) and loja_obj.get("name"):
            loja = str(loja_obj.get("name")).strip() or loja

        desconto = para_numero(deal.get("discountPercentage"))
        original = None
        if desconto is not None and 0 < desconto < 100:
            original = round(preco / (1 - desconto / 100), 2)
            if original <= preco:
                original = None

        ofertas.append(
            {
                "id": deal_id,
                "title": titulo,
                "store": loja,
                "price": preco,
                "original_price": original,
                "discount": desconto,
                "permalink": f"{PELANDO_BASE}/d/{slug}",
                "data_publicacao": deal.get("createdAt") or deal.get("created_at") or deal.get("date") or "",
            }
        )

    print(f"[INFO] Pelando: {len(ofertas)} oferta(s) coletada(s)")
    return ofertas


def coletar_ofertas_adrenaline():
    """Coleta ofertas do feed RSS do Adrenaline For Sale.
    Timeout de 4s para nao pesar na RAM do Render."""
    url = "https://forum.adrenaline.com.br/forums/for-sale.221/index.rss"
    try:
        import feedparser
        feed = feedparser.parse(url, timeout=4.0)
        ofertas = []
        if feed.bozo:
            return ofertas
        for entry in feed.entries:
            try:
                titulo = str(entry.get("title") or "").strip()
                link = str(entry.get("link") or "").strip()
                if not titulo or not link:
                    continue
                # Extrair preco do titulo se houver
                preco = None
                m = re.search(r"r\$\s*([0-9.,]+)", titulo)
                if m:
                    preco = converter_preco_br(m.group(1))
                # Extrair imagem
                imagem = entry.get("image") or entry.get("enclosure")
                if isinstance(imagem, dict):
                    imagem = imagem.get("link") or imagem.get("href")
                elif isinstance(imagem, str):
                    imagem = imagem
                else:
                    imagem = None
                ofertas.append({
                    "title": titulo,
                    "link": link,
                    "price": preco,
                    "image": imagem,
                    "source": "adrenaline",
                })
            except Exception:
                continue
        return ofertas
    except Exception:
        return []


def coletar_ofertas_pechinchou():
    """Coleta ofertas recentes do Pechinchou.com.br.
    Timeout de 4s para nao pesar na RAM do Render."""
    try:
        resposta = PAGE_SESSION.get("https://pechinchou.com.br/", timeout=4.0)
        if resposta.status_code != 200:
            return []
        texto = resposta.text or ""
        ofertas = []
        # Extrair blocos de ofertas (procurar por estruturas de produto)
        for match in re.finditer(
            r'<[^>]+class="[^"]*product[^"]*"[^>]*>(.*?)</[^>]+>',
            texto,
            re.DOTALL | re.IGNORECASE,
        ):
            bloco = match.group(1)
            try:
                # Extrair titulo
                titulo_match = re.search(
                    r'<[^>]+class="[^"]*title[^"]*"[^>]*>(.*?)</[^>]+>',
                    bloco,
                    re.DOTALL | re.IGNORECASE,
                )
                titulo = str(titulo_match.group(1).strip()) if titulo_match else ""
                if not titulo or len(titulo) < 6:
                    continue
                # Extrair link da loja
                link_match = re.search(
                    r'href="([^"]+)"',
                    bloco,
                )
                link = str(link_match.group(1)).strip() if link_match else ""
                if not link:
                    continue
                # Extrair preco
                preco_match = re.search(
                    r'R\$\s*([0-9.,]+)',
                    bloco,
                )
                preco = converter_preco_br(preco_match.group(1)) if preco_match else None
                ofertas.append({
                    "title": titulo,
                    "link": link,
                    "price": preco,
                    "image": None,
                    "source": "pechinchou",
                })
            except Exception:
                continue
        return ofertas
    except Exception:
        return []


def avaliar_oferta_pelando(oferta):
    titulo = str(oferta.get("title") or "").strip()
    preco = preco_flexivel(oferta.get("price"))
    if not titulo or not oferta.get("permalink") or preco is None or preco <= 0:
        return None

    desconto = para_numero(oferta.get("discount"))
    if desconto is None:
        desconto = desconto_de_texto(titulo)

    item = {
        "id": f"pelando:{oferta['id']}",
        "title": titulo,
        "store": oferta.get("store") or "Pelando",
        "price": preco,
        "original_price": preco_flexivel(oferta.get("original_price")),
        "permalink": oferta.get("permalink") or "",
        "data_publicacao": oferta.get("data_publicacao") or oferta.get("createdAt") or oferta.get("date") or "",
    }
    item = aceitar_oferta(item, desconto)
    if item is None:
        return None
    return item, item.get("desconto_real")


def telegram_requisitar(canal):
    url = TELEGRAM_PUBLICO_URL.format(canal=canal)
    try:
        resposta = TELEGRAM_PUBLICO_SESSION.get(url, timeout=TIMEOUT)
    except requests.RequestException as erro:
        print(f"[ERRO] Telegram {url}: {erro}", file=sys.stderr)
        return None

    if resposta.status_code != 200:
        print(f"[ERRO] Telegram {url}: HTTP {resposta.status_code}", file=sys.stderr)
        return None

    return resposta.text


def extrair_link_mensagem(bloco):
    for link in re.findall(r'href="([^"]+)"', bloco):
        link = html.unescape(link)
        valido = link_valido(link)
        if valido:
            return valido
    return None


def coletar_mensagens_telegram(config):
    mensagens = []
    canais_filtrados = []
    for canal in config["telegram_canais"]:
        if normalizar(str(canal)) and "economister" in normalizar(str(canal)):
            continue
        canais_filtrados.append(canal)
    for canal in canais_filtrados:
        texto = telegram_requisitar(canal)
        if not texto:
            continue

        total_canal = 0
        for bloco in re.split(r'(?=<div class="tgme_widget_message_wrap)', texto):
            if "tgme_widget_message_text" not in bloco:
                continue

            post = re.search(
                r'<div class="tgme_widget_message[^"]*"[^>]*data-post="([^"]+)"',
                bloco,
            )
            conteudo = re.search(
                r'<div class="tgme_widget_message_text[^"]*"[^>]*>(.*?)</div>',
                bloco,
                re.DOTALL,
            )
            if not post or not conteudo:
                continue

            mensagem = limpar_html(conteudo.group(1))
            if not mensagem:
                continue

            m_data_tg = re.search(r'<time[^>]*datetime="([^"]+)"', bloco)
            mensagens.append(
                {
                    "id": f"telegram:{post.group(1)}",
                    "channel": canal,
                    "text": mensagem,
                    "permalink": extrair_link_mensagem(bloco),
                    "image": extrair_imagem_telegram(bloco),
                    "data_publicacao": (m_data_tg.group(1) if m_data_tg else ""),
                }
            )
            total_canal += 1

        print(f"[INFO] Telegram @{canal}: {total_canal} mensagem(ns)")

    return mensagens


def _eh_cupon_da_hora(texto):
    """Verifica se a mensagem eh um aviso de cupons da hora (sem oferta de produto especifico)."""
    t = normalizar(texto)
    if not t:
        return False
    # Padrões de cupons da hora: canais que divulgam cupons ativos
    # NÃO bloquear: "Cupons no APP Magalu", "Cupom Shopee", "Cupom Mercado Livre"
    # Se contiver "cupom" + loja/ canal, eh cupom da hora (sem preço de produto)
    padroes_cupon_hora = [
        r"cupom\s+mercado\s+livre",
        r"cupom\s+shopee",
        r"cupons?\s+no\s+app",
        r"cupons?\s+do\s+app",
        r"cupom\s+app",
    ]
    for pat in padroes_cupon_hora:
        if re.search(pat, t):
            return True
    # Verificar se eh exclusivamente cupons (sem preco de produto)
    # Se tem "de R$" ou preco monetario, pode ser oferta normal
    if re.search(r"r\$", t) and not re.search(r"r\$\s*\d", t):
        # Tem R$ mas nao tem numero depois imediatamente -> pode ser cupom da hora
        pass
    return False


def _formatar_cupon_hora(codigos, loja_resumo, link, canal):
    """Formata mensagem de cupons da hora com codigos copiaveis."""
    linhas = ["🎟️ CUPONS ATIVOS ENCONTRADOS"]
    resumo = f"<Resumo limpo da {loja_resumo}/regra>"
    linhas.append(resumo)
    codigos_str = " • ".join(f"`{c}`" for c in codigos)
    linhas.append(f"Cupons: {codigos_str}")
    linhas.append(f"<Link limpo>")
    linhas.append(f"(Canal: {_nome_canal_mon(canal)})")
    return "\n\n".join(linhas)


def _extrair_loja_de_texto(texto):
    """Extrai nome da loja do texto do cupom da hora."""
    t = normalizar(texto)
    lojas = ["magalu", "shopee", "mercado livre", "mercadolivre"]
    for loja in lojas:
        if loja in t:
            return loja.title()
    return "Loja"


def avaliar_mensagem_telegram(mensagem):
    texto = str(mensagem.get("text") or "").strip()
    if not texto:
        return None

    link = mensagem.get("permalink")
    if not link:
        return None

    # Verificar se eh cupons da hora (nao e oferta de produto especifico)
    if _eh_cupon_da_hora(texto):
        # Mensagem de cupons da hora - processar sem travas de preco
        codigos = extrair_cupom_telegram(texto)
        if not codigos:
            return None

        loja_resumo = _extrair_loja_de_texto(texto)
        # Limpar link (remover params de afiliado) - Telegram copia e cola preserva link original
        canal = mensagem.get("channel", "desconhecido")
        origem_tg = f"Telegram @{canal}"
        link_limpo = link if _item_eh_telegram_mon({"id": mensagem.get("id"), "origem": origem_tg}) else _limpar_params_magalu(link)

        # Montar item sem aplicar aceitar_oferta (nao ha preco para verificar)
        item = {
            "id": mensagem["id"],
            "title": f"Cupons da Hora - {loja_resumo}",
            "store": f"Telegram @{mensagem['channel']}",
            "origem": origem_tg,
            "canal": f"@{canal}",
            "price": None,
            "original_price": None,
            "coupon": codigos,
            "permalink": link_limpo,
            "image": mensagem.get("image"),
            "is_cupon_hora": True,
            "data_publicacao": mensagem.get("data_publicacao") or "",
        }

        # Aplicar anti-repeticao diaria pelos codigos de cupom
        # Verificar se algum desses codigos ja foi enviado hoje
        hoje = _hoje_br()
        codigos_ja_enviados = set()
        with _ENVIO_LOCK:
            itens_hoje = dict(ENVIADOS_HOJE_UNICO)
        for cod in codigos:
            for chave, reg in itens_hoje.items():
                if reg.get("preco") is None and reg.get("titulo", "").startswith("Cupons da Hora"):
                    # Verificar se o codigo apareceu no titulo ou registro
                    texto_reg = reg.get("titulo", "")
                    if cod.upper() in normalizar(texto_reg):
                        codigos_ja_enviados.add(cod)

        # Filtrar codigos ja enviados hoje
        codigos_novos = [c for c in codigos if c not in codigos_ja_enviados]
        if not codigos_novos:
            # Todos os codigos ja foram enviados, ainda assim retornar para nao bloquear o canal
            # mas nao enviar avisos duplicados
            codigos_novos = codigos[:1] if codigos else []

        item["coupon"] = codigos_novos
        item["_cupom_hora_metodo"] = "formatado"

        return item, None

    # Processamento normal para ofertas de produto
    nome = nome_produto_telegram(texto, link or "")
    if not nome or titulo_generico(nome):
        return None

    preco, original = preco_e_original(texto)
    desconto = desconto_de_texto(texto)
    if mensagem["channel"] == "pelandobr":
        loja = "Pelando (Telegram)"
    else:
        loja = f"Telegram @{mensagem['channel']}"
    item = {
        "id": mensagem["id"],
        "title": nome,
        "store": loja,
        "origem": f"Telegram @{mensagem.get('channel', 'desconhecido')}",
        "canal": f"@{mensagem.get('channel', 'desconhecido')}",
        "price": preco,
        "original_price": original,
        "coupon": extrair_cupom_telegram(texto),
        "permalink": link,
        "image": mensagem.get("image"),
        "data_publicacao": mensagem.get("data_publicacao") or "",
    }
    item = aceitar_oferta(item, desconto)
    if item is None:
        return None
    return item, item.get("desconto_real")


def tokens_texto(texto):
    return set(re.findall(r"[a-z0-9]+", normalizar(texto)))


def tokens_categoria(nome):
    return {
        token
        for token in tokens_texto(nome)
        if len(token) >= 4 and token not in PALAVRAS_VAZIAS
    }


def categoria_correspondente(detail, config):
    caminho = detail.get("category_path") or []
    if isinstance(caminho, str):
        caminho = [caminho]

    partes = []
    for parte in caminho:
        if isinstance(parte, dict):
            for chave in ("name", "nome", "id"):
                if parte.get(chave):
                    partes.append(str(parte[chave]))
        else:
            partes.append(str(parte))

    caminho_tokens = tokens_texto(" ".join(partes))
    if not caminho_tokens:
        return None

    for categoria in config["categorias"]:
        categoria_id = normalizar(categoria["id"])
        if categoria_id and categoria_id in caminho_tokens:
            return categoria
        if tokens_categoria(categoria["nome"]) & caminho_tokens:
            return categoria

    return None


def nome_vendedor(item):
    seller = item.get("seller") or {}
    if not isinstance(seller, dict):
        seller = {}
    nome = str(
        seller.get("name")
        or seller.get("nickname")
        or "Vendedor não informado"
    ).strip()
    if item.get("is_official_store"):
        return f"{nome} (Loja Oficial)"
    return nome


def vendedor_confiavel(item, config):
    if item.get("is_official_store"):
        return True

    avaliacoes = item.get("reviews_summary") or {}
    if not isinstance(avaliacoes, dict):
        avaliacoes = {}
    nota = para_numero(avaliacoes.get("rating_average"))
    total = para_numero(avaliacoes.get("total"))
    if nota is None or total is None:
        return False

    return nota >= config["nota_minima_produto"] and total >= config["avaliacoes_minimas"]


def montar_item(detail, deal):
    preco = detail.get("price") or {}
    seller = detail.get("seller") or {}
    if not isinstance(preco, dict):
        preco = {}
    if not isinstance(seller, dict):
        seller = {}

    avaliacoes = detail.get("reviews_summary") or deal.get("reviews_summary") or {}
    if not isinstance(avaliacoes, dict):
        avaliacoes = {}

    return {
        "id": str(detail.get("item_id") or deal.get("item_id") or "").strip(),
        "title": str(detail.get("title") or deal.get("title") or "").strip(),
        "permalink": str(detail.get("permalink") or deal.get("permalink") or "").strip(),
        "price": para_numero(preco.get("current")),
        "original_price": para_numero(preco.get("previous")),
        "seller": seller,
        "is_official_store": bool(deal.get("is_official_store")),
        "reviews_summary": avaliacoes,
        "condition": detail.get("condition_normalized") or detail.get("condition"),
        "availability": detail.get("availability"),
        "in_stock": detail.get("in_stock"),
        "category_path": detail.get("category_path"),
        "image": normalizar_imagem(
            extrair_imagem_fonte(detail) or extrair_imagem_fonte(deal)
        ),
    }


def avaliar_detalhe(detail, deal, config):
    if not isinstance(detail, dict):
        return None

    item = montar_item(detail, deal)
    if not item["id"] or not item["title"]:
        return None
    if titulo_ignorado(item["title"]) or titulo_generico(item["title"]):
        return None

    condicao = normalizar(item.get("condition"))
    if condicao not in {"new", "novo"}:
        return None

    in_stock = item.get("in_stock")
    if in_stock is False:
        return None
    if in_stock is None:
        disponibilidade = normalizar(item.get("availability"))
        if any(trecho in disponibilidade for trecho in ("sem estoque", "indisponivel", "esgotado")):
            return None

    categoria = categoria_correspondente(detail, config)
    if categoria is None:
        return None

    if not vendedor_confiavel(item, config):
        return None

    desconto = para_numero(deal.get("discount_pct")) if isinstance(deal, dict) else None
    item = aceitar_oferta(item, desconto)
    if item is None:
        return None
    return item, categoria, item.get("desconto_real")


def reefapi_post(reef_key, action, payload):
    url = REEFAPI_URL.format(action=action)

    try:
        resposta = REEF_SESSION.post(
            url,
            headers={"x-api-key": reef_key},
            json=payload,
            timeout=TIMEOUT,
        )
    except requests.RequestException as erro:
        print(f"[ERRO] ReefAPI {action}: {erro}", file=sys.stderr)
        return None

    if resposta.status_code != 200:
        print(
            f"[ERRO] ReefAPI {action}: HTTP {resposta.status_code} {resposta.text[:300]}",
            file=sys.stderr,
        )
        return None

    try:
        dados = resposta.json()
    except ValueError as erro:
        print(f"[ERRO] ReefAPI {action}: resposta inválida: {erro}", file=sys.stderr)
        return None

    if not isinstance(dados, dict) or not dados.get("ok"):
        erro = dados.get("error") if isinstance(dados, dict) else None
        print(f"[ERRO] ReefAPI {action}: {erro}", file=sys.stderr)
        return None

    return dados.get("data")


def buscar_deals(reef_key, config):
    payload = {
        "site_id": config["reefapi_site_id"],
        "max_pages": config["reefapi_max_pages"],
        "min_discount": 0,
        "sort": "discount",
    }
    dados = reefapi_post(reef_key, "deals", payload)
    itens = dados.get("items") if isinstance(dados, dict) else None
    if not isinstance(itens, list):
        print("[AVISO] ReefAPI deals não retornou itens.", file=sys.stderr)
        return []

    print(
        f"[INFO] ReefAPI deals: {len(itens)} oferta(s) recebida(s) "
        "para avaliação."
    )
    return itens


def escapar_html(texto):
    return (
        str(texto)
        .replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
    )


def extrair_cupom_telegram(texto):
    if not texto:
        return ""
    padrao = re.compile(
        r"(?i)\bcupom\b\s*(?:de\s+desconto\s*)?[:\-]?\s*([A-Za-z0-9_-]{3,30})"
    )
    ignorados = {
        "NO", "NA", "DO", "DA", "DE", "EM", "PARA", "COM", "SEM",
        "SITE", "APP", "LINK", "APLICADO", "DISPONIVEL", "GRATIS", "OFF",
    }
    codigos = []
    for match in padrao.finditer(texto):
        codigo = match.group(1).strip()
        if codigo.upper() not in ignorados and codigo not in codigos:
            codigos.append(codigo)
    return codigos if codigos else ""


def limpar_url(url):
    url = html.unescape(str(url or "")).strip().strip("'\"<>")
    if url.startswith("//"):
        url = "https:" + url
    return url.rstrip(".,;)")


_RESOLVER_URL_CACHE_MON = {}
_RESOLVER_URL_CACHE_LOCK_MON = threading.Lock()
_RESOLVER_URL_CACHE_TTL_MON = 3600.0
_RESOLVER_URL_CACHE_MAX_MON = 250


def resolver_e_limpar_url(url, timeout=2.0):
    """v10.9: resolve URL real de loja (Mercado Livre sem montar /p/MLB) com cache RAM e fallback ao link original."""
    if not url or not url.startswith(("http://", "https://")):
        return ""
    chave = url.strip()
    agora = time.time()
    with _RESOLVER_URL_CACHE_LOCK_MON:
        item = _RESOLVER_URL_CACHE_MON.get(chave)
        if item and agora - item[0] <= _RESOLVER_URL_CACHE_TTL_MON:
            return item[1]
    resultado = ""
    fallback_original = _limpar_params_rastreio(url) if url else ""
    ml_original = _eh_link_ml_curto_mon(url)
    if fallback_original and not ml_original and url_loja_direta(chave):
        with _RESOLVER_URL_CACHE_LOCK_MON:
            _RESOLVER_URL_CACHE_MON[chave] = (agora, fallback_original)
        return fallback_original
    try:
        r = PAGE_SESSION.get(
            url,
            timeout=_timeout_http_mon(timeout),
            allow_redirects=True,
            headers={"User-Agent": PAGE_SESSION.headers.get("User-Agent", "Mozilla/5.0")},
        )
        final = str(getattr(r, "url", url) or url)
        status = int(getattr(r, "status_code", 0) or 0)
        html_texto = getattr(r, "text", "") or ""
        host_final = (urlparse(final).netloc or "").lower()
        path_final = (urlparse(final).path or "").lower()
        texto_low = (html_texto or "").lower()
        pagina_404 = status in (404, 410) or "parece que esta pagina nao existe" in texto_low
        ml_contexto = (
            ml_original
            or host_final.endswith("meli.la")
            or "/sec/" in path_final
            or path_final.startswith("/sec")
            or "mercadolivre" in host_final
            or "mercadolibre" in host_final
        )
        if ml_contexto:
            candidato = ""
            if not pagina_404 and ("mercadolivre" in host_final or "mercadolibre" in host_final):
                if (
                    "/social" not in path_final
                    and "/sec" not in path_final
                    and re.search(r"/(?:p/)?mlb-?\d+", path_final, re.IGNORECASE)
                ):
                    candidato = final
            if not candidato and not pagina_404 and html_texto:
                texto_un = html.unescape(html_texto)
                m_id = (
                    re.search(r'item_id["\']?\s*[:=]\s*["\']?(MLB\d{6,})', texto_un, re.IGNORECASE)
                    or re.search(r'itemId["\']?\s*[:=]\s*["\']?(MLB\d{6,})', texto_un, re.IGNORECASE)
                )
                ml_id = m_id.group(1).upper() if m_id else ""
                alt = _extrair_url_ml_produto_de_html_mon(texto_un, final or url, ml_id)
                if alt:
                    candidato = alt
            if candidato:
                resultado = _limpar_params_rastreio(candidato)
            else:
                resultado = fallback_original
        else:
            limpo = _limpar_params_rastreio(final)
            if limpo:
                resultado = limpo
            try:
                if status == 200 and not resultado:
                    alternativo = _extrair_url_final_de_html(html_texto, final)
                    if alternativo and alternativo != final:
                        cand = _limpar_params_rastreio(alternativo)
                        host_cand = (urlparse(cand).netloc or "").lower()
                        path_cand = (urlparse(cand).path or "").lower()
                        if (
                            cand
                            and host_loja_permitida(host_cand)
                            and not host_cand.endswith("meli.la")
                            and "/sec/" not in path_cand
                        ):
                            resultado = cand
            except Exception:
                pass
    except Exception as e:
        print(f"[AVISO] resolver_e_limpar_url {url[:80]}: {e}", file=sys.stderr)
        resultado = fallback_original
    if not resultado:
        resultado = fallback_original
    with _RESOLVER_URL_CACHE_LOCK_MON:
        if len(_RESOLVER_URL_CACHE_MON) >= _RESOLVER_URL_CACHE_MAX_MON:
            for k in sorted(_RESOLVER_URL_CACHE_MON, key=lambda x: _RESOLVER_URL_CACHE_MON[x][0])[:50]:
                _RESOLVER_URL_CACHE_MON.pop(k, None)
        _RESOLVER_URL_CACHE_MON[chave] = (agora, resultado)
    return resultado


def _limpar_params_magalu(url):
    """Remove parâmetros de afiliado da Magalu: partner_id, promoter_id, pid, c, seller_id."""
    url = limpar_url(url)
    if not url:
        return ""
    try:
        partes = urlparse(url)
        host = (partes.netloc or "").lower()
        caminho = partes.path or "/"
        query = partes.query or ""
        # Remove params específicos da Magalu
        drop_prefixes = ("partner_id=", "promoter_id=", "pid=", "c=", "seller_id=")
        drop_exact = {"partner_id", "promoter_id", "pid", "c", "seller_id"}
        params = parse_qsl(query, keep_blank_values=True)
        novas_params = []
        for k, v in params:
            kl = k.lower()
            if kl.startswith(drop_prefixes) or kl in drop_exact:
                continue
            novas_params.append((k, v))
        nova_query = urlencode(novas_params, doseq=True)
        # Limpar caminho de /p/ para formato limpo
        return f"https://{host}{caminho}?{nova_query}" if nova_query else f"https://{host}{caminho}"
    except Exception:
        return url.split("?")[0]


def _host_encurtador_monitor(host):
    host = (host or "").lower().strip().split(":")[0]
    if host.startswith("www."):
        host = host[4:]
    if not host:
        return False
    if host in HOSTS_CURTOS_LOJA:
        return True
    if host.endswith((".to", ".la", ".ee")) or host.startswith("s.click."):
        return True
    return host.endswith(".xetlinks.com")


def host_loja_permitida(host):
    host = host.lower().strip()
    if host.startswith("www."):
        host = host[4:]
    if not host:
        return False
    if _host_encurtador_monitor(host):
        return False
    bloqueados = (
        "media",
        "images",
        "img",
        "static",
        "cdn",
        "promobit",
        "promoby",
        "t.me",
        "telegram",
        "telesco",
        "google",
        "facebook",
        "instagram",
        "youtube",
        "whatsapp",
        "tiktok",
    )
    if any(termo in host for termo in bloqueados):
        return False
    if "shopeemobile" in host or "trackingsdk" in host:
        return False
    return (
        host.endswith("amazon.com.br")
        or host.endswith("amazon.com")
        or host.endswith("mercadolivre.com.br")
        or host.endswith("mercadolivre.com")
        or host.endswith("mercadolibre.com")
        or host.endswith("magazineluiza.com.br")
        or host.endswith("magazinevoce.com.br")
        or host.endswith("magalu.com")
        or host.endswith("shopee.com.br")
        or host.endswith("shopee.com")
        or host.endswith("kabum.com.br")
        or host.endswith("aliexpress.com")
        or host.endswith("casasbahia.com.br")
        or host.endswith("extra.com.br")
        or host.endswith("pontofrio.com.br")
        or host.endswith("americanas.com.br")
        or host.endswith("carrefour.com.br")
        or host.endswith("fastshop.com.br")
        or host.endswith("terabyteshop.com.br")
        or host.endswith("pichau.com.br")
        or host.endswith("samsung.com")
        or host.endswith("lg.com")
        or host.endswith("dell.com")
        or host.endswith("lenovo.com")
        or host.endswith("acer.com")
        or host.endswith("hp.com")
        or host.endswith("positivo.com.br")
        or host.endswith("motorola.com.br")
        or host.endswith("motorola.com")
        or host.endswith("xiaomi.com")
        or host.endswith("mi.com")
        or host.endswith("netshoes.com.br")
        or host.endswith("centauro.com.br")
        or host.endswith("nike.com.br")
        or host.endswith("adidas.com.br")
        or host.endswith("renner.com.br")
        or host.endswith("riachuelo.com.br")
        or host.endswith("shein.com")
    )


def eh_link_loja(url):
    url = limpar_url(url)
    if not url.startswith(("http://", "https://")):
        return False
    if re.search(r"\.(?:jpg|jpeg|png|gif|webp|svg|css|js)(?:\?|$)", url, re.IGNORECASE):
        return False
    partes = urlparse(url)
    if not partes.netloc:
        return False
    return host_loja_permitida(partes.netloc)


HOSTS_CURTOS_LOJA = {
    "amzlink.to", "amzn.to", "a.co", "amzn.com", "link.amazon", "amzn.xetlinks.com", "xetlinks.com",
    "shope.ee", "shp.ee", "s.shopee.com.br", "meli.la", "bit.ly", "t.co",
    "tinyurl.com", "encurtador.com.br", "encurtos.com", "encurta.link", "encurta.ai",
    "encurta.net", "cutt.ly", "linktr.ee", "divulgador.magalu.com", "ofertou.ai",
    "s.click.aliexpress.com", "a.aliexpress.com",
}
HOSTS_AGREGADORES_LINK = {
    "gatry.com", "pelando.com.br", "pelando.com", "promobit.com",
    "promobit.com.br", "promoby.me", "hardmob.com.br",
}


def normalizar_link_canonico_loja(url):
    return _limpar_params_rastreio(url)


def _extrair_url_final_de_html(texto, url_atual):
    """v10.7: extrai URL final via meta refresh, window.location, og:url e link canonical."""
    bruto = str(texto or "")
    if not bruto:
        return url_atual
    base = str(url_atual or "")

    def _abs(valor):
        u = html.unescape(str(valor or "").strip().strip("'\""))
        if not u:
            return ""
        if u.startswith("//"):
            u = "https:" + u
        if u.lower().startswith(("http://", "https://")):
            return u
        if base and u.startswith("/"):
            return urljoin(base, u)
        return ""

    for tag in re.findall(r"<meta\b[^>]*>", bruto, re.IGNORECASE | re.DOTALL):
        if "refresh" not in tag.lower():
            continue
        conteudo = re.search(r'content\s*=\s*["\']([^"\']+)["\']', tag, re.IGNORECASE)
        if conteudo:
            m_url = re.search(r"url\s*=\s*([^;\"'\s>]+)", conteudo.group(1), re.IGNORECASE)
            alvo = _abs(m_url.group(1) if m_url else conteudo.group(1))
            if alvo:
                return alvo

    for tag in re.findall(r"<link\b[^>]*>", bruto, re.IGNORECASE | re.DOTALL):
        if "canonical" not in tag.lower():
            continue
        href = re.search(r'href\s*=\s*["\']([^"\']+)["\']', tag, re.IGNORECASE)
        alvo = _abs(href.group(1)) if href else ""
        if alvo:
            return alvo

    padroes_js = (
        r'(?:window\.)?location(?:\.href)?\s*=\s*["\']([^"\']+)["\']',
        r'(?:window\.)?location\.(?:replace|assign)\s*\(\s*["\']([^"\']+)["\']',
        r'window\.location\.href\s*=\s*["\']([^"\']+)["\']',
        r'window\.open\s*\(\s*["\']([^"\']+)["\']',
    )
    for pattern in padroes_js:
        match = re.search(pattern, bruto, re.IGNORECASE)
        if match:
            alvo = _abs(match.group(1))
            if alvo:
                return alvo

    for tag in re.findall(r"<meta\b[^>]*>", bruto, re.IGNORECASE | re.DOTALL):
        if re.search(r'(?:property|name)\s*=\s*["\'](?:og:url|twitter:url)["\']', tag, re.IGNORECASE):
            conteudo = re.search(r'content\s*=\s*["\']([^"\']+)["\']', tag, re.IGNORECASE)
            alvo = _abs(conteudo.group(1)) if conteudo else ""
            if alvo:
                return alvo

    return url_atual


def _eh_link_ml_curto_mon(url):
    """v10.9: link curto real do Mercado Livre (meli.la ou /sec/)."""
    try:
        u = str(url or "").strip()
        if not u.lower().startswith(("http://", "https://")):
            return False
        p = urlparse(u)
        host = (p.netloc or "").lower().split(":")[0]
        if host.startswith("www."):
            host = host[4:]
        path = (p.path or "").lower()
        if host == "meli.la" or host.endswith(".meli.la"):
            return True
        if "mercadolivre" in host or "mercadolibre" in host:
            return path == "/sec" or path.startswith("/sec/") or "/sec/" in path
        return False
    except Exception:
        return False


def _eh_host_ml_mon(url):
    try:
        host = (urlparse(str(url or "")).netloc or "").lower().split("@")[-1].split(":")[0]
        if host.startswith("www."):
            host = host[4:]
        return (
            host == "mercadolivre.com.br" or host.endswith(".mercadolivre.com.br")
            or host == "mercadolivre.com" or host.endswith(".mercadolivre.com")
            or host == "mercadolibre.com" or host.endswith(".mercadolibre.com")
        )
    except Exception:
        return False


def _extrair_url_ml_produto_de_html_mon(texto, base_url="", ml_id=""):
    """v10.9: extrai URL real de produto ML do HTML (JSON/meta/links), sem montar /p/MLB."""
    bruto = html.unescape(str(texto or ""))
    if not bruto:
        return ""
    bruto = bruto.replace("\\/", "/")
    bruto = re.sub(r"\\u([0-9a-fA-F]{4})", lambda m: chr(int(m.group(1), 16)), bruto)
    bruto = html.unescape(bruto)
    alvo = re.sub(r"\D", "", str(ml_id or ""))
    candidatos = []

    def _add(valor):
        v = str(valor or "").strip().strip("\"'")
        if not v:
            return
        if v.startswith("//"):
            v = "https:" + v
        elif not v.lower().startswith(("http://", "https://")):
            if re.match(r"^(?:www\.|produto\.)?mercadolivr[eo]\.com(?:\.br)?/", v, re.IGNORECASE):
                v = "https://" + v
            elif v.startswith("/") and base_url:
                v = urljoin(base_url, v)
            else:
                return
        if not _eh_host_ml_mon(v):
            return
        path = (urlparse(v).path or "").lower()
        if not re.search(r"/(?:p/)?mlb-?\d+", path):
            return
        if any(x in path for x in ("/social", "/sec", "/gz", "/jm/", "/acessibilidade", "/c/")):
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


def _resolver_meli_la_ou_sec(url, timeout=2.0):
    """v10.9: resolve meli.la ou /sec/ para URL real de produto; nunca monta /p/MLB."""
    from urllib.parse import urlparse

    host = (urlparse(url).netloc or "").lower()
    path = (urlparse(url).path or "").lower()

    if _eh_link_ml_curto_mon(url) or host.endswith("meli.la") or "/sec/" in path or path.startswith("/sec") or "/social/" in path or path.startswith("/social"):
        try:
            resposta = PAGE_SESSION.get(url, timeout=_timeout_http_mon(timeout), allow_redirects=True)
            status = int(getattr(resposta, "status_code", 0) or 0)
            final = str(getattr(resposta, "url", url) or url)
            corpo = getattr(resposta, "text", "") or ""
            if status in (404, 410) or "parece que esta pagina nao existe" in corpo.lower():
                return ""
            path_final = (urlparse(final).path or "").lower()
            if _eh_host_ml_mon(final) and "/social" not in path_final and "/sec" not in path_final:
                if re.search(r"/(?:p/)?mlb-?\d+", path_final, re.IGNORECASE):
                    return _limpar_params_rastreio(final)
            texto_un = html.unescape(corpo)
            m_id = (
                re.search(r'item_id["\']?\s*[:=]\s*["\']?(MLB\d{6,})', texto_un, re.IGNORECASE)
                or re.search(r'itemId["\']?\s*[:=]\s*["\']?(MLB\d{6,})', texto_un, re.IGNORECASE)
            )
            ml_id = m_id.group(1).upper() if m_id else ""
            achado = _extrair_url_ml_produto_de_html_mon(texto_un, final or url, ml_id)
            if achado:
                return _limpar_params_rastreio(achado)
        except Exception as e:
            print(f"[AVISO] Falha resolvendo meli.la/: {e}", file=sys.stderr)
        return ""
    return ""


def _limpar_params_rastreio(url):
    url = limpar_url(url)
    if not url:
        return ""
    try:
        partes = urlparse(url)
        from urllib.parse import parse_qsl, urlencode, urlunsplit
        host = (partes.netloc or "").lower().split("@")[-1].split(":")[0]
        host_sem_www = host[4:] if host.startswith("www.") else host
        caminho = partes.path or "/"
        if "shopeemobile" in host_sem_www or "trackingsdk" in host_sem_www:
            return ""
        if "shopee" in host_sem_www:
            m = re.search(r"/product/(\d+)/(\d+)", caminho) or re.search(r"-i\.(\d+)\.(\d+)", caminho)
            if m:
                return f"https://shopee.com.br/product/{m.group(1)}/{m.group(2)}"
            return ""
        if host_sem_www.endswith("amazon.com.br") or host_sem_www == "amazon.com" or host_sem_www.endswith(".amazon.com"):
            m_asin = re.search(r"/(?:dp|gp/product|gp/aw/d)/([A-Za-z0-9]{10})(?:/|$)", caminho, flags=re.IGNORECASE)
            if m_asin:
                return f"https://www.amazon.com.br/dp/{m_asin.group(1).upper()}"
        if "mercadolivre" in host_sem_www or "mercadolibre" in host_sem_www:
            # v10.9: preserva a URL real do Mercado Livre (nunca monta /p/MLB a mao).
            caminho = re.sub(r"/+$", "", caminho) or "/"
        if "aliexpress" in host_sem_www:
            m_ali = re.search(r"/item/(?:[^/?#]*?-)?(\d+)\.html", caminho, flags=re.IGNORECASE)
            if m_ali:
                return f"https://pt.aliexpress.com/item/{m_ali.group(1)}.html"
            m_ali2 = re.search(r"/item/(\d+)", caminho, flags=re.IGNORECASE)
            if m_ali2:
                return f"https://pt.aliexpress.com/item/{m_ali2.group(1)}.html"
            return f"https://pt.aliexpress.com{re.sub(r'/+$', '', caminho) or '/'}"
        if "kabum" in host_sem_www or "kabu" in host_sem_www:
            m = re.search(r"/produto/(\d+)", caminho)
            if m:
                return f"https://www.kabum.com.br/produto/{m.group(1)}"
            return f"https://www.kabum.com.br{re.sub(r'/+$', '', caminho)}"
        if "magazineluiza" in host_sem_www or "magalu" in host_sem_www or host_sem_www.endswith(".magazineluiza.com.br") or host_sem_www.endswith(".magalu.com"):
            return f"https://www.magazineluiza.com.br{re.sub(r'/+$', '', caminho)}"
        if "kabum" in host_sem_www or "kabu" in host_sem_www:
            m = re.search(r"/produto/(\d+)", caminho)
            if m:
                return f"https://www.kabum.com.br/produto/{m.group(1)}"
            return f"https://www.kabum.com.br{re.sub(r'/+$', '', caminho)}"
        if "centauro" in host_sem_www:
            caminho = re.sub(r"/+$", "", caminho) or "/"
            return urlunsplit((partes.scheme or "https", "www.centauro.com.br", caminho, "", ""))
        if "netshoes" in host_sem_www:
            return f"https://www.netshoes.com.br{re.sub(r'/+$', '', caminho)}"
        if "amazon." in host_sem_www or host_sem_www == "amzn.to":
            m_asin = re.search(r"/(?:dp|gp/product|gp/aw/d)/([A-Za-z0-9]{10})(?:/|$)", caminho, flags=re.IGNORECASE)
            if m_asin:
                return f"https://www.amazon.com.br/dp/{m_asin.group(1).upper()}"
        if "mercadolivre" in host_sem_www or "mercadolibre" in host_sem_www:
            # v10.9: preserva a URL real do Mercado Livre (nunca monta /p/MLB a mao).
            caminho = re.sub(r"/+$", "", caminho) or "/"
        if "shopee" in host_sem_www:
            m = re.search(r"/product/(\d+)/(\d+)", caminho) or re.search(r"-i\.(\d+)\.(\d+)", caminho)
            if m:
                return f"https://shopee.com.br/product/{m.group(1)}/{m.group(2)}"
            return ""
        if "nike" in host_sem_www or "adidas" in host_sem_www:
            return f"https://{host_sem_www}.com{re.sub(r'/+$', '', caminho)}"
        drop_prefixes = ("utm_", "aff_", "pd_rd_", "pf_rd_", "matt_", "gclid_", "fbclid_", "mc_", "gads_", "mmp_", "uls_")
        drop_exact = {
            "tag", "ref", "ref_", "aff", "affiliate", "afid", "campanha", "campaign",
            "src", "source", "mkt", "mc_cid", "mc_eid", "fbclid", "gclid", "igshid",
            "si", "_encoding", "scm", "spm", "psc", "coupon", "cupom",
            "gads_t_sig", "mmp_pid", "uls_trackid", "xptdk", "srsltid", "smtt",
            "is_from_login", "sh", "spm_id_from",
            "partner_id", "promoter_id", "pid", "c", "seller_id",
        }
        query = []
        for k, v in parse_qsl(partes.query, keep_blank_values=True):
            kl = k.lower()
            if kl.startswith(drop_prefixes) or kl in drop_exact:
                continue
            query.append((k, v))
        if caminho != "/" and caminho.endswith("/"):
            caminho = caminho[:-1]
        return urlunsplit((partes.scheme or "https", host_sem_www, caminho, urlencode(query, doseq=True), ""))
    except Exception:
        return url.split("#")[0]


def _host_redirecionador(url):
    try:
        p = urlparse(limpar_url(url))
        host = (p.netloc or "").lower().split(":")[0]
        if host.startswith("www."):
            host = host[4:]
        if not host:
            return False
        if _host_encurtador_monitor(host):
            return True
        if any(host == d or host.endswith("." + d) for d in HOSTS_AGREGADORES_LINK):
            return True
        path = (p.path or "").lower()
        if ("mercadolivre" in host or "mercadolibre" in host) and (
            path.startswith("/social") or path.startswith("/sec") or "/social/" in path or "/sec/" in path
        ):
            return True
        if host == "promoby.me" or host.endswith(".promoby.me"):
            return True
        return False
    except Exception:
        return False


def url_loja_direta(url):
    url = limpar_url(url)
    if not url.startswith(("http://", "https://")):
        return ""
    if "promobit.com.br" in url.lower() or "promoby.me" in url.lower():
        return ""
    # Tenta resolver meli.la ou /sec/ lendo HTML para extrair URL final
    url_resolvida = _resolver_meli_la_ou_sec(url)
    if url_resolvida:
        url = url_resolvida
    if _host_redirecionador(url):
        return ""
    normalizada = _limpar_params_rastreio(url)
    if not normalizada:
        return ""
    partes = urlparse(normalizada)
    host = (partes.netloc or "").lower()
    if not host or "promobit" in host or "promoby" in host:
        return ""
    if not host_loja_permitida(host):
        return ""
    if not eh_link_loja(normalizada):
        return ""
    path_low = (partes.path or "").lower()
    if not path_low.strip("/"):
        return ""
    if any(x in path_low for x in ("/busca", "/search", "/pesquisa", "/categoria", "/categorias", "/login", "/cadastro", "/carrinho", "/cart")):
        return ""
    if host.endswith("amazon.com.br") or host == "amazon.com" or host.endswith(".amazon.com"):
        if not re.search(r"/(?:dp|gp/product|gp/aw/d)/[a-z0-9]{10}(?:/|$)", path_low):
            return ""
    elif "mercadolivre" in host or "mercadolibre" in host:
        if not (re.search(r"/p/mlb-?\d+", path_low) or re.search(r"/mlb-?\d+", path_low)):
            return ""
    elif "shopee" in host:
        if not re.search(r"/product/\d+/\d+", path_low):
            return ""
    elif "aliexpress" in host:
        if not re.search(r"/item/", path_low):
            return ""
    elif host.endswith("kabum.com.br") or host.endswith("terabyteshop.com.br") or host.endswith("pichau.com.br"):
        if "/produto/" not in path_low:
            return ""
    elif host.endswith("magazineluiza.com.br") or host.endswith("magazinevoce.com.br") or host.endswith("magalu.com"):
        if not (path_low.startswith("/p/") or "/produto/" in path_low or "/p/" in path_low):
            return ""
    return normalizada


def _candidatos_links_html(texto, base):
    saida = []
    for funcao in (extrair_meta_refresh, extrair_js_redirect, urls_cta_loja, urls_html):
        try:
            for bruto in funcao(texto):
                candidato = limpar_url(bruto)
                if not candidato:
                    continue
                if candidato.startswith("//"):
                    candidato = "https:" + candidato
                elif not candidato.lower().startswith(("http://", "https://")):
                    candidato = urljoin(base or "", candidato)
                if candidato not in saida:
                    saida.append(candidato)
        except Exception:
            continue
    for achado in re.findall(r"https?://[^\s\"'<>\\]+", str(texto or "")):
        candidato = limpar_url(achado)
        if candidato and candidato not in saida:
            saida.append(candidato)
    return saida


def resolver_url_loja(url, timeout=PAGINA_TIMEOUT, _visited=None, _depth=0):
    """v9.0: resolve agregadores e encurtadores ate URL direta de loja."""
    alvo = limpar_url(url)
    if not alvo or not alvo.startswith(("http://", "https://")):
        return ""
    visitados = set(_visited or ())
    if alvo in visitados or _depth > 4:
        return ""
    visitados.add(alvo)
    direto = url_loja_direta(alvo)
    if direto:
        return _limpar_params_rastreio(direto)
    if not _host_redirecionador(alvo):
        return ""
    try:
        resposta = PAGE_SESSION.get(
            alvo,
            timeout=_timeout_http_mon(timeout, PAGINA_TIMEOUT),
            allow_redirects=True,
        )
    except (requests.RequestException, OSError):
        return ""
    final = _limpar_params_rastreio(limpar_url(resposta.url or ""))
    if final and final != alvo:
        direto = url_loja_direta(final)
        if direto:
            return _limpar_params_rastreio(direto)
        if _host_redirecionador(final):
            achou = resolver_url_loja(final, timeout=timeout, _visited=visitados, _depth=_depth + 1)
            if achou:
                return achou
    if getattr(resposta, "status_code", 0) == 200:
        _html_resp = getattr(resposta, "text", "") or ""
        _host_final_resp = (urlparse(final or alvo).netloc or "").lower()
        _path_final_resp = (urlparse(final or alvo).path or "").lower()
        if (
            "mercadolivre" in _host_final_resp or "mercadolibre" in _host_final_resp
            or "meli.la" in (urlparse(alvo).netloc or "").lower()
            or "/social/" in _path_final_resp or "/sec/" in _path_final_resp
        ):
            _ml_id_resp = ""
            _m_id_resp = (
                re.search(r'item_id["\']?\s*[:=]\s*["\']?(MLB\d{6,})', _html_resp, re.IGNORECASE)
                or re.search(r'itemId["\']?\s*[:=]\s*["\']?(MLB\d{6,})', _html_resp, re.IGNORECASE)
            )
            if _m_id_resp:
                _ml_id_resp = _m_id_resp.group(1).upper()
            _ml_url_resp = _extrair_url_ml_produto_de_html_mon(_html_resp, final or alvo, _ml_id_resp)
            if _ml_url_resp:
                return _limpar_params_rastreio(_ml_url_resp)
        for candidato in _candidatos_links_html(_html_resp, final or alvo):
            limpo = _limpar_params_rastreio(candidato)
            if not limpo.startswith(("http://", "https://")):
                continue
            direto = url_loja_direta(limpo)
            if direto:
                return _limpar_params_rastreio(direto)
            if _host_redirecionador(limpo):
                achou = resolver_url_loja(limpo, timeout=timeout, _visited=visitados, _depth=_depth + 1)
                if achou:
                    return achou
    return ""


def extrair_meta_refresh(texto):
    for tag in re.findall(r"<meta\b[^>]*>", str(texto or ""), re.IGNORECASE):
        if "refresh" not in tag.lower():
            continue
        conteudo = re.search(
            r'content\s*=\s*["\']([^"\']+)["\']',
            tag,
            re.IGNORECASE,
        )
        if not conteudo:
            continue
        alvo = re.search(r"url\s*=\s*([^;\"'\s]+)", conteudo.group(1), re.IGNORECASE)
        if alvo:
            yield limpar_url(alvo.group(1))


def extrair_js_redirect(texto):
    padroes = (
        r"(?:window\.)?location(?:\.href)?\s*=\s*[\"']([^\"']+)[\"']",
        r"location\.replace\(\s*[\"']([^\"']+)[\"']",
        r"window\.open\(\s*[\"']([^\"']+)[\"']",
        r"\bl\s*=\s*[\"'](https?://[^\"']+)[\"']",
    )
    for padrao in padroes:
        for achado in re.findall(padrao, str(texto or ""), re.IGNORECASE):
            yield limpar_url(achado)


def urls_cta_loja(texto):
    padrao = r'<a\b[^>]*href\s*=\s*["\']([^"\']+)["\'][^>]*>(.*?)</a>'
    for href, corpo in re.findall(padrao, str(texto or ""), re.IGNORECASE | re.DOTALL):
        rotulo = normalizar(limpar_html(corpo))
        if any(
            termo in rotulo
            for termo in (
                "ir para a loja",
                "ir para loja",
                "ir para produto",
                "ir para o produto",
                "ver produto",
                "ver na loja",
                "acessar a loja",
                "acessar loja",
                "acessar produto",
                "abrir loja",
                "comprar agora",
            )
        ):
            yield limpar_url(href)


def urls_campos_json(dados, chaves):
    if isinstance(dados, dict):
        for chave, valor in dados.items():
            if str(chave).lower() in chaves and isinstance(valor, str):
                yield valor
            yield from urls_campos_json(valor, chaves)
    elif isinstance(dados, list):
        for item in dados:
            yield from urls_campos_json(item, chaves)


def iterar_urls_json(dados):
    if isinstance(dados, dict):
        for valor in dados.values():
            yield from iterar_urls_json(valor)
    elif isinstance(dados, list):
        for item in dados:
            yield from iterar_urls_json(item)
    elif isinstance(dados, str):
        for achado in re.findall(r"https?://[^\s\"'<>\\]+", dados):
            yield achado


def urls_html(texto):
    padrao = r'(?:href|data-url|data-href)\s*=\s*["\']([^"\']+)["\']'
    for achado in re.findall(padrao, str(texto or ""), re.IGNORECASE):
        yield achado


def promobit_link_destino(link):
    link = limpar_url(link)
    host = urlparse(link).netloc.lower()
    if "promobit" not in host:
        direto = resolver_url_loja(extrair_link_direto(link))
        if direto:
            return direto
        if _host_encurtador_monitor(host):
            print(
                f"[BLOQUEADO] bloqueado_link_nao_resolvido: {link}",
                file=sys.stderr,
            )
        print(
            f"[AVISO] Link sem loja direta: {link}",
            file=sys.stderr,
        )
        return ""

    try:
        resposta = PAGE_SESSION.get(
            link,
            timeout=PROMOBIT_LINK_TIMEOUT,
            allow_redirects=True,
        )
    except (requests.RequestException, OSError) as erro:
        print(f"[AVISO] Link da oferta Promobit {link}: {erro}", file=sys.stderr)
        return ""

    final = resolver_url_loja(resposta.url or "")
    if final:
        return final

    if resposta.status_code != 200:
        print(
            f"[AVISO] Link da oferta Promobit {link}: HTTP {resposta.status_code}",
            file=sys.stderr,
        )
        return ""

    texto = resposta.text or ""
    dados = promobit_extrair_next_data(texto)
    chaves_json = {
        "offerurl",
        "offerurlclean",
        "storeurl",
        "producturl",
        "destinationurl",
        "clickurl",
        "redirecturl",
        "affiliateurl",
        "linkurl",
    }

    oferta = None
    if isinstance(dados, dict):
        page_props = dados.get("props", {}).get("pageProps", {})
        if isinstance(page_props, dict):
            oferta = page_props.get("serverOffer")
            if not isinstance(oferta, dict):
                oferta = page_props.get("offer")

    candidatos_oferta = []
    if isinstance(oferta, dict):
        candidatos_oferta.extend(urls_campos_json(oferta, chaves_json))

    candidatos_diretos = []
    candidatos_diretos.extend(extrair_meta_refresh(texto))
    candidatos_diretos.extend(extrair_js_redirect(texto))
    candidatos_diretos.extend(urls_cta_loja(texto))
    candidatos_diretos.extend(candidatos_oferta)

    for candidato in candidatos_diretos:
        direto = resolver_url_loja(candidato)
        if direto:
            return direto

    ids_oferta = []
    id_url = re.search(r"-(\d{5,})/?$", urlparse(link).path)
    if id_url:
        ids_oferta.append(id_url.group(1))
    if isinstance(oferta, dict):
        id_principal = str(oferta.get("offerId") or "").strip()
        if id_principal:
            ids_oferta.append(id_principal)
    ids_oferta = set(ids_oferta)

    redirects = []
    for candidato in candidatos_diretos:
        url = limpar_url(candidato)
        if not re.search(r"/Redirect/to/\d+/?", url, re.IGNORECASE):
            continue
        id_redirect = re.search(r"/Redirect/to/(\d+)/?", url, re.IGNORECASE)
        if ids_oferta and id_redirect and id_redirect.group(1) not in ids_oferta:
            continue
        if url.startswith("/"):
            url = PROMOBIT_BASE + url
        redirects.append(url)

    for achado in re.finditer(
        r"(?:https?://[^\"'\s<>]+)?/Redirect/to/(\d+)/?",
        texto,
        re.IGNORECASE,
    ):
        if achado.group(1) in ids_oferta:
            redirects.append(f"{PROMOBIT_BASE}/Redirect/to/{achado.group(1)}/")

    for id_oferta in ids_oferta:
        redirects.append(f"{PROMOBIT_BASE}/Redirect/to/{id_oferta}/")

    for redirect in dict.fromkeys(redirects):
        try:
            resposta_redirect = PAGE_SESSION.get(
                redirect,
                timeout=PROMOBIT_LINK_TIMEOUT,
                allow_redirects=True,
            )
        except (requests.RequestException, OSError) as erro:
            print(f"[AVISO] Redirect Promobit {redirect}: {erro}", file=sys.stderr)
            continue

        final_redirect = resolver_url_loja(resposta_redirect.url or "")
        if final_redirect:
            return final_redirect

        texto_redirect = resposta_redirect.text or ""
        candidatos_redirect = []
        candidatos_redirect.extend(extrair_meta_refresh(texto_redirect))
        candidatos_redirect.extend(extrair_js_redirect(texto_redirect))
        candidatos_redirect.extend(urls_cta_loja(texto_redirect))
        candidatos_redirect.extend(urls_html(texto_redirect))
        candidatos_redirect.extend(
            re.findall(
                r"https?://[^\s\"'<>\\]+",
                texto_redirect,
                re.IGNORECASE,
            )
        )

        for achado in candidatos_redirect:
            direto = resolver_url_loja(achado)
            if direto:
                return direto

    return ""


def resolver_link_item(item):
    link = str(item.get("permalink") or "").strip()
    if not link:
        return ""
    host = urlparse(link).netloc.lower()
    if "promobit" in host or "promoby" in host:
        return promobit_link_destino(link)

    direto = resolver_url_loja(link)
    if direto:
        return direto
    if _host_redirecionador(link):
        host_bloq = urlparse(limpar_url(link)).netloc.lower()
        if _host_encurtador_monitor(host_bloq):
            print(
                f"[BLOQUEADO] bloqueado_link_nao_resolvido: {link}",
                file=sys.stderr,
            )
    print(
        f"[AVISO] Link sem loja direta: {link}",
        file=sys.stderr,
    )
    return ""


def extrair_link_direto(link):
    if not link:
        return ""
    try:
        resposta = PAGE_SESSION.get(
            limpar_url(link),
            timeout=PROMOBIT_LINK_TIMEOUT,
            allow_redirects=True,
            headers={"User-Agent": PAGE_SESSION.headers.get("User-Agent", "Mozilla/5.0")},
        )
        final = limpar_url(resposta.url or "")
        if final.startswith(("http://", "https://")):
            return _limpar_params_rastreio(final)
    except requests.RequestException:
        pass
    return limpar_url(link)


def _juntar_palavras_picotadas_mon(texto):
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


def _extrair_titulo_oficial_loja_mon(link, timeout=1.8):
    link = str(link or "").strip()
    if not link.startswith(("http://", "https://")):
        return ""
    try:
        r = PAGE_SESSION.get(link, timeout=_timeout_http_mon(timeout), allow_redirects=True, headers={"User-Agent": PAGE_SESSION.headers.get("User-Agent", "Mozilla/5.0")})
        if int(getattr(r, "status_code", 0) or 0) != 200:
            return ""
        html_t = getattr(r, "text", "") or ""
    except Exception:
        return ""
    candidatos = []
    for padrao in (
        r'<meta[^>]+(?:property|name)=["\'](?:og:title|twitter:title)["\'][^>]+content=["\']([^"\']+)["\']',
        r'<meta[^>]+content=["\']([^"\']+)["\'][^>]+(?:property|name)=["\'](?:og:title|twitter:title)["\']',
    ):
        m = re.search(padrao, html_t, re.IGNORECASE | re.DOTALL)
        if m:
            candidatos.append(html.unescape(m.group(1)).strip())
    m_prod = re.search(r'id=["\']productTitle["\'][^>]*>([^<]+)<', html_t, re.IGNORECASE)
    if m_prod:
        candidatos.append(html.unescape(m_prod.group(1)).strip())
    m_tt = re.search(r"<title[^>]*>([^<]+)</title>", html_t, re.IGNORECASE | re.DOTALL)
    if m_tt:
        candidatos.append(html.unescape(m_tt.group(1)).strip())
    for cand in candidatos:
        cand = re.sub(r"\s+", " ", cand).strip()
        if len(cand) >= 6:
            return cand
    return ""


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
            "mon", "sam", "view", "head", "gab",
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
            oficial = _extrair_titulo_oficial_loja_mon(link, timeout=1.8)
            if oficial:
                oficial = re.sub(r"\s+", " ", oficial).strip()
                if len(oficial) >= 6:
                    return oficial
        except Exception:
            pass

    juntado = _juntar_palavras_picotadas_mon(t)
    if juntado != t:
        return juntado
    return t


def _limpar_titulo_monitor(titulo):
    t = str(titulo or "").strip()
    if not t:
        return ""
    t = re.split(
        r"(?i)\b(?:cupom|cupons|use\s+o\s+cupom|ative\s+o\s+cupom|segue|siga|vendido\s+por)\b",
        t,
        maxsplit=1,
    )[0]
    lixo = [
        r"(?i)\buse\s+o\s+cupom\b[^\n|]*",
        r"(?i)\bcoloque\s+no\b[^\n|]*",
        r"(?i)\bse\s+der\s+erro\b[^\n|]*",
        r"(?i)\bse\s+o\s+der\s+erro\b[^\n|]*",
        r"(?i)\bcopie\s+o\b[^\n|]*",
        r"(?i)\baba\s+anonima\b[^\n|]*",
        r"(?i)\b9\s*conto\b[^\n|]*",
        r"(?i)\bprograme\s+e\s+poupe\b.*$",
        r"(?i)\btelegram\s+de\s+ofertas\b.*$",
        r"(?i)\bbot\s+de\s+desc\b.*$",
        r"(?i)\bcancele\s+quando\s+quiser\b.*$",
        r"(?i)\bno\s+pix\b.*$",
        r"(?i)\buse\s+o\b.*$",
        r"(?i)\br\$\s*[0-9][0-9.,]*",
    ]
    for rg in lixo:
        t = re.sub(rg, " ", t)
    t = re.sub(r"(?i)\b(?:de|por)\s*:?\s*(?:\||$)", " ", t)
    t = re.sub(r"(?i)\b(?:em\s+)?at[eé]\s+\d{1,2}\s*x\b.*$", " ", t)
    t = re.sub(r"(?i)\b\d{1,2}\s*x\s+de\s+r\$.*$", " ", t)
    t = re.sub(r"(?i)\b\d{1,3}(?:\.\d{3})*\s*%\s*off\b", " ", t)
    t = re.sub(r"\s+", " ", t).strip(" -|")
    t = re.sub(r"(?i)(?:\s+|^)ou\s*[.\-;:,]*\s*$", "", t).strip(" -|:;,.")
    # v9.8: titulo picotado - agrupa palavras quebradas (And roid -> Android, Fech adura -> Fechadura)
    t = _juntar_palavras_picotadas_mon(t)
    t = re.sub(r"(?i)(?:\s+|^)ou\s*[.\-;:,]*\s*$", "", t).strip(" -|:;,.")
    return re.sub(r"\s+", " ", t).strip(" -|")


def _cupom_valido_monitor(cupom):
    c = str(cupom or "").strip()
    if not c:
        return ""
    # pega so o codigo apos marcadores comuns
    m = re.search(r"(?i)(?:cupom|c[oó]digo|use\s+o\s+cupom)\s*[:\-]?\s*([A-Za-z0-9][A-Za-z0-9._-]{2,})", c)
    if m:
        c = m.group(1).strip()
    c = re.sub(r"[^A-Za-z0-9._-]+", "", c)
    return c if len(c) >= 4 else ""


def _link_quebrado_monitor(url, timeout=1.8):
    link = str(url or "").strip()
    if not link.startswith(("http://", "https://")):
        return False, "invalido"
    try:
        r = PAGE_SESSION.get(link, timeout=_timeout_http_mon(timeout), allow_redirects=True, headers={"User-Agent": PAGE_SESSION.headers.get("User-Agent", "Mozilla/5.0")})
        status = int(getattr(r, "status_code", 0) or 0)
        host_link = (urlparse(link).netloc or "").lower()
        eh_ml = "mercadolivre" in host_link or "mercadolibre" in host_link
        if status == 404 or (eh_ml and status == 410):
            return True, "pagina_indisponivel_404" if eh_ml else "http_404"
        if status == 403:
            return False, ""
        texto = (getattr(r, "text", "") or "")[:8000].lower()
        if eh_ml and ("parece que esta p" in texto or "página não existe" in texto or "pagina nao existe" in texto):
            return True, "pagina_indisponivel_404"
        sinais = ["parece que esta p", "página não encontrada", "pagina nao encontrada", "página não existe", "pagina nao existe", "não encontramos a página", "nao encontramos a pagina", "this page could not be found"]
        if any(s in texto for s in sinais):
            return True, "pagina_nao_existe"
        return False, ""
    except requests.RequestException:
        return False, "erro_rede"
    except Exception:
        return False, "erro"


def _nome_canal_mon(canal=None, origem=""):
    bruto = str(canal or origem or "").strip()
    if not bruto:
        return ""
    if bruto.lower().startswith("fonte:"):
        return bruto
    if bruto.startswith("Telegram web @"):
        bruto = "@" + bruto.replace("Telegram web @", "", 1)
    elif bruto.startswith("Telegram @"):
        bruto = "@" + bruto.replace("Telegram @", "", 1)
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


def montar_mensagem(item, categoria=None, desconto=None):
    titulo = _limpar_titulo_monitor(str(item.get("title") or "Sem título").strip()) or "Sem título"
    cupom_raw = item.get("coupon")
    cupom = "" if isinstance(cupom_raw, list) else _cupom_valido_monitor(cupom_raw)
    preco = para_numero(item.get("price"))
    original = para_numero(item.get("original_price"))
    is_cupon_hora = item.get("_cupom_hora_metodo") == "formatado"

    if is_cupon_hora:
        codigos = cupom if isinstance(cupom, list) else []
        loja_resumo = titulo.replace("Cupons da Hora - ", "").replace("Cupons da Hora", "").strip()
        link_original = str(item.get("permalink") or "").strip()
        if _item_eh_telegram_mon(item):
            link_final = _link_telegram_copia_e_cola_mon(link_original) if link_original else ""
        else:
            link_final = _limpar_params_magalu(link_original) if link_original else ""
        canal = item.get("channel", "desconhecido") or "desconhecido"

        if not codigos:
            preco_texto = "Não informado"
            link_texto = escapar_html(link_final) if link_final else ""
            linhas = [f"🎟️ CUPONS ATIVOS ENCONTRADOS"]
            linhas.append("<Resumo limpo da loja/regra>")
            linhas.append("Cupons: ")
            linhas.append("<Link limpo>")
            linhas.append(f"(Canal: {_nome_canal_mon(canal)})")
            return "\n\n".join(linhas)

        preco_texto = "Não informado"
        link_texto = escapar_html(link_final) if link_final else ""

        linhas = [f"🎟️ CUPONS ATIVOS ENCONTRADOS"]
        linhas.append("<Resumo limpo da loja/regra>")
        codigos_str = " • ".join(f"`{c}`" for c in codigos)
        linhas.append(f"Cupons: {codigos_str}")
        linhas.append(f"<Link limpo>")
        linhas.append(f"(Canal: {_nome_canal_mon(canal)})")
        return "\n\n".join(linhas)

    if preco is None:
        preco_texto = "Não informado"
    elif original is not None and original > preco:
        preco_texto = f"De {formatar_moeda(original)} por {formatar_moeda(preco)}"
    else:
        preco_texto = formatar_moeda(preco)

    link_original = str(item.get("permalink") or "").strip()
    if _item_eh_telegram_mon(item):
        link_final = _link_telegram_copia_e_cola_mon(link_original) if link_original else ""
    else:
        link_final = resolver_link_item(item) if link_original else ""
    if not link_final or "promobit.com.br" in link_final.lower():
        print(
            f"[INFO] Descartado sem link direto da loja: {item.get('title')}",
            file=sys.stderr,
        )
        return None
    link_texto = escapar_html(link_final)

    linhas = [f"🚨 <b>{titulo}</b>"]
    if item.get("prioridade_maxima"):
        linhas.insert(0, "🔥 <b>PRIORIDADE MÁXIMA - NOTEBOOK</b>")
    if cupom:
        linhas.append(f"🎟️ <b>Use o cupom:</b> <code>{escapar_html(cupom)}</code>")
    linhas.append(f"💰 <b>Preço Atual:</b> {escapar_html(preco_texto)}")
    linhas.append(f"🔗 <b>Link:</b> {link_texto}")
    return "\n\n".join(linhas)


def montar_mensagem_promobit(item, categoria=None, desconto=None):
    return montar_mensagem(item)


def montar_mensagem_generica(item, desconto=None, fonte=None):
    return montar_mensagem(item)


_FLOOD_TLS = threading.local()


def _marcar_flood_http(status_code, dados):
    retry_after = None
    if status_code == 429 or (isinstance(dados, dict) and dados.get("error_code") == 429):
        params = dados.get("parameters") if isinstance(dados, dict) else None
        try:
            retry_after = max(float((params or {}).get("retry_after") or 1.0), 0.0)
        except (TypeError, ValueError):
            retry_after = 1.0
    _FLOOD_TLS.retry_after = retry_after


def _post_telegram_retry_leve(url, *, json=None, data=None, files=None, timeout=None):
    limite = timeout if timeout is not None else TIMEOUT
    for tentativa in (1, 2):
        try:
            return TELEGRAM_SESSION.post(
                url,
                json=json,
                data=data,
                files=files,
                timeout=limite,
            )
        except requests.exceptions.Timeout as erro:
            if tentativa >= 2:
                raise
            print(
                f"[AVISO] Timeout Telegram; retry leve 2/2 em {_RETRY_LEVE_PAUSA_MON:.1f}s ({erro})",
                file=sys.stderr,
            )
            time.sleep(_RETRY_LEVE_PAUSA_MON)


def enviar_telegram_api(token, metodo, payload, timeout=TIMEOUT):
    url = TELEGRAM_API_URL.format(token=token, metodo=metodo)

    try:
        resposta = _post_telegram_retry_leve(
            url, json=payload, timeout=4.0 if metodo == "sendPhoto" else timeout
        )
        dados = resposta.json()
    except (requests.RequestException, ValueError) as erro:
        print(f"[ERRO] Telegram {metodo}: {erro}", file=sys.stderr)
        return 0

    _marcar_flood_http(resposta.status_code, dados)

    if resposta.status_code != 200 or not isinstance(dados, dict) or not dados.get("ok"):
        print(
            f"[ERRO] Telegram {metodo}: HTTP {resposta.status_code} {dados}",
            file=sys.stderr,
        )
        return 0

    try:
        return int(((dados.get("result") or {}).get("message_id")) or 0)
    except (TypeError, ValueError):
        return 0


def baixar_imagem(imagem):
    if _foto_falha_recente_mon(imagem):
        return None
    try:
        _p_img = urlparse(str(imagem or ""))
        _hdr_img = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
            "Accept": "image/webp,image/png,image/jpeg,image/*;q=0.8,*/*;q=0.5",
        }
        if _p_img.scheme and _p_img.netloc:
            _hdr_img["Referer"] = f"{_p_img.scheme}://{_p_img.netloc}/"
        resposta = PAGE_SESSION.get(
            imagem,
            timeout=PAGINA_TIMEOUT,
            allow_redirects=True,
            headers=_hdr_img,
        )
    except (requests.RequestException, OSError) as erro:
        print(f"[AVISO] Download da imagem {imagem}: {erro}", file=sys.stderr)
        _marcar_foto_falha_mon(imagem)
        return None

    if resposta.status_code != 200 or not resposta.content:
        print(
            f"[AVISO] Download da imagem {imagem}: HTTP {resposta.status_code}",
            file=sys.stderr,
        )
        _marcar_foto_falha_mon(imagem)
        return None

    tipo = str(resposta.headers.get("Content-Type") or "").lower()
    if "image" not in tipo:
        assinaturas = (b"\xff\xd8\xff", b"\x89PNG", b"GIF8", b"RIFF")
        if not any(resposta.content.startswith(assinatura) for assinatura in assinaturas):
            print(
                f"[AVISO] Download da imagem {imagem}: conteúdo não é imagem",
                file=sys.stderr,
            )
            _marcar_foto_falha_mon(imagem)
            return None

    if "png" in tipo:
        nome = "imagem.png"
    elif "webp" in tipo:
        nome = "imagem.webp"
    elif "gif" in tipo:
        nome = "imagem.gif"
    else:
        nome = "imagem.jpg"
    return resposta.content, nome


def enviar_telegram_foto_upload(token, chat_id, texto, conteudo, nome):
    url = TELEGRAM_API_URL.format(token=token, metodo="sendPhoto")
    try:
        resposta = _post_telegram_retry_leve(
            url,
            data={
                "chat_id": chat_id,
                "caption": texto,
                "parse_mode": "HTML",
            },
            files={"photo": (nome, conteudo)},
            timeout=4.0,
        )
        dados = resposta.json()
    except (requests.RequestException, ValueError, OSError) as erro:
        print(f"[ERRO] Telegram sendPhoto upload: {erro}", file=sys.stderr)
        return 0

    _marcar_flood_http(resposta.status_code, dados)

    if resposta.status_code != 200 or not isinstance(dados, dict) or not dados.get("ok"):
        print(
            f"[ERRO] Telegram sendPhoto upload: HTTP {resposta.status_code} {dados}",
            file=sys.stderr,
        )
        return 0

    try:
        return int(((dados.get("result") or {}).get("message_id")) or 0)
    except (TypeError, ValueError):
        return 0


_NOMES_DESTINO_BLOQUEADOS_MON = {
    "promos", "promos doida", "promos doidas", "promosdoida", "promosdoidas",
    "promo", "promos ofertas", "promos e ofertas",
}


def _nome_eh_destino_bot_mon(*valores):
    for v in valores:
        if not v:
            continue
        s = normalizar(str(v)).replace("@", " ").replace("_", " ")
        s = re.sub(r"https?://t\.me/(?:s/)?", " ", s)
        s = re.sub(r"[^a-z0-9]+", " ", s).strip()
        if not s:
            continue
        if s in _NOMES_DESTINO_BLOQUEADOS_MON:
            return True
        if re.fullmatch(r"promos(?: doidas?)?(?:\s+\d+)?", s):
            return True
    return False


def enviar_telegram(token, chat_id, texto, imagem=None, origem="", canal=""):
    return bool(enviar_oferta_blindada(token, chat_id, texto, imagem, origem=origem, canal=canal))


def enviar_oferta_blindada(
    token,
    chat_id,
    texto,
    imagem=None,
    item=None,
    alertados=None,
    origem="",
    permitir_texto=False,
    canal="",
):
    eh_telegram = _item_eh_telegram_mon(item, origem, canal)
    eh_teste_manual = str(origem or "").strip().lower() == "teste-manual"
    texto_norm = normalizar(limpar_html(texto))
    if "(canal: @promos)" in texto_norm or "backup_filtros_dinamicos" in texto_norm:
        print("[TRAWA AUTO-LEITURA] monitor.py: mensagem de destino ignorada.", file=sys.stderr)
        return 0

    def _banido_mon(*valores):
        for v in valores:
            if not v:
                continue
            s = normalizar(str(v))
            if "economister" in s:
                return True
        return False

    if _banido_mon(origem, texto, chat_id):
        print("[TRAWA] monitor.py: origem/canal banido (@EconoMister) descartado.", file=sys.stderr)
        return 0
    if _nome_eh_destino_bot_mon(origem):
        print("[TRAWA AUTO-LEITURA] monitor.py: origem de grupo de destino ignorada.", file=sys.stderr)
        return 0

    texto_puro = limpar_html(texto)
    links = re.findall(r"https?://[^\s<>\"']+", texto_puro)
    if not links:
        links_orig = re.findall(r"https?://[^\s<>\"']+", str(texto or ""))
        if not links_orig:
            print("[BLOQUEADO] monitor.py: oferta sem link de loja direto.", file=sys.stderr)
            return 0
        links = links_orig
    link_bruto = html.unescape(links[0]).rstrip(".,;)")

    titulo_val = _limpar_titulo_monitor(titulo_da_mensagem(texto_puro, 200))
    preco_val, preco_orig_val = preco_e_original(texto_puro)
    _validacao_previa_mon = {"apenas_bug_cache": {}}
    _fn_filtro_bug = getattr(_MOD_DEDUP_UNICO, "_filtrar_apenas_bug_real", None)
    if callable(_fn_filtro_bug):
        try:
            _bloq_ab_mon, _motivo_ab_mon = _fn_filtro_bug(
                f"{titulo_val} {texto_puro}", preco_val, preco_orig_val
            )
        except Exception:
            _bloq_ab_mon, _motivo_ab_mon = True, "SO_BUG_APENAS_BUG:erro_filtro"
        try:
            _preco_prev_mon = float(preco_val) if preco_val is not None else None
        except (TypeError, ValueError):
            _preco_prev_mon = None
        _validacao_previa_mon["apenas_bug_cache"][
            (f"{str(titulo_val or '').strip()} {str(texto_puro or '')}".strip(), _preco_prev_mon, preco_orig_val)
        ] = (_bloq_ab_mon, _motivo_ab_mon)
        if _bloq_ab_mon:
            print(
                f"[FILTRO APENAS BUG] bloqueado ({_motivo_ab_mon}): {titulo_val[:80]}",
                file=sys.stderr,
            )
            return 0
    if preco_val is None and not eh_telegram:
        _enr0 = _enriquecer_oferta_mon(link_bruto)
        if isinstance(_enr0, dict) and _enr0.get("preco") is not None:
            try:
                _p_enr0 = float(_enr0.get("preco"))
                if _p_enr0 > 0:
                    preco_val = _p_enr0
            except (TypeError, ValueError):
                pass

    _canonical_mon = ""
    try:
        _canonical_mon = str(
            _MOD_DEDUP_UNICO._gerar_canonical_product_id(
                titulo_val or texto_puro[:160], link_bruto
            ) or ""
        ).strip()
    except Exception:
        _canonical_mon = ""
    res_unica = reservar_oferta_dia_unico(
        titulo_val or texto_puro[:160],
        preco_val,
        link=link_bruto,
        canonical_id=_canonical_mon,
        chat_id=chat_id,
        origem=origem,
        canal=canal or "",
        preco_original=preco_orig_val,
    )
    if not res_unica.get("permitido"):
        print(
            "[FLUXO] Canal=@desconhecido | Titulo=%s... | Status=BARRADO: %s"
            % (titulo_val[:40], res_unica.get("motivo") or "dedup_persistente_hoje"),
            file=sys.stderr,
        )
        return 0
    finalizada = [False]

    def _cancelar_unica():
        if not finalizada[0]:
            finalizada[0] = True
            try:
                cancelar_oferta_dia_unico(res_unica)
            except Exception:
                pass

    def _barrar(motivo):
        _cancelar_unica()
        print(
            "[FLUXO] Canal=@desconhecido | Titulo=%s... | Status=BARRADO: %s"
            % (titulo_val[:40], motivo),
            file=sys.stderr,
        )
        return 0

    _data_item_mon = None
    if isinstance(item, dict):
        for _chave_data_item in (
            "data_publicacao", "created_at", "createdAt", "published_at",
            "publishedAt", "offerDate", "date", "timestamp", "ts",
        ):
            _valor_data_item = item.get(_chave_data_item)
            if _valor_data_item not in (None, ""):
                _data_item_mon = _valor_data_item
                break
    if _data_item_mon is not None:
        try:
            _fn_norm_ts = getattr(_MOD_DEDUP_UNICO, "_normalizar_timestamp_msg", None)
            _fn_dia_br = getattr(_MOD_DEDUP_UNICO, "_dia_br_de_ts", None)
            _fn_hoje_br = getattr(_MOD_DEDUP_UNICO, "_hoje_br", None)
            if callable(_fn_norm_ts) and callable(_fn_dia_br) and callable(_fn_hoje_br):
                _ts_item_mon = _fn_norm_ts(_data_item_mon)
                if _ts_item_mon is not None and _fn_dia_br(_ts_item_mon) != _fn_hoje_br():
                    if not res_unica.get("queda"):
                        return _barrar("oferta_dia_anterior")
                    print(
                        "[FLUXO] Canal=@desconhecido | Titulo=%s... | Status=APROVADO: oferta_dia_anterior_queda_preco"
                        % titulo_val[:40],
                        file=sys.stderr,
                    )
        except Exception:
            pass

    try:
        try:
            _p_lb = urlparse(link_bruto)
            _host_lb = (_p_lb.netloc or "").lower()
            _path_lb = (_p_lb.path or "").lower()
            _link_ml_curto = (
                _host_lb.endswith("meli.la")
                or "/sec/" in _path_lb or _path_lb.startswith("/sec")
                or "/social/" in _path_lb or _path_lb.startswith("/social")
            )
        except Exception:
            _link_ml_curto = False
        if preco_val is None or _link_ml_curto:
            _enr = _enriquecer_oferta_mon(link_bruto)
            if isinstance(_enr, dict) and _enr.get("preco") is not None:
                try:
                    _p_enr = float(_enr.get("preco"))
                    if _p_enr > 0:
                        preco_val = _p_enr
                except (TypeError, ValueError):
                    pass
            if isinstance(_enr, dict) and _enr.get("preco_original") is not None:
                try:
                    _po_enr = float(_enr.get("preco_original"))
                    if _po_enr > 0 and (preco_orig_val is None or _po_enr > preco_orig_val):
                        preco_orig_val = _po_enr
                except (TypeError, ValueError):
                    pass

        bloq_trava, motivo_trava = validar_travas_e_bloqueios(
            titulo_val, preco_val, preco_orig_val,
            origem=origem, texto_completo=texto_puro, link=link_bruto,
            validacao_previa=_validacao_previa_mon,
        )
        if bloq_trava:
            return _barrar("trava:" + str(motivo_trava or "bloqueado"))

        if eh_telegram:
            link_direto = _link_telegram_copia_e_cola_mon(link_bruto)
            if not link_direto:
                return _barrar("link_nao_direto")
            _precisa_resolver_tg = False
            try:
                _host_tg = (urlparse(link_direto).netloc or "").lower()
                _path_tg = (urlparse(link_direto).path or "").lower()
                if (
                    _host_tg.endswith("meli.la")
                    or "/social/" in _path_tg or _path_tg.startswith("/social")
                    or "/sec/" in _path_tg or _path_tg.startswith("/sec")
                    or _host_encurtador_monitor(_host_tg)
                    or _host_redirecionador(link_direto)
                ):
                    _precisa_resolver_tg = True
            except Exception:
                _precisa_resolver_tg = False
            if _precisa_resolver_tg:
                _link_res_tg = resolver_url_loja(link_direto, timeout=2.0)
                if not _link_res_tg or not eh_link_loja(_link_res_tg):
                    return _barrar("link_nao_direto")
                link_direto = _limpar_params_rastreio(_link_res_tg)
        else:
            link_direto = resolver_url_loja(link_bruto, timeout=2.0)
            if not link_direto:
                direto_simples = url_loja_direta(limpar_url(link_bruto))
                if direto_simples:
                    link_direto = _limpar_params_rastreio(direto_simples)
            if not link_direto or not eh_link_loja(link_direto):
                return _barrar("link_nao_direto")
        if link_direto != link_bruto:
            escapado = escapar_html(link_direto)
            texto = str(texto).replace(links[0], escapado)
            texto = str(texto).replace(escapar_html(html.unescape(links[0])), escapado)
        try:
            _reval_mon = _MOD_DEDUP_UNICO.revalidar_reserva_dia_unico(
                res_unica, titulo_val or texto_puro[:160], preco_val,
                link=link_direto, canonical_id=_MOD_DEDUP_UNICO._gerar_canonical_product_id(titulo_val or texto_puro[:160], link_direto),
                preco_original=preco_orig_val,
            )
            if not _reval_mon.get("permitido"):
                return _barrar(_reval_mon.get("motivo") or "dedup_persistente_hoje")
        except Exception:
            pass

        try:
            titulo_val = reagrupar_palavras_picotadas(titulo_val, link_direto or link_bruto)
        except Exception:
            pass

        preco_val, preco_orig_val = preco_e_original(texto_puro)
        if preco_val is None and not eh_telegram:
            _enr2 = _enriquecer_oferta_mon(link_direto or link_bruto)
            if isinstance(_enr2, dict) and _enr2.get("preco") is not None:
                try:
                    _p_enr2 = float(_enr2.get("preco"))
                    if _p_enr2 > 0:
                        preco_val = _p_enr2
                except (TypeError, ValueError):
                    pass

        bloq_trava, motivo_trava = validar_travas_e_bloqueios(
            titulo_val, preco_val, preco_orig_val,
            origem=origem, texto_completo=texto_puro, link=link_direto or link_bruto,
            validacao_previa=_validacao_previa_mon,
        )
        if bloq_trava:
            return _barrar("trava:" + str(motivo_trava or "bloqueado"))

        if not eh_telegram:
            bloqueado_link, motivo_link = _link_quebrado_monitor(link_direto)
            if bloqueado_link:
                return _barrar("link_quebrado:" + str(motivo_link or ""))

        if res_unica.get("queda"):
            _pa_bug = para_numero(res_unica.get("preco_anterior"))
            _pc_bug = para_numero(res_unica.get("preco_atual") or preco_val)
            if _pa_bug and _pc_bug and _pa_bug > 0 and _pc_bug > 0 and _pa_bug > _pc_bug:
                desconto_pct = ((_pa_bug - _pc_bug) / _pa_bug) * 100
                if desconto_pct + 1e-9 >= 65.0:
                    print(
                        "ALERTA DE BUG CONFIRMADO (HISTORICO)\n"
                        "%s\n\nDe: R$ %s\nPor: R$ %s (%.0f%% OFF)\n"
                        % (titulo_val, formatar_moeda(_pa_bug), formatar_moeda(_pc_bug), desconto_pct),
                        file=sys.stderr,
                    )

        if not imagem and not eh_telegram:
            imagem = _capturar_imagem_pagina_com_limite(link_direto or link_bruto, limite=3.5)
        if not imagem:
            return _barrar("sem_foto_valida")

        legenda = texto
        if res_unica.get("queda"):
            for cid_msg, mid_msg in res_unica.get("msg_antigas") or []:
                if mid_msg:
                    _apagar_mensagem_monitor(token, cid_msg or chat_id, mid_msg)
            legenda = aplicar_tag_baixou_preco(
                texto, res_unica.get("preco_anterior"),
                res_unica.get("preco_atual") or preco_val,
            )

        snapshot = None
        if alertados is not None and item is not None:
            if ja_alertado(item, alertados):
                return _barrar("ja_alertado")
            snapshot = set(alertados)
            registrar_alertado(item, alertados)
            try:
                salvar_alertados(alertados)
            except OSError as erro:
                print(f"[ERRO] Salvar alertados.json: {erro}", file=sys.stderr)

        with _ENVIO_SEMAFORO:
            _aplicar_rate_limit_envio_mon()
            mid = _enviar_telegram_impl(token, chat_id, legenda, imagem, permitir_texto=permitir_texto)

        if mid:
            if not finalizada[0]:
                finalizada[0] = True
                confirmar_oferta_dia_unico(res_unica, mid, chat_id)
            print(
                "[FLUXO] Canal=@desconhecido | Titulo=%s... | Status=ENVIADO message_id=%s"
                % (titulo_val[:40], mid),
                file=sys.stderr,
            )
            return int(mid)
        if snapshot is not None:
            alertados.clear()
            alertados.update(snapshot)
            try:
                salvar_alertados(alertados)
            except OSError as erro:
                print(f"[ERRO] Salvar alertados.json: {erro}", file=sys.stderr)
        return _barrar("falha_envio_telegram")
    finally:
        _cancelar_unica()


def _enviar_telegram_impl(token, chat_id, texto, imagem=None, permitir_texto=False):
    """v10.8: envia SOMENTE com foto; PROIBIDO fallback para sendMessage sem foto."""
    if not imagem:
        return None
    mid = enviar_telegram_api(
        token,
        "sendPhoto",
        {
            "chat_id": chat_id,
            "photo": imagem,
            "caption": texto,
            "parse_mode": "HTML",
        },
    )
    if mid:
        return mid
    # Se falhou, tenta upload dos bytes da imagem (evita bloqueio de URL direta)
    baixada = baixar_imagem(imagem)
    if baixada:
        conteudo, nome = baixada
        mid = enviar_telegram_foto_upload(token, chat_id, texto, conteudo, nome)
        if mid:
            return mid
    return None


def monitorar_promobit(token, chat_id, config, alertados, limite_alertas):
    if limite_alertas <= 0:
        return 0

    candidatos = []
    for oferta in coletar_ofertas_promobit(config):
        chave = f"promobit:{oferta.get('offerId')}"
        if chave in alertados:
            continue

        avaliado = avaliar_oferta_promobit(oferta, config)
        if avaliado is not None:
            candidatos.append(avaliado)

    _registrar_busca_internet_mon("Promobit", len(candidatos))
    candidatos.sort(
        key=lambda candidato: (
            bool(candidato[0].get("prioridade_maxima")),
            candidato[2] or 0,
        ),
        reverse=True,
    )

    total_alertas = 0
    for item, categoria, desconto in candidatos:
        if total_alertas >= limite_alertas:
            break
        if ja_alertado(item, alertados):
            continue

        bloq_rapido, motivo_rapido = _filtro_rapido_item_mon(item, chat_id)
        if bloq_rapido:
            print(
                f"[INFO] Descartado antes de HTTP ({motivo_rapido}): {item.get('title')}",
                file=sys.stderr,
            )
            continue

        imagem = resolver_imagem(item)
        if not imagem:
            print(f"[DESCARTADO] Sem foto valida (Lei Petrea 4): {item.get('title')}", file=sys.stderr)
            continue

        mensagem = montar_mensagem_promobit(item, categoria, desconto)
        if not mensagem:
            continue
        if not enviar_oferta_alertada(token, chat_id, item, mensagem, imagem, alertados):
            continue

        total_alertas += 1
        print(f"[ALERTA] {item['id']} {item['title']}")
        time.sleep(PAUSA_TELEGRAM)

    print(
        f"[INFO] Promobit: {len(candidatos)} candidato(s), "
        f"{total_alertas} alerta(s) enviado(s)."
    )
    return total_alertas


def monitorar_pelando(token, chat_id, config, alertados, limite_alertas):
    if limite_alertas <= 0:
        return 0

    candidatos = []
    for oferta in coletar_ofertas_pelando():
        avaliado = avaliar_oferta_pelando(oferta)
        if avaliado is None:
            continue
        item, desconto = avaliado
        if not ja_alertado(item, alertados):
            candidatos.append((item, desconto))

    _registrar_busca_internet_mon("Pelando", len(candidatos))
    candidatos.sort(
        key=lambda candidato: (
            bool(candidato[0].get("prioridade_maxima")),
            candidato[1] or 0,
        ),
        reverse=True,
    )

    total_alertas = 0
    for item, desconto in candidatos:
        if total_alertas >= limite_alertas:
            break
        if ja_alertado(item, alertados):
            continue

        bloq_rapido, motivo_rapido = _filtro_rapido_item_mon(item, chat_id)
        if bloq_rapido:
            print(
                f"[INFO] Descartado antes de HTTP ({motivo_rapido}): {item.get('title')}",
                file=sys.stderr,
            )
            continue

        imagem = resolver_imagem(item)
        if not imagem:
            print(f"[DESCARTADO] Sem foto valida (Lei Petrea 4): {item.get('title')}", file=sys.stderr)
            continue

        mensagem = montar_mensagem_generica(item, desconto, "Pelando")
        if not mensagem:
            continue
        if not enviar_oferta_alertada(token, chat_id, item, mensagem, imagem, alertados):
            continue

        total_alertas += 1
        print(f"[ALERTA] {item['id']} {item['title']}")
        time.sleep(PAUSA_TELEGRAM)

    print(
        f"[INFO] Pelando: {len(candidatos)} candidato(s), "
        f"{total_alertas} alerta(s) enviado(s)."
    )
    return total_alertas


def _monitorar_feed_simples(token, chat_id, config, alertados, limite_alertas, itens, fonte, origem_item):
    """v9.7: pipeline curto para feeds extras (Adrenaline For Sale, Pechinchou)."""
    total_alertas = 0
    for bruto in itens or []:
        if total_alertas >= limite_alertas:
            break
        if not isinstance(bruto, dict):
            continue
        titulo = str(bruto.get("title") or "").strip()
        link = str(bruto.get("link") or bruto.get("permalink") or "").strip()
        preco = preco_flexivel(bruto.get("price"))
        if not titulo or not link or preco is None or preco <= 0:
            continue
        item = {
            "id": f"{origem_item}:{(chave_link(link) or titulo[:60])}",
            "title": titulo,
            "store": fonte,
            "price": preco,
            "original_price": preco_flexivel(bruto.get("original_price")),
            "permalink": link,
            "image": bruto.get("image"),
            "data_publicacao": (
                bruto.get("data_publicacao") or bruto.get("published_at")
                or bruto.get("created_at") or bruto.get("date")
                or bruto.get("ts") or ""
            ),
        }
        item = aceitar_oferta(item)
        if item is None or ja_alertado(item, alertados):
            continue
        bloq_rapido, _motivo_rapido = _filtro_rapido_item_mon(item, chat_id)
        if bloq_rapido:
            continue
        imagem = resolver_imagem(item)
        if not imagem:
            print(f"[DESCARTADO] Sem foto valida (Lei Petrea 4): {item.get('title')}", file=sys.stderr)
            continue
        mensagem = montar_mensagem_generica(item, item.get("desconto_real"), fonte)
        if not mensagem:
            continue
        if not enviar_oferta_alertada(token, chat_id, item, mensagem, imagem, alertados):
            continue
        total_alertas += 1
        print(f"[ALERTA] {item['id']} {item['title']}")
        time.sleep(PAUSA_TELEGRAM)
    gc.collect()
    return total_alertas


def monitorar_adrenaline(token, chat_id, config, alertados, limite_alertas):
    if limite_alertas <= 0:
        return 0
    return _monitorar_feed_simples(
        token, chat_id, config, alertados, limite_alertas,
        coletar_ofertas_adrenaline(), "Adrenaline For Sale", "adrenaline",
    )


def monitorar_pechinchou(token, chat_id, config, alertados, limite_alertas):
    if limite_alertas <= 0:
        return 0
    return _monitorar_feed_simples(
        token, chat_id, config, alertados, limite_alertas,
        coletar_ofertas_pechinchou(), "Pechinchou", "pechinchou",
    )


def monitorar_telegram(token, chat_id, config, alertados, limite_alertas):
    if limite_alertas <= 0:
        return 0

    candidatos = []
    for mensagem in coletar_mensagens_telegram(config):
        avaliado = avaliar_mensagem_telegram(mensagem)
        if avaliado is None:
            continue
        item, desconto = avaliado
        if not ja_alertado(item, alertados):
            candidatos.append((item, desconto))

    candidatos.sort(
        key=lambda candidato: (
            bool(candidato[0].get("prioridade_maxima")),
            candidato[1] or 0,
        ),
        reverse=True,
    )

    total_alertas = 0
    for item, desconto in candidatos:
        if total_alertas >= limite_alertas:
            break
        if ja_alertado(item, alertados):
            continue

        eh_notebook_item = _eh_notebook_ou_computador_mon(str(item.get("title") or ""))
        destino_item = chat_id_notebooks_mon() if eh_notebook_item else chat_id
        bloq_rapido, motivo_rapido = _filtro_rapido_item_mon(item, destino_item)
        if bloq_rapido:
            print(
                f"[INFO] Descartado antes de HTTP ({motivo_rapido}): {item.get('title')}",
                file=sys.stderr,
            )
            continue

        imagem = normalizar_imagem(item.get("image"))
        if imagem:
            imagem = corrigir_imagem_promobit(imagem) or imagem
        if not imagem:
            canal_item = str(item.get("canal") or item.get("channel") or "desconhecido")
            print(
                f"[FLUXO] Canal={canal_item} | Titulo={str(item.get('title') or '')[:40]}... | Status=BARRADO: sem_foto_valida",
                file=sys.stderr,
            )
            continue

        mensagem = montar_mensagem_generica(item, desconto, "Canal do Telegram")
        if not mensagem:
            continue
        if not enviar_oferta_alertada(
            token, destino_item, item, mensagem, imagem, alertados,
            origem=str(item.get("origem") or "Telegram"),
            canal=str(item.get("canal") or ""),
        ):
            continue

        total_alertas += 1
        print(f"[ALERTA] {item['id']} {item['title']}")
        time.sleep(PAUSA_TELEGRAM)

    print(
        f"[INFO] Telegram: {len(candidatos)} candidato(s), "
        f"{total_alertas} alerta(s) enviado(s)."
    )
    return total_alertas


def monitorar_reefapi(reef_key, token, chat_id, config, alertados, limite_alertas=None):
    max_alertas = (
        config["max_alertas_por_execucao"]
        if limite_alertas is None
        else max(0, int(limite_alertas))
    )
    if max_alertas <= 0:
        return 0

    deals = buscar_deals(reef_key, config)
    candidatos = []

    for deal in deals:
        if not isinstance(deal, dict):
            continue

        item_id = str(deal.get("item_id") or "").strip()
        if not item_id or item_id in alertados:
            continue
        if titulo_ignorado(deal.get("title")):
            continue

        preco = deal.get("price") or {}
        if not isinstance(preco, dict):
            preco = {}
        atual = para_numero(preco.get("current"))
        anterior = para_numero(preco.get("previous"))
        desconto = para_numero(deal.get("discount_pct"))
        if atual is None or atual <= 0:
            continue

        candidato = aceitar_oferta(
            {
                "title": deal.get("title"),
                "price": atual,
                "original_price": anterior,
            },
            desconto,
        )
        if candidato is None:
            continue

        candidatos.append(
            (
                bool(candidato.get("prioridade_maxima")),
                candidato.get("desconto_real") or 0,
                deal,
            )
        )

    candidatos.sort(key=lambda candidato: (candidato[0], candidato[1]), reverse=True)

    total_alertas = 0
    processados = 0

    for _, _, deal in candidatos:
        if processados >= config["max_candidatos_por_execucao"]:
            break
        if total_alertas >= max_alertas:
            break

        item_id = str(deal.get("item_id") or "").strip()
        detalhe = reefapi_post(
            reef_key,
            "product_detail",
            {"item_id": item_id, "site_id": config["reefapi_site_id"]},
        )
        processados += 1

        avaliado = avaliar_detalhe(detalhe, deal, config)
        if avaliado is None:
            continue

        item, categoria, desconto = avaliado
        if ja_alertado(item, alertados):
            continue

        bloq_rapido, motivo_rapido = _filtro_rapido_item_mon(item, chat_id)
        if bloq_rapido:
            print(
                f"[INFO] Descartado antes de HTTP ({motivo_rapido}): {item.get('title')}",
                file=sys.stderr,
            )
            continue

        imagem = resolver_imagem(item)
        if not imagem:
            print(f"[DESCARTADO] Sem foto valida (Lei Petrea 4): {item.get('title')}", file=sys.stderr)
            continue

        mensagem = montar_mensagem(item, categoria, desconto)
        if not mensagem:
            continue
        if not enviar_oferta_alertada(token, chat_id, item, mensagem, imagem, alertados):
            continue

        total_alertas += 1
        print(f"[ALERTA] {item_id} {item.get('title')}")
        time.sleep(PAUSA_TELEGRAM)

    print(
        f"[INFO] ReefAPI: {len(candidatos)} candidato(s), "
        f"{total_alertas} alerta(s) enviado(s)."
    )
    return total_alertas


async def _executar_fontes_gratis_paralelo(token, chat_id, config, alertados, limite_total, fontes_gratis):
    """v9.7: executa todas as fontes gratuitas simultaneamente com asyncio.gather(return_exceptions=True)."""
    tarefas = []
    total_fontes = len(fontes_gratis or [])
    restantes = max(0, int(limite_total))
    for indice, (nome_fonte, funcao) in enumerate(fontes_gratis or []):
        if restantes <= 0:
            print(f"[INFO] Limite de alertas atingido; {nome_fonte} nao executado.")
            continue
        cota = max(1, restantes // max(1, total_fontes - indice))
        tarefas.append((nome_fonte, funcao, cota))

    loop = asyncio.get_running_loop()
    executor = concurrent.futures.ThreadPoolExecutor(
        max_workers=max(1, len(tarefas)), thread_name_prefix="fontes-monitor"
    )

    async def _rodar(nome_fonte, funcao, cota):
        try:
            result = await loop.run_in_executor(
                executor, lambda: funcao(token, chat_id, config, alertados, cota)
            )
            gc.collect()
            return nome_fonte, result
        except asyncio.CancelledError:
            raise
        except Exception as erro_fonte:
            print(f"[AVISO] Fonte {nome_fonte} isolada falhou: {erro_fonte}", file=sys.stderr)
            return nome_fonte, 0

    if not tarefas:
        executor.shutdown(wait=False, cancel_futures=True)
        return 0
    try:
        resultados = await asyncio.gather(
            *[_rodar(nome, funcao, cota) for nome, funcao, cota in tarefas],
            return_exceptions=True,
        )
    finally:
        executor.shutdown(wait=False, cancel_futures=True)
    total = 0
    for res in resultados:
        if isinstance(res, BaseException):
            print(f"[AVISO] Fonte paralela falhou: {res}", file=sys.stderr)
            continue
        try:
            total += int(res[1] or 0)
        except Exception:
            pass
    return total


def _executar_ciclo_monitor():
    load_dotenv(BASE_DIR / ".env")

    reef_key = os.getenv("REEFAPI_KEY", "").strip()
    token = os.getenv("TELEGRAM_TOKEN", "").strip()
    chat_id = os.getenv("TELEGRAM_CHAT_ID", "").strip()

    if not token or not chat_id:
        print("[ERRO] Configure TELEGRAM_TOKEN e TELEGRAM_CHAT_ID.", file=sys.stderr)
        return 1

    try:
        config = carregar_config()
    except (OSError, ValueError) as erro:
        print(f"[ERRO] Configuração: {erro}", file=sys.stderr)
        return 1

    alertados = carregar_alertados()
    limite_total = int(config["max_alertas_por_execucao"])
    total_alertas = 0
    executou_fonte = False

    if "reefapi" in config["fontes"]:
        if not minuto_permite_reefapi():
            print(
                "[INFO] ReefAPI aguardando o próximo minuto < 10 "
                "(busca paga 1x por hora)."
            )
        elif not reef_key:
            print(
                "[AVISO] ReefAPI ignorada: configure REEFAPI_KEY no .env ou nos Secrets.",
                file=sys.stderr,
            )
        elif total_alertas >= limite_total:
            print("[INFO] Limite de alertas atingido; ReefAPI não executada.")
        else:
            executou_fonte = True
            try:
                total_alertas += monitorar_reefapi(
                    reef_key,
                    token,
                    chat_id,
                    config,
                    alertados,
                    limite_alertas=limite_total - total_alertas,
                )
            except Exception as erro_reef:
                print(f"[AVISO] ReefAPI isolada falhou: {erro_reef}", file=sys.stderr)

    fontes_gratis = []
    if "promobit" in config["fontes"]:
        fontes_gratis.append(("Promobit", monitorar_promobit))
    if "pelando" in config["fontes"]:
        fontes_gratis.append(("Pelando", monitorar_pelando))
    if "telegram" in config["fontes"]:
        fontes_gratis.append(("Telegram", monitorar_telegram))
    # v10.6: KaBuM Ofertas direto desligado.
    if "pichau" in config["fontes"]:
        fontes_gratis.append(("Pichau", _monitorar_pichau))
    if "terabyte" in config["fontes"]:
        fontes_gratis.append(("Terabyte", _monitorar_terabyte))
    if "casas_bahia" in config["fontes"]:
        fontes_gratis.append(("Casas Bahia", _monitorar_casas_bahia))
    if "ponto" in config["fontes"]:
        fontes_gratis.append(("Ponto", _monitorar_ponto))
    if "extra" in config["fontes"]:
        fontes_gratis.append(("Extra", _monitorar_extra))
    if "fast_shop" in config["fontes"]:
        fontes_gratis.append(("Fast Shop", _monitorar_fast_shop))
    if "nike" in config["fontes"]:
        fontes_gratis.append(("Nike", _monitorar_nike))
    if "adidas" in config["fontes"]:
        fontes_gratis.append(("Adidas", _monitorar_adidas))
    if "netshoes" in config["fontes"]:
        fontes_gratis.append(("Netshoes", _monitorar_netshoes))
    if "centauro" in config["fontes"]:
        fontes_gratis.append(("Centauro", _monitorar_centauro))
    fontes_gratis.append(("Adrenaline For Sale", monitorar_adrenaline))
    fontes_gratis.append(("Pechinchou", monitorar_pechinchou))

    if fontes_gratis:
        executou_fonte = True
        total_alertas += asyncio.run(
            _executar_fontes_gratis_paralelo(
                token, chat_id, config, alertados, limite_total - total_alertas, fontes_gratis
            )
        )

    if not executou_fonte:
        print("[ERRO] Nenhuma fonte de dados foi executada.", file=sys.stderr)
        return 1

    gc.collect()
    _log_busca_internet_mon()
    print(f"[INFO] Finalizado: {total_alertas} alerta(s) enviado(s).")
    return 0


# --------------------- v9.0 COLETOR KABUM (API PUBLICA) ---------------------
KABUM_API_HOME = "https://servicespub.prod.api.aws.grupokabum.com.br/home/v1/home/produto"
KABUM_API_OPENBOX = (
    "https://servicespub.prod.api.aws.grupokabum.com.br/catalog/v2/products-by-category/hardware"
    "?page_number=1&page_size=20&sort=most_searched"
    "&facet_filters=eyJoYXNfb3Blbl9ib3giOlsidHJ1ZSJdfQ%3D%3D"
)
KABUM_INTERVALO_SEGUNDOS = 240
KABUM_TIMEOUT = 10.0
KABUM_HEADERS = {
    **CHROME_HEADERS,
    "Accept": "application/json, text/plain, */*",
    "Referer": "https://www.kabum.com.br/",
    "Origin": "https://www.kabum.com.br",
    "Sec-Fetch-Dest": "empty",
    "Sec-Fetch-Mode": "cors",
    "Sec-Fetch-Site": "same-site",
}
KABUM_RUIDO_MODELO = {
    "a", "o", "as", "os", "e", "ou", "de", "da", "do", "das", "dos", "em", "no", "na",
    "com", "sem", "para", "por", "kit", "2x", "3x", "4x", "5x", "moedas", "moeda",
    "app", "fone", "fones", "ouvido", "bluetooth", "fio", "headset", "headsets",
    "earbud", "earbuds", "tws", "earphone", "earphones", "original", "lacrado",
    "novo", "nova", "promocao", "oferta", "bug", "unidade", "unidades",
}


def _kabum_float(valor):
    try:
        texto = str(valor if valor is not None else "").strip().replace("R$", "").strip()
        if not texto:
            return None
        if "," in texto:
            texto = texto.replace(".", "").replace(",", ".")
        return float(texto)
    except (TypeError, ValueError):
        return None


def _kabum_item_home(produto):
    codigo = str(produto.get("codigo") or produto.get("id") or "").strip()
    titulo = str(produto.get("nome") or produto.get("title") or "").strip()
    if not codigo or not titulo:
        return None
    preco = _kabum_float(produto.get("preco_desconto"))
    preco = preco if preco and preco > 0 else _kabum_float(produto.get("preco"))
    preco_antigo = _kabum_float(produto.get("preco_antigo"))
    if preco is None or preco <= 0:
        return None
    return {
        "source": "kabum",
        "id": f"kabum:{codigo}",
        "item_id": f"kabum:{codigo}",
        "codigo": codigo,
        "title": titulo,
        "price": round(float(preco), 2),
        "original_price": round(float(preco_antigo), 2) if preco_antigo and preco_antigo > preco else round(float(preco), 2),
        "url": f"https://www.kabum.com.br/produto/{codigo}",
        "permalink": f"https://www.kabum.com.br/produto/{codigo}",
        "image": str(produto.get("img") or "").strip() or None,
        "is_openbox": bool(produto.get("is_openbox")),
    }


def _kabum_item_openbox(produto):
    atributos = (produto or {}).get("attributes") or {}
    codigo = str((produto or {}).get("id") or atributos.get("id") or "").strip()
    titulo = str(atributos.get("title") or atributos.get("name") or "").strip()
    if not codigo or not titulo:
        return None
    preco = _kabum_float(atributos.get("price_with_discount"))
    preco = preco if preco and preco > 0 else _kabum_float(atributos.get("price"))
    preco_antigo = _kabum_float(atributos.get("old_price"))
    if preco is None or preco <= 0:
        return None
    fotos = atributos.get("photos") or {}
    imagem = ""
    for chave in ("g", "m", "p"):
        lista = fotos.get(chave) if isinstance(fotos, dict) else None
        if isinstance(lista, list) and lista:
            imagem = str(lista[0] or "").strip()
            if imagem:
                break
    if not imagem:
        imagens = atributos.get("images") or []
        if isinstance(imagens, list) and imagens:
            imagem = str(imagens[0] or "").strip()
    return {
        "source": "kabum",
        "id": f"kabum:{codigo}",
        "item_id": f"kabum:{codigo}",
        "codigo": codigo,
        "title": titulo,
        "price": round(float(preco), 2),
        "original_price": round(float(preco_antigo), 2) if preco_antigo and preco_antigo > preco else round(float(preco), 2),
        "url": f"https://www.kabum.com.br/produto/{codigo}",
        "permalink": f"https://www.kabum.com.br/produto/{codigo}",
        "image": imagem or None,
        "is_openbox": bool(atributos.get("is_openbox", True)),
    }


def _coletar_ofertas_kabum_sync(timeout=KABUM_TIMEOUT):
    """v10.6: coleta KaBuM! direta DESLIGADA (sem API publica)."""
    return []


async def coletar_ofertas_kabum_async(timeout=KABUM_TIMEOUT):
    """v10.6: coleta KaBuM! direta DESLIGADA."""
    return []


def _kabum_listas_filtros_dinamicos(objeto=None, saida=None):
    saida = saida if saida is not None else {"total": [], "ate": [], "acima": [], "bug": []}
    for chave in ("total", "ate", "acima", "bug"):
        saida.setdefault(chave, [])
    vistos = set()

    def _norm(t):
        return _limpar_sufixo_regra_trava_mon(str(t or "")).strip()

    def _chave(t):
        return re.sub(r"[^a-z0-9]+", " ", normalizar(_norm(t))).strip()

    def _add_total(t):
        tn = _norm(t)
        k = _chave(tn)
        if tn and ("total", k) not in vistos:
            vistos.add(("total", k))
            saida["total"].append(tn)

    def _add_limite(lista_nome, entrada):
        if isinstance(entrada, dict):
            termo = _norm(entrada.get("termo") or entrada.get("item") or "")
            valor = entrada.get("valor") if entrada.get("valor") is not None else entrada.get("limite")
            ativo = bool(entrada.get("ativo", True))
        else:
            termo = _norm(entrada)
            valor = None
            ativo = True
        k = _chave(termo)
        if not k or (lista_nome, k) in vistos:
            return
        vistos.add((lista_nome, k))
        saida[lista_nome].append({"termo": termo, "valor": valor, "ativo": ativo})

    def _add_bug(t):
        tn = _norm(t)
        k = _chave(tn)
        if tn and ("bug", k) not in vistos:
            vistos.add(("bug", k))
            saida["bug"].append(tn)

    def _consumir(objeto_atual):
        if isinstance(objeto_atual, dict):
            for t in objeto_atual.get("bloqueados_total") or []:
                _add_total(t.get("termo") or t.get("item") or "" if isinstance(t, dict) else t)
            for entrada in objeto_atual.get("bloqueados_ate") or []:
                _add_limite("ate", entrada)
            for entrada in objeto_atual.get("bloqueados_acima") or []:
                _add_limite("acima", entrada)
            for t in objeto_atual.get("travas_so_bug") or []:
                _add_bug(t.get("termo") or t.get("item") or "" if isinstance(t, dict) else t)
            for t in objeto_atual.get("so_bug") or []:
                _add_bug(t.get("termo") or t.get("item") or "" if isinstance(t, dict) else t)
            for t in objeto_atual.get("bug") or []:
                _add_bug(t)
            for chave, valor in objeto_atual.items():
                if chave in ("bloqueados_total", "bloqueados_ate", "bloqueados_acima", "travas_so_bug", "so_bug", "bug"):
                    continue
                if isinstance(valor, (dict, list)):
                    _consumir(valor)
        elif isinstance(objeto_atual, list):
            for item in objeto_atual:
                _consumir(item)

    try:
        base = _listas_travas_unificadas_mon()
        _consumir({
            "bloqueados_total": base.get("total") or [],
            "bloqueados_ate": base.get("ate") or [],
            "bloqueados_acima": base.get("acima") or [],
            "travas_so_bug": base.get("so_bug") or [],
        })
    except Exception:
        pass

    for padrao in TRAVAS_SISTEMA_PADRAO:
        termo = padrao.get("termo")
        if padrao.get("modo") == "ate":
            _add_limite("ate", {"termo": termo, "valor": padrao.get("valor"), "ativo": True})
        else:
            _add_bug(termo)

    if objeto is not None:
        _consumir(objeto)

    return saida


_SINONIMOS_TRAVAS_MONITOR = {
    "micro ondas": ("micro-ondas", "microondas", "micro ondas", "forno de microondas", "forno microondas"),
    "liquidificador": ("liquidificador", "liquidificadores", "mixer", "blender"),
    "parfum": (
        "parfum", "parfuns", "perfume", "perfumes", "perfumaria", "colonia",
        "edp", "edt", "edc", "eau de parfum", "eau de toilette", "eau de cologne",
        "deo colonia", "desodorante colonia", "fragrancia", "body splash",
        "lily acetinado", "o boticario", "boticario", "malbec", "egeo", "zaad",
        "floratta", "natura essenzial", "kaiak", "212 vip", "sauvage", "acqua di gio", "armani",
        "eaudeparfum", "eaudetoilette", "deocolonia", "bodysplash",
    ),
    "perfume": (
        "perfume", "perfumes", "parfum", "parfuns", "perfumaria", "colonia",
        "edp", "edt", "edc", "eau de parfum", "eau de toilette", "eau de cologne",
        "deo colonia", "desodorante colonia", "fragrancia", "body splash",
        "lily acetinado", "o boticario", "boticario", "malbec", "egeo", "zaad",
        "floratta", "natura essenzial", "kaiak", "212 vip", "sauvage", "acqua di gio", "armani",
        "eaudeparfum", "eaudetoilette", "deocolonia", "bodysplash",
    ),
    "amazfit": ("amazfit", "amazonfit", "bip", "gts", "gtr", "t-rex", "balance", "cheetah", "active"),
    "amazonfit": ("amazfit", "amazonfit", "bip", "gts", "gtr", "t-rex", "balance", "cheetah", "active"),
    "fire stick": ("fire stick", "firestick", "fire tv", "firetv"),
    "firestick": ("fire stick", "firestick", "fire tv", "firetv"),
    "fire tv": ("fire stick", "firestick", "fire tv", "firetv"),
    "relogio": ("relogio", "relogios", "smartwatch", "smartband", "apple watch", "galaxy watch"),
    "fone de ouvido": ("fone", "fones", "fone de ouvido", "earbud", "earbuds", "tws", "headphone", "headphones", "earphone"),
    "jogos de pc": ("jogo", "jogos", "game", "games", "jogos de pc", "midia fisica", "dlc", "gift card", "steam", "nuuvem", "epic games", "ea fc", "fifa", "gta", "resident evil"),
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
    "cafeteira": ("cafeteira", "cafeteiras", "nespresso", "dolce gusto", "tres coracoes"),
    "livro": ("livro", "livros", "hq", "manga", "capa dura", "capa comum", "editora", "isbn", "loja kindle", "kindle", "audiobook", "ubook"),
    "brinquedo": ("brinquedo", "brinquedos", "boneco", "boneca", "lego", "hot wheels", "nerf", "funko", "hasbro", "mattel", "barbie", "pelucia", "action figure", "mini moto", "moto eletrica infantil", "triciclo infantil", "triciclo", "carrinho eletrico", "playmobil", "pista infantil", "jogo de tabuleiro", "infantil", "skatenet", "patinete", "skate", "patins", "roller", "bicicleta infantil", "hoverboard", "velocipede", "gangorra", "escorregador", "piscina infantil", "barraca infantil"),

    "ventoinha": ("ventoinha", "ventoinhas", "fan", "fans", "cooler", "coolers"),
    "ventilador": ("ventilador", "ventiladores", "circulador de ar", "circulador"),
    "headset": ("headset", "headsets"),
    "teclado": ("teclado", "teclados"),
    "pneu": ("pneu", "pneus", "desforcimetro", "torqueador", "torquimetro", "soquete", "soquetes", "chave de roda", "macaco hidraulico", "oleo de motor", "bateria automotiva", "capacete", "retrovisor", "escapamento", "amortecedor", "pastilha de freio", "kit relacao", "autopecas", "caminhao"),
    "processador": ("processador", "cpu", "ryzen", "intel core", "core i3", "core i5", "core i7", "core i9", "core ultra", "xeon", "threadripper", "athlon", "celeron"),
    "monitor": ("monitor", "monitores"),
    "pecas auto": ("pecas auto", "peca auto", "autopecas", "pecas automotivas", "peca automotiva", "automotivo", "carro", "moto", "caminhao", "pneu", "pneus", "desforcimetro", "torqueador", "torquimetro", "soquete", "soquetes", "chave de roda", "macaco hidraulico", "oleo de motor", "bateria automotiva", "capacete", "retrovisor", "escapamento", "amortecedor", "pastilha de freio", "kit relacao"),
    "pecas auto moto caminhao": ("pecas auto", "peca auto", "autopecas", "pecas automotivas", "peca automotiva", "automotivo", "carro", "moto", "caminhao", "pneu", "pneus", "desforcimetro", "torqueador", "torquimetro", "soquete", "soquetes", "chave de roda", "macaco hidraulico", "oleo de motor", "bateria automotiva", "capacete", "retrovisor", "escapamento", "amortecedor", "pastilha de freio", "kit relacao"),
    "jogos midia fisica": ("jogos", "jogo", "midia fisica", "game", "games", "ps4", "ps5", "xbox", "nintendo", "switch", "steam", "nuuvem", "epic games", "dlc", "gift card"),
    "placa mae": ("placa mae", "placa-mae", "motherboard", "b450", "b550", "b650", "b850", "a320", "a520", "a620", "h510", "h610", "b660", "b760", "z690", "z790", "x570", "x670", "am4", "am5", "lga 1200", "lga 1700", "lga 1851"),
    "acessorio peca": ("acessorio", "acessorios", "peca", "pecas", "suporte", "capa", "cabo", "adaptador", "fonte", "carregador", "pelicula", "adesivo", "parafuso"),
    "sanduicheira": ("sanduicheira", "sanduicheiras", "grill sanduicheira", "sanduicheira grill"),
    "ferro de passar": ("ferro de passar", "ferro de passar roupa", "ferro a vapor", "ferro seco", "passadeira a vapor"),
    "grill": ("grill", "grill eletrico", "grill elétrico", "churrasqueira grill", "george foreman"),
}


def _kabum_termo_combina(termo, texto_norm):
    termo = _limpar_sufixo_regra_trava_mon(termo)
    texto_compacto = re.sub(r"[^a-z0-9]", "", normalizar(texto_norm))
    for parte in [p.strip() for p in str(termo or "").split(",") if p.strip()]:
        parte = _limpar_sufixo_regra_trava_mon(parte)
        tn = re.sub(r"[^a-z0-9]+", " ", normalizar(parte)).strip()
        if not tn:
            continue
        if tn in ("parfum", "perfume", "perfumes", "parfuns") and _titulo_eh_perfume(texto_norm):
            return True
        candidatos = [tn, *(re.sub(r"[^a-z0-9]+", " ", normalizar(s)).strip() for s in _SINONIMOS_TRAVAS_MONITOR.get(tn, ()))]
        for cand in candidatos:
            if not cand:
                continue
            if re.search(r"(?<![a-z0-9])" + re.escape(cand) + r"(?:s|es)?(?![a-z0-9])", texto_norm):
                return True
            cand_compacto = re.sub(r"[^a-z0-9]", "", cand)
            if len(cand_compacto) >= 4 and cand_compacto in texto_compacto:
                return True
    return False


LIMIAR_DESCONTO_SO_BUG_MONITOR = 60.0
LIMIAR_DESCONTO_RELOGIO_SO_BUG_MONITOR = 75.0
PRECO_MAX_RELOGIO_BUG_MON = 350.0
# v11.11
MAX_PRECO_JOIAS_AFIN_MON = 100.0
SINONIMOS_LIQUIDIFICADOR_SO_BUG_MON = ("liquidificador","liquidificadores","blender","copo de liquidificador")
SINONIMOS_PET_SO_BUG_MON = (
    "pet","pets","racao","ração","petisco","caes","cães","cao","cão","cachorro","cachorros","gato","gatos","felino","canino",
    "veterinario","veterinário","uso veterinario","uso veterinário","antiparasitario","antiparasitário","antipulgas","antipulga",
    "carrapaticida","vermifugo","vermífugo","vermi","vermicida","nexgard","bravecto","simparic","frontline","advocate","drontal",
    "revolution","seresto","medicamento pet","remedio pet","remédio pet","coleira","arranhador","areia higienica","areia higiênica",
    "tapete higienico","tapete higiênico","comedouro","bebedouro pet","caminha pet","shampoo pet","biscoito cachorro","osso cachorro",
    "focinheira","tablete mastigavel","tablete mastigável",
)
SINONIMOS_BEBIDAS_SO_BUG_MON = (
    "monster","monster energy","red bull","energetico","energético",
    "refrigerante","suco","agua com gas","água com gás","agua mineral","água mineral",
    "isotonico","isotônico","gatorade","cha pronto","chá pronto","cerveja","cervejas",
    "chopp","chope","vinho","vinhos","malbec","cabernet","cabernet sauvignon","merlot",
    "whisky","whiskey","uisque","uísque","vodka","gin","cachaca","cachaça","licor",
    "espumante","espumantes","champanhe","champagne","prosecco","tequila","rum",
    "saque","sake","bebida","bebidas","bebida alcoolica","bebidas alcoolicas",
)
def _eh_bebidas_so_bug_mon(texto):
    tn = _norm_so_bug_mon(texto)
    return _so_bug_contem_mon(tn, SINONIMOS_BEBIDAS_SO_BUG_MON)
SINONIMOS_JOIAS_MAX_PRECO_MON = (
    "joia","joias","semijoia","semijoias","semi-joia","semi joia","bijuteria","bijuterias","pulseira","bracelete","colar","gargantilha",
    "pingente","berloque","brinco","brincos","anel","aneis","anéis","alianca","aliança","tornozeleira","broche","pandora","vivara",
    "rommanel","swarovski","monte carlo","prata 925","ouro 18k","banhado a ouro","folheado a ouro",
)
def _eh_liquidificador_so_bug_mon(texto):
    return _so_bug_contem_mon(_norm_so_bug_mon(texto), SINONIMOS_LIQUIDIFICADOR_SO_BUG_MON)
def _eh_pet_so_bug_mon(texto):
    return _so_bug_contem_mon(_norm_so_bug_mon(texto), SINONIMOS_PET_SO_BUG_MON)
def _eh_joias_afins_max_preco_mon(texto):
    return _so_bug_contem_mon(_norm_so_bug_mon(texto), SINONIMOS_JOIAS_MAX_PRECO_MON)


# v10.7: 2 gatilhos independentes para itens SO_BUG
PISO_ERRO_OBVIO_RELOGIO_MON = 30.0
PISO_ERRO_OBVIO_NOTEBOOK_MON = 800.0
PISO_ERRO_OBVIO_ELETRODOMESTICO_MON = 30.0
CANAIS_VELOCIDADE_BUG_MON = ("leedpromocoes", "bugsepromos", "sharkdaspromo")
SINAIS_BUG_EXPLICITO_GATILHO2_MON = (
    "bug", "erro de preco", "erro de cadastro", "preco errado", "bug de preco",
    "preco bugado", "valor errado", "bugou",
)
ALIASES_PECAS_AUTO_MOTO_SO_BUG_MON = (
    "pecas auto", "peca auto", "autopecas", "peca automotiva", "pecas automotivas",
    "carro", "moto", "caminhao", "pneu", "pneus", "desforcimetro", "torqueador",
    "torquimetro", "soquete", "soquetes", "chave de roda", "macaco hidraulico",
    "oleo de motor", "oleo motor", "bateria automotiva", "capacete", "retrovisor",
    "escapamento", "amortecedor", "pastilha de freio", "kit relacao",
)


def _match_termo_borda_mon(tn, alias):
    a = _norm_so_bug_mon(alias)
    if not tn or not a:
        return False
    return re.search(r"(?<![a-z0-9])" + re.escape(a) + r"(?![a-z0-9])", tn) is not None


def _eh_pecas_auto_moto_so_bug_mon(texto):
    tn = _norm_so_bug_mon(texto)
    if not tn:
        return False
    celular_moto = ("motorola" in tn) or re.search(r"(?<![a-z0-9])moto\s+[gez](?![a-z0-9])", tn) is not None
    for alias in ALIASES_PECAS_AUTO_MOTO_SO_BUG_MON:
        if alias == "moto" and celular_moto:
            continue
        if _match_termo_borda_mon(tn, alias):
            return True
    return False


def _canal_eh_velocidade_bug_mon(origem=None, canal=None, texto=None):
    base = _norm_so_bug_mon(f"{origem or ''} {canal or ''} {texto or ''}")
    if not base:
        return False
    return any(re.search(r"(?<![a-z0-9])" + re.escape(c) + r"(?![a-z0-9])", base) for c in CANAIS_VELOCIDADE_BUG_MON)


def _gatilho2_bug_cadastro_mon(texto, preco, preco_original=None, categoria=None, origem=None, canal=None, texto_completo=None):
    p = para_numero(preco)
    if p is None or p < 0:
        return False, None
    cat = _norm_so_bug_mon(categoria or "")
    titulo = str(texto or "")
    eh_nb = cat in ("notebook", "notebook computador") or _eh_notebook_ou_computador_mon(titulo)
    eh_rel = cat in ("relogio", "relogio smartwatch", "relogios smartwatches") or _eh_relogio_smartwatch_so_bug_mon(titulo)
    eh_eletro = cat in ("eletrodomestico", "sanduicheira", "ferro passar", "ferro de passar", "grill") or _categoria_novas_travas_so_bug_mon(titulo) is not None
    if eh_rel and p < PISO_ERRO_OBVIO_RELOGIO_MON:
        return True, "piso_erro_obvio_relogio"
    if eh_nb and p < PISO_ERRO_OBVIO_NOTEBOOK_MON:
        return True, "piso_erro_obvio_notebook"
    if eh_eletro and p < PISO_ERRO_OBVIO_ELETRODOMESTICO_MON:
        return True, "piso_erro_obvio_eletrodomestico"
    if _canal_eh_velocidade_bug_mon(origem, canal, texto) and 0 < p <= 800.0:
        conteudo_norm = _norm_so_bug_mon(f"{titulo} {texto_completo or ''}")
        for sinal in SINAIS_BUG_EXPLICITO_GATILHO2_MON:
            if _match_termo_borda_mon(conteudo_norm, sinal):
                return True, "canal_velocidade_alerta_bug"
    return False, None

_SO_BUG_MON_CAFE_NAO_CONSUMIVEL = (
    "cafeteira", "cafeteiras", "coffee maker", "coffee machine",
    "maquina de cafe", "maquinas de cafe", "maquina de espresso", "maquinas de espresso",
)
_SO_BUG_MON_CAFE_FORTES = (
    "capsula", "capsulas", "grao", "graos", "po", "soluvel", "moido", "moidos",
    "torrado", "torrados", "cappuccino", "espresso", "expresso", "sache", "saches",
    "coffee", "bebida", "bebidas", "alimento", "alimentos",
)
_SO_BUG_MON_ROUPA_CALCADO_BOLSA_MOVEL = (
    "camiseta", "camisa", "camisas", "blusa", "vestido", "calca", "calcas",
    "short", "bermuda", "jaqueta", "moletom", "polo", "moda", "roupa", "roupas",
    "tenis", "sapato", "sapatos", "sandalia", "sandalias", "bota", "botas",
    "chinelo", "chinelos", "calcado", "calcados", "bolsa", "bolsas", "mochila",
    "mochilas", "carteira", "carteiras", "sofa", "sofas", "poltrona", "poltronas",
    "cadeira", "cadeiras", "mesa", "mesas", "armario", "armarios", "estante",
    "estantes", "comoda", "comodas", "cama", "camas", "tapete", "tapetes",
    "almofada", "almofadas", "movel", "moveis", "roupeiro", "guarda roupa",
)


def _norm_so_bug_mon(texto):
    return re.sub(r"[^a-z0-9]+", " ", normalizar(texto)).strip()


def _so_bug_contem_mon(tn, termos):
    if not tn:
        return False
    for termo in termos:
        t = _norm_so_bug_mon(termo)
        if not t:
            continue
        if re.search(r"(?<![a-z0-9])" + re.escape(t) + r"(?:s|es)?(?![a-z0-9])", tn):
            return True
    return False


_SO_BUG_MON_TERMOS_RELOGIO = (
    "relogio", "relogios", "smartwatch", "smartwatches", "smart watch",
    "smartband", "smart band", "apple watch", "galaxy watch", "watch",
    "mi band", "amazfit", "amazonfit", "pulseira inteligente",
    "cronografo", "cronografos", "pro diver", "quartzo",
)


def _eh_relogio_smartwatch_so_bug_mon(texto):
    tn = _norm_so_bug_mon(texto)
    if not tn:
        return False
    if _so_bug_contem_mon(tn, _SO_BUG_MON_TERMOS_RELOGIO):
        return True
    return re.search(r"(?<![a-z0-9])watch\s*\d+", tn) is not None


_SO_BUG_MON_TERMOS_PLACA_VIDEO = (
    "placa de video", "placa video", "placa grafica", "gpu", "geforce",
    "rtx", "radeon", "quadro", "rx 5", "rx 6", "rx 7", "rx 8", "rx 9",
)


def _eh_placa_video_so_bug_mon(texto):
    tn = _norm_so_bug_mon(texto)
    if not tn:
        return False
    return _so_bug_contem_mon(tn, _SO_BUG_MON_TERMOS_PLACA_VIDEO)


_SO_BUG_MON_TERMOS_SANDUICHEIRA = (
    "sanduicheira", "sanduicheiras", "grill sanduicheira", "sanduicheira grill",
)
_SO_BUG_MON_TERMOS_FERRO_PASSAR = (
    "ferro de passar", "ferro de passar roupa", "ferro a vapor", "ferro seco",
    "passadeira a vapor",
)
_SO_BUG_MON_TERMOS_GRILL = (
    "grill", "grill eletrico", "grill elétrico", "churrasqueira grill", "george foreman",
)
_SO_BUG_MON_TERMOS_GARRAFA_COPO = (
    "garrafinha", "garrafa", "garrafa termica", "garrafa térmica", "squeeze", "copo",
    "copo termico", "copo térmico", "caneca termica", "caneca térmica",
    "coqueteleira", "shaker", "stanley", "hiddra", "cantil",
)
_SO_BUG_MON_TERMOS_FECHADURA = (
    "fechadura", "fechadura digital", "fechadura eletronica", "fechadura eletrônica",
    "fechadura biometrica", "fechadura biométrica", "fechadura inteligente",
    "fechadura smart", "fechadura wifi", "fechadura wi-fi",
)


def _categoria_novas_travas_so_bug_mon(texto):
    """Detecta grupos SO_BUG: Sanduicheira, Ferro de Passar, Grill, Garrafa/Copo/Coqueteleira e Fechadura."""
    tn = _norm_so_bug_mon(texto)
    if not tn:
        return None
    if _so_bug_contem_mon(tn, _SO_BUG_MON_TERMOS_SANDUICHEIRA):
        return "Sanduicheira"
    if _so_bug_contem_mon(tn, _SO_BUG_MON_TERMOS_FERRO_PASSAR):
        return "Ferro de Passar"
    if _so_bug_contem_mon(tn, _SO_BUG_MON_TERMOS_GRILL):
        return "Grill"
    if _so_bug_contem_mon(tn, _SO_BUG_MON_TERMOS_GARRAFA_COPO):
        return "Garrafa / Copo / Coqueteleira"
    if _so_bug_contem_mon(tn, _SO_BUG_MON_TERMOS_FECHADURA):
        return "Fechadura"
    return None


def _eh_cafe_consumivel_mon(texto):
    tn = _norm_so_bug_mon(texto)
    if not tn:
        return False
    tem_medida = re.search(r"(?<![a-z0-9])\d+(?:[,.]\d+)?\s*(?:g|kg|gramas?|ml|litros?)(?![a-z0-9])", tn) is not None
    tem_forte = _so_bug_contem_mon(tn, _SO_BUG_MON_CAFE_FORTES) or tem_medida
    if not tem_forte and _so_bug_contem_mon(tn, _SO_BUG_MON_CAFE_NAO_CONSUMIVEL):
        return False
    if re.search(r"(?<![a-z0-9])(?:cor(?:\s+de)?|marrom|tom)\s+cafe(?![a-z0-9])", tn) and not tem_forte:
        return False
    if _so_bug_contem_mon(tn, _SO_BUG_MON_ROUPA_CALCADO_BOLSA_MOVEL) and not tem_forte:
        return False
    if _so_bug_contem_mon(tn, ("cappuccino",)):
        return True
    if _so_bug_contem_mon(tn, ("espresso", "expresso")) and _so_bug_contem_mon(
        tn, ("cafe", "capsula", "capsulas", "sache", "saches", "grao", "graos", "po", "bebida", "bebidas")
    ):
        return True
    if _so_bug_contem_mon(tn, ("coffee",)) and not _so_bug_contem_mon(tn, ("coffee maker", "coffee machine")):
        return True
    if _so_bug_contem_mon(tn, ("capsula", "capsulas", "grao", "graos", "po", "soluvel", "moido", "torrado")) and _so_bug_contem_mon(
        tn, ("cafe", "cafes", "nespresso", "dolce gusto", "tres coracoes", "coffee", "cafeteira", "cafetes")
    ):
        return True
    if _so_bug_contem_mon(tn, ("cafe", "cafes")):
        return True
    return False


_CAFE_MON_TERMOS_BLOQUEIO_TOTAL = (
    "cafe", "coffee", "supercoffee", "caffeine", "cappuccino", "espresso",
    "expresso", "cafeteira", "capsula", "soluvel", "torrado", "moido",
    "nescafe", "pilao", "melitta", "3 coracoes", "tres coracoes", "dolce gusto",
)
_CAFE_MON_TERMOS_ALIMENTO_BEBIDA = (
    "leite", "arroz", "feijao", "chocolate", "achocolatado", "biscoito", "bolacha",
    "bebida", "bebidas", "alimento", "alimentos", "acucar", "refrigerante", "suco",
    "cerveja", "vinho", "grao", "graos", "sache", "saches", "po", "cha",
)


def _eh_cafe_bloqueio_total_mon(texto):
    """v10.8: BLOQUEIO_TOTAL de cafe para todas as fontes, com excecao unica de cor cafe em moda/casa."""
    tn = _norm_so_bug_mon(texto)
    if not tn:
        return False
    padrao_cor = re.compile(r"(?<![a-z0-9])(?:cor(?:\s+de)?|marrom|tom)\s+cafe(?![a-z0-9])")
    padrao_cafe_leite = re.compile(r"(?<![a-z0-9])cafe\s+com\s+leite(?![a-z0-9])")
    tem_cor_cafe = padrao_cor.search(tn) is not None or padrao_cafe_leite.search(tn) is not None
    if tem_cor_cafe and _so_bug_contem_mon(tn, _SO_BUG_MON_ROUPA_CALCADO_BOLSA_MOVEL):
        resto = padrao_cafe_leite.sub(" ", tn)
        resto = padrao_cor.sub(" ", resto)
        resto = re.sub(r"\s+", " ", resto).strip()
        tem_alimento_bebida = any(termo in resto for termo in _CAFE_MON_TERMOS_BLOQUEIO_TOTAL)
        if not tem_alimento_bebida:
            tem_alimento_bebida = _so_bug_contem_mon(resto, _CAFE_MON_TERMOS_ALIMENTO_BEBIDA)
        if not tem_alimento_bebida:
            return False
    return any(termo in tn for termo in _CAFE_MON_TERMOS_BLOQUEIO_TOTAL)


def _eh_pet_mon(texto):
    tn = _norm_so_bug_mon(texto)
    return _so_bug_contem_mon(tn, (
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


def _eh_dispositivo_optica_mon(texto):
    tn = _norm_so_bug_mon(texto)
    if _so_bug_contem_mon(tn, (
        "alexa", "echo show", "echo dot", "echo pop", "echo spot", "echo studio",
        "fire stick", "fire tv stick", "fire tv", "amazfit", "amazonfit",
        "starlink", "roteador", "roteadores", "roteador wifi", "roteador wi fi",
        "modem", "access point", "repetidor wifi", "repetidor de sinal",
        "extensor wifi", "mesh wifi", "adaptador wifi", "placa de rede wifi",
        "camera", "cameras", "camera de seguranca", "webcam",
        "lente", "lentes", "lente de camera", "lentes de camera",
        "fotografia", "objetiva", "objetivas",
    )):
        if _so_bug_contem_mon(tn, ("lente de contato", "lentes de contato")) and not _so_bug_contem_mon(
            tn, ("camera", "cameras", "fotografia", "objetiva", "objetivas")
        ):
            return False
        return True
    if _so_bug_contem_mon(tn, ("wifi", "wi fi")) and _so_bug_contem_mon(
        tn, ("roteador", "repetidor", "modem", "adaptador", "placa", "extensor", "access point", "mesh", "rede", "sinal", "usb")
    ):
        return True
    return False


def _eh_bebida_comida_mon(texto):
    tn = _norm_so_bug_mon(texto)
    return _so_bug_contem_mon(tn, (
        "bebida", "bebidas", "bebida alcoolica", "bebidas alcoolicas",
        "whisky", "whiskey", "cachaca", "vinho", "cerveja", "gin", "vodka", "licor",
        "espumante", "champanhe", "tequila", "rum", "chopp",
        "monster", "monster energy", "red bull", "energetico", "isotonico",
        "gatorade", "cha pronto", "agua com gas", "suco pronto",
        "alimento", "alimentos", "comida", "comidas", "condimento", "condimentos",
        "adocante", "adocantes", "damasco", "ketchup", "xylitol",
        "refrigerante", "refrigerantes", "suco", "sucos", "energetico", "isotonico", "cha",
        "agua mineral", "agua de coco", "agua tonica",
        "chocolate", "biscoito", "bolacha", "achocolatado", "arroz", "feijao", "leite",
        "whey", "creatina", "azeite", "acucar", "tempero", "molho", "maionese",
        "mostarda", "mel", "geleia", "pate",
    ))


def _eh_roupa_time_mon(texto):
    tn = _norm_so_bug_mon(texto)
    if re.search(r"(?<![a-z0-9])camis(?:a|as|eta|etas)(?![a-z0-9])", tn):
        if re.search(r"(?<![a-z0-9])(?:time|torcedor|torcedora|selecao|selecoes|clube|futebol|jersey|brasil|argentina)(?![a-z0-9])", tn):
            return True
    return False


def _eh_climatizador_mon(texto):
    tn = _norm_so_bug_mon(texto)
    if not tn:
        return None
    if _so_bug_contem_mon(tn, ("climatizador", "climatizadores")):
        return "climatizador"
    if _so_bug_contem_mon(tn, ("ar condicionado", "split", "inverter", "btus", "maxcomfort")):
        return "ar_condicionado"
    if _so_bug_contem_mon(tn, ("ventilador", "ventiladores", "circulador de ar", "circulador")):
        return "ventilador"
    if _so_bug_contem_mon(tn, ("frigobar", "frigobares", "minibar", "mini bar")):
        return "frigobar"
    return None


def _eh_desodorante_mon(texto):
    return _so_bug_contem_mon(
        _norm_so_bug_mon(texto),
        ("desodorante", "desodorantes", "antitranspirante", "antitranspirantes", "antiperspirante", "antiperspirantes"),
    )


def _eh_barbeador_lamina_mon(texto):
    return _so_bug_contem_mon(
        _norm_so_bug_mon(texto),
        ("barbeador", "barbeadores", "aparelho de barbear", "lamina", "laminas", "navalha", "navalhas", "gilete"),
    )


def _eh_porta_joias_vidro_cristal_mon(texto):
    return _so_bug_contem_mon(
        _norm_so_bug_mon(texto),
        ("porta joias", "porta joia", "vidro", "vidros", "cristal", "cristais"),
    )


def _eh_airsoft_armas_replicas_mon(texto):
    return _so_bug_contem_mon(
        _norm_so_bug_mon(texto),
        ("airsoft", "airsofts", "arma", "armas", "arma de fogo", "rifle", "rifles", "fuzil", "fuzis",
         "pistola", "pistolas", "revolver", "revolveres", "espingarda", "espingardas",
         "carabina", "carabinas", "municao", "municoes", "replica", "replicas"),
    )


def _eh_bloqueio_falso_idade_mon(texto):
    """Evita false positive: 'garantia 2 anos', 'frete grátis', 'sem an anual' etc nao sao brinquedos."""
    t = str(texto or "").lower()
    # Padrões que NÃO sao brinquedo mesmo having "meses"
    nao_brinquedo = [
        r"garantia\s+\d+\s*anos?",
        r"anos?\s*de\s*garantia",
        r"frete\s+grátis|frete+gratis",
        r"sem\s+anual|sem\s*anuais",
        r"assinatura|mensalidade|mensal",
        r"cobrança|mensal|anual",
    ]
    for padrao in nao_brinquedo:
        if re.search(padrao, t, re.IGNORECASE):
            return True
    return False


def _categoria_so_bug_ampliada_mon(texto):
    tn = _norm_so_bug_mon(texto)
    nome_grupo_novo = _categoria_novas_travas_so_bug_mon(texto)
    if nome_grupo_novo:
        return nome_grupo_novo.lower().replace(" ", "_")
    if _eh_relogio_smartwatch_so_bug_mon(texto):
        return "relogio_smartwatch"
    if _so_bug_contem_mon(tn, ("oculos", "óculos", "ray-ban", "gafes")):
        return "oculos"
    if _eh_cafe_consumivel_mon(texto):
        return "Cafeteira"
    if _eh_pet_mon(texto):
        return "pet"
    if _eh_bebidas_so_bug_mon(texto):
        return "bebidas"
    if _eh_dispositivo_optica_mon(texto):
        return "dispositivo_optica"
    if _eh_bebida_comida_mon(texto):
        return "bebida_comida"
    climatico = _eh_climatizador_mon(texto)
    if climatico:
        return climatico
    if _eh_desodorante_mon(texto):
        return "desodorante"
    if _eh_barbeador_lamina_mon(texto):
        return "barbeador_lamina"
    if _eh_porta_joias_vidro_cristal_mon(texto):
        return "porta_joias_vidro_cristal"
    if _eh_airsoft_armas_replicas_mon(texto):
        return "airsoft_armas_replicas"
    # Verificação de faixa etária para brinquedos (ex: "acima de 12 meses", "+12 meses")
    # Cuidado: evitar falsos positivos com "garantia 2 anos" etc - só bloqueia se houver
    # também termos de brinquedo/brinquedo na mesma frase
    idade_em_meses = re.search(r"(?:acima de|\+|a partir de)\s+\d+\s*meses?", tn, re.IGNORECASE)
    idade_anos = re.search(r"a partir de\s+\d+\s*(?:anos|meses)", tn, re.IGNORECASE)
    recomendada = re.search(r"idade\s+recomendada", tn, re.IGNORECASE)
    
    # Se tem padrão de idade de brinquedo E há termo de brinquedo, é brinquedo
    tem_idade_brinquedo = bool(idade_em_meses or idade_anos or recomendada)
    tem_termo_brinquedo = _so_bug_contem_mon(tn, ("brinquedo", "boneco", "boneca", "toy story", "action figure",
                                                   "funko", "barbie", "pokemon", "playset",
                                                   "plush", "figura de acao", "figura articulada",
                                                   "quebra-cabeca", "jogo de tabuleiro",
                                                   "elka", "hasbro", "mattel", "fisher-price",
                                                   "fisher price", "estrela", "candide", "sunny",
                                                   "banpresto", "bandai", "takara tomy", "grow",
                                                   "toyster", "galapagos", "xalingo", "pais e filhos",
                                                   "canetinha", "hidrocor", "lapis de cor", "giz de cera",
                                                   "material escolar", "estojo escolar", "mochila escolar",
                                                   "faber-castell", "faber castell", "kids", "baby",
                                                   "infantil", "bebe"))
    
    if tem_idade_brinquedo and tem_termo_brinquedo:
        return "brinquedo"
    
    # Verificação standalone de idade de brinquedo (ex: "acima de 12 meses" sozinho ainda indica brinquedo)
    if tem_idade_brinquedo and not _eh_bloqueio_falso_idade_mon(tn):
        return "brinquedo"
    
    # Age range check for toys (e.g., "acima de 12 months", "+12 months") 
    # Combined with toy terms = definitely a toy
    tem_idade_padrao = bool(re.search(r"(?:acima de|\+|a partir de)\s+\d+\s*meses?", tn, re.IGNORECASE))
    termos_brinquedo_extendidos = (
        "brinquedo", "boneco", "boneca", "toy story", "action figure",
        "funko", "barbie", "pokemon", "playset",
        "plush", "figura de acao", "figura articulada",
        "quebra-cabeca", "jogo de tabuleiro",
        "elka", "hasbro", "mattel", "fisher-price",
        "fisher price", "estrela", "candide", "sunny",
        "banpresto", "bandai", "takara tomy", "grow",
        "toyster", "galapagos", "xalingo", "pais e filhos",
        "woody", "elka", "canetinha", "hidrocor", "lapis de cor",
        "giz de cera", "material escolar", "estojo escolar",
        "mochila escolar", "faber-castell", "faber castell",
        "kids", "baby", "infantil", "bebe"
    )
    tem_termo_brinquedo = _so_bug_contem_mon(tn, termos_brinquedo_extendidos)
    
    if tem_idade_padrao and tem_termo_brinquedo:
        return "brinquedo"
    
    # Standalone age check (without toy terms) - still indicates toy if age pattern present
    if tem_idade_padrao and not _eh_bloqueio_falso_idade_mon(tn):
        return "brinquedo"
    
    if _so_bug_contem_mon(tn, ("miniatura", "miniaturas", "diecast", "die cast", "1 43", "1:43",
                               "carrinho", "race formula", "infantil",
                               "brinquedo", "boneca", "boneco", "lego", "hot wheels", "nerf",
                               "pelucia", "pelúcia", "skatenet", "patinete", "skate",
                               "patins", "roller", "bicicleta infantil", "hoverboard",
                               "infantil", "bebe", "bebê", "mordedor", "carrinho de bebe",
                               "carrinho de bebê", "cadeirinha auto", "canetinha",
                               "hidrocor", "lapis de cor", "lápis de cor", "giz de cera",
                               "material escolar", "estojo escolar", "mochila escolar",
                               "faber-castell", "faber castell", "kids", "baby")):
        return "brinquedo"
    return None


def _desconto_bug_comprovado_mon(titulo, preco, preco_original=None):
    """Retorna percentual de desconto apenas com preco original e atual numericos validos.
    Regra: NAO confia em "De/Por" inflado do anuncio para confirmar bug; usa apenas preco_original estruturado/confirmado."""
    p = para_numero(preco)
    orig = para_numero(preco_original)
    if p is None and titulo:
        try:
            _pc, _po = preco_e_original(str(titulo))
            if (p is None or p <= 0) and _pc is not None and para_numero(_pc) is not None:
                p = float(para_numero(_pc))
        except Exception:
            pass
    # Sem preco original estruturado/confirmado, nao confirma bug por texto do anuncio.
    if p is None or orig is None or p <= 0 or orig <= 0 or orig <= p:
        return 0.0
    return ((orig - p) / orig) * 100.0


_ENRIQUECIMENTO_SEMAFORO_MON = threading.Semaphore(4)
_ENRIQUECIMENTO_TIMEOUT_MON = 1.8


def _extrair_precos_html_mon(html_texto):
    mod = _MOD_DEDUP_UNICO
    if hasattr(mod, "_extrair_precos_html_ml"):
        try:
            return mod._extrair_precos_html_ml(html_texto)
        except Exception:
            pass
    texto = str(html_texto or "")
    if not texto:
        return None, None
    atual = None
    original = None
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
        if v > 0 and atual is None:
            atual = v
            break
    if atual is None:
        for padrao in (
            r'property=["\'](?:product:price:amount|og:price:amount)["\'][^>]*content=["\']([0-9.,]+)["\']',
            r'content=["\']([0-9.,]+)["\'][^>]*property=["\'](?:product:price:amount|og:price:amount)["\']',
            r'itemprop=["\']price["\'][^>]*content=["\']([0-9.,]+)["\']',
            r'"price"\s*:\s*"?([0-9]+(?:[.,][0-9]{1,2})?)"?',
        ):
            m = re.search(padrao, texto, re.IGNORECASE)
            if m:
                valor = converter_preco_br(m.group(1))
                if valor is not None and valor > 0:
                    atual = valor
                    break
    if atual is None:
        visivel = html.unescape(re.sub(r"<[^>]+>", " ", texto))
        atual = preco_e_original(visivel)[0]
    return atual, original


def _extrair_preco_html_mon(html_texto):
    atual, _ = _extrair_precos_html_mon(html_texto)
    return atual


def _enriquecer_oferta_mon(link):
    """Enriquecimento curto (3.0-3.5s, Semaphore(4)) para oferta sem preco ou meli.la//sec/."""
    link = str(link or "").strip()
    if not link.startswith(("http://", "https://")):
        return {"preco": None, "preco_original": None, "link": link}
    with _ENRIQUECIMENTO_SEMAFORO_MON:
        try:
            r = PAGE_SESSION.get(link, timeout=_ENRIQUECIMENTO_TIMEOUT_MON, allow_redirects=True)
            final = str(getattr(r, "url", "") or link)
            preco = None
            preco_original = None
            if getattr(r, "status_code", 0) == 200:
                preco, preco_original = _extrair_precos_html_mon(getattr(r, "text", "") or "")
            return {"preco": preco, "preco_original": preco_original, "link": final}
        except Exception as erro:
            print(f"[AVISO] Enriquecimento curto falhou ({link[:80]}): {erro}", file=sys.stderr)
            return {"preco": None, "preco_original": None, "link": link}


def _travas_teto_por_numero_mon(titulo, preco):
    """v9.6: trava com nome terminando em preco (ex: 'Smart TV 1000') vira termo base com teto."""
    if not titulo or preco is None:
        return False, None
    p = para_numero(preco)
    if p is None or p <= 0:
        return False, None
    texto_norm = re.sub(r"[^a-z0-9]+", " ", normalizar(titulo)).strip()
    filtros = _kabum_listas_filtros_dinamicos()
    termos = list(filtros.get("total") or [])
    for entrada in list(filtros.get("ate") or []) + list(filtros.get("acima") or []):
        if isinstance(entrada, dict) and entrada.get("ativo") is not False and entrada.get("termo"):
            termos.append(entrada.get("termo"))
    termos.extend(filtros.get("bug") or [])
    for padrao in TRAVAS_SISTEMA_PADRAO:
        if padrao.get("termo"):
            termos.append(padrao.get("termo"))
    for entrada in termos:
        termo = str(entrada or "").strip()
        m = re.match(
            r"^(.*?[^\d\s].*?)\s+([0-9]{1,3}(?:\.[0-9]{3})+(?:,[0-9]{2})?|[0-9]+(?:,[0-9]{2})?)$",
            termo,
        )
        if not m:
            continue
        base = m.group(1).strip()
        teto = converter_preco_br(m.group(2))
        if teto is None or teto < 100:
            continue
        base_norm = re.sub(r"[^a-z0-9]+", " ", normalizar(base)).strip()
        candidatos = [base]
        if base_norm in ("smart tv", "smarttv", "tv smart"):
            candidatos.extend(["TV", "televisao", "televisor"])
        if any(_kabum_termo_combina(c, texto_norm) for c in candidatos) and p > teto + 1e-9:
            return True, "bloqueado_ate_atingir_valor"
    return False, None


_PREFIXOS_REPETIDOS_RE_MON = re.compile(
    r"^\s*(?:(?:promo[cç][ãa]o|promo|promos|oferta|ofertas|bug|rel[âa]mpago|corre|achadinhos?|achados?|alertas?|canal|grupo)\s*[:|\-–—]\s*)+",
    re.IGNORECASE,
)
_ASSINATURAS_INTERNAS_ANTI_LOOP_MON = (
    "oferta encontrada", "alerta de bug encontrado", "alerta prioritario",
    "cupons ativos encontrados", "cupom ativo encontrado", "backup_filtros_dinamicos",
    "backup filtros dinamicos", "(canal:", "status=enviado", "status=barrado",
)


def _limpar_prefixos_repetidos_mon(texto):
    t = str(texto or "")
    if not t:
        return ""
    for _ in range(6):
        novo = _PREFIXOS_REPETIDOS_RE_MON.sub("", t).strip()
        if novo == t:
            break
        t = novo
    t = re.sub(r"(?i)\s*(?:via|por|fonte|canal|cr[eé]ditos?|atribui[çc][ãa]o)?\s*@\s*promos(?: doidas?)?\b", " ", t)
    t = re.sub(r"\s{2,}", " ", t).strip()
    return t


def _validar_anti_loop_mon(texto="", origem="", canal="", titulo="", msg=None):
    """Lei 3: bloqueia loops, destino, event.out, sender_id==me.id e assinaturas internas."""
    if _nome_eh_destino_bot_mon(origem, canal, titulo):
        return True, "anti_loop_destino"
    if msg is not None:
        if getattr(msg, "out", False):
            return True, "anti_loop_event_out"
        remetente = getattr(msg, "sender_id", None) or getattr(msg, "from_id", None)
        remetente = getattr(remetente, "user_id", remetente)
        conta = globals().get("_CONTA_LOGADA_ID")
        try:
            if remetente is not None and conta is not None and int(remetente) == int(conta):
                return True, "anti_loop_sender_id"
        except (TypeError, ValueError):
            pass
    base = normalizar(f"{texto or ''} {titulo or ''}")
    if not base:
        return False, None
    if "(canal: @promos)" in base:
        return True, "anti_loop_legenda_promos"
    base_limpo = normalizar(_limpar_prefixos_repetidos_mon(f"{texto or ''} {titulo or ''}"))
    for marcador in _ASSINATURAS_INTERNAS_ANTI_LOOP_MON:
        m = normalizar(marcador)
        if m in base or m in base_limpo:
            return True, "anti_loop_assinatura_interna"
    return False, None


def _eh_tv_categoria_mon(texto):
    tn = _norm_so_bug_mon(texto)
    if not tn:
        return False
    if "tv box" in tn or "tv stick" in tn or "suporte para tv" in tn or "suporte de tv" in tn:
        return False
    return re.search(r"(?<![a-z0-9])(?:smart\s*tv|smarttv|televisao|televisor|tv)(?![a-z0-9])", tn) is not None


def validar_travas_e_bloqueios(
    titulo, preco, preco_original=None, categoria=None,
    origem=None, canal=None, msg=None, texto_completo=None, link=None,
    validacao_previa=None,
):
    """Validador unico compartilhado com app.py (fail-closed)."""
    modulo = _MOD_DEDUP_UNICO
    fn = getattr(modulo, "validar_travas_e_bloqueios", None)
    if not callable(fn):
        print("[ERRO_VALIDACAO_TRAVA] validador unico indisponivel", file=sys.stderr)
        return True, "ERRO_VALIDACAO_TRAVA"
    try:
        return fn(
            titulo, preco, preco_original, categoria=categoria,
            origem=origem, canal=canal, msg=msg,
            texto_completo=texto_completo, link=link,
            validacao_previa=validacao_previa,
        )
    except Exception as e:
        print(f"[ERRO_VALIDACAO_TRAVA] {e}", file=sys.stderr)
        return True, "ERRO_VALIDACAO_TRAVA"


def _eh_livro_hq_ebook_total_mon(texto, link=""):
    """v11.14: detecta livro fisico/digital por link Amazon/ISBN ou termos do titulo."""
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
    tn = _norm_so_bug_mon(texto)
    if not tn:
        return False, None
    if re.search(r"(?i)\bisbn(?:-?\d{9}[\dX])?\b", str(texto or "")):
        return True, "livro_isbn"
    termos = (
        "livro", "livros", "ebook", "ebooks", "e book", "e-book", "kindle",
        "loja kindle", "capa comum", "capa dura", "editora", "isbn",
        "hq", "hqs", "manga", "mangas", "biografia", "biografias",
        "romance", "romances", "ficcao", "ficcoes", "audiobook",
        "audiobooks", "box de livro", "box de livros", "colecao de livros",
        "bestseller", "aventuras de",
    )
    for termo in termos:
        if _so_bug_contem_mon(tn, (termo,)):
            return True, "livro"
    if re.search(r"(?<![a-z0-9])mangas?(?![a-z0-9])", tn):
        if not re.search(r"mangas?\s+(?:longa|curta|bufante|raglan|3\s*4|sete oitavos)", tn):
            return True, "livro"
    return False, None


def _validar_travas_e_bloqueios_legado_mon(
    titulo, preco, preco_original=None, categoria=None,
    origem=None, canal=None, msg=None, texto_completo=None, link=None,
):
    """Funcao unica obrigatoria: decide se uma oferta pode ser enviada (monitor.py).

    Precedencia: anti-loop > notebook <= 5000 > bug >= 60% > teto normal <= 4000 +
    travas (BLOQUEIO_TOTAL > SO_BUG > menor MAX_PRECO, fail-closed) > camisa time > SO_BUG.
    """
    texto = str(titulo or "").strip()
    if not texto:
        return True, "sem_titulo"
    texto_full = f"{texto} {str(texto_completo or '')}".strip()

    bloq_loop, motivo_loop = _validar_anti_loop_mon(
        texto_full, origem=origem, canal=canal, titulo=texto, msg=msg
    )
    if bloq_loop:
        return True, motivo_loop or "anti_loop"

    p = para_numero(preco)
    ok60 = p is not None and p > 0 and (
        _desconto_bug_comprovado_mon(texto_full, p, preco_original) + 1e-9 >= LIMIAR_DESCONTO_SO_BUG_MONITOR
    )

    # v10.8: BLOQUEIO TOTAL de cafe e derivados para todas as fontes
    if _eh_cafe_bloqueio_total_mon(texto_full):
        return True, "BLOQUEIO_TOTAL:cafe"

    # v11.14: Livros fisicos/digitais SO_BUG puro (so passa com bug real >= 60% OFF)
    _eh_livro_mon, _motivo_livro_mon = _eh_livro_hq_ebook_total_mon(texto_full, link=link)
    if _eh_livro_mon:
        _bug_livro_mon = bool(ok60)
        if not _bug_livro_mon:
            try:
                _pc_lv, _po_lv = preco_e_original(texto_full)
                if _po_lv is None:
                    _m_lv = re.search(
                        r"de\s*:?\s*r\$\s*([0-9.,]+).{0,80}?(?:por|sai por|fica por|agora)\s*:?\s*r\$\s*([0-9.,]+)",
                        texto_full,
                        re.IGNORECASE | re.DOTALL,
                    )
                    if _m_lv:
                        _po_lv = converter_preco_br(_m_lv.group(1))
                        _pc_lv = converter_preco_br(_m_lv.group(2))
                _atual_lv = p if (p is not None and p > 0) else _pc_lv
                if _atual_lv is not None and _po_lv is not None:
                    _atual_lv_f = para_numero(_atual_lv)
                    _po_lv_f = para_numero(_po_lv)
                    if _atual_lv_f is not None and _po_lv_f is not None and _po_lv_f > _atual_lv_f > 0:
                        _pct_lv = ((_po_lv_f - _atual_lv_f) / _po_lv_f) * 100.0
                        if _pct_lv + 1e-9 >= LIMIAR_DESCONTO_SO_BUG_MONITOR:
                            _bug_livro_mon = True
            except Exception:
                pass
        if _bug_livro_mon:
            return False, "APROVADO_BUG:Livros"
        if _motivo_livro_mon == "livro_isbn":
            return True, "SO_BUG:livro_isbn"
        return True, "SO_BUG:Livros"

    eh_notebook = _eh_notebook_ou_computador_mon(texto_full)
    _sem_teto_so_bug_mon = _eh_relogio_smartwatch_so_bug_mon(texto_full) or _eh_pecas_auto_moto_so_bug_mon(texto_full)
    if p is not None:
        if eh_notebook:
            if p > PRECO_MAXIMO_NOTEBOOK_MON + 1e-9:
                return True, "notebook_computador_acima_5000"
        elif _sem_teto_so_bug_mon:
            pass  # v10.7: Relogios/Smartwatches e Pecas Auto sem teto rigido
        elif p > PRECO_MAXIMO_NORMAL_MON + 1e-9:
            return True, "teto_geral_4000"
        if _eh_tv_categoria_mon(texto_full) and p > 1000.0 + 1e-9:
            return True, "teto_tv_1000"
        if _titulo_eh_perfume(texto_full) and p > 100.0 + 1e-9:
            return True, "teto_perfume_100"
        _clim_cat = _eh_climatizador_mon(texto_full)
        if _clim_cat in ("climatizador", "ar_condicionado") and p > 650.0 + 1e-9:
            return True, "bloqueado_trava_so_bug_ar_condicionado"

    # Woody / brinquedo com faixa etária (ex: "Meu Amigo Woody, Toy Story, Elka, acima de 12 meses")
    # Bloqueia se houver padrão de idade de brinquedo + termo de brinquedo na título
    tn = _norm_so_bug_mon(texto_full)
    idade_brinquedo = bool(re.search(r"(?:acima de|\+|a partir de)\s+\d+\s*meses?", tn, re.IGNORECASE))
    termos_brinquedo_direto = ("woody", "elka", "toy story", "boneco", "boneca", "lego", "hot wheels", "nerf", "funko")
    tem_termo_brinquedo_direto = any(t in tn.lower() for t in termos_brinquedo_direto)
    if idade_brinquedo and tem_termo_brinquedo_direto:
        return True, "SO_BUG:Brinquedos / Infantil"

    # v11.0: override explicito do usuario no painel (trava apagada nunca recriada)
    try:
        _overrides_mon = []
        for _fonte_ov in (_carregar_filtros_dinamicos_mon(), _carregar_backup_travas_mon()):
            if isinstance(_fonte_ov, dict):
                _overrides_mon.extend(_fonte_ov.get("liberados_override") or [])
        if _overrides_mon:
            for _t_ov in _overrides_mon:
                _partes_ov = [p.strip() for p in str(_t_ov or "").split("/") if p.strip()]
                if not _partes_ov:
                    continue
                for _parte_ov in _partes_ov:
                    _tn_ov = _norm_so_bug_mon(_limpar_sufixo_regra_trava_mon(_parte_ov))
                    if _tn_ov and len(_tn_ov) >= 4 and _tn_ov in _norm_so_bug_mon(texto_full):
                        return False, None
    except Exception:
        pass

    # v11.11: Joias e Afins - MAX_PRECO R$100 (precedencia sobre desconto/BUG do anuncio)
    if _eh_joias_afins_max_preco_mon(texto_full):
        if p is None or p > MAX_PRECO_JOIAS_AFIN_MON + 1e-9:
            return True, "ACIMA_TETO:Joias e Afins"
        return False, "APROVADO_TETO:Joias e Afins"

    # v10.7: 2 gatilhos independentes para itens SO_BUG
    _g2_kwargs_mon = {"origem": origem, "canal": canal, "texto_completo": texto_full}

    # v11.11: Liquidificador - SO_BUG
    if _eh_liquidificador_so_bug_mon(texto_full):
        _ok_g2_liq_mon, _ = _gatilho2_bug_cadastro_mon(texto_full, p, preco_original, categoria="liquidificador", **_g2_kwargs_mon)
        if ok60 or _ok_g2_liq_mon:
            return False, "APROVADO_BUG:Liquidificador"
        return True, "SO_BUG:Liquidificador"

    # v11.13: Bebidas no geral - SO_BUG
    if _eh_bebidas_so_bug_mon(texto_full):
        if ok60:
            return False, "APROVADO_BUG:Bebidas"
        return True, "SO_BUG:Bebidas"

    # v11.11: Itens de Pet - SO_BUG
    if _eh_pet_so_bug_mon(texto_full):
        _ok_g2_pet_mon, _ = _gatilho2_bug_cadastro_mon(texto_full, p, preco_original, categoria="pet", **_g2_kwargs_mon)
        if ok60 or _ok_g2_pet_mon:
            return False, "APROVADO_BUG:Itens de Pet"
        return True, "SO_BUG:Itens de Pet"
    if _eh_pecas_auto_moto_so_bug_mon(texto_full):
        _ok_g2_auto_mon, _ = _gatilho2_bug_cadastro_mon(
            texto_full, p, preco_original, categoria="pecas_auto", **_g2_kwargs_mon
        )
        if ok60 or _ok_g2_auto_mon:
            return False, "APROVADO_BUG:Peças Auto / Moto / Caminhão"
        return True, "SO_BUG:Peças Auto / Moto / Caminhão"
    if _eh_relogio_smartwatch_so_bug_mon(texto_full):
        _ok_g2_rel_mon, _ = _gatilho2_bug_cadastro_mon(
            texto_full, p, preco_original, categoria="relogio", **_g2_kwargs_mon
        )
        _pct_rel_mon = _desconto_bug_comprovado_mon(texto_full, p, preco_original)
        _p_rel_mon = para_numero(p)
        if (_pct_rel_mon + 1e-9 >= LIMIAR_DESCONTO_RELOGIO_SO_BUG_MONITOR and _p_rel_mon is not None and _p_rel_mon > 0) or _ok_g2_rel_mon:
            return False, "APROVADO_BUG:Relógios / Smartwatches"
        return True, "SO_BUG:Relógios / Smartwatches"
    if _eh_placa_video_so_bug_mon(texto_full):
        if ok60 and p is not None and p > 0:
            return False, "APROVADO_BUG:Placa de Vídeo"
        return True, "SO_BUG:Placa de Vídeo"
    if _eh_notebook_ou_computador_mon(texto_full):
        _ok_g2_nb_mon, _ = _gatilho2_bug_cadastro_mon(
            texto_full, p, preco_original, categoria="notebook", **_g2_kwargs_mon
        )
        if ok60 or _ok_g2_nb_mon:
            return False, "APROVADO_BUG:Notebook / Computador"

    _nome_grupo_novo_mon = _categoria_novas_travas_so_bug_mon(texto_full)
    if _nome_grupo_novo_mon:
        _ok90_novo_mon, _ = _gatilho2_bug_cadastro_mon(
            texto_full, p, preco_original, categoria=_nome_grupo_novo_mon, **_g2_kwargs_mon
        )
        if ok60 or _ok90_novo_mon:
            return False, f"APROVADO_BUG:{_nome_grupo_novo_mon}"
        return True, f"SO_BUG:{_nome_grupo_novo_mon}"

    # Bloqueio TOTAL: Mamadeira - 100% em qualquer preço ou desconto
    aliases_mamadeira = ("mamadeira", "mamadeiras", "bico de mamadeira", "copo de transicao", "copo de transição")
    if _kabum_termo_combina(aliases_mamadeira, texto_full.replace("\n", " ")):
        return True, "BLOQUEIO_TOTAL:Mamadeira"

    # Bloqueio TOTAL: Fralda - 100% em qualquer preço ou desconto
    aliases_fralda = ("fralda", "fraldas", "fralda descartavel", "fralda descartável", "fralda de pano",
                      "fralda calca", "fralda calça", "fralda geriatrica", "fralda geriátrica")
    if _kabum_termo_combina(aliases_fralda, texto_full.replace("\n", " ")):
        return True, "BLOQUEIO_TOTAL:Fralda"

    # Bloqueio TOTAL: Roupa Infantil - 100% em qualquer preço ou desconto
    aliases_roupa_infantil = ("roupa infantil", "roupas infantis", "roupa de bebe", "roupa de bebê",
                              "body bebe", "body bebê", "macacao bebe", "macacão bebê",
                              "conjunto infantil", "pijama infantil", "camiseta infantil",
                              "vestido infantil", "calca infantil", "calça infantil")
    if _kabum_termo_combina(aliases_roupa_infantil, texto_full.replace("\n", " ")):
        return True, "BLOQUEIO_TOTAL:Roupa Infantil"

    _cat_sb = _categoria_so_bug_ampliada_mon(texto_full)
    if _cat_sb and not ok60:
        _ok_g2_sb_mon, _ = _gatilho2_bug_cadastro_mon(
            texto_full, p, preco_original, categoria=_cat_sb, **_g2_kwargs_mon
        )
        if _ok_g2_sb_mon:
            return False, f"APROVADO_BUG:{_cat_sb}"
        if _cat_sb == "brinquedo":
            return True, "SO_BUG:Brinquedos / Infantil"
        if _cat_sb == "bebidas":
            return True, "SO_BUG:Bebidas"
        if _cat_sb == "pet":
            return True, "SO_BUG:Itens de Pet"
        return True, f"so_bug_sem_bug_{_cat_sb}"

    # Produtos fora de SO_BUG seguem livres no fluxo normal (tetos/travas abaixo)
    bloq_num, motivo_num = _travas_teto_por_numero_mon(texto_full, p)
    if bloq_num:
        return True, motivo_num or "bloqueado_ate_atingir_valor"
    passa, motivo = _kabum_passa_travas({
        "title": texto_full, "price": p, "original_price": preco_original,
    })
    if not passa:
        return True, motivo or "bloqueado_trava_so_bug"
    return False, None


def _kabum_passa_travas(item):
    titulo = str(item.get("title") or "").strip()
    preco = para_numero(item.get("price"))
    if not titulo or preco is None or preco <= 0:
        return False, "sem_preco"
    if titulo_ignorado(titulo) or titulo_generico(titulo):
        return False, "titulo_ignorado"
    return validar_travas_e_bloqueios(
        titulo, preco, item.get("original_price"),
        origem=item.get("origem") or item.get("channel"),
        canal=item.get("channel"),
        texto_completo=item.get("texto") or titulo,
        link=item.get("url") or item.get("permalink") or item.get("link") or "",
    )


def _kabum_passa_travas_legado(item):
    titulo = str(item.get("title") or "").strip()
    preco = para_numero(item.get("price"))
    if not titulo or preco is None or preco <= 0:
        return False, "sem_preco"
    if _eh_cafe_bloqueio_total_mon(titulo):
        return False, "BLOQUEIO_TOTAL:cafe"
    if titulo_ignorado(titulo) or titulo_generico(titulo):
        return False, "titulo_ignorado"
    texto_norm = re.sub(r"[^a-z0-9]+", " ", normalizar(titulo)).strip()
    bug60 = _desconto_bug_comprovado_mon(titulo, preco, item.get("original_price")) + 1e-9 >= LIMIAR_DESCONTO_SO_BUG_MONITOR
    _link_kabum = item.get("url") or item.get("permalink") or item.get("link") or ""
    _eh_livro_k, _motivo_livro_k = _eh_livro_hq_ebook_total_mon(titulo, link=_link_kabum)
    if _eh_livro_k and not bug60:
        if _motivo_livro_k == "livro_isbn":
            return False, "SO_BUG:livro_isbn"
        return False, "SO_BUG:Livros"
    eh_notebook = _eh_notebook_ou_computador_mon(titulo)
    _sem_teto_so_bug_kabum = _eh_relogio_smartwatch_so_bug_mon(titulo) or _eh_pecas_auto_moto_so_bug_mon(titulo)
    if eh_notebook:
        if preco > PRECO_MAXIMO_NOTEBOOK_MON + 1e-9:
            return False, "notebook_computador_acima_5000"
    elif _sem_teto_so_bug_kabum:
        pass  # v10.7: sem teto rigido
    elif preco > PRECO_MAXIMO_NORMAL_MON + 1e-9:
        return False, "teto_geral_4000"
    if _eh_tv_categoria_mon(titulo) and preco > 1000.0 + 1e-9:
        return False, "teto_tv_1000"
    if _titulo_eh_perfume(titulo) and preco > 100.0 + 1e-9:
        return False, "teto_perfume_100"
    if _eh_climatizador_mon(titulo) in ("climatizador", "ar_condicionado") and preco > 650.0 + 1e-9:
        return False, "bloqueado_trava_so_bug_ar_condicionado"
    _g2_kwargs_kabum = {
        "origem": item.get("origem") or item.get("channel"),
        "canal": item.get("channel"),
        "texto_completo": item.get("texto") or item.get("title"),
    }
    if _eh_pecas_auto_moto_so_bug_mon(titulo):
        _ok_g2_auto_k, _ = _gatilho2_bug_cadastro_mon(
            titulo, preco, item.get("original_price"), categoria="pecas_auto", **_g2_kwargs_kabum
        )
        if not (bug60 or _ok_g2_auto_k):
            return False, "SO_BUG:Peças Auto / Moto / Caminhão"
    if _eh_relogio_smartwatch_so_bug_mon(titulo):
        _ok_g2_rel_k, _ = _gatilho2_bug_cadastro_mon(
            titulo, preco, item.get("original_price"), categoria="relogio", **_g2_kwargs_kabum
        )
        _pct_rel_k = _desconto_bug_comprovado_mon(titulo, preco, item.get("original_price"))
        _p_rel_k = para_numero(preco)
        if not ((_pct_rel_k + 1e-9 >= LIMIAR_DESCONTO_RELOGIO_SO_BUG_MONITOR and _p_rel_k is not None and _p_rel_k > 0) or _ok_g2_rel_k):
            return False, "SO_BUG:Relógios / Smartwatches"
    if _eh_placa_video_so_bug_mon(titulo):
        _p_placa_k = para_numero(preco)
        if not (bug60 and _p_placa_k is not None and _p_placa_k > 0):
            return False, "SO_BUG:Placa de Vídeo"
    _nome_grupo_novo_kabum = _categoria_novas_travas_so_bug_mon(titulo)
    if _nome_grupo_novo_kabum:
        _ok_g2_novo_k, _ = _gatilho2_bug_cadastro_mon(
            titulo, preco, item.get("original_price"), categoria=_nome_grupo_novo_kabum, **_g2_kwargs_kabum
        )
        if not (bug60 or _ok_g2_novo_k):
            return False, f"SO_BUG:{_nome_grupo_novo_kabum}"
    if not bug60:
        _cat_sb = _categoria_so_bug_ampliada_mon(titulo)
        if _cat_sb:
            _ok_g2_sb_k, _ = _gatilho2_bug_cadastro_mon(
                titulo, preco, item.get("original_price"), categoria=_cat_sb, **_g2_kwargs_kabum
            )
            if not _ok_g2_sb_k:
                return False, f"so_bug_sem_bug_{_cat_sb}"

    filtros = _kabum_listas_filtros_dinamicos()

    # BLOQUEIO_TOTAL tem a maior precedencia
    for termo in filtros.get("total") or []:
        if _kabum_termo_combina(termo, texto_norm):
            return False, "bloqueado_total"

    # SO_BUG (travas de usuario/sistema) antes de MAX_PRECO
    for termo in filtros.get("bug") or []:
        if not _kabum_termo_combina(termo, texto_norm):
            continue
        if _kabum_termo_combina("ar condicionado", texto_norm) and preco > 650.0:
            return False, "bloqueado_trava_so_bug_ar_condicionado"
        if _kabum_termo_combina("placa mae", texto_norm) and preco > 220.0:
            return False, "bloqueado_trava_so_bug_placa_mae"
        original = para_numero(item.get("original_price"))
        desconto = para_numero(item.get("discount"))
        if desconto is None and original is not None and original > preco > 0:
            desconto = (original - preco) / original * 100.0
        if desconto is None or desconto + 1e-9 < LIMIAR_DESCONTO_SO_BUG_MONITOR:
            return False, "bloqueado_trava_so_bug"

    cat_so_bug = _categoria_so_bug_ampliada_mon(titulo)
    if cat_so_bug and not bug60:
        return False, f"so_bug_sem_bug_{cat_so_bug}"
    if _eh_roupa_time_mon(titulo) and not bug60:
        return False, "camisa_time_sem_bug_60"
    if _kabum_termo_combina("brinquedo", texto_norm) and not bug60:
        original_brinq = para_numero(item.get("original_price"))
        desconto_brinq = para_numero(item.get("discount"))
        if desconto_brinq is None and original_brinq is not None and original_brinq > preco > 0:
            desconto_brinq = (original_brinq - preco) / original_brinq * 100.0
        if desconto_brinq is None or desconto_brinq + 1e-9 < LIMIAR_DESCONTO_SO_BUG_MONITOR:
            return False, "bloqueado_trava_so_bug"

    # MAX_PRECO: categoria (TV 1000) e filtros (fail-closed em limite invalido)
    if not preco_dentro_limite(titulo, preco):
        return False, "limite_categoria"
    if _eh_tv_categoria_mon(titulo) and preco > 1000.0 + 1e-9:
        return False, "teto_tv_1000"
    for entrada in list(filtros.get("ate") or []) + list(filtros.get("acima") or []):
        if not isinstance(entrada, dict):
            continue
        if entrada.get("ativo") is False:
            continue
        termo = entrada.get("termo") or ""
        if not termo or not _kabum_termo_combina(termo, texto_norm):
            continue
        limite = _kabum_float(entrada.get("valor"))
        if limite is None or preco > limite + 1e-9:
            return False, "bloqueado_ate_atingir_valor"
    return True, None


def _kabum_assinatura_modelo(titulo):
    tokens = re.findall(r"[a-z0-9]+", normalizar(titulo or ""))
    tokens = [t for t in tokens if t not in KABUM_RUIDO_MODELO]
    if not tokens:
        return ""
    codigos = [t for t in tokens if len(t) >= 2 and re.search(r"[a-z]", t) and re.search(r"\d", t)]
    if not codigos:
        codigos = [t for t in tokens if re.fullmatch(r"\d{2,5}", t)]
    if not codigos:
        return ""
    codigo = codigos[0]
    marca = next((t for t in tokens if t != codigo and re.fullmatch(r"[a-z]{2,}", t)), "")
    if not marca:
        return ""
    return f"modelo:{marca}_{codigo}"


def _kabum_catalogo_carregar():
    try:
        if SENT_CATALOG_PATH.exists():
            dados = json.loads(SENT_CATALOG_PATH.read_text(encoding="utf-8"))
            if isinstance(dados, dict):
                return dados
    except Exception:
        pass
    return {}


def _kabum_catalogo_salvar(catalogo):
    try:
        SENT_CATALOG_PATH.write_text(json.dumps(catalogo, ensure_ascii=False), encoding="utf-8")
    except Exception:
        pass


def _kabum_consultar_dedup(catalogo, chat_id, canonical_id, aliases, preco):
    bucket = catalogo.setdefault(str(chat_id), {})
    if not isinstance(bucket, dict):
        bucket = {}
        catalogo[str(chat_id)] = bucket
    hoje = _hoje_br()
    for chave in list(bucket.keys()):
        info = bucket.get(chave)
        if not isinstance(info, dict) or info.get("dia") != hoje:
            bucket.pop(chave, None)
    busca = {str(canonical_id)}
    busca.update(str(a) for a in aliases or [] if a)
    encontrados = []
    for chave, info in bucket.items():
        if not isinstance(info, dict):
            continue
        aliases_info = {str(a) for a in (info.get("aliases") or []) if a}
        if str(chave) in busca or aliases_info.intersection(busca):
            encontrados.append((str(chave), info))
    if not encontrados:
        return True, [], []
    precos = [para_numero(info.get("preco")) for _, info in encontrados]
    precos = [p for p in precos if p is not None]
    if not precos:
        return True, [], []
    preco_anterior = min(precos)
    queda_pct = ((preco_anterior - preco) / preco_anterior * 100.0) if preco_anterior > 0 else 0.0
    if preco >= preco_anterior - 1e-6 or queda_pct <= 5.0 + 1e-9:
        print(f"[TRAVA] bloqueado_repetido_hoje {canonical_id} (R$ {preco_anterior:.2f} -> R$ {preco:.2f})", file=sys.stderr)
        return False, [], [k for k, _ in encontrados]
    ids = []
    for _, info in encontrados:
        try:
            mid = int(info.get("message_id") or 0)
        except (TypeError, ValueError):
            mid = 0
        if mid and mid not in ids:
            ids.append(mid)
    return True, ids, [k for k, _ in encontrados]


def _kabum_reservar_envio(catalogo, chat_id, canonical_id, preco, aliases):
    bucket = catalogo.setdefault(str(chat_id), {})
    if not isinstance(bucket, dict):
        bucket = {}
        catalogo[str(chat_id)] = bucket
    anterior = bucket.get(str(canonical_id))
    reserva = {
        "chat_id": str(chat_id),
        "canonical_id": str(canonical_id),
        "ts": time.time(),
        "anterior": dict(anterior) if isinstance(anterior, dict) else None,
    }
    bucket[str(canonical_id)] = {
        "preco": float(preco),
        "message_id": None,
        "dia": _hoje_br(),
        "ts": reserva["ts"],
        "aliases": [str(a) for a in aliases or [] if a and a != canonical_id],
        "status": "em_envio",
    }
    return reserva


def _kabum_cancelar_reserva(catalogo, reserva):
    if not reserva:
        return
    bucket = catalogo.get(str(reserva.get("chat_id") or ""))
    if not isinstance(bucket, dict):
        return
    canonical_id = str(reserva.get("canonical_id") or "")
    atual = bucket.get(canonical_id)
    if not isinstance(atual, dict) or atual.get("status") != "em_envio":
        return
    anterior = reserva.get("anterior")
    if isinstance(anterior, dict):
        bucket[canonical_id] = anterior
    else:
        bucket.pop(canonical_id, None)


def _kabum_registrar_envio(catalogo, chat_id, canonical_id, preco, message_id, aliases, remover_chaves):
    bucket = catalogo.setdefault(str(chat_id), {})
    if not isinstance(bucket, dict):
        bucket = {}
        catalogo[str(chat_id)] = bucket
    universo = {str(canonical_id), *[str(a) for a in aliases or [] if a]}
    alvos = {str(k) for k in remover_chaves or [] if k}
    for chave in list(bucket.keys()):
        info = bucket.get(chave)
        aliases_info = {str(a) for a in (info.get("aliases") or []) if a} if isinstance(info, dict) else set()
        if str(chave) in universo or str(chave) in alvos or aliases_info.intersection(universo):
            bucket.pop(chave, None)
    bucket[str(canonical_id)] = {
        "preco": float(preco),
        "message_id": int(message_id) if message_id else None,
        "dia": _hoje_br(),
        "ts": time.time(),
        "aliases": [str(a) for a in aliases or [] if a and a != canonical_id],
        "status": "enviado",
    }


def _kabum_montar_mensagem(item):
    titulo = escapar_html(str(item.get("title") or "Sem titulo"))
    preco = formatar_moeda(para_numero(item.get("price")))
    original = para_numero(item.get("original_price"))
    linhas = [f"🚨 <b>{titulo}</b>", f"💰 <b>Preço Atual:</b> {escapar_html(preco)}"]
    if original is not None and para_numero(item.get("price")) is not None and original > para_numero(item.get("price")):
        linhas.append(f"🏷️ <b>De:</b> {escapar_html(formatar_moeda(original))}")
    linhas.append(f"🔗 <b>Link:</b> {escapar_html(item.get('url') or '')}")
    return "\n\n".join(linhas)


def _kabum_apagar_mensagem(token, chat_id, message_id):
    try:
        TELEGRAM_SESSION.post(
            TELEGRAM_API_URL.format(token=token, metodo="deleteMessage"),
            json={"chat_id": str(chat_id), "message_id": int(message_id)},
            timeout=TIMEOUT,
        )
    except Exception:
        pass


def _kabum_enviar_mensagem(token, chat_id, texto, imagem=None):
    return int(
        enviar_oferta_blindada(
            token,
            chat_id,
            texto,
            imagem,
            origem="KaBuM!",
            permitir_texto=True,
        )
        or 0
    )


async def loop_coletor_kabum(token, chat_id, intervalo=KABUM_INTERVALO_SEGUNDOS, timeout=KABUM_TIMEOUT):
    """v10.6: coletor KaBuM direto DESLIGADO (sem coleta/API/HTML direto)."""
    return
    while True:
        try:
            itens = await coletar_ofertas_kabum_async(timeout=timeout)
            _registrar_busca_internet_mon("KaBuM", len(itens or []))
            _log_busca_internet_mon()
            # FASE 1: LOCK apenas para leitura/escrita rapida do catalogo (sem HTTP).
            trabalhos = []
            async with LOCK:
                catalogo = _kabum_catalogo_carregar()
                for item in itens or []:
                    passa, _motivo = _kabum_passa_travas(item)
                    if not passa:
                        continue
                    canonical_id = str(item.get("item_id") or item.get("id") or "")
                    if not canonical_id:
                        continue
                    modelo = _kabum_assinatura_modelo(item.get("title"))
                    assinatura_titulo = assinatura_titulo_item(item)
                    aliases = [a for a in (modelo, assinatura_titulo) if a]
                    preco = para_numero(item.get("price"))
                    permitido, old_ids, chaves_antigas = _kabum_consultar_dedup(
                        catalogo, chat_id, canonical_id, aliases, preco
                    )
                    if not permitido:
                        continue
                    reserva_kabum = _kabum_reservar_envio(
                        catalogo, chat_id, canonical_id, preco, aliases
                    )
                    _kabum_catalogo_salvar(catalogo)
                    trabalhos.append({
                        "item": item,
                        "canonical_id": canonical_id,
                        "preco": preco,
                        "aliases": aliases,
                        "old_ids": old_ids,
                        "chaves_antigas": chaves_antigas,
                        "reserva": reserva_kabum,
                    })
            # FASE 2: HTTP (apagar/enviar) FORA do LOCK, com limite de 15s por oferta.
            for trabalho in trabalhos:
                novo_id = None
                try:
                    for old_id in trabalho["old_ids"]:
                        await asyncio.wait_for(
                            asyncio.to_thread(_kabum_apagar_mensagem, token, chat_id, old_id),
                            timeout=15.0,
                        )
                    texto = _kabum_montar_mensagem(trabalho["item"])
                    novo_id = await asyncio.wait_for(
                        asyncio.to_thread(
                            _kabum_enviar_mensagem, token, chat_id, texto,
                            trabalho["item"].get("image"),
                        ),
                        timeout=15.0,
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as erro_oferta:
                    print(f"[AVISO] KaBuM oferta (timeout/falha): {erro_oferta}", file=sys.stderr)
                    novo_id = None
                # FASE 3: LOCK curto para finalizar o catalogo.
                async with LOCK:
                    catalogo = _kabum_catalogo_carregar()
                    if novo_id:
                        _kabum_registrar_envio(
                            catalogo, chat_id, trabalho["canonical_id"],
                            trabalho["preco"], novo_id, trabalho["aliases"],
                            trabalho["chaves_antigas"],
                        )
                    else:
                        _kabum_cancelar_reserva(catalogo, trabalho["reserva"])
                    _kabum_catalogo_salvar(catalogo)
        except asyncio.CancelledError:
            raise
        except Exception as erro:
            print(f"[AVISO] Coletor KaBuM: {erro}", file=sys.stderr)
        await asyncio.sleep(max(1.0, float(intervalo)))


async def run_post_deploy_scan():
    """Varredura unica pos-deploy v8.4: janela de 120 minutos do dia atual (America/Sao_Paulo)."""
    print(f"[INFO] run_post_deploy_scan {BOT_VERSION} ativo (janela 120 min, America/Sao_Paulo).")
    return 0


async def _coletar_ofertas_recentes(limite_tempo):
    """Coleta ofertas recentes v8.4."""
    return []


def _extrair_preco_inteiro(preco_str):
    """Extrair parte inteira do preço."""
    if not preco_str:
        return 0
    numeros = re.sub(r"[^\d]", "", str(preco_str))
    return int(numeros) if numeros else 0


def _ping_keepalive_monitor():
    url = os.getenv("RENDER_EXTERNAL_URL", "").strip().rstrip("/")
    if not url:
        return
    alvo = url + "/health"
    try:
        requests.get(alvo, timeout=10)
        print(f"[INFO] Keep-alive monitor: {alvo}")
    except Exception as erro:
        print(f"[AVISO] Keep-alive monitor falhou: {erro}", file=sys.stderr)


async def loop_keepalive_monitor(intervalo=240):
    """v9.5: keep-alive HTTP continuo para impedir hibernacao do Render."""
    while True:
        try:
            await asyncio.to_thread(_ping_keepalive_monitor)
        except asyncio.CancelledError:
            raise
        except Exception as erro:
            print(f"[AVISO] Loop keep-alive monitor: {erro}", file=sys.stderr)
        await asyncio.sleep(max(30.0, float(intervalo)))


async def loop_pesquisa_24h_monitor(intervalo=30):
    """v9.5: pesquisa continua 24h em lojas/agregadores/canais a cada 30 segundos."""
    while True:
        try:
            await asyncio.to_thread(_executar_ciclo_monitor)
        except asyncio.CancelledError:
            raise
        except Exception as erro:
            print(f"[AVISO] Loop pesquisa 24h monitor: {erro}", file=sys.stderr)
        await asyncio.sleep(max(1.0, float(intervalo)))


async def loop_coletor_kabum_monitor(intervalo=KABUM_INTERVALO_SEGUNDOS):
    # v10.6: coletor KaBuM direto DESLIGADO.
    return
    load_dotenv(BASE_DIR / ".env")
    token = os.getenv("TELEGRAM_TOKEN", "").strip()
    chat_id = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    if not token or not chat_id:
        print("[AVISO] Coletor KaBuM monitor desativado: token/chat_id ausentes.", file=sys.stderr)
        return
    await loop_coletor_kabum(token, chat_id, intervalo=intervalo, timeout=KABUM_TIMEOUT)


async def watchdog_pesquisa_24h(tarefas, reiniciadores=None, intervalo=30):
    """v9.5: verifica a cada 30s se tasks de pesquisa/monitoramento/keep-alive estao vivas."""
    while True:
        try:
            await asyncio.sleep(max(5.0, float(intervalo)))
            for nome, task_ref in list((tarefas or {}).items()):
                try:
                    if task_ref is not None and not task_ref.done():
                        continue
                    if task_ref is not None and task_ref.done() and not task_ref.cancelled():
                        try:
                            exc = task_ref.exception()
                            if exc:
                                print(f"[WATCHDOG 24H] Task {nome} caiu: {exc}", file=sys.stderr)
                        except Exception:
                            pass
                    fabrica = (reiniciadores or {}).get(nome)
                    if fabrica is None:
                        continue
                    tarefas[nome] = asyncio.create_task(fabrica(), name=f"watchdog-24h-{nome}")
                    print(f"[WATCHDOG 24H] Task {nome} reiniciada automaticamente.", file=sys.stderr)
                except Exception as erro_restart:
                    print(f"[WATCHDOG 24H] Falha reiniciando {nome}: {erro_restart}", file=sys.stderr)
        except asyncio.CancelledError:
            raise
        except Exception as erro:
            print(f"[WATCHDOG 24H] Erro no supervisor: {erro}", file=sys.stderr)


async def iniciar_monitoramento_continuo():
    tarefas = {}
    reiniciadores = {
        "pesquisa": lambda: loop_pesquisa_24h_monitor(intervalo=300),
        "keepalive": lambda: loop_keepalive_monitor(intervalo=240),
    }
    tarefas["pesquisa"] = asyncio.create_task(reiniciadores["pesquisa"](), name="pesquisa-24h-monitor")
    tarefas["keepalive"] = asyncio.create_task(reiniciadores["keepalive"](), name="keepalive-24h-monitor")
    tarefas["watchdog"] = asyncio.create_task(
        watchdog_pesquisa_24h(tarefas, reiniciadores=reiniciadores, intervalo=30),
        name="watchdog-pesquisa-24h",
    )
    print(f"[INFO] Monitor {BOT_VERSION} 24h ativo (pesquisa + keep-alive + watchdog 30s; KaBuM direto desligado).")
    await asyncio.gather(*(t for n, t in tarefas.items() if n != "watchdog"))


def main():
    try:
        if "--loop" in sys.argv or os.getenv("MONITOR_24H") == "1":
            try:
                asyncio.run(iniciar_monitoramento_continuo())
                return 0
            except KeyboardInterrupt:
                return 0
        return _executar_ciclo_monitor()
    finally:
        flush_app = getattr(_MOD_DEDUP_UNICO, "_flush_persistencias_pendentes", None)
        if callable(flush_app):
            try:
                flush_app()
            except Exception:
                pass


if __name__ == "__main__":
    sys.exit(main())


# --------------------- NOVAS FONTES DE LOJAS LEVES ---------------------


def _coletar_ofertas_kabum_ofertas_web(timeout=3.5):
    """v10.6: coleta KaBuM! direta DESLIGADA."""
    return []
    ofertas = []
    try:
        sessao = requests.Session()
        sessao.headers.update({
            **CHROME_HEADERS,
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Referer": "https://www.kabum.com.br/",
        })
        limite = min(float(timeout or 3.5), 3.5)
        # Página ofertas
        try:
            r = sessao.get("https://www.kabum.com.br/ofertas", timeout=limite, allow_redirects=True)
            if r.status_code == 200:
                texto = r.text or ""
                for match in re.finditer(
                    r'<[^>]+class="[^"]*product[^"]*"[^>]*>(.*?)</[^>]+>',
                    texto,
                    re.DOTALL | re.IGNORECASE,
                ):
                    bloco = match.group(1)
                    try:
                        titulo_match = re.search(
                            r'<[^>]+class="[^"]*name[^"]*"[^>]*>(.*?)</[^>]+>',
                            bloco,
                            re.IGNORECASE | re.DOTALL,
                        )
                        titulo = str(titulo_match.group(1).strip()) if titulo_match else ""
                        if not titulo or len(titulo) < 6:
                            continue
                        link_match = re.search(r'href="([^"]+)"', bloco)
                        link = str(link_match.group(1)).strip() if link_match else ""
                        if not link:
                            continue
                        link_limpo = resolver_e_limpar_url(link)
                        if not link_limpo:
                            continue
                        preco_match = re.search(r'R\$\s*([0-9.,]+)', bloco)
                        preco = converter_preco_br(preco_match.group(1)) if preco_match else None
                        if preco is None or preco <= 0:
                            continue
                        ofertas.append({
                            "title": titulo,
                            "price": preco,
                            "original_price": preco,
                            "permalink": link_limpo,
                            "source": "KaBuM",
                        })
                    except Exception:
                        continue
        except Exception:
            pass
        # Página Open Box
        try:
            r2 = sessao.get("https://www.kabum.com.br/open-box", timeout=limite, allow_redirects=True)
            if r2.status_code == 200:
                texto2 = r2.text or ""
                for match in re.finditer(
                    r'<[^>]+class="[^"]*product[^"]*"[^>]*>(.*?)</[^>]+>',
                    texto2,
                    re.DOTALL | re.IGNORECASE,
                ):
                    bloco = match.group(1)
                    try:
                        titulo_match = re.search(
                            r'<[^>]+class="[^"]*name[^"]*"[^>]*>(.*?)</[^>]+>',
                            bloco,
                            re.IGNORECASE | re.DOTALL,
                        )
                        titulo = str(titulo_match.group(1).strip()) if titulo_match else ""
                        if not titulo or len(titulo) < 6:
                            continue
                        link_match = re.search(r'href="([^"]+)"', bloco)
                        link = str(link_match.group(1)).strip() if link_match else ""
                        if not link:
                            continue
                        link_limpo = resolver_e_limpar_url(link)
                        if not link_limpo:
                            continue
                        preco_match = re.search(r'R\$\s*([0-9.,]+)', bloco)
                        preco = converter_preco_br(preco_match.group(1)) if preco_match else None
                        if preco is None or preco <= 0:
                            continue
                        ofertas.append({
                            "title": titulo,
                            "price": preco,
                            "original_price": preco,
                            "permalink": link_limpo,
                            "source": "KaBuM-OpenBox",
                        })
                    except Exception:
                        continue
        except Exception:
            pass
    except Exception:
        pass
    finally:
        try:
            sessao.close()
        except Exception:
            pass
    return ofertas


def coletar_ofertas_pichau(timeout=3.5):
    """Coleta leve de promoções relâmpago do Pichau."""
    ofertas = []
    try:
        sessao = requests.Session()
        sessao.headers.update({
            **CHROME_HEADERS,
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Referer": "https://pichau.com.br/",
        })
        limite = min(float(timeout or 3.5), 3.5)
        try:
            r = sessao.get("https://pichau.com.br/promocao", timeout=limite, allow_redirects=True)
            if r.status_code == 200:
                texto = r.text or ""
                for match in re.finditer(
                    r'<[^>]+class="[^"]*product[^"]*"[^>]*>(.*?)</[^>]+>',
                    texto,
                    re.DOTALL | re.IGNORECASE,
                ):
                    bloco = match.group(1)
                    try:
                        titulo_match = re.search(
                            r'<[^>]+class="[^"]*name[^"]*"[^>]*>(.*?)</[^>]+>',
                            bloco,
                            re.IGNORECASE | re.DOTALL,
                        )
                        titulo = str(titulo_match.group(1).strip()) if titulo_match else ""
                        if not titulo or len(titulo) < 6:
                            continue
                        link_match = re.search(r'href="([^"]+)"', bloco)
                        link = str(link_match.group(1)).strip() if link_match else ""
                        if not link:
                            continue
                        link_limpo = resolver_e_limpar_url(link)
                        if not link_limpo:
                            continue
                        preco_match = re.search(r'R\$\s*([0-9.,]+)', bloco)
                        preco = converter_preco_br(preco_match.group(1)) if preco_match else None
                        if preco is None or preco <= 0:
                            continue
                        ofertas.append({
                            "title": titulo,
                            "price": preco,
                            "original_price": preco,
                            "permalink": link_limpo,
                            "source": "Pichau",
                        })
                    except Exception:
                        continue
        except Exception as e:
            print(f"[AVISO] Pichau coleta: {e}", file=sys.stderr)
    except Exception:
        pass
    finally:
        try:
            sessao.close()
        except Exception:
            pass
    return ofertas


def coletar_ofertas_terabyte(timeout=3.5):
    """Coleta leve de promoções da Terabyte."""
    ofertas = []
    try:
        sessao = requests.Session()
        sessao.headers.update({
            **CHROME_HEADERS,
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Referer": "https://www.terabyteshop.com.br/",
        })
        limite = min(float(timeout or 3.5), 3.5)
        try:
            r = sessao.get("https://www.terabyteshop.com.br/promocao", timeout=limite, allow_redirects=True)
            if r.status_code == 200:
                texto = r.text or ""
                for match in re.finditer(
                    r'<[^>]+class="[^"]*product[^"]*"[^>]*>(.*?)</[^>]+>',
                    texto,
                    re.DOTALL | re.IGNORECASE,
                ):
                    bloco = match.group(1)
                    try:
                        titulo_match = re.search(
                            r'<[^>]+class="[^"]*name[^"]*"[^>]*>(.*?)</[^>]+>',
                            bloco,
                            re.IGNORECASE | re.DOTALL,
                        )
                        titulo = str(titulo_match.group(1).strip()) if titulo_match else ""
                        if not titulo or len(titulo) < 6:
                            continue
                        link_match = re.search(r'href="([^"]+)"', bloco)
                        link = str(link_match.group(1)).strip() if link_match else ""
                        if not link:
                            continue
                        link_limpo = resolver_e_limpar_url(link)
                        if not link_limpo:
                            continue
                        preco_match = re.search(r'R\$\s*([0-9.,]+)', bloco)
                        preco = converter_preco_br(preco_match.group(1)) if preco_match else None
                        if preco is None or preco <= 0:
                            continue
                        ofertas.append({
                            "title": titulo,
                            "price": preco,
                            "original_price": preco,
                            "permalink": link_limpo,
                            "source": "Terabyte",
                        })
                    except Exception:
                        continue
        except Exception as e:
            print(f"[AVISO] Terabyte coleta: {e}", file=sys.stderr)
    except Exception:
        pass
    finally:
        try:
            sessao.close()
        except Exception:
            pass
    return ofertas


def coletar_ofertas_casas_bahia(timeout=3.5):
    """Coleta leve de eletrodomésticos da Casas Bahia."""
    ofertas = []
    try:
        sessao = requests.Session()
        sessao.headers.update({
            **CHROME_HEADERS,
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Referer": "https://www.casasbahia.com.br/",
        })
        limite = min(float(timeout or 3.5), 3.5)
        try:
            r = sessao.get("https://www.casasbahia.com.br/promocoes", timeout=limite, allow_redirects=True)
            if r.status_code == 200:
                texto = r.text or ""
                for match in re.finditer(
                    r'<[^>]+class="[^"]*product[^"]*"[^>]*>(.*?)</[^>]+>',
                    texto,
                    re.DOTALL | re.IGNORECASE,
                ):
                    bloco = match.group(1)
                    try:
                        titulo_match = re.search(
                            r'<[^>]+class="[^"]*name[^"]*"[^>]*>(.*?)</[^>]+>',
                            bloco,
                            re.IGNORECASE | re.DOTALL,
                        )
                        titulo = str(titulo_match.group(1).strip()) if titulo_match else ""
                        if not titulo or len(titulo) < 6:
                            continue
                        link_match = re.search(r'href="([^"]+)"', bloco)
                        link = str(link_match.group(1)).strip() if link_match else ""
                        if not link:
                            continue
                        link_limpo = resolver_e_limpar_url(link)
                        if not link_limpo:
                            continue
                        preco_match = re.search(r'R\$\s*([0-9.,]+)', bloco)
                        preco = converter_preco_br(preco_match.group(1)) if preco_match else None
                        if preco is None or preco <= 0:
                            continue
                        ofertas.append({
                            "title": titulo,
                            "price": preco,
                            "original_price": preco,
                            "permalink": link_limpo,
                            "source": "Casas Bahia",
                        })
                    except Exception:
                        continue
        except Exception as e:
            print(f"[AVISO] Casas Bahia coleta: {e}", file=sys.stderr)
    except Exception:
        pass
    finally:
        try:
            sessao.close()
        except Exception:
            pass
    return ofertas


def coletar_ofertas_ponto(timeout=3.5):
    """Coleta leve de eletrodomésticos da Ponto."""
    ofertas = []
    try:
        sessao = requests.Session()
        sessao.headers.update({
            **CHROME_HEADERS,
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Referer": "https://www.pontofrio.com.br/",
        })
        limite = min(float(timeout or 3.5), 3.5)
        try:
            r = sessao.get("https://www.pontofrio.com.br/promocoes", timeout=limite, allow_redirects=True)
            if r.status_code == 200:
                texto = r.text or ""
                for match in re.finditer(
                    r'<[^>]+class="[^"]*product[^"]*"[^>]*>(.*?)</[^>]+>',
                    texto,
                    re.DOTALL | re.IGNORECASE,
                ):
                    bloco = match.group(1)
                    try:
                        titulo_match = re.search(
                            r'<[^>]+class="[^"]*name[^"]*"[^>]*>(.*?)</[^>]+>',
                            bloco,
                            re.IGNORECASE | re.DOTALL,
                        )
                        titulo = str(titulo_match.group(1).strip()) if titulo_match else ""
                        if not titulo or len(titulo) < 6:
                            continue
                        link_match = re.search(r'href="([^"]+)"', bloco)
                        link = str(link_match.group(1)).strip() if link_match else ""
                        if not link:
                            continue
                        link_limpo = resolver_e_limpar_url(link)
                        if not link_limpo:
                            continue
                        preco_match = re.search(r'R\$\s*([0-9.,]+)', bloco)
                        preco = converter_preco_br(preco_match.group(1)) if preco_match else None
                        if preco is None or preco <= 0:
                            continue
                        ofertas.append({
                            "title": titulo,
                            "price": preco,
                            "original_price": preco,
                            "permalink": link_limpo,
                            "source": "Ponto",
                        })
                    except Exception:
                        continue
        except Exception as e:
            print(f"[AVISO] Ponto coleta: {e}", file=sys.stderr)
    except Exception:
        pass
    finally:
        try:
            sessao.close()
        except Exception:
            pass
    return ofertas


def coletar_ofertas_extra(timeout=3.5):
    """Coleta leve de eletrodomésticos da Extra."""
    ofertas = []
    try:
        sessao = requests.Session()
        sessao.headers.update({
            **CHROME_HEADERS,
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Referer": "https://www.extra.com.br/",
        })
        limite = min(float(timeout or 3.5), 3.5)
        try:
            r = sessao.get("https://www.extra.com.br/promocoes", timeout=limite, allow_redirects=True)
            if r.status_code == 200:
                texto = r.text or ""
                for match in re.finditer(
                    r'<[^>]+class="[^"]*product[^"]*"[^>]*>(.*?)</[^>]+>',
                    texto,
                    re.DOTALL | re.IGNORECASE,
                ):
                    bloco = match.group(1)
                    try:
                        titulo_match = re.search(
                            r'<[^>]+class="[^"]*name[^"]*"[^>]*>(.*?)</[^>]+>',
                            bloco,
                            re.IGNORECASE | re.DOTALL,
                        )
                        titulo = str(titulo_match.group(1).strip()) if titulo_match else ""
                        if not titulo or len(titulo) < 6:
                            continue
                        link_match = re.search(r'href="([^"]+)"', bloco)
                        link = str(link_match.group(1)).strip() if link_match else ""
                        if not link:
                            continue
                        link_limpo = resolver_e_limpar_url(link)
                        if not link_limpo:
                            continue
                        preco_match = re.search(r'R\$\s*([0-9.,]+)', bloco)
                        preco = converter_preco_br(preco_match.group(1)) if preco_match else None
                        if preco is None or preco <= 0:
                            continue
                        ofertas.append({
                            "title": titulo,
                            "price": preco,
                            "original_price": preco,
                            "permalink": link_limpo,
                            "source": "Extra",
                        })
                    except Exception:
                        continue
        except Exception as e:
            print(f"[AVISO] Extra coleta: {e}", file=sys.stderr)
    except Exception:
        pass
    finally:
        try:
            sessao.close()
        except Exception:
            pass
    return ofertas


def coletar_ofertas_fast_shop(timeout=3.5):
    """Coleta leve de eletrodomésticos da Fast Shop."""
    ofertas = []
    try:
        sessao = requests.Session()
        sessao.headers.update({
            **CHROME_HEADERS,
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Referer": "https://www.fastshop.com.br/",
        })
        limite = min(float(timeout or 3.5), 3.5)
        try:
            r = sessao.get("https://www.fastshop.com.br/promocoes", timeout=limite, allow_redirects=True)
            if r.status_code == 200:
                texto = r.text or ""
                for match in re.finditer(
                    r'<[^>]+class="[^"]*product[^"]*"[^>]*>(.*?)</[^>]+>',
                    texto,
                    re.DOTALL | re.IGNORECASE,
                ):
                    bloco = match.group(1)
                    try:
                        titulo_match = re.search(
                            r'<[^>]+class="[^"]*name[^"]*"[^>]*>(.*?)</[^>]+>',
                            bloco,
                            re.IGNORECASE | re.DOTALL,
                        )
                        titulo = str(titulo_match.group(1).strip()) if titulo_match else ""
                        if not titulo or len(titulo) < 6:
                            continue
                        link_match = re.search(r'href="([^"]+)"', bloco)
                        link = str(link_match.group(1)).strip() if link_match else ""
                        if not link:
                            continue
                        link_limpo = resolver_e_limpar_url(link)
                        if not link_limpo:
                            continue
                        preco_match = re.search(r'R\$\s*([0-9.,]+)', bloco)
                        preco = converter_preco_br(preco_match.group(1)) if preco_match else None
                        if preco is None or preco <= 0:
                            continue
                        ofertas.append({
                            "title": titulo,
                            "price": preco,
                            "original_price": preco,
                            "permalink": link_limpo,
                            "source": "Fast Shop",
                        })
                    except Exception:
                        continue
        except Exception as e:
            print(f"[AVISO] Fast Shop coleta: {e}", file=sys.stderr)
    except Exception:
        pass
    finally:
        try:
            sessao.close()
        except Exception:
            pass
    return ofertas


def coletar_ofertas_nike(timeout=3.5):
    """Coleta leve de tênis e roupas da Nike."""
    ofertas = []
    try:
        sessao = requests.Session()
        sessao.headers.update({
            **CHROME_HEADERS,
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Referer": "https://www.nike.com.br/",
        })
        limite = min(float(timeout or 3.5), 3.5)
        try:
            r = sessao.get("https://www.nike.com.br/launch", timeout=limite, allow_redirects=True)
            if r.status_code == 200:
                texto = r.text or ""
                for match in re.finditer(
                    r'<[^>]+class="[^"]*product[^"]*"[^>]*>(.*?)</[^>]+>',
                    texto,
                    re.DOTALL | re.IGNORECASE,
                ):
                    bloco = match.group(1)
                    try:
                        titulo_match = re.search(
                            r'<[^>]+class="[^"]*title[^"]*"[^>]*>(.*?)</[^>]+>',
                            bloco,
                            re.IGNORECASE | re.DOTALL,
                        )
                        titulo = str(titulo_match.group(1).strip()) if titulo_match else ""
                        if not titulo or len(titulo) < 6:
                            continue
                        link_match = re.search(r'href="([^"]+)"', bloco)
                        link = str(link_match.group(1)).strip() if link_match else ""
                        if not link:
                            continue
                        link_limpo = resolver_e_limpar_url(link)
                        if not link_limpo:
                            continue
                        preco_match = re.search(r'R\$\s*([0-9.,]+)', bloco)
                        preco = converter_preco_br(preco_match.group(1)) if preco_match else None
                        if preco is None or preco <= 0:
                            continue
                        ofertas.append({
                            "title": titulo,
                            "price": preco,
                            "original_price": preco,
                            "permalink": link_limpo,
                            "source": "Nike",
                        })
                    except Exception:
                        continue
        except Exception as e:
            print(f"[AVISO] Nike coleta: {e}", file=sys.stderr)
    except Exception:
        pass
    finally:
        try:
            sessao.close()
        except Exception:
            pass
    return ofertas


def coletar_ofertas_adidas(timeout=3.5):
    """Coleta leve de tênis e roupas da Adidas."""
    ofertas = []
    try:
        sessao = requests.Session()
        sessao.headers.update({
            **CHROME_HEADERS,
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Referer": "https://www.adidas.com.br/",
        })
        limite = min(float(timeout or 3.5), 3.5)
        try:
            r = sessao.get("https://www.adidas.com.br/promocao", timeout=limite, allow_redirects=True)
            if r.status_code == 200:
                texto = r.text or ""
                for match in re.finditer(
                    r'<[^>]+class="[^"]*product[^"]*"[^>]*>(.*?)</[^>]+>',
                    texto,
                    re.DOTALL | re.IGNORECASE,
                ):
                    bloco = match.group(1)
                    try:
                        titulo_match = re.search(
                            r'<[^>]+class="[^"]*name[^"]*"[^>]*>(.*?)</[^>]+>',
                            bloco,
                            re.IGNORECASE | re.DOTALL,
                        )
                        titulo = str(titulo_match.group(1).strip()) if titulo_match else ""
                        if not titulo or len(titulo) < 6:
                            continue
                        link_match = re.search(r'href="([^"]+)"', bloco)
                        link = str(link_match.group(1)).strip() if link_match else ""
                        if not link:
                            continue
                        link_limpo = resolver_e_limpar_url(link)
                        if not link_limpo:
                            continue
                        preco_match = re.search(r'R\$\s*([0-9.,]+)', bloco)
                        preco = converter_preco_br(preco_match.group(1)) if preco_match else None
                        if preco is None or preco <= 0:
                            continue
                        ofertas.append({
                            "title": titulo,
                            "price": preco,
                            "original_price": preco,
                            "permalink": link_limpo,
                            "source": "Adidas",
                        })
                    except Exception:
                        continue
        except Exception as e:
            print(f"[AVISO] Adidas coleta: {e}", file=sys.stderr)
    except Exception:
        pass
    finally:
        try:
            sessao.close()
        except Exception:
            pass
    return ofertas


def coletar_ofertas_netshoes(timeout=3.5):
    """Coleta leve de tênis e esportes da Netshoes."""
    ofertas = []
    try:
        sessao = requests.Session()
        sessao.headers.update({
            **CHROME_HEADERS,
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Referer": "https://www.netshoes.com.br/",
        })
        limite = min(float(timeout or 3.5), 3.5)
        try:
            r = sessao.get("https://www.netshoes.com.br/promocao", timeout=limite, allow_redirects=True)
            if r.status_code == 200:
                texto = r.text or ""
                for match in re.finditer(
                    r'<[^>]+class="[^"]*product[^"]*"[^>]*>(.*?)</[^>]+>',
                    texto,
                    re.DOTALL | re.IGNORECASE,
                ):
                    bloco = match.group(1)
                    try:
                        titulo_match = re.search(
                            r'<[^>]+class="[^"]*name[^"]*"[^>]*>(.*?)</[^>]+>',
                            bloco,
                            re.IGNORECASE | re.DOTALL,
                        )
                        titulo = str(titulo_match.group(1).strip()) if titulo_match else ""
                        if not titulo or len(titulo) < 6:
                            continue
                        link_match = re.search(r'href="([^"]+)"', bloco)
                        link = str(link_match.group(1)).strip() if link_match else ""
                        if not link:
                            continue
                        link_limpo = resolver_e_limpar_url(link)
                        if not link_limpo:
                            continue
                        preco_match = re.search(r'R\$\s*([0-9.,]+)', bloco)
                        preco = converter_preco_br(preco_match.group(1)) if preco_match else None
                        if preco is None or preco <= 0:
                            continue
                        ofertas.append({
                            "title": titulo,
                            "price": preco,
                            "original_price": preco,
                            "permalink": link_limpo,
                            "source": "Netshoes",
                        })
                    except Exception:
                        continue
        except Exception as e:
            print(f"[AVISO] Netshoes coleta: {e}", file=sys.stderr)
    except Exception:
        pass
    finally:
        try:
            sessao.close()
        except Exception:
            pass
    return ofertas


def coletar_ofertas_centauro(timeout=3.5):
    """Coleta leve de tênis e esportes da Centauro."""
    ofertas = []
    try:
        sessao = requests.Session()
        sessao.headers.update({
            **CHROME_HEADERS,
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Referer": "https://www.centauro.com.br/",
        })
        limite = min(float(timeout or 3.5), 3.5)
        try:
            r = sessao.get("https://www.centauro.com.br/promocao", timeout=limite, allow_redirects=True)
            if r.status_code == 200:
                texto = r.text or ""
                for match in re.finditer(
                    r'<[^>]+class="[^"]*product[^"]*"[^>]*>(.*?)</[^>]+>',
                    texto,
                    re.DOTALL | re.IGNORECASE,
                ):
                    bloco = match.group(1)
                    try:
                        titulo_match = re.search(
                            r'<[^>]+class="[^"]*name[^"]*"[^>]*>(.*?)</[^>]+>',
                            bloco,
                            re.IGNORECASE | re.DOTALL,
                        )
                        titulo = str(titulo_match.group(1).strip()) if titulo_match else ""
                        if not titulo or len(titulo) < 6:
                            continue
                        link_match = re.search(r'href="([^"]+)"', bloco)
                        link = str(link_match.group(1)).strip() if link_match else ""
                        if not link:
                            continue
                        link_limpo = resolver_e_limpar_url(link)
                        if not link_limpo:
                            continue
                        preco_match = re.search(r'R\$\s*([0-9.,]+)', bloco)
                        preco = converter_preco_br(preco_match.group(1)) if preco_match else None
                        if preco is None or preco <= 0:
                            continue
                        ofertas.append({
                            "title": titulo,
                            "price": preco,
                            "original_price": preco,
                            "permalink": link_limpo,
                            "source": "Centauro",
                        })
                    except Exception:
                        continue
        except Exception as e:
            print(f"[AVISO] Centauro coleta: {e}", file=sys.stderr)
    except Exception:
        pass
    finally:
        try:
            sessao.close()
        except Exception:
            pass
    return ofertas


def _monitorar_kabum_ofertas(token, chat_id, config, alertados, limite_alertas):
    """v10.6: monitoramento KaBuM! direto DESLIGADO."""
    return 0
    ofertas = _coletar_ofertas_kabum_ofertas_web(timeout=3.5)
    total = 0
    for oferta in ofertas:
        if total >= limite_alertas:
            break
        chave = f"kabum_web:{oferta.get('title')[:60]}"
        if chave in alertados:
            continue
        item = {
            "id": f"kabum_web:{hash(oferta.get('permalink'))}",
            "title": oferta.get("title"),
            "store": "KaBuM",
            "price": oferta.get("price"),
            "original_price": oferta.get("original_price"),
            "permalink": oferta.get("permalink"),
        }
        item = aceitar_oferta(item)
        if item is None or ja_alertado(item, alertados):
            continue
        bloq_rapido, motivo_rapido = _filtro_rapido_item_mon(item, chat_id)
        if bloq_rapido:
            continue
        imagem = resolver_imagem(item)
        if not imagem:
            continue
        mensagem = montar_mensagem_generica(item, item.get("desconto_real"), "KaBuM")
        if not mensagem:
            continue
        if not enviar_oferta_alertada(token, chat_id, item, mensagem, imagem, alertados):
            continue
        total += 1
    return total


def _monitorar_pichau(token, chat_id, config, alertados, limite_alertas):
    """Monitoramento de promoções Pichau."""
    ofertas = coletar_ofertas_pichau(timeout=3.5)
    total = 0
    for oferta in ofertas:
        if total >= limite_alertas:
            break
        chave = f"pichau:{oferta.get('title')[:60]}"
        if chave in alertados:
            continue
        item = {
            "id": f"pichau:{hash(oferta.get('permalink'))}",
            "title": oferta.get("title"),
            "store": "Pichau",
            "price": oferta.get("price"),
            "original_price": oferta.get("original_price"),
            "permalink": oferta.get("permalink"),
        }
        item = aceitar_oferta(item)
        if item is None or ja_alertado(item, alertados):
            continue
        bloq_rapido, motivo_rapido = _filtro_rapido_item_mon(item, chat_id)
        if bloq_rapido:
            continue
        imagem = resolver_imagem(item)
        if not imagem:
            continue
        mensagem = montar_mensagem_generica(item, item.get("desconto_real"), "Pichau")
        if not mensagem:
            continue
        if not enviar_oferta_alertada(token, chat_id, item, mensagem, imagem, alertados):
            continue
        total += 1
    return total


def _monitorar_terabyte(token, chat_id, config, alertados, limite_alertas):
    """Monitoramento de promoções Terabyte."""
    ofertas = coletar_ofertas_terabyte(timeout=3.5)
    total = 0
    for oferta in ofertas:
        if total >= limite_alertas:
            break
        chave = f"terabyte:{oferta.get('title')[:60]}"
        if chave in alertados:
            continue
        item = {
            "id": f"terabyte:{hash(oferta.get('permalink'))}",
            "title": oferta.get("title"),
            "store": "Terabyte",
            "price": oferta.get("price"),
            "original_price": oferta.get("original_price"),
            "permalink": oferta.get("permalink"),
        }
        item = aceitar_oferta(item)
        if item is None or ja_alertado(item, alertados):
            continue
        bloq_rapido, motivo_rapido = _filtro_rapido_item_mon(item, chat_id)
        if bloq_rapido:
            continue
        imagem = resolver_imagem(item)
        if not imagem:
            continue
        mensagem = montar_mensagem_generica(item, item.get("desconto_real"), "Terabyte")
        if not mensagem:
            continue
        if not enviar_oferta_alertada(token, chat_id, item, mensagem, imagem, alertados):
            continue
        total += 1
    return total


def _monitorar_casas_bahia(token, chat_id, config, alertados, limite_alertas):
    """Monitoramento de eletrodomésticos Casas Bahia."""
    ofertas = coletar_ofertas_casas_bahia(timeout=3.5)
    total = 0
    for oferta in ofertas:
        if total >= limite_alertas:
            break
        chave = f"casas_bahia:{oferta.get('title')[:60]}"
        if chave in alertados:
            continue
        item = {
            "id": f"casas_bahia:{hash(oferta.get('permalink'))}",
            "title": oferta.get("title"),
            "store": "Casas Bahia",
            "price": oferta.get("price"),
            "original_price": oferta.get("original_price"),
            "permalink": oferta.get("permalink"),
        }
        item = aceitar_oferta(item)
        if item is None or ja_alertado(item, alertados):
            continue
        bloq_rapido, motivo_rapido = _filtro_rapido_item_mon(item, chat_id)
        if bloq_rapido:
            continue
        imagem = resolver_imagem(item)
        if not imagem:
            continue
        mensagem = montar_mensagem_generica(item, item.get("desconto_real"), "Casas Bahia")
        if not mensagem:
            continue
        if not enviar_oferta_alertada(token, chat_id, item, mensagem, imagem, alertados):
            continue
        total += 1
    return total


def _monitorar_ponto(token, chat_id, config, alertados, limite_alertas):
    """Monitoramento de eletrodomésticos Ponto."""
    ofertas = coletar_ofertas_ponto(timeout=3.5)
    total = 0
    for oferta in ofertas:
        if total >= limite_alertas:
            break
        chave = f"ponto:{oferta.get('title')[:60]}"
        if chave in alertados:
            continue
        item = {
            "id": f"ponto:{hash(oferta.get('permalink'))}",
            "title": oferta.get("title"),
            "store": "Ponto",
            "price": oferta.get("price"),
            "original_price": oferta.get("original_price"),
            "permalink": oferta.get("permalink"),
        }
        item = aceitar_oferta(item)
        if item is None or ja_alertado(item, alertados):
            continue
        bloq_rapido, motivo_rapido = _filtro_rapido_item_mon(item, chat_id)
        if bloq_rapido:
            continue
        imagem = resolver_imagem(item)
        if not imagem:
            continue
        mensagem = montar_mensagem_generica(item, item.get("desconto_real"), "Ponto")
        if not mensagem:
            continue
        if not enviar_oferta_alertada(token, chat_id, item, mensagem, imagem, alertados):
            continue
        total += 1
    return total


def _monitorar_extra(token, chat_id, config, alertados, limite_alertas):
    """Monitoramento de eletrodomésticos Extra."""
    ofertas = coletar_ofertas_extra(timeout=3.5)
    total = 0
    for oferta in ofertas:
        if total >= limite_alertas:
            break
        chave = f"extra:{oferta.get('title')[:60]}"
        if chave in alertados:
            continue
        item = {
            "id": f"extra:{hash(oferta.get('permalink'))}",
            "title": oferta.get("title"),
            "store": "Extra",
            "price": oferta.get("price"),
            "original_price": oferta.get("original_price"),
            "permalink": oferta.get("permalink"),
        }
        item = aceitar_oferta(item)
        if item is None or ja_alertado(item, alertados):
            continue
        bloq_rapido, motivo_rapido = _filtro_rapido_item_mon(item, chat_id)
        if bloq_rapido:
            continue
        imagem = resolver_imagem(item)
        if not imagem:
            continue
        mensagem = montar_mensagem_generica(item, item.get("desconto_real"), "Extra")
        if not mensagem:
            continue
        if not enviar_oferta_alertada(token, chat_id, item, mensagem, imagem, alertados):
            continue
        total += 1
    return total


def _monitorar_fast_shop(token, chat_id, config, alertados, limite_alertas):
    """Monitoramento de eletrodomésticos Fast Shop."""
    ofertas = coletar_ofertas_fast_shop(timeout=3.5)
    total = 0
    for oferta in ofertas:
        if total >= limite_alertas:
            break
        chave = f"fast_shop:{oferta.get('title')[:60]}"
        if chave in alertados:
            continue
        item = {
            "id": f"fast_shop:{hash(oferta.get('permalink'))}",
            "title": oferta.get("title"),
            "store": "Fast Shop",
            "price": oferta.get("price"),
            "original_price": oferta.get("original_price"),
            "permalink": oferta.get("permalink"),
        }
        item = aceitar_oferta(item)
        if item is None or ja_alertado(item, alertados):
            continue
        bloq_rapido, motivo_rapido = _filtro_rapido_item_mon(item, chat_id)
        if bloq_rapido:
            continue
        imagem = resolver_imagem(item)
        if not imagem:
            continue
        mensagem = montar_mensagem_generica(item, item.get("desconto_real"), "Fast Shop")
        if not mensagem:
            continue
        if not enviar_oferta_alertada(token, chat_id, item, mensagem, imagem, alertados):
            continue
        total += 1
    return total


def _monitorar_nike(token, chat_id, config, alertados, limite_alertas):
    """Monitoramento de Nike."""
    ofertas = coletar_ofertas_nike(timeout=3.5)
    total = 0
    for oferta in ofertas:
        if total >= limite_alertas:
            break
        chave = f"nike:{oferta.get('title')[:60]}"
        if chave in alertados:
            continue
        item = {
            "id": f"nike:{hash(oferta.get('permalink'))}",
            "title": oferta.get("title"),
            "store": "Nike",
            "price": oferta.get("price"),
            "original_price": oferta.get("original_price"),
            "permalink": oferta.get("permalink"),
        }
        item = aceitar_oferta(item)
        if item is None or ja_alertado(item, alertados):
            continue
        bloq_rapido, motivo_rapido = _filtro_rapido_item_mon(item, chat_id)
        if bloq_rapido:
            continue
        imagem = resolver_imagem(item)
        if not imagem:
            continue
        mensagem = montar_mensagem_generica(item, item.get("desconto_real"), "Nike")
        if not mensagem:
            continue
        if not enviar_oferta_alertada(token, chat_id, item, mensagem, imagem, alertados):
            continue
        total += 1
    return total


def _monitorar_adidas(token, chat_id, config, alertados, limite_alertas):
    """Monitoramento de Adidas."""
    ofertas = coletar_ofertas_adidas(timeout=3.5)
    total = 0
    for oferta in ofertas:
        if total >= limite_alertas:
            break
        chave = f"adidas:{oferta.get('title')[:60]}"
        if chave in alertados:
            continue
        item = {
            "id": f"adidas:{hash(oferta.get('permalink'))}",
            "title": oferta.get("title"),
            "store": "Adidas",
            "price": oferta.get("price"),
            "original_price": oferta.get("original_price"),
            "permalink": oferta.get("permalink"),
        }
        item = aceitar_oferta(item)
        if item is None or ja_alertado(item, alertados):
            continue
        bloq_rapido, motivo_rapido = _filtro_rapido_item_mon(item, chat_id)
        if bloq_rapido:
            continue
        imagem = resolver_imagem(item)
        if not imagem:
            continue
        mensagem = montar_mensagem_generica(item, item.get("desconto_real"), "Adidas")
        if not mensagem:
            continue
        if not enviar_oferta_alertada(token, chat_id, item, mensagem, imagem, alertados):
            continue
        total += 1
    return total


def _monitorar_netshoes(token, chat_id, config, alertados, limite_alertas):
    """Monitoramento de Netshoes."""
    ofertas = coletar_ofertas_netshoes(timeout=3.5)
    total = 0
    for oferta in ofertas:
        if total >= limite_alertas:
            break
        chave = f"netshoes:{oferta.get('title')[:60]}"
        if chave in alertados:
            continue
        item = {
            "id": f"netshoes:{hash(oferta.get('permalink'))}",
            "title": oferta.get("title"),
            "store": "Netshoes",
            "price": oferta.get("price"),
            "original_price": oferta.get("original_price"),
            "permalink": oferta.get("permalink"),
        }
        item = aceitar_oferta(item)
        if item is None or ja_alertado(item, alertados):
            continue
        bloq_rapido, motivo_rapido = _filtro_rapido_item_mon(item, chat_id)
        if bloq_rapido:
            continue
        imagem = resolver_imagem(item)
        if not imagem:
            continue
        mensagem = montar_mensagem_generica(item, item.get("desconto_real"), "Netshoes")
        if not mensagem:
            continue
        if not enviar_oferta_alertada(token, chat_id, item, mensagem, imagem, alertados):
            continue
        total += 1
    return total


def _monitorar_centauro(token, chat_id, config, alertados, limite_alertas):
    """Monitoramento de Centauro."""
    ofertas = coletar_ofertas_centauro(timeout=3.5)
    total = 0
    for oferta in ofertas:
        if total >= limite_alertas:
            break
        chave = f"centauro:{oferta.get('title')[:60]}"
        if chave in alertados:
            continue
        item = {
            "id": f"centauro:{hash(oferta.get('permalink'))}",
            "title": oferta.get("title"),
            "store": "Centauro",
            "price": oferta.get("price"),
            "original_price": oferta.get("original_price"),
            "permalink": oferta.get("permalink"),
        }
        item = aceitar_oferta(item)
        if item is None or ja_alertado(item, alertados):
            continue
        bloq_rapido, motivo_rapido = _filtro_rapido_item_mon(item, chat_id)
        if bloq_rapido:
            continue
        imagem = resolver_imagem(item)
        if not imagem:
            continue
        mensagem = montar_mensagem_generica(item, item.get("desconto_real"), "Centauro")
        if not mensagem:
            continue
        if not enviar_oferta_alertada(token, chat_id, item, mensagem, imagem, alertados):
            continue
        total += 1
    return total


