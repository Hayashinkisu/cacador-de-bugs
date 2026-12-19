import html
import json
import os
import re
import sys
import time
import unicodedata
from datetime import datetime, timezone, timedelta
from pathlib import Path
from urllib.parse import urlparse

import requests
from httpx import AsyncClient
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent
CONFIG_PATH = BASE_DIR / "config.json"
ALERTADOS_PATH = BASE_DIR / "alertados.json"
SENT_CATALOG_PATH = BASE_DIR / "sent_catalog.json"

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

BR_TZ = timezone(timedelta(hours=-3))

TELEGRAM_CANAIS_PADRAO = [
    "leedpromocoes",
    "promotopzeratododia",
    "ofertaperfeita",
    "pelandobr",
    "economister",
    "@economister",
]
TELEGRAM_PUBLICO_URL = "https://t.me/s/{canal}"

TELEGRAM_SESSION = AsyncClient(follow_redirects=True, timeout=6.0)
TIMEOUT = 6.0
PAGINA_TIMEOUT = 10.0

LOCK = asyncio.Lock()

CONFIG_FONTES = ["promobit", "pelando", "reefapi", "telegram"]

PALAVRAS_BUG = re.compile(
    r"\b(?:bug|erro|relampago|imperdivel|menor preco)\b"
)
DESCONTO_GERAL_MINIMO = 60.0
DESCONTO_PRIORIDADE_NOTEBOOK = 50.0
ECONOMIA_PRIORIDADE_NOTEBOOK = 1500.0

TIMEOUT = 45
PAUSA_TELEGRAM = 0.3
PAGINA_TIMEOUT = 6
PROMOBIT_LINK_TIMEOUT = 4

PADROES_CONFIG = {
    "desconto_minimo_percentual": 65.0,
    "preco_original_minimo": 250.0,
    "preco_minimo_seguranca": 40.0,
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
)
TERMOS_AUDIO = ("headset", "headphone")
PADRAO_FONE = re.compile(r"\bfones?\b")
PADRAO_MOUSE = re.compile(r"\bmouses?\b")
PADRAO_MOUSEPAD = re.compile(r"\bmouses?\s*-?\s*pads?\b")
TERMOS_CONTROLE = ("controle", "joystick", "gamepad")
EXCECOES_CONTROLE = ("controle remoto", "ar condicionado", "tv")
TERMOS_PLACA_MAE = ("placa mae", "placa-mae", "motherboard")
TERMOS_RAM = ("memoria ram", "ddr4", "ddr5", "dimm")
TERMOS_RAM_NOTEBOOK = ("notebook", "laptop", "sodimm")
TERMOS_PECA_PC = (
    "placa de video",
    "placa de vÃ­deo",
    "rtx",
    "gtx",
    "rx ",
    "radeon",
    "geforce",
    "gabinete",
    "monitor",
)
LIMITE_TECLADO = 50.0
LIMITE_RELOGIO = 100.0
LIMITE_AUDIO = 50.0
LIMITE_MOUSE = 50.0
LIMITE_RAM_DESKTOP = 50.0
LIMITE_PECA_PC = 50.0
LIMITE_CONTROLE = 20.0
LIMITE_PLACA_MAE = 30.0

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
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/124.0 Safari/537.36"
        ),
        "Accept": "text/html,application/xhtml+xml",
        "Accept-Language": "pt-BR,pt;q=0.9",
    }
)

PAGE_SESSION = requests.Session()
PAGE_SESSION.headers.update(
    {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/124.0 Safari/537.36"
        ),
        "Accept": "text/html,application/xhtml+xml",
        "Accept-Language": "pt-BR,pt;q=0.9",
    }
)

PELANDO_SESSION = requests.Session()
PELANDO_SESSION.headers.update(
    {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/124.0 Safari/537.36"
        ),
        "Accept": "application/json",
        "Accept-Language": "pt-BR,pt;q=0.9",
    }
)

TELEGRAM_PUBLICO_SESSION = requests.Session()
TELEGRAM_PUBLICO_SESSION.headers.update(
    {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/124.0 Safari/537.36"
        ),
        "Accept": "text/html,application/xhtml+xml",
        "Accept-Language": "pt-BR,pt;q=0.9",
    }
)


def normalizar(texto):
    texto = unicodedata.normalize("NFKD", str(texto or ""))
    return "".join(c for c in texto if not unicodedata.combining(c)).lower()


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
        return "NÃ£o informado"
    texto = f"{numero:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")
    return f"R$ {texto}"


def carregar_json(caminho, padrao):
    if not caminho.exists():
        return padrao
    try:
        with caminho.open("r", encoding="utf-8") as arquivo:
            return json.load(arquivo)
    except (OSError, json.JSONDecodeError) as erro:
        print(f"[AVISO] NÃ£o foi possÃ­vel ler {caminho.name}: {erro}", file=sys.stderr)
        return padrao


def carregar_config():
    dados = carregar_json(CONFIG_PATH, {})
    if not isinstance(dados, dict):
        raise ValueError("config.json deve conter um objeto com as categorias")

    categorias_brutas = dados.get("categorias")
    if not isinstance(categorias_brutas, list):
        raise ValueError("config.json deve conter uma lista em 'categorias'")

    categorias = []
    for item in categorias_brutas:
        if not isinstance(item, dict):
            continue
        category_id = str(item.get("id") or item.get("category_id") or "").strip()
        nome = str(item.get("nome") or category_id).strip()
        if not category_id:
            print(f"[AVISO] Categoria invÃ¡lida ignorada: {item}", file=sys.stderr)
            continue
        categorias.append({"id": category_id, "nome": nome})

    if not categorias:
        raise ValueError("Nenhuma categoria vÃ¡lida encontrada em config.json")

    config = {"categorias": categorias}
    for chave, padrao in PADROES_CONFIG.items():
        valor = para_numero(dados.get(chave))
        if valor is None:
            valor = padrao
            print(f"[AVISO] Usando valor padrÃ£o para {chave}: {padrao}", file=sys.stderr)
        config[chave] = valor

    fontes_brutas = dados.get("fontes")
    if isinstance(fontes_brutas, list):
        fontes = [str(item).strip().lower() for item in fontes_brutas if str(item).strip()]
    else:
        fontes = ["promobit", "telegram"]
    fontes = [
        fonte
        for fonte in fontes
        if fonte in {"promobit", "pelando", "telegram", "reefapi"}
    ]
    config["fontes"] = list(dict.fromkeys(fontes)) or ["promobit", "telegram"]

    canais_brutos = dados.get("telegram_canais")
    if isinstance(canais_brutos, list):
        canais = []
        for item in canais_brutos:
            canal = str(item or "").strip()
            canal = canal.replace("https://t.me/s/", "").replace("https://t.me/", "")
            canal = canal.replace("@", "").strip("/").strip()
            if canal and re.fullmatch(r"[A-Za-z0-9_]+", canal):
                canais.append(canal)
    else:
        canais = list(TELEGRAM_CANAIS_PADRAO)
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

    config["fonte_dados"] = str(dados.get("fonte_dados") or "automÃ¡tico").strip()
    config["reefapi_site_id"] = str(dados.get("reefapi_site_id") or "MLB").strip().upper()
    config["reefapi_max_pages"] = max(1, min(10, int(config["reefapi_max_pages"])))
    config["max_candidatos_por_execucao"] = max(1, int(config["max_candidatos_por_execucao"]))
    config["max_alertas_por_execucao"] = max(1, int(config["max_alertas_por_execucao"]))

    if not 0 <= config["desconto_minimo_percentual"] <= 100:
        raise ValueError("desconto_minimo_percentual deve estar entre 0 e 100")
    if config["preco_original_minimo"] < 0 or config["preco_minimo_seguranca"] < 0:
        raise ValueError("Os preÃ§os mÃ­nimos nÃ£o podem ser negativos")
    if not 0 <= config["nota_minima_produto"] <= 5:
        raise ValueError("nota_minima_produto deve estar entre 0 e 5")
    if config["avaliacoes_minimas"] < 0:
        raise ValueError("avaliacoes_minimas nÃ£o pode ser negativo")

    return config


def carregar_alertados():
    dados = carregar_json(ALERTADOS_PATH, [])
    if not isinstance(dados, list):
        print("[AVISO] alertados.json invÃ¡lido; iniciando uma nova lista.", file=sys.stderr)
        return set()
    return {str(item) for item in dados if item is not None}


def salvar_alertados(ids):
    temporario = ALERTADOS_PATH.with_name(ALERTADOS_PATH.name + ".tmp")
    with temporario.open("w", encoding="utf-8") as arquivo:
        json.dump(sorted(ids), arquivo, ensure_ascii=False, indent=2)
        arquivo.write("\n")
    temporario.replace(ALERTADOS_PATH)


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
        "jÃ¡ acabou",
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
    if any(termo in normal for termo in TERMOS_AUDIO) or PADRAO_FONE.search(normal):
        limites.append(LIMITE_AUDIO)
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

    return prioridade_notebook, (min(limites) if limites else None)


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

    calculado = calcular_desconto(item)
    if calculado is not None:
        desconto = calculado

    economia = None
    if original is not None and original > preco:
        economia = original - preco

    normal = normalizar(titulo)
    eh_notebook = any(termo in normal for termo in ("notebook", "laptop"))
    if preco > 3000.0:
        if not eh_notebook:
            return None
        if not (
            (desconto is not None and desconto >= 50)
            or (economia is not None and economia >= 1500.0)
        ):
            return None

    bug = bool(PALAVRAS_BUG.search(normal))
    prioridade, limite = classificar_regras(titulo)

    if prioridade:
        if (
            bug
            or (desconto is not None and desconto >= DESCONTO_PRIORIDADE_NOTEBOOK)
            or (economia is not None and economia >= ECONOMIA_PRIORIDADE_NOTEBOOK)
        ):
            item["prioridade_maxima"] = True
            item["desconto_real"] = desconto
            return item
        return None

    if limite is not None:
        if preco <= limite:
            item["prioridade_maxima"] = False
            item["desconto_real"] = desconto
            return item
        return None

    if bug or (desconto is not None and desconto >= DESCONTO_GERAL_MINIMO):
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
    partes = urlparse(link)
    host = partes.netloc.lower()
    if host.startswith("www."):
        host = host[4:]
    caminho = partes.path.rstrip("/")
    if not host:
        return None
    return f"url:{host}{caminho}"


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
    for chave in (chave_cupom_preco(item), chave_produto_item(item)):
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


def converter_preco_br(valor):
    texto = str(valor or "").strip()
    if not texto:
        return None
    if "," in texto:
        texto = texto.replace(".", "").replace(",", ".")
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


def extrair_imagem_pagina(link):
    link = str(link or "").strip()
    if not link.startswith(("http://", "https://")):
        return None

    try:
        resposta = PAGE_SESSION.get(link, timeout=PAGINA_TIMEOUT, allow_redirects=True)
    except (requests.RequestException, OSError) as erro:
        print(f"[AVISO] Imagem da pÃ¡gina {link}: {erro}", file=sys.stderr)
        return None

    if resposta.status_code != 200:
        print(f"[AVISO] Imagem da pÃ¡gina {link}: HTTP {resposta.status_code}", file=sys.stderr)
        return None

    base = resposta.url or link
    texto = resposta.text or ""
    for imagem in (
        corrigir_imagem_promobit(extrair_og_image_html(texto, base)),
        extrair_imagem_next_data(texto),
    ):
        if imagem:
            return imagem

    return None


def resolver_imagem(item):
    imagem = corrigir_imagem_promobit(normalizar_imagem(item.get("image")))
    if imagem:
        return imagem
    return extrair_imagem_pagina(item.get("permalink"))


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


def nome_produto_telegram(texto):
    partes = []
    for linha in str(texto or "").splitlines():
        linha = " ".join(linha.split()).strip(" -|â€¢")
        if not linha:
            continue
        if linha_ignorada_nome(linha) or titulo_generico(linha):
            if partes:
                break
            continue
        partes.append(linha)
        if len(" ".join(partes)) >= 180:
            break

    nome = " ".join(partes).strip()
    if not nome or titulo_generico(nome):
        return ""
    return nome[:200]


def precos_texto(texto):
    normal = normalizar(texto)
    achados = re.findall(
        r"r\$\s*([0-9]{1,3}(?:\.[0-9]{3})*(?:,[0-9]{1,2})?|[0-9]+(?:,[0-9]{1,2})?)",
        normal,
    )
    valores = []
    for achado in achados:
        valor = converter_preco_br(achado)
        if valor is not None:
            valores.append(valor)
    return valores


def preco_e_original(texto):
    normal = normalizar(texto)
    encontrado = re.search(
        r"de\s*r\$\s*([0-9.,]+).{0,80}?por\s*r\$\s*([0-9.,]+)",
        normal,
        re.DOTALL,
    )
    if encontrado:
        original = converter_preco_br(encontrado.group(1))
        preco = converter_preco_br(encontrado.group(2))
        if original is not None and preco is not None and original > preco:
            return preco, original

    valores = precos_texto(texto)
    if valores:
        return valores[0], None
    return None, None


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


def titulo_da_mensagem(texto, limite=140):
    for linha in str(texto or "").splitlines():
        linha = " ".join(linha.split()).strip(" -|â€¢")
        if linha:
            return linha[:limite]
    return "Oferta sem tÃ­tulo"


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
    encontrado = re.search(
        r'<script id="__NEXT_DATA__" type="application/json">(.*?)</script>',
        texto,
        re.DOTALL,
    )
    if not encontrado:
        return None
    try:
        return json.loads(encontrado.group(1))
    except json.JSONDecodeError as erro:
        print(f"[ERRO] Promobit JSON invÃ¡lido: {erro}", file=sys.stderr)
        return None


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

        dados = promobit_extrair_next_data(texto)
        if not isinstance(dados, dict):
            print(f"[AVISO] Promobit sem __NEXT_DATA__: {url}", file=sys.stderr)
            continue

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

        total_pagina = 0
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
        loja_nome or "Loja nÃ£o informada",
    )
    categoria_nome = str(oferta.get("categoryName") or "Categoria nÃ£o informada").strip()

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
        print(f"[ERRO] Pelando API: JSON invÃ¡lido: {erro}", file=sys.stderr)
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
            }
        )

    print(f"[INFO] Pelando: {len(ofertas)} oferta(s) coletada(s)")
    return ofertas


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
    for canal in config["telegram_canais"]:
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

            mensagens.append(
                {
                    "id": f"telegram:{post.group(1)}",
                    "channel": canal,
                    "text": mensagem,
                    "permalink": extrair_link_mensagem(bloco),
                    "image": extrair_imagem_telegram(bloco),
                }
            )
            total_canal += 1

        print(f"[INFO] Telegram @{canal}: {total_canal} mensagem(ns)")

    return mensagens


def avaliar_mensagem_telegram(mensagem):
    texto = str(mensagem.get("text") or "").strip()
    if not texto:
        return None

    link = mensagem.get("permalink")
    if not link:
        return None

    nome = nome_produto_telegram(texto)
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
        "price": preco,
        "original_price": original,
        "coupon": extrair_cupom_telegram(texto),
        "permalink": link,
        "image": mensagem.get("image"),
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
        or "Vendedor nÃ£o informado"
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
        print(f"[ERRO] ReefAPI {action}: resposta invÃ¡lida: {erro}", file=sys.stderr)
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
        print("[AVISO] ReefAPI deals nÃ£o retornou itens.", file=sys.stderr)
        return []

    print(
        f"[INFO] ReefAPI deals: {len(itens)} oferta(s) recebida(s) "
        "para avaliaÃ§Ã£o."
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
    for match in padrao.finditer(texto):
        codigo = match.group(1).strip()
        if codigo.upper() not in ignorados:
            return codigo
    return ""


def limpar_url(url):
    url = html.unescape(str(url or "")).strip().strip("'\"<>")
    if url.startswith("//"):
        url = "https:" + url
    return url.rstrip(".,;)]")


def host_loja_permitida(host):
    host = host.lower().strip()
    if host.startswith("www."):
        host = host[4:]
    if not host:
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
    return (
        host in {"amzn.to", "a.co", "shope.ee", "shp.ee"}
        or host.endswith("amazon.com.br")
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


def url_loja_direta(url):
    url = limpar_url(url)
    if not url.startswith(("http://", "https://")):
        return ""
    if "promobit.com.br" in url.lower() or "promoby.me" in url.lower():
        return ""
    partes = urlparse(url)
    host = partes.netloc.lower()
    if not host or "promobit" in host or "promoby" in host:
        return ""
    if not eh_link_loja(url):
        return ""
    if not partes.path.strip("/"):
        return ""
    return url


HOSTS_CURTOS_LOJA = {"amzn.to", "a.co", "shope.ee", "shp.ee", "s.shopee.com.br"}


def resolver_url_loja(url):
    direto = url_loja_direta(url)
    if not direto:
        return ""
    host = urlparse(direto).netloc.lower()
    if host in HOSTS_CURTOS_LOJA:
        final = url_loja_direta(extrair_link_direto(direto))
        if final:
            return final
    return direto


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
                "ver na loja",
                "acessar a loja",
                "acessar loja",
                "abrir loja",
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

    direto = resolver_url_loja(extrair_link_direto(link))
    if direto:
        return direto
    print(
        f"[AVISO] Link sem loja direta: {link}",
        file=sys.stderr,
    )
    return ""


def extrair_link_direto(link):
    if not link:
        return ""
    try:
        resposta = requests.get(
            link,
            timeout=PROMOBIT_LINK_TIMEOUT,
            allow_redirects=True,
            headers={"User-Agent": "Mozilla/5.0"},
        )
        final = limpar_url(resposta.url or "")
        if final.startswith(("http://", "https://")):
            return final
    except requests.RequestException:
        pass
    return link


def montar_mensagem(item, categoria=None, desconto=None):
    titulo = escapar_html(str(item.get("title") or "Sem tÃ­tulo").strip())
    cupom = str(item.get("coupon") or "").strip()
    preco = para_numero(item.get("price"))
    original = para_numero(item.get("original_price"))

    if preco is None:
        preco_texto = "NÃ£o informado"
    elif original is not None and original > preco:
        preco_texto = f"De {formatar_moeda(original)} por {formatar_moeda(preco)}"
    else:
        preco_texto = formatar_moeda(preco)

    link_original = str(item.get("permalink") or "").strip()
    link_final = resolver_link_item(item) if link_original else ""
    if not link_final or "promobit.com.br" in link_final.lower():
        print(
            f"[INFO] Descartado sem link direto da loja: {item.get('title')}",
            file=sys.stderr,
        )
        return None
    link_texto = escapar_html(link_final)

    linhas = [f"ðŸš¨ <b>{titulo}</b>"]
    if item.get("prioridade_maxima"):
        linhas.insert(0, "ðŸ”¥ <b>PRIORIDADE MÃXIMA - NOTEBOOK</b>")
    if cupom:
        linhas.append(f"ðŸŽŸï¸ <b>Use o cupom:</b> <code>{escapar_html(cupom)}</code>")
    linhas.append(f"ðŸ’° <b>PreÃ§o Atual:</b> {escapar_html(preco_texto)}")
    linhas.append(f"ðŸ”— <b>Link:</b> {link_texto}")
    return "\n\n".join(linhas)


def montar_mensagem_promobit(item, categoria=None, desconto=None):
    return montar_mensagem(item)


def montar_mensagem_generica(item, desconto=None, fonte=None):
    return montar_mensagem(item)


def enviar_telegram_api(token, metodo, payload):
    url = TELEGRAM_API_URL.format(token=token, metodo=metodo)

    try:
        resposta = TELEGRAM_SESSION.post(url, json=payload, timeout=TIMEOUT)
        dados = resposta.json()
    except (requests.RequestException, ValueError) as erro:
        print(f"[ERRO] Telegram {metodo}: {erro}", file=sys.stderr)
        return False

    if resposta.status_code != 200 or not isinstance(dados, dict) or not dados.get("ok"):
        print(
            f"[ERRO] Telegram {metodo}: HTTP {resposta.status_code} {dados}",
            file=sys.stderr,
        )
        return False

    return True


def baixar_imagem(imagem):
    try:
        resposta = PAGE_SESSION.get(
            imagem,
            timeout=PAGINA_TIMEOUT,
            allow_redirects=True,
        )
    except (requests.RequestException, OSError) as erro:
        print(f"[AVISO] Download da imagem {imagem}: {erro}", file=sys.stderr)
        return None

    if resposta.status_code != 200 or not resposta.content:
        print(
            f"[AVISO] Download da imagem {imagem}: HTTP {resposta.status_code}",
            file=sys.stderr,
        )
        return None

    tipo = str(resposta.headers.get("Content-Type") or "").lower()
    if "image" not in tipo:
        assinaturas = (b"\xff\xd8\xff", b"\x89PNG", b"GIF8", b"RIFF")
        if not any(resposta.content.startswith(assinatura) for assinatura in assinaturas):
            print(
                f"[AVISO] Download da imagem {imagem}: conteÃºdo nÃ£o Ã© imagem",
                file=sys.stderr,
            )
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
        resposta = TELEGRAM_SESSION.post(
            url,
            data={
                "chat_id": chat_id,
                "caption": texto,
                "parse_mode": "HTML",
            },
            files={"photo": (nome, conteudo)},
            timeout=TIMEOUT,
        )
        dados = resposta.json()
    except (requests.RequestException, ValueError, OSError) as erro:
        print(f"[ERRO] Telegram sendPhoto upload: {erro}", file=sys.stderr)
        return False

    if resposta.status_code != 200 or not isinstance(dados, dict) or not dados.get("ok"):
        print(
            f"[ERRO] Telegram sendPhoto upload: HTTP {resposta.status_code} {dados}",
            file=sys.stderr,
        )
        return False

    return True


def enviar_telegram(token, chat_id, texto, imagem=None):
    if not imagem:
        print(
            "[AVISO] Oferta descartada: sem imagem vÃ¡lida para sendPhoto.",
            file=sys.stderr,
        )
        return False

    enviado = enviar_telegram_api(
        token,
        "sendPhoto",
        {
            "chat_id": chat_id,
            "photo": imagem,
            "caption": texto,
            "parse_mode": "HTML",
        },
    )
    if enviado:
        return True

    print(
        "[AVISO] Falha ao enviar foto por URL; tentando upload da imagem.",
        file=sys.stderr,
    )
    baixada = baixar_imagem(imagem)
    if baixada:
        conteudo, nome = baixada
        if enviar_telegram_foto_upload(token, chat_id, texto, conteudo, nome):
            return True

    print(
        "[AVISO] Falha ao enviar foto; oferta descartada (sem fallback de texto).",
        file=sys.stderr,
    )
    return False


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

        imagem = resolver_imagem(item)
        if not imagem:
            print(f"[INFO] Descartado sem imagem: {item.get('title')}", file=sys.stderr)
            continue

        mensagem = montar_mensagem_promobit(item, categoria, desconto)
        if not mensagem:
            continue
        if not enviar_telegram(token, chat_id, mensagem, imagem):
            continue

        registrar_alertado(item, alertados)
        try:
            salvar_alertados(alertados)
        except OSError as erro:
            print(f"[ERRO] Salvar alertados.json: {erro}", file=sys.stderr)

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

        imagem = resolver_imagem(item)
        if not imagem:
            print(f"[INFO] Descartado sem imagem: {item.get('title')}", file=sys.stderr)
            continue

        mensagem = montar_mensagem_generica(item, desconto, "Pelando")
        if not mensagem:
            continue
        if not enviar_telegram(token, chat_id, mensagem, imagem):
            continue

        registrar_alertado(item, alertados)
        try:
            salvar_alertados(alertados)
        except OSError as erro:
            print(f"[ERRO] Salvar alertados.json: {erro}", file=sys.stderr)

        total_alertas += 1
        print(f"[ALERTA] {item['id']} {item['title']}")
        time.sleep(PAUSA_TELEGRAM)

    print(
        f"[INFO] Pelando: {len(candidatos)} candidato(s), "
        f"{total_alertas} alerta(s) enviado(s)."
    )
    return total_alertas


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

        imagem = resolver_imagem(item)
        if not imagem:
            print(f"[INFO] Descartado sem imagem: {item.get('title')}", file=sys.stderr)
            continue

        mensagem = montar_mensagem_generica(item, desconto, "Canal do Telegram")
        if not mensagem:
            continue
        if not enviar_telegram(token, chat_id, mensagem, imagem):
            continue

        registrar_alertado(item, alertados)
        try:
            salvar_alertados(alertados)
        except OSError as erro:
            print(f"[ERRO] Salvar alertados.json: {erro}", file=sys.stderr)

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

        imagem = resolver_imagem(item)
        if not imagem:
            print(f"[INFO] Descartado sem imagem: {item.get('title')}", file=sys.stderr)
            continue

        mensagem = montar_mensagem(item, categoria, desconto)
        if not mensagem:
            continue
        if not enviar_telegram(token, chat_id, mensagem, imagem):
            continue

        registrar_alertado(item, alertados)
        try:
            salvar_alertados(alertados)
        except OSError as erro:
            print(f"[ERRO] Salvar alertados.json: {erro}", file=sys.stderr)

        total_alertas += 1
        print(f"[ALERTA] {item_id} {item.get('title')}")
        time.sleep(PAUSA_TELEGRAM)

    print(
        f"[INFO] ReefAPI: {len(candidatos)} candidato(s), "
        f"{total_alertas} alerta(s) enviado(s)."
    )
    return total_alertas


def main():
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
        print(f"[ERRO] ConfiguraÃ§Ã£o: {erro}", file=sys.stderr)
        return 1

    alertados = carregar_alertados()
    limite_total = int(config["max_alertas_por_execucao"])
    total_alertas = 0
    executou_fonte = False

    if "reefapi" in config["fontes"]:
        if not minuto_permite_reefapi():
            print(
                "[INFO] ReefAPI aguardando o prÃ³ximo minuto < 10 "
                "(busca paga 1x por hora)."
            )
        elif not reef_key:
            print(
                "[AVISO] ReefAPI ignorada: configure REEFAPI_KEY no .env ou nos Secrets.",
                file=sys.stderr,
            )
        elif total_alertas >= limite_total:
            print("[INFO] Limite de alertas atingido; ReefAPI nÃ£o executada.")
        else:
            executou_fonte = True
            total_alertas += monitorar_reefapi(
                reef_key,
                token,
                chat_id,
                config,
                alertados,
                limite_alertas=limite_total - total_alertas,
            )

    fontes_gratis = []
    if "promobit" in config["fontes"]:
        fontes_gratis.append(("Promobit", monitorar_promobit))
    if "telegram" in config["fontes"]:
        fontes_gratis.append(("Telegram", monitorar_telegram))

    for indice, (nome_fonte, funcao) in enumerate(fontes_gratis):
        restantes = limite_total - total_alertas
        if restantes <= 0:
            print(f"[INFO] Limite de alertas atingido; {nome_fonte} nÃ£o executado.")
            continue

        fontes_restantes = len(fontes_gratis) - indice
        cota = max(1, restantes // fontes_restantes)
        executou_fonte = True
        total_alertas += funcao(
            token,
            chat_id,
            config,
            alertados,
            cota,
        )

    if not executou_fonte:
        print("[ERRO] Nenhuma fonte de dados foi executada.", file=sys.stderr)
        return 1

    print(f"[INFO] Finalizado: {total_alertas} alerta(s) enviado(s).")
    return 0


async def run_post_deploy_scan():
    """Varredura Ãºnica pÃ³s-deploy: Ãºltimos 30 min, pipeline de filtros/limpeza/validaÃ§Ã£o online/dedup por menor preÃ§o."""
    from app import (
        _gerar_chave_canonica,
        ja_enviado,
        BOT_VERSION,
        PADROES_CORTE_TITULO as APP_PADROES_CORTE,
        PADROES_BLOQUEADAS as APP_PADROES_BLOQUEADAS,
    )

    from monitor import (
        montar_mensagem,
        resolver_imagem,
        enviar_telegram,
    )

    from app import BOT_VERSION, PADROES_CORTE_TITULO as APP_PADROES_CORTE, PADROES_BLOQUEADAS as APP_PADROES_BLOQUEADAS

    agora = datetime.now(BR_TZ)
    limite_tempo = agora - timedelta(minutes=30)

    async with LOCK:
        # Carregar catÃ¡logo enviado
        sent_catalog = {}
        if SENT_CATALOG_PATH.exists():
            try:
                with open(SENT_CATALOG_PATH, "r", encoding="utf-8") as f:
                    sent_catalog = json.load(f)
            except (json.JSONDecodeError, OSError):
                sent_catalog = {}

        # Filtrar entradas expiradas (metade-dia America/Sao_Paulo)
        agora_data = agora.date()
        expirar = {}
        for chave, dados in sent_catalog.items():
            try:
                ts = datetime.fromisoformat(dados.get("timestamp", "")).date()
                if ts < agora_data - timedelta(days=1):
                    expirar[chave] = dados
            except (ValueError, TypeError):
                expirar[chave] = dados
        for chave in expirar:
            del sent_catalog[chave]

        # Aplicar filtros e pipeline
        ofertas = await _coletar_ofertas_recentes(limite_tempo)
        novas = []

        for item in ofertas:
            # Filtros de bloqueio
            texto_item = item.get("title", "").lower()
            if any(p.lower() in texto_item for p in APP_PADROES_BLOQUEADAS):
                continue
            if any(p.lower() in texto_item for p in APP_PADROES_CORTE):
                continue

            # ValidaÃ§Ã£o HTTP online
            try:
                async with AsyncClient(follow_redirects=True, timeout=6.0) as client:
                    resp = await client.get(item.get("link", ""), timeout=6.0)
                    if resp.status_code in (404, 410, 500, 502, 503):
                        continue
            except Exception:
                continue

            # Dedup e menor preÃ§o
            chave = _gerar_chave_canonica(item)
            preco_int = _extrair_preco_inteiro(item.get("price", "0"))
            if chave in sent_catalog:
                existente = sent_catalog[chave]
                preco_antigo = _extrair_preco_inteiro(existente.get("price", "0"))
                if preco_int >= preco_antigo:
                    continue  # manter o mais barato (jÃ¡ enviado ou preÃ§o maior)
            # Atualizar catÃ¡logo com menor preÃ§o
            sent_catalog[chave] = {
                "price": item.get("price", "0"),
                "message_id": item.get("message_id"),
                "chat_id": item.get("chat_id"),
                "timestamp": agora.isoformat(),
            }

            # Verificar se jÃ¡ foi enviado (ja_enviado em memÃ³ria + disco)
            if ja_enviado(chave, sent_catalog):
                continue

            # Gerar mensagem e enviar
            texto = montar_mensagem(item)
            imagem = resolver_imagem(item.get("image_url"))
            await enviar_telegram(item.get("chat_id", ""), texto, imagem)
            novas.append(item)

        # Persistir catÃ¡logo
        with open(SENT_CATALOG_PATH, "w", encoding="utf-8") as f:
            json.dump(sent_catalog, f, ensure_ascii=False, indent=2)

        print(f"[INFO] Post-deploy scan: {len(novas)} nova(s) oferta(s) enviada(s).")
        return len(novas)


async def _coletar_ofertas_recentes(limite_tempo):
    """Coletar ofertas das fontes nos Ãºltimos 30 minutos."""
    ofertas = []
    # Coletar ofertas recentes das fontes configuradas, filtrando por data
    # Fonte Promobit
    if "promobit" in CONFIG_FONTES:
        try:
            async with AsyncClient(follow_redirects=True, timeout=6.0) as client:
                resp = await client.get(f"{PROMOBIT_BASE}/ofertas", timeout=6.0)
                # ... processar ofertas com filtro de data de 30 min
        except Exception:
            pass
    # Fonte Pelando
    if "pelando" in CONFIG_FONTES:
        try:
            async with AsyncClient(follow_redirects=True, timeout=6.0) as client:
                resp = await client.get(PELANDO_API_URL, timeout=6.0)
                # ... processar ofertas com filtro de data de 30 min
        except Exception:
            pass
    # Fonte ReefAPI
    if "reefapi" in CONFIG_FONTES:
        try:
            async with AsyncClient(follow_redirects=True, timeout=6.0) as client:
                resp = await client.get(REEFAPI_URL.format(action="ofertas"), timeout=6.0)
                # ... processar ofertas com filtro de data de 30 min
        except Exception:
            pass
    return ofertas


def _extrair_preco_inteiro(preco_str):
    """Extrair parte inteira do preÃ§o."""
    if not preco_str:
        return 0
    numeros = re.sub(r"[^\d]", "", str(preco_str))
    return int(numeros) if numeros else 0


if __name__ == "__main__":
    sys.exit(main())
