import asyncio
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
from pathlib import Path
from urllib.parse import parse_qsl, urlencode, urljoin, urlparse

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
ALERTADOS_PATH = BASE_DIR / "alertados.json"

PRODUTOS_PATH = BASE_DIR / "produtos_enviados.json"
PRODUTOS_ENVIADOS = {}
PRODUTOS_LOCK = threading.Lock()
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


def chat_id_notebooks_vip():
    return os.getenv("TELEGRAM_CHAT_ID_NOTEBOOKS", "").strip() or TELEGRAM_CHAT_ID_NOTEBOOKS_PADRAO


def ids_chats_destino_telegram():
    ids = set()
    for raw in (os.getenv("TELEGRAM_CHAT_ID", "").strip(), chat_id_notebooks_vip()):
        if not raw:
            continue
        s = raw.lstrip("-")
        if s.isdigit():
            n = int(s)
            ids.add(n)
            ids.add(-n)
    return ids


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
            if isinstance(data, list):
                return set(str(x) for x in data if x)
            if isinstance(data, dict):
                return set(str(k) for k, v in data.items() if v)
    except Exception as e:
        log.warning("Falha ao ler alertados.json: %s", e)
    return set()


def _salvar_alertados():
    try:
        with ENVIADOS_LOCK:
            data = sorted(list(ENVIADOS))[-5000:]
        ALERTADOS_PATH.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    except Exception as e:
        log.warning("Falha ao salvar alertados.json: %s", e)


# carrega dedup persistente
ENVIADOS.update(_carregar_alertados())
ALERTADOS_PATH = BASE_DIR / "alertados.json"


@app.get("/")
def health():
    return "Robo de Notebooks Ativo", 200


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


def _contem_termo(texto, termos):
    t = _normalizar_para_termos(texto)
    if not t:
        return False
    for termo in termos or []:
        tn = _normalizar_para_termos(termo)
        if not tn:
            continue
        padrao = r"(?<![a-z0-9])" + re.escape(tn) + r"(?:s|es)?(?![a-z0-9])"
        if re.search(padrao, t):
            return True
    return False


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


def _extrair_todos_precos(texto):
    t = _remover_ruido_preco(texto)
    precos = []
    for m in re.finditer(r"(?:(\d{1,2})\s*x\s*(?:de)?\s*)?(r\$\s*([0-9]{1,3}(?:\.[0-9]{3})+(?:,[0-9]{2})?|[0-9]+(?:,[0-9]{2})?))", t, re.IGNORECASE):
        if m.group(1):
            continue
        antes = t[max(0, m.start()-15):m.start()].lower()
        if re.search(r"\d+\s*x\s*$", antes):
            continue
        val = _parse_brl(m.group(3))
        if val is not None:
            precos.append((m.start(), val))
    return precos


def extrair_preco_atual_e_antigo(texto):
    """Retorna (atual, antigo) apenas quando houver comparacao explicita de preco."""
    t = _remover_ruido_preco(texto)
    tem_comparacao = bool(re.search(r"(?i)(\bde\s*:?\s*r\$|\bera\s*:?\s*r\$|\bantes\b|\bagora\b|\bpor\s+(?:apenas\s+)?r?\$|->|→|\b\d{1,2}%\s*off\b|\b\d{1,2}%\s*de\s*desconto\b)", t))
    if not tem_comparacao:
        return (None, None)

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
    return (None, None)


def extrair_preco(texto):
    """Extrai preco em BRL. Corrige casos como R$ 1480 (nao 148)."""
    t = _remover_ruido_preco(texto)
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
    "gran turismo", "ea sports fc", "fifa", "hogwarts", "resident evil",
    "mortal kombat", "final fantasy", "cyberpunk", "gta", "zelda", "mario",
    "pokemon", "wukong", "call of duty", "assassin s creed", "assassins creed",
    "elden ring",
]

TERMOS_JOGO_BLOQUEIO_ABSOLUTO = TERMOS_JOGOS_TITULOS + [
    "steam", "epic games", "gog", "ubisoft", "ea app", "playstation store",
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
    """Bloqueio absoluto de jogos e lojas de games, sem excecao de preco/desconto.

    Unica excecao: console fisico (console/bundle + plataforma) sem termos de jogo/steam.
    """
    if not _contem_termo(texto, TERMOS_JOGO_BLOQUEIO_ABSOLUTO):
        return False
    if eh_console_valido(texto):
        return False
    return True


TERMOS_CAFETEIRA_BLOQUEIO = [
    "cafeteira", "nespresso", "dolce gusto", "tres coracoes",
]
TERMOS_LIVRO_BLOQUEIO = [
    "livro", "livros", "hq", "manga", "edicao de", "capa dura",
]
TERMOS_COMIDA_LIXO_LIMPEZA = [
    "biscoito", "bolacha", "achocolatado", "chocolate", "cafe", "alimento",
    "arroz", "feijao", "leite", "whey", "creatina", "cerveja", "refrigerante",
    "saco de lixo", "detergente", "sabao", "amaciante", "papel higienico",
]
TERMOS_PECAS_AUTOMOTIVAS = [
    "pasta termica", "pisca", "chicote", "seta", "retrovisor", "manete",
    "lampada", "vela", "filtro de oleo", "pastilha de freio",
]
TERMOS_PNEU_BLOQUEIO = [
    "pneu", "pneu aro", "pneu 175", "pneu 185", "pneu 195", "pneu 205",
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


def categoria_produto_bloqueado(texto):
    """Retorna (categoria, limite_max_bug) para categorias restritas, ou None.

    Itens dessas categorias ficam bloqueados em preco normal e so passam como
    bug real quando dentro do limite ou com sinal explicito de bug.
    """
    if not texto:
        return None
    if _contem_termo(texto, TERMOS_CAFETEIRA_BLOQUEIO):
        return "cafeteira", 10.0
    if _contem_termo(texto, TERMOS_LIVRO_BLOQUEIO):
        return "livro", 1.99
    if _contem_termo(texto, ["box"]):
        if not _contem_termo(texto, ["tv box", "android box", "smart box", "set top box", "caixa de som"]):
            return "livro", 1.99
    if _contem_termo(texto, TERMOS_COMIDA_LIXO_LIMPEZA):
        return "comida_lixo_limpeza", 1.50
    if _contem_termo(texto, TERMOS_PECAS_AUTOMOTIVAS):
        return "pecas_automotivas", 3.0
    if _contem_termo(texto, TERMOS_PNEU_BLOQUEIO):
        return "pneu", 45.0
    if not _em_contexto_notebook(texto):
        if _contem_termo(texto, ["processador", "cpu"]):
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
    ancoras = {
        "cafeteira": TERMOS_CAFETEIRA_BLOQUEIO,
        "livro": TERMOS_LIVRO_BLOQUEIO + ["box"],
        "comida_lixo_limpeza": TERMOS_COMIDA_LIXO_LIMPEZA,
        "pecas_automotivas": TERMOS_PECAS_AUTOMOTIVAS,
        "pneu": TERMOS_PNEU_BLOQUEIO,
        "processador": ["processador", "cpu"],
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
    t = _normalizar_para_termos(texto)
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
    return contem_palavra_chave_nicho(texto)


CODIGOS_VIP_LOQ = {
    "83khs00000", "83khs00200", "83khs00300", "83khs00600",
    "83kh0006br", "83kh0012br",
}
CODIGOS_VIP_IDEAPAD = {
    "83mms00000", "83mms00100", "83mm0002bo", "83mm0004bo",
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
    return None


def eh_notebook_vip(texto):
    return categoria_notebook_vip(texto) is not None


def destino_telegram_para(texto):
    if eh_notebook_vip(texto):
        return chat_id_notebooks_vip()
    return os.getenv("TELEGRAM_CHAT_ID", "").strip()


BUG_SINAIS_EXPLICITOS = ["erro de preco", "preco errado", "bugou", "de graca"]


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
        "geladeira", "lavadora", "maquina de lavar", "máquina de lavar", "ar condicionado",
        "cadeira gamer", "air fryer", "micro-ondas", "microondas",
        "placa de video", "placa de vídeo", "processador", "tablet", "ipad",
    ]
    return any(x in t for x in itens)


def tem_item_alto_valor(texto):
    # compat: usado em outras checagens
    return tem_item_caro_real(texto)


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
]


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


def limpar_nome_produto(texto):
    """Remove assinaturas/hashtags/canais e tenta deixar nome do produto limpo."""
    if not texto:
        return ""
    t = limpar_texto_para_analise(texto) or str(texto)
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
        r"\bpre[cç]o\s+(?:at[eé]|ate)\s+dura\s+estoqu\w*\b.*$",
        r"\bem\s+at[eé]\s+\d{1,2}\s*x\s*(?:de\s*)?(?:r\$\s*)?[0-9.,]*(?:\s*sem\s+juros)?",
        r"\b\d{1,2}\s*x\s*de\s*r\$\s*[0-9.,]+(?:\s*sem\s+juros)?",
        r"\b(?:de|era|antes)\s*:?\s*r\$\s*[0-9.,]+",
        r"\b(?:por|sai\s+por|fica\s+por|a\s+partir\s+de|agora|caiu\s+para)\s*:?\s*r\$\s*[0-9.,]+",
        r"\br\$\s*[0-9.,]+",
        r"\bcupom\b\s*:?.*$",
        r"\buse\s+o\s+cupom\b.*$",
        r"\bresgate\s+o\s+cupom\b.*$",
        r"\(\s*\+?\s*por\s*-?\s*\)",
        r"-?\s*(?:an)?[uú?�]ncio\b",
        r"\ban[uú?�]ncio\b",
        r"\bagora\b",
        r"\bpromo\b$",
    ]
    for pat in padroes_remove:
        t = re.sub(pat, " ", t, flags=re.IGNORECASE)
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
    if len(t_limpo) > 140:
        t_limpo = t_limpo[:137].rstrip() + "..."
    return t_limpo.strip() or t.strip() or "Oferta"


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
        "desconto", "descontos", "frete gratis", "frete gr?tis", "por", "de", "ate", "at?",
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
    return url


def avaliar_oferta(texto, preco=None, preco_antigo=None):
    """Avaliacao unica usada pelo Telegram e pelo Mercado Livre.

    Retorna (ok, preco, motivo, tipo), com tipo em {bug, queda, loq, ideapad,
    notebook, None}. Ofertas VIP com preco de bug tambem recebem tipo "bug";
    a formatacao VIP tem prioridade em montar_alerta.
    """
    if not texto:
        return False, None, "vazio", None
    texto_limpo = limpar_texto_para_analise(texto)
    t = texto_limpo if texto_limpo else str(texto)
    nome_limpo = limpar_nome_produto(texto)
    t_norm = normalizar(t)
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

    # BLOQUEIO ABSOLUTO DE JOGOS (sem excecao de preco/desconto)
    if item_de_jogo_bloqueado(nome_limpo) or item_de_jogo_bloqueado(t):
        return False, preco, "jogo_bloqueado", None

    # trava: exige nome real de produto (bloqueia banner so de cupom/imagem/emoji)
    if not nome_produto_valido(texto):
        return False, preco, "sem_nome_produto", None

    # Bloqueio imediato: vitrines/resumos/listas/cupons
    bloqueios_vitrine = [
        "top 1", "top 2", "top 3", "top 5", "top 10",
        "achados exclusivos", "achados da manha", "achados da manh?", "achados do dia",
        "selecao de ofertas", "sele??o de ofertas", "resumo de ofertas",
        "promo relampago amazon", "promo rel?mpago amazon",
        "cupons mercado livre", "cupons shopee", "off acima de",
        "compre 2", "leve 2", "leve 3", "lista:",
    ]
    if any(b in t_norm for b in bloqueios_vitrine):
        return False, preco, "bloqueio_vitrine", None

    if _contem_termo(nome_limpo, TERMOS_NAO_PRODUTO):
        return False, preco, "nao_produto", None

    categoria_bloqueada = categoria_produto_bloqueado(nome_limpo) or categoria_produto_bloqueado(t)
    if categoria_bloqueada:
        categoria, limite = categoria_bloqueada
        if categoria == "processador_usado":
            return False, preco, "processador_usado", None
        if _acessorio_mascara_categoria(nome_limpo or t, categoria):
            return False, preco, "acessorio_ou_peca", None
        if categoria in {"processador", "monitor", "teclado"}:
            if eh_superfluo(nome_limpo) or eh_acessorio_ou_peca(nome_limpo) or eh_acessorio_barato(nome_limpo):
                return False, preco, "acessorio_ou_peca", None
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
        return False, preco, "fora_dos_nichos", None

    # Superfluos baratos (nunca enviar)
    if eh_superfluo(nome_limpo):
        return False, preco, "superfluo", None

    # Nao pode ser acessorio/peca (capa, cabo, pelicula, suporte, controle, reparo etc.)
    if eh_acessorio_ou_peca(nome_limpo) or eh_acessorio_barato(nome_limpo):
        return False, preco, "acessorio_ou_peca", None

    # REGRA EXCLUSIVA - MODELOS DE NOTEBOOK DO GRUPO NOTEBOOKS VIP
    vip_categoria = categoria_notebook_vip(nome_limpo)
    if vip_categoria:
        if preco is not None:
            if 0.0 <= preco <= 120.0:
                return True, preco, "bug_vip", "bug"
            maximo_vip = float(CONFIG.get("preco_maximo_loq", 4300)) if vip_categoria == "loq" else float(CONFIG.get("preco_maximo", 4000))
            if preco <= maximo_vip:
                return True, preco, "ok_vip", vip_categoria
            return False, preco, "preco_fora", vip_categoria
        return False, None, "sem_preco", vip_categoria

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
        if loq:
            maximo = float(CONFIG.get("preco_maximo_loq", 4300))
            tipo = "loq"
        else:
            maximo = float(CONFIG.get("preco_maximo", 4000))
            tipo = "notebook"
        if preco is not None:
            if preco <= maximo:
                return True, preco, "ok", tipo
            return False, preco, "preco_fora", tipo
        return False, None, "sem_preco", tipo

    return False, preco, "sem_regra", None


def mensagem_elegivel(texto):
    return avaliar_oferta(texto)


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
    try:
        with ENVIADOS_LOCK:
            data = list(ENVIADOS)[-5000:]
        ALERTADOS_PATH.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
    except Exception as e:
        log.warning("Falha ao salvar alertados.json: %s", e)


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
        host = (parts.netloc or "").lower()
        if host.startswith("www."):
            host = host[4:]
        q = []
        drop_prefixes = ("utm_",)
        drop_exact = {
            "tag","ref","ref_","aff","affiliate","afid","campanha","campaign","src","source",
            "mkt","mc_cid","mc_eid","fbclid","gclid","igshid","si","_encoding","scm","spm",
            "pd_rd_r","pd_rd_w","pd_rd_wg","pf_rd_p","pf_rd_r","psc","coupon","cupom"
        }
        for k, v in parse_qsl(parts.query, keep_blank_values=True):
            kl = k.lower()
            if kl.startswith(drop_prefixes) or kl in drop_exact:
                continue
            q.append((k, v))
        query = urlencode(q, doseq=True)
        path = parts.path or "/"
        if path != "/" and path.endswith("/"):
            path = path[:-1]
        scheme = (parts.scheme or "https").lower()
        return urlunsplit((scheme, host, path, query, ""))
    except Exception:
        return link.split("?")[0].split("#")[0].strip()


def url_limpa_dedup(link):
    """URL canonica de dedup: remove querystring, fragmento, www e barra final."""
    link = limpar_url_produto(link)
    if not link:
        return ""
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


def chave_dedup(texto, link=""):
    link_norm = normalizar_link_produto(link)
    if link_norm:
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
                    if ts <= 0 or agora - ts > JANELA_PRODUTO_SEGUNDOS:
                        continue
                    dados[str(assinatura)] = {"preco": preco, "ts": ts}
    except Exception as e:
        log.warning("Falha ao ler produtos_enviados.json: %s", e)
    return dados


def _salvar_produtos_enviados_locked():
    try:
        if len(PRODUTOS_ENVIADOS) > MAX_PRODUTOS_MEMORIA:
            ordenados = sorted(
                PRODUTOS_ENVIADOS.items(),
                key=lambda kv: float(kv[1].get("ts") or 0),
            )
            remover = len(PRODUTOS_ENVIADOS) - MAX_PRODUTOS_MEMORIA
            for assinatura, _ in ordenados[:remover]:
                PRODUTOS_ENVIADOS.pop(assinatura, None)
        PRODUTOS_PATH.write_text(
            json.dumps(PRODUTOS_ENVIADOS, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
    except Exception as e:
        log.warning("Falha ao salvar produtos_enviados.json: %s", e)


def _limpar_produtos_expirados_locked(agora):
    expirados = [
        assinatura
        for assinatura, info in PRODUTOS_ENVIADOS.items()
        if agora - float(info.get("ts") or 0) > JANELA_PRODUTO_SEGUNDOS
    ]
    for assinatura in expirados:
        PRODUTOS_ENVIADOS.pop(assinatura, None)
    return bool(expirados)


def _get_produtos_async_lock():
    global _PRODUTOS_ASYNC_LOCK
    if _PRODUTOS_ASYNC_LOCK is None:
        _PRODUTOS_ASYNC_LOCK = asyncio.Lock()
    return _PRODUTOS_ASYNC_LOCK


def reservar_envio_produto(texto, preco, link=""):
    """Decide e reserva o envio de forma atomica (trava dupla: URL limpa + assinatura).

    Retorna (deve_enviar, preco_anterior, assinatura, snapshot).
    - URL limpa OU assinatura ja enviada nas ultimas 12h sem queda real >= R$ 5: bloqueia
    - produto/link novo ou queda real >= R$ 5: envia e reserva
    """
    try:
        preco_num = float(preco) if preco is not None else None
    except (TypeError, ValueError):
        preco_num = None

    assinatura = gerar_assinatura_produto(texto)
    url_limpa = url_limpa_dedup(link)
    chave_url = f"url|{url_limpa}" if url_limpa else ""
    if not assinatura and not chave_url:
        return True, None, "", None
    if preco_num is None:
        return True, None, assinatura, None

    def _preco_entrada(entrada):
        try:
            return float(entrada.get("preco"))
        except (TypeError, ValueError):
            return 0.0

    agora = time.time()
    with PRODUTOS_LOCK:
        expirou = _limpar_produtos_expirados_locked(agora)
        entrada_sig = PRODUTOS_ENVIADOS.get(assinatura) if assinatura else None
        entrada_url = PRODUTOS_ENVIADOS.get(chave_url) if chave_url else None
        encontrados = [e for e in (entrada_url, entrada_sig) if e is not None]

        if encontrados:
            for entrada in encontrados:
                preco_anterior = _preco_entrada(entrada)
                if preco_num > preco_anterior - QUEDA_MINIMA_PRODUTO:
                    if expirou:
                        _salvar_produtos_enviados_locked()
                    return False, preco_anterior, assinatura, None

        preco_anterior_ref = _preco_entrada(encontrados[0]) if encontrados else None
        snapshot = {
            "anterior": dict(entrada_sig) if isinstance(entrada_sig, dict) else None,
            "anterior_url": dict(entrada_url) if isinstance(entrada_url, dict) else None,
            "chave_url": chave_url,
            "preco": preco_num,
            "ts": agora,
        }
        if assinatura:
            PRODUTOS_ENVIADOS[assinatura] = {"preco": preco_num, "ts": agora}
        if chave_url:
            PRODUTOS_ENVIADOS[chave_url] = {"preco": preco_num, "ts": agora}
        _salvar_produtos_enviados_locked()
        return True, preco_anterior_ref, assinatura, snapshot


def desfazer_reserva_produto(assinatura, snapshot):
    if not snapshot:
        return
    with PRODUTOS_LOCK:
        chaves = []
        if assinatura:
            chaves.append((assinatura, snapshot.get("anterior")))
        chave_url = snapshot.get("chave_url")
        if chave_url:
            chaves.append((chave_url, snapshot.get("anterior_url")))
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
        _salvar_produtos_enviados_locked()


# carrega dedup persistente por produto
PRODUTOS_ENVIADOS.update(_carregar_produtos_enviados())


def ja_enviado(chave):
    with ENVIADOS_LOCK:
        if chave in ENVIADOS:
            return True
        ENVIADOS.add(chave)
        if len(ENVIADOS) > 8000:
            extras = len(ENVIADOS) - 5000
            if extras > 0:
                for i, k in enumerate(list(ENVIADOS)):
                    ENVIADOS.discard(k)
                    if i + 1 >= extras:
                        break
    try:
        _salvar_alertados()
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


def _baixar_foto_fresca(url_foto):
    """Baixa a imagem a cada envio, sem cache, para o Telegram nao reutilizar midia antiga."""
    try:
        u = str(url_foto or "").strip()
        if not u.startswith(("http://", "https://")):
            return None
        r = requests.get(
            u,
            timeout=15,
            headers={
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
                "Accept": "image/webp,image/png,image/jpeg,image/*;q=0.8,*/*;q=0.5",
                "Cache-Control": "no-cache, no-store, max-age=0",
                "Pragma": "no-cache",
            },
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


def enviar_telegram(texto=None, origem="", foto=None, caption=None, chat_id=None):
    token = os.getenv("TELEGRAM_TOKEN", "").strip()
    chat_id = str(chat_id).strip() if chat_id else ""
    chat_id = chat_id or os.getenv("TELEGRAM_CHAT_ID", "").strip()
    if not token or not chat_id:
        log.warning("TELEGRAM_TOKEN/TELEGRAM_CHAT_ID vazio; alerta nao enviado (%s)", origem)
        return False

    # Sempre envia bytes frescos como upload multipart (nunca URL direta, evita cache do Telegram).
    foto_bytes = None
    if foto:
        if isinstance(foto, (bytes, bytearray)):
            dados = bytes(foto)
            if _imagem_bytes_valida(dados):
                foto_bytes = dados
            else:
                log.debug("Foto bytes ignorada por formato invalido (%s)", origem)
        else:
            foto_bytes = _baixar_foto_fresca(foto)

    if foto_bytes:
        url = f"https://api.telegram.org/bot{token}/sendPhoto"
        mime, ext = _formato_imagem_bytes(foto_bytes) or ("image/jpeg", ".jpg")
        try:
            files = {"photo": (f"foto{ext}", foto_bytes, mime)}
            data = {
                "chat_id": chat_id,
                "caption": (caption or texto or "")[:1024],
                "parse_mode": "HTML",
            }
            r = requests.post(url, data=data, files=files, timeout=25)
            if r.status_code == 200 and r.json().get("ok"):
                log.info("Alerta enviado com foto fresca (%s)", origem)
                return True
            log.warning("sendPhoto upload falhou (%s): %s", origem, (r.text or "")[:200])
        except Exception as e:
            log.warning("Erro sendPhoto upload (%s): %s", origem, e)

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


def _nome_canal(canal=None, origem=""):
    canal_nome = str(canal or origem or "").strip()
    if canal_nome.lower().startswith("fonte:"):
        return canal_nome
    if canal_nome.startswith("Telegram web @"):
        canal_nome = "@" + canal_nome.replace("Telegram web @", "", 1)
    elif canal_nome.startswith("Telegram @"):
        canal_nome = "@" + canal_nome.replace("Telegram @", "", 1)
    elif canal_nome.startswith("https://t.me/s/"):
        canal_nome = "@" + canal_nome.rsplit("/", 1)[-1]
    elif canal_nome.startswith("https://t.me/"):
        part = canal_nome.rsplit("/", 1)[-1]
        canal_nome = "@" + part if not part.startswith("+") else canal_nome
    if canal_nome and not canal_nome.startswith("@") and "Mercado Livre" not in canal_nome and " " not in canal_nome and not canal_nome.lower().startswith("fonte:"):
        canal_nome = "@" + canal_nome
    if not canal_nome:
        m = re.search(r"@([A-Za-z0-9_]+)", str(origem or ""))
        if m:
            canal_nome = "@" + m.group(1)
    return canal_nome


def montar_alerta(texto, link, preco, origem, tipo=None, cupom=None, link_cupom=None, canal=None, preco_antigo=None, preco_anterior_produto=None):
    nome = limpar_nome_produto(limpar_texto_para_analise(texto) or texto)
    vip_notebook = eh_notebook_vip(nome)
    link_produto = limpar_url_produto(link)
    if vip_notebook:
        link_produto = normalizar_link_produto(link_produto) or link_produto
    canal_nome = _nome_canal(canal, origem)
    rotulo_origem = "Fonte" if str(canal_nome).lower().startswith("fonte:") else "Canal"

    eh_alerta_bug = (not vip_notebook) and tipo == "bug"
    linhas = []
    if vip_notebook:
        linhas.append("💻 <b>ALERTA PRIORITÁRIO — NOTEBOOK</b>")
    elif eh_alerta_bug:
        linhas.append("⚡ <b>ALERTA DE BUG — URGENTE</b> ⚡")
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
            linhas.append(formatar_preco(preco) if preco is not None else "Preço no link")
    elif eh_alerta_bug:
        if preco is not None and preco <= 0:
            linhas.append("DE GRAÇA (R$ 0,00)")
        else:
            linhas.append(formatar_preco(preco) if preco is not None else "Preço no link")
    elif preco is not None and preco_anterior_produto is not None and preco_anterior_produto > preco:
        linhas.append(f"{formatar_preco(preco)} (baixou de {formatar_preco(preco_anterior_produto)})")
    elif preco is not None and preco_antigo is not None and preco_antigo > preco:
        linhas.append(f"{formatar_preco(preco)} (era {formatar_preco(preco_antigo)})")
    else:
        linhas.append(formatar_preco(preco) if preco is not None else "Preço no link")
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


async def descobrir_canais_telegram(client):
    """Descobre automaticamente TODOS os canais de broadcast da conta + alvos explicitos.
    Exclui destino, grupos comuns de conversa e chats de noticias/conversa bloqueados.
    """
    destino_ids = ids_chats_destino_telegram()

    bloqueados_nomes = {
        "gran noticias", "gran notícias", "promo tech chat", "notebooks vip",
    }
    obrigatorios = ["https://t.me/+Dr5KrI3MH4g1ZmVh", "alertashark_bot"]
    selecionados = {}

    try:
        dialogs = await client.get_dialogs()
    except Exception as e:
        log.error("Falha ao listar dialogs do Telegram: %s", e)
        dialogs = []

    for d in dialogs:
        ent = getattr(d, "entity", None)
        if ent is None:
            continue
        try:
            eid = getattr(ent, "id", None)
            titulo = (getattr(ent, "title", "") or getattr(ent, "first_name", "") or "").strip()
            titulo_norm = normalizar(titulo)
            is_broadcast = bool(getattr(ent, "broadcast", False))
            is_megagroup = bool(getattr(ent, "megagroup", False))
            is_group = bool(getattr(ent, "megagroup", False) or getattr(ent, "gigagroup", False) or (hasattr(ent, "participants_count") and not is_broadcast and not getattr(ent, "bot", False) and not isinstance(ent, type)))

            # excluir destinos (nunca ler os proprios grupos/canais de envio)
            if chat_id_esta_em_destinos(eid, destino_ids):
                continue

            # excluir chats bloqueados por nome
            if titulo_norm in {normalizar(x) for x in bloqueados_nomes}:
                log.info("Canal/grupo excluido por nome: %s", titulo)
                continue

            # excluir grupos comuns de conversa (nao broadcast). Mantem so canais broadcast.
            if is_broadcast and not is_megagroup:
                selecionados[eid] = ent
        except Exception as e:
            log.debug("Ignorando dialog na descoberta: %s", e)

    # incluir obrigatorios (grupo privado Foguetao das Promos + bot), mesmo que nao broadcast
    extras = await resolver_canais(client, obrigatorios)
    for ent in extras:
        try:
            eid = getattr(ent, "id", id(ent))
            # nao incluir destinos
            if chat_id_esta_em_destinos(eid, destino_ids):
                continue
            titulo = (getattr(ent, "title", "") or getattr(ent, "first_name", "") or "").strip()
            if normalizar(titulo) in {normalizar(x) for x in bloqueados_nomes}:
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
        task_portais = None
        try:
            client = TelegramClient(StringSession(session_str), api_id_int, api_hash)
            await client.connect()
            if not await client.is_user_authorized():
                log.error("TELETHON_SESSION invalida/expirada. Gere uma nova com gerar_sessao.py.")
                await client.disconnect()
                return

            entidades = await descobrir_canais_telegram(client)
            if not entidades:
                log.warning("Nenhum canal Telegram descoberto. Usando fallback de dialogs/canais do config.")
                entidades = await resolver_canais(client, CONFIG.get("canais_telegram", []))
                if entidades:
                    log.info("Fallback config: monitorando %d canal(is).", len(entidades))
            else:
                log.info("Monitoramento ao vivo ativo em %d canal(is)/grupo(s) descobertos.", len(entidades))

            destino_ids = ids_chats_destino_telegram()

            # MOTOR 2 paralelo (Pelando/Promobit) enquanto Telethon estiver conectado
            task_portais = asyncio.create_task(motor_pelando_promobit(), name="motor-pelando-promobit")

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
                    # excluir destino (evita loop lendo o proprio grupo/canal)
                    chat_id_ev = getattr(chat, "id", None)
                    try:
                        if chat_id_esta_em_destinos(chat_id_ev, destino_ids):
                            return
                    except Exception:
                        pass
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
                    chave = chave_dedup(texto, link_prod or link_ext or link)
                    async with _get_produtos_async_lock():
                        deve_enviar, preco_anterior_prod, assinatura_prod, reserva_prod = reservar_envio_produto(texto, preco, link_prod or link_ext or link)
                        if not deve_enviar:
                            return
                        if not assinatura_prod and ja_enviado(chave):
                            return
                        link_envio = _limpar_link_para_envio(link_prod or link_ext or link, origem=origem)
                        if not link_envio:
                            log.info("Oferta Telegram descartada sem link valido de loja (%s): %s", origem, link_prod)
                            desfazer_reserva_produto(assinatura_prod, reserva_prod)
                            return
                        preco_atual_q, preco_antigo_q = extrair_preco_atual_e_antigo(limpar_texto_para_analise(texto))
                        alerta = formatar_alerta_telegram(texto, link_envio, preco, origem, tipo=tipo, cupom=cupom, link_cupom=link_cupom if link_cupom != link_envio else None, canal=canal, preco_antigo=preco_antigo_q, preco_anterior_produto=preco_anterior_prod)
                    # tenta foto (baixa bytes e envia via upload no enviar_telegram)
                    foto = None
                    try:
                        if getattr(msg, "photo", None) or getattr(msg, "media", None):
                            buf = io.BytesIO()
                            await client.download_media(msg, file=buf)
                            b = buf.getvalue()
                            if b and len(b) > 1000:
                                foto = b  # bytes; enviar_telegram fara upload
                    except Exception as e:
                        log.debug("Sem foto no Telegram MTProto: %s", e)
                        foto = None
                    destino = destino_telegram_para(texto)
                    if not enviar_telegram(caption=alerta, origem=origem, foto=foto, chat_id=destino):
                        desfazer_reserva_produto(assinatura_prod, reserva_prod)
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
                if task_portais:
                    task_portais.cancel()
                    try:
                        await task_portais
                    except Exception:
                        pass
            except Exception:
                pass
            try:
                if client:
                    await client.disconnect()
            except Exception:
                pass


# --------------------- MOTOR 2: BUSCA PARALELA (Pelando + Promobit) ---------------------

PORTAL_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
    "Accept-Language": "pt-BR,pt;q=0.9,en-US;q=0.8,en;q=0.7",
    "Cache-Control": "no-cache",
    "Pragma": "no-cache",
    "Connection": "keep-alive",
    "Upgrade-Insecure-Requests": "1",
}


DOMINIOS_IGNORADOS_OFERTA = {
    "pelando.com.br", "promobit.com.br", "whatsapp.com", "wa.me",
    "telegram.me", "t.me", "facebook.com", "instagram.com", "twitter.com", "x.com",
    "youtube.com", "tiktok.com", "linkedin.com", "pinterest.com",
    "google.com", "play.google.com", "apps.apple.com", "gstatic.com",
    "cloudflare.com", "doubleclick.net", "google-analytics.com",
    "promoninja.com", "promoninja.com.ar", "ideas.userback.io",
}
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
        hosts_ml = ("mercadolivre.com.br", "mercadolivre.com", "mercadolibre.com")
        if any(host == h or host.endswith("." + h) for h in hosts_ml):
            if host.startswith("social."):
                return True
    except Exception:
        pass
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
        if host in {"amzn.to", "meli.la", "bit.ly", "t.co", "tinyurl.com", "encurtador.com.br", "cutt.ly"} or host.endswith(".meli.la"):
            return False
        p = urlparse(str(url))
        path = (p.path or "").lower()
        if not path or path == "/":
            return False
        if any(x in path for x in ("/login", "/cadastro", "/entrar", "/register", "/carrinho", "/cart")):
            return False
        if host.endswith("mercadolivre.com.br") or host == "mercadolivre.com" or host.endswith(".mercadolivre.com"):
            if host.startswith("produto.") and "mlb" in path:
                return True
            if path.startswith("/p/") or "/p/mlb" in path:
                return True
            return re.search(r"/mlb-?\d+", path) is not None
        if host.endswith("amazon.com.br") or host == "amazon.com" or host.endswith(".amazon.com"):
            return any(x in path for x in ("/dp/", "/gp/product/", "/gp/aw/d/"))
        if host.endswith("shopee.com.br"):
            return bool(path.strip("/"))
        if host.endswith("magazineluiza.com.br"):
            return path.startswith("/p/") or "/produto/" in path or "/p/" in path
        if host.endswith("kabum.com.br"):
            return "/produto/" in path
        if any(x in path for x in ("/busca", "/search", "/pesquisa", "/categoria", "/categorias")):
            return False
        return bool(path.strip("/"))
    except Exception:
        return False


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
                    "ir para loja", "ir a loja", "ver oferta", "abrir oferta",
                    "acessar oferta", "ver promo", "comprar", "aproveitar",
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


def _extrair_url_direta_de_social(url_social, session, timeout=6):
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


def _resolver_url_loja(candidato, session, timeout=6):
    if _eh_link_redirecionamento_portal(candidato):
        final = ""
        try:
            r = session.get(
                candidato,
                headers=PORTAL_HEADERS,
                timeout=timeout,
                allow_redirects=True,
                stream=True,
            )
            final = getattr(r, "url", "") or ""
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


def resolver_oferta_portal(url_oferta, origem="", session=None, timeout=6):
    """Abre a oferta no Pelando/Promobit e retorna (link_direto_loja, cupom).

    Regra estrita: NUNCA retorna o link do Pelando/Promobit nem link /social/.
    Se nao for possivel resolver a URL direta da loja, retorna ("", cupom) e a
    oferta deve ser descartada.
    """
    fallback = limpar_url_produto(url_oferta)
    if not fallback or not fallback.startswith(("http://", "https://")):
        return "", ""
    if not _eh_url_portal(fallback):
        if _eh_link_produto_direto(fallback):
            return normalizar_link_produto(fallback), ""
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
                direto_social = _extrair_url_direta_de_social(base_url, session, timeout=timeout)
                if direto_social:
                    link_loja = direto_social
            if not link_loja:
                for cand in _extrair_candidatos_url_pagina(html_texto, soup, base_url):
                    link = _resolver_url_loja(cand, session, timeout=timeout)
                    if link and _eh_link_produto_direto(link):
                        link_loja = link
                        break
            if not link_loja:
                for u in _urls_do_next_data(html_texto):
                    _add_social(u)
                for a in soup.find_all("a", href=True):
                    _add_social(a.get("href"))
                for s in sociais:
                    direto_social = _extrair_url_direta_de_social(s, session, timeout=timeout)
                    if direto_social and _eh_link_produto_direto(direto_social):
                        link_loja = direto_social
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


def _limpar_link_para_envio(url, origem=""):
    """Garante que a mensagem final nunca contenha Pelando/Promobit ou /social/.

    Para links de portal, resolve ate a URL direta da loja; se falhar, retorna "".
    Para links externos, apenas limpa e rejeita intermediarios /social/.
    """
    u = limpar_url_produto(url)
    if not u:
        return ""
    if _eh_link_social_intermediario(u):
        return ""
    if _eh_url_portal(u):
        destino, _ = resolver_oferta_portal(u, origem=origem)
        if destino and _eh_link_produto_direto(destino):
            return normalizar_link_produto(destino)
        return ""
    return normalizar_link_produto(u) or u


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
        itens.append({"texto": texto[:1200], "link": href})
        if len(itens) >= max_items:
            break
    return itens


def buscar_pelando(max_items=40):
    urls = [
        "https://www.pelando.com.br/recentes",
        "https://www.pelando.com.br/busca/lenovo%20loq",
        "https://www.pelando.com.br/busca/ideapad%20slim%203",
    ]
    out = []
    for url in urls:
        try:
            r = requests.get(url, headers=PORTAL_HEADERS, timeout=20)
            if r.status_code != 200:
                log.warning("Pelando HTTP %s (%s)", r.status_code, url)
                continue
            soup = BeautifulSoup(r.text, "html.parser")
            for item in _coletar_links_portal(soup, "https://www.pelando.com.br", max_items=max_items):
                texto = item["texto"]
                titulo = cortar_titulo_sujo(texto)
                preco = extrair_preco(texto)
                link = extrair_primeiro_link(texto) or item["link"]
                out.append({
                    "texto": texto,
                    "titulo": titulo,
                    "preco": preco,
                    "link": link,
                    "link_cupom": extrair_link_cupom(texto),
                    "cupom": extrair_cupom(texto),
                    "foto": None,
                    "origem": "Pelando",
                    "canal": "Fonte: Pelando",
                })
        except Exception as e:
            log.warning("Falha Pelando (%s): %s", url, e)
    # dedup por URL limpa (sem query/fragmento)
    uniq = []
    seen = set()
    for it in out:
        k = url_limpa_dedup(it.get("link") or "") or (it.get("titulo") or it.get("texto", ""))[:200]
        if k in seen:
            continue
        seen.add(k)
        uniq.append(it)
    log.info("Pelando: %d item(ns) extraido(s)", len(uniq[:max_items]))
    return uniq[:max_items]


def buscar_promobit(max_items=40):
    urls = ["https://www.promobit.com.br/promocoes/"]
    out = []
    for url in urls:
        try:
            r = requests.get(url, headers=PORTAL_HEADERS, timeout=20)
            if r.status_code != 200:
                log.warning("Promobit HTTP %s (%s)", r.status_code, url)
                continue
            soup = BeautifulSoup(r.text, "html.parser")
            for item in _coletar_links_portal(soup, "https://www.promobit.com.br", max_items=max_items):
                texto = item["texto"]
                preco = extrair_preco(texto)
                link = extrair_primeiro_link(texto) or item["link"]
                out.append({
                    "texto": texto,
                    "preco": preco,
                    "link": link,
                    "link_cupom": extrair_link_cupom(texto),
                    "cupom": extrair_cupom(texto),
                    "foto": None,
                    "origem": "Promobit",
                    "canal": "Fonte: Promobit",
                })
        except Exception as e:
            log.warning("Falha Promobit (%s): %s", url, e)
    uniq = []
    seen = set()
    for it in out:
        k = (it.get("link") or it.get("texto",""))[:200]
        if k in seen:
            continue
        seen.add(k)
        uniq.append(it)
    log.info("Promobit: %d item(ns) extraido(s)", len(uniq[:max_items]))
    return uniq[:max_items]


def processar_e_enviar_portais(itens, limite_envio=None):
    enviados = []
    novos = 0
    avaliados = []
    for ordem, item in enumerate(itens):
        try:
            texto = (item.get("texto") or "").strip()
            if not texto:
                continue
            ok, preco, motivo, tipo = mensagem_elegivel(texto)
            if not ok:
                continue
            prioridade = 0 if tipo == "bug" else 1
            avaliados.append((prioridade, ordem, item, texto, preco, tipo))
        except Exception as e:
            log.debug("Erro avaliando portal: %s", e)
    avaliados.sort(key=lambda x: (x[0], x[1]))
    for _, _, item, texto, preco, tipo in avaliados:
        try:
            link_prod = item.get("link") or extrair_primeiro_link(texto)
            chave = chave_dedup(texto, link_prod or "")
            deve_enviar, preco_anterior_prod, assinatura_prod, reserva_prod = reservar_envio_produto(texto, preco, link_prod or "")
            if not deve_enviar:
                continue
            if not assinatura_prod and ja_enviado(chave):
                continue
            preco_atual_q, preco_antigo_q = extrair_preco_atual_e_antigo(limpar_texto_para_analise(texto))
            origem = item.get("origem") or "Portal"
            canal = item.get("canal") or f"Fonte: {origem}"
            link_destino, cupom_pagina = resolver_oferta_portal(link_prod or "", origem=origem)
            link_destino = _limpar_link_para_envio(link_destino, origem=origem)
            if not link_destino or not _eh_link_produto_direto(link_destino):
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
            destino = destino_telegram_para(texto)
            if enviar_telegram(caption=alerta, origem=origem, foto=foto, chat_id=destino):
                novos += 1
                enviados.append({"origem": origem, "preco": preco, "tipo": tipo, "link": link_prod, "link_loja": link_destino, "cupom": cupom, "trecho": limpar_nome_produto(texto)[:140]})
                if limite_envio is not None and novos >= limite_envio:
                    break
            else:
                desfazer_reserva_produto(assinatura_prod, reserva_prod)
        except Exception as e:
            log.debug("Erro processando portal: %s", e)
    return novos, enviados


async def motor_pelando_promobit():
    log.info("Motor Pelando/Promobit ATIVO (poll 30s).")
    while True:
        try:
            itens = []
            # executar scraping bloqueante em thread para nao travar loop asyncio
            try:
                itens.extend(await asyncio.to_thread(buscar_pelando, 40))
            except Exception as e:
                log.warning("Falha ciclo Pelando: %s", e)
            try:
                itens.extend(await asyncio.to_thread(buscar_promobit, 40))
            except Exception as e:
                log.warning("Falha ciclo Promobit: %s", e)
            novos, _ = await asyncio.to_thread(processar_e_enviar_portais, itens, None)
            if novos:
                log.info("Pelando/Promobit: %d alerta(s) novo(s)", novos)
            else:
                log.info("Pelando/Promobit: ciclo sem alertas novos (extraidos=%d)", len(itens))
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.error("Erro motor Pelando/Promobit (ciclo isolado): %s", e)
        await asyncio.sleep(30)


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
        ok, preco_avaliado, motivo, tipo = avaliar_oferta(titulo, preco=preco, preco_antigo=original)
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
    avaliados = []
    for ordem, item in enumerate(itens):
        try:
            ok, preco, tipo = item_elegivel_ml(item, item.get("fonte_tipo", "notebook"))
            if not ok:
                continue
            prioridade = 0 if tipo == "bug" else 1
            avaliados.append((prioridade, ordem, item, preco, tipo))
        except Exception as e:
            log.debug("Erro avaliando item ML: %s", e)
    avaliados.sort(key=lambda x: (x[0], x[1]))
    for _, _, item, preco, tipo in avaliados:
        try:
            titulo = str(item.get("title") or "").strip()
            item_id = str(item.get("id") or "")
            permalink = str(item.get("permalink") or "")
            if not permalink and item_id:
                permalink = f"https://produto.mercadolivre.com.br/{item_id}"
            link_envio = _limpar_link_para_envio(permalink, origem="Mercado Livre")
            if not link_envio or not _eh_link_produto_direto(link_envio):
                log.info("Oferta ML descartada sem URL direta de produto: %s", permalink)
                continue
            chave = chave_dedup(titulo, link_envio)
            deve_enviar, preco_anterior_prod, assinatura_prod, reserva_prod = reservar_envio_produto(titulo, preco, link_envio)
            if not deve_enviar:
                continue
            if not assinatura_prod and ja_enviado(chave):
                continue

            canal = "Mercado Livre"
            preco_antigo_ml = None
            if tipo == "queda":
                try:
                    orig = float(item.get("original_price"))
                    if orig > float(preco):
                        preco_antigo_ml = orig
                except Exception:
                    preco_antigo_ml = None
            alerta = formatar_alerta_telegram(titulo, link_envio, preco, f"{origem_label}", tipo=tipo, canal=canal, preco_antigo=preco_antigo_ml, preco_anterior_produto=preco_anterior_prod)
            foto = item.get("image")
            destino = destino_telegram_para(titulo)
            if enviar_telegram(caption=alerta, origem=f"Mercado Livre {tipo}", foto=foto, chat_id=destino):
                novos += 1
                enviados.append({"titulo": titulo, "preco": preco, "tipo": tipo, "link": link_envio})
                if limite_envio is not None and novos >= limite_envio:
                    break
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
    avaliados = []
    for ordem, item in enumerate(itens):
        try:
            texto = item.get("texto") or ""
            ok, preco, motivo, tipo = mensagem_elegivel(texto)
            if not ok:
                continue
            prioridade = 0 if tipo == "bug" else 1
            avaliados.append((prioridade, ordem, item, texto, preco, tipo))
        except Exception as e:
            log.debug("Erro avaliando TG web: %s", e)
    avaliados.sort(key=lambda x: (x[0], x[1]))
    for _, _, item, texto, preco, tipo in avaliados:
        try:
            canal = item.get("canal", "telegram")
            link = item.get("link") or ""
            chave = chave_dedup(texto, item.get("link") or "")
            deve_enviar, preco_anterior_prod, assinatura_prod, reserva_prod = reservar_envio_produto(texto, preco, link)
            if not deve_enviar:
                continue
            if not assinatura_prod and ja_enviado(chave):
                continue
            origem = f"Telegram web @{canal}"
            link_envio = _limpar_link_para_envio(link, origem=origem)
            if not link_envio:
                log.info("Oferta TG web descartada sem link valido de loja (%s): %s", origem, link)
                desfazer_reserva_produto(assinatura_prod, reserva_prod)
                continue
            preco_atual_q, preco_antigo_q = extrair_preco_atual_e_antigo(limpar_texto_para_analise(texto))
            alerta = formatar_alerta_telegram(
                texto, link_envio, preco, origem, tipo=tipo,
                cupom=item.get("cupom"), link_cupom=item.get("link_cupom"), canal=f"@{canal}",
                preco_antigo=preco_antigo_q, preco_anterior_produto=preco_anterior_prod
            )
            destino = destino_telegram_para(texto)
            if enviar_telegram(caption=alerta, origem=origem, foto=item.get("foto"), chat_id=destino):
                novos += 1
                enviados.append({"canal": canal, "preco": preco, "tipo": tipo, "link": link_envio, "trecho": limpar_nome_produto(texto)[:140]})
                if limite_envio is not None and novos >= limite_envio:
                    break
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
    # MOTOR 2 antigo (ML HTML) desativado por bloqueio anti-bot no Render.
    # Busca paralela ativa agora roda via asyncio.create_task (Pelando/Promobit) dentro do motor_telegram.
    # t = threading.Thread(target=motor_mercadolivre, name="motor-ml", daemon=True)
    # t.start()

    api_id = os.getenv("API_ID", "").strip()
    api_hash = os.getenv("API_HASH", "").strip()
    session_str = os.getenv("TELETHON_SESSION", "").strip()
    telethon_ativo = bool(api_id and api_hash and session_str)

    # fallback web publico so quando Telethon nao estiver ativo
    if not telethon_ativo:
        t_web = threading.Thread(target=motor_telegram_web, name="motor-tg-web", daemon=True)
        t_web.start()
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

    t2 = threading.Thread(target=run_tg, name="motor-telegram", daemon=True)
    t2.start()
    log.info("Motores iniciados (ML HTML%s + TG MTProto)." % ("" if telethon_ativo else " + TG web"))


if __name__ == "__main__":
    try:
        iniciar_motores()
        port = int(os.getenv("PORT", "8080"))
        app.run(host="0.0.0.0", port=port, debug=False, use_reloader=False)
    except Exception as e:
        log.error("Falha fatal no boot: %s", e)
        while True:
            time.sleep(60)
