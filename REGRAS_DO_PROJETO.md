# [v10.3] REGRA SO_BUG (>= 60% OFF COMPROVADO) E ENRIQUECIMENTO CURTO

- **SO_BUG ampliado (somente com >= 60% OFF comprovado, preco original e atual numericos validos):** cafe consumivel (capsula, grao, po, soluvel, moido, torrado, coffee alimenticio, cappuccino, espresso/expresso em bebida/sache), pet (coisas de pet, racao seca/umida/sache/pate, medicacao/antipulgas/vermifugo), bebidas e comida (bebidas em geral, alcoolicas: whisky, cachaca, vinho, cerveja, gin, vodka, licor; alimentos/condimentos/adocantes como damasco, ketchup, xylitol) e dispositivos/optica (Alexa, Echo Show, Echo Dot, Fire Stick, Amazfit, Starlink, roteador sem fio / Wi-Fi, camera e lentes de camera/fotografia).
- **Cafeteira** permanece em SO_BUG e nao e confundida com cafe consumivel.
- **Cor cafe** nao bloqueia roupa, calcado, bolsa ou movel quando nao ha termo de alimento/bebida.
- **Sem bypass cego:** palavra "bug" nao libera filtros; a rota expressa e apenas o bug real comprovado (>= 60% com preco original e atual numericos). Camisa de time/torcedor/selecao so passa no bug real; demais roupas seguem o fluxo normal.
- **Preco ausente / meli.la / /sec/:** nao mata na hora; tenta enriquecimento curto (3.0-3.5s, Semaphore(4); 3.2s no codigo) e so bloqueia por falta de preco onde o teto/bug exigir. ML nao e descartado por 403/timeout.
- **Logs [FLUXO]** centralizados com Status=ENVIADO ou Status=BARRADO: motivo.
- **Versao:** `BOT_VERSION = "v10.3"` em `app.py`, `monitor.py`, `subir.ps1`, `REGRAS_DO_PROJETO.md`; `"bot_version": "v10.3"` em `config.json`.

# [v9.7] Regras Invioláveis do Projeto

## 0. LEIS PÉTREAS IMUTÁVEIS DO PROJETO (NUNCA ALTERAR OU SOBRESCREVER)
- **LEI PÉTREA 1 (TRAVAS & BLOQUEIOS SÃO SOBERANOS DO USUÁRIO):** Todas as travas e bloqueios são gerenciados exclusivamente pelo usuário no menu `🔒 Travas & Bloqueios` dentro do `/comandos`. Não existe trava hardcoded no código-fonte; todo e qualquer bloqueio/trava do bot DEVE existir exclusivamente na lista dinâmica sincronizada com a mensagem fixada `BACKUP_FILTROS_DINAMICOS` no Telegram. Se o usuário apagar uma trava pelo botão `🔒 Travas & Bloqueios` no Telegram, o código JAMAIS deve recriar ou re-injectar aquela trava no próximo reinício ou deploy! Apenas se `BACKUP_FILTROS_DINAMICOS` ainda não existir pela primeira vez, inicializa a base sem `Comida/Limpeza` e `Kit Limpeza`.
- **LEI PÉTREA 2 (ZERO REPETIÇÃO — SÓ REENVIA SE PREÇO NUMÉRICO BAIXAR, APAGANDO A ANTERIOR):** É estritamente proibido repetir qualquer promoção já enviada no mesmo dia (por ID da loja, URL limpa ou título normalizado), especialmente se vier sem preço (`Preço no link` / `preco <= 0`). A ÚNICA exceção permitida é quando o mesmo produto voltar com **preço numérico confirmado menor** (`preco_atual > 0` e `preco_atual <= preco_anterior * 0.95`), caso em que o bot **DEVE apagar a mensagem anterior (`delete_message`)** antes de enviar a nova com o valor atualizado.
- **LEI PÉTREA 3 (NUNCA LER O PRÓPRIO GRUPO NEM MENSAGENS DO BOT):** O bot nunca lê mensagens dos grupos de destino (`Promos`, `Promos doida`, `@Promos`, `CHAT_ID`) nem mensagens próprias, e nunca exibe `(Canal: @Promos)`.
- **LEI PÉTREA 4 (DESIGN PADRÃO IMUTÁVEL — SEMPRE COM FOTO + LEGENDA LIMPA):** Nunca altere o layout acordado das notificações: **Foto do produto** (buscar `og:image` / imagem da página da loja se a fonte não trouxer foto) + legenda limpa exatamente nesta ordem:
  `🔥 OFERTA ENCONTRADA`
  `<Nome limpo do produto>`

  `R$ <Valor>`

  `<Link direto e limpo da loja>`

  `(Canal: @...)` ou `(Fonte: ...)`
- **LEI PÉTREA 5 (SEMPRE LINK DIRETO E LIMPO DA LOJA — ZERO AGREGADOR, ENCURTADOR OU SDK):** Nunca envie links de Pelando, Gatry, Promobit, Hardmob, encurtadores (`encurtos.com`, `amzlink.to`, `bit.ly`, `meli.la`, `amzn.to`, `s.click.*`, `shope.ee`), links de telemetria (`deo.shopeemobile.com`, `shopee-trackingsdk`) ou URLs gigantes com `?gads_t_sig=` / `utm_` / `tag=`. Sempre normalize para a URL curta oficial da loja (`https://shopee.com.br/product/<shopid>/<itemid>`, `https://www.amazon.com.br/dp/<ASIN>`, `https://www.mercadolivre.com.br/p/<MLB>`, etc.); se não resolver até uma página real de produto da loja, **descarte a oferta imediatamente**.
- **LEI PÉTREA 6 (PESQUISA AUTOMÁTICA CONTÍNUA 24H POR DIA — NUNCA PARAR):** Os loops de busca nas lojas diretas (Mercado Livre e KaBuM!), nos sites agregadores (Gatry, Pelando, Promobit, Hardmob) e no monitoramento dos canais do Telegram DEVEM rodar automaticamente 24 horas por dia, 7 dias por semana, com watchdog de auto-reinício caso qualquer tarefa pare, e keep-alive HTTP contínuo para impedir que o servidor do Render hiberne.
- **LEI PÉTREA 7 (SOBERANIA DOS FILTROS USUÁRIO):** Os filtros e travas criados, editados ou removidos pelo usuário no Telegram (`BACKUP_FILTROS_DINAMICOS`) são SOBERANOS. O código NUNCA pode apagar, resetar ou sobrescrever travas definidas pelo usuário durante reinicializações ou deploys. Ao iniciar no Render, leia a mensagem fixada `BACKUP_FILTROS_DINAMICOS` como base principal. Se o usuário já salvou filtros lá, **PRESERVE 100% deles exatamente como o usuário configurou** (apenas adicione novos termos padrão se a lista estiver completamente vazia, nunca removendo nada que o usuário cadastrou).
- **LEI PÉTREA 8 (PAINEL `/comandos` INTOCÁVEL — SEM ALTERAÇÕES NÃO AUTORIZADAS):** É proibido alterar o painel `/comandos`, seus botões inline, textos de menu, emojis, estrutura ou o `BACKUP_FILTROS_DINAMICOS` sem pedido expresso do usuário. Correções de captura, varredura, timeout, links, foto ou travas jamais podem modificar o painel.

- **LEI PÉTREA 9 (Bloqueios Inexequíveis via Telegram/Site):** JAMAIS, EM NENHUMA HIPÓTESE, uma mensagem vinda de canal do Telegram (Telethon) ou de qualquer site/agregador pode ignorar um filtro ou regra de bloqueio ativo. Se o item bater em qualquer regra de bloqueio (BLOQUEIO_TOTAL, SO_BUG sem >= 60% OFF comprovado ou acima do teto de preço), ele DEVE ser descartado imediatamente. Zero exceções, zero atalhos, zero modo VIP.

## REGRA ABSOLUTA DE BACKUP ESTÁVEL INTOCÁVEL
- O arquivo `Projeto Jarvis\BACKUP_ESTAVEL_INTOCAVEL.zip` contém a versão estável com o painel e o `BACKUP_FILTROS_DINAMICOS` funcionando e **NUNCA** deve ser sobrescrito, apagado ou modificado automaticamente; alterações nele só com pedido explícito do usuário.
- Zips intermediários antigos (`Backup_Completo_Bot_Telegram_Jarvis_v9.*.zip`) devem ser removidos da pasta `Projeto Jarvis`, mantendo o backup estável intacto.
- Após validar uma correção em produção (`status: live`), salvar a versão validada em `Projeto Jarvis\BACKUP_PRODUCAO_ATUAL.zip` sem tocar no `BACKUP_ESTAVEL_INTOCAVEL.zip`.

## [v9.7] BOT INSTANTÂNEO: SITES EM PARALELO, FOTO 1.5s E ESCUTA AO VIVO

- **Sites 100% em paralelo:** o ciclo dos sites da internet executa Gatry, Pelando, Promobit, Hardmob, Adrenaline For Sale, Pechinchou, KaBuM!, Mercado Livre, Amazon, Magalu e Shopee simultaneamente com `asyncio.gather(..., return_exceptions=True)`, reduzindo o ciclo de ~30s para ~3-4s. O ciclo de pesquisa 24h do `monitor.py` também roda suas fontes em paralelo com o mesmo `asyncio.gather(..., return_exceptions=True)`.
- **Foto externa com limite rígido de 1.5s:** a captura de `og:image` (e download da imagem) é abortada ao passar de 1.5s e a oferta é enviada imediatamente via `sendMessage` com a mesma legenda limpa.
- **Escuta ao vivo prioritária:** `events.NewMessage` dispara imediatamente sem fila, em `asyncio.create_task`, e o reforço de histórico dos canais foi ajustado para 60 segundos com 4 mensagens por canal, sem competir por CPU com a escuta ao vivo no Render gratuito.
- **Versão:** `BOT_VERSION = "v9.9"` em `app.py`, `monitor.py`, `subir.ps1` e `REGRAS_DO_PROJETO.md`; `"bot_version": "v9.9"` em `config.json`.

## [v9.6] FALLBACK DE TEXTO, TIMEOUT 5s, TETO SMART TV 1000, PREÇO UNITÁRIO E TÍTULO LIMPO

- **Fallback de envio:** se a loja bloquear `og:image` ou o `sendPhoto` falhar, a oferta é enviada imediatamente via `sendMessage` com a mesma legenda limpa, em `app.py` e `monitor.py`; nenhuma oferta válida é descartada por foto.
- **Timeout do link aprovado:** o desencurtamento final do link aprovado usa `timeout=5.0s`, mantendo o filtro rápido em 0ms (travas e repetição do dia) antes de qualquer HTTP.
- **Trava numérica automática:** trava com nome terminando em preço (ex.: `Smart TV 1000`) vira automaticamente o termo `Smart TV` com teto `Máx. R$ 1.000,00`, bloqueando qualquer Smart TV / TV acima de R$ 1.000,00.
- **Preço unitário e título:** valores entre parênteses seguidos de `cada` / `un` / `unidade` (ex.: `(7,12 cada)`) são ignorados, priorizando o preço principal; o título corta sobras `programe e poupe`, `cancele quando quiser` e `no pix`.
- **Versão:** `BOT_VERSION = "v9.6"` em `app.py`, `monitor.py`, `subir.ps1` e `REGRAS_DO_PROJETO.md`; `"bot_version": "v9.6"` em `config.json`. A regra de versionamento é subir +0.1 a cada atualização.

## [v9.5] PESQUISA CONTÍNUA 24H, BOTÕES E FALLBACK DE FOTO

- **Watchdog de pesquisa 24h:** `watchdog_pesquisa_24h` roda em segundo plano verificando a cada 30 segundos se as tasks de pesquisa nas lojas/agregadores, monitoramento Telethon 24h e keep-alive estão vivas (`not task.done()`); se qualquer task cair por exceção ou rede, é reiniciada automaticamente sem parar o bot.
- **Botões `🔎 Varredura Agora` e `🐛 Buscar Bugs`:** respondem imediatamente ao clique, enviam a mensagem `"🔎 Iniciando varredura / busca por bugs em tempo real..."`, executam a varredura em tarefa assíncrona protegida (`asyncio.create_task` + `try...except` + `asyncio.wait_for(..., timeout=45)`) e SEMPRE editam/enviam um relatório completo com ofertas analisadas, enviadas, barradas por travas/repetição e eventual erro técnico.
- **Fallback de foto:** em `enviar_oferta_blindada(...)`, se a oferta já veio com foto, envia como foto; se veio sem foto, tenta buscar `og:image` com `timeout=3s`; se a loja bloquear ou o Telegram recusar a imagem (`BadRequest`), faz fallback automático para `send_message` mantendo a mesma legenda limpa e o link curto da loja, sem descartar ofertas válidas.
- **Versão:** `BOT_VERSION = "v9.5"` em `app.py`, `monitor.py`, `subir.ps1` e `REGRAS_DO_PROJETO.md`; `"bot_version": "v9.5"` em `config.json`. As 5 Leis Pétreas anteriores e todas as 29 travas permanecem 100% intactas.

## [v9.4] AUDITORIA DE EMERGÊNCIA — AUTO-LEITURA, ANTI-REPETIÇÃO, TRAVAS, LINKS E COLETORES

- **Auto-leitura zero:** o listener Telethon (`events.NewMessage`), o varredor de canais e o processamento de mensagens ignoram imediatamente mensagens de qualquer grupo/chat de destino (`TELEGRAM_CHAT_ID`, `TELEGRAM_CHAT_ID_NOTEBOOKS`, `DESTINO_CHAT_IDS`, grupos ativos e chats `Promos` / `Promos doida` / `@Promos`), mensagens do próprio bot (`event.out`, `msg.out`, remetente = conta logada) e textos com marcadores próprios (`OFERTA ENCONTRADA`, `Preço no link`, `Fonte:`, `(Canal:`, `BACKUP_FILTROS_DINAMICOS`).
- **Título limpo:** prefixos repetidos de `OFERTA ENCONTRADA`, `ALERTA PRIORITÁRIO`, `PRIORIDADE MÁXIMA`, `OFERTA EXCLUSIVA` e emojis duplicados são removidos recursivamente antes de salvar/enviar.
- **Anti-repetição diária blindada:** dicionário persistente `enviados_hoje.json` indexado por ID canônico da loja (`amazon:<ASIN>`, `ml:<MLB>`, `ali:<ITEM_ID>`, `shopee:<shopid>_<itemid>`, `kabum:<CODIGO>`, `magalu:<ID>`), URL limpa canônica sem query string e assinatura normalizada do título. Sob lock global, se qualquer chave já existir hoje: sem preço (`None`/`<= 0`) ou preço `>=` anterior bloqueia 100% (`bloqueado_repetido_hoje`); só reenvia e apaga a mensagem anterior se houver preço numérico e queda real `>= 5%` (`preco_atual <= preco_anterior * 0.95`). Reserva gravada dentro do lock antes do `send_photo`/`send_message` e desfeita só em erro de envio.
- **Rate-limit global:** no máximo 1 oferta a cada 3 segundos para o Telegram.
- **Função única obrigatória:** `validar_travas_e_bloqueios(titulo, preco, preco_original, categoria)` é chamada imediatamente antes do envio em 100% dos pipelines (Telethon, Varredura Agora, Mercado Livre, KaBuM!/Open Box, Gatry, Pelando, Promobit, Hardmob). Consulta APENAS os itens presentes na lista dinâmica do usuário (`🔒 Travas & Bloqueios` sincronizada com `BACKUP_FILTROS_DINAMICOS` no Telegram). Para cada item cadastrado pelo usuário lá, aplica o modo que o usuário escolheu no menu (`Bloqueio Total`, `Máx. R$ X` ou `Só Bug`), usando casamento inteligente de sinônimos apenas para os itens que **estiverem ativos** naquela lista do usuário. Produtos livres (fora da lista do usuário) são enviados sem exigir porcentagem fixa (`desconto_minimo_percentual = 0`). Não existem travas hardcoded no código - o sistema não recria travas removidas pelo usuário em reinicializações ou deploys.
- **Travas padrão + backup fixado:** Ao iniciar no Render, o sistema lê a mensagem fixada `BACKUP_FILTROS_DINAMICOS` no Telegram como a base principal de travas. Se o usuário já salvou filtros lá, **PRESERVE 100% deles exatamente como o usuário configurou** (apenas adiciona novos termos padrão se a lista estiver completamente vazia, nunca removendo nada que o usuário cadastrou). Se `BACKUP_FILTROS_DINAMICOS` ainda não existir, inicia a base sem `Comida/Limpeza` e `Kit Limpeza`. O usuário tem controle total para adicionar, editar ou remover travas pelo menu `🔒 Travas & Bloqueios` no Telegram; remoções são definitivas e não são recriadas automaticamente. O merge entre travas padrão e do usuário segue a filosofia de "complete what's missing, never override what the user set".
- **Links diretos da loja:** toda URL passa pelo resolvedor HTTP (`allow_redirects=True`, User-Agent de navegador, timeout 5s) desembrulhando agregadores e encurtadores (`encurtos.com`, `amzlink.to`, `amzn.to`, `meli.la`, `shope.ee`, `bit.ly`, `tinyurl.com`, `cutt.ly`, `s.click.aliexpress.com`, etc.), limpa parâmetros de rastreio (`tag=`, `utm_*`, `aff_*`, `pd_rd_*`, `pf_rd_*`) e descarta com `bloqueado_link_nao_resolvido` se o domínio final ainda for encurtador, agregador ou `t.me/`.
- **Coletores isolados:** cada fonte roda em `try...except` individual para que erro/timeout de uma loja nunca interrompa as demais; keep-alive do Render ativo; `BOT_VERSION = "v9.4"`.

## REGRA ABSOLUTA DE DESIGN DO PAINEL `/comandos`
O design, o texto, os emojis, a estrutura e os 7 botões do painel `/comandos` estão aprovados e **NUNCA** devem ser alterados por iniciativa própria.

O agente **SOMENTE** poderá alterar qualquer parte do design quando o usuário escrever **expressamente** no comando algo como *"Eu quero mudar tal coisa no design"*. Caso contrário, mantenha sempre intacto este padrão exato:
- Linha 1: `🔔 Monitorar Produto` | `🚨 Só Quando For Bug`
- Linha 2: `⚡ Pesquisar Só Bugs` | `⛔ Bloqueios`
- Linha 3: `🔎 Varredura Agora` | `🔒 Travas & Bloqueios (N)`
- Linha 4: `🗑 Limpar Todos os Filtros`

O único item que muda automaticamente a cada entrega é a tag de versão no cabeçalho (`[v8.6]`, `[v8.7]`...).

## TRAVAS & BLOQUEIOS v9.5 (100% Gerenciável pelo Usuário)

### Como funciona
Todas as travas e bloqueios são gerenciados exclusivamente pelo usuário através do menu `🔒 Travas & Bloqueios` no Telegram (`/comandos`). O sistema consulta APENAS a lista dinâmica sincronizada com a mensagem fixada `BACKUP_FILTROS_DINAMICOS`. O usuário pode:
- Adicionar novas travas com modo `Bloqueio Total`, `Máx. R$ X` ou `Só Bug`
- Editar o valor/teto de qualquer trava existente
- Remover qualquer trava previamente cadastrada
- Selecionar o modo de cada trava (total, faixa de preço, ou somente bug)

As travas do usuário são 100% visíveis, editáveis e removíveis pelo botão **`🔒 Travas & Bloqueios`** dentro do `/comandos`. Se o usuário remover uma trava, ela não será recriada em reinicializações ou deploys.

### Modos de trava
- **Bloqueio Total:** Bloqueia 100% de todas as ofertas correspondentes ao termo, sem exceção.
- **Máx. R$ X:** Bloqueia ofertas cujo preço ultrapassa o limite X definido pelo usuário.
- **Só Bug:** Só libera a oferta se houver desconto real comprovado sobre preço original válido. O limiar de desconto pode ser configurado pelo usuário no menu.

### Integração com Filtros Dinâmicos
A validação única `validar_travas_e_bloqueios(...)` consulta APENAS os itens presentes na lista dinâmica do usuário (`🔒 Travas & Bloqueios`). Para cada item cadastrado pelo usuário lá, aplica o modo que o usuário escolheu no menu (`Bloqueio Total`, `Máx. R$ X` ou `Só Bug`), usando casamento inteligente de sinônimos apenas para os itens que **estiverem ativos** naquela lista do usuário. Exemplo: se `Peças Moto` estiver na lista do usuário, cobre moto/escapamento/capacete; se o usuário apagar `Peças Moto` pelo botão no Telegram, libera imediatamente sem precisar mexer no código.

Não existe mais travas hardcoded no sistema (como bloqueios fixos para `Comida/Limpeza`, `Placa-Mãe`, `Ar Condicionado` etc.) - todas são gerenciadas pelo usuário via `BACKUP_FILTROS_DINAMICOS`.

## LINKS LIMPOS DA LOJA + ANTI-REPETIÇÃO POR ID/ASIN

### Links Diretos Obrigatórios
- Seguir redirects de `meli.la`, `amzn.to`, `s.shopee.com.br`, Gatry e Pelando até a URL final da loja
- **Nunca** enviar link de agregador nem `t.me/`
- Follow redirects até loja oficial antes de qualquer envio

### Deduplicação por ASIN/ID Mesmo Dia
- Usar `asyncio.Lock` para deduplicação por ASIN/ID do produto
- **Não reenviar se `novo_preco >= preco_anterior`** (mesmo dia)
- Usar chave canônica `titulo_sem_acentos_minusculas_stopwords|preço_inteiro` para matching blindado
- Persistir em `alertados.json` e `sent_catalog.json` por canal

## [v9.0] LINKS DIRETOS DA LOJA VENDEDORA

- Toda oferta (agregadores conhecidos como Gatry `/ir/...`, Pelando, Promobit, Hardmob e canais Telegram) deve ter o link resolvido até a **página direta da loja vendedora** via HTTP `allow_redirects=True` com User-Agent real.
- Encurtadores a resolver: `s.click.aliexpress.com`, `a.aliexpress.com`, `meli.la`, `mercadolivre.com/sec/...`, `amzn.to`, `amzn.xetlinks.com`, `s.shopee.com.br`, `shope.ee`, `divulgador.magalu.com`, `bit.ly`.
- Limpar parâmetros de rastreamento: `tag=`, `utm_*`, `aff_*`, `pd_rd_*`, `pf_rd_*`.
- Se após resolver o domínio ainda for agregador, encurtador não resolvido ou `t.me/` → **descartar** a oferta com motivo `bloqueado_link_nao_resolvido`.
- Nunca enviar link de agregador, encurtador não resolvido ou `t.me/`.

## [v9.0] COLETOR KABUM (API PÚBLICA, ASSÍNCRONO LEVE)

- Coletor no `monitor.py` consultando a API pública `servicespub.prod.api.aws.grupokabum.com.br` (ofertas/home e open-box), rodando a cada **4 minutos** com `timeout=10s`, sem bloquear o loop principal (`asyncio.to_thread`).
- Passa obrigatoriamente pelas mesmas travas (`🔒 Travas & Bloqueios` / filtros dinâmicos + limites por categoria).
- Gera link direto `https://www.kabum.com.br/produto/<codigo>`.
- **Não** fazer scraping direto na Pichau (Cloudflare); capturar Pichau via agregadores/canais.

## [v9.0] ANTI-REPETIÇÃO DUPLA + ASSINATURA DE MODELO

- Deduplicar simultaneamente por:
  1. ID canônico da loja: `amazon:<ASIN>`, `ml:<MLB>`, `ali:<ITEM_ID>`, `shopee:<ID>`, `kabum:<CODIGO>`.
  2. Assinatura do modelo (marca + código, ex.: `lenovo xt53`, `lenovo gm2 pro`), ignorando ruído como `2x`, `kit`, `com moedas`, `no app`, `fone bluetooth`.
- Usar `asyncio.Lock` no caminho assíncrono de decisão/envio.
- Se ID ou modelo já foi enviado hoje:
  - `novo_preco >= preco_anterior` → bloquear com `bloqueado_repetido_hoje`.
  - `novo_preco < preco_anterior` → apagar a mensagem anterior (`bot.delete_message` / `deleteMessage`) **ANTES** de postar a nova oferta, somente se a queda real for **> 5%** (queda <= 5% também bloqueia).

## [v9.0] TRAVA FONE DE OUVIDO

- `Fone`, `Earbuds` e `TWS` respeitam a trava ativa `Fone de Ouvido (Máx. R$ 40,00)` (sinônimos reconhecidos pela trava e limite padrão R$ 40,00 no `app.py` e `monitor.py`).

## [v9.1] TRAVAS PADRÃO RESTAURADAS + MERGE COM BACKUP FIXADO

- `app.py` e `monitor.py` mantêm `_TRAVAS_SISTEMA_PADRAO` / `TRAVAS_SISTEMA_PADRAO` com as 29 travas padrão restauradas.
- **Máx. R$ (bloqueia acima do limite):** `Micro-ondas` R$ 100,00, `Liquidificador` R$ 100,00, `Parfum` R$ 100,00, `perfume` R$ 100,00, `Relógio` R$ 100,00, `Fone de Ouvido` R$ 40,00.
- **Só Bug:** `Jogos de pc`, `Microfone`, `Nintendo Switch`, `Ar Condicionado`, `Gabinete`, `Frigobar`, `iPhone`, `Fechadura Digital`, `Cafeteira`, `Livro`, `Brinquedo`, `Comida/Limpeza`, `Ventoinha`, `Ventilador`, `Headset`, `Teclado`, `Pneu`, `Processador`, `Monitor`, `Peças Auto`, `Jogos / Mídia Física`, `Placa-Mãe` e `Acessório / Peça`.
- Todas aparecem em `🔒 Travas & Bloqueios` no `/comandos`, com `✏️` para editar (valor, `bug`, `total`, `liberar`) e `🗑️` para remover; nenhuma trava ativa pode ficar oculta fora dessa lista.
- No boot do Render, `_sincronizar_filtros_ao_iniciar()` faz união (merge) entre as travas padrão do código e as travas salvas na mensagem fixada `BACKUP_FILTROS_DINAMICOS` no Telegram: nunca apaga itens existentes, apenas completa os que faltarem, grava `filtros_dinamicos.json` e atualiza a mensagem fixada.
- Remoções/liberações usam `liberados_override` como tombstone para a trava padrão não voltar no próximo boot; o `monitor.py` lê `filtros_dinamicos.json` (`bloqueados_ate`, `bloqueados_acima`, `bloqueados_total` e `travas_so_bug`) e aplica as travas também no coletor KaBuM.

## [v9.2] SEM PERCENTUAL MÍNIMO FIXO PARA OFERTAS GERAIS LIVRES

- `config.json`, `app.py` e `monitor.py` usam `"desconto_minimo_percentual": 0`, `"preco_original_minimo": 0` e `"preco_minimo_seguranca": 10`.
- Ofertas ou quedas de preço de produtos que **não** caem em nenhuma trava de `🔒 Travas & Bloqueios` são enviadas imediatamente, sem exigir desconto percentual ou preço original mínimos.
- As 29 travas de `🔒 Travas & Bloqueios`, seus modos (`Bloqueio Total`, `Máx. R$ X`, `Só Bug`) e a sincronização de `BACKUP_FILTROS_DINAMICOS` permanecem inalterados.
- Continua valendo a deduplicação: oferta repetida no mesmo dia pelo mesmo preço ou mais caro não é reenviada.

## [v9.3] ENCURTADORES NÃO RESOLVIDOS + RESERVA ATÔMICA DE ENVIO

- `app.py` e `monitor.py` reconhecem e tentam resolver `amzlink.to`, `*.to`, `*.la`, `*.ee`, `s.click.*`, `bit.ly`, `tinyurl.com`, `cutt.ly` e `linktr.ee` até a URL final de loja permitida (`amazon.com.br/dp/<ASIN>`, `mercadolivre.com.br`, `aliexpress.com`, `shopee.com.br`, `kabum.com.br`, `magazineluiza.com.br`).
- Se o encurtador não resolver até uma URL direta de loja, a oferta é descartada com `bloqueado_encurtador_nao_resolvido`; nenhum link de encurtador é enviado.
- O envio usa um lock global e reserva atômica antes de `send_photo`/`send_message`: verifica a chave canônica (`amazon:<ASIN>`, `ml:<MLB>`, etc.) **ou** a assinatura normalizada do título no histórico do dia, marca como `em_envio`, confirma como `enviado` no sucesso e remove a reserva somente se o envio falhar com erro.
- A assinatura normalizada remove acentos, promoções como `"pra voce que empresta..."`, `"oferta exclusiva..."` e percentuais como `"(-52%)"` (ex.: `sparta maleta ferramentas 129 pecas`).
- As 29 travas de `🔒 Travas & Bloqueios`, os limiares livres da v9.2 (`0/0/10`) e o design do `/comandos` permanecem intactos.

## DEPLOY [v9.4]
- `BOT_VERSION = "v9.4"` em `app.py`, `monitor.py`, `subir.ps1` e `REGRAS_DO_PROJETO.md`; `"bot_version": "v9.4"` em `config.json`.
- `python -m py_compile app.py monitor.py` antes de subir.
- `powershell -ExecutionPolicy Bypass -File .\subir.ps1` e acompanhar até `status: live` no Render (`srv-dchkk16q1p3s73cssi00`) respondendo `versao: v9.4`.
- Backup completo: `Projeto Jarvis\Backup_Completo_Bot_Telegram_Jarvis_v9.4.zip`.

## DEPLOY [v9.3]

### Atualizações necessárias
- `BOT_VERSION = "v9.3"` em `app.py`, `monitor.py`, `subir.ps1` e `REGRAS_DO_PROJETO.md`
- Subir commit único com mensagem: `v9.3: Resolve e bloqueia amzlink.to e encurtadores nao resolvidos (bloqueado_encurtador_nao_resolvido) e adiciona reserva atomica no lock global de envio por chave canonica ou assinatura normalizada do titulo no historico do dia em app.py e monitor.py, mantendo intactas as 29 travas e os limiares livres v9.2`

### Passos de deploy
1. Atualizar versão em todos os arquivos
2. `powershell -ExecutionPolicy Bypass -File .\subir.ps1`
3. Monitorar até confirmar `status: live` no Render (`srv-dchkk16q1p3s73cssi00`)
4. Conferir logs reais na dashboard do Render
5. Salvar backup em `Projeto Jarvis\Backup_Completo_Bot_Telegram_Jarvis_v9.3.zip`

## DEPLOY [v9.2]

### Atualizações necessárias
- `BOT_VERSION = "v9.2"` em `app.py`, `monitor.py`, `subir.ps1` e `REGRAS_DO_PROJETO.md`
- Subir commit único com mensagem: `v9.2: Remove percentual minimo fixo das ofertas gerais livres (desconto_minimo_percentual=0, preco_original_minimo=0, preco_minimo_seguranca=10 em config.json, app.py e monitor.py), mantendo intactas as 29 travas e a sincronizacao BACKUP_FILTROS_DINAMICOS`

### Passos de deploy
1. Atualizar versão em todos os arquivos
2. `powershell -ExecutionPolicy Bypass -File .\subir.ps1`
3. Monitorar até confirmar `status: live` no Render (`srv-dchkk16q1p3s73cssi00`)
4. Conferir logs reais na dashboard do Render
5. Salvar backup em `Projeto Jarvis\Backup_Completo_Bot_Telegram_Jarvis_v9.2.zip`

## DEPLOY [v9.1]

### Atualizações necessárias
- `BOT_VERSION = "v9.1"` em `app.py`, `monitor.py`, `subir.ps1` e `REGRAS_DO_PROJETO.md`
- Subir commit único com mensagem: `v9.1: Restaura a lista completa das 29 travas padrao em app.py e monitor.py, todas visiveis/editaveis/removiveis em Travas & Bloqueios sem filtro oculto, merge uniao no boot entre padrao e mensagem fixada BACKUP_FILTROS_DINAMICOS atualizando o pinned`

### Passos de deploy
1. Atualizar versão em todos os arquivos
2. `powershell -ExecutionPolicy Bypass -File .\subir.ps1`
3. Monitorar até confirmar `status: live` no Render (`srv-dchkk16q1p3s73cssi00`)
4. Conferir logs reais na dashboard do Render
5. Salvar backup em `Projeto Jarvis\Backup_Completo_Bot_Telegram_Jarvis_v9.1.zip`

## DEPLOY [v9.0]

### Atualizações necessárias
- `BOT_VERSION = "v9.0"` em `app.py`, `monitor.py`, `subir.ps1` e `REGRAS_DO_PROJETO.md`
- Subir commit único com mensagem: `v9.0: Links diretos obrigatorios da loja vendedora (resolve agregadores Gatry/Pelando/Promobit/Hardmob e encurtadores incl. s.click.aliexpress.com/amzn.xetlinks.com, limpa rastreio, descarta bloqueado_link_nao_resolvido), coletor assincrono leve KaBuM via API publica a cada 4min, anti-repeticao dupla por ID canonico + assinatura de modelo com asyncio.Lock, apaga mensagem anterior antes da nova e so reenvia em queda >5%, trava Fone/Earbuds/TWS Max R$ 40,00`

### Passos de deploy
1. Atualizar versão em todos os arquivos
2. `powershell -ExecutionPolicy Bypass -File .\subir.ps1`
3. Monitorar até confirmar `status: live` no Render (`srv-dchkk16q1p3s73cssi00`)
4. Conferir logs reais na dashboard do Render
5. Salvar backup em `Projeto Jarvis\Backup_Completo_Bot_Telegram_Jarvis_v9.0.zip`

## LEI PETREA ANTI-DEPLOY QUEBRADO (v9.6)
- JAMAIS truncar arquivos grandes: app.py >= 12.000 linhas e monitor.py >= 3.500 linhas.
- JAMAIS fazer deploy sem validacao previa de sintaxe Python (py_compile/ast.parse) e de integridade dos arquivos.
- SEMPRE corrigir antes de subir para nunca gerar falha de deploy no Render.
- Barreira obrigatoria ja embutida no subir.ps1 (roda antes do commit/push).


