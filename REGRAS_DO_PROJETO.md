# [v8.9] Regras Invioláveis do Projeto

## REGRA ABSOLUTA DE DESIGN DO PAINEL `/comandos`
O design, o texto, os emojis, a estrutura e os 7 botões do painel `/comandos` estão aprovados e **NUNCA** devem ser alterados por iniciativa própria.

O agente **SOMENTE** poderá alterar qualquer parte do design quando o usuário escrever **expressamente** no comando algo como *"Eu quero mudar tal coisa no design"*. Caso contrário, mantenha sempre intacto este padrão exato:
- Linha 1: `🔔 Monitorar Produto` | `🚨 Só Quando For Bug`
- Linha 2: `⚡ Pesquisar Só Bugs` | `⛔ Bloqueios`
- Linha 3: `🔎 Varredura Agora` | `🔒 Travas & Bloqueios (N)`
- Linha 4: `🗑 Limpar Todos os Filtros`

O único item que muda automaticamente a cada entrega é a tag de versão no cabeçalho (`[v8.6]`, `[v8.7]`...).

## TRAVAS & BLOQUEIOS v8.9 (Prioridade Absoluta)

### Modo Bloqueio Total
Bloqueia 100% de todas as ofertas sem exceção. Ativado quando o usuário configura a aba "Bloqueio Total" no painel.

### Modo Máx. R$ X
Bloqueia 100% se `preço > X`. O limite X é definido pelo usuário na configuração.

### Modo Só Bug
Só libera se houver desconto real comprovado **>= 65%** sobre preço original válido. Se não houver preço original ou o produto estiver em faixa normal de mercado, bloqueia imediatamente com `bloqueado_trava_so_bug`.

**Regras específicas por categoria (sem acentos/minúsculas):**
- **Placa-Mãe:** Nunca liberar acima de R$ 220. Sinônimos: `placa mae`, `motherboard`, `b450`, `b550`, `b650`, `b850`, `a520`, `h610`, `b760`, `z790`, `am4`, `am5`, `lga 1700`, `lga 1851`.
- **Ar Condicionado:** Nunca liberar acima de R$ 650. Sinônimos: `ar condicionado`, `split`, `inverter`, `btus`, `maxcomfort`.
- **Brinquedo:** Sinônimos: `brinquedo`, `boneco`, `boneca`, `lego`, `hot wheels`, `nerf`, `funko`, `hasbro`, `mattel`, `barbie`, `pelucia`.
- **Processador:** Sinônimos: `processador`, `cpu`, `ryzen`, `intel core`, `core i3`, `core i5`, `core i7`, `core i9`, `core ultra`, `xeon`.

### Integração com Filtros Dinâmicos
As travas são verificadas **ANTES** de qualquer oferta ser enviada (both no webhook e no monitoramento de canais do Telegram). O sistema verifica:
1. Categoria do produto contra limites de preço
2. Existência de preço original no post
3. Desconto real comprovado >= 65%
4. Se todas as condições falham, bloqueia com `bloqueado_trava_so_bug`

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

## DEPLOY [v8.9]

### Atualizações necessárias
- `BOT_VERSION = "v8.9"` em `app.py`, `monitor.py`, `subir.ps1` e `REGRAS_DO_PROJETO.md`
- Subir commit único com mensagem: `v8.9: Links diretos obrigatorios para loja oficial (resolve Gatry/encurtadores/ML social, bloqueia agregadores e loga bloqueado_link_agregador), dedup global por ID canonico com aliases e substituicao em queda de preco, sinonimos ampliados de Brinquedo/CPU e trava Placa-Mae editavel/removivel`

### Passos de deploy
1. Atualizar versão em todos os arquivos
2. `powershell -ExecutionPolicy Bypass -File .\subir.ps1`
3. Monitorar até confirmar `status: live` no Render (`srv-dchkk16q1p3s73cssi00`)
4. Conferir logs reais na dashboard do Render
5. Salvar backup em `Projeto Jarvis\Backup_Completo_Bot_Telegram_Jarvis_v8.9.zip`
