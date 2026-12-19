# Regras Invioláveis do Projeto

## REGRA ABSOLUTA DE DESIGN DO PAINEL `/comandos`
O design, o texto, os emojis, a estrutura e os 7 botões do painel `/comandos` estão aprovados e **NUNCA** devem ser alterados por iniciativa própria.

O agente **SOMENTE** poderá alterar qualquer parte do design quando o usuário escrever **expressamente** no comando algo como *"Eu quero mudar tal coisa no design"*. Caso contrário, mantenha sempre intacto este padrão exato:
- Linha 1: `🔔 Monitorar Produto` | `🚨 Só Quando For Bug`
- Linha 2: `🚫 Bloquear Até Valor` | `⛔ Bloquear Total`
- Linha 3: `🔎 Varredura Agora` | `⚡ Pesquisar Só Bugs`
- Linha 4: `🗑 Limpar Todos os Filtros`

O único item que muda automaticamente a cada entrega é a tag de versão no cabeçalho (`[v7.1]`, `[v8.0]`, `[v9.0]`...).
