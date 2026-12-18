import re

with open('app.py', 'r', encoding='utf-8') as f:
    content = f.read()

# Find the function _montar_painel_comandos and replace its body
# We'll locate start and end indices
start_marker = 'def _montar_painel_comandos(chat_id=None):'
end_marker = 'def _aplicar_acao_painel'

start_idx = content.find(start_marker)
if start_idx == -1:
    print('Function not found')
    exit(1)

# Find the end of the function: the next top-level def or the specific marker
end_idx = content.find(end_marker, start_idx)
if end_idx == -1:
    # fallback: find next 'def ' after start
    next_def = content.find('\ndef ', start_idx)
    if next_def == -1:
        end_idx = len(content)
    else:
        end_idx = next_def
else:
    # ensure we cut at a newline boundary
    end_idx = content.find('\n', end_idx) + 1

old_func = content[start_idx:end_idx]

# New function body (preserving the exact indentation of the file)
new_func = '''def _montar_painel_comandos(chat_id=None):
    escopo = chat_id if _grupo_convidado_ativo(chat_id) else None
    dados = _ler_escopo_filtros(escopo)

    # --- Filtros Dinâmicos ---
    bloqueados = list(dados.get("bloqueados_total") or [])
    ate = [d for d in (dados.get("bloqueados_ate") or []) if isinstance(d, dict)]
    overrides = list(dados.get("liberados_override") or [])
    dynamic_items = []
    seen = set()
    for termo in bloqueados:
        chave = _normalizar_para_termos(termo)
        if not chave or chave in seen:
            continue
        seen.add(chave)
        if _override_em_texto(termo, overrides):
            continue
        maybe_ate = next((e for e in ate if _normalizar_para_termos(e.get("termo")) == chave), None)
        if maybe_ate:
            lim = _limite_liberacao_dinamica(maybe_ate.get("valor"))
            dynamic_items.append((termo, f"🚫 {html.escape(termo)} até {formatar_preco(lim)} (Liberar até {formatar_preco(maybe_ate.get('valor'))})"))
        else:
            dynamic_items.append((termo, f"🚫 {html.escape(termo)} (Bloqueado)"))

    if dynamic_items:
        dynamic_lines = [f"• {item[1]}" for item in dynamic_items]
        dynamic_block = "<b>Filtros Dinâmicos:</b>\n" + "\n".join(dynamic_lines)
    else:
        dynamic_block = "• Nenhum filtro dinâmico criado."

    # --- Travas do Sistema (resumo 3 linhas) ---
    travas_summary = [
        "• 🚫 livros, cafeteira, comida/limpeza (só bug)",
        "• 🚫 ventilador, ventoinha, headset, brinquedos (só bug)",
        "• 🚫 monitor, processador, teclado, pneu, peças (só bug)",
    ]
    travas_block = "<b>Travas do Sistema:</b>\n" + "\n".join(travas_summary)

    # --- Alertas Ativos ---
    alertas = [a for a in (dados.get("alertas_monitorados") or []) if isinstance(a, dict) and a.get("ativo")]
    alert_lines = []
    for a in alertas:
        termo = html.escape(a.get("termo") or "")
        alvo = a.get("preco_alvo")
        if _alerta_apenas_bug(a):
            alert_lines.append(f"🔔 {termo} (⚡ Apenas se for BUG)")
        elif alvo is not None:
            alert_lines.append(f"🔔 {termo} (Alvo: {formatar_preco(float(alvo))})")
        else:
            alert_lines.append(f"🔔 {termo}")
    if not alert_lines:
        alert_block = "• Nenhum alerta ativo."
    else:
        alert_block = "<b>Alertas Ativos:</b>\n" + "\n".join(alert_lines)

    # --- Teclado Inline ---
    teclado = []
    for idx, (termo, _) in enumerate(dynamic_items):
        btn_toggle = {"text": f"{'🚫' if '🚫' in _ else '✅'} {html.escape(termo)}", "callback_data": f"cmd:toggle:{idx}"}
        btn_remove = {"text": "🗑️", "callback_data": f"cmd:remove:{idx}"}
        teclado.append([btn_toggle, btn_remove])
    for idx_a, a in enumerate(alertas):
        termo = html.escape(a.get("termo") or "")
        alvo = a.get("preco_alvo")
        if _alerta_apenas_bug(a):
            lbl = f"🔔 {termo} (⚡ BUG)"
        elif alvo is not None:
            lbl = f"🔔 {termo} (Alvo: {formatar_preco(float(alvo))})"
        else:
            lbl = f"🔔 {termo}"
        btn_view = {"text": lbl, "callback_data": f"cmd:alert_view:{a.get('id')}"}
        btn_remove = {"text": "🗑️", "callback_data": f"cmd:alert_remove:{a.get('id')}"}
        teclado.append([btn_view, btn_remove])
    btn_gerir = {"text": "📋 Gerenciar Travas do Sistema (12)", "callback_data": "cmd:system_toggle"}
    btn_limpar = {"text": "🗑️ Limpar Todos os Filtros", "callback_data": "cmd:clear_all"}
    teclado.append([btn_gerir, btn_limpar])

    # --- Texto final ---
    texto = (
        "⚙️ <b>PAINEL DE FILTROS E ALERTAS</b>\n"
        f"{dynamic_block}\n"
        f"{travas_block}\n"
        f"{alert_block}\n"
        "<i>Toque no filtro para alternar ou em 🗑️ para remover:</i>"
    )

    descritores = []
    return texto[:4096], {"inline_keyboard": teclado}, descritores

'''

# Replace
new_content = content.replace(old_func, new_func)

with open('app.py', 'w', encoding='utf-8') as f:
    f.write(new_content)

print('Substitution done')
