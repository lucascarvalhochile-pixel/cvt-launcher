"""
Aviso de reserva Civitatis com passeio em menos de 24h, gravado na caixa b2b@. 27/12/2026.
Substitui o aviso do server.py, que errava a hora em quase toda venda e tentava SMTP, bloqueado no Railway.
"""
import re
import threading
import time
from datetime import datetime, timedelta

_avisadas = set()


def hora(t):
    """Primeira hora valida do texto: '8:30 4 pessoas' > (8, 30)."""
    m = re.search(r"(?<!\d)([01]?\d|2[0-3])\s*[:h]\s*([0-5]\d)", str(t or ""), re.I)
    return (int(m[1]), int(m[2])) if m else None


def horas_ate(data_iso, texto, agora=None):
    """Horas ate o passeio. Sem hora legivel, conta do comeco do dia (avisa antes, nunca depois)."""
    h = hora(texto) or (0, 0)
    return (datetime.strptime(data_iso, "%Y-%m-%d").replace(hour=h[0], minute=h[1]) - (agora or datetime.now())).total_seconds() / 3600


def urgente(data_iso, texto, agora=None):
    h = horas_ate(data_iso, texto, agora)
    return (-3 if hora(texto) else -24) < h < 24


def avisar(venda, res):
    """Chamado depois de cada venda da Civitatis. Venda que ja existia nao avisa de novo."""
    try:
        if not (res or {}).get("success") or "ja existia" in str(res.get("response") or ""):
            return
        if re.search(r'"success"\s*:\s*false', str(res.get("response") or "")):
            return
        nome = str((venda.get("customer") or {}).get("name") or "")
        num = nome.rsplit("#", 1)[-1].strip()
        notas = str(venda.get("notes") or "")
        m = re.search(r"Hor[aá]rio:\s*([^|]*)", notas)
        h, dia = m[1].strip() if m else "", venda.get("tripStartDate") or ""
        if num in _avisadas or not dia or not urgente(dia, h):
            return
        import server
        from gyg_lcx import enviar
        vid = str(res.get("sale_id") or "")
        link = f"{server.LCX_BASE}/dashboard/vendas/{vid}" if vid.startswith("cm") else f"procure por {num} no LCX"
        hh = "%02d:%02d" % hora(h) if hora(h) else "hora nao informada"
        texto = "\n".join([f"Reserva Civitatis #{num}", str((venda.get("items") or [{}])[0].get("tourName") or ""), f"{dia} {hh} | {venda.get('numberOfPeople')} pessoas",
                           f"Cliente: {nome.split('*')[0].strip()} | {(venda.get('customer') or {}).get('whatsapp') or 'sem telefone'}",
                           f"Ponto de encontro: {venda.get('meetingPoint') or 'nao informado'}", "", f"Ja lancada no LCX: {link}", "", notas])
        if enviar(f"URGENTE Civitatis #{num}: passeio em menos de 24h", texto):
            _avisadas.add(num)
            print(f"[URGENTE] #{num} avisada na caixa b2b@", flush=True)
    except Exception as e:
        print(f"[URGENTE] erro no aviso novo: {type(e).__name__}: {e}", flush=True)


def recuperar():
    """Uma vez so, na ligacao: junta num aviso as reservas recentes com passeio nas proximas 24h."""
    try:
        import server
        from gyg_lcx import enviar
        time.sleep(100)
        L, nums = [], []
        for e in server.fetch_new_booking_emails(max_results=50, since_hours=72):
            if e.get("type") != "NOVA_RESERVA" or not e.get("data_iso") or not urgente(e["data_iso"], e.get("hora")):
                continue
            if horas_ate(e["data_iso"], e.get("hora")) < 0 and hora(e.get("hora")):
                continue
            hh = "%02d:%02d" % hora(e.get("hora")) if hora(e.get("hora")) else "hora nao informada"
            nums.append(str(e.get("booking_number")))
            L.append(f"#{nums[-1]} | {e['data_iso']} {hh} | {e.get('num_total') or e.get('num_adults') or '?'} pessoas | {e.get('atividade', '')}")
        print(f"[URGENTE] recuperacao: {len(L)} {nums}", flush=True)
        if L:
            enviar(f"URGENTE Civitatis: {len(L)} reservas com passeio nas proximas 24h",
                   "O alerta de urgencia estava quebrado e estas reservas nao foram avisadas. Confira se a operacao ja tem todas:\n\n" + "\n".join(sorted(L)) +
                   "\n\nReserva cancelada depois pode aparecer nesta lista.")
    except Exception as e:
        print(f"[URGENTE] recuperacao falhou: {type(e).__name__}: {e}", flush=True)


def ligar(server):
    server.send_urgent_booking_email = lambda *a, **k: None  # o aviso antigo sai de cena
    if datetime.now() < datetime(2026, 12, 27, 23, 0):  # so na noite da ligacao (hora de Brasilia)
        threading.Thread(target=recuperar, daemon=True).start()
    print("[URGENTE] aviso novo ligado", flush=True)
