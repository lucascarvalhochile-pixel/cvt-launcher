"""
Reservas de OTA (GetYourGuide, Viator...) que chegam pela Bokun. 27/12/2026.

- preco: vem em productBookings[].customerInvoice, em BRL, mesmo com a reserva marcada em EUR
- horario: manha e tarde sao produtos diferentes no LCX; a hora da reserva decide (igual Civitatis)
- origem GetYourGuide pela referencia GYG ou codigo GET-
- venda que o time ja lancou a mao: reconhece pela referencia dentro da venda ou por nome + data + passeio
- reserva barrada ou com erro vira e-mail em b2b@ (igual ao aviso urgente da Civitatis)
"""
import html
import re
import smtplib
import unicodedata
from datetime import datetime, timezone
from email.mime.text import MIMEText

import bokun_lcx

# (passeio da Bokun da manha, passeio da Bokun da tarde)
PARES = [
    ("1392797", "1393232"),  # Aquanautas San Andres
    ("1392852", "1392934"),  # Parasail San Andres
    ("1393284", "1393285"),  # Mergulho com cilindro
    ("1393288", "1393326"),  # Semisubmarino
    ("1237832", "1393271"),  # Concha y Toro Marques
    ("1237825", "1393272"),  # Concha y Toro Centro del Vino
    ("1393273", "1237827"),  # Undurraga
    ("1394146", "1394147"),  # Santa Rita
    ("1237753", "1393282"),  # City Tour Cusco
    ("1237840", "1393228"),  # Termas de Puritama
    ("1237839", "1393312"),  # Baltinache
    ("1393314", "1393313"),  # Purilibre
    ("1393315", "1393316"),  # Sandboard
    ("1393298", "1393319"),  # Bike Atacama
    ("1393872", "1393873"),  # Ancestral Atacama
    ("1393290", "1393871"),  # City Tour Climatizado Completo
    ("1394127", "1394128"),  # City Tour Climatizado
]
# (passeio da Bokun, data) -> evento com cadastro proprio no LCX
EVENTOS = {("1393270", "2027-01-01"): ("1169", "cmp4gcpbr00ajl704j13vn5yf", "Chile", "Santiago")}  # Sunset LC Ano Novo
MANHA = {t: m for m, t in PARES}
TARDE = {m: t for m, t in PARES}

_ler, _prob, _montar, _existe = None, None, None, None
_atual = {}
_avisos = set()


def _validas(b):
    return [pb for pb in (b.get("productBookings") or b.get("activityBookings") or [])
            if str(pb.get("status") or "CONFIRMED").upper() in ("CONFIRMED", "ARRIVED")]


def _brl(pb):
    inv = pb.get("customerInvoice") or {}
    if str(inv.get("currency") or "").upper() != "BRL":
        return 0.0
    return bokun_lcx._dinheiro(inv.get("total")) or bokun_lcx._dinheiro(inv.get("totalAsMoney"))


def hora(pb):
    """'14:30' ou ''. A Bokun manda a hora local como se fosse UTC."""
    v = pb.get("startDateTime")
    if isinstance(v, (int, float)) and v > 0:
        h = datetime.fromtimestamp(v / 1000, timezone.utc).strftime("%H:%M")
        return "" if h == "00:00" else h
    return ""


def ler_itens(b):
    pbs = _validas(b)
    for pb in pbs:
        if _brl(pb):
            pb["totalPrice"] = _brl(pb)
    itens = _ler(b)
    _atual.update(b=b, itens=itens)
    if len(itens) != len(pbs):
        return itens
    for i, pb in zip(itens, pbs):
        i["brl"], i["hora"] = bool(_brl(pb)), hora(pb)
        if (i["pid"], i["data"]) in EVENTOS:
            i["lcx"] = EVENTOS[(i["pid"], i["data"])]
            i["codigo"] = i["lcx"][0]
        i["liquido"] = bokun_lcx._dinheiro((pb.get("resellerInvoice") or {}).get("totalDue"))
        if i["hora"]:
            irmao = (TARDE if int(i["hora"][:2]) >= 12 else MANHA).get(i["pid"])
            if irmao and irmao in bokun_lcx.PASSEIOS:
                i["lcx"] = bokun_lcx.PASSEIOS[irmao]
                i["codigo"] = i["lcx"][0]
    return itens


def problemas(b, itens):
    p = _prob(b, itens)
    if itens and all(i.get("brl") for i in itens):
        p = [x for x in p if not x.startswith("moeda=")]
    return p


def _norm(t):
    t = unicodedata.normalize("NFKD", html.unescape(str(t or "")))
    return re.sub(r"\s+", " ", "".join(c for c in t if not unicodedata.combining(c))).lower().strip()


def existe_no_lcx(lcx, cc, externo=""):
    """Alem do numero da reserva, abre as vendas do mesmo cliente. Na duvida, nao lanca."""
    if _existe(lcx, cc, externo):
        return True
    b, itens = _atual.get("b") or {}, _atual.get("itens") or []
    if b.get("confirmationCode") != cc:
        return True
    cli = b.get("customer") or {}
    nome = _norm(f"{cli.get('firstName') or ''} {cli.get('lastName') or ''}")
    if len(nome) < 5:
        return False
    base = bokun_lcx._srv().LCX_BASE
    kw = dict(headers={"Accept": "text/html"}, timeout=20, allow_redirects=False)
    try:
        r = lcx.session.get(f"{base}/dashboard/vendas", params={"search": f"{cli.get('firstName') or ''} {cli.get('lastName') or ''}".strip()}, **kw)
        if r.status_code != 200:
            return True
        for vid in list(dict.fromkeys(re.findall(r"/dashboard/vendas/(cm[a-z0-9]+)", r.text)))[:8]:
            v = lcx.session.get(f"{base}/dashboard/vendas/{vid}", **kw)
            if v.status_code != 200:
                return True
            if (len(externo) >= 6 and externo in v.text) or cc in v.text:
                print(f"[BOKUN] #{cc} ja lancada a mao (referencia), nao lanco")
                return True
            if nome in _norm(v.text) and any(i["data"] in v.text and i["lcx"] and i["lcx"][1] in v.text for i in itens):
                print(f"[BOKUN] #{cc} ja lancada a mao (nome, data e passeio), nao lanco")
                return True
    except Exception as e:
        print(f"[BOKUN] erro ao procurar venda manual de #{cc}: {type(e).__name__}, nao lanco agora")
        return True
    return False


def eh_gyg(b):
    return str(b.get("externalBookingReference") or "").upper().startswith("GYG") \
        or str(b.get("confirmationCode") or "").upper().startswith("GET-")


def montar_venda(b, itens):
    v = _montar(b, itens)
    extra = [f"Horario: {i['codigo']} {i['hora']}" for i in itens if i.get("hora")]
    liq = round(sum(i.get("liquido") or 0 for i in itens), 2)
    if liq:
        extra.append(f"Liquido apos comissao: R$ {liq:.2f}")
    if eh_gyg(b):
        v["saleOriginId"] = "sale_origin_getyourguide"
        extra.append("Plataforma: GetYourGuide")
    v["notes"] = " | ".join([v["notes"]] + extra)
    return v


def avisar(cc, texto):
    """E-mail em b2b@ para lancar a mao. Uma vez por reserva enquanto o robo esta no ar."""
    if cc in _avisos:
        return
    _avisos.add(cc)
    s = bokun_lcx._srv()
    try:
        m = MIMEText(texto, "plain", "utf-8")
        m["From"] = m["To"] = s.GMAIL_EMAIL
        m["Subject"] = f"LANCAR A MAO: reserva Bokun {cc} nao entrou no LCX"
        with smtplib.SMTP_SSL("smtp.gmail.com", 465, timeout=30) as c:
            c.login(s.GMAIL_EMAIL, s.GMAIL_APP_PASSWORD)
            c.sendmail(s.GMAIL_EMAIL, s.GMAIL_EMAIL, m.as_string())
        print(f"[BOKUN] aviso por e-mail enviado: {cc}")
    except Exception as e:
        print(f"[BOKUN] aviso por e-mail FALHOU {cc}: {type(e).__name__}")


def conferir(reservas):
    """Depois de processar: o que e novo, valido no corte e continua barrado ou com erro vira aviso."""
    corte = datetime.fromisoformat(bokun_lcx.BOKUN_CUTOFF)
    for b in reservas:
        cc = str(b.get("confirmationCode") or "")
        criada = bokun_lcx._criada_em(b)
        if not cc or not criada or criada < corte or str(b.get("status") or "CONFIRMED").upper() == "CANCELLED":
            continue
        itens = ler_itens(b)
        if not itens:
            continue
        p = problemas(b, itens)
        if not p and bokun_lcx._tentativas.get(cc, 0) >= bokun_lcx.MAX_TENTATIVAS and cc not in bokun_lcx._feitas:
            p = ["o LCX recusou a venda"]
        if p:
            linhas = [f"{i['titulo']} | {i['data']} {i.get('hora', '')} | {i['pax']} pessoas | R$ {i['preco']:.2f}" for i in itens]
            avisar(cc, "\n".join([f"Reserva {cc}, referencia {b.get('externalBookingReference') or '-'}", *linhas, "",
                                  "Motivo: " + ", ".join(p), "Dados do cliente: Bokun > Sales feed.",
                                  "Ao lancar no LCX, coloque a referencia nas observacoes."]))


def aplicar():
    global _ler, _prob, _montar, _existe
    if _ler:
        return
    _ler, _prob, _montar = bokun_lcx.ler_itens, bokun_lcx.problemas, bokun_lcx.montar_venda
    _existe, bokun_lcx.existe_no_lcx = bokun_lcx.existe_no_lcx, existe_no_lcx
    bokun_lcx.ler_itens, bokun_lcx.problemas, bokun_lcx.montar_venda = ler_itens, problemas, montar_venda
    faltam = [x for par in PARES for x in par if x not in bokun_lcx.PASSEIOS]
    print(f"[BOKUN] regras de OTA ligadas, pares manha/tarde={len(PARES)} faltando={faltam}")
