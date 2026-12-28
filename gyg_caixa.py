"""
Le os avisos de reserva da GetYourGuide na caixa que o robo le (b2b@). 27/12/2026.
Quem decide e lanca e o gyg_lcx.py. O log nunca mostra dado de cliente.
"""
import email
import html as H
import re
import unicodedata
from datetime import datetime, timedelta, timezone
from email.header import decode_header, make_header
from email.utils import parsedate_to_datetime

from bs4 import BeautifulSoup

MESES = {m: i for i, m in enumerate("janeiro fevereiro marco abril maio junho julho agosto setembro outubro novembro dezembro".split(), 1)}
REF = re.compile(r"\bGYG[A-Z0-9]{8,10}\b")


def norm(t):
    t = unicodedata.normalize("NFKD", H.unescape(str(t or "")))
    return re.sub(r"\s+", " ", "".join(c for c in t if not unicodedata.combining(c))).lower().strip()


def assunto(m):
    return re.sub(r"\s+", " ", str(make_header(decode_header(m.get("Subject", ""))))).strip()


def linhas(m):
    corpo = {}
    for p in m.walk():
        if p.get_content_type() in ("text/html", "text/plain"):
            corpo.setdefault(p.get_content_type(), p.get_payload(decode=True).decode(p.get_content_charset() or "utf-8", "replace"))
    t = corpo.get("text/plain", "")
    if corpo.get("text/html"):
        s = BeautifulSoup(corpo["text/html"], "html.parser")
        for x in s(["style", "script"]):
            x.decompose()
        t = s.get_text("\n")
    return [x for x in (re.sub(r"\s+", " ", l).strip() for l in t.split("\n")) if x]


def data_hora(t):
    m = re.search(r"(\d{1,2}) de (\w+) de (\d{4})(?:\D{1,6}(\d{1,2}:\d{2}))?", norm(t))
    if not m or m[2] not in MESES:
        return "", ""
    return f"{m[3]}-{MESES[m[2]]:02d}-{int(m[1]):02d}", (m[4] or "").zfill(5) if m[4] else ""


def dinheiro(t):
    m = re.search(r"R\$\s*([\d.]+,\d{2}(?!\d)|[\d,]+\.\d{2}(?!\d)|\d+)", t)
    if not m:
        return 0.0
    v = m[1]
    v = v.replace(".", "").replace(",", ".") if re.search(r",\d{2}$", v) else v.replace(",", "")
    return round(float(v), 2)


def ler(assu, L):
    """Dicionario da reserva ou None. tipo: NOVA, CANCELADA, ALTERADA."""
    a, N = norm(assu), [norm(x) for x in L]
    tudo = assu + "\n" + "\n".join(L)
    ref = REF.search(tudo)
    if not ref:
        return None
    r = {"ref": ref[0], "tipo": "", "assunto": assu}

    def apos(*rot):
        for n, x in enumerate(N):
            if any(x.rstrip(":") == k for k in rot) and n + 1 < len(L):
                return n + 1
        return None
    if "cancelad" in a or any("foi cancelad" in x for x in N[:4]):
        r["tipo"] = "CANCELADA"
        n = next((n for n, x in enumerate(N) if x.startswith("nome:")), None)
        if n is not None:
            r["nome"] = L[n].split(":", 1)[1].strip() or (L[n + 1] if n + 1 < len(L) else "")
        return r
    if "alteracao dos detalhes" in a:
        r["tipo"] = "ALTERADA"
        ds = [d for d in (data_hora(x) for x in L) if d[0]]
        r["data"], r["hora"] = ds[-1] if ds else ("", "")
        return r
    ini = next((n for n, x in enumerate(N) if x.startswith(("sua oferta foi reservada", "voce recebeu uma reserva"))), None)
    if ini is None:
        return None
    r["tipo"] = "NOVA"
    fim = apos("numero de referencia") or ini + 3
    r["titulo"] = L[ini + 1]
    r["opcao"] = L[fim - 2] if fim - 2 > ini + 1 else ""
    k = apos("data")
    r["data"], r["hora"] = data_hora(L[k]) if k else ("", "")
    k, c = apos("numero de participantes"), apos("cliente principal")
    bloco = " ".join(L[k:c - 1]) if k and c else ""
    r["faixas"] = [(int(q), f.strip()) for q, f in re.findall(r"(\d+) x ([^(]+?)\s*\(", bloco)] or [(int(q), "?") for q in re.findall(r"(\d+) x", bloco)]
    r["pax"] = sum(q for q, _ in r["faixas"])
    r["nome"] = L[c] if c else ""
    f = next((x for x in L if norm(x).startswith("telefone:")), "")
    r["fone"] = f.split(":", 1)[1].strip() if f else ""
    r["email"] = next((x for x in L if re.fullmatch(r"\S+@\S+", x)), "")
    k = apos("idioma da atividade")
    r["idioma"] = L[k] if k else ""
    k = apos("pickup")
    r["pickup"] = L[k] if k else ""
    k = apos("preco")
    r["preco"] = dinheiro(L[k]) if k else 0.0
    m = re.search(r"-\s*(\S+)\s*-\s*GYG", assu)
    r["produto"] = m[1] if m else ""
    return r


def avisos(dias=30, limite=80):
    import bokun_lcx
    import imaplib
    s = bokun_lcx._srv()
    m = imaplib.IMAP4_SSL(s.GMAIL_IMAP_HOST)
    m.login(s.GMAIL_EMAIL, s.GMAIL_APP_PASSWORD)
    m.select("INBOX", readonly=True)
    desde = (datetime.now() - timedelta(days=dias)).strftime("%d-%b-%Y")
    _, r = m.search(None, f'(FROM "notification.getyourguide.com" SINCE {desde})')
    out = []
    for i in (r[0] or b"").split()[-limite * 3:]:
        _, d = m.fetch(i, "(BODY.PEEK[HEADER.FIELDS (SUBJECT DATE)])")
        cab = email.message_from_bytes(d[0][1])
        a = assunto(cab)
        if not re.search(r"reserva", norm(a)):
            continue
        _, d = m.fetch(i, "(BODY.PEEK[])")
        x = ler(a, linhas(email.message_from_bytes(d[0][1])))
        if x:
            x["em"] = parsedate_to_datetime(cab["Date"])
            if not x["em"].tzinfo:
                x["em"] = x["em"].replace(tzinfo=timezone.utc)
            out.append(x)
    m.logout()
    return out[-limite:]
