"""Mostra o formato dos avisos de reserva da GetYourGuide na caixa que o robo le. So leitura, cliente mascarado."""
import email
import re
from email.header import decode_header, make_header

from bs4 import BeautifulSoup

PESSOA = re.compile(r"client|customer|viajante|travell?er|nome|name|contato|contact|passag|guest|lead", re.I)


def _texto(m):
    html = txt = ""
    for p in m.walk():
        if p.get_content_type() == "text/html":
            html = html or p.get_payload(decode=True).decode(p.get_content_charset() or "utf-8", "replace")
        elif p.get_content_type() == "text/plain":
            txt = txt or p.get_payload(decode=True).decode(p.get_content_charset() or "utf-8", "replace")
    if html:
        s = BeautifulSoup(html, "html.parser")
        for t in s(["style", "script"]):
            t.decompose()
        return s.get_text("\n")
    return txt


def mascarar(t):
    out, esconde = [], 0
    for l in (re.sub(r"\s+", " ", x).strip() for x in t.split("\n")):
        if not l:
            continue
        l = re.sub(r"\S+@\S+", "<email>", l)
        l = re.sub(r"\+?\d[\d\s().-]{8,}\d", "<fone>", l)
        l = re.sub(r"https?://\S+", "<link>", l)
        if esconde:
            esconde -= 1
            l = "<oculto %d>" % len(l)
        elif PESSOA.search(l):
            a, s, _ = l.partition(":")
            l = a[:40] + (s + " <oculto>" if s else "")
            esconde = 1
        out.append(l[:140])
    return out[:70]


def medir():
    import bokun_lcx
    import imaplib
    s = bokun_lcx._srv()
    try:
        m = imaplib.IMAP4_SSL(s.GMAIL_IMAP_HOST)
        m.login(s.GMAIL_EMAIL, s.GMAIL_APP_PASSWORD)
        m.select("INBOX", readonly=True)
        tipos = {}
        for termo in ("Reserva", "Booking", "reserva recebida", "cancel"):
            _, r = m.search(None, f'(FROM "getyourguide" SUBJECT "{termo}")')
            for i in (r[0] or b"").split()[-25:]:
                _, d = m.fetch(i, "(BODY.PEEK[HEADER.FIELDS (SUBJECT DATE FROM)])")
                h = email.message_from_bytes(d[0][1])
                a = str(make_header(decode_header(h.get("Subject", ""))))
                k = re.sub(r"\S*\d\S*", "#", a).strip()[:22]
                tipos.setdefault(k, []).append((int(i), h.get("Date", ""), re.sub(r".*@", "@", h.get("From", ""))))
        for k, v in tipos.items():
            v = sorted(set(v))
            print(f"[GYG][CAIXA] tipo={k!r} n={len(v)} datas={[x[1][5:22] for x in v][-8:]} de={v[-1][2]}")
            _, d = m.fetch(str(v[-1][0]).encode(), "(BODY.PEEK[])")
            linhas = mascarar(_texto(email.message_from_bytes(d[0][1])))
            for n in range(0, len(linhas), 14):
                print(f"[GYG][CAIXA] {k[:14]} {n}: " + " | ".join(linhas[n:n + 14]))
        m.logout()
    except Exception as e:
        print(f"[GYG][CAIXA] falhou: {type(e).__name__}: {str(e)[:120]}")
