"""Mede quais avisos da GetYourGuide chegam na caixa que o robo le. So contagem e assunto sem nome."""
import re
from collections import Counter


def medir():
    import bokun_lcx
    import imaplib
    s = bokun_lcx._srv()
    try:
        m = imaplib.IMAP4_SSL(s.GMAIL_IMAP_HOST)
        m.login(s.GMAIL_EMAIL, s.GMAIL_APP_PASSWORD)
        m.select("INBOX", readonly=True)
        _, r = m.search(None, 'FROM "getyourguide"')
        ids = (r[0] or b"").split()
        c = Counter()
        ult = ""
        for i in ids[-60:]:
            _, d = m.fetch(i, "(BODY.PEEK[HEADER.FIELDS (SUBJECT DATE)])")
            t = d[0][1].decode("utf-8", "replace")
            a = re.search(r"Subject:\s*(.*)", t)
            ult = (re.search(r"Date:\s*(.*)", t) or [0, ""])[1].strip()
            c[re.sub(r"\S*\d\S*", "#", (a[1] if a else ""))[:28]] += 1
        m.logout()
        print(f"[GYG][CAIXA] total={len(ids)} ultimo={ult} assuntos={c.most_common(8)}")
    except Exception as e:
        print(f"[GYG][CAIXA] falhou: {type(e).__name__}: {str(e)[:120]}")
