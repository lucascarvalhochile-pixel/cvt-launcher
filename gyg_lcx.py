"""
Reserva da GetYourGuide (aviso por e-mail) vira venda no LCX. 27/12/2026. Desliga com GYG_OFF=1.

- NOVA: lanca sozinha, se o passeio for conhecido, com preco em reais e todos os dados
- CANCELADA e ALTERADA: so avisam por e-mail em b2b@, nao mexem na venda (decisao do Lucas, 27/12/2026)
- nao duplica: abre as vendas do cliente no LCX e procura a referencia, ou nome + data + passeio
- passeio desconhecido vira aviso; com 2 vendas iguais lancadas a mao, o robo aprende
"""
import hashlib
import hmac
import imaplib
import os
import re
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from email.mime.text import MIMEText
from email.utils import formatdate, make_msgid

import requests

import bokun_lcx
from bokun_ota import MANHA, TARDE
from gyg_caixa import avisos, norm

CORTE = datetime.fromisoformat(os.environ.get("GYG_CUTOFF", "2026-12-28T00:00:00+00:00"))
MAX_TENTATIVAS = 2
BR = timezone(timedelta(hours=-3))
P = bokun_lcx.PASSEIOS

# (trecho que tem que estar no titulo, passeio) aprendido com as vendas que o time lancou
SANDBOARD, AQUANAUTAS = "1393315", "1392797"  # ids da Bokun; a hora escolhe manha ou tarde
SUNSET = ("2908", "cmn7olun9000sjs045hdcbvt5", "Chile", "Santiago")
ANO_NOVO = ("1169", "cmp4gcpbr00ajl704j13vn5yf", "Chile", "Santiago")
TITULOS = {
    "san pedro de atacama: excursao de sandboard no vale da morte": SANDBOARD,
    "san pedro de atacama: passeio de sandboard no vale da morte": SANDBOARD,
    "san pedro de atacama: death valley sandboarding tour": SANDBOARD,
    "san andres: caminhada submarina com capacete no mar de 7 cores": AQUANAUTAS,
    "cartagena: voo de parasail na baia em frente a castillogrande": ("5020", "cmx3i9q0k0077k0078xwqie5b", "Colômbia", "Cartagena"),
    "de santiago: excursao a isla negra e undurraga com sunset no mar": ("CHISAN061", "cml8neh32007i9k4l552yvii5", "Chile", "Santiago"),
    "de santiago: excursao de 1 dia a portillo e laguna del inca": ("CHISAN067", "cml8nehzu00829k4l0vlbn9p5", "Chile", "Santiago"),
    "santiago: passeio a pe pelo centro historico e marcos iconicos": ("CITY TOUR SANTIAGO", "cml8neg5c006w9k4llmdnzjja", "Chile", "Santiago"),
    "santiago: natal ou ano novo com o por do sol nos andes": SUNSET,
    "de santiago: embalse el yeso e termas de colina com piquenique": ("CHISAN040", "cml8nedwh005j9k4l6utz7pzo", "Chile", "Santiago"),
}

_feitas, _avisos, _tentativas = set(), set(), defaultdict(int)
_nomes, _aprendido = {}, {}
_primeira = True


def _srv():
    return bokun_lcx._srv()


def periodo(hora):
    return "tarde" if hora and int(hora[:2]) >= 12 else "manha"


def passeio(r):
    t = norm(r["titulo"])
    v = TITULOS.get(t)
    if v is SUNSET:
        return {"2027-01-01": ANO_NOVO, "2026-12-25": SUNSET}.get(r["data"])
    if isinstance(v, str):
        pid = (TARDE if periodo(r["hora"]) == "tarde" else MANHA).get(v, v)
        return P.get(pid)
    return v or _aprendido.get((t, periodo(r["hora"])))


def enviar(assunto, texto):
    """Deixa o aviso direto na caixa b2b@ (IMAP). O Railway bloqueia envio por SMTP."""
    s = _srv()
    try:
        m = MIMEText(texto, "plain", "utf-8")
        m["From"] = f"Robo LC <{s.GMAIL_EMAIL}>"
        m["To"] = s.GMAIL_EMAIL
        m["Subject"] = assunto
        m["Date"] = formatdate(localtime=True)
        m["Message-ID"] = make_msgid(domain="lucascarvalhoturismo.com.br")
        c = imaplib.IMAP4_SSL(s.GMAIL_IMAP_HOST)
        c.login(s.GMAIL_EMAIL, s.GMAIL_APP_PASSWORD)
        ok, _ = c.append("INBOX", "(\\Flagged)", imaplib.Time2Internaldate(time.time()), m.as_bytes())
        c.logout()
        print(f"[GYG] aviso na caixa b2b@: {ok} {assunto[:70]}")
        if assunto.startswith("LANCAR A MAO"):
            email_lucas(assunto, texto)
        return ok == "OK"
    except Exception as e:
        print(f"[GYG] aviso FALHOU: {type(e).__name__}: {str(e)[:120]}")
        return False


def chave_aviso():
    """Chave do canal, tirada de um segredo que ja vive no Railway. O site so guarda o hash dela."""
    return hmac.new(_srv().GMAIL_APP_PASSWORD.encode(), b"lc-aviso-robo-v1", hashlib.sha256).hexdigest()


def email_lucas(assunto, texto):
    """Copia por e-mail pro Lucas, so do que nao entrou no LCX (pedido dele, 28/12/2026). Sai pelo site, que o Railway bloqueia SMTP."""
    chave = chave_aviso()
    for i in range(3):
        try:
            r = requests.post("https://lucascarvalhoturismo.com.br/wp-json/lc/v1/aviso-robo", json={"assunto": assunto, "texto": texto},
                              headers={"X-LC-Chave": chave}, timeout=30)
            if r.status_code == 200 and r.json().get("ok"):
                print(f"[AVISO] e-mail pro Lucas: OK {assunto[:60]}")
                return True
            erro = f"HTTP {r.status_code}"
        except Exception as e:
            erro = type(e).__name__
        time.sleep(3 * (i + 1))
    print(f"[AVISO] e-mail pro Lucas FALHOU: {erro} {assunto[:60]}")
    return False


_alertas = {}


def ligar_civitatis(s):
    """Problema do robo da Civitatis (login, LCX mudou, erros seguidos) tambem vai por e-mail, no maximo 1 por tipo a cada 6 h."""
    antigo = s.record_alert

    def novo(tipo, msg, details=""):
        if tipo not in ("ACTION_ID_SWAPPED",) and time.time() - _alertas.get(tipo, 0) > 21600:
            _alertas[tipo] = time.time()
            email_lucas(f"ROBO CIVITATIS: {msg}"[:150], f"{msg}\n\n{details}\n\nReserva da Civitatis pode ter ficado sem lancar no LCX. Confira a caixa b2b@.")
        return antigo(tipo, msg, details)
    s.record_alert = novo


def avisar(chave, assunto, texto):
    if chave not in _avisos and enviar(assunto, texto):
        _avisos.add(chave)


def procurar(lcx, ref, nome, data="", tid="", fone=""):
    """(situacao, id da venda, pagina). situacao: 'existe', 'nao' ou 'erro'."""
    base = _srv().LCX_BASE
    fone = re.sub(r"\D", "", fone)[-8:]
    fone = fone if len(fone) == 8 else ""
    kw = dict(headers={"Accept": "text/html"}, timeout=20, allow_redirects=False)
    try:
        if not lcx.logged_in and not lcx.login():
            return "erro", "", ""
        vistos = []
        for termo in [ref] + ([nome] if len(norm(nome)) >= 5 else []) + ([fone] if fone else []):
            r = lcx.session.get(f"{base}/dashboard/vendas", params={"search": termo}, **kw)
            if r.status_code != 200:
                lcx.logged_in = False
                return "erro", "", ""
            for vid in list(dict.fromkeys(re.findall(r"/dashboard/vendas/(cm[a-z0-9]+)", r.text)))[:8]:
                if vid in vistos:
                    continue
                vistos.append(vid)
                v = lcx.session.get(f"{base}/dashboard/vendas/{vid}", **kw)
                if v.status_code != 200:
                    return "erro", "", ""
                pessoa = norm(nome) in norm(v.text) or (fone and fone in re.sub(r"[\s().-]", "", v.text))
                if ref in v.text or (tid and tid in v.text and data in v.text and pessoa):
                    return "existe", vid, v.text
        return "nao", "", ""
    except Exception as e:
        print(f"[GYG] erro ao procurar #{ref}: {type(e).__name__}")
        return "erro", "", ""


def montar(r, lcx_t):
    cod, tid, pais, cidade = lcx_t
    faixas = ", ".join(f"{q} {f}" for q, f in r["faixas"])
    notas = [f"Reserva GetYourGuide #{r['ref']}", f"Preco cheio: R$ {r['preco']:.2f}", f"Codigo: {cod}", f"Horario: {r['hora']}",
             f"Pessoas: {faixas}", f"Idioma do guia: {r['idioma'] or 'nao informado'}"]
    if r["pickup"]:
        notas.append(f"Hotel ou encontro: {r['pickup']}")
    return {
        "customer": {"name": f"{r['nome']} *GYG* #{r['ref']}", "email": r["email"], "cpfPassport": "", "whatsapp": r["fone"]},
        "tripCountry": pais, "tripCity": cidade, "meetingPoint": r["pickup"], "tripStartDate": r["data"], "tripEndDate": r["data"],
        "numberOfPeople": r["pax"], "status": "PENDING",
        "items": [{"country": pais, "city": cidade, "tourName": r["titulo"], "tourId": tid, "priceTier": "ADULT",
                   "numberOfPeople": r["pax"], "tourDate": r["data"], "price": r["preco"], "isGift": False}],
        "payments": [{"method": "CASH", "amount": r["preco"], "status": "pending"}],
        "participants": [{"name": r["nome"], "email": r["email"], "cpfPassport": "", "whatsapp": r["fone"], "dietaryRestrictionLabel": []}],
        "notes": " | ".join(notas), "saleOriginId": "sale_origin_getyourguide", "saleType": "B2B", "saleReferralType": "NAO",
    }


def resumo(r):
    return "\n".join([f"Reserva {r['ref']}", r.get("titulo", ""), f"{r.get('data', '')} {r.get('hora', '')} | {r.get('pax', '?')} pessoas | R$ {r.get('preco', 0):.2f}",
                      f"Cliente: {r.get('nome', '')} | {r.get('fone', '')}", f"Idioma do guia: {r.get('idioma', '')}", f"Hotel ou encontro: {r.get('pickup') or 'nao informado'}"])


def link(vid):
    return f"{_srv().LCX_BASE}/dashboard/vendas/{vid}"


def nova(lcx, r, canceladas, alteradas, n):
    ref = r["ref"]
    if ref in _feitas or ref in canceladas:
        return
    n["novas"] += 1
    t = passeio(r)
    sit, _, _ = procurar(lcx, ref, r["nome"], r["data"], t[1] if t else "", r["fone"])
    if sit == "existe":
        _feitas.add(ref)
        n["ja"] += 1
        return
    if sit == "erro":
        n["depois"] += 1
        return
    falta = [k for k in ("titulo", "data", "hora", "pax", "nome", "preco") if not r[k]]
    motivo = ("faltou no aviso: " + ", ".join(falta)) if falta else "passeio que o robo ainda nao conhece" if not t \
        else "a data mudou antes do lancamento" if ref in alteradas else "o LCX recusou a venda" if _tentativas[ref] >= MAX_TENTATIVAS else ""
    if motivo:
        n["barradas"] += 1
        print(f"[GYG][ATENCAO] {ref} NAO lancada: {motivo} '{r['titulo']}'")
        avisar(ref, f"LANCAR A MAO: reserva GetYourGuide {ref} nao entrou no LCX",
               f"{resumo(r)}\n\nMotivo: {motivo}.\nAo lancar no LCX, coloque a referencia {ref} nas observacoes.")
        return
    _tentativas[ref] += 1
    res = type(lcx).create_sale(lcx, montar(r, t)) or {}
    if res.get("success") and not re.search(r'"success"\s*:\s*false', str(res.get("response") or "")):
        _feitas.add(ref)
        n["lancadas"] += 1
        print(f"[GYG] {ref} LANCADA no LCX > {t[0]} {r['data']} {r['hora']} {r['pax']}pax R${r['preco']}")
        saida = datetime.fromisoformat(f"{r['data']}T{r['hora']}:00").replace(tzinfo=BR)
        if saida - datetime.now(timezone.utc) < timedelta(hours=24):
            avisar("u" + ref, f"URGENTE GetYourGuide {ref}: passeio em menos de 24h", resumo(r) + "\n\nJa lancada no LCX.")
    else:
        n["erros"] += 1
        print(f"[GYG] {ref} falhou ao criar: {str(res.get('error') or res.get('response'))[:250]}")


def mudou(lcx, r, n):
    """Cancelada ou alterada: avisa com o link da venda. Nao mexe no LCX."""
    chave = f"{r['tipo']}{r['ref']}{r.get('data', '')}{r.get('hora', '')}"
    if chave in _avisos:
        return
    nome = r.get("nome") or _nomes.get(r["ref"], "")
    sit, vid, _ = procurar(lcx, r["ref"], nome)
    if sit == "erro":
        return
    n[r["tipo"].lower()] += 1
    if r["tipo"] == "CANCELADA":
        if sit == "nao":
            _avisos.add(chave)
            print(f"[GYG] {r['ref']} cancelada e nao esta no LCX, nada a fazer")
            return
        avisar(chave, f"CANCELAR NO LCX: GetYourGuide {r['ref']} foi cancelada", f"O cliente {nome} cancelou a reserva {r['ref']} na GetYourGuide.\n\nCancele a venda: {link(vid)}")
    else:
        onde = f"Venda no LCX: {link(vid)}" if vid else "Nao achei a venda no LCX."
        avisar(chave, f"MUDAR A DATA NO LCX: GetYourGuide {r['ref']}", f"A reserva {r['ref']}, cliente {nome}, mudou na GetYourGuide.\n\nNova data: {r.get('data')} {r.get('hora')}\n{onde}")


def aprender(lcx, todos):
    """Titulo desconhecido com 2 ou mais vendas, todas no mesmo passeio do LCX, passa a ser conhecido."""
    por_id = {v[1]: v for v in P.values()}
    achados = defaultdict(list)
    for r in todos:
        if r["tipo"] != "NOVA" or not r["data"] or norm(r["titulo"]) in TITULOS:
            continue
        sit, _, pag = procurar(lcx, r["ref"], r["nome"])
        if sit == "existe":
            ids = set(re.findall(r'"tourId":"(cm[a-z0-9]+)"', pag.replace('\\"', '"')))
            achados[(norm(r["titulo"]), periodo(r["hora"]))].append(ids.pop() if len(ids) == 1 else "")
    for k, v in achados.items():
        if len(v) >= 2 and len(set(v)) == 1 and v[0] in por_id:
            _aprendido[k] = por_id[v[0]]
    print(f"[GYG] passeios conhecidos={len(TITULOS)} aprendidos={[(k[0][:40], v[0]) for k, v in _aprendido.items()]}")


def rodar():
    global _primeira
    if os.environ.get("GYG_OFF") == "1":
        return
    try:
        lcx = _srv().lcx_client
        agora = datetime.now(timezone.utc)
        todos = avisos(dias=120 if _primeira else 5)
        for r in todos:
            if r.get("nome"):
                _nomes[r["ref"]] = r["nome"]
        if _primeira:
            ligar_civitatis(_srv())
            print(f"[AVISO] canal de e-mail ligado, conferencia={hashlib.sha256(chave_aviso().encode()).hexdigest()}")
            aprender(lcx, todos)
            if agora < datetime(2026, 12, 28, 1, 30, tzinfo=timezone.utc):  # so na ligacao, prova que o e-mail sai
                enviar("Robo da GetYourGuide ligado", "A partir de agora, reserva nova da GetYourGuide entra sozinha no LCX em uns 5 minutos.\n"
                       "Quando nao der, chega aqui um e-mail LANCAR A MAO.\nCancelamento e mudanca de data chegam aqui e continuam sendo feitos a mao.")
        canceladas = {r["ref"] for r in todos if r["tipo"] == "CANCELADA"}
        alteradas = {r["ref"] for r in todos if r["tipo"] == "ALTERADA"}
        n = dict(novas=0, lancadas=0, ja=0, barradas=0, depois=0, erros=0, cancelada=0, alterada=0)
        for r in todos:
            if r["em"] < CORTE:
                continue
            if r["tipo"] == "NOVA":
                nova(lcx, r, canceladas, alteradas, n)
            elif not _primeira or agora - r["em"] < timedelta(hours=2):  # reinicio nao repete aviso velho
                mudou(lcx, r, n)
        _primeira = False
        print("[GYG] " + " ".join(f"{k}={v}" for k, v in n.items()) + f" lidos={len(todos)}")
    except Exception as e:
        print(f"[GYG] leitura falhou: {type(e).__name__}: {str(e)[:200]}")
