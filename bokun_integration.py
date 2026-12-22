"""
Bokun -> LCX (Viator, GetYourGuide via Bokun, site).

Roda dentro do auto-scan do server.py, que chama BokunClient.list_recent_bookings().
Desde 22/12/2026 essa chamada faz o trabalho inteiro aqui e devolve [], para o laco
antigo do server.py nao lancar nada (ele nao reconhecia as proprias vendas e
recriaria a mesma reserva a cada 5 minutos).

Travas:
- so lanca reserva criada depois de BOKUN_CUTOFF; as antigas so aparecem em log de ensaio
- so CONFIRMED, em BRL, com passeio mapeado, data, pax e preco
- procura no LCX por "*bkn* #CODIGO" e pelo codigo da OTA; na duvida, nao lanca
- no maximo 2 tentativas por reserva
Desliga com BOKUN_OFF=1. So ensaio com BOKUN_ENSAIO=1.
"""
import hmac
import hashlib
import base64
import json
import os
import re
import sys
import requests
from datetime import datetime, timezone, timedelta

BOKUN_API_BASE = "https://api.bokun.io"
BOKUN_CUTOFF = os.environ.get("BOKUN_CUTOFF", "2026-12-22T20:00:00+00:00")
JANELA_DIAS = 7
MAX_TENTATIVAS = 2

# Mapping Bokun activity_id -> LCX tour code
# Updated 2026-06-22 after Phase 1+2+3 (40 tours)
BOKUN_TO_LCX = {
    # Phase 1 - Originally imported
    "1237764": "CHISAN035",   # Andes Panoramico
    "1237777": "CHISAN106",   # Vina del Mar + Valparaiso
    "1237753": "PERCUS002",   # City Tour Cusco
    "1237754": "PERCUS001",   # Machu Picchu Classic (no Karina sheet code)
    "1237756": "PERCUS003",   # Maras Moray Salineras (no Karina sheet code)
    "1237757": "PERPUN001",   # Lago Titicaca (no Karina sheet code)
    "1237758": "PERCUS005",   # Vinicunca Montanha 7 Cores
    "1237759": "PERCUS020",   # Vale Sagrado dos Incas
    "1237762": "PERLIM024",   # Ballestas + Huacachina
    "1237763": "PERLIM025",   # City Tour Lima (no Karina sheet code)
    # Phase 1 - New
    "1237814": "CHISAN067",   # Portillo + Laguna del Inca
    "1237815": "CHISAN107",   # Vinicola Alyan Family
    "1237817": "CHISAN034",   # Parque Farellones
    "1237818": "CHISAN061",   # Isla Negra + Algarrobo + Undurraga
    "1237819": "CHISAN071",   # Safari Rancagua
    "1237820": "CHISAN1682",  # Andes Full Day Valle Nevado
    "1237824": "COLSAO079",   # Johnny Cay
    "1237825": "CHISAN109",   # Concha y Toro Centro del Vino
    "1237827": "CHISAN116",   # Vinicola Undurraga
    "1237828": "CHIATA016",   # Tour Astronomico Atacama
    # Phase 2
    "1237832": "CHISAN110",   # Concha y Toro Marques
    "1237833": "CHISAN111",   # Casillero del Diablo Noite
    "1237835": "PERCUS010",   # Quadriciclo Montanha 7 Cores (no Karina code, custom)
    "1237836": "CHISAN112",   # Sunset Infinitum Valle Nevado (no Karina code, custom)
    "1237837": "CHISAN040",   # Cajon del Maipo + Yeso + Termas
    "1237839": "CHIATA010",   # Lagunas Baltinache
    "1237840": "CHIATA014",   # Termas de Puritama
    "1237841": "ARGMEN001",   # Bodega Chandon Mendoza (no Karina code, custom)
    "1237842": "MEXCAN001",   # Isla Mujeres Catamara (no Karina code, custom)
    "1237843": "DOMSDQ001",   # Isla Saona Premium (no Karina code, custom)
    # Phase 3
    "1237844": "ARGBUE001",   # Buenos Aires City Tour (no Karina code, custom)
    "1237845": "ARGBUE002",   # Tigre + Delta Classico (no Karina code, custom)
    "1237846": "ARGBUE003",   # Delta del Tigre Premium (no Karina code, custom)
    "1237847": "ARGUSH001",   # Ushuaia City Tour (no Karina code, custom)
    "1237848": "ARGUSH002",   # Canal Beagle (no Karina code, custom)
    "1237849": "MEXCAN002",   # Chichen Itza
    "1237850": "MEXCAN003",   # Isla Contoy
    "1237852": "DOMSDQ002",   # Isla Saona VIP
    "1237853": "COLCAR025",   # Rosario Islands Cartagena
    "1237854": "ARGBAR001",   # Cerro Tronador Bariloche
}


# Prefixos que o server.py nao conhece
DESTINO_EXTRA = {
    "PERPUN": ("Peru", "Puno"),
    "ARGMEN": ("Argentina", "Mendoza"),
    "ARGUSH": ("Argentina", "Ushuaia"),
    "ARGBAR": ("Argentina", "Bariloche"),
    "DOMSDQ": ("República Dominicana", "Punta Cana"),
}

_feitas = set()
_tentativas = {}
_avisadas = set()


def _srv():
    """server.py ja carregado (gunicorn server:app). Import tardio evita ciclo."""
    return sys.modules.get("server") or sys.modules["__main__"]


def _uma_vez(chave, msg):
    if chave not in _avisadas:
        _avisadas.add(chave)
        print(msg)


def _ms_para_data(v):
    """Bokun manda epoch em ms (meia-noite UTC do dia do passeio) ou texto ISO."""
    if isinstance(v, (int, float)) and v > 0:
        return datetime.fromtimestamp(v / 1000, timezone.utc).strftime("%Y-%m-%d")
    if isinstance(v, str) and re.match(r"\d{4}-\d{2}-\d{2}", v):
        return v[:10]
    return ""


def _criada_em(b):
    v = b.get("creationDate")
    if isinstance(v, (int, float)) and v > 0:
        return datetime.fromtimestamp(v / 1000, timezone.utc)
    if isinstance(v, str):
        try:
            d = datetime.fromisoformat(v.replace("Z", "+00:00"))
            return d if d.tzinfo else d.replace(tzinfo=timezone.utc)
        except ValueError:
            pass
    return None


def _dinheiro(v):
    """Aceita numero, texto ou {"amount": "10.00", "currency": "BRL"}."""
    if isinstance(v, dict):
        v = v.get("amount")
    try:
        return round(float(v or 0), 2)
    except (TypeError, ValueError):
        return 0.0


def forma(o, nivel=0):
    """So os nomes dos campos (sem dado de cliente), para diagnostico no log."""
    if isinstance(o, dict):
        if nivel >= 3:
            return "{..}"
        return {k: forma(v, nivel + 1) for k, v in o.items() if k not in ("customer", "passengers", "answers")}
    if isinstance(o, list):
        return [forma(o[0], nivel + 1)] if o else []
    return type(o).__name__


def ler_itens(b):
    """Passeios validos da reserva, aceitando os dois formatos da API."""
    itens = []
    for pb in b.get("productBookings") or b.get("activityBookings") or []:
        if str(pb.get("status") or "CONFIRMED").upper() not in ("CONFIRMED", "ARRIVED"):
            continue
        prod = pb.get("product") or pb.get("activity") or {}
        pid = str(prod.get("id") or pb.get("productId") or pb.get("activityId") or "")
        pax = pb.get("totalParticipants") or len(pb.get("passengers") or []) or 0
        itens.append({
            "pid": pid,
            "titulo": prod.get("title") or pb.get("title") or "",
            "codigo": BOKUN_TO_LCX.get(pid, ""),
            "data": _ms_para_data(pb.get("startDate")) or _ms_para_data(pb.get("startDateTime")),
            "pax": int(pax),
            "preco": _dinheiro(pb.get("totalPrice")) or _dinheiro(pb.get("totalPriceAsMoney")),
        })
    return itens


def problemas(b, itens):
    p = []
    if b.get("status") and str(b["status"]).upper() != "CONFIRMED":
        p.append(f"status={b.get('status')}")
    if str(b.get("currency") or "").upper() != "BRL":
        p.append(f"moeda={b.get('currency')}")
    if not itens:
        p.append("sem passeio valido")
    for i in itens:
        for campo in ("codigo", "data", "pax", "preco"):
            if not i[campo]:
                p.append(f"{campo} vazio (produto {i['pid'] or '?'})")
    return p


def _destino(codigo):
    pais, cidade = _srv().tour_code_destino(codigo)
    return (pais, cidade) if pais else DESTINO_EXTRA.get(codigo[:6], ("", ""))


def existe_no_lcx(lcx, cc, externo=""):
    """True se ja existe OU se nao deu pra conferir."""
    if not lcx.logged_in and not lcx.login():
        return True
    base = _srv().LCX_BASE
    try:
        for termo in [cc] + ([externo] if len(externo) >= 6 else []):
            r = lcx.session.get(f"{base}/dashboard/vendas", params={"search": termo},
                                headers={"Accept": "text/html"}, timeout=20, allow_redirects=False)
            if r.status_code != 200:
                lcx.logged_in = False
                print(f"[BOKUN] LCX HTTP {r.status_code} ao conferir #{cc}, nao lanco agora")
                return True
            tem_venda = re.search(r'href="/dashboard/vendas/cm[a-z0-9]+"', r.text)
            if re.search(rf"\*bkn\*\s*#{re.escape(cc)}(?![\w-])", r.text, re.I) or (termo == externo and tem_venda):
                return True
    except Exception as e:
        print(f"[BOKUN] erro ao conferir #{cc} no LCX: {type(e).__name__}, nao lanco agora")
        return True
    return False


def montar_venda(b, itens):
    cc = b["confirmationCode"]
    cli = b.get("customer") or {}
    nome = f"{cli.get('firstName') or ''} {cli.get('lastName') or ''}".strip() or "Cliente Bokun"
    fone = cli.get("phoneNumber") or cli.get("mobile") or ""
    externo = str(b.get("externalBookingReference") or "")
    canal = (b.get("channel") or {}).get("title") or (b.get("agent") or {}).get("title") or "Bokun"
    out, conferir = [], []
    for i in itens:
        pais, cidade = _destino(i["codigo"])
        item = {"country": pais, "city": cidade, "tourName": i["titulo"] or i["codigo"],
                "priceTier": "ADULT", "numberOfPeople": i["pax"], "tourDate": i["data"],
                "price": i["preco"], "isGift": False}
        tid = _srv()._resolve_tour_id(i["codigo"])
        if tid:
            item["tourId"] = tid
        else:
            conferir.append(i["codigo"])
        out.append(item)
    total = round(sum(i["preco"] for i in itens), 2)
    datas = sorted(i["data"] for i in itens)
    pax = max(i["pax"] for i in itens)
    notas = [f"Reserva Bokun #{cc}", f"Canal: {canal}", f"Preco cheio: R$ {total:.2f}",
             "Codigos: " + ", ".join(i["codigo"] for i in itens)]
    if externo:
        notas.append(f"Ref. da OTA: {externo}")
    if conferir:
        notas.append("CONFERIR PASSEIO: " + ", ".join(conferir))
    return {
        "customer": {"name": f"{nome} *bkn* #{cc}", "email": cli.get("email") or "", "cpfPassport": "", "whatsapp": fone},
        "tripCountry": out[0]["country"], "tripCity": out[0]["city"], "meetingPoint": "",
        "tripStartDate": datas[0], "tripEndDate": datas[-1], "numberOfPeople": pax,
        "status": "PENDING", "items": out,
        "payments": [{"method": "CASH", "amount": total, "status": "pending"}],
        "participants": [{"name": nome, "email": cli.get("email") or "", "cpfPassport": "",
                          "whatsapp": fone, "dietaryRestrictionLabel": []}],
        "notes": " | ".join(notas),
        # LCX nao tem origem Viator/Bokun; o canal vai nas observacoes
        "saleOriginId": "sale_origin_getyourguide" if "getyourguide" in canal.lower().replace(" ", "") else "sale_origin_b2b_agencia_parceira",
        "saleType": "B2B", "saleReferralType": "NAO",
    }


def processar(reservas):
    lcx = _srv().lcx_client
    corte = datetime.fromisoformat(BOKUN_CUTOFF)
    ensaio_geral = os.environ.get("BOKUN_ENSAIO") == "1"
    n = dict(novas=0, lancadas=0, ja=0, barradas=0, erros=0)
    for b in reservas:
        cc = b.get("confirmationCode") or ""
        if not cc or cc in _feitas:
            continue
        itens = ler_itens(b)
        prob = problemas(b, itens)
        criada = _criada_em(b)
        resumo = "; ".join(f"{i['pid']}>{i['codigo']} {i['data']} {i['pax']}pax R${i['preco']}" for i in itens)
        if criada is None or criada < corte or ensaio_geral:
            _uma_vez(cc, f"[BOKUN][ENSAIO] #{cc} criada={criada} {resumo} problemas={prob}")
            _uma_vez("forma", f"[BOKUN][FORMA] {json.dumps(forma(b))[:3500]}")
            continue
        n["novas"] += 1
        if prob:
            n["barradas"] += 1
            _uma_vez(cc + str(prob), f"[BOKUN][ATENCAO] #{cc} NAO lancada: {prob} {resumo}")
            if itens and ("a" + cc) not in _avisadas:
                _avisadas.add("a" + cc)
                _srv().record_alert("BOKUN_BARRADA", f"Reserva Bokun #{cc} precisa de lancamento manual", str(prob))
            continue
        if _tentativas.get(cc, 0) >= MAX_TENTATIVAS:
            n["erros"] += 1
            continue
        if existe_no_lcx(lcx, cc, str(b.get("externalBookingReference") or "")):
            n["ja"] += 1
            continue
        _tentativas[cc] = _tentativas.get(cc, 0) + 1
        # metodo da classe: o wsgi_b2b troca o da instancia e carimba origem Civitatis
        res = type(lcx).create_sale(lcx, montar_venda(b, itens)) or {}
        if re.search(r'"success"\s*:\s*false', str(res.get("response") or "")):
            res = {"success": False, "error": res.get("response")}
        if res.get("success"):
            _feitas.add(cc)
            n["lancadas"] += 1
            print(f"[BOKUN] #{cc} LANCADA no LCX")
        else:
            n["erros"] += 1
            print(f"[BOKUN] #{cc} falhou ao criar: {str(res.get('error'))[:200]}")
            if _tentativas[cc] >= MAX_TENTATIVAS:
                _srv().record_alert("BOKUN_FALHOU", f"Reserva Bokun #{cc} nao entrou no LCX", str(res.get("error"))[:300])
    print("[BOKUN] " + " ".join(f"{k}={v}" for k, v in n.items()) + f" total_lido={len(reservas)}")
    return n


class BokunClient:
    """Thin Bokun API client with HMAC-SHA1 signing."""

    def __init__(self, access_key, secret_key):
        self.access_key = access_key
        self.secret_key = secret_key.encode()

    def _sign(self, method, path):
        date_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        string_to_sign = f"{date_str}{self.access_key}{method}{path}"
        signature = base64.b64encode(
            hmac.new(self.secret_key, string_to_sign.encode(), hashlib.sha1).digest()
        ).decode()
        return {
            "X-Bokun-Date": date_str,
            "X-Bokun-AccessKey": self.access_key,
            "X-Bokun-Signature": signature,
            "Accept": "application/json",
            "Content-Type": "application/json",
        }

    def _request(self, method, path, body=None):
        headers = self._sign(method, path)
        url = f"{BOKUN_API_BASE}{path}"
        if method == "POST":
            data = json.dumps(body) if body else "{}"
            r = requests.post(url, headers=headers, data=data, timeout=20)
        else:
            r = requests.get(url, headers=headers, timeout=20)
        r.raise_for_status()
        return r.json()

    def buscar(self, dias=JANELA_DIAS):
        agora = datetime.now(timezone.utc)
        ini = agora - timedelta(days=dias)
        faixa = {"from": int(ini.timestamp() * 1000), "to": int(agora.timestamp() * 1000)}
        data = self._request("POST", "/booking.json/booking-search",
                             {"creationDateRange": faixa, "page": 1, "pageSize": 100})
        itens = data.get("items") or data.get("results") or []
        if len(itens) >= 100:
            print("[BOKUN][ATENCAO] 100 reservas na pagina, pode haver mais")
        return itens

    def list_recent_bookings(self, since_minutes=10):
        """Chamado pelo server.py. Processa tudo aqui e devolve [] de proposito."""
        if os.environ.get("BOKUN_OFF") == "1":
            return []
        try:
            global _leitura_inicial
            if _leitura_inicial:
                # 1a volta: le o historico so para o log de ensaio
                _leitura_inicial = False
                reservas = self.buscar(dias=200)
            else:
                reservas = self.buscar()
            processar(reservas)
        except Exception as e:
            print(f"[BOKUN] busca falhou: {type(e).__name__}: {str(e)[:200]}")
        return []


_leitura_inicial = True
