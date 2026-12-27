"""
Cliente da API da Bokun. As regras de lancamento no LCX ficam em bokun_lcx.py.

O server.py chama BokunClient.list_recent_bookings() a cada scan. Desde 22/12/2026
essa chamada processa tudo e devolve [], para o laco antigo do server.py nao lancar
nada (ele nao reconhecia as proprias vendas e recriaria a reserva a cada 5 minutos).
Desliga com BOKUN_OFF=1. So ensaio com BOKUN_ENSAIO=1.
"""
import hmac
import hashlib
import base64
import json
import os
import requests
from datetime import datetime, timezone, timedelta

from bokun_lcx import BOKUN_TO_LCX, processar  # noqa: F401 (server.py importa BOKUN_TO_LCX daqui)
from bokun_novos import aplicar
from bokun_diag import mostrar

aplicar()  # soma os passeios novos aos de bokun_lcx.py

BOKUN_API_BASE = "https://api.bokun.io"
JANELA_DIAS = 7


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

    def detalhe(self, codigo):
        """Reserva completa pelo codigo de confirmacao."""
        return self._request("GET", f"/booking.json/booking/{codigo}")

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
                for b in reservas:
                    cc = str(b.get("confirmationCode") or "")
                    if cc.startswith("GET-"):
                        mostrar(f"{cc} busca", b)
                        try:
                            mostrar(f"{cc} detalhe", self.detalhe(cc))
                        except Exception as e:
                            print(f"[BOKUN][DIAG] detalhe falhou: {type(e).__name__}: {str(e)[:160]}")
                        break
            else:
                reservas = self.buscar()
            processar(reservas)
        except Exception as e:
            print(f"[BOKUN] busca falhou: {type(e).__name__}: {str(e)[:200]}")
        return []


_leitura_inicial = True
