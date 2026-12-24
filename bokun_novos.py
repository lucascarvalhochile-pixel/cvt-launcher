"""
Passeios da Bokun criados a partir de 24/12/2026 (lotes 6 e 7), somados aos de bokun_lcx.py.
Passeio novo entra aqui: id da Bokun -> (codigo no LCX, id no LCX, pais, destino).
"""
import re

import bokun_lcx

NOVOS = {
    "1394099": ("COLCAR007", "cml8nogyy000z9kzcfb79madr", "Colômbia", "Cartagena"),  # Barranquilla e Santa Marta VIP
    "1394100": ("ARGBUE057", "cml8gzrgf00849kp0m71goz74", "Argentina", "Buenos Aires"),  # City Tour Portenho
    "1394101": ("8219", "cmpr7b2yt000gl404oe437cjj", "Argentina", "Ushuaia"),  # Trem do Fim do Mundo turistica
    "1394102": ("8915", "cmpr7gbxk0020la043nev0omv", "Argentina", "Ushuaia"),  # Trem do Fim do Mundo premium
    "1394103": ("5020", "cmx3i9q0k0077k0078xwqie5b", "Colômbia", "Cartagena"),  # Parasail Cartagena
    "1394104": ("7917", "cmnnfwmcz000ii204qjs4x7e9", "Peru", "Cusco"),  # Machu Picchu Observatorio
    "1394107": ("CHISAN080", "cml8nekdf009t9k4l8eastd1r", "Chile", "Santiago"),  # Transfer IN Santiago
    "1394109": ("3338", "cmnz0qg3a0003l8045bvcyg3a", "Chile", "Santiago"),  # Transfer OUT Santiago
    "1394110": ("3608", "cmo38u2na0015jo04o0f24zya", "Peru", "Cusco"),  # Transfer IN Cusco
    "1394111": ("9475", "cmo38vb51001cjo04gygzsqet", "Peru", "Cusco"),  # Transfer OUT Cusco
    "1394112": ("1933", "cmmdpzde0000xjr04ixtczmm3", "Peru", "Lima"),  # Transfer IN Lima
    "1394113": ("5549", "cmmdq0qgr0015jr04mdsg52sq", "Peru", "Lima"),  # Transfer OUT Lima
}
TRANSFERS = {"CHISAN080", "3338", "3608", "9475", "1933", "5549"}


def respostas(o, nivel=0):
    """Perguntas da reserva (voo, hotel) no formato 'pergunta: resposta', sem repetir."""
    out = []
    if nivel > 6:
        return out
    if isinstance(o, dict):
        perg = o.get("question") or o.get("label") or o.get("title")
        resp = o.get("answer") or o.get("values")
        if isinstance(resp, list):
            resp = ", ".join(str(x) for x in resp if isinstance(x, (str, int, float)))
        if isinstance(perg, str) and isinstance(resp, (str, int, float)) and str(resp).strip() \
                and re.search(r"flight|hotel", perg, re.I):
            out.append(f"{perg.strip()}: {str(resp).strip()[:120]}")
        for v in o.values():
            out += respostas(v, nivel + 1)
    elif isinstance(o, list):
        for v in o:
            out += respostas(v, nivel + 1)
    return list(dict.fromkeys(out))


_montar_original = bokun_lcx.montar_venda


def montar_venda(b, itens):
    """Transfer leva voo, horario e hotel nas observacoes da venda."""
    venda = _montar_original(b, itens)
    if any(i["codigo"] in TRANSFERS for i in itens):
        extra = respostas(b) or ["TRANSFER SEM DADOS DO VOO: pedir voo, horario e hotel ao cliente"]
        venda["notes"] = " | ".join([venda["notes"]] + extra)
    return venda


def aplicar():
    bokun_lcx.PASSEIOS.update(NOVOS)
    bokun_lcx.BOKUN_TO_LCX.update({k: v[0] for k, v in NOVOS.items()})
    bokun_lcx.montar_venda = montar_venda
    print(f"[BOKUN] passeios mapeados: {len(bokun_lcx.PASSEIOS)}")
