"""
Passeios da Bokun criados a partir de 24/12/2026 (lotes 6 a 12), somados aos de bokun_lcx.py.
Passeio novo entra aqui: id da Bokun -> (codigo no LCX, id no LCX, pais, destino).
"""
import os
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
    "1394114": ("COLCAR029", "cml8nokss003p9kzc8jeni1i2", "Colômbia", "Cartagena"),  # Luxury Vip
    "1394115": ("COLCAR027", "cml8nokfi003f9kzctpbp53ed", "Colômbia", "Cartagena"),  # Luxury Club
    "1394116": ("COLCAR049", "cml8nook5006l9kzc36q6fhrx", "Colômbia", "Cartagena"),  # Sunset em Alto Mar - Yate Carrouzel
    "1394117": ("COLCAR003", "cml8nog93000f9kzc013vndee", "Colômbia", "Cartagena"),  # Barco Pirata
    "1394118": ("COLCAR047", "cml8noo6s006b9kzc0rr34fwl", "Colômbia", "Cartagena"),  # Rosário del Mar, Ilha Grande, Ilhas Rosário
    "1394119": ("COLCAR030", "cml8nol07003u9kzco6ul5t5o", "Colômbia", "Cartagena"),  # Majagua, Ilha Grande Ilhas del Rosário
    "1394120": ("COLCAR024", "cml8nojvu00309kzctk1iwy5b", "Colômbia", "Cartagena"),  # Jantar em Fênix Beach
    "1394122": ("COLCAR025", "cml8nok2e00359kzczr3j9pjb", "Colômbia", "Cartagena"),  # Lizamar Beach Club
    "1394124": ("COLCAR002", "cml8nog2k000a9kzcrbmmwgc3", "Colômbia", "Cartagena"),  # 5 Islas Vip + Plancton
    "1394126": ("COLCAR055", "cml8noppv007j9kzcsnd8wx35", "Colômbia", "Cartagena"),  # Volcán del Totumo
    "1394127": ("COLCAR009", "cml8nohar00179kzc3lphr4vk", "Colômbia", "Cartagena"),  # City Tour Climatizado - Manhã
    "1394128": ("COLCAR010", "cml8nohg1001a9kzcoh2ig4pm", "Colômbia", "Cartagena"),  # City Tour Climatizado - Tarde
    "1394129": ("PERCUS000", "cml8r0u9300009kx7np44n8cv", "Peru", "Cusco"),  # 7 Lagunas Ausangate
    "1394130": ("PERCUS013", "cml8r0wiq00139kx7v3i2sojj", "Peru", "Cusco"),  # Pisac + Awanacancha
    "1394131": ("PERCUS014", "cml8r0won00169kx7o1zs3iqm", "Peru", "Cusco"),  # Quadriciclo + Picnic com Lhamas
    "1394132": ("PERCUS011", "cml8r0w6w000x9kx7iiwfx9yy", "Peru", "Lima"),  # Pachacamac + Barranco
    "1394134": ("MEXCAN1014", "cml8noxny00d59kzcoxhanri9", "México", "Cancún"),  # Xcaret Plus
    "1394135": ("MEXCAN1002", "cml8novwt00c59kzc856xn81u", "México", "Cancún"),  # ATV Xtreme Ziplines
    "1394136": ("ARGUSH125", "cml8h0ca600hk9kp0kl5x66kf", "Argentina", "Ushuaia"),  # Trekking Laguna de Los Tempanos e Glaciar Vinciguerra - Verão
    "1394137": ("1407", "cmq829tvo006hjv04nfa48csc", "México", "Cancún"),  # Royal Connection & Garrafon VIP - Premium
    "1394138": ("8307", "cmqaxfxsv0003kk0bese2d0a7", "México", "Cancún"),  # Encounter & Garrafon - Interação Básica
    "1394139": ("4704", "cmxg4t02m00bfmo011igcrvfr", "Colômbia", "Cartagena"),  # Beach Club Sabai
    "1394140": ("9427", "cmoelz74b005el5047g5wvxd1", "Colômbia", "Cartagena"),  # Pa’Ue Beach Club
    "1394143": ("3211", "cmvlel0dj0011kx08wlt1serh", "Colômbia", "Cartagena"),  # Club Ibbiza - Islas del Rosario
    "1394144": ("1979", "cmouhmh6e0010l104bjwwm0xe", "Colômbia", "San Andres"),  # Night Paddle
    "1394148": ("ARGBUE070", "cml8gzvcz009x9kp0hscf0uwl", "Argentina", "Buenos Aires"),  # Tango Piazzolla VIP
    "1394146": ("CHISAN114", "cml8neqpi00ej9k4lpa1e7bpi", "Chile", "Santiago"),  # Vinícola Santa Rita - Manhã
    "1394147": ("1679", "cmp4h7l3f000wl004514tb948", "Chile", "Santiago"),  # Vinícola Santa Rita - Tarde
    "1394145": ("2696", "cmocxesqh000bjr04jzl10orc", "Colômbia", "Cartagena"),  # Aviário Nacional + Península de Barú
    "1394142": ("ARGBUE062", "cml8gzt0q008t9kp0grv2xbrj", "Argentina", "Buenos Aires"),  # Entardecer Rio de La Plata
    "1394123": ("6083", "cmrjglx250001kk0anlces5fc", "Argentina", "El Calafate"),  # Mini Trekking no Glaciar Perito Moreno
    "1394125": ("9545", "cmrjgj1ql000vjy048fh0rlut", "Argentina", "El Calafate"),  # Full Day Torres del Paine
    "1394151": ("COLCAR000", "cml8nofme00009kzc18stt4yh", "Colômbia", "Cartagena"),  # 3 Islas San Bernardo
    "1394179": ("9390", "cmnxczjoo001lla04jmbs6quj", "Colômbia", "Cartagena"),  # Sunset em Alto Mar - Yate Sibarita Master
    "1394180": ("COLCAR040", "cml8nomua00589kzcisdsi0i1", "Colômbia", "Cartagena"),  # Palmarito Beach - Tierra Bomba
    "1394181": ("COLCAR022", "cml8nojij002q9kzcy3c8j8gu", "Colômbia", "Cartagena"),  # Islabela Beach Club
    "1394182": ("7652", "cmmjfgwb60001l104wqnjecfr", "Peru", "Cusco"),  # Valle Sagrado + Moray e Maras + Conexão
    "1394183": ("ARGUSH083", "cml8gzz7e00bq9kp0miy00u40", "Argentina", "Ushuaia"),  # City Tour trem turístico
    "1394271": ("COLCAR016", "cml8noiem001w9kzcprt7tknc", "Colômbia", "Cartagena"),  # Isla Corona
    # 29/12/2026: passeios publicados pela GYG/Bokun que ja existiam no LCX e estavam sem ligacao
    "1242609": ("6058", "cmobl4rpw001fjj04t0fhxdht", "Colômbia", "San Andres"),  # Subwing manha
    "1242609T": ("8366", "cmoblauf2002dib04i6ia086j", "Colômbia", "San Andres"),  # Subwing tarde
    "1396984": ("COLSAO068", "cml8nos4t009c9kzckb6za8tg", "Colômbia", "San Andres"),  # Caiaque transparente manha
    "1396984T": ("COLSAO6040", "cmmdhsorb000gl504yef6qs2u", "Colômbia", "San Andres"),  # Caiaque transparente tarde
    "1395770": ("2140", "cms8x94j001p3l5041xlv3e4d", "Argentina", "Mendoza"),  # Catena Zapata e El Enemigo
    "1396986": ("CHISAN055", "cml8neg5c006w9k4llmdnzjja", "Chile", "Santiago"),  # City Tour Santiago
    "1396987": ("ARGBAR046", "cml8gzn73006h9kp0t1b5waxe", "Argentina", "Bariloche"),  # Roca Negra
    "1396997": ("MEXCAN1016", "cml8noxyh00db9kzc5bvf06sg", "México", "Cancún"),  # Tour Xoximilco
    "1397000": ("CHIATA007", "cml8ne7vk000y9k4lun8ltwsn", "Chile", "Atacama"),  # Geyser del Tatio
    "1397005": ("CHISAN075", "cml8nejgi00949k4l3ypisy2q", "Chile", "Santiago"),  # Helicoptero B-2 30 min
    "1397006": ("CHISAN073", "cml8nej4q008w9k4lq1xjv1ho", "Chile", "Santiago"),  # Spa Day Cajon del Maipo
    "1397009": ("ARGUSH121", "cml8h0azu00h09kp0snd8b7a2", "Argentina", "Ushuaia"),  # Aviao com parada em Tolhuin
    "1397011": ("CHISAN077", "cml8nejtp009e9k4l8ti2nh6j", "Chile", "Santiago"),  # Helicoptero R-66 30 min
    "1397025": ("CHISAN035", "cml8ned4300509k4lqqgqs5ad", "Chile", "Santiago"),  # Andes Panoramico
    "1397028": ("7408", "cmqzpyzff00aule045l7eydu9", "Chile", "Santiago"),  # Sunset Experience em La Parva
    "1397029": ("5602", "cmokaygr30001l204zoir716z", "Chile", "Santiago"),  # Chillan
    "1397030": ("CHISAN062", "cml8neh9l007n9k4ln2jfy8fc", "Chile", "Santiago"),  # Moto Neve Cajon del Maipo
    "1397032": ("ARGBAR050", "cml8gzoum00759kp02dsaqco1", "Argentina", "Bariloche"),  # Snowcat Perito Moreno
    "1397033": ("ARGBAR033", "cml8gzilu004o9kp0jmzlblw9", "Argentina", "Bariloche"),  # Nieve al Limite
    "1397034": ("3182", "cmpygq56l008rlg04pyce13y8", "Argentina", "Bariloche"),  # Winter Night
    "1397035": ("ARGBAR044", "cml8gzm7200679kp01hiy3ozf", "Argentina", "Bariloche"),  # Refugio Arelauquen
    "1397036": ("CHITOR117", "cml8ner9h00ey9k4lz77rwncq", "Chile", "Torres del Paine"),  # Amanhecer Torres del Paine
    "1397037": ("ARGUSH095", "cml8h02xr00de9kp0qaufkonk", "Argentina", "Ushuaia"),  # Mega Tour
    "1397038": ("ARGUSH117", "cml8h09sm00gg9kp08iezrnn7", "Argentina", "Ushuaia"),  # Segredos da Terra do Fogo
    "1397039": ("ARGUSH115", "cml8h095800g69kp0k4zccl70", "Argentina", "Ushuaia"),  # Premier Pass Park Austral 2 dias
    "1397040": ("ARGUSH089", "cml8h013300ck9kp0qeseaqj5", "Argentina", "Ushuaia"),  # Experiencia Antartica moto de neve
    "1397041": ("ARGUSH079", "cml8gzxxr00b69kp0815awi0a", "Argentina", "Ushuaia"),  # Aventura e Neve Park Austral
}
# Reservas que o time ja lancou a mao: o robo nunca lanca de novo
JA_LANCADAS = {x.strip() for x in os.environ.get("BOKUN_JA_LANCADAS", "").split(",") if x.strip()}
# Passeio com mais de uma duracao: so lanca a que tem certeza, o resto vira aviso para lancar a mao
VOOS_30MIN = {"1397005", "1397011"}
AVIAO_USHUAIA, AVIAO_MINIMO = "1397009", 3700  # Tolhuin custa R$ 3967; 1 hora, 3007; 30 minutos, 1797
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
_passeio_original = bokun_lcx.passeio_lcx


def passeio_lcx(pid, tarifa, preco, pax):
    if pid in VOOS_30MIN and re.search(r"60|hour|hora|land|pouso|aterriz", tarifa or ""):
        return None
    if pid == AVIAO_USHUAIA and (not pax or preco / pax < AVIAO_MINIMO):
        return None
    return _passeio_original(pid, tarifa, preco, pax)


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
    bokun_lcx.passeio_lcx = passeio_lcx
    bokun_lcx._feitas.update(JA_LANCADAS)
    print(f"[BOKUN] passeios mapeados: {len(bokun_lcx.PASSEIOS)}, reservas travadas: {len(JA_LANCADAS)}")
