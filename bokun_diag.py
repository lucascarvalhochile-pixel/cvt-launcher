"""
Diagnostico: mostra no log onde a Bokun manda preco, moeda, hora e tarifa. Nunca imprime dado de cliente.
"""
import re

FORA = {"customer", "passengers", "answers", "mainContactDetails", "questions", "notes", "activityLogs", "vendor", "seller",
        "contactDetails", "photos", "keyPhoto", "recipient", "issuer", "description", "excerpt", "fields"}
QUERO = re.compile(r"price|amount|total|currency|commission|due|paid|rate|startdate|starttime|quantity|channel|externalb|participants|^id$", re.I)


def caminhos(o, base="", nivel=0, out=None):
    out = [] if out is None else out
    if nivel > 7 or len(out) > 400:
        return out
    if isinstance(o, dict):
        for k, v in o.items():
            if k in FORA:
                continue
            p = f"{base}.{k}" if base else k
            if isinstance(v, (dict, list)):
                caminhos(v, p, nivel + 1, out)
            elif v not in (None, "", False) and QUERO.search(p.rsplit(".", 1)[-1]) or (v and p.endswith((".hour", ".minute"))):
                out.append(f"{p}={str(v)[:40]}")
    elif isinstance(o, list):
        for n, v in enumerate(o[:3]):
            caminhos(v, f"{base}[{n}]", nivel + 1, out)
    return out


def mostrar(rotulo, o):
    linhas = caminhos(o)
    print(f"[BOKUN][DIAG] {rotulo} chaves={sorted(o.keys()) if isinstance(o, dict) else type(o).__name__}")
    for i in range(0, len(linhas), 12):
        print(f"[BOKUN][DIAG] {rotulo} {i}: " + " | ".join(linhas[i:i + 12]))
