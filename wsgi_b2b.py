"""
WSGI wrapper que monkey-patcha server.build_lcx_sale para injetar
saleOriginId, saleType e saleReferralType em toda venda criada pelo CVT Launcher.

Setado via Procfile: gunicorn wsgi_b2b:app --bind 0.0.0.0:$PORT ...

Patch idempotente: se re-importado nao duplica wrapper.
"""
import server

if not getattr(server, '_CVT_B2B_PATCH_APPLIED', False):
    _original_build_lcx_sale = server.build_lcx_sale

    def _patched_build_lcx_sale(parsed_email):
        result = _original_build_lcx_sale(parsed_email)
        # build_lcx_sale returns (sale_dict, codigo_lcx)
        if isinstance(result, tuple) and len(result) == 2:
            sale, codigo = result
            if sale and isinstance(sale, dict):
                sale['saleOriginId'] = 'sale_origin_civitatis'
                sale['saleType'] = 'B2B'
                sale['saleReferralType'] = 'NAO'
            return sale, codigo
        return result

    server.build_lcx_sale = _patched_build_lcx_sale
    server._CVT_B2B_PATCH_APPLIED = True
    print('[CVT-B2B-PATCH] saleOriginId=sale_origin_civitatis, saleType=B2B, saleReferralType=NAO aplicado')

app = server.app
