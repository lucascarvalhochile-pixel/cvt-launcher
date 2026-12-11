"""
WSGI wrapper que monkey-patcha lcx_client.create_sale para injetar
saleOriginId, saleType e saleReferralType em TODO payload enviado ao LCX.

Patch aplicado no metodo create_sale do cliente (nao no build) para garantir
que funciona independente de onde o payload foi gerado (CVT, Bokun, outros).

Setado via Railway startCommand: gunicorn wsgi_b2b:app --bind 0.0.0.0:$PORT ...
"""
import server

if not getattr(server, '_CVT_B2B_PATCH_APPLIED', False):
    _original_create_sale = server.lcx_client.create_sale

    def _patched_create_sale(sale_data):
        if isinstance(sale_data, dict):
            sale_data['saleOriginId'] = 'sale_origin_civitatis'
            sale_data['saleType'] = 'B2B'
            sale_data['saleReferralType'] = 'NAO'
        return _original_create_sale(sale_data)

    # Bind a instancia pra funcionar como bound method
    import types
    server.lcx_client.create_sale = _patched_create_sale
    server._CVT_B2B_PATCH_APPLIED = True
    print('[CVT-B2B-PATCH v2] lcx_client.create_sale patcheado: saleOriginId=sale_origin_civitatis, saleType=B2B, saleReferralType=NAO')

app = server.app
