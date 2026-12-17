"""
WSGI wrapper que:
1. Monkey-patcha imaplib.IMAP4_SSL pra default timeout=30s
   (sem timeout, Gmail IMAP trava indefinido e congela auto_scan — causou
   o apagao de 11/12/2026 a 17/12/2026, 6 dias sem lancar reservas).
2. Monkey-patcha lcx_client.create_sale pra injetar saleOriginId/saleType/saleReferralType.
3. Adiciona endpoint /admin/trigger-scan pra resetar running flag manualmente.

Setado via Railway startCommand: gunicorn wsgi_b2b:app --bind 0.0.0.0:$PORT ...
"""
import imaplib

# Patch IMAP4_SSL pra default timeout=30s
_orig_IMAP4_SSL = imaplib.IMAP4_SSL

class _IMAP4_SSL_Timeout(_orig_IMAP4_SSL):
    def __init__(self, *args, **kwargs):
        kwargs.setdefault('timeout', 30)
        super().__init__(*args, **kwargs)

imaplib.IMAP4_SSL = _IMAP4_SSL_Timeout
print('[IMAP-PATCH] imaplib.IMAP4_SSL default timeout=30s aplicado')

import server
from datetime import datetime
from flask import jsonify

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


# Endpoint manual pra resetar o running flag caso trave de novo
@server.app.route('/admin/trigger-scan', methods=['GET', 'POST'])
def admin_trigger_scan():
    """Reseta flag running do auto_scan. Proximo loop iteration pega a continuacao."""
    server.auto_scan_status['running'] = False
    server.auto_scan_status['last_result'] = 'MANUAL_RESET_AT_' + datetime.now().isoformat()
    return jsonify({'ok': True, 'status': server.auto_scan_status})


app = server.app
