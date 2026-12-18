"""
WSGI wrapper que:
1. Monkey-patcha imaplib.IMAP4_SSL pra default timeout=30s.
2. Monkey-patcha socket default timeout=60s (DNS + conexoes TCP cruas).
3. Monkey-patcha requests.Session.request pra default timeout=30s
   (blinda LCX, Civitatis, Google Sheets, qualquer HTTP que nao
   tenha passado timeout explicito — causa do travamento de 18/12).
4. Monkey-patcha lcx_client.create_sale pra injetar saleOriginId/saleType/saleReferralType.
5. Adiciona endpoint /admin/trigger-scan pra resetar running flag manualmente.
6. Adiciona endpoint /admin/scan-health pra ver se auto_scan esta vivo.
7. Watchdog thread: se scan preso >8min, mata o processo (Railway relanca).

Setado via Railway startCommand: gunicorn wsgi_b2b:app --bind 0.0.0.0:$PORT ...
"""
import imaplib
import socket
import requests
import os
import signal
import threading
import time

# 1. Patch IMAP4_SSL pra default timeout=30s
_orig_IMAP4_SSL = imaplib.IMAP4_SSL

class _IMAP4_SSL_Timeout(_orig_IMAP4_SSL):
    def __init__(self, *args, **kwargs):
        kwargs.setdefault('timeout', 30)
        super().__init__(*args, **kwargs)

imaplib.IMAP4_SSL = _IMAP4_SSL_Timeout
print('[IMAP-PATCH] imaplib.IMAP4_SSL default timeout=30s aplicado')

# 2. Default socket timeout — blinda DNS + conexoes TCP raw
socket.setdefaulttimeout(60)
print('[SOCKET-PATCH] socket default timeout=60s aplicado')

# 3. Patch requests.Session.request pra default timeout=30s
_orig_session_request = requests.Session.request

def _patched_session_request(self, method, url, **kwargs):
    kwargs.setdefault('timeout', 30)
    return _orig_session_request(self, method, url, **kwargs)

requests.Session.request = _patched_session_request
print('[REQUESTS-PATCH] requests.Session.request default timeout=30s aplicado')

_orig_api_request = requests.api.request

def _patched_api_request(method, url, **kwargs):
    kwargs.setdefault('timeout', 30)
    return _orig_api_request(method, url, **kwargs)

requests.api.request = _patched_api_request
requests.request = _patched_api_request
print('[REQUESTS-PATCH] requests.request default timeout=30s aplicado')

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

    import types
    server.lcx_client.create_sale = _patched_create_sale
    server._CVT_B2B_PATCH_APPLIED = True
    print('[CVT-B2B-PATCH v2] lcx_client.create_sale patcheado: saleOriginId=sale_origin_civitatis, saleType=B2B, saleReferralType=NAO')


# ─────────────────────────────────────────────────────
# WATCHDOG: se scan preso >8min, mata processo. Railway reinicia automaticamente.
# Causa raiz do travamento recorrente nao identificada por timeouts HTTP/socket.
# Esse watchdog garante que no PIOR caso perdemos 8min de scan e Railway reinicia,
# nao 24h como acontecia antes.
# ─────────────────────────────────────────────────────
WATCHDOG_MAX_SECONDS = int(os.environ.get('WATCHDOG_MAX_SECONDS', '480'))  # 8min default
WATCHDOG_CHECK_INTERVAL = 60  # checa a cada 60s

def _watchdog_worker():
    print(f'[WATCHDOG] Iniciado. Mata processo se scan preso >{WATCHDOG_MAX_SECONDS}s')
    # Grace period: espera 3 min apos boot pra nao matar durante startup
    time.sleep(180)
    while True:
        try:
            status = server.auto_scan_status
            running = status.get('running', False)
            last_run_str = status.get('last_run')
            if running and last_run_str:
                try:
                    last_run = datetime.fromisoformat(last_run_str)
                    age = (datetime.now() - last_run).total_seconds()
                    if age > WATCHDOG_MAX_SECONDS:
                        print(f'[WATCHDOG] Scan preso ha {int(age)}s (>{WATCHDOG_MAX_SECONDS}s). Matando processo pra Railway relancar.')
                        # Flush stdout antes de morrer
                        import sys; sys.stdout.flush(); sys.stderr.flush()
                        os.kill(os.getpid(), signal.SIGTERM)
                        time.sleep(10)
                        os.kill(os.getpid(), signal.SIGKILL)
                except Exception as e:
                    print(f'[WATCHDOG] parse error: {e}')
        except Exception as e:
            print(f'[WATCHDOG] loop error: {e}')
        time.sleep(WATCHDOG_CHECK_INTERVAL)

_watchdog_thread = threading.Thread(target=_watchdog_worker, daemon=True)
_watchdog_thread.start()
print(f'[WATCHDOG] Thread lancada (max {WATCHDOG_MAX_SECONDS}s por scan, grace 180s inicial)')


# Endpoint manual pra resetar o running flag caso trave de novo
@server.app.route('/admin/trigger-scan', methods=['GET', 'POST'])
def admin_trigger_scan():
    """Reseta flag running do auto_scan. Proximo loop iteration pega a continuacao."""
    server.auto_scan_status['running'] = False
    server.auto_scan_status['last_result'] = 'MANUAL_RESET_AT_' + datetime.now().isoformat()
    return jsonify({'ok': True, 'status': server.auto_scan_status})


# Endpoint pra checar se o scan esta vivo (quanto tempo desde last_run)
@server.app.route('/admin/scan-health', methods=['GET'])
def admin_scan_health():
    """Retorna quantos segundos desde o ultimo last_run. >600s indica travamento."""
    last_run = server.auto_scan_status.get('last_run')
    if not last_run:
        return jsonify({'healthy': False, 'reason': 'never_ran', 'status': server.auto_scan_status})
    try:
        dt = datetime.fromisoformat(last_run)
        age = (datetime.now() - dt).total_seconds()
        healthy = age < 600
        return jsonify({
            'healthy': healthy,
            'seconds_since_last_run': int(age),
            'watchdog_max_seconds': WATCHDOG_MAX_SECONDS,
            'status': server.auto_scan_status,
        })
    except Exception as e:
        return jsonify({'healthy': False, 'reason': str(e), 'status': server.auto_scan_status})


# Endpoint pra matar o processo manualmente (Railway reinicia)
@server.app.route('/admin/force-restart', methods=['POST'])
def admin_force_restart():
    """Mata o processo. Railway reinicia automaticamente em ~15s."""
    import sys; sys.stdout.flush(); sys.stderr.flush()
    threading.Thread(target=lambda: (time.sleep(1), os.kill(os.getpid(), signal.SIGTERM)), daemon=True).start()
    return jsonify({'ok': True, 'msg': 'processo sera morto em 1s. Railway relanca.'})


app = server.app
