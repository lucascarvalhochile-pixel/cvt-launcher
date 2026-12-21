"""
WSGI wrapper que blinda TODAS as libs de rede (direta e indireta) e adiciona watchdog.
"""
import imaplib
import socket
import requests
import os
import signal
import threading
import time

# 1. IMAP timeout
_orig_IMAP4_SSL = imaplib.IMAP4_SSL

class _IMAP4_SSL_Timeout(_orig_IMAP4_SSL):
    def __init__(self, *args, **kwargs):
        kwargs.setdefault('timeout', 30)
        super().__init__(*args, **kwargs)

imaplib.IMAP4_SSL = _IMAP4_SSL_Timeout
print('[IMAP-PATCH] timeout=30s')

# 2. Socket default timeout
socket.setdefaulttimeout(60)
print('[SOCKET-PATCH] default=60s')

# 3. requests
_orig_session_request = requests.Session.request

def _patched_session_request(self, method, url, **kwargs):
    kwargs.setdefault('timeout', 30)
    return _orig_session_request(self, method, url, **kwargs)

requests.Session.request = _patched_session_request

_orig_api_request = requests.api.request

def _patched_api_request(method, url, **kwargs):
    kwargs.setdefault('timeout', 30)
    return _orig_api_request(method, url, **kwargs)

requests.api.request = _patched_api_request
requests.request = _patched_api_request
print('[REQUESTS-PATCH] timeout=30s')

# 4. httplib2 (gspread usa esse por baixo em algumas versoes)
try:
    import httplib2
    _orig_http_init = httplib2.Http.__init__
    def _patched_http_init(self, *args, **kwargs):
        kwargs.setdefault('timeout', 30)
        return _orig_http_init(self, *args, **kwargs)
    httplib2.Http.__init__ = _patched_http_init
    print('[HTTPLIB2-PATCH] Http default timeout=30s')
except ImportError:
    print('[HTTPLIB2-PATCH] httplib2 nao instalado — ignorando')

# 5. urllib3 (via requests sao cobertos, mas se algo cria urllib3 direto nao estava)
try:
    import urllib3
    _orig_urlopen = urllib3.PoolManager.urlopen
    def _patched_urlopen(self, method, url, **kwargs):
        kwargs.setdefault('timeout', urllib3.util.Timeout(connect=10, read=30))
        return _orig_urlopen(self, method, url, **kwargs)
    urllib3.PoolManager.urlopen = _patched_urlopen
    print('[URLLIB3-PATCH] PoolManager timeout aplicado')
except Exception as e:
    print(f'[URLLIB3-PATCH] erro: {e}')

# 6. google.auth / googleapiclient se existirem (gspread em versoes novas)
try:
    import google.auth.transport.requests as gatr
    _orig_gatr_request = gatr.Request.__call__
    def _patched_gatr_request(self, url, method='GET', body=None, headers=None, timeout=30, **kwargs):
        return _orig_gatr_request(self, url, method=method, body=body, headers=headers, timeout=timeout, **kwargs)
    gatr.Request.__call__ = _patched_gatr_request
    print('[GOOGLE-AUTH-PATCH] Request timeout=30s')
except Exception as e:
    print(f'[GOOGLE-AUTH-PATCH] nao aplicado: {e}')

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

    server.lcx_client.create_sale = _patched_create_sale
    server._CVT_B2B_PATCH_APPLIED = True
    print('[CVT-B2B-PATCH v2] create_sale patch OK')


# WATCHDOG: mata processo se scan preso >8min (Railway relanca).
WATCHDOG_MAX_SECONDS = int(os.environ.get('WATCHDOG_MAX_SECONDS', '480'))
WATCHDOG_CHECK_INTERVAL = 60

def _watchdog_worker():
    print(f'[WATCHDOG] Iniciado. Mata processo se scan preso >{WATCHDOG_MAX_SECONDS}s')
    time.sleep(180)  # grace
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
                        print(f'[WATCHDOG] Scan preso ha {int(age)}s — matando processo')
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
print(f'[WATCHDOG] lancado (max {WATCHDOG_MAX_SECONDS}s, grace 180s)')


@server.app.route('/admin/trigger-scan', methods=['GET', 'POST'])
def admin_trigger_scan():
    server.auto_scan_status['running'] = False
    server.auto_scan_status['last_result'] = 'MANUAL_RESET_AT_' + datetime.now().isoformat()
    return jsonify({'ok': True, 'status': server.auto_scan_status})


@server.app.route('/admin/scan-health', methods=['GET'])
def admin_scan_health():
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


@server.app.route('/admin/force-restart', methods=['POST'])
def admin_force_restart():
    import sys; sys.stdout.flush(); sys.stderr.flush()
    threading.Thread(target=lambda: (time.sleep(1), os.kill(os.getpid(), signal.SIGTERM)), daemon=True).start()
    return jsonify({'ok': True, 'msg': 'processo morto em 1s'})


app = server.app
