"""
WSGI wrapper + watchdog em subprocess (nao afetado por GIL do main).
"""
import imaplib
import socket
import requests
import os
import signal
import subprocess
import sys
import threading
import time

# ============================================================
# 1. Spawna watchdog em PROCESSO SEPARADO (nao sofre GIL deadlock)
# ============================================================
_WATCHDOG_STARTED = os.environ.get('CVT_WATCHDOG_STARTED') == '1'

if not _WATCHDOG_STARTED:
    os.environ['CVT_WATCHDOG_STARTED'] = '1'
    try:
        _parent_pid = os.getpid()
        _watchdog_proc = subprocess.Popen(
            [sys.executable, 'watchdog_proc.py', str(_parent_pid)],
            stdout=subprocess.DEVNULL,  # logs no proprio script
            stderr=subprocess.STDOUT,
            start_new_session=True,  # independente do processo gunicorn
        )
        print(f'[WATCHDOG-PROC] spawneado pid={_watchdog_proc.pid} parent={_parent_pid}', flush=True)
    except Exception as e:
        print(f'[WATCHDOG-PROC] falhou: {e}', flush=True)


# ============================================================
# 2. Monkey-patches de timeout em TODAS as libs
# ============================================================
_orig_IMAP4_SSL = imaplib.IMAP4_SSL

class _IMAP4_SSL_Timeout(_orig_IMAP4_SSL):
    def __init__(self, *args, **kwargs):
        kwargs.setdefault('timeout', 30)
        super().__init__(*args, **kwargs)

imaplib.IMAP4_SSL = _IMAP4_SSL_Timeout
print('[IMAP-PATCH] timeout=30s')

socket.setdefaulttimeout(60)
print('[SOCKET-PATCH] default=60s')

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

try:
    import httplib2
    _orig_http_init = httplib2.Http.__init__
    def _patched_http_init(self, *args, **kwargs):
        kwargs.setdefault('timeout', 30)
        return _orig_http_init(self, *args, **kwargs)
    httplib2.Http.__init__ = _patched_http_init
    print('[HTTPLIB2-PATCH] timeout=30s')
except ImportError:
    pass

try:
    import urllib3
    _orig_urlopen = urllib3.PoolManager.urlopen
    def _patched_urlopen(self, method, url, **kwargs):
        kwargs.setdefault('timeout', urllib3.util.Timeout(connect=10, read=30))
        return _orig_urlopen(self, method, url, **kwargs)
    urllib3.PoolManager.urlopen = _patched_urlopen
    print('[URLLIB3-PATCH] timeout aplicado')
except Exception as e:
    print(f'[URLLIB3-PATCH] erro: {e}')


# ============================================================
# 3. Import server e patch create_sale
# ============================================================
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


# ============================================================
# 4. Endpoints admin (fallback caso o subprocess watchdog nao dispare)
# ============================================================
@server.app.route('/admin/trigger-scan', methods=['GET', 'POST'])
def admin_trigger_scan():
    server.auto_scan_status['running'] = False
    server.auto_scan_status['last_result'] = 'MANUAL_RESET_AT_' + datetime.now().isoformat()
    return jsonify({'ok': True, 'status': server.auto_scan_status})


@server.app.route('/admin/scan-health', methods=['GET'])
def admin_scan_health():
    last_run = server.auto_scan_status.get('last_run')
    if not last_run:
        return jsonify({'healthy': False, 'reason': 'never_ran', 'seconds_since_last_run': 999999, 'status': server.auto_scan_status})
    try:
        dt = datetime.fromisoformat(last_run)
        age = (datetime.now() - dt).total_seconds()
        healthy = age < 600
        return jsonify({
            'healthy': healthy,
            'seconds_since_last_run': int(age),
            'status': server.auto_scan_status,
        })
    except Exception as e:
        return jsonify({'healthy': False, 'reason': str(e), 'seconds_since_last_run': 999999, 'status': server.auto_scan_status})


@server.app.route('/admin/force-restart', methods=['POST'])
def admin_force_restart():
    sys.stdout.flush(); sys.stderr.flush()
    threading.Thread(target=lambda: (time.sleep(1), os.kill(os.getpid(), signal.SIGTERM)), daemon=True).start()
    return jsonify({'ok': True, 'msg': 'processo morto em 1s'})


app = server.app
