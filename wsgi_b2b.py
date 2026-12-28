"""
WSGI wrapper: monkey-patches de timeout + watchdog thread interno.
Subprocess watchdog removido por causar crash loop.
"""
import imaplib
import socket
import requests
import os
import re
import signal
import sys
import threading
import time

# Timeouts em toda lib de rede
_orig_IMAP4_SSL = imaplib.IMAP4_SSL

class _IMAP4_SSL_Timeout(_orig_IMAP4_SSL):
    def __init__(self, *args, **kwargs):
        kwargs.setdefault('timeout', 30)
        super().__init__(*args, **kwargs)

imaplib.IMAP4_SSL = _IMAP4_SSL_Timeout
print('[IMAP-PATCH] timeout=30s', flush=True)

socket.setdefaulttimeout(60)
print('[SOCKET-PATCH] default=60s', flush=True)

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
print('[REQUESTS-PATCH] timeout=30s', flush=True)

try:
    import httplib2
    _orig_http_init = httplib2.Http.__init__
    def _patched_http_init(self, *args, **kwargs):
        kwargs.setdefault('timeout', 30)
        return _orig_http_init(self, *args, **kwargs)
    httplib2.Http.__init__ = _patched_http_init
    print('[HTTPLIB2-PATCH] timeout=30s', flush=True)
except ImportError:
    pass

try:
    import urllib3
    _orig_urlopen = urllib3.PoolManager.urlopen
    def _patched_urlopen(self, method, url, **kwargs):
        kwargs.setdefault('timeout', urllib3.util.Timeout(connect=10, read=30))
        return _orig_urlopen(self, method, url, **kwargs)
    urllib3.PoolManager.urlopen = _patched_urlopen
    print('[URLLIB3-PATCH] timeout aplicado', flush=True)
except Exception as e:
    print(f'[URLLIB3-PATCH] erro: {e}', flush=True)


import server
import civ_urgente
from datetime import datetime
from flask import jsonify

def _venda_ja_no_lcx(sale_data):
    """Procura no LCX o numero da reserva Civitatis, mesmo sem a marca *cvt*
    (o time lanca na mao sem ela). Devolve o id da venda, '' se nao existe,
    ou 'erro' se nao deu para conferir."""
    nome = str(((sale_data or {}).get('customer') or {}).get('name') or '')
    m = re.search(r'\*cvt\*\s*#(\d{6,})\s*$', nome)
    if not m:
        return ''
    num = m.group(1)
    try:
        r = server.lcx_client.session.get(
            f'{server.LCX_BASE}/dashboard/vendas', params={'search': num},
            headers={'Accept': 'text/html'}, timeout=20, allow_redirects=False)
        if r.status_code != 200:
            print(f'[TRAVA-DUP] #{num} LCX HTTP {r.status_code}, nao lanco agora', flush=True)
            server.lcx_client.logged_in = False
            return 'erro'
        ids = re.findall(r'/dashboard/vendas/(cm[a-z0-9]+)', r.text)
        if ids:
            print(f'[TRAVA-DUP] #{num} ja esta no LCX (venda {ids[0]}), nao lanco de novo', flush=True)
            return ids[0]
        return ''
    except Exception as e:
        print(f'[TRAVA-DUP] #{num} erro {type(e).__name__}, nao lanco agora', flush=True)
        return 'erro'


if not getattr(server, '_CVT_B2B_PATCH_APPLIED', False):
    _original_create_sale = server.lcx_client.create_sale

    def _patched_create_sale(sale_data):
        if isinstance(sale_data, dict):
            sale_data['saleOriginId'] = 'sale_origin_civitatis'
            sale_data['saleType'] = 'B2B'
            sale_data['saleReferralType'] = 'NAO'
        ja = _venda_ja_no_lcx(sale_data)
        if ja == 'erro':
            return {'success': False, 'error': 'nao deu para conferir duplicidade no LCX, tenta no proximo scan'}
        if ja:
            return {'success': True, 'sale_id': ja, 'response': 'ja existia no LCX'}
        res = _original_create_sale(sale_data)
        try:
            resp = str((res or {}).get('response') or (res or {}).get('error') or '')
            if '"success":false' in resp.replace(' ', '') or not (res or {}).get('success'):
                nome = str((sale_data.get('customer') or {}).get('name') or '')
                num = nome.rsplit('#', 1)[-1] if '#' in nome else '?'
                print(f'[LCX-RECUSOU] #{num} NAO entrou no LCX: {resp[:400]}', flush=True)
        except Exception as e:
            print(f'[LCX-RECUSOU] erro no log: {e}', flush=True)
        civ_urgente.avisar(sale_data, res)
        return res

    server.lcx_client.create_sale = _patched_create_sale
    civ_urgente.ligar(server)
    server._CVT_B2B_PATCH_APPLIED = True
    print('[CVT-B2B-PATCH v2] create_sale patch OK', flush=True)


# Watchdog em thread daemon (fallback — pode travar junto com GIL)
WATCHDOG_MAX_SECONDS = int(os.environ.get('WATCHDOG_MAX_SECONDS', '480'))

def _watchdog_thread():
    time.sleep(180)  # grace
    while True:
        try:
            status = server.auto_scan_status
            last_run_str = status.get('last_run')
            if status.get('running') and last_run_str:
                dt = datetime.fromisoformat(last_run_str)
                age = (datetime.now() - dt).total_seconds()
                if age > WATCHDOG_MAX_SECONDS:
                    print(f'[WATCHDOG-THREAD] scan preso {int(age)}s — SIGTERM', flush=True)
                    sys.stdout.flush(); sys.stderr.flush()
                    os.kill(os.getpid(), signal.SIGTERM)
                    time.sleep(10)
                    os.kill(os.getpid(), signal.SIGKILL)
        except Exception as e:
            print(f'[WATCHDOG-THREAD] err: {e}', flush=True)
        time.sleep(60)

threading.Thread(target=_watchdog_thread, daemon=True).start()
print(f'[WATCHDOG-THREAD] start max={WATCHDOG_MAX_SECONDS}s', flush=True)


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
