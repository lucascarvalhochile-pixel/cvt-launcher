"""
Watchdog em PROCESSO SEPARADO.

Executado via subprocess.Popen a partir do wsgi_b2b.py. Como e processo
independente, nao compartilha GIL/thread-locks com o CVT main — mesmo que
o main trave em GIL deadlock, este watchdog continua rodando e manda
SIGKILL pro main.

Uso: python3 watchdog_proc.py <parent_pid>
"""
import os
import sys
import time
import signal
import json
import urllib.request

HEALTH_URL = os.environ.get('CVT_HEALTH_URL', 'http://127.0.0.1:' + os.environ.get('PORT', '5000') + '/admin/scan-health')
MAX_AGE = int(os.environ.get('WATCHDOG_MAX_SECONDS', '480'))
CHECK_INTERVAL = 60
GRACE = 180

def check_once():
    try:
        with urllib.request.urlopen(HEALTH_URL, timeout=10) as r:
            data = json.loads(r.read().decode())
            return data.get('seconds_since_last_run', 0)
    except Exception as e:
        print(f'[WATCHDOG-PROC] fetch error: {e}', flush=True)
        return 0  # considera OK se nao conseguir ler (nao mata gratuito)

def main():
    parent_pid = int(sys.argv[1]) if len(sys.argv) > 1 else os.getppid()
    print(f'[WATCHDOG-PROC] iniciado | parent_pid={parent_pid} | url={HEALTH_URL} | max={MAX_AGE}s', flush=True)
    time.sleep(GRACE)
    while True:
        age = check_once()
        if age > MAX_AGE:
            print(f'[WATCHDOG-PROC] scan preso {int(age)}s — matando parent {parent_pid}', flush=True)
            try:
                os.kill(parent_pid, signal.SIGTERM)
                time.sleep(10)
                os.kill(parent_pid, signal.SIGKILL)
            except ProcessLookupError:
                print('[WATCHDOG-PROC] parent ja morreu — encerrando watchdog', flush=True)
                sys.exit(0)
            except Exception as e:
                print(f'[WATCHDOG-PROC] kill error: {e}', flush=True)
        time.sleep(CHECK_INTERVAL)

if __name__ == '__main__':
    main()
