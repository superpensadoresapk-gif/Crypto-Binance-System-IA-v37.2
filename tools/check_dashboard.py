"""Diagnóstico SOLO GET a dashboard loopback ya iniciado; nunca importa/arranca el bot.

Comprueba JSON/primer frame SSE, no solo que /events dé HTTP 200.
No consulta Binance, no modifica cuenta/config ni imprime saldos/trades/claves.
"""
import argparse
import json
from urllib.parse import urlparse
import requests

PATHS=('/health','/api/estado','/api/status','/api/pares-broker',
       '/api/rendimiento-par','/api/estadisticas-ia','/api/filtros-stats')


def first_sse_json(response,max_chars=1_000_000):
    data=[];size=0
    for line in response.iter_lines(chunk_size=1,decode_unicode=True):
        if isinstance(line,bytes):line=line.decode('utf-8')
        size+=len(line)
        if size>max_chars:raise ValueError('Frame SSE demasiado grande')
        if not line:
            if data:
                payload=json.loads('\n'.join(data))
                if not isinstance(payload,dict):raise ValueError('Frame SSE no es objeto JSON')
                return payload
        elif line.startswith('data:'):data.append(line[5:].lstrip(' '))
    raise ValueError('No se recibió frame SSE completo')


def main(argv=None):
    parser=argparse.ArgumentParser(description='Comprobar dashboard local y primer frame de /events, SOLO LECTURA')
    parser.add_argument('--url',default='http://127.0.0.1:5000',help='Solo http a 127.0.0.1, localhost o [::1]')
    args=parser.parse_args(argv)
    parsed=urlparse(args.url)
    if (parsed.scheme!='http' or parsed.hostname not in {'127.0.0.1','localhost','::1'}
        or parsed.username or parsed.password or parsed.query or parsed.fragment or parsed.path not in {'','/'}):
        parser.error('URL debe ser origen HTTP loopback sin credenciales ni path/query')
    base=args.url.rstrip('/')
    report={'read_only':True,'binance_called':False,'orders_sent':0,'routes':{},'sse':{'ok':False}}
    with requests.Session() as session:
        # Never leak local read through environment proxies/redirect to another host.
        session.trust_env=False
        for path in PATHS:
            try:
                with session.get(base+path,timeout=(3,8),allow_redirects=False) as response:
                    entry={'http_status':response.status_code,'ok':False}
                    if response.status_code==200:
                        payload=response.json();entry['ok']=isinstance(payload,dict)
                        if path=='/health':entry['version']=payload.get('version')
                    report['routes'][path]=entry
            except (requests.RequestException,ValueError,AttributeError) as exc:
                report['routes'][path]={'ok':False,'error_type':type(exc).__name__}
        try:
            with session.get(base+'/events',stream=True,timeout=(3,8),allow_redirects=False) as response:
                entry={'http_status':response.status_code,'ok':False}
                if response.status_code==200 and response.headers.get('Content-Type','').startswith('text/event-stream'):
                    payload=first_sse_json(response)
                    entry.update(json_frame_valid=True,status_available=payload.get('status_available',False),
                                 connected=payload.get('conectado') is True)
                    entry['ok']=payload.get('status_available') is True and 'conectado' in payload
                report['sse']=entry
        except (requests.RequestException,ValueError,UnicodeError) as exc:
            report['sse']={'ok':False,'error_type':type(exc).__name__}
    report['ok']=all(x['ok'] for x in report['routes'].values()) and report['sse']['ok']
    print(json.dumps(report,indent=2,ensure_ascii=False,allow_nan=False))
    return 0 if report['ok'] else 2


if __name__=='__main__':raise SystemExit(main())
