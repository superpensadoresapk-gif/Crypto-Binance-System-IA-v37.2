"""Diagnóstico Binance DEMO/REAL SOLO LECTURA: nunca coloca/cancela órdenes."""
import argparse
import json
import math
from pathlib import Path
import sqlite3
import sys

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))


def main(argv=None):
    parser=argparse.ArgumentParser(description='Verificar claves, permisos, filtros y cuenta Binance SIN enviar órdenes')
    parser.add_argument('--mode',choices=['DEMO','REAL'],default='DEMO')
    parser.add_argument('--market',choices=['SPOT','FUTURES','BOTH'],default='FUTURES')
    parser.add_argument('--output',help='Guardar diagnóstico en JSON privado (opcional)')
    args=parser.parse_args(argv)
    from app_bootstrap import data_dir,load_env_files
    load_env_files()
    from runtime_config import DEFAULT_CONFIG,resolve_credentials
    from secret_storage import read_row
    cfg={**DEFAULT_CONFIG,'trading_mode':args.mode}
    row={};storage_error=False;unreadable=[]
    key,secret=resolve_credentials(cfg,{})
    if not(key or secret):
        folder=data_dir()
        database=folder/'licencias.db'
        if database.exists():
            from session_secret import SessionSecretError,ensure_session_secret
            try:
                ensure_session_secret(folder)
                with sqlite3.connect(database.resolve().as_uri()+'?mode=ro',uri=True) as connection:
                    connection.row_factory=sqlite3.Row
                    stored=connection.execute('SELECT * FROM operator_config WHERE id=1').fetchone()
                    row,unreadable=read_row(stored)
            except (SessionSecretError,sqlite3.Error):storage_error=True
        key,secret=resolve_credentials(cfg,row)
        prefix={'DEMO':'binance_demo_api_','REAL':'binance_api_'}[args.mode]
        storage_error=storage_error or any(name.startswith(prefix) for name in unreadable)
    report={'mode':args.mode,'backend':'EXCHANGE','read_only':True,'orders_sent':0,
            'api_key_present':bool(key),'api_secret_present':bool(secret),'secret_storage_error':storage_error,'markets':{}}
    if not(key and secret):
        report.update(ok=False,error='Las claves guardadas no se pueden descifrar con la clave local actual; vuelve a introducirlas en API Config' if storage_error else 'Faltan claves completas del modo seleccionado')
    else:
        from binance_client import BinanceClient
        kinds=('SPOT','FUTURES') if args.market=='BOTH' else (args.market,)
        for kind in kinds:
            native=BinanceClient(api_key=key,api_secret=secret,market_type=kind,trading_mode=args.mode)
            account=native.get_account()
            entry={'host':native._base_url(),'credentials_verified':isinstance(account,dict),'can_trade':False}
            if not isinstance(account,dict):
                error=native.last_error or {}
                entry.update(error_code=error.get('code'),http_status=error.get('status'),
                             action='Revisar claves de este entorno, permisos, IP autorizada y conectividad')
            else:
                entry['can_trade']=account.get('canTrade') is True
                entry['available_usdt']=native.get_balance('USDT')
                if entry['available_usdt'] is not None and not math.isfinite(float(entry['available_usdt'])):entry['available_usdt']=None
                filters=native.get_lot_size('BTCUSDT')
                entry['btc_filters_available']=bool(filters)
                if kind=='FUTURES':
                    mode=native.get_position_mode();positions=native.get_open_positions();algos=native.get_open_algo_orders()
                    entry.update(position_mode='HEDGE' if mode is True else 'ONE_WAY' if mode is False else 'UNVERIFIED',
                                 open_positions=len(positions) if isinstance(positions,list) else None,
                                 open_algo_orders=len(algos) if isinstance(algos,list) else None,
                                 multi_assets_margin=account.get('multiAssetsMargin') is True)
                    entry['supported_account_mode']=not entry['multi_assets_margin']
                    if not entry['supported_account_mode']:entry['action']='La ejecución requiere USD-M Single-Asset/ISOLATED'
            report['markets'][kind]=entry
        report['ok']=all(x['credentials_verified'] and x['can_trade'] and x.get('btc_filters_available',False)
                         and x.get('supported_account_mode',True) for x in report['markets'].values())
    text=json.dumps(report,indent=2,ensure_ascii=False,allow_nan=False)
    print(text)
    if args.output:Path(args.output).write_text(text+'\n',encoding='utf-8')
    return 0 if report['ok'] else 2


if __name__=='__main__':raise SystemExit(main())
