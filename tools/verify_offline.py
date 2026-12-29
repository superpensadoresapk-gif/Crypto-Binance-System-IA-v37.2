"""Suite reproducible: red bloqueada ANTES de importar código del sistema."""
import argparse
import os
from pathlib import Path
import socket
import sys
import tempfile

ROOT=Path(__file__).resolve().parents[1]


def main():
    parser=argparse.ArgumentParser(description="Verificación sin claves ni operaciones externas")
    parser.add_argument("--junit",default="qa_results.xml",help="Evidencia JUnit en archivo indicado")
    parser.add_argument("--tests",nargs="+",default=["tests"],help="Archivos/directorio de pruebas")
    args=parser.parse_args()
    os.chdir(ROOT)
    sys.path.insert(0,str(ROOT))
    for name in list(os.environ):
        if name.startswith(("BINANCE_","OPENAI_","DEMO_BINANCE_","TESTNET_BINANCE_")):
            os.environ.pop(name,None)
    os.environ.pop("CRYPTO_BOT_PAPER_MODE",None)
    os.environ.update({"CRYPTO_BOT_TRADING_MODE":"DEMO","CRYPTO_BOT_BACKGROUND_ENABLED":"0",
                       "CRYPTO_BOT_EXECUTION_BACKEND":"EXCHANGE","OMP_NUM_THREADS":"1","OPENBLAS_NUM_THREADS":"1"})
    import requests
    def denied(*args,**kwargs):raise RuntimeError("NETWORK_BLOCKED_OFFLINE_VERIFICATION")
    requests.sessions.Session.request=denied
    socket.create_connection=denied
    original=socket.socket.connect
    def connect(sock,address):
        if sock.family in (socket.AF_INET,socket.AF_INET6):return denied()
        return original(sock,address)
    socket.socket.connect=connect
    original_ex=socket.socket.connect_ex
    def connect_ex(sock,address):
        if sock.family in (socket.AF_INET,socket.AF_INET6):return denied()
        return original_ex(sock,address)
    socket.socket.connect_ex=connect_ex
    with tempfile.TemporaryDirectory(prefix="crypto_bot_qa_") as isolated:
        os.environ["CRYPTO_BOT_DATA_DIR"]=isolated
        import pytest
        return pytest.main(["-q",*args.tests,f"--junitxml={Path(args.junit).resolve()}"])


if __name__=="__main__":raise SystemExit(main())
