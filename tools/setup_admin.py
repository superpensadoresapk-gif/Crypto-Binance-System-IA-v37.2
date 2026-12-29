"""Configura contraseña local sin contraseñas compartidas ni revelar secretos."""
import argparse
import getpass
import os
import sys
from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))


def main():
    parser=argparse.ArgumentParser(description="Crear/actualizar operador y administrador LOCAL")
    parser.add_argument("--user",default="admin")
    parser.add_argument("--from-env",action="store_true",help="Usar BOT_ADMIN_PASSWORD, sin imprimirla")
    args=parser.parse_args()
    from app_bootstrap import data_dir,load_env_files
    load_env_files()
    os.environ["CRYPTO_BOT_DATA_DIR"]=str(data_dir())
    password=os.getenv("BOT_ADMIN_PASSWORD","") if args.from_env else getpass.getpass("Nueva contraseña (mín. 12 caracteres): ")
    if not args.from_env and password!=getpass.getpass("Repite la contraseña: "):
        raise SystemExit("Las contraseñas no coinciden")
    from server.operator_account import set_operator_password
    try:set_operator_password(args.user,password)
    except ValueError as exc:raise SystemExit(str(exc))
    print("Operador y administrador configurados. Inicia sesión en API Config con el usuario elegido.")
    print("No se modificaron claves Binance ni se realizaron llamadas externas.")


if __name__=="__main__":main()
