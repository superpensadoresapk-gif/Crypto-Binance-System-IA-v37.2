"""Recuperación cuando ninguna clave abre la configuración o las claves API guardadas.

Aparta copias de lo ilegible en Datos; no borra operaciones, licencias ni contraseña.
Después hay que volver a introducir las claves API y revisar la configuración.
"""
import argparse
import os
import sys
from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))


def main(argv=None):
    parser=argparse.ArgumentParser(description="Apartar configuración y claves API que ya no se pueden descifrar")
    parser.add_argument("--si",action="store_true",help="No pedir confirmación")
    args=parser.parse_args(argv)
    from app_bootstrap import data_dir,load_env_files
    load_env_files()
    folder=data_dir();folder.mkdir(parents=True,exist_ok=True)
    os.environ["CRYPTO_BOT_DATA_DIR"]=str(folder)
    print(f"Carpeta: {folder}")
    print("Cierra el programa antes de continuar. Si hay posiciones abiertas, el bot no las")
    print("gestionará hasta que vuelvas a introducir las claves y selecciones su modo.")
    if not args.si and input("Escribe SI para continuar: ").strip().upper() not in {"SI","SÍ"}:
        raise SystemExit("Cancelado; no se modificó nada")
    from session_secret import reset_unreadable
    result=reset_unreadable(folder)
    if not (result["config_backup"] or result["cleared_fields"]):
        print("Todo es legible con la clave actual; no se modificó nada.")
        return 0
    if result["config_backup"]:print("Configuración apartada en:",result["config_backup"])
    if result["cleared_fields"]:
        print("Copia de la base en:",result["database_backup"])
        print("Hay que volver a introducir:",", ".join(result["cleared_fields"]))
    print("Listo. Arranca el programa: empieza en DEMO con AutoTrader apagado.")
    return 0


if __name__=="__main__":raise SystemExit(main())
