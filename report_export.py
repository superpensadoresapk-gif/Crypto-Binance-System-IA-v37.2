"""Exportación controlada de reportes visibles para la instalación Windows.

Los datos operativos, credenciales, bases de datos y logs del bot permanecen en
la carpeta privada de datos. Solo se copian al Escritorio los tres archivos
permitidos para consulta humana.
"""
from __future__ import annotations
import os
import shutil
from pathlib import Path
VISIBLE_FILES = ('analysis.log', 'saoc_report.md', 'MEJORAS.md')
VISIBLE_DIR_NAME = 'Crypto Binance System IA - Reportes'

def desktop_dir() -> Path:
    """Devuelve Escritorio, incluyendo el caso habitual de OneDrive en Windows."""
    home = Path.home()
    candidates = []
    one_drive = os.environ.get('OneDrive')
    if one_drive:
        candidates.append(Path(one_drive) / 'Desktop')
    candidates.extend((home / 'Desktop', home / 'Escritorio'))
    for candidate in candidates:
        if candidate.exists():
            return candidate
    result = home / 'Desktop'
    result.mkdir(parents=True, exist_ok=True)
    return result

def visible_reports_dir() -> Path:
    result = desktop_dir() / VISIBLE_DIR_NAME
    result.mkdir(parents=True, exist_ok=True)
    return result

def _write_improvements(report: Path, destination: Path) -> None:
    if not report.exists():
        return
    text = report.read_text(encoding='utf-8', errors='replace')
    marker = '## 4.'
    start = text.find(marker)
    if start < 0:
        start = text.find('## 5.')
    if start < 0:
        start = 0
    destination.write_text('# Mejoras y alertas del sistema\n\n' + text[start:], encoding='utf-8')

def publish_reports(data_dir: str | os.PathLike[str]) -> Path:
    """Publica solo reportes; nunca copia configuración, claves, DB o bot.log."""
    source = Path(data_dir)
    destination = visible_reports_dir()
    allowed = set(VISIBLE_FILES)
    for item in destination.iterdir():
        if item.is_file() and item.name not in allowed:
            try:
                item.unlink()
            except OSError:
                pass
    analysis = source / 'analysis.log'
    report = source / 'saoc_report.md'
    try:
        if analysis.exists():
            shutil.copyfile(analysis, destination / 'analysis.log')
        elif not (destination / 'analysis.log').exists():
            (destination / 'analysis.log').write_text('# Registro de análisis\n\nAún no se ha completado el primer ciclo.\n', encoding='utf-8')
        if report.exists():
            shutil.copyfile(report, destination / 'saoc_report.md')
            _write_improvements(report, destination / 'MEJORAS.md')
        elif not (destination / 'saoc_report.md').exists():
            (destination / 'saoc_report.md').write_text('# Informe SAOC\n\nAún no se ha completado el primer ciclo de auditoría.\n', encoding='utf-8')
        if not (destination / 'MEJORAS.md').exists():
            (destination / 'MEJORAS.md').write_text('# Mejoras y alertas del sistema\n\nSin mejoras registradas todavía.\n', encoding='utf-8')
    except OSError:
        pass
    return destination
