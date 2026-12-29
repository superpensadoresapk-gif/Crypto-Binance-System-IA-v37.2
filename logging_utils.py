"""
logging_utils.py — Handlers de logging robustos, compartidos por main.py y
sistema_monitor.py (evita import circular con main.py).
"""
import logging
import logging.handlers

class SafeRotatingFileHandler(logging.handlers.RotatingFileHandler):
    """
    RotatingFileHandler tolerante a fallos de E/S en Windows.

    En Windows, si otro proceso tiene el archivo de log abierto en el instante
    exacto de la rotación (segunda instancia del bot, antivirus, indexador,
    el launcher GUI, etc.), `os.rename()` lanza `PermissionError: [WinError 32]`
    y el handler original queda con `self.stream = None`, provocando un
    "--- Logging error ---" repetido en cada línea posterior. Esta versión
    absorbe ese fallo puntual, se asegura de reabrir el archivo actual para no
    perder logs, y reintenta la rotación en el próximo ciclo en vez de romper.
    """

    def doRollover(self):
        try:
            super().doRollover()
        except (PermissionError, OSError):
            if self.stream is None:
                try:
                    self.stream = self._open()
                except Exception:
                    pass

    def emit(self, record):
        try:
            super().emit(record)
        except (PermissionError, OSError):
            try:
                if self.stream is None:
                    self.stream = self._open()
            except Exception:
                pass
