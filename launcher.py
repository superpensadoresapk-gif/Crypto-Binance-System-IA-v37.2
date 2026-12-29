"""
launcher.py — Ventana de lanzamiento de Crypto Binance System IA

Es el punto de entrada del .exe. Prepara la carpeta de datos, pide la contraseña la
primera vez, arranca el servidor local y lo detiene guardando el estado al cerrar.
"""
import json
import logging
import multiprocessing
import os
import socket
import sys
import threading
import time
import tkinter as tk
import urllib.request
import webbrowser
from tkinter import messagebox
from app_bootstrap import APP_NAME, data_dir, load_env_files, prepare_data_dir, resource_dir
from session_secret import SessionSecretError, UnreadableConfigError, reset_unreadable

HOST = '127.0.0.1'
CLOSE_TIMEOUT = 20.0
BG = '#0a0e1a'
GOLD = '#f0b90b'
GREEN = '#0ecb81'
RED = '#f6465d'
WHITE = '#f1f5f9'
GRAY = '#94a3b8'


def configured_port() -> int:
    try:
        port = int(os.environ.get('BOT_PORT') or 5000)
    except ValueError:
        return 5000
    return port if 1 <= port <= 65535 else 5000


def reserve_port(port: int):
    """Ocupa el puerto antes de cargar el bot: dos copias nunca comparten datos ni cuenta."""
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    if os.name != 'nt':
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        listener.bind((HOST, port))
        return listener
    except OSError:
        listener.close()
        return None


def already_running(url: str) -> bool:
    try:
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(url + '/health', timeout=3) as response:
            return json.load(response).get('service') == 'crypto-binance-system-ia'
    except Exception:
        return False


class PasswordDialog(tk.Toplevel):
    """Crea o cambia la contraseña local de API Config."""

    def __init__(self, parent, first: bool):
        super().__init__(parent, bg=BG, padx=24, pady=18)
        from server.operator_account import MIN_PASSWORD, operator_username
        self.saved = False
        self.title('Crear contraseña' if first else 'Cambiar contraseña')
        self.resizable(False, False)
        self.transient(parent)
        intro = f'Con este usuario entrarás en API Config para guardar tus claves de Binance.\nContraseña: mínimo {MIN_PASSWORD} caracteres.'
        tk.Label(self, text=intro, bg=BG, fg=WHITE, justify='left', wraplength=340).pack(anchor='w', pady=(0, 10))
        self.user = self._field('Usuario')
        self.user.insert(0, operator_username())
        self.password = self._field('Contraseña', hidden=True)
        self.repeat = self._field('Repite la contraseña', hidden=True)
        self.error = tk.Label(self, bg=BG, fg=RED, justify='left', wraplength=340)
        self.error.pack(anchor='w', pady=(8, 0))
        tk.Button(self, text='Guardar', command=self._save).pack(pady=(10, 0))
        self.bind('<Return>', lambda _event: self._save())
        self.bind('<Escape>', lambda _event: self.destroy())
        self.password.focus_set()
        self.grab_set()

    def _field(self, label, hidden=False):
        tk.Label(self, text=label, bg=BG, fg=GRAY).pack(anchor='w', pady=(6, 0))
        entry = tk.Entry(self, width=42, show='•' if hidden else '')
        entry.pack(anchor='w')
        return entry

    def _save(self):
        from server.operator_account import set_operator_password
        if self.password.get() != self.repeat.get():
            self.error.config(text='Las contraseñas no coinciden')
            return
        try:
            set_operator_password(self.user.get().strip(), self.password.get())
        except Exception as exc:
            self.error.config(text=str(exc) if isinstance(exc, ValueError) else f'No se pudo guardar: {type(exc).__name__}: {exc}')
            return
        self.saved = True
        self.destroy()


class BotLauncher:

    def __init__(self):
        self.root = tk.Tk()
        self.root.title(APP_NAME)
        self.root.configure(bg=BG)
        self.root.geometry('440x330')
        self.root.resizable(False, False)
        self.env_problems = load_env_files()
        self.port = configured_port()
        self.url = f'http://{HOST}:{self.port}'
        self.server = None
        self.worker = None
        self.failure = None
        self.ready = False
        self.close_deadline = None
        self._build_ui()
        self.root.protocol('WM_DELETE_WINDOW', self.close)
        self.root.report_callback_exception = self._unexpected
        self.root.after(100, self.start)

    def _build_ui(self):
        try:
            self.root.iconbitmap(str(resource_dir() / 'static' / 'favicon.ico'))
        except tk.TclError:
            pass  # solo decorativo; Linux no admite .ico
        tk.Label(self.root, text='₿ Crypto Binance IA', bg=BG, fg=GOLD, font=('Arial', 20, 'bold')).pack(pady=(20, 10))
        self.status_lbl = tk.Label(self.root, bg=BG, fg=WHITE, wraplength=400, justify='center')
        self.status_lbl.pack(pady=8)
        self.open_btn = tk.Button(self.root, text='Abrir Dashboard', state='disabled', command=lambda: webbrowser.open(self.url))
        self.open_btn.pack(pady=(10, 14))
        self.password_btn = tk.Button(self.root, text='Cambiar contraseña', state='disabled', command=self.change_password)
        self.password_btn.pack(pady=3)
        tk.Button(self.root, text='Abrir carpeta de datos', command=self.open_data_folder).pack(pady=3)

    def show(self, text, color=WHITE):
        self.status_lbl.config(text=text, fg=color)

    def _unexpected(self, kind, exc, trace):
        # Sin consola, un error de la ventana sería invisible.
        logging.getLogger('Launcher').error('Error en la ventana', exc_info=(kind, exc, trace))
        self.show(f'Error inesperado: {kind.__name__}: {exc}', RED)

    def start(self):
        self.show('Preparando…')
        self.root.update_idletasks()
        listener = reserve_port(self.port)
        if listener is None:
            if already_running(self.url):
                self.show('El programa ya estaba abierto en otra ventana.', GOLD)
                self.open_btn.config(state='normal')
                webbrowser.open(self.url)
            else:
                self.show(f'Otro programa ocupa el puerto {self.port}. Ciérralo, o pon BOT_PORT=5001 en el archivo .env y vuelve a abrir.', RED)
            return
        if not self._prepare_data():
            listener.close()
            return
        self.password_btn.config(state='normal')
        from server.operator_account import password_is_set
        if not password_is_set():
            self.root.wait_window(PasswordDialog(self.root, first=True))
        self.show('Iniciando servidor…')
        self.worker = threading.Thread(target=self._serve, args=(listener,), daemon=True, name='servidor')
        self.worker.start()
        self.root.after(200, self._poll)

    def _prepare_data(self) -> bool:
        try:
            try:
                prepare_data_dir()
            except UnreadableConfigError as exc:
                question = (f'{exc.summary}\n\n¿Apartar una copia de lo ilegible y empezar en DEMO con AutoTrader apagado?\n'
                            'Tendrás que volver a introducir tus claves API. Si hay posiciones abiertas, el bot no las '
                            'gestionará hasta entonces.')
                if not messagebox.askyesno('No se puede leer la configuración', question, icon='warning', default='no'):
                    self.show('Configuración ilegible. Restaura la clave anterior y vuelve a abrir el programa.', RED)
                    return False
                reset_unreadable(data_dir())
            return True
        except (SessionSecretError, OSError) as exc:
            self.show(f'No se puede usar la carpeta de datos: {exc}', RED)
            return False

    def _serve(self, listener):
        """Hilo del servidor. La interfaz solo se toca desde _poll, en el hilo principal."""
        try:
            import uvicorn
            import main
            config = uvicorn.Config(main.app, host=HOST, port=self.port, log_level='info', log_config=None, timeout_graceful_shutdown=5)
            self.server = uvicorn.Server(config)
            if self.close_deadline is None:
                self.server.run(sockets=[listener])
        except BaseException as exc:
            logging.getLogger('Launcher').exception('El servidor no pudo arrancar')
            self.failure = f'{type(exc).__name__}: {exc}'
        finally:
            listener.close()

    def _poll(self):
        running = self.worker.is_alive()
        if self.close_deadline is not None:
            if not running or time.monotonic() > self.close_deadline:
                self.root.destroy()
                return
            if self.server is not None and self.server.started:
                self.server.should_exit = True  # pedirlo antes omitiría el guardado de estado
        elif not running:
            self.ready = False
            self.open_btn.config(state='disabled')
            self.show(f'El servidor se detuvo. {self.failure or ""}\nRevisa bot.log en la carpeta de datos.', RED)
            return
        elif self.server is not None and self.server.started and not self.ready:
            self.ready = True
            from server.operator_account import password_is_set
            if self.env_problems:
                self.show('Servidor activo, pero .env no se pudo leer:\n' + '\n'.join(self.env_problems), GOLD)
            elif not password_is_set():
                self.show('Servidor activo. Falta tu contraseña: pulsa "Cambiar contraseña" para poder guardar tus claves.', GOLD)
            else:
                self.show('Servidor activo', GREEN)
            self.open_btn.config(state='normal')
            webbrowser.open(self.url)
        self.root.after(200, self._poll)

    def change_password(self):
        dialog = PasswordDialog(self.root, first=False)
        self.root.wait_window(dialog)
        if dialog.saved:
            if self.ready:
                self.show('Servidor activo', GREEN)
            messagebox.showinfo('Contraseña', 'Contraseña actualizada. Úsala para entrar en API Config.')

    def open_data_folder(self):
        folder = data_dir()
        folder.mkdir(parents=True, exist_ok=True)
        if os.name == 'nt':
            os.startfile(folder)
        else:
            webbrowser.open(folder.as_uri())

    def close(self):
        if self.close_deadline is not None:
            return
        if self.worker is None or not self.worker.is_alive():
            self.root.destroy()
            return
        if not messagebox.askokcancel('Cerrar el programa', 'Al cerrar, el bot se detiene y deja de vigilar tus operaciones abiertas.'):
            return
        self.show('Guardando estado y cerrando…')
        self.open_btn.config(state='disabled')
        self.close_deadline = time.monotonic() + CLOSE_TIMEOUT


def run():
    multiprocessing.freeze_support()
    # El .exe no tiene consola: sin destino, los mensajes de las bibliotecas fallarían.
    for name in ('stdout', 'stderr'):
        if getattr(sys, name) is None:
            setattr(sys, name, open(os.devnull, 'w', encoding='utf-8'))
    BotLauncher().root.mainloop()
    logging.shutdown()
    os._exit(0)  # el estado ya está guardado; no esperar a descargas de red pendientes


if __name__ == '__main__':
    run()
