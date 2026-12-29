# Versión 38.2.2 — las claves API se guardan y se cargan

## Qué fallaba

`Error: SESSION_SECRET obligatorio para guardar secretos en SQLite; usar .env local`

El panel cifra las claves antes de guardarlas, pero nada creaba la clave de cifrado y `.env.example` la traía vacía. Sin ella se rechazaba el guardado, y por eso tampoco había nada que cargar al reiniciar.

## Qué cambia

**Claves API**

- La clave de cifrado se crea sola una vez en `Datos/.session_secret.key` y se reutiliza siempre. Un `SESSION_SECRET` que ya usaras sigue valiendo.
- API Key y API Secret se guardan o se borran juntos. Si el cambio falla, se conservan los anteriores.
- El panel muestra el modo real en uso, avisa si `.env` tiene prioridad sobre lo guardado y explica por qué Binance rechaza una conexión.
- Si la clave de cifrado se pierde, el programa ya no se cae ni sobrescribe nada: ofrece apartar una copia y volver a pedir las claves, en DEMO y con AutoTrader apagado.
- La vigilancia de stops y el monitor de eventos usan las claves nuevas sin reiniciar.

**Órdenes sin respuesta de Binance**

- El escáner y las órdenes compartían el "último error". Si Binance no respondía a una orden y en ese instante el escáner recibía un rechazo ajeno, el bot daba la orden por rechazada y dejaba de vigilarla, aunque pudiera haberse ejecutado. Ahora cada hilo lee solo su propio error.
- Si un corte de red impedía que una orden llegara a Binance, el bot la daba por incierta para siempre: no abría más operaciones ni dejaba cambiar las claves API. Si era un cierre, no volvía a intentarlo, y en SPOT la posición quedaba además sin stop. Ahora, cuando pasan 2 minutos y Binance confirma que la orden no existe, libera la reserva o vuelve a decidir con el precio actual. Nunca reenvía la misma orden.
- Si un cierre parcial se ejecutaba a medias y el segundo intento quedaba sin respuesta, el bot consultaba el primero y podía vender de más. Ahora consulta el que corresponde.

**Otros fallos corregidos**

- Telegram: lo guardado se carga al reiniciar, se aplica al momento y un campo vacío ya no lo borra.
- `/events`, `/api/estado` y cuatro rutas heredadas: el paquete 38.2.1 describía este arreglo, pero su código no lo incluía y 32 de sus 225 pruebas fallaban.
- El identificador del equipo para la licencia ya no cambia en cada arranque.
- Había una contraseña de aplicación de Gmail escrita en `email_service.py`. Se ha quitado: configura `SMTP_PASSWORD` en `.env` si usas el correo, y revoca la anterior.
- Una prueba dependía de la hora a la que se ejecutaba y a veces fallaba sin haber ningún error; ahora usa un reloj fijo.

**Creación del `.exe`**

- Nuevos `CREAR_EXE.bat`, `crypto_binance.spec` y `requirements-exe.txt`.
- La ventana pide la contraseña la primera vez, impide abrir dos copias, muestra los errores y guarda el estado al cerrar.
- Los datos quedan en `%APPDATA%\Crypto Binance System IA\Datos`.

No se han cambiado la estrategia, los filtros, los umbrales de señales ni los límites de riesgo.

## Actualizar una instalación que ya usas

1. No lo hagas con posiciones abiertas ni órdenes pendientes.
2. Cierra el programa y guarda una copia de la carpeta entera. Si usabas un `.exe`, copia también `%APPDATA%\Crypto Binance System IA`: tus datos están ahí, no junto al programa.
3. Extrae esta versión en una carpeta **nueva**, no encima de la anterior.
4. Para conservar historial, licencias y ajustes:
   - Si ya usabas un `.exe`, no copies nada: el nuevo usa la misma carpeta, `%APPDATA%\Crypto Binance System IA\Datos`.
   - Si usabas `python main.py`, copia el contenido de tu `Datos` anterior en el `Datos` nuevo antes de abrir el programa. Si vas a usar el `.exe`, cópialo en esa carpeta de `%APPDATA%`.
5. Si tenías `.env`, cópialo también: en la raíz del proyecto o junto al `.exe`.

## Comprobado y límites

El detalle está en `QA_38.2.2.json`. El `.exe` se creó y se usó en Windows simulado (Wine), **no en un Windows real**. No se probaron claves válidas de Binance ni se enviaron órdenes.

Conviene saber:

- El cifrado depende del nombre del equipo. Si lo cambias, tendrás que volver a introducir las claves.
- Si cierras a mano en Binance una posición abierta por el bot, AutoTrader queda bloqueado a propósito, porque el bot no conoce el resultado. El panel no tiene botón para reanudarlo; el final del apartado 5 de `README.md` explica cómo hacerlo.

---

# Historial: parche 38.2.1 — `/events`, estado y rutas heredadas

> Texto original de esa versión. Sus instrucciones de reemplazar dos archivos no se aplican a 38.2.2.

## Causa confirmada

El error reportado no se debe por sí mismo a Windows, Python 3.12, falta de claves ni Binance. La entrega 38.2.0 tenía un defecto: `_legacy_status()` leía `native.account_snapshot_verified`, pero `BinanceClient` no implementaba ese atributo. Al generar el primer frame de `/events` explotaba después del HTTP 200; `EventSource` reconectaba y repetía el traceback.

**La prueba anterior de arranque/HTTP 200 no cubría el contenido de `/events` ni `/api/estado`.** Se reprodujo el mismo AttributeError antes de corregirlo y se agregó regresión. También faltaban cuatro endpoints solicitados por una interfaz heredada. El nombre de la carpeta `v37.2` no determina qué versión del código hay dentro.

## Qué corrige

- Inicializa metadata de cuenta e implementa `account_snapshot_verified` como propiedad de SOLO LECTURA: evidencia ACCOUNT firmada <=90 segundos, ligada a credenciales/destino y nunca a key presente o un GET de orden cualquiera. Cuenta autenticada no implica permiso `canTrade`.
- `_legacy_status` y `/api/status` consumen metadata segura; cliente antiguo/sin atributo se considera no verificado en vez de lanzar AttributeError.
- `/events`: primer y sucesivos frames JSON reales, recuperación de un fallo de muestra, sin imprimir el contenido privado de la excepción, cancelación y desconexión. Sin consultas Binance dentro del generador.
- Agrega GET de compatibilidad `/api/pares-broker`, `/api/rendimiento-par`, `/api/estadisticas-ia`, `/api/filtros-stats`, con universo/diagnósticos/ficha de modelo/historial propios. No devuelve una simulación inventada. PnL estimado y desconocido no se mezclan con verificado; funding Futures sigue excluido.
- `tools/check_dashboard.py`: consulta solo ocho GET locales del servidor ya iniciado y lee el primer frame SSE completo. No importa/arranca el bot, llama Binance, envía órdenes ni imprime claves/saldos/trades.
- Se estabilizó exclusivamente el reloj del E2E sintético: la hora real cambiaba el agrupado 15m/1h y hacía esa prueba dependiente del momento de ejecución. No se cambiaron filtros, scores o umbrales de producción.

## Aplicar a la instalación ya existente

Este parche está destinado a la entrega **Binance DEMO/REAL 38.2.0**, cuyo traceback coincide con el reportado. No supone compatibilidad con un proyecto original 37.2 no corregido, aunque la carpeta tenga ese nombre.

1. Pausar nuevas entradas y preparar un **reinicio coordinado**. Si hay exposición REAL, conservar autorización/permisos de protección y verificar SL remoto antes de la interrupción. No desactivar `BINANCE_REAL_TRADING_ENABLED` para pausar entradas.
2. Hacer backup privado de los dos archivos de código `dashboard_api.py` y `binance_client.py`.
3. Con el proceso detenido, reemplazar **únicamente esos dos archivos** por los del ZIP del parche. Agregar/actualizar `tools/check_dashboard.py` y los dos archivos de tests si se desea mantener la regresión.
4. **No borrar ni sustituir `Datos`, `.env`, `.venv`, licencias, BD, estados de órdenes o journals.** El ZIP del parche no los incluye. No reinstalar paquetes para arreglar este AttributeError.
5. Arrancar con el Python de tu entorno:

   ```bat
   cd C:\Crypto-Binance-System-IA-v37.2
   .venv\Scripts\python.exe main.py
   ```

6. Cerrar pestañas antiguas y abrir **http://127.0.0.1:5000/**; refrescar con **Ctrl+F5**. Usar el dashboard principal, no controles antiguos de `/legacy`.
7. Desde otra terminal en esa carpeta:

   ```bat
   .venv\Scripts\python.exe tools\check_dashboard.py
   ```

   Para otro puerto: `--url http://127.0.0.1:PUERTO`. Debe mostrar versión `38.2.1-binance-native`, rutas HTTP 200 y `sse.ok=true`, `json_frame_valid=true`. `connected=false` sin una cuenta autenticada reciente es correcto: no se fuerza a verde.

El proyecto completo 38.2.1 es solo para instalación limpia, no para sobrescribir una instancia con exposición/estado privado. El parche de dos archivos es la opción recomendada para el fallo que muestras.

## Verificado y límites

Fuente: **225 passed, 1 warning**. Se probó contenido SSE directo y a través de la pila ASGI, recuperación/desconexión, cuatro GET, evidencia de cuenta y permisos, sin órdenes a cuentas del usuario. Evidencia del paquete actualizado en `QA_RESUMEN.json`.

El warning es una deprecación Starlette TestClient/httpx, no el AttributeError reportado. QA se ejecutó en Linux/Python 3.13 con REST falso/red bloqueada; no es un test ejecutado en tu Windows/Python 3.12, ni conexión autenticada Binance ni certificación de rentabilidad. No promete cubrir toda interfaz antigua de terceros o una instalación mezclada; verificar la versión y usar `/`.

Los mensajes `[SKIP]`, `MTF-SKIP`, volumen/ADX/score bajo y ATR extremo son descartes del motor. Este hotfix no los elimina ni promete señales/ganancias.
