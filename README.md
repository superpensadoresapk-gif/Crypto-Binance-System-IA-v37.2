# Sistema Trading Binance DEMO / REAL — 38.2.2

**Proyecto completo de código fuente. PAPER/simulación local eliminado.** El cliente de producción utiliza exclusivamente Binance: DEMO o REAL, con Spot y USD-M Futures. Los transportes falsos existen únicamente en `tests/` y no son una opción de ejecución.

Se conserva el motor, scanner, ejecución, riesgo, dashboard, servidor, autenticación, modelos e investigación. **No se enviaron órdenes a tus cuentas durante esta corrección.** Las pruebas locales no certifican conectividad autenticada ni rentabilidad en tu cuenta.

## 1. Instalación nueva

No sobrescribir una instancia con posiciones/órdenes pendientes. No copiar encima la carpeta `Datos` del ZIP original: contenía claves y estado financiero antiguo. Esta entrega incluye una configuración limpia y los artefactos de modelo autorizados; no incluye claves, cuentas, BD, logs ni licencias privadas originales.

Requiere Python **3.11–3.13** de 64 bits. No hace falta crear `.env` ni rellenar `SESSION_SECRET`.

### Crear el `.exe` (Windows 10/11 de 64 bits)

1. Extrae el ZIP completo en una ruta corta, por ejemplo `C:\CryptoBot`. Si te falta Python, usa [3.12.10 de 64 bits](https://www.python.org/downloads/release/python-31210/).
2. Ejecuta `CREAR_EXE.bat`. Crea un entorno aislado (`.venv-exe`), instala las dependencias y compila con `crypto_binance.spec`. Necesita internet y unos 3 GB libres.
3. El resultado es la carpeta `dist\Crypto Binance System IA\`. El `.exe` y `_internal` van siempre juntos.

El `.exe` incluye solo la configuración inicial y los modelos: nunca tu base de datos, tus claves ni tu historial. Guarda sus datos en `%APPDATA%\Crypto Binance System IA\Datos`, así que puedes recompilar o sustituir el programa sin perderlos. Si existe un `.env` junto al `.exe`, lo lee.

Si la compilación avisa de que PyTorch no se puede cargar, instala el [runtime oficial de Visual C++](https://aka.ms/vs/17/release/vc_redist.x64.exe) y repite. El `.exe` ya lleva lo necesario para otros equipos.

Para ejecutarlo sin `.exe`:

### Windows — CMD

```bat
python -m venv .venv
.venv\Scripts\activate.bat
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

En PowerShell puedes invocar `.venv\Scripts\python.exe` directamente.

### Linux / macOS

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

PyTorch CPU puede instalarse desde su índice oficial antes del resto:

```bash
python -m pip install 'torch>=2.6,<3' --index-url https://download.pytorch.org/whl/cpu
```

### Clave de cifrado y administrador

La clave que cifra tus claves API **se crea sola una vez** en `Datos/.session_secret.key` y se reutiliza siempre. Si ya usabas `SESSION_SECRET` en `.env`, sigue valiendo. Copia esa carpeta entera al hacer respaldo y no la compartas.

El cifrado también depende del nombre del equipo. Si se pierde la clave o cambia ese nombre, el programa no borra nada: lo avisa, ofrece apartar una copia de lo ilegible y te vuelve a pedir las claves, en DEMO y con AutoTrader apagado. Sin `.exe` se hace con `python tools/reset_secrets.py`.

El `.exe` pide la contraseña del administrador la primera vez. Sin `.exe`:

```bash
python tools/setup_admin.py
```

Pide una contraseña de 12–256 caracteres sin mostrarla. Crea/actualiza el operador y administrador local `admin`. No modifica claves Binance ni llama servicios externos. Para automatizar: `BOT_ADMIN_PASSWORD` en un entorno privado y `--from-env`; nunca como argumento visible.

### Arranque

```bash
python main.py
```

Abre **http://127.0.0.1:5000** → **API Config** → inicia sesión. `BOT_HOST`/`BOT_PORT` controlan la escucha. No exponer públicamente sin TLS, restricciones de red y revisión de despliegue.

## 2. Configurar Binance DEMO

1. Obtén claves **de Binance Demo Trading**, no claves REAL ni Spot Testnet.
2. Guarda API Key y API Secret **juntos** en **API Config**. Quedan cifrados y se cargan solos al reiniciar.

   También puedes ponerlos en `.env` (`BINANCE_DEMO_API_KEY` y `BINANCE_DEMO_API_SECRET`). Esa pareja tiene prioridad sobre la del panel, que lo avisa; no se mezcla una key de `.env` con un secret guardado.
3. Selecciona **DEMO**. Verifica conexión autenticada en la UI o ejecuta:

   ```bash
   python tools/check_binance.py --mode DEMO --market FUTURES
   # Si utilizarás ambos mercados:
   python tools/check_binance.py --mode DEMO --market BOTH
   ```

   **Esta herramienta solo lee. No crea, cancela ni cierra órdenes.** Un diagnóstico correcto no garantiza que una orden futura se ejecute.
4. Comprueba permisos, USDT disponible, filtros y posiciones/órdenes preexistentes.
5. Activa el scanner y **AutoTrader** únicamente si deseas enviar operaciones a Binance DEMO.

DEMO no usa fondos reales, pero **sí necesita claves y conectividad Binance**. Sin claves no hay saldo alternativo, fills locales ni operaciones simuladas. Los datos del entorno DEMO no deben interpretarse como garantía del comportamiento REAL.

## 3. Configurar Binance REAL

1. Usa cuenta/subcuenta dedicada, sin operativa manual concurrente en los mismos símbolos. Evita mezclar posiciones propias del bot con otras estrategias: Futures agrega posiciones por símbolo/lado.
2. Configura `BINANCE_API_KEY` y `BINANCE_API_SECRET`, o la pareja REAL cifrada en API Config. Permisos mínimos para el mercado elegido y restricciones IP; **sin permiso de retiro**.
3. Ejecuta primero una comprobación de lectura:

   ```bash
   python tools/check_binance.py --mode REAL --market FUTURES
   ```

4. Selecciona REAL en la UI. La licencia del proyecto debe permitir REAL; se conserva el mecanismo original de activación/licencias, sin bypass.
5. Para autorizar mutaciones REAL en tu instalación local, edita `.env`:

   ```text
   BINANCE_REAL_TRADING_ENABLED=1
   ```

   Reinicia de forma planificada, sin exposición pendiente no coordinada, y activa AutoTrader tras verificar cuenta y permisos. **No activar basándose únicamente en la suite local.** El despliegue expuesto de Replit sigue bloqueado para órdenes REAL.

`REAL_CONFIG_AUTO_TRADING_ENABLED=0` mantiene auto apagado al arrancar REAL aunque una configuración antigua lo dejara activo. Mantener ese valor es prudente; la activación manual permite revisar antes de cada arranque.

**Con posiciones REAL abiertas, no quitar el guard de mutaciones ni los permisos de protección/cancelación.** Para pausar nuevas entradas utiliza `auto_trading=false`: el monitor sigue gestionando posiciones. El guard a 0 también bloquea cierres y stops REAL, por lo que no es el interruptor para pausar entradas.

No se realizó una prueba autenticada ni una operación en tus cuentas DEMO/REAL. Disponibilidad regional, permisos reales, filtros actuales y respuestas del exchange deben verificarse localmente. No se promete rentabilidad ni una cantidad de señales diaria.

## 4. Perfil inicial y análisis de señales

`Datos/bot_config.json` es la única configuración canónica; la API valida el mismo contrato.

| Parámetro | Inicial |
|---|---|
| `trading_mode` | `DEMO` |
| `demo_execution_backend` | `EXCHANGE` — único backend, también en REAL |
| `signal_analysis_mode` | `TECHNICAL` |
| `auto_trading` | `false` |
| `initial_deposit` | 0; no crea fondos |
| `usdt_per_trade` | 10 USDT de presupuesto previo de margen/Spot |
| `leverage` | 3x Futures; máximo permitido 10x, con caps para alts/microcaps |
| `max_concurrent` | 3 |
| `scan_futures` / `scan_spot` | `true` / `false` |
| `scan_interval` | 60 s |
| `profit_gate_target` | `TP1` |
| TP1 / RR mínimo | Objetivo 1.6R / mínimo 1.2 |
| Costos | Slippage supuesto 0.10% por lado; TP1 cubre al menos 3× roundtrip |
| `require_openai_entry_approval` | `false` |

### TECHNICAL

Técnica + MTF causal 5m/15m/1h, con **confianza neural 0** y origen `TECHNICAL_V1` verificable. Ejecuta en Binance DEMO o REAL, no en un simulador. Soluciona el bloqueo causado por exigir un modelo degradado para toda señal. No se bajaron indiscriminadamente los filtros ni se fabricó confianza.

### NEURAL

Requiere modelo listo **y elegible**, mercado/intervalo compatibles e ID de origen coincidente. El checkpoint suministrado carga 47 features, pero está degradado y **no es elegible**. Seleccionar NEURAL no provoca fallback automático a TECHNICAL.

`probability_pct` es un nombre heredado para score de calidad, **no probabilidad de ganar**. La model card y `probability_semantics` aclaran esta distinción. No entrenar/promover para fabricar señales sin OOS independiente revisado.

Los costos son supuestos previos; gaps y fills pueden diferir. Una LIMIT/SNIPER pendiente no se convierte automáticamente a MARKET. Si presupuesto/lote no cumple mínimos, se bloquea: no se aumenta la inversión a escondidas. En Spot, parciales demasiado pequeños se omiten y la posición conserva protección.

## 5. Ejecución, stops y contabilidad

- Producción usa los mismos adapters nativos para DEMO/REAL. No hay cambio automático de host/cuenta ante error.
- Intents durables y `clientOrderId` antes del envío. Timeout/resultado incierto → consulta por ID/CID, no reenvío completo. Si tras 2 minutos Binance responde que la orden no existe (`-2013`), nunca llegó: se libera la reserva o se vuelve a decidir con el precio actual.
- Futures: órdenes normales separadas de **Algo** para stops condicionales. `FINISHED/TRIGGERED` por sí solo no demuestra fill; se resuelve `actualOrderId` y se consulta la orden normal.
- Spot: stops `STOP_LOSS`; cancelación y verificación antes de vender BASE bloqueada. Trailing usa `cancelReplace`, verifica ambas patas y trata el rechazo parcial: no asume atomicidad total.
- SL remoto confirmado; TP3, parciales y trailing son coordinados por el monitor local. Si el proceso cae, **no asumir que el TP3 local se ejecutará**; el stop ya confirmado permanece en Binance sujeto a reglas del exchange.
- Remanentes Decimal y fills acumulados; comisiones y cashflows idempotentes. Un cierre flat sin fills verificables se etiqueta `UNKNOWN`, no inventa ganancias, y bloquea nuevas entradas.
- Compras Spot con comisión BASE: cantidad neta negociable, precio de ejecución bruto separado del coste por BASE, dust informado. No redondear hacia arriba ni vender de más. Dust permanece en Binance y no equivale a inventario completamente liquidado.
- Solo comisiones USDT se equiparan directamente a USDT; USDC/BUSD/BNB no se convierten ficticiamente. Cuando falta fee verificable se conserva una estimación claramente marcada.
- **PnL Futures excluye funding** y no se presenta como PnL total de cuenta certificado. `execution_accounting_verified` distingue fills/fees conocidos del resultado financiero completo.
- Saldo USDT publicado solo con snapshot firmado reciente. No es NAV de todas las monedas ni rentabilidad de cartera. El cash ledger es auditoría de eventos, no un monedero alternativo.
- Fondos/depósitos/transferencias/retiros se gestionan en Binance, no desde un saldo local del bot. Reset que borra pérdidas está deshabilitado.
- Estados separados por `demo`/`real`. No se cargan estados financieros de simulación antigua. Corrupción o estado sin atribución nativa falla cerrado.
- Cambio de cuenta/claves bloqueado con exposición, intents o stops inciertos. Inspección de posiciones externas es solo lectura: no se asignan al algoritmo ni se liquidan para crear capacidad.
- No Martingala, compuesto automático ni fail-open de OpenAI. Si aprobación OpenAI es obligatoria, ausencia/veto/timeout bloquean entrada. La IA de posiciones es advisory.

**AutoTrader bloqueado con "Contabilidad UNKNOWN"** (por ejemplo, tras cerrar a mano en Binance una posición del bot): comprueba en Binance que no quedan posiciones ni órdenes suyas, cierra el programa, haz una copia de `Datos` y cambia `"accounting_uncertain": true` por `false` en `account_balance_demo.json` (o `account_balance_real.json`). Al abrirlo podrás activar AutoTrader. El resultado de esa operación no se suma a sus estadísticas ni a su límite de pérdidas.

No borrar archivos de estado para desbloquear incertidumbre. Conservar evidencia y reconciliar con Binance. Se soporta USD-M Single-Asset/ISOLATED, one-way y hedge; Multi-Assets/Portfolio Margin/COIN-M no están cubiertos por esta ejecución.

## 6. Si no aparecen señales

Consulta en la UI o mediante:

- `/api/diagnostics/signals`: datos, filtros, deduplicación, origen, salud del modelo y ejecución.
- `/api/model/card`: modelo cargado vs elegibilidad.
- `/api/status`: conexión firmada reciente, permisos, licencia, readiness y bloqueos.
- `/api/risk/status`: límites/breaker/persistencia.
- `Datos/bot.log`: eventos del ciclo.

Distinguir **sin datos**, **datos obsoletos**, **rechazo técnico/MTF/costos**, **modelo no elegible**, **señal generada pero bloqueada**, y **LIMIT pendiente**. Un dataframe vacío no demuestra geobloqueo. Los conteos son evaluaciones por vela/símbolo, no oportunidades independientes. No rebajar todos los controles para obligar a operar cada día.

## 7. Verificación reproducible

```bash
python -m pip install -r requirements-dev.txt
python tools/verify_offline.py --junit qa_results.xml
python -m ruff check --select F821,F823,F822 .
```

El verificador limpia credenciales, bloquea HTTP y sockets **antes de importar el sistema**, desactiva background y usa Datos temporales. No modifica tu estado privado. Los tests usan el cliente Binance real del proyecto con transporte REST falso SOLO en tests: URL, firma, parámetros, órdenes, fills, stops y errores.

El resultado de esta versión consta en `QA_38.2.2.json` y `QA_38.2.2.xml`; `QA_RESUMEN.json`, `QA_PARCHE*` y `evidencia/` son de versiones anteriores. Incluye E2E causal motor → scanner → LIMIT → fill → stop → cierre para DEMO/REAL y ambos mercados, sin inyectar scores. No es prueba en vivo, OOS, rendimiento de 24 horas, navegador completo ni certificación de seguridad de producción.

## 8. Investigación y estructura

`train_neural.py` conserva features v2, split temporal purgado, calibración y candidatos versionados. Promoción automática deshabilitada (`NEURAL_AUTO_PROMOTE=0`); promoción manual requiere evidencia OOS y revisión. La suite incluye una época sintética sin promoción, no un entrenamiento para garantizar ganancias.

`backtest.py` es investigación causal con costos supuestos, no ejecuta órdenes Binance ni es un backend de trading. Etiqueta `RESEARCH_SIMULATION_NOT_INDEPENDENT_OOS`; no incluye libro de órdenes/funding/impacto real.

Estructura:

- `trading_engine.py`, `market_data.py`, `safe_model_io.py`: análisis y modelos.
- `scanner.py`, `signal_diagnostics.py`: universo, MTF, deduplicación y embudo.
- `binance_client.py`, `auto_trader.py`, `execution/`: adapters y ciclo de ejecución/protección.
- `risk_manager.py`, `adaptive_learner.py`, `signal_tracker.py`: riesgo y observabilidad por cuenta.
- `main.py`, `dashboard_api.py`, `templates/`, `server/`: UI, API, seguridad, licencias.
- `session_secret.py`, `secret_storage.py`, `config_security.py`: clave de cifrado y datos cifrados.
- `launcher.py`, `app_bootstrap.py`, `crypto_binance.spec`, `CREAR_EXE.bat`: ventana, carpetas de datos y creación del `.exe`.

La revisión del código frente a informes de entrega está en `INFORME_REVISION_SISTEMA.md`. Para que otra IA continúe sin repetir la exploración, consulta `docs/MEMORIA_SISTEMA_IA.md`; ambos distinguen evidencia vigente de resultados históricos.
- `tools/`: setup de administrador, diagnóstico de lectura y QA aislada.
- `tests/`: transportes falsos no importados por producción.
- `Datos/`: perfil inicial seguro en `bot_config.json`; no se incluyen pesos de modelo y el estado privado se crea al ejecutar.

**Rotar las claves incluidas en el ZIP original compartido.** El nuevo ZIP no las contiene. Revisar `FILES_SHA256.json` y el checksum del archivo descargado antes de usar.
