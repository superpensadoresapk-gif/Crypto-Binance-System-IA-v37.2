# Checklist para auditoría y corrección integral

**Propósito:** entregar a otro asistente una tarea autónoma y verificable para revisar el sistema completo, corregir solo defectos demostrados y dejar evidencia reproducible.
**Snapshot conocido:** el checkout reporta `38.2.2-binance-native`; los informes adjuntos describen 38.2.3/38.2.4. Confirmar siempre la versión y el estado Git actuales antes de usar cifras históricas.

## Instrucción principal para quien continúe

Compara este checklist, `docs/MEMORIA_SISTEMA_IA.md` e `INFORME_REVISION_SISTEMA.md` con el código que exista al iniciar. El código y las pruebas actuales son la fuente de verdad; un informe o resultado QA adjunto no demuestra que esa revisión esté en el checkout.

No reescribas módulos completos. No cambies comportamientos que ya estén respaldados por código y pruebas. Para cada defecto:

1. Cita archivo, función y evidencia exacta.
2. Explica impacto y condición de reproducción.
3. Implementa el cambio mínimo y una prueba de regresión que falle antes del arreglo.
4. Ejecuta las pruebas adecuadas y registra el resultado real.
5. Si faltan credenciales, conectividad, dependencias o autorización, documenta el bloqueo en lugar de simular un resultado exitoso.

No leas ni copies secretos de `.env`, `Datos/`, SQLite, logs o adjuntos. No envíes órdenes ni canceles órdenes. No actives REAL. Para pruebas externas usa primero Binance DEMO y solo operaciones de lectura.

## Estado conocido: conservar sin cambios salvo regresión probada

- **Fail-open de OpenAI:** falso por defecto, opt-in solo DEMO y solo ante fallo/timeout; veto explícito bloquea y REAL permanece fail-closed.
- **Autorización REAL:** requiere modo coincidente, gestor de licencia verificable y autorización local explícita. Si falta una condición, bloquea.
- **Configuración:** guardar parámetros no activa AutoTrader; activación usa su control separado y falla cerrado con persistencia o contabilidad incierta.
- **Órdenes:** intent/CID antes del envío; tras timeout se consulta, no se reenvía a ciegas. Un estado Algo `FINISHED/TRIGGERED` no demuestra fill.
- **Contabilidad:** posiciones externas no se importan/liquidan automáticamente; `UNKNOWN` no acredita PnL ni permite entradas; el reset que borra ledger/pérdidas responde 409.
- **Spot/Futures:** respetar cantidad neta Spot, fees/dust, IDs de orden propios y la limitación de funding de Futures.
- **Monitor:** SL nativo solo cuenta después de confirmarlo en Binance. TP1/TP2/TP3 y trailing dependen del proceso local activo.
- **Tests:** el transporte falso de `tests/native_transport.py` no es una conexión Binance. La suite elimina credenciales y bloquea sockets/HTTP.

## Hallazgos abiertos que requieren revisión o evidencia

### P0 — Identidad de entrega y datos privados

- [ ] Confirmar `app_bootstrap.APP_VERSION`, rama, commit y archivos modificados.
- [ ] Alinear versión del código, README, informes, QA, ZIP y manifiestos. El checkout conocido es 38.2.2; no se encontraron aquí los artefactos 38.2.3 mencionados en el informe adjunto.
- [ ] Al empaquetar, incluir `Datos/bot_config.json` solo como configuración inicial segura (DEMO, AutoTrader apagado, sin credenciales) y conservar el directorio `Datos/`.
- [ ] Excluir el resto de datos runtime privados: `.env`, claves, SQLite, logs, historial financiero, cachés y tests de desarrollo. Nunca copiar el `Datos/` de una instalación del usuario entero.
- [ ] Verificar el inventario del ZIP y su integridad; registrar tamaño y SHA-256. No afirmar que incluye modelos si no están en el archivo.
- [ ] Confirmar que el ZIP contiene exactamente la configuración inicial esperada bajo `Crypto-Binance-System-IA-38.2.2-local/Datos/bot_config.json`; el programa debe crear los otros archivos runtime al arrancar.
- [ ] Escanear los archivos del paquete con la herramienta de secretos disponible; si no está disponible, registrar esa limitación y hacer revisión local sin mostrar valores.

### P0 — Suite offline reproducible

- [ ] Instalar dependencias de desarrollo en un entorno aislado con la fuente de paquetes aprobada por el proyecto.
- [ ] Ejecutar `python tools/verify_offline.py --junit qa_results.xml` y conservar la salida actual, no reutilizar un XML histórico.
- [ ] Ejecutar `python -m ruff check --select F821,F823,F822 .` y la comprobación de sintaxis JS del panel.
- [ ] Resolver fallos de colección/importación reales. No ocultar pruebas incompatibles con skips ni quitar pruebas para obtener un resultado verde.
- [ ] Ejecutar como mínimo las pruebas de fail-open/config, ejecución, fallos nativos, integración motor/scanner y seguimiento TP1→TP2→TP3.
- [ ] Reportar `passed/failed/skipped`, warnings, duración y dependencias; distinguir compilación de pruebas ejecutadas.

### P1 — Sincronía y disponibilidad de Binance

- [ ] Desde una máquina con DNS y dependencias, hacer varias consultas públicas espaciadas y registrar status, timeout y latencia; una sola respuesta no prueba estabilidad.
- [ ] Ejecutar `python tools/check_binance.py --mode DEMO --market BOTH` con credenciales DEMO configuradas localmente. Es una verificación firmada **solo de lectura**.
- [ ] Confirmar host DEMO, identidad/permisos, filtros del símbolo, hora del servidor, saldo disponible, modo de posición y lectura de posiciones/órdenes; no incluir saldos ni credenciales en el reporte.
- [ ] Verificar reconexión, errores HTTP, timeouts, rate limits, antigüedad de snapshot y que un fallo no presente conexión/saldo falsos.
- [ ] No llamar “prueba de ejecución” a ese diagnóstico: no verifica fills ni órdenes. Una prueba que cree/cancele una orden en Binance DEMO requiere autorización explícita separada, símbolo/cantidad limitados y plan de limpieza.
- [ ] No intentar REAL en esta auditoría. Cualquier validación de órdenes REAL necesita una autorización específica, cuenta dedicada y revisión de stops/exposición; una suite local no la sustituye.

### P1 — Ciclo de vida y protección de operaciones

- [ ] Con `NativeTransport` falso, probar entradas BUY/SELL en Spot/Futures, manejo de timeout por CID, no-resend, fill parcial y recuperación tras reinicio.
- [ ] Confirmar que el monitor procesa precio fresco, antigüedad/stale, SL antes de otros cierres, parciales TP1/TP2 y cierre final TP3.
- [ ] Verificar el nuevo caso `test_monitor_tracks_tp1_tp2_tp3_to_final_close` en Spot y Futures; actualmente está añadido pero pendiente de ejecución en el entorno sin dependencias.
- [ ] Comprobar SL remoto: orden enviada, ACK/ID, consulta de estado y cantidad protegida. En Futures resolver `actualOrderId` y fill de la orden normal.
- [ ] Probar stop activado durante cancel/replace, cierre parcial incierto, mínimos, polvo/dust, overfill, rechazo y cancelación parcial. No contabilizar un trigger sin fill.
- [ ] Confirmar que proceso desconectado no se describe como seguimiento completo: el SL puede seguir remoto; TP1/TP2/TP3/trailing son locales.
- [ ] Validar que cambio de modo/keys con exposición, órdenes o stops inciertos sigue bloqueado.

### P1 — Saldo, ledger e interés compuesto

- [ ] Confirmar idempotencia de fills, comisiones, cierres parciales, cashflows, reinicio y reconciliación; un `UNKNOWN` no debe generar ganancias/pérdidas ficticias.
- [ ] Verificar que balances no autenticados o snapshots viejos se muestran como no verificados/N/D y nunca como balance cero/semilla confirmado.
- [ ] Mantener el reset financiero bloqueado. Depósitos/retiros pertenecen a Binance; no borrar historial para quitar un bloqueo.
- [ ] La política actual tiene `NO_MARTINGALE=True`, fuerza `compound_auto=False` y `_check_compound_interest()` retorna sin cambiar el tamaño. El milestone se persiste/restaura, pero no existe compuesto automático activo ni reset manual del compuesto.
- [ ] Ejecutar `test_compound_policy_is_disabled_and_checkpoint_restores` cuando el entorno de tests esté listo.
- [ ] No habilitar compounding por inferencia. Si el usuario lo solicita explícitamente, definir por separado: DEMO/REAL permitido, base de cálculo, límite de tamaño, comportamiento después de pérdidas, reset de milestone y protección del ledger; añadir pruebas antes de habilitarlo.

### P1 — Señales y afirmaciones de probabilidad

- [ ] Revisar frescura y cierre de velas 5m/15m/1h, deduplicación, consistencia de features y MTF, modo de análisis, thresholds y filtros por mercado.
- [ ] Confirmar qué versión de modelo/scaler carga, hash/manifest, features compatibles, `ready` y `entry_eligible`.
- [ ] En el checkout conocido no hay pesos de modelo; no afirmar que NEURAL está listo. Usar TECHNICAL explícito hasta tener un artefacto validado.
- [ ] No traducir `combined_score`, confianza o alineación a probabilidad de ganar. Para una afirmación de probabilidad/rentabilidad exigir evaluación temporal OOS independiente, calibración, tamaño de muestra y costos/funding/slippage explicados.
- [ ] No bajar filtros ni promover modelos para producir señales con mayor frecuencia.

### P2 — Rendimiento y observabilidad

- [ ] Medir duración real de ciclos contra el intervalo configurado y revisar logs alrededor del ciclo lento reportado.
- [ ] El código actual registra fases `priority` y `altcoins`, no el desglose completo de universo/capacidad/dispatch/cache HTF descrito en un informe adjunto. Corregir el informe o instrumentar fases faltantes con métricas y tests; no reclamarlo sin código.
- [ ] Registrar workers/pares, errores y caché de forma consistente, sin secretos ni datos sensibles; no aumentar workers ni alterar filtros a ciegas.
- [ ] Confirmar que ciclo omitido no avanza timestamp ni se presenta como escaneo completado.

## Mapa de archivos

| Área | Archivos principales |
|---|---|
| Arranque/configuración | `launcher.py`, `main.py`, `app_bootstrap.py`, `runtime_config.py` |
| Binance | `binance_client.py`, `tools/check_binance.py` |
| Señales/scanner | `trading_engine.py`, `market_data.py`, `scanner.py`, `signal_diagnostics.py`, `safe_model_io.py` |
| Ejecución/contabilidad | `auto_trader.py`, `execution/entry_pipeline.py`, `execution/position_pipeline.py`, `execution/stop_controller.py`, `execution/cash_ledger.py` |
| UI/API/auth | `dashboard_api.py`, `templates/`, `static/`, `server/`, `session_secret.py`, `secret_storage.py` |
| Regresiones | `tests/conftest.py`, `tests/native_transport.py`, `tests/test_critical_audit_regressions.py`, `tests/test_execution_pipeline_regression.py`, `tests/test_native_failures.py`, `tests/test_system_integration_regression.py` |

## Criterios de aceptación

La auditoría se puede declarar completa solo si:

- [ ] Todo hallazgo tiene evidencia reproducible o está marcado claramente como no verificable.
- [ ] Los cambios son quirúrgicos, tienen pruebas de regresión y no eliminan safeguards para facilitar la operación.
- [ ] La suite offline termina y el resultado corresponde al commit revisado.
- [ ] Binance DEMO autenticado se verifica solo con lectura; ninguna orden se envía sin autorización separada.
- [ ] El operador recibe el estado real de conectividad, monitor, stops, balance, modo y motivo de cada bloqueo.
- [ ] El paquete no contiene datos privados y no se presenta como ejecutable ni modelo listo cuando solo incluye código fuente.
- [ ] El reporte distingue de forma explícita: pruebas con fakes, pruebas DEMO autenticadas, cualquier prueba REAL autorizada y evaluación de rentabilidad/OOS.

## Formato obligatorio del informe final

Para cada hallazgo: **ID, severidad, estado (confirmado/no reproducible/no verificable), síntoma, evidencia de código/log, causa, corrección aplicada o recomendada, prueba y resultado**. Terminar con los bloqueos pendientes y los límites de la evidencia. No declarar “institucional”, “rentable”, “alta probabilidad” ni “sin errores” sin métricas y validación que los respalden.
