# Revisión del sistema frente a los informes adjuntos

**Fecha:** 31 de diciembre de 2026
**Alcance:** comparación de `INFORME_AUDITORIA.md` y `INFORME_REVISION_SISTEMA.md` adjuntos con el código de este checkout. No se conectó a una cuenta ni se enviaron órdenes.

## Dictamen

Los cambios de fail-open DEMO, protección REAL, prueba OpenAI acotada y separación entre guardar configuración y activar AutoTrader sí están implementados en el código actual. También existen pruebas de transporte Binance falso y de flujo de señales/órdenes. Sin embargo, no se puede certificar la afirmación de que el sistema completo está validado en Binance ni que sea rentable: en este entorno no se pudieron ejecutar las pruebas automáticas ni resolver el DNS de Binance.

La documentación adjunta y el checkout no son la misma versión. El código informa `38.2.2-binance-native`; el README y el informe de auditoría versionado en el repositorio también son 38.2.2. No están en este checkout `docs/VERIFICACION_38.2.3.md`, `QA_38.2.3.json` ni `tests/test_failopen_and_scan_3831.py`. Por ello, las cifras 293 pruebas, los resultados focalizados de 38.2.4 y las afirmaciones del ZIP son evidencia histórica de otra entrega, no resultados reproducidos aquí.

## Hallazgos contrastados

| Tema | Estado en este código | Evidencia y límite |
|---|---|---|
| Fail-open OpenAI | Aplicado de forma coherente | `runtime_config.py` lo deja apagado por defecto y lo fuerza a falso en REAL. `auto_trader.py`, `execution/entry_pipeline.py` y `strategy/llm_client.py` lo limitan a opt-in DEMO ante ausencia/error/timeout; un veto explícito sigue bloqueando. Hay regresiones en `tests/test_critical_audit_regressions.py`. |
| Prueba OpenAI | Acotada y observacional | `/api/settings/test-openai` usa timeout de 5 s en hilo de trabajo y no activa ni sincroniza el agente. Confirma acceso a modelos, no aprobación de una señal ni funcionamiento de AutoTrader. Solo se probó con cliente falso en el test. |
| Guard REAL | Falla cerrado | `execution/entry_pipeline.py` bloquea si falta el gestor de licencia, falla su consulta, no coincide el modo de señal/cliente o falta la autorización local REAL. No implica certificación de Binance. |
| Guardado vs activación | Separados | `POST /api/config` no activa AutoTrader; el interruptor dedicado usa `/api/config/toggle-autotrader`. La activación se rechaza si hay almacenamiento o contabilidad inciertos. Guardar API keys apaga el trader intencionadamente. |
| Scanner | Métricas parcialmente aplicadas | `scanner.py` distingue ciclos omitidos de ciclos ejecutados y registra duración de prioridad y altcoins. El código actual no desglosa universo, capacidad, despacho ni caché HTF como afirma un párrafo del informe adjunto; no se debe atribuir a `[SCAN-PHASES]` esa granularidad. |
| Interés compuesto | Deshabilitado por política | `NO_MARTINGALE=True`, `normalize_config()` fuerza `compound_auto=False` y `_check_compound_interest()` retorna sin cambiar el tamaño. `compound_milestone` se guarda/restaura con el estado de cuenta, pero no hay una función de reinicio del compuesto ni aumento automático activo. No se habilitó compounding ni se alteró el ledger. |
| Reinicio financiero | Intencionadamente bloqueado | `POST /api/account/reset` responde 409. El botón anterior prometía un reinicio que siempre sería rechazado; se sustituyó por un aviso que explica que el ledger/historial se conservan. Depositar o retirar se hace directamente en Binance. |
| Gestión de posiciones | Parcial local, SL remoto | `auto_trader.py` vigila SL/TP3 antes de la gestión de parciales; TP1 y TP2 se ejecutan por el monitor local. El SL nativo confirmado en Binance puede persistir si el proceso cae; TP1/TP2/TP3/trailing requieren el proceso y conexión de seguimiento activos. |
| Señales “alta probabilidad” | No certificadas | Los scores y el estado MTF son filtros, no probabilidad calibrada de ganar. El informe indica modelo NEURAL degradado/no elegible y modo TECHNICAL explícito; los datos sintéticos no prueban edge, OOS ni rentabilidad. |
| Sincronía Binance | No verificada en vivo | La herramienta `tools/check_binance.py` es de solo lectura, pero en esta ejecución falló antes de resolver credenciales por faltar `cryptography`. Cinco pings públicos fallaron por DNS (`No address associated with hostname`). No se verificaron permisos, fills, balances ni sincronización autenticada. |

## Pruebas y estado de esta ejecución

La suite está diseñada para aislar datos y bloquear HTTP/sockets durante los tests; utiliza `NativeTransport` falso. Entre las pruebas existentes están `test_causal_engine_scanner_native_limit_stop_and_close`, `test_native_stop_trigger` y las pruebas de ejecuciones parciales. Se añadieron casos para el recorrido monitorizado TP1 → TP2 → TP3 en Spot/Futures y para documentar la persistencia del milestone bajo la política actual; también se cubre que el reset de cuenta siga bloqueado.

**Ejecutado aquí:** compilación de los módulos Python revisados: correcta.
**No ejecutado:** pytest/verificador offline, porque faltan `pytest`, `numpy`, `pandas` y otras dependencias; Binance firmado, por los bloqueos descritos. Los casos nuevos también quedan pendientes de ejecución con `requirements-dev.txt` instalado.

No presentar los resultados de `QA_38.2.2*`, del ZIP 38.2.4 ni del informe adjunto como si fueran una ejecución de este checkout. Para validar localmente, seguir el entorno aislado que describe el README:

```bash
python -m pip install -r requirements-dev.txt
python tools/verify_offline.py --junit qa_results.xml
python -m ruff check --select F821,F823,F822 .
```

La conectividad DEMO autenticada requiere entorno con DNS, dependencias instaladas y credenciales DEMO configuradas localmente; usar solo la herramienta de diagnóstico de lectura. No poner claves ni tokens en el informe, en la memoria ni en el chat.

## Correcciones aplicadas en esta revisión

- La UI ya no presenta el compuesto automático como disponible en DEMO/REAL ni permite enviar ese valor desde el formulario; el backend conserva la política de tamaño fijo.
- La UI ya no ofrece un botón de reinicio financiero que necesariamente fallaba con 409; informa por qué el ledger y el historial no se borran.
- Se añadieron pruebas simuladas para el recorrido del monitor TP1 → TP2 → TP3, la restauración del milestone persistido sin aumentar el tamaño y el rechazo de reset financiero.
- Se agregó `docs/MEMORIA_SISTEMA_IA.md` como mapa reutilizable. Las limitaciones de scanner, conectividad y QA se documentan en vez de reclamar evidencia que este entorno no produjo.

## Límites que no deben confundirse con defectos corregidos

- No habilitar el compuesto automático, un reset de pérdidas ni el envío REAL por “hacer que funcione”; son decisiones de riesgo separadas y actualmente bloqueadas por diseño.
- No afirmar que una orden alcanzará TP1/TP2/TP3 ni que un stop evita slippage/gaps. El seguimiento local no equivale a protección remota para todos los objetivos.
- No llamar “alta probabilidad” a un umbral de score sin calibración/OOS y resultados medidos. Ninguna prueba de código garantiza rentabilidad.
- La inspección del ZIP original, sus secretos, manifiesto, logs y datos privados no se repitió porque ese ZIP no forma parte de este checkout. Mantenerlos fuera de entregas compartidas.
