# Memoria del sistema para asistentes de IA

**Objetivo:** permitir que otro asistente continúe el trabajo con contexto suficiente y sin volver a revisar todo el repositorio desde cero. Esta memoria describe el checkout fuente, no certifica el ZIP ni una cuenta Binance.

## Regla de continuación

1. Revisa primero esta memoria y `INFORME_REVISION_SISTEMA.md`.
2. Comprueba `git status`, rama, commit y `app_bootstrap.APP_VERSION`; el código y los artefactos pueden cambiar después de esta memoria.
3. Lee únicamente los archivos del área solicitada y los tests relacionados. No vuelvas a auditar módulos que no afectan el cambio.
4. Conserva los invariantes de seguridad de abajo. No conviertas una prueba sintética en evidencia de Binance, rentabilidad o probabilidad de ganar.
5. No leas, imprimas ni copies secretos de `.env`, `Datos/`, SQLite o logs. Nunca incluyas API keys, tokens, contraseñas o saldos privados en reportes.

## Resumen de arquitectura

- `trading_engine.py`, `market_data.py`, `safe_model_io.py`: análisis de velas, features, modelos y señales.
- `scanner.py`, `signal_diagnostics.py`: universo, workers, filtros, análisis por mercado y deduplicación.
- `binance_client.py`: adapter REST para Binance Spot y USD-M Futures; DEMO y REAL usan clientes/modos separados.
- `auto_trader.py`, `execution/entry_pipeline.py`, `execution/position_pipeline.py`, `execution/stop_controller.py`: preflight, intents, órdenes, fills, protección, parciales y cierres.
- `dashboard_api.py`, `templates/dashboard.html`, `main.py`: API, autenticación, configuración y panel.
- `runtime_config.py`: valores por defecto y normalización de seguridad.
- `tests/conftest.py`, `tests/native_transport.py`: fixtures con carpetas temporales, secretos falsos y transporte REST falso. La suite elimina credenciales `BINANCE_*` y bloquea sockets/HTTP; no prueba conectividad externa.
- `tools/check_binance.py`: diagnóstico autenticado **solo lectura**; no manda ni cancela órdenes.
- `INFORME_AUDITORIA.md` y `LEEME_PARCHE.md` del checkout son documentos 38.2.2. Los informes adjuntos hablan de 38.2.3/38.2.4; verifica que sus artefactos coincidan antes de reutilizar resultados.

## Invariantes de ejecución

- Cuenta/mercado/modo tienen que coincidir. REAL requiere autorización local y licencia; errores al verificar bloquean entrada.
- Cuenta, conexión o fill incierto falla cerrado. `UNKNOWN` no acredita PnL ni autoriza nuevas entradas; no borres la incertidumbre sin reconciliar con Binance.
- Intent/CID durable antes del envío. Tras timeout se consulta ID/CID; no reenvíes ciegamente ni dupliques una orden.
- `FINISHED/TRIGGERED` de una orden Algo no demuestra fill. Resolver la orden normal real antes de contabilizar.
- Spot usa inventario BASE neto de comisión, protege la cantidad vendible y conserva el dust. Las comisiones no-USDT no se convierten ficticiamente.
- Futures excluye funding del cálculo descrito y no equivale a PnL total de cuenta certificado.
- SL remoto solo cuenta como protección cuando fue confirmado. TP1, TP2, TP3 y trailing dependen del monitor local y de datos/operación disponibles.
- Cambio de modo/claves con exposición, intents o stops inciertos debe seguir bloqueado. Posiciones externas se observan; no se importan ni liquidan automáticamente.
- Tests DEMO/REAL emplean REST falso; REAL en una prueba no es una orden real.

## Política de crecimiento y reset

- En el código actual `NO_MARTINGALE=True`; `runtime_config.normalize_config()` fuerza `compound_auto=False`; `AutoTrader._check_compound_interest()` retorna sin cambiar el tamaño.
- `compound_milestone` se guarda y puede restaurarse desde el archivo de cuenta, pero no hay compuesto automático activo ni una operación separada para reiniciarlo.
- `POST /api/account/reset` responde 409 deliberadamente para no borrar pérdidas ni historial. Depósitos/retiros pertenecen a Binance. Una instalación de datos separada sirve para un experimento nuevo.
- No cambies esta política ni agregues un reset que borre ledger/PnL como arreglo incidental. Habilitar compounding exige una decisión explícita de riesgo, límites, entorno permitido y semántica de reset; nunca asumir que debe aplicarse a REAL.

## OpenAI y configuración

- `openai_fail_open_demo` es falso por defecto. Solo un opt-in DEMO permite continuar ante ausencia/error/timeout cuando la aprobación remota es obligatoria; un veto explícito siempre bloquea. REAL es fail-closed.
- `/api/settings/test-openai` comprueba acceso a modelos con timeout; no activa el agente ni AutoTrader y no prueba aprobación de entradas.
- Guardar parámetros no activa AutoTrader. El toggle dedicado puede rechazar la activación cuando hay persistencia/contabilidad incierta.
- Guardar API keys apaga AutoTrader intencionadamente; una prueba de conexión no requiere activar el trader.

## Scanner, señales y límites de observabilidad

- El scanner cuenta ciclos omitidos sin marcarlos como ciclos completados. El log actual `[SCAN-PHASES]` desglosa `priority` y `altcoins`, no todas las fases de universo/capacidad/dispatch/cache que describe el informe adjunto.
- `combined_score`, confianza y alineación son filtros/diagnósticos. No son probabilidades empíricas de éxito.
- El informe revisado indica NEURAL degradado/no elegible; TECHNICAL debe permanecer explícito y no presentarse como una predicción neuronal.
- Para atribuir un ciclo lento se necesita su log completo y desglose disponible. No bajar filtros ni aumentar workers a ciegas.

## Evidencia vigente y límites

- En esta revisión, la compilación Python pasó. La ejecución de pytest no estuvo disponible por dependencias ausentes; la herramienta de diagnóstico Binance también falló al importar `cryptography`.
- Cinco consultas públicas a Binance fallaron por DNS en este host. No hubo conexión autenticada ni órdenes.
- Las cifras históricas de QA y el análisis de ZIP en informes/adjuntos no se reproducen por sí mismos. No afirmar que el commit actual pasó esas pruebas.
- El caso de seguimiento TP1 → TP2 → TP3 y los casos de checkpoint compuesto/reset se han añadido a pruebas, pero necesitan ejecutarse cuando estén instaladas las dependencias de desarrollo.
- Ninguna evidencia disponible garantiza sincronía real continua, fills, stops sin slippage, ganancias, edge de estrategia u operación institucional certificada.

## Mapa de pruebas recomendado

Cuando el entorno esté preparado:

```bash
python -m pip install -r requirements-dev.txt
python tools/verify_offline.py --junit qa_results.xml
python -m ruff check --select F821,F823,F822 .
```

Áreas útiles para el ciclo de ejecución:

- `tests/test_system_integration_regression.py`: velas sintéticas → engine/scanner → adapter → ejecución simulada.
- `tests/test_execution_pipeline_regression.py`: fills, parciales, monitor y cierres.
- `tests/test_native_failures.py`: timeouts, orden incierta, stop y no-resend.
- `tests/test_critical_audit_regressions.py`: fail-open, guard REAL, configuración, compound checkpoint y reset financiero.

Para comprobar una cuenta DEMO real, ejecutar `tools/check_binance.py --mode DEMO --market BOTH` desde un equipo con dependencias, DNS y credenciales DEMO configuradas localmente. Ese diagnóstico es de lectura; no habilites AutoTrader para probar conectividad. No ejecutar órdenes REAL sin una autorización separada y explícita.

## Calidad, rentabilidad y cambios futuros

“Nivel institucional”, “alta probabilidad” y “rentable” requieren evidencia externa adicional: OOS temporal independiente, calibración, costos/funding/slippage realistas, paper/DEMO sostenido, monitoreo de disponibilidad y reconciliación de cuenta. Los tests de integración prueban contratos y flujos, no rentabilidad.

Al corregir, prefiere cambios pequeños con un test que falle antes del cambio. Conserva como están los guards, el ledger, los journals, las rutas firmadas y el modo de fallo cerrado, salvo que el usuario autorice de forma explícita una nueva política de riesgo.
