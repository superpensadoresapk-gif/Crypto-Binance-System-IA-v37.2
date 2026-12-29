# Informe de auditoría y corrección — Binance nativo 38.2

> **Actualizado en 38.2.2.** Este informe describe 38.2.0. Los cambios posteriores están en `LEEME_PARCHE.md` y sus pruebas en `QA_38.2.2.json`. `SESSION_SECRET` ya no hay que generarlo a mano.

**Fecha:** 29 de diciembre de 2026. **Entregable:** proyecto completo, instalación limpia, Binance DEMO/REAL. Sustituye el informe de la entrega anterior; las referencias históricas a PAPER no describen este paquete.

## Dictamen y alcance real

- **192 pruebas offline aprobadas, 0 fallos, 1 warning, 21.28 s** en la suite final de la fuente. El paquete tiene su verificación adicional y resumen en `QA_RESUMEN.json`.
- Producción: **EXCHANGE exclusivamente**, DEMO o REAL, Spot o USD-M Futures. Simulador local retirado. Los transportes falsos están aislados en `tests/`.
- E2E causal usa el motor y scanner del proyecto, luego adapter Binance real del código con REST falso: **LIMIT → fill → SL → cierre**, para ambos mercados y modos. No se inyectaron scores ni confianza neural inventada.
- **No se utilizaron tus claves ni se enviaron órdenes a tus cuentas.** No hubo certificación autenticada Binance, prueba continua de 24 h, navegador completo, Windows real ni evidencia nueva de rentabilidad/OOS.
- El modelo incluido carga, pero está degradado/no elegible para NEURAL. TECHNICAL es explícito, con `neural_confidence=0`; no es una promoción ficticia.

## 1. Qué mostró el material original

El original se conservó sin modificar y se inspeccionaron código, JSON, SQLite y logs en lectura. Sus claves no se trasladan a la entrega.

El log aportado cubría **~9 h 26 min**, no 24 horas: 28/12 19:02:23.556 → 29/12 04:28:34.662, con 32,069 líneas. Registró 13,102 rechazos del motor:

| Motivo | Evaluaciones rechazadas |
|---|---:|
| Volumen | 5,789 |
| ADX | 1,685 |
| Score técnico | 1,620 |
| Confianza neural | 1,548 |
| Sesgo neutral | 1,144 |
| MTF | 1,049 |
| IA opuesta | 250 |
| Alineación neural | 12 |
| Score combinado | 5 |
| **Total** | **13,102** |

Estos son rechazos por evaluación/símbolo/vela, no trades independientes. Hubo cinco detecciones AIOT entre 02:11–02:15; una fue bloqueada por el agente, otra abrió SCALPER y las restantes quedaron en cooldown. El historial DEMO contenía siete cierres y ningún abierto, con resultados estimados/desconocidos; eso no demuestra beneficio real de cuenta.

El campeón `20261229T002600Z_b7acba42` usa `residual_v2`, 47 features, logits, intervalo 5m y clases SELL/NEUTRAL/BUY. Métricas guardadas: accuracy ~69.8037%, **balanced accuracy ~0.4506**, macro F1 ~0.3910, CV balanced ~0.4743 y ECE ~0.13576 → ~0.04817. Son métricas de validación del artefacto, no probabilidades de ganar ni OOS independiente. Su indicador `degraded=true` explica por qué cargarlo no basta para habilitar entradas NEURAL.

## 2. Correcciones de análisis y diagnóstico

- Núcleo causal OHLCV 5m/15m/1h: cierres confirmados, datos completos y finitos, antigüedad y deduplicación por vela/símbolo.
- Features/calibración compatibles con checkpoint 47/37; carga segura de pesos y scalers conocidos, manifiestos/hash y candidatos aislados.
- Separación de `ready` y `entry_eligible`, `TECHNICAL` y `NEURAL`, score de calidad y probabilidad financiera.
- Origen `TECHNICAL_V1` y contexto MTF verificable para TECHNICAL. NEURAL exige modelo listo/elegible e ID compatible; no hace fallback.
- Diagnóstico distingue ausencia/obsolescencia de datos, filtros técnicos/MTF/costos, modelo, agente, bloqueos operativos e intents pendientes. Un dataframe vacío no demuestra geobloqueo.
- TP1 objetivo 1.6R y RR mínimo 1.2, costos supuestos y guardrail de drift. No se rebajaron todos los umbrales para obligar a operar diariamente.
- OpenAI opcional inicialmente. Si se exige aprobación, ausencia/veto/timeout bloquea; fail-open operativo desactivado. Agente de posiciones advisory, no sustituto de protección.

## 3. Ejecución Binance nativa

### Entornos, autorización y propiedad

- DEMO/REAL comparten adapter y pipeline, con hosts/claves separados y sin cambio automático de cuenta ante fallo.
- Producción no importa el transporte de tests. No hay capital, fills ni fees locales como alternativa a Binance.
- Pareja ENV indivisible: key/secret de ENV juntos, o pareja cifrada DB. No combinar una mitad ENV con otra DB. La UI publica la fuente efectiva, no los secretos.
- Guardado de claves serializado con entradas/acciones de posición; exposición/intents/stops inciertos bloquean cambio. Auto off se persiste **antes** de escribir nuevas claves. Se probaron fallos antes de esa persistencia y durante UPDATE SQLite.
- Cambio de modo y aplicación de configuración con rollback de propietarios/configuración/ENV ante fallos inyectados. Persistencia no recuperable falla cerrado.
- REAL exige `BINANCE_REAL_TRADING_ENABLED=1` local y licencia del proyecto. Por defecto 0. No desactivar ese guard con exposición: también bloquearía cierres/protección.
- Inspección de posiciones externas es solo lectura. No crear trades ni stops a partir de balances/markPrice, ni liquidar posiciones ajenas para capacidad.
- Entradas manuales que inventaban score 100, cierre local que ocultaba exposición, purga de imports y reset financiero quedan bloqueados.

### Órdenes, fills y protección

- Intent durable/CID antes de envío. Timeout/estado incierto se consulta por ID/CID; no reenvío completo ciego.
- LIMIT/SNIPER pendiente no implica fill ni se transforma automáticamente en MARKET.
- Futures usa órdenes normales y Algo por separado. SL sin ACK consulta CID antes de emergencia. `FINISHED/TRIGGERED` no prueba fill; se busca `actualOrderId` y sus ejecuciones.
- Spot compra BASE neta y protege lote negociable. Cancelación del stop se confirma antes de vender; stop que se llena durante esa carrera no provoca venta duplicada.
- Trailing Spot mediante `cancelReplace` y verificación de ambas patas. **Cancelar/reemplazar no es una transacción atómica total**: cancelación exitosa+nueva fallida requiere reconciliación/reprotección; `STOP_ON_FAILURE` no restaura automáticamente el stop cancelado. La documentación oficial distingue HTTP 400/409 para esos resultados. [1](https://developers.binance.com/docs/binance-spot-api-docs/rest-api/trading-endpoints)
- Estados ambiguos, mínimos, remanentes y parciales inciertos tratados conservadoramente. Un parcial Spot demasiado pequeño se omite conservando protección.
- Fills acumulativos, qty/quote/fee deltas y rechazo de overfill. Comisiones tardías/idempotencia probadas.
- USD-M Single-Asset/ISOLATED y one-way/hedge contemplados. Multi-Assets rechaza nuevas entradas; COIN-M/Portfolio Margin no certificados.

### Finanzas: datos nativos, no saldo ficticio

- Saldo disponible/wallet **USDT por mercado**, solo con snapshot firmado fresco. Sin snapshot se informa null/UNVERIFIED, no fallback a cero/capital inicial.
- Balance USDT no es NAV de todas las monedas ni PnL de cartera. Ledger `AUDIT_CASHFLOWS_NOT_ACCOUNT_BALANCE` conserva eventos propios, no sustituye cuenta Binance.
- Spot: cantidad BASE neta, precio bruto de ejecución y coste por BASE separados; dust y su coste auditables. Fills no finitos/precios o cantidades inválidas/fees negativos se rechazan.
- Solo fee USDT conocida se equipara a USDT. No inventar conversión de BNB/USDC/BUSD. Fee faltante mantiene semántica estimada.
- Futures: **ESTIMATED / BINANCE_EXECUTIONS_EXCLUDES_FUNDING**. Fills/fees pueden estar verificados sin certificar PnL financiero completo; funding no conciliado.
- Sync nativo usa orderId/CID propios, no confunde `income.tradeId` con orderId ni reemplaza coste Spot por precio de un solo fill. Se probó que no duplica cashflows ni muta órdenes.
- Cierre sin fills verificables → `UNKNOWN`, no inventa ganancia y pausa entradas. Reinicio `IN_PROGRESS` → `UNCERTAIN`.
- ROI/DD porcentuales sin base comparable son null/N/D. No Martingala, compuesto ni reset para borrar pérdidas.

## 4. Seguridad, API y UI

- Setup privado de administrador, hash de contraseña, tokens y rate limit de login; SECRET estable y AES-GCM para campos API/configuración.
- Mutaciones autenticadas. Metadata no infiere licencia de una key ni conexión de un objeto de cliente inicializado.
- Test de conexión acepta JSON y hace **GET firmado de mercados seleccionados**, sin enviar órdenes. Herramienta `tools/check_binance.py` también solo lee.
- UI conserva 16 ayudas operativas, selector TECHNICAL/NEURAL, fuentes nativas y N/D cuando no hay base financiera. Badge key/configuración separado de conexión verificada.
- Se comprobó sintaxis JS inline. No se afirma prueba visual/interactiva de navegador completo ni revisión formal de todas las superficies de despliegue.

## 5. Evidencia reproducible

**Fuente final:** 192 passed, 1 warning, 21.28 s; JUnit final conservado. Ruff F821/F823/F822 sin errores y AST de 68 archivos Python válido. Ver `QA_RESUMEN.json` para el resultado adicional del paquete, hashes y smoke.

Cobertura principal:

- E2E causal motor/scanner para Spot/Futures y DEMO/REAL con REST falso y velas sintéticas de 2,400 barras.
- SL, CID, emergencia, cancelReplace parcial/timeout, BASE bloqueada, mínimos y carreras stop/venta.
- Fills/fees acumulativos, tardíos, no USDT, idempotencia, dust, reservas y parciales/cierre incierto.
- Reinicio, propiedad/externos, namespace, almacenamiento, licencia, guard REAL y no resend.
- API/auth/config, rollback por fallo de persistencia y runtime, SELECT/UPDATE de credenciales y prueba GET de conexión.
- Investigación: entrenamiento sintético de una época y backtest causal sin promoción ni órdenes.

La suite bloquea HTTP y sockets INET **antes de imports**, limpia credenciales, desactiva background y usa Datos temporales. REAL dentro de tests es solo el cliente/rutas REAL con REST falso: **no una cuenta REAL conectada**. Warning único: deprecación Starlette TestClient/httpx, no fallo de ejecución.

Comandos:

```bash
python -m pip install -r requirements-dev.txt
python tools/verify_offline.py --junit qa_results.xml
python -m ruff check --select F821,F823,F822 .
```

**Comprobación del paquete limpio:** 192 passed, 1 warning, 21.04 s. Setup de administrador y login correctos; diez rutas ASGI HTTP 200 y settings autenticados HTTP 200. Modelo 47 features listo pero no elegible; DEMO/EXCHANGE/TECHNICAL, auto off, saldo UNVERIFIED/null sin claves. Dos scripts renderizados y seis scripts inline pasan sintaxis Node. No hubo órdenes a cuentas del usuario.

## 6. Límites que permanecen

1. **Sin validación autenticada Binance en tus cuentas**. Contraste documental no equivale a conectividad/orden real; páginas Algo directas tuvieron WAF. Verificar parámetros, permisos, filtros y respuestas actuales localmente antes de activar.
2. TP3, parciales y trailing dependen del monitor. Con proceso caído solo puede contarse con protección remota previamente confirmada, sujeta al exchange.
3. Futures agrega posición por símbolo/lado; `closePosition=true` puede cubrir cantidades manuales añadidas. Cuenta dedicada; no se cubren todas las interferencias externas.
4. Funding, libro de órdenes, liquidación, impacto, gaps y carga 24 h no están certificados. Costs/backtest son supuestos; no garantizan presupuesto final frente a gaps.
5. Modelo NEURAL degradado y sin OOS independiente nuevo. No promover automáticamente; revisar OOS real y compatibilidad antes de utilizarlo.
6. Dependencias/SO/browser/seguridad de despliegue requieren validación local. El ZIP es código fuente, no instalador ejecutable ni promesa de cero errores.
7. No sobrescribir una instancia activa ni borrar journals/estado para quitar bloqueos. Mantener permisos/autorización de protección con exposición REAL.

## 7. Uso y entrega

`README.md` contiene instalación Windows/Linux, SECRET, setup, claves, verificación y activación de DEMO/REAL. Perfil limpio: DEMO, EXCHANGE, TECHNICAL, auto off, capital local 0, presupuesto 10 USDT y Futures 3x.

El ZIP nuevo excluye claves, .env privado, BD, licencias privadas, logs, caches e historial financiero original. Incluye fuente, UI, tests, documentación y modelos/scalers conservados con manifiestos/hash. **Rotar las claves que estaban en el archivo original compartido.** No publicarlas ni pegarlas en este chat.

No se garantiza una señal diaria, porcentaje de acierto ni ganancias. Se corrigió la arquitectura y se documentó qué quedó comprobado y qué exige comprobación local.
