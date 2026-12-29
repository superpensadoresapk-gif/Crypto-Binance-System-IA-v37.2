# Protección y reconciliación nativas — 38.2

Documento vigente. Ver README.md para instalación, cuentas y límites. Producción utiliza Binance DEMO/REAL; los transportes falsos están solo en tests.

## Control principal: StopController

`execution/stop_controller.py` persiste en `Datos/stop_journal_demo.json` o `stop_journal_real.json`, separadamente del journal opcional de `OrderManager`. Son datos operativos privados, no claves. No borrar para desbloquear ni migrar con exposición sin un plan.

1. Registrar intención/CID y cantidad antes de cualquier mutación.
2. Enviar stop por el adapter correcto: Spot normal; USD-M Futures Algo.
3. Confirmar mediante consulta nativa, no por texto de un ACK aislado.
4. Actualizar IDs y `protection_state` solo tras reconciliar estados.
5. Timeout/consulta incierta: bloquear cambios ciegos, pausar nuevas entradas y conservar evidencia.
6. Desde 38.2.2: si pasan 2 minutos y Binance responde `-2013`, el intento nunca llegó. Se da por no enviado y puede pedirse otro, con CID nuevo.

Estados relevantes incluyen `CREATING`, `NEW_UNKNOWN`, `REPLACE_UNKNOWN`, `CANCEL_UNKNOWN`, `FLAT_CLEANUP_PENDING`. También existen estados de parciales/cierre `IN_PROGRESS`, `UNCERTAIN`, `CONFIRMED` y `BLOCKED_MINIMUM`; al reiniciar, `IN_PROGRESS` no se interpreta como éxito.

## Futures

Stop `CONDITIONAL/STOP_MARKET`, `closePosition=true`, con lado de posición para hedge. Se consultan Algo y orden normal por separado; `FINISHED/TRIGGERED` no equivale a fills. Usar `actualOrderId` cuando existe y verificar cantidad/precio/comisión.

Ante timeout al crear SL se consulta el CID antes de iniciar emergencia. Si el rechazo es explícito y la posición está confirmada sin protección, el cierre de emergencia utiliza únicamente exposición confirmada. Un estado ambiguo no autoriza una venta duplicada.

**closePosition cubre la posición agregada de ese símbolo/lado**, no un inventario aislado por estrategia. Usar cuenta dedicada, sin cantidades manuales añadidas a la misma posición. No se afirma cobertura de todas las carreras posibles ni validación remota.

## Spot

La compra descuenta comisión BASE cuando corresponde; el SL protege BASE neta negociable. BASE libre y bloqueada se verifican antes de parciales/cierre. Nunca vender más del inventario confirmado ni aumentar cantidad para alcanzar mínimo.

Trailing utiliza `cancelReplace` en modo `STOP_ON_FAILURE`, pero sus dos patas **no forman una transacción atómica**. Si cancelar tuvo éxito y crear falló, la protección anterior no queda garantizada por el exchange: se consulta/reprotege con un CID durable. Si cancelar falla explícitamente se conserva/verifica la anterior. Timeout → consultar ambas patas; no repetir toda la operación por una consulta aislada `-2013`.

Para vender se solicita cancelación del SL y se consulta su estado. Si el SL se llenó durante esa carrera, se contabiliza ese fill y no se envía una segunda venta. Un parcial incierto puede conservar cobertura mínima del remanente; no se considera cobertura completa ni se reactiva AutoTrader. Un parcial demasiado pequeño se omite manteniendo stop.

## TP y apagado

TP3, parciales y trailing dependen del monitor local; el SL confirmado permanece en Binance si el proceso cae, sujeto a sus condiciones. Apagar AutoTrader pausa entradas, no retira stops. **No desautorizar mutaciones REAL con exposición**: bloquearía también protección/cierre.

## OrderManager opcional

El módulo original permanece, desactivado por defecto (`order_manager_enabled=false`). Su journal `sl_reconciliation.json` usa estados como `REPLACING`, `OLD_ACTIVE`, `NEW_ACTIVE`, `BOTH_ACTIVE`, `NEITHER_CONFIRMED` y `UNKNOWN`. No activar dos controladores independientes sobre el mismo stop. El flujo operativo principal es StopController.

## Qué se probó

REST falso con adapters reales: SL, CID recuperado tras timeout, rechazo/emergencia, cancelReplace parcial/timeout, BASE bloqueada, mínimos, carrera stop/venta, parciales inciertos, cierre final, fills/fees acumulativos y reinicio. No es certificación de Binance remoto ni prueba de libro de órdenes/carga 24 h.

Referencia contractual Spot: `POST /api/v3/order/cancelReplace`, documentación oficial de trading endpoints; debe contrastarse en tu instalación antes de operar. El informe de raíz conserva el alcance documental y de QA.
