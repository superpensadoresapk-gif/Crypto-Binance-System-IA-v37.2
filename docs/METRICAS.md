# Métricas y observabilidad — Binance nativo 38.2

| Endpoint | Contenido |
|---|---|
| `GET /api/metrics` | Latencias, monitor, scanner, trading y modelo |
| `GET /api/status` | Modos, snapshot firmado, permisos y readiness |
| `GET /api/diagnostics/signals` | Embudo de rechazos, datos/modelo y eventos de ejecución |
| `GET /api/model/card` | Carga, elegibilidad, semántica y validación del checkpoint |
| `GET /api/risk/status` | Límites, breakers e incidencias de persistencia |
| `GET /metrics` | Prometheus si `PROMETHEUS_ENABLED=1` |

Sin token de métricas, limitar a acceso local directo; tras proxy/remoto configurar `METRICS_TOKEN` y `Authorization: Bearer <token>`. No publicar métricas operativas, journals ni logs de cuenta. Prometheus requiere `prometheus-client`; Alertmanager es independiente.

Activación opcional en PowerShell:

```powershell
$env:PROMETHEUS_ENABLED="1"
python main.py
curl.exe http://127.0.0.1:5000/metrics
```

- `order.ack` / `order.sl_place`: latencia de peticiones nativas, no éxito financiero certificado.
- Los rechazos del scanner no representan todas las evaluaciones internas del motor ni oportunidades independientes.
- Datos OHLCV se validan causalmente en `market_data.py`; no se fabrican velas ante error.
- `ready` del modelo no equivale a `entry_eligible`. Confianza/accuracy no equivalen a probabilidad de ganar.
- Métricas PnL verificado exigen ejecución/comisiones conocidas y semántica financiera soportada. Futures excluye funding: no se agrega como PnL total de cartera certificado.
- ROI y drawdown porcentual sin base de capital comparable se publican null/N/D, no 0% ficticio.
- El ledger de cashflows audita eventos propios. Saldo USDT solo con snapshot firmado reciente; no es NAV de todos los activos.

`LATENCY_HISTOGRAMS`, `LAT_HIST_SAMPLES`, `LAT_WARN_FETCH_MS`, `LAT_WARN_ANALYZE_MS`, `LAT_WARN_SCAN_MS`, `LAT_WARN_ORDER_MS` y `LAT_WARN_SL_MS` mantienen la instrumentación original. Ver README.md e INFORME_AUDITORIA.md para resultados y límites.
