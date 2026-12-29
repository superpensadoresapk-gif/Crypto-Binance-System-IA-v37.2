DOCUMENTACIÓN HISTÓRICA DE VERSIONES ANTERIORES.
PREVALECEN README.md E INFORME_AUDITORIA.md DE LA RAÍZ.
NO ES CERTIFICACIÓN REAL NI RENTABILIDAD.

# 🚀 MEJORAS v38.0.0 — Actualización Institucional

**Fecha:** 2026-12-28 · **Base:** v37.2 · **Alcance:** red neuronal, autoaprendizaje,
confirmación del agente IA, seguimiento de señales, riesgo de cartera y validación.

Todas las mejoras son **retrocompatibles**: el checkpoint y la configuración
existentes siguen funcionando exactamente igual hasta que se entrena y promueve
el primer modelo v2.

---

## 1. 🧠 Red neuronal y autoaprendizaje

### 1.1 Arquitectura `residual_v2` (nueva)
- **BatchNorm1d + SiLU + bloque residual** sobre el stem de 128 neuronas.
- Mejor flujo de gradiente, activaciones normalizadas entre train e inferencia
  y mayor capacidad sin sobreajuste.
- La arquitectura se declara en el checkpoint (`arch`); los modelos legacy
  (`mlp_v1`, 37 features) **cargan sin conversión**.

### 1.2 Feature set v2 (47 features, +10 nuevas)
`adx14, roc_10, bb_width, bb_percent_b, obv_slope, atr_pct, hour_sin, hour_cos,
choppiness, ret_skew_20` — régimen de tendencia, posición en bandas, flujo de
volumen (OBV), volatilidad relativa, estacionalidad intradía y asimetría de
retornos.
- **Versionado**: el motor usa el set que declare el checkpoint en servicio
  (`feature_version`); nunca hay desajuste modelo/features.
- Pipeline refactorizado a núcleo compartido: `calculate()` y
  `calculate_bulk()` producen valores **idénticos** (tests de paridad).

### 1.3 Entrenamiento institucional (`train_neural.py`)
| Mejora | Antes | Ahora |
|---|---|---|
| Extracción de features | O(n²) por ventana | **O(n) vectorizada** (`calculate_bulk_v2`) |
| Etiquetado | fijo 1.5% | **adaptativo por ATR** (first-touch, limpia la ambigüedad intrabar en alta volatilidad) |
| Validación | split purgado único | split purgado + **walk-forward K folds** con evidencia por fold |
| Parada | 90 épocas fijas | **early stopping** con restauración del mejor estado |
| Optimizador | Adam | **AdamW + cosine LR + grad clipping** |
| Calibración | temperatura fija por env | **temperature scaling** ajustada en validación, **ECE** antes/después reportado |
| Historia | 30 días (comentario decía 90) | **90 días reales** (`TRAIN_DAYS_HISTORY`) |

### 1.4 Autoaprendizaje con promoción campeón/aspirante
- Cada entrenamiento genera un **candidato aislado** (nunca toca el modelo en
  servicio) con **model card** completa: arquitectura, features, temperatura,
  métricas OOS, folds CV y **umbrales operativos por tier**.
- **Puerta de promoción**: promueve solo si balanced accuracy mejora ≥ 0.2 pp,
  macro F1 no empeora > 0.5 pp y el ECE calibrado no empeora > 0.02.
- **Rollback automático** del campeón anterior en `Datos/model_candidates/`.
- Registro auditable en `Datos/model_registry.json` (historial de promociones).
- Entrenamiento diario con `use_adaptive=True`: ajusta épocas/lr/umbral según
  el **win rate real** del historial de trades.
- Desactivar promoción: `NEURAL_AUTO_PROMOTE=0`.

### 1.5 Umbrales operativos derivados de precisión medida
El checkpoint v2 declara `operating_thresholds` (min_confidence por tier:
bluechip/altcoin/microcap) calculados barriendo la confianza sobre validación
hasta alcanzar la precisión objetivo de cada tier **con la misma fórmula de
confianza que usa el motor en producción** (`calibrated_confidence`).
El motor los aplica automáticamente (`NEURAL_AUTO_THRESHOLDS=1`, default).
Esto sustituye los pisos estáticos arbitrarios (p. ej. 90% para altcoins) que
dejaban el sistema con **0 señales en 394 escaneos** — ahora los umbrales
reflejan la precisión real del modelo.

---

## 2. 🤖 Confirmación del agente IA (señales de alta probabilidad)

- **`heuristic_confirm()`** (nuevo en `strategy/llm_client.py`): checklist
  determinista e institucional — score combinado, alineación neural,
  confianza, condiciones técnicas e historial (win rate / rachas), con
  **vetos** por oposición neural fuerte (≥70%) y rachas de pérdidas (≥4).
- El gate del agente **ya nunca queda mudo**: sin OpenAI, con error o con
  timeout, decide el confirmador heurístico y la razón queda auditada con
  prefijo `heuristic[origen]:`.
- Con OpenAI activo, el LLM sigue siendo el validador principal; el
  heurístico es la red de seguridad.

---

## 3. 📡 Seguimiento activo de señales hasta objetivo o pérdida

**`signal_tracker.py`** (nuevo) — ciclo de vida completo:

- **Ejecutadas**: `ACTIVE → TP1 → TP2 → TP3 | SL | TRAILING | BE`, con
  **MFE/MAE** (excursión máxima favorable/adversa), **R-múltiplo** alcanzado,
  duración y causa de cierre por cada tick de precio del AutoTrader.
- **Sombra (shadow tracking)**: las señales generadas pero **no ejecutadas**
  se siguen hasta 6 h para registrar si habrían tocado TP1 o SL primero →
  mide el **edge real del generador** y el **coste de oportunidad** de los
  filtros (métrica institucional estándar para auditar alpha).
- Alimentación de precios integrada en el scanner (reutiliza las velas del
  ciclo, sin llamadas extra al exchange).
- **Auditoría JSONL append-only** en `Datos/signal_tracking.jsonl`.
- API: `GET /api/signals/tracking` → stats (win rate, TP-first-rate de
  sombras, MFE/MAE medios), activas, sombras e historial.

---

## 4. 🛡️ RiskManager de cartera (`risk_manager.py`, nuevo)

Controles centralizados, persistentes y **fail-closed**:

1. **Circuit breakers** diario (−3%) y semanal (−6%) con pausa de 12 h,
   estado persistido en `Datos/risk_state.json` (sobrevive a reinicios).
2. **Exposición**: margen total ≤ 30% del equity, nocional ≤ 300%, por
   símbolo ≤ 15%, **cesta de correlación** ≤ 20% (BTC/ETH/L1/meme/DeFi).
3. **Concentración direccional**: máx. 2 posiciones en la misma dirección.
4. **Riesgo por trade**: pérdida potencial al SL ≤ 1.5% del equity.
5. **Kelly-lite**: sizing por fracción de Kelly (¼) con el win rate reciente
   del símbolo (adaptive_learner) y el R/R de la señal, acotado [0.25, 1.5].
- Integrado en `execute_signal` (puerta previa a cualquier orden) y en el
  loop de monitorización (evaluación periódica de breakers).
- API: `GET /api/risk/status`. Todos los límites configurables con `RISK_*`.

---

## 5. 📈 Backtester walk-forward (`backtest.py`, nuevo)

Validación histórica **sin arriesgar capital**, reutilizando el motor real:

- Sin lookahead: señales solo con velas pasadas; entrada en la apertura de la
  vela siguiente con slippage; ambigüedad intrabar resuelta a favor del SL
  (conservador).
- Simula la gestión real: TP1/TP2 parciales (40/30%), break-even consciente
  de comisiones, trailing del runner y cierre por TP3.
- Métricas: win rate, profit factor, expectancy, max drawdown, racha máxima
  de pérdidas, distribución por motivo de cierre, por símbolo y agregado.
- CLI: `python backtest.py --symbols BTCUSDT,ETHUSDT --days 30`
- API: `POST /api/backtest/run` · `GET /api/backtest/status` ·
  `GET /api/backtest/report` → `Datos/backtest_report.md` + `.json`.

---

## 6. 🔌 Nuevas APIs (dashboard)

| Endpoint | Descripción |
|---|---|
| `GET /api/model/card` | Ficha del modelo en servicio (arch, calibración, umbrales, métricas OOS) |
| `POST /api/model/reload` | Recarga el campeón promovido sin reiniciar |
| `GET /api/model/registry` | Historial campeón/aspirante del autoaprendizaje |
| `GET /api/signals/tracking` | Ciclo de vida de señales + MFE/MAE + sombras |
| `GET /api/risk/status` | Breakers, PnL diario/semanal y límites |
| `POST /api/backtest/run` | Lanza backtest en segundo plano |
| `GET /api/backtest/status` · `GET /api/backtest/report` | Estado y resultados |

---

## 7. ⚙️ Variables de entorno nuevas

| Variable | Default | Descripción |
|---|---|---|
| `NEURAL_ARCH` | `residual_v2` | Arquitectura de nuevos entrenamientos |
| `NEURAL_FEATURE_VERSION` | `2` | Set de features (1=37 legacy, 2=47) |
| `NEURAL_AUTO_PROMOTE` | `1` | Promoción automática si supera la puerta |
| `NEURAL_AUTO_THRESHOLDS` | `1` | Umbrales por tier desde el model card |
| `TRAIN_DAYS_HISTORY` | `90` | Días de historia de entrenamiento |
| `TRAIN_LABEL_ADAPTIVE` | `1` | Etiquetado adaptativo por ATR |
| `TRAIN_RUN_CV` / `TRAIN_CV_FOLDS` | `1` / `3` | Walk-forward CV |
| `TRAIN_EARLY_STOP_PATIENCE` | `12` | Paciencia del early stopping |
| `RISK_MANAGER_ENABLED` | `1` | Activa el RiskManager |
| `RISK_MAX_DAILY_LOSS_PCT` | `3.0` | Breaker diario |
| `RISK_MAX_WEEKLY_LOSS_PCT` | `6.0` | Breaker semanal |
| `RISK_MAX_MARGIN_USAGE_PCT` | `30.0` | Margen total / equity |
| `RISK_MAX_BUCKET_MARGIN_PCT` | `20.0` | Por cesta correlacionada |
| `RISK_MAX_TRADE_RISK_PCT` | `1.5` | Pérdida potencial por trade |
| `RISK_KELLY_FRACTION` | `0.25` | Fracción de Kelly |
| `TRACKER_SHADOW_TTL_SEC` | `21600` | TTL de señales sombra |

---

## 8. ✅ Verificación

- **52 tests** (19 heredados + 33 nuevos) — todos en verde.
- Paridad v1/v2 de features verificada numéricamente.
- Modelo legacy v20 carga y predice exactamente igual que antes.
- Entrenamiento v2 end-to-end validado con datos sintéticos (calibración,
  umbrales, puerta de promoción y rollback).
- Servidor arranca con las 8 rutas nuevas respondiendo en vivo.

## 9. 📋 Primer arranque recomendado

1. `pip install -r requirements.txt`
2. `python main.py` → el sistema opera con el modelo legacy (37 features).
3. Lanzar el primer entrenamiento v2 (botón *Entrenar IA* del dashboard o
   `python -c "import train_neural; train_neural.train(use_adaptive=True)"`).
4. Si el candidato supera la puerta, se promueve solo y `POST /api/model/reload`
   lo activa sin reiniciar (o se activa en el próximo arranque).
5. Validar con `POST /api/backtest/run` antes de considerar modo REAL.

> **Aviso**: todo el sistema opera en DEMO por defecto. Las mejoras elevan la
> disciplina del proceso (calibración, validación OOS, riesgo de cartera),
> pero ningún modelo garantiza beneficios futuros.
