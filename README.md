# Colombia Electricity Demand Data (SIN - XM SINERGOX)

Repositorio de datos abiertos y reproducibles de la **demanda real horaria de energía eléctrica** del Sistema Interconectado Nacional (**SIN**) de Colombia (`DemaReal`, entidad `Sistema`, en **kWh**), extraída de la API pública de **XM S.A. E.S.P.** (`https://servapibi.xm.com.co/hourly`).

Diseñado como fuente única de verdad (*single source of truth*) para entrenar y comparar de forma justa distintos modelos de pronóstico de demanda eléctrica (estadísticos, Machine Learning, Deep Learning y Mixture of Experts).

---

## Estructura del repositorio

```
colombia-energy-demand-data/
├── data/
│   ├── demand_hourly.parquet          # Serie completa consolidada (recomendado para Python/R)
│   ├── demand_hourly.csv              # Serie completa en CSV ISO-8601
│   └── yearly/
│       └── demand_YYYY.parquet        # Particiones anuales (diffs mínimos en Git)
├── src/xm_demand/
│   ├── client.py                      # Cliente HTTP XM (Session, backoff, parser dual A/B)
│   ├── validator.py                   # Auditoría de calidad (nulos, 24h/día, rango, huecos)
│   └── pipeline.py                    # Actualización incremental, merge, guardado atómico
├── scripts/
│   └── update_demand.py               # CLI de mantenimiento y creación del dataset
├── tests/
│   └── test_pipeline.py               # Pruebas unitarias y de integración
├── .github/workflows/
│   └── update_data.yml                # Actualización automática diaria en GitHub Actions
├── schema.json                        # Contrato formal del esquema de datos
├── metadata.json                      # Estado y estadísticas del último snapshot
└── checksums.sha256                   # Huellas SHA-256 de integridad
```

---

## Esquema del dataset

Definido formalmente en [`schema.json`](schema.json):

| Columna | Tipo Parquet | Unidad / Formato | Descripción |
|---|---|---|---|
| `datetime` | `timestamp[ns]` | `America/Bogota` (UTC-5, sin DST) | Inicio de la hora (`00:00` a `23:00`, mapeado de horas `1..24` de XM) |
| `demand_kwh` | `float64` | `kWh` | Demanda real horaria del SIN (`DemaReal`) |

---

## Uso rápido en Python

### Cargar desde copia local
```python
import pandas as pd

df = pd.read_parquet("data/demand_hourly.parquet")
# o en CSV:
# df = pd.read_csv("data/demand_hourly.csv", parse_dates=["datetime"])
```

### Cargar directamente desde GitHub (raw)
```python
import pandas as pd

URL = "https://raw.githubusercontent.com/<TU_USUARIO>/colombia-energy-demand-data/main/data/demand_hourly.parquet"
df = pd.read_parquet(URL)
```

---

## Mantenimiento y actualización

### Instalación
```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### Comandos principales
```bash
# Actualización incremental estándar (re-consulta los últimos 30 días por revisiones de XM)
PYTHONPATH=src python scripts/update_demand.py --refresh-days 30

# Carga histórica inicial desde cero (2020-01-01 hasta ayer)
PYTHONPATH=src python scripts/update_demand.py --start-date 2020-01-01

# Sembrar desde un Parquet existente y actualizar desde allí
PYTHONPATH=src python scripts/update_demand.py --seed-parquet /ruta/a/demand.parquet --refresh-days 30

# Reintentar días faltantes dentro del rango histórico ya descargado
PYTHONPATH=src python scripts/update_demand.py --fill-gaps

# Verificar sin escribir archivos
PYTHONPATH=src python scripts/update_demand.py --dry-run
```

### Cómo funciona la actualización incremental
1. Lee el histórico existente (`data/demand_hourly.parquet` o `data/yearly/*.parquet`).
2. Retrocede `--refresh-days` (por defecto **30 días**) desde la última fecha registrada para capturar posibles ajustes/reliquidaciones de XM.
3. Consulta día por día (`start == end`) con `requests.Session()`, `"Filter": []`, *exponential backoff* y tolerancia a días recientes aún no publicados por XM (típicamente los últimos 2–6 días).
4. Combina preservando el histórico previo ante fallos puntuales, valida calidad, escribe de forma atómica (`*.tmp` → destino) y regenera `metadata.json` y `checksums.sha256`.

---

## Protocolo sugerido para comparar modelos de predicción

Para asegurar comparaciones reproducibles entre modelos distintos:

1. **Fijar el snapshot de datos:** Registra el commit SHA o el hash de `checksums.sha256` usado en tu experimento (o referencia un tag/release).
2. **Validación temporal estricta (sin fuga de futuro):**
   - Usa cortes cronológicos (`train / validation / test`) o validación *walk-forward* (*rolling* / *expanding origin*).
   - Si entrenas en periodo post-pandemia (como en `MoEForecaster`), documenta explícitamente si excluyes 2020–2021.
3. **Métricas recomendadas:**
   - **MAE** (kWh): error medio absoluto interpretable directamente en energía.
   - **RMSE** (kWh): penaliza errores extremos en horas pico.
   - **MAPE / sMAPE** (%): error relativo porcentual.
   - **MASE** (estacionalidad 24 h o 168 h): compara contra un baseline naive estacional.
4. **Horizontes estándar:** Corto plazo (`24 h` / día siguiente) y mediano plazo (`168 h` / semana siguiente), reportando tanto desempeño global como por tipo de día (hábil, sábado, domingo/festivo).

---

## Verificación y pruebas
```bash
PYTHONPATH=src pytest -v
sha256sum -c checksums.sha256
```

## Licencia y fuente de datos
Los datos originales provienen de la API pública SINERGOX de **XM S.A. E.S.P.**
