#  ETL Pipeline con Airflow + Snowflake

## Resumen

Pipeline de datos orquestado con **Apache Airflow** que extrae las tablas de posiciones de **7 ligas de fútbol europeas** desde ESPN, las transforma y las carga en **Snowflake** de forma automatizada.

---

## Arquitectura del pipeline

```
ESPN (Web Scraping)
        ↓
  [EXTRACT_FOOTBALL_DATA]
  PythonOperator
  - Scrapea 7 ligas via pandas read_html
  - Normaliza columnas y nombres de equipos
  - Hace merge con tabla de IDs de equipos
  - Genera premier_positions.csv
        ↓
  [upload_data_stage]
  SQLExecuteQueryOperator
  - Sube el CSV al Stage interno de Snowflake
  - Comando: PUT file:// → @demo_stage
        ↓
  [ingest_table]
  SQLExecuteQueryOperator
  - Copia los datos del Stage a la tabla destino
  - Comando: COPY INTO football_leagues
```


---

## Estructura del proyecto

```
├── dags/
│   └── demo_leagues/
│       ├── demo_leagues.py        # DAG principal
│       └── queries/
│           ├── upload_stage.sql   # PUT al stage de Snowflake
│           └── upload_table.sql   # COPY INTO tabla destino
├── df_ligas.csv                   # URLs y nombres de ligas
├── team_table.csv                 # Tabla maestra de equipos con IDs
├── utils.py                       # Funciones de scraping y procesamiento
├── requirements.txt
├── Dockerfile
└── airflow_settings.yaml
```

---

## Stack tecnológico

- **Orquestación**: Apache Airflow (Astro Runtime 3.2)
- **Procesamiento**: Python · Pandas
- **Almacenamiento**: Snowflake (Warehouse: `normal_wh` · DB: `LEAGUES`)
- **Infraestructura local**: Docker · Astronomer CLI
- **Scraping**: `pandas.read_html` sobre tablas ESPN

---

## Configuración necesaria

### 1. Variables de Airflow
Crear la variable `feature_info` en Admin → Variables con el siguiente JSON:
```json
{
  "path_file": "/usr/local/airflow/premier_positions.csv",
  "stage": "demo_stage",
  "table": "football_leagues",
  "DWH": "normal_wh",
  "DB": "LEAGUES",
  "ROLE": "ACCOUNTADMIN"
}
```

### 2. Connection de Snowflake


### 3. Tabla destino en Snowflake
