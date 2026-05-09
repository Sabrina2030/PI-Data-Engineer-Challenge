# PI Data Engineering Challenge

Solución desarrollada para el challenge de Data Engineering de PI Consulting.

## Objetivo

El objetivo principal es resolver un problema de duplicados en la tabla `dbo.Unificado`.

Un registro se considera duplicado cuando se repiten los campos:

- `ID`
- `MUESTRA`
- `RESULTADO`

La regla de negocio indica que se debe conservar el último registro copiado.

Además, el proceso debe:

- Montar/restaurar el backup inicial de SQL Server entregado en formato `.bak` / `.bacpac`.
- Descargar o consumir programáticamente el archivo CSV semanal.
- Insertar las filas nuevas.
- Completar la columna `FECHA_COPIA`.
- Resolver duplicados.
- Evitar que el problema vuelva a ocurrir en futuras cargas.
- Guardar logs de ejecución.
- Ejecutarse todos los lunes a las 05:00 AM.
- Documentar pruebas, criterios, dificultades y resultados.

---

## Arquitectura final implementada

La solución final utiliza una arquitectura cloud basada en:

- **Cloud Storage**: almacenamiento de backups, archivos fuente, scripts y evidencia.
- **Cloud SQL for SQL Server**: utilizado para restaurar el backup inicial y extraer la tabla `dbo.Unificado`.
- **Cloud Composer / Airflow**: orquestación de procesos.
- **Databricks**: ejecución del proceso ETL principal.
- **BigQuery**: almacenamiento final de datos, histórico, tabla deduplicada y logs.

```text
                ┌────────────────────────────┐
                │  Cloud Storage              │
                │  backups / source / initial │
                └─────────────┬──────────────┘
                              │
                              │ Bootstrap inicial
                              ▼
                ┌────────────────────────────┐
                │ Cloud SQL for SQL Server    │
                │ Restaura Testing_ETL.bak    │
                └─────────────┬──────────────┘
                              │
                              │ Exporta dbo.Unificado a CSV
                              ▼
                ┌────────────────────────────┐
                │ GCS initial                 │
                │ unificado_backup.csv        │
                └─────────────┬──────────────┘
                              │
                              │ DAG semanal
                              ▼
┌──────────────────────┐      ┌──────────────────────┐
│ Cloud Composer        │ ---> │ Databricks Job        │
│ Airflow               │      │ ETL principal         │
└──────────────────────┘      └──────────┬───────────┘
                                          │
                                          ▼
                             ┌────────────────────────────┐
                             │ BigQuery                    │
                             │ unificado                   │
                             │ unificado_hist              │
                             │ unificado_final             │
                             │ etl_run_log                 │
                             └────────────────────────────┘