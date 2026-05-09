# PI Data Engineering Challenge

Solución desarrollada para el challenge de Data Engineering de PI Consulting.

## Objetivo

El objetivo es resolver un problema de duplicados en la tabla `dbo.Unificado`.

Un registro se considera duplicado cuando se repiten los campos:

- `ID`
- `MUESTRA`
- `RESULTADO`

La regla de negocio indica que se debe conservar el último registro copiado.

Además, el proceso debe:

- Restaurar el backup de SQL Server.
- Descargar programáticamente un archivo CSV.
- Insertar las filas nuevas.
- Completar la columna `FECHA_COPIA`.
- Resolver duplicados.
- Evitar que el problema vuelva a ocurrir.
- Guardar logs de ejecución.
- Ejecutarse todos los lunes a las 05:00 AM.
- Documentar pruebas y resultados.

## Arquitectura

```text
Cloud Composer / Airflow
        ↓
Databricks Job
        ↓
Cloud SQL for SQL Server
        ↓
dbo.Unificado_Hist
dbo.Unificado_Final
dbo.Etl_Run_Log