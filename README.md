# Hospital Villa Salud: pipeline de datos en Azure Databricks

Proyecto de ingeniería de datos que integra cuatro fuentes de un hospital ficticio (dos bases de datos SQL, un CSV y un JSON anidado) en un lakehouse con arquitectura medallón y un modelo en estrella listo para análisis.

Partí de datos con errores realistas (nulos, duplicados, fechas ilegibles, facturas que no cuadran) y construí el proceso completo: ingesta, limpieza con control de calidad, modelado dimensional y un dashboard final.

## Qué problema resuelve

El hospital tiene la información de pacientes, citas, análisis clínicos y facturación en sistemas separados y en formatos distintos. El objetivo era unificarla en un único modelo fiable para poder responder preguntas como qué especialidad factura más, dónde hay más absentismo o qué parte de los datos es de confianza.

## Arquitectura

```mermaid
flowchart LR
    A[Pacientes<br/>SQL Server] --> L
    B[Citas<br/>CSV] --> L
    C[Análisis clínicos<br/>JSON anidado] --> L
    D[Facturación<br/>SQL Server] --> L
    L[Volume landing] --> BR[Bronze]
    BR --> SI[Silver]
    SI --> GO[Gold]
    GO --> DASH[Dashboard]
```

Todo vive en un catálogo de Unity Catalog (`hospital_villa_salud`) con un schema por capa.

- **Bronze:** los datos se cargan tal cual llegan, sin modificar.
- **Silver:** limpieza, tipado estricto y reglas de calidad. Carga incremental con `MERGE INTO`, deduplicando por `updated_at` para quedarme con la versión más reciente de cada registro.
- **Gold:** modelo en estrella y vistas con los KPIs.

## Decisiones de diseño que me parecen más interesantes

**Gestión de errores en dos niveles.** No todos los errores se tratan igual:
- Los críticos (sin identificador, fecha ilegible, estado desconocido) van a una tabla de cuarentena con su motivo de rechazo, de modo que no se pierden y se pueden auditar.
- Los tolerables pasan a Silver marcados con un flag `dq_*` en falso, para poder excluirlos en los informes sin perder el registro.

**Reglas de negocio.** Por ejemplo, en facturación compruebo que `total = base_imponible * (1 + iva/100)`, que el IVA sea 0, 10 o 21 %, que no haya pagos anteriores a la emisión ni citas facturadas dos veces. En análisis, que los valores sean biológicamente plausibles y que el paciente del análisis coincida con el de la cita.

**JSON anidado.** Los análisis clínicos llegan con una lista de resultados dentro de cada registro. Los separé en una tabla de cabecera y otra de resultados (816 mediciones), corrigiendo comas decimales y unificando unidades.

**Registros huérfanos.** Las dimensiones incluyen una fila "desconocido" (`id = -1`) para no romper la integridad referencial cuando un hecho no tiene paciente o médico asignado.

## Modelo en estrella

![Esquema en estrella](Imagenes/esquema_relationship.png)

Dimensiones: `dim_calendario`, `dim_pacientes` (600 registros, con edad y grupo etario) y `dim_personal_medico`.
Hechos: `fact_citas` (300), `fact_facturacion` (204) y `fact_analisis_resultados` (816).

Sobre el modelo hay cuatro vistas para consumir desde BI: KPIs de citas por especialidad, facturación mensual, análisis clínicos fuera de rango y una auditoría de calidad que compara registros procesados con registros totalmente válidos.

## Dashboard

Cuadro de mando en Databricks AI/BI conectado directamente a las vistas de la capa Gold.

![Dashboard: calidad del dato e ingresos por especialidad](Imagenes/dashboard_1.png)

![Dashboard: evolución mensual y citas](Imagenes/dashboard_2.png)

## Resultados

- Más del 92 % de los registros de pacientes, citas y análisis superan todas las validaciones. En facturación el porcentaje es menor porque el modelo aísla las facturas anuladas, duplicadas o con descuadres.
- Cardiología es la especialidad que más factura (3.164,70 €), pero también la que tiene mayor tasa de absentismo, por encima de Medicina General o Pediatría.

## Tecnologías

Azure Databricks, PySpark y Spark SQL, Delta Lake, Unity Catalog, Spark Structured Streaming (`availableNow`), SQL Server (T-SQL) y Databricks AI/BI Dashboards.

## Estructura del repositorio

```
ProyectoHospital/
│
├── Fuente1_Pacientes/            Scripts T-SQL (tabla + datos) y CSV exportado
├── Fuente2_CitasMedicas/         citas_medicas.csv
├── Fuente3_AnalisisClinicos/     analisis_clinicos.json
├── Fuente4_Facturacion/          Scripts T-SQL (tabla + datos) y CSV exportado
│
├── Notebooks/
│   ├── Bronze/
│   │   ├── 01_bronze_pacientes
│   │   ├── 02_bronze_citas
│   │   ├── 03_bronze_analisis
│   │   └── 04_bronze_facturas
│   ├── Silver/
│   │   ├── 01_silver_pacientes
│   │   ├── 02_silver_citas
│   │   ├── 03_silver_analisis
│   │   └── 04_silver_facturas
│   └── Gold/
│       ├── 01_gold_dimensiones
│       ├── 02_gold_hechos
│       └── 03_gold_vistas_kpis
│
├── Imagenes/                     Capturas de ejecución y del dashboard
├── proyecto_dp_750.md            Documentación técnica paso a paso
└── AntonMaderoSara_DP750.pptx    Presentación del proyecto
```

Para ver el detalle de cada decisión, la documentación completa está en [`proyecto_dp_750.md`](proyecto_dp_750.md). Los notebooks conservan su salida de ejecución, así que se pueden revisar sin ejecutarlos.

## Limitaciones y próximos pasos

Las dos fuentes SQL Server se exportaron a CSV y se subieron manualmente al landing, porque no conseguí hacer funcionar la conexión dinámica en el tiempo disponible. Es lo primero que quiero mejorar, junto con la orquestación del pipeline con Databricks Workflows.

Los datos son sintéticos, generados con errores intencionados para simular un entorno real. No hay información de personas reales.

## Autora

Sara Antón Madero · [LinkedIn](https://www.linkedin.com/in/sara-antón-madero-13135235a) · [GitHub](https://github.com/SaraAM06)

Proyecto realizado durante mi preparación de la certificación Microsoft DP-750.
