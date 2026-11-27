# Proyecto DP-750 - Integración, transformación y procesamiento incremental de datos sanitarios

**Alumno/a:** Sara Antón Madero

## Índice

- [1. Explicación general del proyecto](#1-explicación-general-del-proyecto)
- [2. Tecnologías utilizadas durante el desarrollo](#2-tecnologías-utilizadas-durante-el-desarrollo)
- [3. Preparación de las Fuentes de Datos](#3-preparación-de-las-fuentes-de-datos)
  - [3.1. Fuente 1: Pacientes](#31-fuente-1-pacientes)
  - [3.2. Fuente 2: Citas Médicas](#32-fuente-2-citas-médicas)
  - [3.3. Fuente 3: Análisis Clínicos](#33-fuente-3-análisis-clínicos)
  - [3.4. Fuente 4: Facturación](#34-fuente-4-facturación)
- [4. Preparar el entorno en Databricks](#4-preparar-el-entorno-en-databricks)
- [5. Capa Bronze](#5-capa-bronze)
- [6. Capa Silver](#6-capa-silver)
  - [6.1. Estructura común de los Notebooks](#61-estructura-común-de-los-notebooks)
  - [6.2. Gestión de Errores: Cuarentena vs. Flags de Calidad](#62-gestión-de-errores-cuarentena-vs-flags-de-calidad)
    - [6.2.1. Errores críticos (van a Cuarentena)](#621-errores-críticos-van-a-cuarentena)
    - [6.2.2. Errores tolerados (pasan a Silver marcados con `dq_* = false`)](#622-errores-tolerados-pasan-a-silver-marcados-con-dq_--false)
  - [6.3. Resultado de las Comprobaciones](#63-resultado-de-las-comprobaciones)
    - [6.3.1. Comprobaciones Pacientes](#631-comprobaciones-pacientes)
    - [6.3.2. Comprobaciones Citas](#632-comprobaciones-citas)
    - [6.3.3. Comprobaciones Análisis Médicos](#633-comprobaciones-análisis-médicos)
    - [6.3.4. Comprobaciones Facturas](#634-comprobaciones-facturas)
- [7. Capa Gold](#7-capa-gold)
  - [7.1. Notebook `01_gold_dimensiones.ipynb`](#71-notebook-01_gold_dimensionesipynb)
  - [7.2. Notebook `02_gold_hechos.ipynb`](#72-notebook-02_gold_hechosipynb)
  - [7.3. Notebook `03_gold_vistas_kpis.ipynb`](#73-notebook-03_gold_vistas_kpisipynb)
  - [7.4. Comprobaciones Notebook 1](#74-comprobaciones-notebook-1)
  - [7.5. Comprobaciones Notebook 2](#75-comprobaciones-notebook-2)
  - [7.6. Comprobaciones Notebook 3](#76-comprobaciones-notebook-3)
  - [7.7. Explotación Visual (AI/BI Dashboard)](#77-explotación-visual-aibi-dashboard)

## 1. Explicación general del proyecto

Partimos de la base de un hospital privado ficticio: "Hospital Villa Salud". Tiene cuatro fuentes distintas de datos:

- Fuente 1: Pacientes (base de datos SQL en local)

- Fuente 2: Citas Médicas (formato CSV)

- Fuente 3: Análisis Clínicos (formato JSON)

- Fuente 4: Facturación (base de datos SQL en local)

El objetivo de este proyecto es unificar los datos de las distintas fuentes, limpiar esos datos mediante cargas de trabajo incrementales (modelo medallón) y proporcionar al hospital un conjunto de datos fiable, integrado y estructurado que sirva como base para la realización de análisis de negocio.

## 2. Tecnologías utilizadas durante el desarrollo

- **Bases de datos relacionales:** SQL Server (T-SQL) y SQL Server Management Studio 22 (SSMS) para el diseño y generación de las fuentes transaccionales locales (`Pacientes` y `Facturas`).
  
- **Procesamiento y transformación:** Python y PySpark sobre Azure Databricks.
  
- **Almacenamiento y gobernanza:** Delta Lake y Unity Catalog (estructurado en catálogo `hospital_villa_salud` con arquitectura medallón `bronze`, `silver` y `gold`, además de volúmenes gestionados para el aterrizaje de ficheros).
  
- **Ingesta incremental:** Spark Structured Streaming con disparador `availableNow=True` y operaciones `MERGE INTO` (`upsert`).
  
- **Explotación y visualización:** Databricks SQL y Databricks AI/BI Dashboards.

## 3. Preparación de las Fuentes de Datos

### 3.1. Fuente 1: Pacientes

El primer paso ha sido crear la base de datos. Está en formato T-SQL. Toda esta parte se ha realizado desde el editor de SQL Server Management Studio 22. El nombre de la base de datos es: "HospitalVillaSalud". La información de facturación reside también en esta misma localización, en tablas separadas.

El siguiente código muestra la creación de la tabla "Pacientes" con sus campos y restricciones.

``` sql
GO
CREATE TABLE Pacientes (
    id_paciente INT IDENTITY(1,1) PRIMARY KEY,
    nombre VARCHAR(50) NOT NULL,
    primer_apellido VARCHAR(50) NOT NULL,
    segundo_apellido VARCHAR(50) NULL,
    fecha_nacimiento DATE NOT NULL,
    nacionalidad VARCHAR(50),
    ciudad_residencia VARCHAR(50),
    tarjeta_sanitaria VARCHAR(20) UNIQUE,
    fecha_alta DATETIME DEFAULT GETDATE() NOT NULL,
    updated_at DATETIME NOT NULL DEFAULT GETDATE()
);
GO
```

Los campos elegidos son lógicos y se explican por sí solos a excepción del último: "updated_at". Este campo guarda la fecha y hora de la última modificación de cada registro. Este campo es muy útil a la hora de, en los siguientes pasos de este proyecto, las cargas incrementales, permitiéndote extraer solo los registros nuevos o modificados desde la última ejecución.

La columna updated_at no se actualiza automáticamente. Para este proyecto partimos de la lógica que este campo sí sería relleno automaticamente, no por el personal que introduce los datos, sino por el programa de gestión.

La ingesta de datos de prueba se han hecho mediante el script "ingesta_datos.sql", archivo que puedes encontrar junto a esta misma documentación dentro de la carpeta correspondiente, "Fuente1_tabla_pacientes_sql".

Mencionar que se han introducido de manera intencional pequeños fallos, entre los que se encuentran: campos nulos, espacios extras, nacionalidades escritas de maneras distintas o discordancia de mayúsculas. Fallos sobre los que trabajaremos más adelante para su solución.

### 3.2. Fuente 2: Citas Médicas

Las citas médicas están en formato CSV. Aunque los datos de prueba se generaron de manera pseudoaleatoria mediante un script de Python, siguen una serie de criterios generales. Son los siguientes:

-	Que las cuatro fuentes se puedan unir. El campo `id_paciente` y `id_cita` dependen de la base de datos de pacientes y facturación respectivamente. Esto es importante para que exista una correspondencia entre los datos y las distintas fuentes.
  
-	Que tengan errores realistas e intencionados. Al igual que en el resto de fuentes esto es algo crucial para que el proceso de limpieza sea lo más apurado posible a lo que podría ser en un proyecto real donde no todos los datos llegan curados completamente.

Respecto a qué campos contiene y sus características especiales, se encuentran resumidas visualmente en la siguiente tabla:

| Campo | Por qué existe |
|---|---|
| `id_cita` | Identificador único de la cita médica (referenciado desde Facturación como `id_cita`). |
| `id_paciente` | Une con `Pacientes.id_paciente` para vincular la cita con el paciente. |
| `fecha_cita` | Fecha y hora programada de la cita médica. |
| `especialidad` | Especialidad médica de la consulta (útil para segmentación clínica y análisis de negocio). |
| `medico` | Profesional sanitario asignado a la cita. |
| `motivo` | Motivo o descripción de la consulta indicada en la cita. |
| `estado_cita` | Estado de la cita (p. ej., programada, completada, cancelada), útil para filtrar o analizar en capas posteriores. |
| `duracion_min` | Duración prevista o real de la cita en minutos. |
| `updated_at` | Fecha y hora de última modificación para realizar cargas incrementales. |

El archivo CSV se llama `citas_medicas.csv` y puede encontrarse en este mismo repositorio dentro de la carpeta `Fuente2_CitasMedicas`.

### 3.3. Fuente 3: Análisis Clínicos

Los análisis clínicos están en formato JSON anidado. Simularía la información enviada desde un laboratorio externo al hospital sobre sus pacientes. Este es un ejemplo de uno de los registros que aparecen en el JSON:

```
{
  "id_analisis": "AN-0001",
  "id_paciente": 22,
  "id_cita": null,
  "fecha_toma": "2026-10-13T12:00:00",
  "tipo_analisis": "Perfil tiroideo",
  "laboratorio": "LabSalud Norte",
  "resultados": [
    { "parametro": "TSH", "valor": 3.5, "unidad": "mUI/L", "rango_referencia": "0.4-4.0" },
    { "parametro": "T4 libre", "valor": 1.6, "unidad": "ng/dL", "rango_referencia": "0.8-1.8" }
  ],
  "updated_at": "2026-10-14T12:00:00"
}
```
Al igual que con la fuente anterior, os muestro una tabla con los distintos campos y que contienen:

| Campo | Tipo | Qué contiene | Ejemplo |
|---|---|---|---|
| `id_analisis` | Texto | Identificador único del análisis, con formato de sistema externo. | `AN-0001` |
| `id_paciente` | Entero | Paciente al que pertenece el análisis. Une con `Pacientes.id_paciente`. | `22` |
| `id_cita` | Entero o `null` | Cita de la que procede el análisis. Es `null` cuando el análisis no sale de una cita. | `19` / `null` |
| `fecha_toma` | Texto (fecha y hora ISO 8601) | Momento en que se extrajo la muestra. | `2026-10-13T12:00:00` |
| `tipo_analisis` | Texto | Categoría del análisis: Hemograma, Bioquímica o Perfil tiroideo. | `Perfil tiroideo` |
| `laboratorio` | Texto | Laboratorio que realizó el análisis y envió el resultado. | `LabSalud Norte` |
| `resultados` | Lista de objetos | Mediciones del análisis. Cada elemento es un parámetro medido. | (ver filas siguientes) |
| `resultados[].parametro` | Texto | Nombre de la magnitud medida. | `TSH` |
| `resultados[].valor` | Número decimal | Valor obtenido en la medición. | `3.5` |
| `resultados[].unidad` | Texto | Unidad en la que se expresa el valor. | `mUI/L` |
| `resultados[].rango_referencia` | Texto | Intervalo considerado normal para ese parámetro. | `0.4-4.0` |
| `updated_at` | Texto (fecha y hora ISO 8601) | Última modificación del registro. Se usa en la carga incremental. | `2026-10-14T12:00:00` |

El archivo JSON se llama `analisis_clinicos.json` y puede encontrarse en este mismo repositorio dentro de la carpeta `Fuente3_AnalisisClinicos`.

### 3.4. Fuente 4: Facturación

La tabla de facturación es sobre la misma base de datos en local que en la fase 1: "HospitalVillaSalud".

El siguiente código muestra la creación de la tabla "Facturas" con sus campos y restricciones.

``` sql
GO 
CREATE TABLE Facturas (
	id_factura INT IDENTITY(1,1) PRIMARY KEY,
	id_paciente INT NOT NULL,
	id_cita	INT NOT NULL,
	fecha_emision DATE NOT NULL,
	base_imponible	DECIMAL(10,2) NOT NULL,
	iva_pct	DECIMAL(4,2) NOT NULL,
	total DECIMAL(10,2) NOT NULL,
	estado_pago	VARCHAR(15) NOT NULL,
	fecha_pago	DATE NULL,
	metodo_pago	VARCHAR(20) NULL,
	updated_at	DATETIME NOT NULL DEFAULT GETDATE()
	CONSTRAINT FK_facturas_pacientes FOREIGN KEY (id_paciente) REFERENCES Pacientes(id_paciente)
);
GO
```

Algunos campos que considero interesante explicar de donde provienen, qué contienen o algún detalle interesante relacionado a las decisiones de diseño. 

- `id_paciente` funciona como una foreing key a la columna "id_paciente" de la tabla Pacientes.

- `id_cita` proviene del csv (fase 2 de este documento). Funcionaría teóricamente como foreign key pero no lo hace al no poder configurarse este tipo de relaciones en un CSV.

- `total` lo guardamos en origen para comprobar en la fase de limpieza de datos si coincide. Si todo es correcto total = base_imponible * (1 + iva_pct / 100)

- `estado_pago` no es un campo que permita texto libre. Hay tres estados permitidos: Pendiente, Pagada, Anulada.

- `fecha_pago` y "metodo_pago" admite nulos mientras el pago esté pendiente.

Una vez generada la estructura de los datos vamos a generar un conjunto de estos con los que poder trabajar en las fases posteriores. Para ello se ha seguido los mismos mecanismos que en con las fuentes anteriores.

## 4. Preparar el entorno en Databricks

Una vez creadas y estudiadas las diversas fuentes de datos, comenzamos a trabajar sobre los datos. Para ello nos dirigimos a Databricks y comenzamos a preparar el entorno. Primero creamos un catalog llamado: `hospital_villa_salud`.

![crear catalog](Imagenes/create_catalog.png)

Dentro de éste creamos los tres schemas indispensables para el modelo medallón: bronze, silver y gold.

![crear schemas](Imagenes/create_shemas.png)

## 5. Capa Bronze

Dentro del schema `bronze` creamos el volume `landing` y creamos los distintos directorios necesarios:

![crear directorios](Imagenes/crear_directorios_volume.png)

Subimos los distintos archivos en las carpetas correspondientes:

![upload json](Imagenes/upload_json.png)

![upload csv](Imagenes/upload_csv.png)

En un primer momento las tablas de `pacientes` y `facturas` debían conectarse de manera dinámica. Me ha dado muchos problemas y por una cuestión de tiempo se me ha hecho imposible solucionarlos adecuadamente. Finalmente se ha optado por descargar el contenido de la base de datos en formato CSV y subirlos manualmente a las carpetas correspondientes del landing, al igual que con las otras dos fuentes de datos. Queda pendiente para, en un futuro, mejorar este punto de cara a tener un buen proyecto para mi portfolio. Adjunto las capturas de los archivos subidos manualmente.

![upload pacientes](Imagenes/upload_pacientes.png)

![upload facturas](Imagenes/upload_facturas.png)

Para esta primera capa únicamente se ha procedido a subir los datos en bruto y cargarlos en las tablas correspondientes sin ninguna modificación. Adjunto captura en la que se puede comprobar que se han creado correctamente:

![tablas bronze](Imagenes/capa_bronze_completada.png)

Dentro de este repositorio, en la carpeta `Notebooks` -> `Bronze` puedes acceder a los distintos notebooks ejecutados en esta capa y su salida.

## 6. Capa Silver

Durante esta capa hacemos la limpieza de datos, los cargamos desde la capa bronze y los transformamos.

### 6.1. Estructura común de los Notebooks

Los 4 notebooks (`01_silver_pacientes`, `02_silver_citas`, `03_silver_analisis` y `04_silver_facturas`) siguen exactamente el mismo flujo en **6 pasos**:

1. **Configuración e inspección:** Se definen las rutas de origen (`bronze`), destino (`silver`) y cuarentena (`silver.*_cuarentena`). Se revisa cuántos registros entran y si hay duplicados.
2. **Creación de tablas (DDL):** Se crean las tablas en Silver con tipos de datos estrictos (`INT`, `DATE`, `TIMESTAMP`, `DECIMAL`), columnas de auditoría (`_silver_processed_at`) y flags de calidad (`dq_*`). En *Análisis* se crean dos tablas: cabecera y detalle de resultados.
3. **Limpieza y reglas de calidad:** Se convierten los textos a sus tipos reales de forma segura (`try_cast`), se limpian espacios y mayúsculas, y se evalúan las reglas de negocio.
4. **Carga incremental y deduplicación (`upsert`):**
  - Los registros con fallos graves se envían a una tabla de **cuarentena**.
  - Si un registro viene repetido, se ordena por fecha de actualización (`updated_at`) y se conserva **solo la versión más reciente**.
  - Se aplica un `MERGE INTO` para insertar registros nuevos o actualizar los existentes.
5. **Cruces entre tablas:** Se verifica que los identificadores existan en otras tablas ya limpias (por ejemplo, que el paciente de una cita exista en `silver.pacientes`).
6. **Comprobaciones finales:** Se ejecutan consultas SQL para confirmar que los conteos cuadran, los duplicados desaparecieron y las anomalías quedaron marcadas.

---

### 6.2. Gestión de Errores: Cuarentena vs. Flags de Calidad

Para no perder información clínica o contable valiosa, los errores se dividen en dos grupos:

#### 6.2.1. Errores críticos (van a Cuarentena)
Son registros inservibles porque no se pueden identificar o situar en el tiempo. Se apartan en `*_cuarentena` con una columna `motivo_rechazo`:
- **Pacientes:** Falta `id_paciente`, `nombre`, `primer_apellido` o la `fecha_nacimiento` es ilegible.
- **Citas:** Falta `id_cita`, `id_paciente`, `fecha_cita` ilegible o `estado_cita` desconocido.
- **Análisis:** Falta `id_analisis`, `id_paciente` o `fecha_toma` ilegible.
- **Facturas:** Falta algún identificador, importe/fecha ilegible o `estado_pago` desconocido.

#### 6.2.2. Errores tolerados (pasan a Silver marcados con `dq_* = false`)
El registro es válido para guardarse, pero tiene algún defecto que conviene filtrar en los informes finales:

- **01_silver_pacientes:**
  - *Limpieza:* Espacios sobrantes en nombres (`"  antonio  "` $\rightarrow$ `"Antonio"`), unificación de nacionalidad (`"espana"` $\rightarrow$ `"Española"`) y limpieza de tarjetas sanitarias.
  - *Marcas de error:* Fechas de alta anteriores al nacimiento (`dq_fecha_alta_coherente`) y tarjetas que no cumplen el formato `SNS` + 10 dígitos (`dq_tarjeta_valida`).
- **02_silver_citas:**
  - *Limpieza:* Si una fecha viene sin hora (`dd-MM-yyyy`), se guarda a las `00:00:00` en lugar de descartarla.
  - *Marcas de error:* Fechas sin hora (`dq_hora_conocida`), citas sin médico o sin motivo, duraciones irreales fuera de 5–240 min (`dq_duracion_valida`) o citas asociadas a pacientes inexistentes (`dq_paciente_existe`).
- **03_silver_analisis:**
  - *Limpieza:* Se separa el listado anidado de pruebas en una tabla hija (`analisis_resultados`), corrigiendo comas decimales (`"0,8"` $\rightarrow$ `0.8`) y estandarizando unidades.
  - *Marcas de error:* Análisis sin resultados, valores fuera de rangos biológicos posibles (`dq_valor_plausible`), discrepancias entre el paciente de la cita y el del análisis (`dq_paciente_coincide_cita`) y aviso clínico si un valor está fuera del rango normal (`fuera_de_rango`).
- **04_silver_facturas:**
  - *Limpieza:* Se recalcula el importe total esperado (`base_imponible * (1 + iva_pct/100)`).
  - *Marcas de error:* Descuadres de más de 1 céntimo entre el total registrado y el calculado (`dq_total_coherente`), IVAs distintos de 0 %, 10 % o 21 %, pagos anteriores a la fecha de emisión, facturas marcadas como *Pagada* sin método/fecha de pago, o citas facturadas dos veces (`dq_cita_duplicada`).

### 6.3. Resultado de las Comprobaciones

#### 6.3.1. Comprobaciones Pacientes

![pacientes](Imagenes/comprobacion_pacientes.png)

#### 6.3.2. Comprobaciones Citas

![citas](Imagenes/comprobacion_citas_1.png)

![citas](Imagenes/comprobacion_citas_2.png)

#### 6.3.3. Comprobaciones Análisis Médicos

![analisis](Imagenes/comprobacion_analisis_1.png)

![analisis](Imagenes/comprobacion_analisis_2.png)

#### 6.3.4. Comprobaciones Facturas

![facturas](Imagenes/comprobacion_facturas_1.png)

![facturas](Imagenes/comprobacion_facturas_2.png)

## 7. Capa Gold

En esta última capa del modelo medallón (`hospital_villa_salud.gold`) transformamos las tablas limpias de Silver en un **modelo dimensional en estrella (Star Schema)** orientado al análisis de negocio y a la visualización en cuadros de mando.

Para mantener el flujo ordenado y modular, el desarrollo se divide en **3 notebooks** dentro de `Notebooks/Gold`:

### 7.1. Notebook `01_gold_dimensiones.ipynb`
Construye las tablas maestras (dimensiones) que aportan contexto descriptivo a los hechos:
- **`dim_calendario`:** Genera un calendario continuo desde `2020-01-01` hasta `2030-12-31` (4.018 días) con año, trimestre, mes, día de la semana e indicador de fin de semana para evitar huecos temporales en los gráficos.
- **`dim_pacientes`:** Carga los 600 pacientes desde `silver.pacientes` mediante carga incremental (`MERGE`), calcula su **edad** y los segmenta por **grupo etario** (*Pediátrico*, *Adulto joven*, *Adulto* y *Senior*), además de resumir su calidad en un flag único (`es_registro_integro`).
- **`dim_personal_medico`:** Extrae el catálogo único de médicos y sus especialidades a partir de `silver.citas`.
- **Gestión de registros desconocidos y claves:** Incluye una fila comodín (`id = -1`) en pacientes y médicos para absorber registros huérfanos o sin asignar sin romper la integridad referencial, y declara las claves primarias (`PRIMARY KEY ... NOT ENFORCED`) en Unity Catalog.

### 7.2. Notebook `02_gold_hechos.ipynb`
Construye las tablas centrales de eventos y métricas (hechos), cruzando las distintas fuentes de Silver con las dimensiones creadas:
- **`fact_citas`:** Almacena las 300 citas médicas vinculadas a fecha, paciente y médico, incorporando contadores numéricos (`1`/`0`) por estado (*realizada*, *cancelada*, *no presentado*) para facilitar el cálculo de tasas en BI.
- **`fact_facturacion`:** Consolida las 204 facturas cruzándolas con `silver.citas` para asignarles especialidad y médico. Utiliza el importe recalculado (`total_neto_corregido`) para corregir descuadres de origen, calcula los días transcurridos hasta el pago y filtra mediante el indicador `es_factura_computable` las facturas anuladas, duplicadas o inconsistentes.
- **`fact_analisis_resultados`:** Une la cabecera y el detalle de analíticas (`silver.analisis` y `silver.analisis_resultados`) a nivel de cada parámetro medido (816 mediciones), conservando los indicadores de validez y resultados `fuera_de_rango`.
- **Relaciones estrella:** Define las claves primarias y foráneas (`FOREIGN KEY ... NOT ENFORCED`) hacia las dimensiones para habilitar el diagrama relacional en Unity Catalog.

![esquema estrella gold](Imagenes/esquema_relationship.png)

### 7.3. Notebook `03_gold_vistas_kpis.ipynb`
Crea 4 vistas SQL agregadas listas para ser consumidas directamente por herramientas de BI o Databricks AI/BI Dashboards sin necesidad de escribir cruces complejos:
- **`vw_kpi_citas_especialidad`:** Resume por mes, especialidad y médico el volumen de citas, la tasa de realización, la tasa de absentismo y la duración media de consulta.
- **`vw_kpi_facturacion_mensual`:** Muestra la evolución mensual de ingresos totales, importes cobrados frente a pendientes, distribución por método de pago y plazo medio de cobro sobre facturas computables.
- **`vw_kpi_analisis_clinicos`:** Agrupa las analíticas por laboratorio, tipo de prueba, parámetro y grupo de edad del paciente, calculando el porcentaje de mediciones fuera de rango.
- **`vw_auditoria_calidad_medallon`:** Ofrece una comparativa ejecutiva entre el total de registros procesados y los registros 100 % válidos en cada entidad del hospital.

### 7.4. Comprobaciones Notebook 1

![notebook1](Imagenes/comprobacion_gold_1.png)

### 7.5. Comprobaciones Notebook 2

![notebook2](Imagenes/comprobacion_gold_2.png)

![notebook2](Imagenes/comprobacion_gold_3.png)

### 7.6. Comprobaciones Notebook 3

![notebook3](Imagenes/comprobacion_gold_4.png)

### 7.7. Explotación Visual (AI/BI Dashboard)

Finalmente, se ha conectado un cuadro de mando en **Databricks AI/BI Dashboards** directamente sobre las vistas de la capa Gold para visualizar los principales indicadores operativos, clínicos y financieros del hospital:

![dashboard calidad e ingresos](Imagenes/dashboard_1.png)

![dashboard evolucion y citas](Imagenes/dashboard_2.png)

Entre los principales hallazgos extraídos del modelo destacan:
- **Calidad del dato:** Más del 92 % de los registros de pacientes, citas y análisis superan todas las reglas de validación, mientras que en facturación se aíslan eficazmente las facturas anuladas, duplicadas o con descuadres contables.
- **Actividad y facturación:** *Cardiología* lidera la facturación total del hospital (3.164,70 €), aunque presenta también la mayor tasa de absentismo en consulta respecto a especialidades como *Medicina General* o *Pediatría*.

