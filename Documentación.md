# Proyecto DP-750 - Integración, transformación y procesamiento incremental de datos sanitarios

**Alumno/a:** Sara Antón Madero

## Explicación general del proyecto

Partimos de la base de un hospital privado ficticio: "Hospital Villa Salud". Tiene cuatro fuentes distintas de datos:

- Fuente 1: Pacientes (base de datos SQL en local)

- Fuente 2: Citas Médicas (formato CSV)

- Fuente 3: Análisis Clínicos (formato JSON)

- Fuente 4: Facturación (base de datos SQL en local)

El objetivo de este proyecto es unificar los datos de las distintas fuentes, limpiar esos datos mediante cargas de trabajo incrementales (modelo medallón) y proporcionar al hospital un conjunto de datos fiable, integrado y estructurado que sirva como base para la realización de análisis de negocio.

## Tecnologías utilizadas durante el desarrollo



## Preparación de las Fuentes de Datos

### Fase 1: Pacientes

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

### Fase 2: Citas Médicas




