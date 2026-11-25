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

### Fuente 1: Pacientes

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

### Fuente 2: Citas Médicas

### Fuente 3: Análisis Clínicos

### Fuente 4: Facturación

La tabla de facturación es sobre la misma base de datos en local que en la fase 1: "HospitalVillaSalud".

El siguiente código muestra la creación de la tabla "Pacientes" con sus campos y restricciones.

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

- `fecha_pago` y "método_pago" admite nulos mientras el pago esté pendiente.

Una vez generada la estructura de los datos vamos a generar un conjunto de estos con los que poder trabajar en las fases posteriores:





