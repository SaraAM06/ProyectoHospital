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