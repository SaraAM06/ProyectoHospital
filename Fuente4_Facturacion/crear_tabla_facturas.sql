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