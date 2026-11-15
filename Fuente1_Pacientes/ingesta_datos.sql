SET NOCOUNT ON;

WITH numeros AS (
    SELECT TOP (600) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS n
    FROM sys.all_objects a CROSS JOIN sys.all_objects b
)
INSERT INTO Pacientes
    (nombre, primer_apellido, segundo_apellido, fecha_nacimiento,
     nacionalidad, ciudad_residencia, tarjeta_sanitaria, fecha_alta, updated_at)
SELECT
    CASE WHEN r.e1 < 5 THEN UPPER(nom.v)
         WHEN r.e1 < 8 THEN nom.v + ' '
         ELSE nom.v END,
    ap1.v,
    CASE WHEN r.e2 < 10 THEN NULL ELSE ap2.v END,
    DATEADD(DAY, -r.dias_nac, CAST('2024-12-31' AS DATE)),
    nac.v,
    CASE WHEN r.e3 < 3 THEN NULL ELSE ciu.v END,
    'SNS' + RIGHT('0000000000' + CAST(numeros.n AS VARCHAR(10)), 10),
    DATEADD(SECOND, r.seg_alta, CAST('2023-01-01' AS DATETIME)),
    DATEADD(SECOND, r.seg_alta, CAST('2023-01-01' AS DATETIME))   -- en la carga inicial coinciden
FROM numeros
CROSS APPLY (SELECT
        ABS(CHECKSUM(NEWID())) % 100 AS e1,
        ABS(CHECKSUM(NEWID())) % 100 AS e2,
        ABS(CHECKSUM(NEWID())) % 100 AS e3,
        ABS(CHECKSUM(NEWID())) % (365 * 90) AS dias_nac,
        ABS(CHECKSUM(NEWID())) % (910 * 86400) AS seg_alta,
        ABS(CHECKSUM(NEWID())) % 20 + 1 AS i_nom,
        ABS(CHECKSUM(NEWID())) % 15 + 1 AS i_ap1,
        ABS(CHECKSUM(NEWID())) % 15 + 1 AS i_ap2,
        ABS(CHECKSUM(NEWID())) % 16 + 1 AS i_nac,
        ABS(CHECKSUM(NEWID())) % 10 + 1 AS i_ciu) r
CROSS APPLY (SELECT CHOOSE(r.i_nom,'Antonio','José','Manuel','Francisco','David','Javier','Carlos','Miguel',
        'Pablo','Sergio','María','Carmen','Lucía','Laura','Ana','Isabel','Marta','Elena','Paula','Cristina') AS v) nom
CROSS APPLY (SELECT CHOOSE(r.i_ap1,'García','Martínez','López','Sánchez','Pérez','Gómez','Fernández','Ruiz',
        'Díaz','Moreno','Jiménez','Alonso','Romero','Navarro','Torres') AS v) ap1
CROSS APPLY (SELECT CHOOSE(r.i_ap2,'García','Martínez','López','Sánchez','Pérez','Gómez','Fernández','Ruiz',
        'Díaz','Moreno','Jiménez','Alonso','Romero','Navarro','Torres') AS v) ap2
CROSS APPLY (SELECT CHOOSE(r.i_nac,'Española','Española','Española','Española','Española','Española',
        'española','ESPAÑOLA','España','Espanola','Marroquí','Rumana','Ecuatoriana','Colombiana',
        'Británica','Venezolana') AS v) nac
CROSS APPLY (SELECT CHOOSE(r.i_ciu,'Madrid','Toledo','Valmojado','Illescas','Getafe','Alcorcón',
        'Talavera de la Reina','Móstoles','Fuenlabrada','Leganés') AS v) ciu;
