

SELECT
    id_cliente,
    nombre,
    correo,
    fecha_creacion,
    fecha_actualizacion
FROM `default`.`stg_clientes`


  WHERE fecha_actualizacion > (SELECT MAX(fecha_actualizacion) FROM `default`.`dim_cliente`)
