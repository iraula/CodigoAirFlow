
  
    
    
    
        
         


        insert into `default`.`dim_productos_linea__dbt_backup`
        ("id_vega", "cod_vega", "linea", "activo", "fecha_carga", "sk_producto_linea")

SELECT
    id_vega,
    cod_vega,
    linea,
    activo,
    fecha_carga,
    lower(hex(MD5(toString(id_vega)))) AS sk_producto_linea
FROM `default`.`stg_productos_linea`
ORDER BY id_vega
  