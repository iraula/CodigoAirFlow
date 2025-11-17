
  
    
    
    
        
         


        insert into `default`.`dim_productos_marca__dbt_backup`
        ("id_vega", "cod_vega", "marca", "activo", "fecha_carga", "sk_producto_marca")

SELECT
    id_vega,
    cod_vega,
    marca,
    activo,
    fecha_carga,
    lower(hex(MD5(toString(id_vega)))) AS sk_producto_marca
FROM `default`.`stg_productos_marca`
ORDER BY id_vega
  