
  
    
    
    
        
         


        insert into `default`.`dim_productos_proveedor__dbt_backup`
        ("id_vega", "cod_vega", "proveedor", "activo", "fecha_carga", "sk_producto_proveedor")

SELECT
    id_vega,
    cod_vega,
    proveedor,
    activo,
    fecha_carga,
    lower(hex(MD5(toString(id_vega)))) AS sk_producto_proveedor
FROM `default`.`stg_productos_proveedor`
ORDER BY id_vega
  