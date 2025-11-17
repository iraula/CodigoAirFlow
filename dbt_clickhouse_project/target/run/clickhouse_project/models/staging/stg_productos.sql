

  create view `default`.`stg_productos__dbt_tmp` 
  
    
    
  as (
    

WITH source AS (
    SELECT
        _airbyte_ab_id,
        _airbyte_emitted_at,
        JSONExtractInt(_airbyte_data, 'IDVega') AS id_vega,
        JSONExtractString(_airbyte_data, 'CodVega') AS cod_vega,
        JSONExtractString(_airbyte_data, 'Producto') AS producto,
        JSONExtractInt(_airbyte_data, 'IDLinea') AS id_linea,
        JSONExtractInt(_airbyte_data, 'IDMarca') AS id_marca,
        JSONExtractInt(_airbyte_data, 'IDProveedor') AS id_proveedor,
        JSONExtractBool(_airbyte_data, 'Activo') AS activo
    FROM `default`.`_airbyte_raw_TestAirradar_producto`
)

SELECT
    id_vega,
    cod_vega,
    trim(producto) AS producto,
    id_linea,
    id_marca,
    id_proveedor,
    activo,
    _airbyte_emitted_at AS fecha_carga
FROM source
    
  )
      
      
                    -- end_of_sql
                    
                    