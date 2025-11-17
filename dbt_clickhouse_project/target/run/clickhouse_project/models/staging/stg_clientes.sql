

  create view `default`.`stg_clientes__dbt_tmp` 
  
    
    
  as (
    

WITH source AS (
    SELECT
        _airbyte_ab_id,
        _airbyte_emitted_at,
        JSONExtractString(_airbyte_data, 'ID') AS id_cliente,
        JSONExtractString(_airbyte_data, 'Nombre') AS nombre,
        JSONExtractString(_airbyte_data, 'Correo') AS correo,
        parseDateTimeBestEffort(JSONExtractString(_airbyte_data, 'FechaCreacion')) AS fecha_creacion,
        parseDateTimeBestEffort(JSONExtractString(_airbyte_data, 'FechaActualizacion')) AS fecha_actualizacion
    FROM `default`.`_airbyte_raw_TestAirClientesPruebaRadar12`
)

SELECT
    toInt32(id_cliente) AS id_cliente,
    trim(nombre) AS nombre,
    lower(correo) AS correo,
    fecha_creacion,
    fecha_actualizacion,
    _airbyte_emitted_at
FROM source
    
  )
      
      
                    -- end_of_sql
                    
                    