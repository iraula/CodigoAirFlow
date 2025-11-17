{{ config(
    materialized='view'
) }}

WITH source AS (
    SELECT
        _airbyte_ab_id,
        _airbyte_emitted_at,
        JSONExtractInt(_airbyte_data, 'IDVega') AS id_vega,
        JSONExtractString(_airbyte_data, 'CodVega') AS cod_vega,
        JSONExtractString(_airbyte_data, 'Marca') AS marca,
        JSONExtractBool(_airbyte_data, 'Activo') AS activo
    FROM {{ source('default', '_airbyte_raw_TestAirradar_producto_marca') }}
)

SELECT
    id_vega,
    cod_vega,
    trim(marca) AS marca,
    activo,
    _airbyte_emitted_at AS fecha_carga
FROM source
