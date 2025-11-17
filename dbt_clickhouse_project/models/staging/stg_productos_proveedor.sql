{{ config(
    materialized='view'
) }}

WITH source AS (
    SELECT
        _airbyte_ab_id,
        _airbyte_emitted_at,
        JSONExtractInt(_airbyte_data, 'IDVega') AS id_vega,
        JSONExtractString(_airbyte_data, 'CodVega') AS cod_vega,
        JSONExtractString(_airbyte_data, 'Proveedor') AS proveedor,
        JSONExtractBool(_airbyte_data, 'Activo') AS activo
    FROM {{ source('default', '_airbyte_raw_TestAirradar_producto_proveedor') }}
)

SELECT
    id_vega,
    cod_vega,
    trim(proveedor) AS proveedor,
    activo,
    _airbyte_emitted_at AS fecha_carga
FROM source
