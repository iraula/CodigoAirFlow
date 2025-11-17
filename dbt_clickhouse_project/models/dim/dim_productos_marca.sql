{{ config(
    materialized='table'
) }}

SELECT
    id_vega,
    cod_vega,
    marca,
    activo,
    fecha_carga,
    lower(hex(MD5(toString(id_vega)))) AS sk_producto_marca
FROM {{ ref('stg_productos_marca') }}
ORDER BY id_vega