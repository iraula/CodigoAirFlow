{{ config(
    materialized='table'
) }}

SELECT
    id_vega,
    cod_vega,
    linea,
    activo,
    fecha_carga,
    lower(hex(MD5(toString(id_vega)))) AS sk_producto_linea
FROM {{ ref('stg_productos_linea') }}
ORDER BY id_vega