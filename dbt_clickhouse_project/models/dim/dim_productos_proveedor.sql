{{ config(
    materialized='table'
) }}

SELECT
    id_vega,
    cod_vega,
    proveedor,
    activo,
    fecha_carga,
    lower(hex(MD5(toString(id_vega)))) AS sk_producto_proveedor
FROM {{ ref('stg_productos_proveedor') }}
ORDER BY id_vega