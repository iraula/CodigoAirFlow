{{ config(
    materialized='table'
) }}

SELECT
    s.id_vega,
    s.cod_vega,
    s.producto,
    s.activo,
    l.sk_producto_linea AS sk_linea,
    m.sk_producto_marca AS sk_marca,
    p.sk_producto_proveedor AS sk_proveedor,
    s.fecha_carga,
    lower(hex(MD5(toString(s.id_vega)))) AS sk_producto
FROM {{ ref('stg_productos') }} s
LEFT JOIN {{ ref('dim_productos_linea') }} l ON s.id_linea = l.id_vega
LEFT JOIN {{ ref('dim_productos_marca') }} m ON s.id_marca = m.id_vega
LEFT JOIN {{ ref('dim_productos_proveedor') }} p ON s.id_proveedor = p.id_vega
ORDER BY s.id_vega
