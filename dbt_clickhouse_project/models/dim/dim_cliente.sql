{{ config(
    materialized='incremental',
    unique_key='id_cliente'
) }}

SELECT
    id_cliente,
    nombre,
    correo,
    fecha_creacion,
    fecha_actualizacion
FROM {{ ref('stg_clientes') }}

{% if is_incremental() %}
  WHERE fecha_actualizacion > (SELECT MAX(fecha_actualizacion) FROM {{ this }})
{% endif %}
