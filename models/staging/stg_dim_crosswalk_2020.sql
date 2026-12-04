-- Ingest raw places seed
WITH source AS (
    SELECT * 
    FROM {{ ref('TRACT-ZIP_2020') }}
)

SELECT *
FROM source