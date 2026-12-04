-- Ingest raw places seed
WITH source AS (
    SELECT * 
    FROM {{ ref('TRACT-ZIP_2010') }}
)

SELECT *
FROM source