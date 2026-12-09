SELECT *
FROM (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY activity_year
            ORDER BY RAND()
        ) AS random_rank
    FROM {{ ref('mart_post2017_mortgage_app_prob')}}
)
WHERE random_rank <= 100000;