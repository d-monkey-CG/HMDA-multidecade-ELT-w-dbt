
{{ config(materialized = 'table') }}

SELECT
    activity_year,
    state_code,

    SAFE_CAST(loan_amount AS FLOAT64) AS loan_amount,
    SAFE_CAST(combined_loan_to_value_ratio AS FLOAT64) AS CLTV,

    ROUND(
        SAFE_DIVIDE(
            SAFE_CAST(loan_amount AS FLOAT64),
            SAFE_CAST(property_value AS FLOAT64)
        ), 2
    ) AS LTV,

    SAFE_CAST(applicant_income AS FLOAT64) AS applicant_income,
    SAFE_CAST(interest_rate AS FLOAT64) AS interest_rate,
    SAFE_CAST(property_value AS FLOAT64) AS property_value,
    debt_to_income_ratio,
    loan_type,
    loan_purpose,
    action_taken,
    lien_status,
    primary_denial_reason,

    CASE
        WHEN action_taken IN (
            'Loan originated',
            'Application approved but not accepted'
        ) THEN 1
        WHEN action_taken = 'Application denied' THEN 0
    END AS approved

FROM {{ ref('stg_post2017') }}

WHERE action_taken IN (
    'Loan originated',
    'Application approved but not accepted',
    'Application denied'
)

AND lien_status = 'first lien' AND interest_rate <= 20.01
