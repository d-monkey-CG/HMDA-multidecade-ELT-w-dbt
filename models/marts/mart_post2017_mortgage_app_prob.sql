{{ config(materialized = 'table') }}

SELECT
    activity_year,
    state_code,
    loan_amount,
    SAFE_CAST(combined_loan_to_value_ratio AS FLOAT64) AS CLTV,
    ROUND(
        SAFE_DIVIDE(
            SAFE_CAST(loan_amount AS FLOAT64),
            SAFE_CAST(property_value AS FLOAT64)
        ), 2
    ) AS LTV,
    applicant_income,
    interest_rate,
    property_value,
    debt_to_income_ratio,
    loan_type,
    loan_purpose,
    action_taken,
    primary_denial_reason

FROM {{ ref('stg_post2017') }}

WHERE loan_amount <= property_value