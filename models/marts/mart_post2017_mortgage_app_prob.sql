{{ config(materialized = 'view')}}

select activity_year,
state_code, 
loan_amount, 
applicant_income, 
interest_rate, 
property_value, 
debt_to_income_ratio,
loan_type,
loan_purpose, 
action_taken, 
primary_denial_reason

from {{ ref('stg_post2017') }}