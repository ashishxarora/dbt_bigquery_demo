{{ config(materialized='view') }}

with customers as (
    select
        customer_id,
        cohort_month,
        signup_date
    from {{ ref('stg_demo_dataset__customers') }}
),

orders as (
    select
        customer_id,
        date(ordered_at) as order_date,
        status
    from {{ ref('stg_demo_dataset__orders') }}
    where status = 'completed'
),

-- For each customer, determine the month offset between their cohort month and each order
cohort_orders as (
    select
        c.customer_id,
        c.cohort_month,
        o.order_date,
        date_diff(
            o.order_date,
            c.signup_date,
            month
        ) as period_months
    from customers as c
    inner join orders as o
        on c.customer_id = o.customer_id
),

-- Count unique customers per cohort per period
cohort_retention as (
    select
        cohort_month,
        period_months,
        count(distinct customer_id) as active_customers
    from cohort_orders
    where period_months >= 0
    group by cohort_month, period_months
),

-- Total customers in each cohort (denominator)
cohort_sizes as (
    select
        cohort_month,
        count(distinct customer_id) as total_customers
    from customers
    group by cohort_month
),

final as (
    select
        r.cohort_month,
        r.period_months as month_offset,
        date_add(
            parse_date('%Y-%m', r.cohort_month),
            interval r.period_months month
        ) as revenue_month,
        r.active_customers,
        s.total_customers as cohort_size,
        round(
            safe_divide(r.active_customers, s.total_customers) * 100,
            2
        ) as retention_rate_pct
    from cohort_retention as r
    inner join cohort_sizes as s
        on r.cohort_month = s.cohort_month
)

select * from final
order by cohort_month, month_offset
