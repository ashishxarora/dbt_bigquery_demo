{{ config(materialized='view') }}

with customers as (
    select
        customer_id,
        first_name,
        last_name,
        email,
        city,
        state,
        signup_date,
        cohort_month,
        acquisition_channel
    from {{ ref('stg_demo_dataset__customers') }}
),

orders as (
    select
        order_id,
        customer_id,
        ordered_at,
        status,
        total_usd
    from {{ ref('stg_demo_dataset__orders') }}
    where status = 'completed'
),

-- Aggregate per-customer order metrics
customer_orders as (
    select
        customer_id,
        min(date(ordered_at)) as first_order_date,
        max(date(ordered_at)) as last_order_date,
        count(order_id) as total_orders,
        coalesce(sum(total_usd), 0) as total_revenue
    from orders
    group by customer_id
),

-- Reference date: latest order date across the entire dataset
order_recency as (
    select
        customer_id,
        first_order_date,
        last_order_date,
        total_orders,
        total_revenue,
        date_diff(
            (select max(date(ordered_at)) from orders),
            last_order_date,
            day
        ) as days_since_last_order
    from customer_orders
),

final as (
    select
        c.customer_id,
        c.first_name,
        c.last_name,
        c.email,
        c.city,
        c.state,
        c.signup_date,
        c.cohort_month,
        c.acquisition_channel,
        r.first_order_date,
        r.last_order_date,
        r.total_orders,
        r.total_revenue,
        r.days_since_last_order,
        case
            when r.total_orders = 0 then 'never_ordered'
            when r.days_since_last_order >= 90 then 'churned'
            when r.days_since_last_order >= 60 then 'at_risk'
            else 'active'
        end as churn_status,
        case
            when r.total_orders = 0 then null
            else format_date('%Y-%m', r.last_order_date)
        end as last_order_month,
        case
            when r.days_since_last_order >= 90 then format_date('%Y-%m', r.last_order_date)
            else null
        end as churned_from_month
    from customers as c
    left join order_recency as r
        on c.customer_id = r.customer_id
)

select * from final
