{{ config(materialized='view') }}

with marketing_spend as (
    select
        spend_date,
        channel,
        spend_usd,
        clicks,
        impressions
    from {{ ref('stg_demo_dataset__marketing_spend') }}
),

orders as (
    select
        order_id,
        date(ordered_at) as order_date,
        total_usd,
        attribution_channel
    from {{ ref('stg_demo_dataset__orders') }}
    where status = 'completed'
),

customers as (
    select
        customer_id,
        signup_date,
        acquisition_channel
    from {{ ref('stg_demo_dataset__customers') }}
),

-- Aggregate marketing spend by date and channel
spend_aggregated as (
    select
        spend_date,
        channel,
        sum(spend_usd) as total_spend_usd,
        sum(clicks) as total_clicks,
        sum(impressions) as total_impressions,
        case
            when sum(clicks) > 0 then round(sum(spend_usd) / sum(clicks), 4)
            else null
        end as cpc,
        case
            when sum(impressions) > 0 then round((sum(spend_usd) / sum(impressions)) * 1000, 4)
            else null
        end as cpm
    from marketing_spend
    group by spend_date, channel
),

-- Aggregate attributed revenue by order date and channel
revenue_aggregated as (
    select
        order_date,
        attribution_channel,
        count(distinct order_id) as total_orders,
        coalesce(sum(total_usd), 0) as attributed_revenue_usd
    from orders
    group by order_date, attribution_channel
),

-- New customers acquired per channel per day
new_customers as (
    select
        signup_date,
        acquisition_channel,
        count(distinct customer_id) as new_customers
    from customers
    group by signup_date, acquisition_channel
),

final as (
    select
        s.spend_date,
        s.channel,
        s.total_spend_usd,
        s.total_clicks,
        s.total_impressions,
        s.cpc,
        s.cpm,
        round(
            safe_divide(s.total_clicks, s.total_impressions) * 100,
            4
        ) as click_through_rate_pct,
        coalesce(r.total_orders, 0) as attributed_orders,
        coalesce(r.attributed_revenue_usd, 0) as attributed_revenue_usd,
        coalesce(n.new_customers, 0) as new_customers_acquired,
        case
            when s.total_spend_usd > 0
                then round(coalesce(r.attributed_revenue_usd, 0) / s.total_spend_usd, 2)
            else null
        end as roas
    from spend_aggregated as s
    left join revenue_aggregated as r
        on s.spend_date = r.order_date
        and s.channel = r.attribution_channel
    left join new_customers as n
        on s.spend_date = n.signup_date
        and s.channel = n.acquisition_channel
)

select * from final
order by spend_date, channel
