with orders as (
    select
        o_orderkey,
        o_custkey,
        o_orderstatus,
        o_totalprice,
        o_orderdate,
        o_orderpriority,
        o_clerk,
        o_shippriority,
        o_comment
    from {{ source('tpch', 'ORDERS') }}
    where o_orderdate >= '1992-01-01'
      and o_orderdate < '1993-01-01'
      and o_orderstatus = 'F'
),

customers as (
    select
        c_custkey,
        c_name,
        c_address,
        c_nationkey,
        c_phone,
        c_acctbal,
        c_mktsegment,
        c_comment
    from {{ source('tpch', 'CUSTOMER') }}
),

joined as (
    select
        -- Order attributes
        orders.o_orderkey,
        orders.o_custkey,
        orders.o_orderstatus,
        orders.o_totalprice,
        orders.o_orderdate,
        orders.o_orderpriority,
        orders.o_clerk,
        orders.o_shippriority,
        orders.o_comment as o_comment,

        -- Customer attributes
        customers.c_custkey,
        customers.c_name,
        customers.c_address,
        customers.c_nationkey,
        customers.c_phone,
        customers.c_acctbal,
        customers.c_mktsegment,
        customers.c_comment as c_comment

    from orders
    inner join customers
        on orders.o_custkey = customers.c_custkey
)

select * from joined
