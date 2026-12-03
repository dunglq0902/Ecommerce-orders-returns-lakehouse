{% macro v2_silver_fail_on_violation(sql) %}
    {% set result = run_query(sql) %}
    {% if execute and (result.rows | length > 0) %}
        {{ exceptions.raise_compiler_error('V2 Silver quality failed: ' ~ result.rows[0][0]) }}
    {% endif %}
{% endmacro %}

{% macro v2_silver_check_versions(delta, silver, dataset) %}
    {% set validate %}
        with pending as ({{ v2_silver_pending(delta, silver, dataset) }}),
        keys as (
            select distinct dataset_id, entity_type, entity_id from pending
        ), version_chain as (
            select dataset_id, entity_type, entity_id, source_version, payload_json
            from pending
            union all
            select prior.dataset_id, prior.entity_type, prior.entity_id, prior.source_version, prior.payload_json
            from {{ silver }} prior join keys on prior.dataset_id = keys.dataset_id
              and prior.entity_type = keys.entity_type and prior.entity_id = keys.entity_id
        ), attributes as (
            select *,
                json_extract_scalar(payload_json, '$.status') as status,
                json_extract_scalar(payload_json, '$.created_at') as created_at,
                row(
                    json_extract_scalar(payload_json, '$.order_id'),
                    json_extract_scalar(payload_json, '$.product_id'),
                    json_extract_scalar(payload_json, '$.quantity'),
                    json_extract_scalar(payload_json, '$.unit_price_vnd'),
                    json_extract_scalar(payload_json, '$.line_amount_vnd')
                ) as sale
            from version_chain
        ), history as (
            select *,
                lag(source_version) over version_order as previous_version,
                lag(status) over version_order as previous_status,
                lag(created_at) over version_order as previous_created_at,
                lag(sale) over version_order as previous_sale
            from attributes
            window version_order as (partition by dataset_id, entity_type, entity_id order by source_version)
        ), violations as (
            select 'conflicting entity version' as reason from {{ delta }}
            where dataset_id = {{ dataset }}
            group by dataset_id, entity_type, entity_id, source_version
            having count(*) > 1
            union all
            select 'conflicting current entity version' from {{ delta }} incoming
            join {{ silver }} stored on stored.dataset_id = incoming.dataset_id
                and stored.entity_type = incoming.entity_type and stored.entity_id = incoming.entity_id
                and stored.source_version = incoming.source_version
            where incoming.dataset_id = {{ dataset }}
              and row(stored.event_id, stored.payload_hash) is distinct from row(incoming.event_id, incoming.payload_hash)
            union all
            select 'invalid order status transition or creation time'
            from history where entity_type = 'order' and (
                status is null or status not in ('pending', 'completed', 'cancelled') or
                (previous_status in ('completed', 'cancelled') and status is distinct from previous_status) or
                (previous_version is not null and created_at is distinct from previous_created_at)
            )
            union all
            select 'invalid return status transition'
            from history where entity_type = 'return' and (
                status is null or status not in ('requested', 'refunded', 'rejected') or
                (previous_status in ('refunded', 'rejected') and status is distinct from previous_status)
            )
            union all
            select 'changed immutable sale fields'
            from history where entity_type = 'order_item'
              and previous_version is not null and sale is distinct from previous_sale
        )
        select reason from violations limit 1
    {% endset %}
    {% do v2_silver_fail_on_violation(validate) %}
{% endmacro %}

{% macro v2_silver_check_affected(updates, silver, dataset, affected, scoped) %}
    {% set scope_orders %}
        create table if not exists {{ affected }} as
        select entity_id as order_id from {{ updates }} where entity_type = 'order'
        union
        select json_extract_scalar(payload_json, '$.order_id') from {{ updates }}
        where entity_type in ('order_item', 'return')
        union
        select json_extract_scalar(stored.payload_json, '$.order_id') from {{ silver }} stored
        join {{ updates }} incoming on stored.dataset_id = incoming.dataset_id
            and stored.entity_type = incoming.entity_type and stored.entity_id = incoming.entity_id
        where stored.dataset_id = {{ dataset }} and stored.entity_type in ('order_item', 'return')
        union
        select json_extract_scalar(item.payload_json, '$.order_id')
        from {{ silver }} item join {{ updates }} product
          on product.entity_id = json_extract_scalar(item.payload_json, '$.product_id')
        where item.dataset_id = {{ dataset }} and item.entity_type = 'order_item'
            and product.entity_type = 'product' and product.operation = 'DELETE'
        union
        select orders.entity_id from {{ silver }} orders join {{ updates }} customer
          on customer.entity_id = json_extract_scalar(orders.payload_json, '$.customer_id')
        where orders.dataset_id = {{ dataset }} and orders.entity_type = 'order'
            and customer.entity_type = 'customer' and customer.operation = 'DELETE'
    {% endset %}
    {% do run_query(scope_orders) %}
    {% set scope_entities %}
        create table if not exists {{ scoped }} as
        with current_rows as (
            select stored.entity_type, stored.entity_id, stored.payload_json
            from {{ silver }} stored
            where stored.dataset_id = {{ dataset }}
              and not exists (
                  select 1 from {{ updates }} incoming
                  where incoming.entity_type = stored.entity_type and incoming.entity_id = stored.entity_id
              )
            union all
            select entity_type, entity_id, payload_json from {{ updates }}
        ), scope_orders as (
            select * from current_rows where entity_type = 'order'
                and entity_id in (select order_id from {{ affected }})
        ), scope_items as (
            select * from current_rows where entity_type = 'order_item'
                and json_extract_scalar(payload_json, '$.order_id') in (select order_id from {{ affected }})
        )
        select * from scope_orders
        union all select * from scope_items
        union all
        select * from current_rows where entity_type = 'return' and (
            json_extract_scalar(payload_json, '$.order_id') in (select order_id from {{ affected }})
            or json_extract_scalar(payload_json, '$.order_item_id') in (select entity_id from scope_items)
        )
        union all
        select * from current_rows where entity_type = 'customer'
            and entity_id in (select json_extract_scalar(payload_json, '$.customer_id') from scope_orders)
        union all
        select * from current_rows where entity_type = 'product'
            and entity_id in (select json_extract_scalar(payload_json, '$.product_id') from scope_items)
    {% endset %}
    {% do run_query(scope_entities) %}
    {% set validate %}
        with orders as (
            select entity_id as order_id,
                json_extract_scalar(payload_json, '$.customer_id') as customer_id,
                json_extract_scalar(payload_json, '$.status') as status
            from {{ scoped }}
            where entity_type = 'order' and json_extract_scalar(payload_json, '$.deleted_at') is null
        ), items as (
            select entity_id as item_id,
                json_extract_scalar(payload_json, '$.order_id') as order_id,
                json_extract_scalar(payload_json, '$.product_id') as product_id,
                cast(json_extract_scalar(payload_json, '$.quantity') as bigint) as quantity,
                cast(json_extract_scalar(payload_json, '$.unit_price_vnd') as bigint) as unit_price_vnd,
                cast(json_extract_scalar(payload_json, '$.line_amount_vnd') as bigint) as line_amount_vnd
            from {{ scoped }}
            where entity_type = 'order_item' and json_extract_scalar(payload_json, '$.deleted_at') is null
        ), active_returns as (
            select entity_id as return_id,
                json_extract_scalar(payload_json, '$.order_id') as order_id,
                json_extract_scalar(payload_json, '$.order_item_id') as item_id,
                json_extract_scalar(payload_json, '$.status') as status,
                cast(json_extract_scalar(payload_json, '$.return_quantity') as bigint) as quantity,
                cast(json_extract_scalar(payload_json, '$.refund_amount_vnd') as bigint) as refund_amount_vnd
            from {{ scoped }}
            where entity_type = 'return' and json_extract_scalar(payload_json, '$.deleted_at') is null
        ), refund_totals as (
            select item_id, sum(cast(quantity as decimal(38, 0))) as quantity,
                sum(cast(refund_amount_vnd as decimal(38, 0))) as refund_amount_vnd
            from active_returns where status = 'refunded' group by item_id
        ), violations as (
            select 'active order has no active customer or item' as reason
            from orders purchase
            left join {{ scoped }} customer on customer.entity_type = 'customer'
                and customer.entity_id = purchase.customer_id
                and json_extract_scalar(customer.payload_json, '$.deleted_at') is null
            where customer.entity_id is null or not exists (
                select 1 from items where items.order_id = purchase.order_id
            )
            union all
            select 'active item has no active order or product'
            from items sale
            left join orders purchase on purchase.order_id = sale.order_id
            left join {{ scoped }} product on product.entity_type = 'product'
                and product.entity_id = sale.product_id
                and json_extract_scalar(product.payload_json, '$.deleted_at') is null
            where purchase.order_id is null or product.entity_id is null
            union all
            select 'invalid return parent, amount or quantity'
            from active_returns refund
            left join items sale on sale.item_id = refund.item_id
            left join orders purchase on purchase.order_id = refund.order_id
            where sale.order_id is distinct from refund.order_id or purchase.order_id is null
                or (refund.status = 'refunded' and purchase.status <> 'completed')
                or refund.quantity is null or refund.quantity <= 0 or refund.quantity > sale.quantity
                or refund.refund_amount_vnd is null or refund.refund_amount_vnd <= 0
                or cast(refund.refund_amount_vnd as decimal(38, 0))
                    > cast(refund.quantity as decimal(38, 0)) * cast(sale.unit_price_vnd as decimal(38, 0))
            union all
            select 'aggregate refunds exceed sold quantity or amount'
            from refund_totals refund join items sale using (item_id)
            where refund.quantity > sale.quantity or refund.refund_amount_vnd > sale.line_amount_vnd
        )
        select reason from violations limit 1
    {% endset %}
    {% do v2_silver_fail_on_violation(validate) %}
{% endmacro %}
