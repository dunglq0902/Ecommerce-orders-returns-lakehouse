{% macro v2_gold_entities(silver, dataset) %}
orders as (
    select entity_id as order_id,
        json_extract_scalar(payload_json, '$.status') as status,
        cast(at_timezone(from_iso8601_timestamp_nanos(json_extract_scalar(payload_json, '$.created_at')),
            'Asia/Bangkok') as date) as order_created_date,
        json_extract_scalar(payload_json, '$.deleted_at') is not null as deleted
    from {{ silver }} where dataset_id = {{ dataset }} and entity_type = 'order'
), items as (
    select entity_id as order_item_id,
        json_extract_scalar(payload_json, '$.order_id') as order_id,
        json_extract_scalar(payload_json, '$.product_id') as product_id,
        cast(json_extract_scalar(payload_json, '$.quantity') as bigint) as quantity,
        cast(json_extract_scalar(payload_json, '$.line_amount_vnd') as bigint) as line_amount_vnd,
        json_extract_scalar(payload_json, '$.deleted_at') is not null as deleted
    from {{ silver }} where dataset_id = {{ dataset }} and entity_type = 'order_item'
)
{% endmacro %}

{% macro v2_verify_gold(schema_prefix, run_key, dataset_id) %}
    {% set dataset = v2_dataset(dataset_id) %}
    {% set affected = v2_run_table(schema_prefix, run_key, 'affected_groups') %}
    {% set daily = v2_table(schema_prefix, 'mart_daily_sales') %}
    {% set product = v2_table(schema_prefix, 'mart_product_sales') %}
    {% set audit_sql %}
        with days as (select distinct order_created_date from {{ affected }}), daily as (
            select mart.* from {{ daily }} mart join days on days.order_created_date = mart.order_created_date
            where mart.dataset_id = {{ dataset }}
        ), product as (
            select mart.* from {{ product }} mart join days on days.order_created_date = mart.order_created_date
            where mart.dataset_id = {{ dataset }}
        ), totals as (
            select order_created_date, sum(gross_sales_vnd) as gross_sales_vnd,
                sum(refund_amount_vnd) as refund_amount_vnd, sum(net_sales_vnd) as net_sales_vnd
            from product group by order_created_date
        )
        select 'reconciliation' from daily full join totals on totals.order_created_date = daily.order_created_date
        where (daily.order_created_date is null or daily.gross_sales_vnd <> coalesce(totals.gross_sales_vnd, 0)
            or daily.refund_amount_vnd <> coalesce(totals.refund_amount_vnd, 0)
            or daily.net_sales_vnd <> coalesce(totals.net_sales_vnd, 0))
        union all
        select 'daily' from daily
        where net_sales_vnd <> gross_sales_vnd - refund_amount_vnd or net_sales_vnd < 0 or refund_amount_vnd < 0
            or completed_order_count + cancelled_order_count > created_order_count or returned_order_count > completed_order_count
        union all
        select 'product' from product
        where net_sales_vnd <> gross_sales_vnd - refund_amount_vnd or net_sales_vnd < 0 or refund_amount_vnd < 0
            or returned_order_count > completed_order_count or returned_quantity > sold_quantity
        limit 1
    {% endset %}
    {% set audit = run_query(audit_sql) %}
    {% if execute and audit.rows | length %}
        {{ exceptions.raise_compiler_error('V2 affected Gold quality failure: ' ~ audit.rows[0][0]) }}
    {% endif %}
{% endmacro %}

{% macro v2_gold_group_select(silver, dataset, affected_orders) %}
with {{ v2_gold_entities(silver, dataset) }}
select distinct orders.order_created_date, cast(null as varchar) as product_id
from orders join {{ affected_orders }} affected on affected.order_id = orders.order_id
union
select distinct orders.order_created_date, items.product_id
from orders join {{ affected_orders }} affected on affected.order_id = orders.order_id
join items on items.order_id = orders.order_id
{% endmacro %}

{% macro v2_prepare_gold(schema_prefix, run_key, dataset_id) %}
    {% set dataset = v2_dataset(dataset_id) %}
    {% set silver = v2_table(schema_prefix, 'silver_entities') %}
    {% set delta = v2_run_table(schema_prefix, run_key, 'delta') %}
    {% set affected_orders = v2_run_table(schema_prefix, run_key, 'affected_orders') %}
    {% set before_groups = v2_run_table(schema_prefix, run_key, 'before_groups') %}
    {% set prepare_orders %}
        create table if not exists {{ affected_orders }} as
        with delta as (
            select entity_type, entity_id, payload_json from {{ delta }} where dataset_id = {{ dataset }}
        ), touched_products as (
            select entity_id from delta where entity_type = 'product'
        ), before_changes as (
            select current.payload_json
            from {{ silver }} current
            join (select distinct entity_type, entity_id from delta) changed
              on changed.entity_type = current.entity_type and changed.entity_id = current.entity_id
            where current.dataset_id = {{ dataset }} and current.entity_type in ('order_item', 'return')
        )
        select entity_id as order_id from delta where entity_type = 'order'
        union
        select json_extract_scalar(payload_json, '$.order_id') from delta where entity_type in ('order_item', 'return')
        union
        select json_extract_scalar(payload_json, '$.order_id') from before_changes
        union
        select json_extract_scalar(item.payload_json, '$.order_id')
        from {{ silver }} item join touched_products product
          on product.entity_id = json_extract_scalar(item.payload_json, '$.product_id')
        where item.dataset_id = {{ dataset }} and item.entity_type = 'order_item'
    {% endset %}
    {% do run_query(prepare_orders) %}
    {% set prepare_groups %}
        create table if not exists {{ before_groups }} as
        {{ v2_gold_group_select(silver, dataset, affected_orders) }}
    {% endset %}
    {% do run_query(prepare_groups) %}
{% endmacro %}

{% macro v2_gold_finance(silver, dataset, groups) %}
{{ v2_gold_entities(silver, dataset) }}, active_orders as (
    select orders.* from orders
    join (select distinct order_created_date from {{ groups }}) affected
      on affected.order_created_date = orders.order_created_date
    where not deleted
), completed_lines as (
    select active_orders.order_created_date, items.order_id, items.order_item_id, items.product_id,
        items.quantity, items.line_amount_vnd
    from items join active_orders on active_orders.order_id = items.order_id
    where active_orders.status = 'completed' and not items.deleted
), refunded as (
    select line.order_item_id,
        sum(cast(json_extract_scalar(event.payload_json, '$.return_quantity') as bigint)) as return_quantity,
        sum(cast(json_extract_scalar(event.payload_json, '$.refund_amount_vnd') as bigint)) as refund_amount_vnd
    from {{ silver }} event join completed_lines line
      on line.order_item_id = json_extract_scalar(event.payload_json, '$.order_item_id')
    where event.dataset_id = {{ dataset }} and event.entity_type = 'return'
      and json_extract_scalar(event.payload_json, '$.status') = 'refunded'
      and json_extract_scalar(event.payload_json, '$.deleted_at') is null
    group by line.order_item_id
), finance as (
    select line.*, coalesce(refunded.return_quantity, cast(0 as bigint)) as returned_quantity,
        coalesce(refunded.refund_amount_vnd, cast(0 as bigint)) as refund_amount_vnd
    from completed_lines line left join refunded on refunded.order_item_id = line.order_item_id
)
{% endmacro %}

{% macro v2_gold_merge(target_table, dataset, groups, result_sql, columns, is_product) %}
    {% set select_keys = 'order_created_date, product_id' if is_product else 'order_created_date' %}
    {% set merge_sql %}
        merge into {{ target_table }} target
        using (
            with results as ({{ result_sql }})
            select {{ dataset }} as dataset_id, keys.order_created_date,
                {% if is_product %} keys.product_id, {% endif %}
                results.order_created_date is null as erase_row,
                {% for col in columns %} results.{{ col }}{{ ',' if not loop.last }} {% endfor %}
            from (select distinct {{ select_keys }} from {{ groups }}
                  where product_id is {{ 'not ' if is_product }}null) keys
            left join results on results.order_created_date = keys.order_created_date
                {% if is_product %} and results.product_id = keys.product_id {% endif %}
        ) source on target.dataset_id = source.dataset_id and target.order_created_date = source.order_created_date
            {% if is_product %} and target.product_id = source.product_id {% endif %}
        when matched and source.erase_row then delete
        when matched then update set
            {% for col in columns %} {{ col }} = source.{{ col }}{{ ',' if not loop.last }} {% endfor %}
        when not matched and not source.erase_row then insert (dataset_id, {{ select_keys }}, {{ columns | join(', ') }})
            values (source.dataset_id, source.order_created_date,
                {% if is_product %} source.product_id, {% endif %}
                {% for col in columns %} source.{{ col }}{{ ',' if not loop.last }} {% endfor %})
    {% endset %}
    {% do run_query(merge_sql) %}
{% endmacro %}

{% macro v2_apply_gold(schema_prefix, run_key, dataset_id) %}
    {% set dataset = v2_dataset(dataset_id) %}
    {% set silver = v2_table(schema_prefix, 'silver_entities') %}
    {% set affected_orders = v2_run_table(schema_prefix, run_key, 'affected_orders') %}
    {% set before_groups = v2_run_table(schema_prefix, run_key, 'before_groups') %}
    {% set after_groups = v2_run_table(schema_prefix, run_key, 'affected_groups') %}
    {% set daily = v2_table(schema_prefix, 'mart_daily_sales') %}
    {% set product = v2_table(schema_prefix, 'mart_product_sales') %}
    {% set gold_groups %}
        create table if not exists {{ after_groups }} as
        with current_groups as ({{ v2_gold_group_select(silver, dataset, affected_orders) }})
        select order_created_date, product_id from current_groups
        union select order_created_date, product_id from {{ before_groups }}
    {% endset %}
    {% do run_query(gold_groups) %}

    {% set daily_ddl %}
        create table if not exists {{ daily }} (
            dataset_id varchar not null, order_created_date date not null,
            created_order_count bigint not null, completed_order_count bigint not null, cancelled_order_count bigint not null,
            returned_order_count bigint not null, gross_sales_vnd bigint not null, refund_amount_vnd bigint not null,
            net_sales_vnd bigint not null, cancelled_order_rate double, returned_order_rate double
        ) with (format = 'PARQUET', format_version = 2)
    {% endset %}
    {% set product_ddl %}
        create table if not exists {{ product }} (
            dataset_id varchar not null, order_created_date date not null, product_id varchar not null, category varchar not null,
            completed_order_count bigint not null, returned_order_count bigint not null, sold_quantity bigint not null,
            returned_quantity bigint not null, gross_sales_vnd bigint not null, refund_amount_vnd bigint not null,
            net_sales_vnd bigint not null, returned_order_rate double
        ) with (format = 'PARQUET', format_version = 2)
    {% endset %}
    {% do run_query(daily_ddl) %}
    {% do run_query(product_ddl) %}

    {% set daily_rows %}
        with {{ v2_gold_finance(silver, dataset, after_groups) }}, order_counts as (
            select order_created_date, count(*) as created_order_count,
                count_if(status = 'completed') as completed_order_count, count_if(status = 'cancelled') as cancelled_order_count
            from active_orders group by order_created_date
        ), totals as (
            select order_created_date, count(distinct if(returned_quantity > 0, order_id)) as returned_order_count,
                sum(line_amount_vnd) as gross_sales_vnd, sum(refund_amount_vnd) as refund_amount_vnd
            from finance group by order_created_date
        )
        select counts.*, coalesce(totals.returned_order_count, 0) as returned_order_count,
            coalesce(totals.gross_sales_vnd, 0) as gross_sales_vnd, coalesce(totals.refund_amount_vnd, 0) as refund_amount_vnd,
            coalesce(totals.gross_sales_vnd - totals.refund_amount_vnd, 0) as net_sales_vnd,
            cast(counts.cancelled_order_count as double) / nullif(counts.created_order_count, 0) as cancelled_order_rate,
            cast(coalesce(totals.returned_order_count, 0) as double) / nullif(counts.completed_order_count, 0) as returned_order_rate
        from order_counts counts left join totals on totals.order_created_date = counts.order_created_date
    {% endset %}
    {% set product_rows %}
        with {{ v2_gold_finance(silver, dataset, after_groups) }}
        select line.order_created_date, line.product_id,
            max(json_extract_scalar(product.payload_json, '$.category')) as category,
            count(distinct line.order_id) as completed_order_count,
            count(distinct if(line.returned_quantity > 0, line.order_id)) as returned_order_count,
            sum(line.quantity) as sold_quantity, sum(line.returned_quantity) as returned_quantity,
            sum(line.line_amount_vnd) as gross_sales_vnd, sum(line.refund_amount_vnd) as refund_amount_vnd,
            sum(line.line_amount_vnd) - sum(line.refund_amount_vnd) as net_sales_vnd,
            cast(count(distinct if(line.returned_quantity > 0, line.order_id)) as double) / count(distinct line.order_id) as returned_order_rate
        from finance line join {{ silver }} product
          on product.dataset_id = {{ dataset }} and product.entity_type = 'product' and product.entity_id = line.product_id
        join (select order_created_date, product_id from {{ after_groups }} where product_id is not null) affected
          on affected.order_created_date = line.order_created_date and affected.product_id = line.product_id
        group by line.order_created_date, line.product_id
    {% endset %}
    {% do v2_gold_merge(daily, dataset, after_groups, daily_rows, [
        'created_order_count', 'completed_order_count', 'cancelled_order_count', 'returned_order_count',
        'gross_sales_vnd', 'refund_amount_vnd', 'net_sales_vnd', 'cancelled_order_rate', 'returned_order_rate'
    ], false) %}
    {% do v2_gold_merge(product, dataset, after_groups, product_rows, [
        'category', 'completed_order_count', 'returned_order_count', 'sold_quantity', 'returned_quantity',
        'gross_sales_vnd', 'refund_amount_vnd', 'net_sales_vnd', 'returned_order_rate'
    ], true) %}
{% endmacro %}
