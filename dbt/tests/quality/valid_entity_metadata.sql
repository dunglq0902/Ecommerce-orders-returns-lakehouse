{% for entity, key in [
    ('products', 'product_id'), ('orders', 'order_id'),
    ('order_items', 'order_item_id'), ('returns', 'return_id')
] %}
select '{{ entity }}' as entity_type, {{ key }} as entity_id
from {{ ref('silver_' ~ entity) }}
where source_version is null or source_version <= 0
   or source_event_id is null or source_system is distinct from 'synthetic_shop'
   or created_at is null or updated_at is null or ingested_at is null
   or updated_at < created_at
   or (deleted_at is not null and (deleted_at < created_at or deleted_at > updated_at))
{% if not loop.last %}union all{% endif %}
{% endfor %}
