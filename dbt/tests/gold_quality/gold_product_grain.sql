select order_created_date, product_id, count(*) as occurrences
from {{ ref('gold_product_sales') }}
group by order_created_date, product_id
having count(*) <> 1
