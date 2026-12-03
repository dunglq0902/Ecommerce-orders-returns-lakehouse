select product_id, list_price_vnd
from {{ ref('silver_products') }}
where list_price_vnd is null or list_price_vnd <= 0
   or product_name is null or category is null
