select return_id, status, returned_at
from {{ ref('silver_returns') }}
where status is null or status not in ('requested', 'refunded', 'rejected')
   or returned_at is null or returned_at < created_at or returned_at > updated_at
