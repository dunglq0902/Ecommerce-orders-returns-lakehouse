select batch_id, source_row, count(*) as occurrences
from {{ source('bronze', 'events') }}
group by batch_id, source_row
having count(*) > 1
