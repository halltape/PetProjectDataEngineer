select
    update_date,
    section,
    count(url) as count_of_articles
from {{ ref('ods_horvat__ny_times') }}
group by update_date, section