select
    update_date,
    byline,
    count(url) as count_of_articles
from {{ ref('ods_horvat__ny_times') }}
group by update_date, byline