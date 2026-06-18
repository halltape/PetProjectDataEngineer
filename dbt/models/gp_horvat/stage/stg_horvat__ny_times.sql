select
    url,
    url_hash,
	published_date,
	section,
	byline,
	type,
	title,
	abstract,
	update_date
from 
    {{ source('horvat__raw_data', 'ny_times_articles') }}
{% if is_incremental() %}
WHERE 
    update_date::date > (SELECT MAX(update_date::date) FROM {{ this }})
{% endif %}