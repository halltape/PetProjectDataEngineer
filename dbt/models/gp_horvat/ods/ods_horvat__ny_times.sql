select
    url,
    url_hash,
	cast(published_date as date) as published_date,
	section,
	byline,
	type,
	title,
	abstract,
	cast(update_date as date) as update_date
from
    {{ ref('stg_horvat__ny_times') }}