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
    {{ ref('ods_horvat__ny_times') }}