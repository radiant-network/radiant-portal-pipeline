{#
  The import capitalizes name_fr. A name that starts with a lowercase letter has a first letter that the CASE of
  hpo_term_insert.sql does not map.
#}

select
    id,
    name_fr
from {{ source('radiant', 'hpo_term') }}
where name_fr regexp '^\\p{Ll}'
