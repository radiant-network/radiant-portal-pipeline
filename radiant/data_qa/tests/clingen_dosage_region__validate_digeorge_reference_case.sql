{#
  Reference case: the 22q11.2 DiGeorge region (ISCA-37446, "22q11.2 recurrent (DGS) region") has
  haploinsufficiency 3. A row here means the region or its score is missing or misread.
#}

select
    'ISCA-37446' as isca_id,
    count(*) as n_matching_regions
from {{ source('radiant', 'clingen_dosage_region') }}
where isca_id = 'ISCA-37446'
  and name like '22q11.2%'
  and hi_score = 3
having count(*) = 0
