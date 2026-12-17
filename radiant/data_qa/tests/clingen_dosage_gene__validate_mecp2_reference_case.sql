{#
  Reference case: MECP2 has triplosensitivity 0 as a gene, inside an Xq28 region with triplosensitivity 3.
  A row here means the gene, the region or one of their scores is missing or misread.
#}

select
    'MECP2' as symbol,
    count(*) as n_matching_regions
from {{ source('radiant', 'clingen_dosage_gene') }} g
join {{ source('radiant', 'clingen_dosage_region') }} r
  on r.chromosome = g.chromosome
 and r.start <= g.start
 and r.`end` >= g.`end`
where g.symbol = 'MECP2'
  and g.ts_score = 0
  and r.ts_score = 3
having count(*) = 0
