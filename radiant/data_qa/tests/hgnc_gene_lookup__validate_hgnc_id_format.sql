{#
  hgnc_id must be a well-formed HGNC id (HGNC:NNNN): a bare number or any other value means the lookup
  build or its source tables changed shape.
#}

select
    id_type,
    id,
    hgnc_id
from {{ source('radiant', 'hgnc_gene_lookup') }}
where hgnc_id is not null
  and hgnc_id not regexp '^HGNC:[0-9]+$'
