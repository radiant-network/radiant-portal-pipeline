{#
  hgnc_id must be a well-formed HGNC id (HGNC:NNNN) or null: any other value means the lookup join changed shape.
#}

select
    ncbi_gene_id,
    hgnc_id
from {{ source('radiant', 'clingen_dosage_gene') }}
where hgnc_id is not null
  and hgnc_id not regexp '^HGNC:[0-9]+$'
