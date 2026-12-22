{#
  Report only (warning): the VEP gene ids of the consequences that hgnc_gene_lookup does not resolve, one row
  per id with its consequence count.

  The lookup holds no row for an id that no HGNC gene carries, and none either for an id that several genes
  claim: both read as "unknown" here, on purpose, since a consequence gets no `hgnc_id` from its id in both
  cases and falls back on its symbol. A jump of this count after an HGNC or a VEP cache release is the signal.
#}

{{ config(severity='warn') }}

select
    c.gene_id,
    c.n_consequences
from (
    select gene_id, count(*) as n_consequences
    from {{ source('radiant', 'snv__consequence') }}
    where gene_id is not null
    group by gene_id
) c
left join {{ source('radiant', 'hgnc_gene_lookup') }} l
    on l.id_type in ('ensembl', 'entrez')
   and l.id = c.gene_id
where l.id is null
