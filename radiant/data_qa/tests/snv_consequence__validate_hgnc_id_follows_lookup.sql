{#
  The stored `hgnc_id` is the one the current `hgnc_gene_lookup` gives, by the ingest rule: the gene
  id first, the symbol (current or previous) as the fallback.

  Every gene join trusts this column. Rows that differ were written under another HGNC release, or
  before the column existed: the re-annotation was skipped, or its gate did not open.

  Returns one row, with the figures, when more than 0.1% of the rows differ. Where the HGNC sources
  are held back the lookup is empty, both sides are null and the test passes.

  A warning for now: the threshold is a first guess, to set from a run on real data.
#}

{{ config(severity='warn') }}

select
    count(*) as consequence_rows,
    sum(case when c.hgnc_id <=> coalesce(by_gene.hgnc_id, by_symbol.hgnc_id) then 0 else 1 end) as stale_rows
from {{ source('radiant', 'snv__consequence') }} c
left join {{ source('radiant', 'hgnc_gene_lookup') }} by_gene
    on by_gene.id_type in ('ensembl', 'entrez')
   and by_gene.id = c.gene_id
left join {{ source('radiant', 'hgnc_gene_lookup') }} by_symbol
    on by_symbol.id_type = 'symbol'
   and by_symbol.id = c.symbol
   and by_symbol.matched_by in ('current', 'previous')
having sum(case when c.hgnc_id <=> coalesce(by_gene.hgnc_id, by_symbol.hgnc_id) then 0 else 1 end)
    > 0.001 * count(*)
