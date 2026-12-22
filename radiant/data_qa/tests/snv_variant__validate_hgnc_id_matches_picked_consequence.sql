{#
  A variant and its picked consequence name the same gene.

  The variant row carries no gene id: its `hgnc_id` comes from the symbol alone, where the consequence
  reads the gene id first. The two can differ on a symbol HGNC does not know, or knows as another
  gene. The variant then reads the OMIM inheritance of the wrong gene, or none.

  The picked consequence is the row of the variant's (locus, symbol, transcript). Returns one row,
  with the figures, when more than 0.5% of the variants differ.

  A warning for now: the threshold is a first guess, to set from a run on real data.
#}

{{ config(severity='warn') }}

select
    count(*) as variants,
    sum(case when v.hgnc_id <=> c.hgnc_id then 0 else 1 end) as mismatched_variants
from {{ source('tenant_db', 'snv__variant') }} v
join {{ source('radiant', 'snv__consequence') }} c
    on c.locus_id = v.locus_id
   and c.symbol = v.symbol
   and c.transcript_id = v.transcript_id
having sum(case when v.hgnc_id <=> c.hgnc_id then 0 else 1 end) > 0.005 * count(*)
