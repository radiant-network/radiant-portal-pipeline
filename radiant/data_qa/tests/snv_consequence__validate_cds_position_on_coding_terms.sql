{#
  RAD-71 — a consequence with a coding term has a CDS position.

  `cds_start` and `cds_end` are copied from VEP's `CDS_position`. An indel partly outside the CDS keeps one end
  only (`?-125`), so the rule is that at least one of the two is set. `coding_sequence_variant` is left out:
  VEP falls back to it, with no `CDS_position`, when it cannot place the variant in the CDS (e.g. a RefSeq
  exon boundary that differs from the genome). So is an indel that spans an exon boundary (`intron_variant`,
  `splice_*`): VEP writes no `CDS_position` for it.

  A failure means the CSQ lookup lost `CDS_position`, or the rows were imported before the columns existed and
  need a re-import.
#}

select
    locus_id,
    symbol,
    transcript_id,
    consequences
from {{ source('radiant', 'snv__consequence') }}
where cds_start is null
  and cds_end is null
  and arrays_overlap(consequences, [
      'missense_variant', 'synonymous_variant', 'stop_gained', 'stop_lost', 'stop_retained_variant',
      'start_lost', 'start_retained_variant', 'frameshift_variant', 'inframe_insertion', 'inframe_deletion',
      'protein_altering_variant', 'incomplete_terminal_codon_variant'
  ])
  and not arrays_overlap(consequences, [
      'intron_variant', 'splice_acceptor_variant', 'splice_donor_variant'
  ])
