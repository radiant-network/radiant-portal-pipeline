{#
  Each criterion must be an ACMG evidence code as the Evidence Repository spells it, with an optional strength
  (PM3_Very Strong, BS2_Stand Alone). A row here is a new spelling, which the ACMG classifier cannot map yet.
#}

select distinct
    code
from {{ source('radiant', 'clingen_variant_classification') }} c,
     unnest(array_filter(
       c.criteria,
       x -> x is null or not regexp(x, '^[PB][A-Z]+[0-9](_(Supporting|Moderate|Strong|Very Strong|Stand Alone))?$')
     )) as t(code)
