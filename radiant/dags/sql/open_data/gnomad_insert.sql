INSERT OVERWRITE {{ mapping.starrocks_gnomad_joint }}
SELECT
    COALESCE(GET_VARIANT_ID(t.chromosome, t.start, t.reference, t.alternate), v.locus_id) as locus_id,
{% if mapping.iceberg_gnomad_joint_is_contract %}
    t.af_joint AS af,
    t.ac_joint AS ac,
    t.an_joint AS an,
    t.hom_joint AS nhomalt,
    t.grpmax_joint AS grpmax,
    t.af_grpmax_joint AS af_grpmax,
    t.an_grpmax_joint AS an_grpmax,
    t.faf95_max_joint AS faf95_max,
    t.faf95_max_gen_anc_joint AS faf95_max_gen_anc
{% else %}
    t.af,
    t.ac,
    t.an,
    t.nhomalt,
    CAST(NULL AS VARCHAR(32)) AS grpmax,
    CAST(NULL AS DOUBLE) AS af_grpmax,
    CAST(NULL AS BIGINT) AS an_grpmax,
    CAST(NULL AS DOUBLE) AS faf95_max,
    CAST(NULL AS VARCHAR(32)) AS faf95_max_gen_anc
{% endif %}
FROM {{ mapping.iceberg_gnomad_joint }} t
LEFT JOIN {{ mapping.starrocks_variant_lookup }} v ON v.locus_hash = t.locus_hash
