INSERT OVERWRITE {{ mapping.starrocks_gnomad_constraint }}
SELECT
	t.transcript as transcript_id,
{% if mapping.iceberg_gnomad_constraint_is_contract %}
	-- gnomAD v4.1.2 constraint_metrics (`gnomad_constraint_v1`): `lof` is the high-confidence pLoF category,
	-- the same one v2.1.1 published unprefixed. LOEUF is the upper bound of its o/e confidence interval.
	t.lof_pLI as pli,
	t.lof_oe_ci_upper as loeuf,
	t.cds_length as cds_length,
	t.mis_z_score as mis_z
{% else %}
	-- gnomAD v2.1.1 lof_metrics.by_gene (pre-contract `gnomad_constraint_v_2_1_1`).
	t.pLI as pli,
	t.oe_lof_upper as loeuf,
	CAST(NULL AS BIGINT) as cds_length,
	CAST(NULL AS FLOAT) as mis_z
{% endif %}
FROM {{ mapping.iceberg_gnomad_constraint }} t
