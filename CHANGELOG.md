# Changelog

## [2.0.0](https://github.com/radiant-network/radiant-portal-pipeline/compare/v1.4.0...v2.0.0) (2026-12-30)


### ⚠ BREAKING CHANGES

* **etl:** RAD-521 drop the case project from the etl ([#422](https://github.com/radiant-network/radiant-portal-pipeline/issues/422))
* **etl:** RAD-637 read the patient sex from the person table ([#416](https://github.com/radiant-network/radiant-portal-pipeline/issues/416))
* **etl:** RAD-618 remove the gnomad version from the starrocks names ([#398](https://github.com/radiant-network/radiant-portal-pipeline/issues/398))

### Features

* **etl:** RAD-521 drop the case project from the etl ([#422](https://github.com/radiant-network/radiant-portal-pipeline/issues/422)) ([7edf9ff](https://github.com/radiant-network/radiant-portal-pipeline/commit/7edf9ff9acd5ac12e99ed5ad4e76d85183bb56b5))
* **etl:** RAD-549 load the ucsc simple repeats into starrocks ([#423](https://github.com/radiant-network/radiant-portal-pipeline/issues/423)) ([ca03b6b](https://github.com/radiant-network/radiant-portal-pipeline/commit/ca03b6bd1debb1305146253922d540e81cd8efa3))
* **etl:** RAD-581 add hgnc id to the reference tables ([#421](https://github.com/radiant-network/radiant-portal-pipeline/issues/421)) ([46334ce](https://github.com/radiant-network/radiant-portal-pipeline/commit/46334cedfb7bdb51bc46c09cf100da20ce55e5f2))
* **etl:** RAD-581 join the snv genes on hgnc id ([#426](https://github.com/radiant-network/radiant-portal-pipeline/issues/426)) ([8e62577](https://github.com/radiant-network/radiant-portal-pipeline/commit/8e625774f415f3b6bed9b122e2cc590cf32df9f3))
* **etl:** RAD-581 store the vep gene id on snv consequences ([#417](https://github.com/radiant-network/radiant-portal-pipeline/issues/417)) ([fc6953a](https://github.com/radiant-network/radiant-portal-pipeline/commit/fc6953afa1125c2ce640c3458cebf7246f5ef83a))
* **etl:** RAD-584 build the hgnc gene lookup in import open data ([#408](https://github.com/radiant-network/radiant-portal-pipeline/issues/408)) ([01ef6f0](https://github.com/radiant-network/radiant-portal-pipeline/commit/01ef6f09dbf40cc9ceb6fa108dd98e4d53d7a6f2))
* **etl:** RAD-585 load the clingen dosage gene and region lists ([#419](https://github.com/radiant-network/radiant-portal-pipeline/issues/419)) ([dc9b99e](https://github.com/radiant-network/radiant-portal-pipeline/commit/dc9b99e42e2151df0542921061ea0de3c2e12e6c))
* **etl:** RAD-618 remove the gnomad version from the starrocks names ([#398](https://github.com/radiant-network/radiant-portal-pipeline/issues/398)) ([da3f19f](https://github.com/radiant-network/radiant-portal-pipeline/commit/da3f19f5c40acb5b870ea9317c7315788ab743d1))
* **etl:** RAD-637 read the patient sex from the person table ([#416](https://github.com/radiant-network/radiant-portal-pipeline/issues/416)) ([a79b817](https://github.com/radiant-network/radiant-portal-pipeline/commit/a79b817c0498ce799c87d51dd6d7b528214aabf3))
* **open-data:** RAD-545 load the gnomad grpmax and faf95 max into starrocks ([#403](https://github.com/radiant-network/radiant-portal-pipeline/issues/403)) ([d160ec2](https://github.com/radiant-network/radiant-portal-pipeline/commit/d160ec2a5741d534d70b936035f483c337e6b5f2))
* **qc:** RAD-530 load the per-sample qc metrics json into starrocks ([#400](https://github.com/radiant-network/radiant-portal-pipeline/issues/400)) ([3dcebaf](https://github.com/radiant-network/radiant-portal-pipeline/commit/3dcebaf019019ef8a272b9df3619f7cab052a89c))
* RAD-581 add hgnc id to the cnv occurrences and data qa reports ([#427](https://github.com/radiant-network/radiant-portal-pipeline/issues/427)) ([afb39a4](https://github.com/radiant-network/radiant-portal-pipeline/commit/afb39a4928e0633022db7ee32eb335d501498372))
* RAD-665 load the english and french hpo term names into starrocks ([#424](https://github.com/radiant-network/radiant-portal-pipeline/issues/424)) ([c3c3d1d](https://github.com/radiant-network/radiant-portal-pipeline/commit/c3c3d1ddec24deed406c74c2bd344beafb971cc6))
* RAD-710 update Nextflow snv-post-processing ([#429](https://github.com/radiant-network/radiant-portal-pipeline/issues/429)) ([b0c358f](https://github.com/radiant-network/radiant-portal-pipeline/commit/b0c358fa778d77e7caf70fea160af030b0247979))
* RAD-718 load mondo term parents and alternate ids into starrocks ([#432](https://github.com/radiant-network/radiant-portal-pipeline/issues/432)) ([35c9ee7](https://github.com/radiant-network/radiant-portal-pipeline/commit/35c9ee7de1b1be14230bee911970579a6e93241a))


### Bug Fixes

* **data_qa:** RAD-654 skip boundary-spanning indels in the cds position test ([#412](https://github.com/radiant-network/radiant-portal-pipeline/issues/412)) ([9c1be15](https://github.com/radiant-network/radiant-portal-pipeline/commit/9c1be1539452943e61e23e96ebd702a410f6d686))
* **etl:** RAD-231 run one qc case at a time when cases share an aliquot ([#435](https://github.com/radiant-network/radiant-portal-pipeline/issues/435)) ([fee21d0](https://github.com/radiant-network/radiant-portal-pipeline/commit/fee21d029c2d52792050d617d1a6675bc8775b00))
* **etl:** RAD-642 take the germline snv filter from each sample ft ([#411](https://github.com/radiant-network/radiant-portal-pipeline/issues/411)) ([f5eec62](https://github.com/radiant-network/radiant-portal-pipeline/commit/f5eec62f7fe932c7845a697f4aa4bedabd5559e8))
* **etl:** RAD-652 drop the gnomad legacy view ([#414](https://github.com/radiant-network/radiant-portal-pipeline/issues/414)) ([fb5bd55](https://github.com/radiant-network/radiant-portal-pipeline/commit/fb5bd55c85ea3c47ebd496e350ca2b2af8c85868))
* **etl:** RAD-670 keep a depth or allele ratio of 0 instead of null ([#420](https://github.com/radiant-network/radiant-portal-pipeline/issues/420)) ([e27c8ee](https://github.com/radiant-network/radiant-portal-pipeline/commit/e27c8ee674eaaefeed9481d10d18bfa97c8e49b5))
* **qc:** RAD-667 accept the older dragen qc metric names ([#418](https://github.com/radiant-network/radiant-portal-pipeline/issues/418)) ([755fd6b](https://github.com/radiant-network/radiant-portal-pipeline/commit/755fd6b894a61af147bca03cff2107bcc8550b2c))

## [1.4.0](https://github.com/radiant-network/radiant-portal-pipeline/compare/v1.3.0...v1.4.0) (2026-12-10)


### Features

* **clinical:** RAD-489 use the english and french panel and catalog name columns ([#389](https://github.com/radiant-network/radiant-portal-pipeline/issues/389)) ([c618906](https://github.com/radiant-network/radiant-portal-pipeline/commit/c618906e805a4d6b77a8e56f15a09abafaa06a83))
* **nextflow:** RAD-632 run snv-post-processing 3c8a4c8 with bcftools merge genotyping ([#406](https://github.com/radiant-network/radiant-portal-pipeline/issues/406)) ([999237a](https://github.com/radiant-network/radiant-portal-pipeline/commit/999237aae41af084c1084e4619c393f663301a57))
* **nextflow:** RAD-632 run snv-post-processing 99f5b26 to annotate with vep-rs ([#407](https://github.com/radiant-network/radiant-portal-pipeline/issues/407)) ([f3b61e2](https://github.com/radiant-network/radiant-portal-pipeline/commit/f3b61e2d0655958fd84899de10a2476414dc5ec3))
* **open-data:** RAD-544 load bayesdel cds length and missense z into starrocks ([#397](https://github.com/radiant-network/radiant-portal-pipeline/issues/397)) ([43a33ff](https://github.com/radiant-network/radiant-portal-pipeline/commit/43a33ff1502508bd797c31a95bc12d2d1bc8b109))
* RAD-574 load hpo term parents and alternate ids into starrocks ([#404](https://github.com/radiant-network/radiant-portal-pipeline/issues/404)) ([1d3c07e](https://github.com/radiant-network/radiant-portal-pipeline/commit/1d3c07e7fc575196fed3058f1c4828aca5ee46d1))
* **snv:** RAD-427 keep germline calls with 2 alt reads and depth 6 like slivar hq1 ([#402](https://github.com/radiant-network/radiant-portal-pipeline/issues/402)) ([0183f1b](https://github.com/radiant-network/radiant-portal-pipeline/commit/0183f1b04032c13fa43fd706dd408ddf66345d43))
* **toolbox:** RAD-516 run convert-panel-filters from the toolbox dag ([#395](https://github.com/radiant-network/radiant-portal-pipeline/issues/395)) ([ea01aba](https://github.com/radiant-network/radiant-portal-pipeline/commit/ea01aba99d20b4acc7872c312ae8506920945559))


### Bug Fixes

* **case-release:** RAD-419 retry the case group creation ([#396](https://github.com/radiant-network/radiant-portal-pipeline/issues/396)) ([5035dd5](https://github.com/radiant-network/radiant-portal-pipeline/commit/5035dd5da1e8a0a0d186bbd831b5c4b7b3695786))
* **vcf:** RAD-411 keep the decimals of qual ([#399](https://github.com/radiant-network/radiant-portal-pipeline/issues/399)) ([e8f1107](https://github.com/radiant-network/radiant-portal-pipeline/commit/e8f1107b0441cde0aa44df459856e677f2bd7618))
* **vcf:** RAD-417 decode the vep escapes of hgvsp and hgvsc ([#401](https://github.com/radiant-network/radiant-portal-pipeline/issues/401)) ([cec3a4d](https://github.com/radiant-network/radiant-portal-pipeline/commit/cec3a4d893d21d9e3bbdfc984460b2177a7b2761))
* **vcf:** RAD-634 keep a germline gq of 0 ([#409](https://github.com/radiant-network/radiant-portal-pipeline/issues/409)) ([9f866bf](https://github.com/radiant-network/radiant-portal-pipeline/commit/9f866bf4a755d23cf8a2e50899414ff246aae931))

## [1.3.0](https://github.com/radiant-network/radiant-portal-pipeline/compare/v1.2.0...v1.3.0) (2026-12-03)


### Features

* RAD-272 read the somatic CNV on the tumor-only alignment task ([#374](https://github.com/radiant-network/radiant-portal-pipeline/issues/374)) ([595659e](https://github.com/radiant-network/radiant-portal-pipeline/commit/595659e5a5922ca1a175258b5c269dffa5a1dca5))
* RAD-288 each pipeline decides and moves its cases and the import hands them to a case evaluation dag ([#382](https://github.com/radiant-network/radiant-portal-pipeline/issues/382)) ([f280f4b](https://github.com/radiant-network/radiant-portal-pipeline/commit/f280f4b530cc22090bdc52fb1f1ca69f899f02e4))
* RAD-288 germline SNV runs the cases the scheduler decided, a missing parent no longer blocks ([#362](https://github.com/radiant-network/radiant-portal-pipeline/issues/362)) ([26910c4](https://github.com/radiant-network/radiant-portal-pipeline/commit/26910c4dc584cea0009edc95fd2779a7c83709e3))
* RAD-288 the case scheduler journals its germline CNV decisions and the CNV post-processing runs the cases it decided ([#372](https://github.com/radiant-network/radiant-portal-pipeline/issues/372)) ([cfab51a](https://github.com/radiant-network/radiant-portal-pipeline/commit/cfab51aead36bbe690536cca3456529e81c96f89))
* RAD-288 the case scheduler journals its germline SNV decisions ([#361](https://github.com/radiant-network/radiant-portal-pipeline/issues/361)) ([281a39c](https://github.com/radiant-network/radiant-portal-pipeline/commit/281a39cbe4d64dea3f2888d5143a5f3b13a3714e))
* RAD-288 the case scheduler journals its quality control decisions and the qc dag runs the cases it decided ([#375](https://github.com/radiant-network/radiant-portal-pipeline/issues/375)) ([147075b](https://github.com/radiant-network/radiant-portal-pipeline/commit/147075b8404584ca90ebf1277abb5a4333a9d94e))
* RAD-288 the case scheduler journals its somatic snv decisions per calling task and the somatic dag runs the tasks it decided ([#378](https://github.com/radiant-network/radiant-portal-pipeline/issues/378)) ([03d60bb](https://github.com/radiant-network/radiant-portal-pipeline/commit/03d60bb9c86bdb942696d8dc15e1fc4104c4a669))
* RAD-288 the germline SNV post-processing journals succeeded or failed per case ([#363](https://github.com/radiant-network/radiant-portal-pipeline/issues/363)) ([1d6fa8a](https://github.com/radiant-network/radiant-portal-pipeline/commit/1d6fa8a6cdde7e0b4c9ba24ca46417924e0134d1))
* RAD-288 the import decides its tasks in python from sql facts and journals them ([#381](https://github.com/radiant-network/radiant-portal-pipeline/issues/381)) ([6eb4de3](https://github.com/radiant-network/radiant-portal-pipeline/commit/6eb4de34e137195e184c47273f0343fba31be524))
* RAD-288 the pipeline journal table and its write rule ([#360](https://github.com/radiant-network/radiant-portal-pipeline/issues/360)) ([55f8c30](https://github.com/radiant-network/radiant-portal-pipeline/commit/55f8c3033e226efc13802cb0353e00252a2c2aa3))
* rad-369 import gene coverage ([#367](https://github.com/radiant-network/radiant-portal-pipeline/issues/367)) ([2973fe1](https://github.com/radiant-network/radiant-portal-pipeline/commit/2973fe13dbd502ca892b2bd01c1fb2ca0aebf164))
* rad-378 batch the exomiser load ([#370](https://github.com/radiant-network/radiant-portal-pipeline/issues/370)) ([e1ffd98](https://github.com/radiant-network/radiant-portal-pipeline/commit/e1ffd98ad54480adbfb6e5342d68ff5c48907d78))
* rad-434 add documentation ([#390](https://github.com/radiant-network/radiant-portal-pipeline/issues/390)) ([221ab87](https://github.com/radiant-network/radiant-portal-pipeline/commit/221ab87b6f422a7548e2700deffc6be260e1444c))
* RAD-434 add opt-in Rust engine for parsing SNV VCFs ([#379](https://github.com/radiant-network/radiant-portal-pipeline/issues/379)) ([69c8b95](https://github.com/radiant-network/radiant-portal-pipeline/commit/69c8b958e5df76be26379b0473f827de3ed81d6b))
* RAD-501 run the snv post-processing v4.0.0 ([#384](https://github.com/radiant-network/radiant-portal-pipeline/issues/384)) ([54ace36](https://github.com/radiant-network/radiant-portal-pipeline/commit/54ace36fb368f5d6d532f4320adab4c49c57339a))
* RAD-513 run the cnv v2.0.0 and qc v2.1.0 pipelines ([#385](https://github.com/radiant-network/radiant-portal-pipeline/issues/385)) ([525f298](https://github.com/radiant-network/radiant-portal-pipeline/commit/525f2980b7dd23d559575cc0d7415ec8b932079a))


### Bug Fixes

* **nextflow:** RAD-288 journal the outcomes when a single tenant registered its tasks ([#386](https://github.com/radiant-network/radiant-portal-pipeline/issues/386)) ([6832bfb](https://github.com/radiant-network/radiant-portal-pipeline/commit/6832bfb1f9c6e64cb7711ddcdc50da123d0bb946))
* **nextflow:** RAD-501 run the snv pipeline from its copy on the shared filesystem ([#387](https://github.com/radiant-network/radiant-portal-pipeline/issues/387)) ([839d51e](https://github.com/radiant-network/radiant-portal-pipeline/commit/839d51edb6b62751321cd58881acfc2ab8bbc18e))
* **nextflow:** RAD-501 upgrade note to add remm to the wgs exomiser analysis ([#388](https://github.com/radiant-network/radiant-portal-pipeline/issues/388)) ([201697d](https://github.com/radiant-network/radiant-portal-pipeline/commit/201697ddbd9527fcf8dd6a2c193fdf42bd252592))
* rad-377 rely on created_on only for calculating what to process ([#369](https://github.com/radiant-network/radiant-portal-pipeline/issues/369)) ([c8fb06f](https://github.com/radiant-network/radiant-portal-pipeline/commit/c8fb06fb98fbc995e7278d3aa9dfdfd12e3804df))
* RAD-399 assign partitions per group of linked rows ([#376](https://github.com/radiant-network/radiant-portal-pipeline/issues/376)) ([0432027](https://github.com/radiant-network/radiant-portal-pipeline/commit/04320278a2cb5ad24673dda125edce9ede85274c))
* RAD-400 purge the snv rows of deleted tasks ([#380](https://github.com/radiant-network/radiant-portal-pipeline/issues/380)) ([d07b182](https://github.com/radiant-network/radiant-portal-pipeline/commit/d07b18222a5169f3ba1df4cd5900779ae01c1a79))


### Performance Improvements

* **starrocks:** RAD-475 wait for short starrocks tasks in the worker before deferring ([#383](https://github.com/radiant-network/radiant-portal-pipeline/issues/383)) ([27a38b8](https://github.com/radiant-network/radiant-portal-pipeline/commit/27a38b843786f6d0fdfdcf48cbdc14a21e595311))

## [1.2.0](https://github.com/radiant-network/radiant-portal-pipeline/compare/v1.1.32...v1.2.0) (2026-11-18)


### Features

* **qc:** RAD-180 register the per-sample qc metrics json ([#332](https://github.com/radiant-network/radiant-portal-pipeline/issues/332)) ([d2161cb](https://github.com/radiant-network/radiant-portal-pipeline/commit/d2161cb0cb1b48dd9d1c1472408c6f6ecc0366da))
* **qc:** RAD-214 run the qc pipeline on the tumor of somatic cases ([#336](https://github.com/radiant-network/radiant-portal-pipeline/issues/336)) ([4731e50](https://github.com/radiant-network/radiant-portal-pipeline/commit/4731e50e2777f23566684a1a21a96074386a6d46))
* RAD-169 bump cnv-post-processing to main 6e3be8d, register the proband-named slivar VCF ([#364](https://github.com/radiant-network/radiant-portal-pipeline/issues/364)) ([998bb4f](https://github.com/radiant-network/radiant-portal-pipeline/commit/998bb4fc3fed2b25b27d675d6834d22cf7e7886c))
* rad-186 implement upgrade notes ([#352](https://github.com/radiant-network/radiant-portal-pipeline/issues/352)) ([26b22e4](https://github.com/radiant-network/radiant-portal-pipeline/commit/26b22e4292d1a6048f3d534885ae0e0b252040b6))
* RAD-194 store the gnomAD SV allele count on CNV occurrences ([#327](https://github.com/radiant-network/radiant-portal-pipeline/issues/327)) ([29ae33d](https://github.com/radiant-network/radiant-portal-pipeline/commit/29ae33def272c49a76bdc6b7762c33444acaddbd))
* rad-200 add conventional commit validation ([#328](https://github.com/radiant-network/radiant-portal-pipeline/issues/328)) ([31a3ed9](https://github.com/radiant-network/radiant-portal-pipeline/commit/31a3ed96354be458c37a95a13fc74519f92711d7))
* rad-201 add release gate ([#339](https://github.com/radiant-network/radiant-portal-pipeline/issues/339)) ([58d4a1b](https://github.com/radiant-network/radiant-portal-pipeline/commit/58d4a1b43ad5c0a9f2e0faa57aa1340b719dc652))
* rad-202 add automatic release pr and tag ([#341](https://github.com/radiant-network/radiant-portal-pipeline/issues/341)) ([f26219f](https://github.com/radiant-network/radiant-portal-pipeline/commit/f26219fac37e242ebfebbbb5868a6516aecb64b8))
* rad-202 use appropriate release-please app ([#342](https://github.com/radiant-network/radiant-portal-pipeline/issues/342)) ([fbef8cf](https://github.com/radiant-network/radiant-portal-pipeline/commit/fbef8cf780b7f5e2f96a656b77e77fdefeb02104))
* rad-206 handle new output format from cnv-post-processing ([#335](https://github.com/radiant-network/radiant-portal-pipeline/issues/335)) ([2c65829](https://github.com/radiant-network/radiant-portal-pipeline/commit/2c65829a69ebdc1fd576cacccfc89b56bf1c8791))
* rad-206 implement cnv post-processing ([#331](https://github.com/radiant-network/radiant-portal-pipeline/issues/331)) ([5a90c24](https://github.com/radiant-network/radiant-portal-pipeline/commit/5a90c24cfde23ba370f0a04af5def68faabcbd60))
* rad-206 update parsing of the PE field for slivar CNVs ([#348](https://github.com/radiant-network/radiant-portal-pipeline/issues/348)) ([e3dbc1a](https://github.com/radiant-network/radiant-portal-pipeline/commit/e3dbc1ad3a390a4ad2087d8e342c406cdacbf6ae))
* RAD-239 - dockerfile CVE-2026-109518 ([#338](https://github.com/radiant-network/radiant-portal-pipeline/issues/338)) ([b5d1086](https://github.com/radiant-network/radiant-portal-pipeline/commit/b5d1086680e1ace052434be903c9685cc3c1e731))
* RAD-246 build the reference transcript of each gene from ensembl and mane ([#347](https://github.com/radiant-network/radiant-portal-pipeline/issues/347)) ([9a21ec4](https://github.com/radiant-network/radiant-portal-pipeline/commit/9a21ec42a71237b13f36723116abb9a96019a145))
* rad-253 adapt gnomAD to 4.1.2 ([#340](https://github.com/radiant-network/radiant-portal-pipeline/issues/340)) ([291db87](https://github.com/radiant-network/radiant-portal-pipeline/commit/291db871f2410754125de955e625cb854ecc6a06))
* rad-256 Use exomiser output from CNV post processing ([#343](https://github.com/radiant-network/radiant-portal-pipeline/issues/343)) ([5422a03](https://github.com/radiant-network/radiant-portal-pipeline/commit/5422a033fd62ac3d11d340e3f31e064e2d9b4f4f))


### Bug Fixes

* **docker:** RAD-275 upgrade debian packages in the dbt and operator images ([#349](https://github.com/radiant-network/radiant-portal-pipeline/issues/349)) ([3ca8e30](https://github.com/radiant-network/radiant-portal-pipeline/commit/3ca8e3072b72c64fd9bcc728e6504a3540e73c2c))
* RAD-266 keep the germline task types out of somatic cases in the staging view ([#350](https://github.com/radiant-network/radiant-portal-pipeline/issues/350)) ([a53742c](https://github.com/radiant-network/radiant-portal-pipeline/commit/a53742cd2c37cb3331c94c28d95caeaa78d3f608))
* rad-352 remove no somatic check for qlin tenant ([#365](https://github.com/radiant-network/radiant-portal-pipeline/issues/365)) ([cc293c4](https://github.com/radiant-network/radiant-portal-pipeline/commit/cc293c4e3a6cda592596a6201888059f5a32942b))
* rad-352 use probands' FT value in slivar ([#366](https://github.com/radiant-network/radiant-portal-pipeline/issues/366)) ([23dc13b](https://github.com/radiant-network/radiant-portal-pipeline/commit/23dc13b34f2bfbc7ae76e8e24a46b62ffd78b392))
