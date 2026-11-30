-- =====================================================================================
-- Index pour le Morning Check (MorningCheckFunction) – à lancer manuellement par un DBA
-- =====================================================================================
-- Objectif : éviter les full scans des requêtes « dernières 24/48 h » et « 60 derniers jours ».
--
-- À lire avant de lancer :
--  * CREATE INDEX CONCURRENTLY ne bloque pas les écritures, mais ne peut pas tourner dans une
--    transaction : lancer chaque ordre seul (pas de BEGIN/COMMIT autour, autocommit activé).
--  * Si un ordre échoue, il laisse un index INVALID : le supprimer (DROP INDEX CONCURRENTLY)
--    puis relancer.
--  * BRIN : très petit et efficace si les lignes sont rangées physiquement à peu près dans
--    l'ordre de la date (cas des tables alimentées en continu). Vérifier la corrélation
--    avant (étape 0) : proche de 1 = BRIN utile ; proche de 0 = préférer un btree.
--  * Les tables semarchy_repository.* appartiennent à Semarchy : un index ajouté à la main
--    peut disparaître lors d'une montée de version. Le noter dans le runbook.
--  * Tester d'abord en STG, puis comparer les plans avec EXPLAIN (ANALYZE, BUFFERS).
-- =====================================================================================

-- 0) Corrélation entre l'ordre physique et la date (BRIN utile si |correlation| > ~0,8)
select schemaname, tablename, attname, correlation
from pg_stats
where (schemaname, tablename, attname) in (
  ('semarchy_data_location_account', 'gd_account', 'b_credate'),
  ('semarchy_data_location_account', 'gd_account', 'b_upddate'),
  ('semarchy_data_location_account', 'sd_account', 'b_credate'),
  ('semarchy_data_location_account', 'du_account', 'b_credate'),
  ('semarchy_data_location_account', 'md_account', 'b_credate'),
  ('semarchy_repository', 'mta_integ_batch', 'upddate')
);

-- 1) Golden records (GD_ACCOUNT) : créations et mises à jour
create index concurrently if not exists brin_gd_account_b_credate
  on semarchy_data_location_account.gd_account using brin (b_credate);

create index concurrently if not exists brin_gd_account_b_upddate
  on semarchy_data_location_account.gd_account using brin (b_upddate);

-- 2) Rejets (SD_ACCOUNT avec b_error_status)
create index concurrently if not exists brin_sd_account_b_credate
  on semarchy_data_location_account.sd_account using brin (b_credate);

-- 3) Suspects de matching (DU_ACCOUNT)
create index concurrently if not exists brin_du_account_b_credate
  on semarchy_data_location_account.du_account using brin (b_credate);

-- 3 bis) Nouveaux masters (MD_ACCOUNT) pour le taux de rapprochement
create index concurrently if not exists brin_md_account_b_credate
  on semarchy_data_location_account.md_account using brin (b_credate);

-- 4) Batches d'intégration (table de taille modeste : btree classique)
create index concurrently if not exists ix_mta_integ_batch_upddate
  on semarchy_repository.mta_integ_batch (upddate);

-- 5) Vérification : index créés et valides
select n.nspname as schema, c.relname as index_name, i.indisvalid as is_valid,
       pg_size_pretty(pg_relation_size(c.oid)) as size
from pg_index i
join pg_class c on c.oid = i.indexrelid
join pg_namespace n on n.oid = c.relnamespace
where c.relname in ('brin_gd_account_b_credate', 'brin_gd_account_b_upddate',
                    'brin_sd_account_b_credate', 'brin_du_account_b_credate',
                    'brin_md_account_b_credate',
                    'ix_mta_integ_batch_upddate');

-- 6) Exemple de contrôle du plan (doit utiliser un Bitmap Index Scan sur l'index BRIN)
-- explain (analyze, buffers)
-- select count(*) from semarchy_data_location_account.gd_account
-- where b_credate >= now() - interval '48 hours';

-- Retour arrière
-- drop index concurrently if exists semarchy_data_location_account.brin_gd_account_b_credate;
-- drop index concurrently if exists semarchy_data_location_account.brin_gd_account_b_upddate;
-- drop index concurrently if exists semarchy_data_location_account.brin_sd_account_b_credate;
-- drop index concurrently if exists semarchy_data_location_account.brin_du_account_b_credate;
-- drop index concurrently if exists semarchy_data_location_account.brin_md_account_b_credate;
-- drop index concurrently if exists semarchy_repository.ix_mta_integ_batch_upddate;
