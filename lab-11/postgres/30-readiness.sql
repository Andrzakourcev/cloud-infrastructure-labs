CREATE OR REPLACE FUNCTION public.techshop_write_ready() RETURNS boolean
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $$
  SELECT current_setting('synchronous_standby_names') = '' OR EXISTS (
    SELECT 1 FROM pg_stat_replication WHERE state = 'streaming' AND sync_state = 'sync'
  );
$$;
REVOKE ALL ON FUNCTION public.techshop_write_ready() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION public.techshop_write_ready() TO techshop_app;
