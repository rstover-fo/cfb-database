-- Reviewed game identities, 2026 season: supersede 401873412 with 401908984
-- (Kean at TCNJ) and 401908999 with 401907595 (Ferrum at Concord). Sources are in
-- src/pipelines/game_identity.py.
--
-- The house Elo publisher refuses a call unless the caller's exclusion list
-- equals the list written into SQL, so the two functions that carry it are
-- replaced here. get_house_elo_state is the 068 definition with new ID lists.
-- publish_house_elo is the 071 definition with new ID lists and replacement
-- pairs, and one behavior change: the current-list check now follows the receipt
-- lookup, so an exact replay of a publication recorded under the earlier list
-- still returns its receipt. New publications must carry the current list.
-- CREATE OR REPLACE keeps each function's owner and grants, and re-applying is
-- safe. Requires 068 and 071.
--
-- Applied path: warehouse-manifest.json builds it into disposable databases (and
-- the expected side of the catalog drift check). Production applies it with
-- `scripts/run_migrations.py --file`. It is not in production-manifest.json: the
-- SDV receipt jobs require production's ledger to match that file exactly, so
-- listing it there would stop them from merge until a managed upgrade ran.

CREATE OR REPLACE FUNCTION warehouse_publication.publish_house_elo(
    p_operation_run_id uuid,
    p_source_generation_id uuid,
    p_mart_generation_id uuid,
    p_expected_source_generation_id uuid,
    p_expected_mart_generation_id uuid,
    p_input_digest text,
    p_rows jsonb,
    p_snapshot jsonb,
    p_start_season bigint,
    p_end_season bigint,
    p_excluded_game_ids bigint[]
)
RETURNS TABLE (
    source_generation uuid,
    mart_generation uuid,
    replayed boolean,
    source_rows bigint,
    mart_rows bigint
)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = '' AS $function$
DECLARE
    reviewed_exclusions constant bigint[] := ARRAY[
        401540999,401545766,401545768,401545773,401545780,401545781,
        401549719,401550299,401552878,401552884,401640992,401833535,
        401866625,401873412,401908999
    ]::bigint[];
    run_row meta.operation_runs%ROWTYPE;
    source_receipt meta.asset_receipts%ROWTYPE;
    mart_receipt meta.asset_receipts%ROWTYPE;
    request_digest_value text;
    fresh_input_digest text;
    actual_source_generation uuid;
    actual_mart_generation uuid;
    old_source_rows bigint;
    old_mart_rows bigint;
    eligible_scheduled_rows bigint;
    eligible_completed_rows bigint;
    parsed_source_rows bigint;
    parsed_snapshot_rows bigint;
    refreshed_mart_rows bigint;
    mismatch_rows bigint;
    max_season bigint;
    publication_time timestamptz;
    publication_outcome text;
    source_coverage jsonb;
    mart_coverage jsonb;
    observations jsonb;
BEGIN
    IF p_operation_run_id IS NULL OR p_source_generation_id IS NULL
        OR p_mart_generation_id IS NULL OR p_source_generation_id = p_mart_generation_id
        OR p_input_digest IS NULL OR p_input_digest !~ '^[0-9a-f]{32}$'
        OR p_rows IS NULL OR pg_catalog.jsonb_typeof(p_rows) <> 'array'
        OR p_snapshot IS NULL OR pg_catalog.jsonb_typeof(p_snapshot) <> 'array'
        OR p_start_season IS DISTINCT FROM 1869 OR p_end_season IS NULL
        OR p_end_season < p_start_season OR p_excluded_game_ids IS NULL THEN
        RAISE EXCEPTION 'house Elo publication context is invalid' USING ERRCODE = '22023';
    END IF;

    request_digest_value := pg_catalog.md5(pg_catalog.jsonb_build_object(
        'protocol', 'house-elo-full-v1',
        'operation_run_id', p_operation_run_id,
        'source_generation_id', p_source_generation_id,
        'mart_generation_id', p_mart_generation_id,
        'expected_source_generation_id', p_expected_source_generation_id,
        'expected_mart_generation_id', p_expected_mart_generation_id,
        'input_digest', p_input_digest, 'rows', p_rows, 'snapshot', p_snapshot,
        'start_season', p_start_season, 'end_season', p_end_season,
        'excluded_game_ids', pg_catalog.to_jsonb(p_excluded_game_ids)
    )::text);

    SELECT r.* INTO run_row FROM meta.operation_runs r
    WHERE r.operation_run_id = p_operation_run_id FOR UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'operation run is not configured' USING ERRCODE = '22023';
    END IF;
    IF run_row.operation_kind <> 'compute' OR run_row.recorded_by <> session_user
        OR run_row.initiator <> 'compute_house_elo'
        OR run_row.requested_scope->>'mode' IS DISTINCT FROM 'full'
        OR run_row.requested_scope->>'start_season' IS DISTINCT FROM '1869'
        OR run_row.requested_scope->'assets' IS DISTINCT FROM
            '["analytics.house_elo_game", "marts.house_elo_game"]'::jsonb THEN
        RAISE EXCEPTION 'operation run does not belong to this house Elo publisher'
            USING ERRCODE = '22023';
    END IF;

    -- A matching immutable pair is a pure lookup. It never repoints after a
    -- later correction and is allowed after the operation run became terminal.
    SELECT r.* INTO source_receipt FROM meta.asset_receipts r
    WHERE r.generation_id = p_source_generation_id;
    SELECT r.* INTO mart_receipt FROM meta.asset_receipts r
    WHERE r.generation_id = p_mart_generation_id;
    IF source_receipt.generation_id IS NOT NULL OR mart_receipt.generation_id IS NOT NULL THEN
        IF source_receipt.generation_id IS NULL OR mart_receipt.generation_id IS NULL
            OR source_receipt.operation_run_id <> p_operation_run_id
            OR mart_receipt.operation_run_id <> p_operation_run_id
            OR source_receipt.asset_key <> 'analytics.house_elo_game'
            OR mart_receipt.asset_key <> 'marts.house_elo_game'
            OR source_receipt.outcome NOT IN ('succeeded', 'expected_no_data')
            OR mart_receipt.outcome <> source_receipt.outcome
            OR source_receipt.request_digest <> request_digest_value
            OR mart_receipt.request_digest <> request_digest_value
            OR NOT EXISTS (
                SELECT 1 FROM meta.asset_receipt_inputs i
                WHERE i.generation_id = p_mart_generation_id
                  AND i.input_asset_key = 'analytics.house_elo_game'
                  AND i.input_coverage_key = 'source-wide'
                  AND i.input_generation_id = p_source_generation_id
            ) THEN
            RAISE EXCEPTION 'generation ID already has different publication context'
                USING ERRCODE = '22023';
        END IF;
        RETURN QUERY SELECT p_source_generation_id, p_mart_generation_id, true,
            (source_receipt.row_delta->>'published_rows')::bigint,
            (mart_receipt.row_delta->>'published_rows')::bigint;
        RETURN;
    END IF;
    -- Anything past the replay lookup publishes, so it must carry the current
    -- list. A replay may carry the earlier list it was recorded with: the
    -- request digest it matched above covers the list.
    IF p_excluded_game_ids IS DISTINCT FROM reviewed_exclusions THEN
        RAISE EXCEPTION 'house Elo publication context is invalid' USING ERRCODE = '22023';
    END IF;
    IF run_row.outcome <> 'running' THEN
        RAISE EXCEPTION 'operation run is already terminal' USING ERRCODE = '22023';
    END IF;
    IF current_setting('transaction_isolation') <> 'read committed'
        OR current_setting('session_replication_role') <> 'origin'
        OR COALESCE(current_setting('event_triggers', true), 'on') <> 'on' THEN
        RAISE EXCEPTION 'house Elo publication requires a fresh READ COMMITTED transaction'
            USING ERRCODE = '25001';
    END IF;

    -- Lock order: operation run -> unversioned input -> targets -> asset rows.
    LOCK TABLE core.games IN SHARE MODE;
    LOCK TABLE analytics.house_elo_game, analytics.house_elo_current IN EXCLUSIVE MODE;
    -- PostgreSQL LOCK TABLE excludes materialized views. The ordinary REFRESH
    -- below takes its AccessExclusiveLock; source/asset serialization makes it
    -- the final target lock in the protocol.
    PERFORM 1 FROM meta.asset_publication_locks l
    WHERE l.asset_key IN ('analytics.house_elo_game', 'marts.house_elo_game')
    ORDER BY l.asset_key FOR UPDATE;

    -- Refuse to install future proof if any invalidation guard was altered.
    IF EXISTS (
        SELECT 1 FROM meta.asset_publication_locks l
        WHERE l.asset_key IN ('analytics.house_elo_game', 'marts.house_elo_game')
          AND l.relation_oid <> pg_catalog.to_regclass(
            pg_catalog.format('%I.%I', l.relation_schema, l.relation_name))
    ) OR NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_trigger t
        WHERE t.tgrelid = pg_catalog.to_regclass('analytics.house_elo_game')
          AND t.tgname = 'invalidate_house_elo_game_pointer'
          AND t.tgfoid = pg_catalog.to_regprocedure(
              'warehouse_publication.invalidate_house_elo_pointers()')
          AND t.tgtype = 62 AND t.tgenabled IN ('O', 'A') AND NOT t.tgisinternal
    ) OR NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_trigger t
        WHERE t.tgrelid = pg_catalog.to_regclass('analytics.house_elo_current')
          AND t.tgname = 'invalidate_house_elo_current_pointer'
          AND t.tgfoid = pg_catalog.to_regprocedure(
              'warehouse_publication.invalidate_house_elo_pointers()')
          AND t.tgtype = 62 AND t.tgenabled IN ('O', 'A') AND NOT t.tgisinternal
    ) OR NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_event_trigger e
        WHERE e.evtname = 'warehouse_publication_invalidate_ddl'
          AND e.evtevent = 'ddl_command_end' AND e.evtenabled IN ('O', 'A')
          AND e.evtfoid = pg_catalog.to_regprocedure(
              'warehouse_publication.invalidate_asset_pointer_ddl()')
    ) OR NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_event_trigger e
        WHERE e.evtname = 'warehouse_publication_invalidate_drop'
          AND e.evtevent = 'sql_drop' AND e.evtenabled IN ('O', 'A')
          AND e.evtfoid = pg_catalog.to_regprocedure(
              'warehouse_publication.invalidate_asset_pointer_drop()')
    ) THEN
        RAISE EXCEPTION 'house Elo publication invalidation guards are missing or stale';
    END IF;

    SELECT p.generation_id INTO actual_source_generation
    FROM meta.asset_current_generations p
    WHERE p.asset_key = 'analytics.house_elo_game' AND p.coverage_key = 'source-wide';
    SELECT p.generation_id INTO actual_mart_generation
    FROM meta.asset_current_generations p
    WHERE p.asset_key = 'marts.house_elo_game' AND p.coverage_key = 'source-wide';
    IF actual_source_generation IS DISTINCT FROM p_expected_source_generation_id
        OR actual_mart_generation IS DISTINCT FROM p_expected_mart_generation_id THEN
        RAISE EXCEPTION 'house Elo current generation changed during preparation'
            USING ERRCODE = '40001';
    END IF;

    PERFORM pg_catalog.set_config('TimeZone', 'UTC', true);
    SELECT pg_catalog.md5(COALESCE(pg_catalog.string_agg(
        pg_catalog.md5(pg_catalog.to_jsonb(g)::text), '' ORDER BY g.id), ''))
    INTO fresh_input_digest FROM core.games g;
    IF fresh_input_digest IS DISTINCT FROM p_input_digest THEN
        RAISE EXCEPTION 'core.games changed during house Elo preparation'
            USING ERRCODE = '40001';
    END IF;

    -- Excluding a reviewed postponed original is safe only while its reviewed
    -- replacement is present and carries the same non-NULL game identity.
    -- This mirrors select_canonical_game_rows() without changing raw rows.
    IF EXISTS (
        SELECT 1
        FROM (VALUES
            (401866625::bigint, 401917058::bigint),
            (401549719::bigint, 401611307::bigint),
            (401550299::bigint, 401611308::bigint),
            (401552878::bigint, 401611306::bigint),
            (401552884::bigint, 401612659::bigint),
            (401873412::bigint, 401908984::bigint),
            (401908999::bigint, 401907595::bigint)
        ) mapping(original_id, replacement_id)
        JOIN core.games original_game ON original_game.id = mapping.original_id
        LEFT JOIN core.games replacement_game ON replacement_game.id = mapping.replacement_id
        WHERE replacement_game.id IS NULL
           OR original_game.season IS NULL
           OR original_game.home_team IS NULL
           OR original_game.away_team IS NULL
           OR original_game.season IS DISTINCT FROM replacement_game.season
           OR original_game.home_team IS DISTINCT FROM replacement_game.home_team
           OR original_game.away_team IS DISTINCT FROM replacement_game.away_team
    ) THEN
        RAISE EXCEPTION 'reviewed superseded game is missing a matching replacement'
            USING ERRCODE = '22023';
    END IF;

    IF EXISTS (
        SELECT 1 FROM core.games g WHERE g.id <> ALL(reviewed_exclusions)
          AND (g.season IS NULL OR g.season < p_start_season OR g.season > p_end_season)
    ) THEN
        RAISE EXCEPTION 'house Elo publication scope does not cover every eligible game'
            USING ERRCODE = '22023';
    END IF;
    SELECT max(g.season), count(*) INTO max_season, eligible_scheduled_rows
    FROM core.games g WHERE g.id <> ALL(reviewed_exclusions);
    IF max_season IS NOT NULL AND p_end_season < max_season THEN
        RAISE EXCEPTION 'house Elo publication end season does not cover current schedule'
            USING ERRCODE = '22023';
    END IF;
    IF EXISTS (
        SELECT 1 FROM core.games g
        WHERE g.id <> ALL(reviewed_exclusions) AND g.completed = true
          AND (g.home_points IS NULL OR g.away_points IS NULL
               OR g.home_team IS NULL OR g.away_team IS NULL)
    ) THEN
        RAISE EXCEPTION 'completed eligible games require teams and final scores'
            USING ERRCODE = '22023';
    END IF;
    SELECT count(*) INTO eligible_completed_rows FROM core.games g
    WHERE g.id <> ALL(reviewed_exclusions) AND g.completed = true
      AND g.home_points IS NOT NULL AND g.away_points IS NOT NULL;

    IF EXISTS (
        SELECT 1 FROM pg_catalog.jsonb_array_elements(p_rows) e(value)
        WHERE pg_catalog.jsonb_typeof(value) <> 'object'
           OR NOT value ?& ARRAY[
                'game_id','season','week','season_type','start_date','neutral_site',
                'home_team','away_team','home_pregame_elo','away_pregame_elo',
                'home_postgame_elo','away_postgame_elo','home_win_prob',
                'expected_home_margin','actual_home_margin','mov_multiplier',
                'cfbd_home_pregame_elo','cfbd_away_pregame_elo'
              ]
           OR value - ARRAY[
                'game_id','season','week','season_type','start_date','neutral_site',
                'home_team','away_team','home_pregame_elo','away_pregame_elo',
                'home_postgame_elo','away_postgame_elo','home_win_prob',
                'expected_home_margin','actual_home_margin','mov_multiplier',
                'cfbd_home_pregame_elo','cfbd_away_pregame_elo'
              ] <> '{}'::jsonb
    ) THEN
        RAISE EXCEPTION 'house Elo row payload has an invalid object shape'
            USING ERRCODE = '22023';
    END IF;

    SELECT count(*), count(*) - count(DISTINCT r.game_id)
    INTO parsed_source_rows, mismatch_rows
    FROM pg_catalog.jsonb_populate_recordset(NULL::analytics.house_elo_game, p_rows) r;
    IF mismatch_rows <> 0 OR parsed_source_rows <> eligible_completed_rows THEN
        RAISE EXCEPTION 'house Elo row payload has duplicate or missing game IDs'
            USING ERRCODE = '22023';
    END IF;
    IF EXISTS (
        SELECT 1
        FROM pg_catalog.jsonb_populate_recordset(NULL::analytics.house_elo_game, p_rows) r
        WHERE r.game_id IS NULL OR r.season IS NULL OR r.neutral_site IS NULL
           OR r.home_team IS NULL OR length(pg_catalog.btrim(r.home_team)) = 0
           OR r.away_team IS NULL OR length(pg_catalog.btrim(r.away_team)) = 0
           OR r.home_pregame_elo IS NULL OR r.away_pregame_elo IS NULL
           OR r.home_postgame_elo IS NULL OR r.away_postgame_elo IS NULL
           OR r.home_win_prob IS NULL OR r.home_win_prob < 0 OR r.home_win_prob > 1
           OR r.expected_home_margin IS NULL OR r.actual_home_margin IS NULL
           OR r.mov_multiplier IS NULL OR r.mov_multiplier < 0
           OR r.home_pregame_elo::text IN ('NaN','Infinity','-Infinity')
           OR r.away_pregame_elo::text IN ('NaN','Infinity','-Infinity')
           OR r.home_postgame_elo::text IN ('NaN','Infinity','-Infinity')
           OR r.away_postgame_elo::text IN ('NaN','Infinity','-Infinity')
           OR r.home_win_prob::text IN ('NaN','Infinity','-Infinity')
           OR r.expected_home_margin::text IN ('NaN','Infinity','-Infinity')
           OR r.mov_multiplier::text IN ('NaN','Infinity','-Infinity')
    ) THEN
        RAISE EXCEPTION 'house Elo row payload contains invalid values'
            USING ERRCODE = '22023';
    END IF;

    SELECT count(*) INTO mismatch_rows
    FROM pg_catalog.jsonb_populate_recordset(NULL::analytics.house_elo_game, p_rows) r
    FULL JOIN (
        SELECT * FROM core.games source_game
        WHERE source_game.id <> ALL(reviewed_exclusions)
          AND source_game.completed = true
          AND source_game.home_points IS NOT NULL
          AND source_game.away_points IS NOT NULL
    ) g ON g.id = r.game_id
    WHERE r.game_id IS NULL OR g.id IS NULL
       OR r.season IS DISTINCT FROM g.season OR r.week IS DISTINCT FROM g.week
       OR r.season_type IS DISTINCT FROM g.season_type
       OR r.start_date IS DISTINCT FROM g.start_date
       OR r.neutral_site IS DISTINCT FROM COALESCE(g.neutral_site, false)
       OR r.home_team IS DISTINCT FROM g.home_team OR r.away_team IS DISTINCT FROM g.away_team
       OR r.actual_home_margin IS DISTINCT FROM (g.home_points - g.away_points)
       OR r.cfbd_home_pregame_elo IS DISTINCT FROM g.home_pregame_elo
       OR r.cfbd_away_pregame_elo IS DISTINCT FROM g.away_pregame_elo;
    IF mismatch_rows <> 0 THEN
        RAISE EXCEPTION 'house Elo row payload does not match the locked source rows'
            USING ERRCODE = '22023';
    END IF;

    IF EXISTS (
        SELECT 1 FROM pg_catalog.jsonb_array_elements(p_snapshot) e(value)
        WHERE pg_catalog.jsonb_typeof(value) <> 'object'
           OR NOT value ?& ARRAY[
                'team','season','rating','games_played','last_game_id',
                'last_game_date','low_confidence'
              ]
           OR value - ARRAY[
                'team','season','rating','games_played','last_game_id',
                'last_game_date','low_confidence'
              ] <> '{}'::jsonb
    ) THEN
        RAISE EXCEPTION 'house Elo snapshot payload has an invalid object shape'
            USING ERRCODE = '22023';
    END IF;
    SELECT count(*), count(*) - count(DISTINCT s.team)
    INTO parsed_snapshot_rows, mismatch_rows
    FROM pg_catalog.jsonb_to_recordset(p_snapshot) AS s(
        team text, season bigint, rating numeric, games_played bigint,
        last_game_id bigint, last_game_date timestamptz, low_confidence boolean
    );
    IF mismatch_rows <> 0 THEN
        RAISE EXCEPTION 'house Elo snapshot payload has duplicate teams'
            USING ERRCODE = '22023';
    END IF;
    IF EXISTS (
        SELECT 1 FROM pg_catalog.jsonb_to_recordset(p_snapshot) AS s(
            team text, season bigint, rating numeric, games_played bigint,
            last_game_id bigint, last_game_date timestamptz, low_confidence boolean
        )
        WHERE s.team IS NULL OR length(pg_catalog.btrim(s.team)) = 0
           OR s.season IS NULL OR s.rating IS NULL
           OR s.rating::text IN ('NaN','Infinity','-Infinity')
           OR s.games_played IS NULL OR s.games_played < 0
           OR s.last_game_id IS NULL OR s.low_confidence IS NULL
    ) THEN
        RAISE EXCEPTION 'house Elo snapshot payload contains invalid values'
            USING ERRCODE = '22023';
    END IF;

    WITH payload_teams AS (
        SELECT s.team, s.season
        FROM pg_catalog.jsonb_to_recordset(p_snapshot) AS s(
            team text, season bigint, rating numeric, games_played bigint,
            last_game_id bigint, last_game_date timestamptz, low_confidence boolean
        )
    ), source_teams AS (
        SELECT team, max(season) AS season FROM (
            SELECT r.home_team AS team, r.season
            FROM pg_catalog.jsonb_populate_recordset(NULL::analytics.house_elo_game, p_rows) r
            UNION ALL
            SELECT r.away_team AS team, r.season
            FROM pg_catalog.jsonb_populate_recordset(NULL::analytics.house_elo_game, p_rows) r
        ) sides GROUP BY team
    )
    SELECT count(*) INTO mismatch_rows
    FROM payload_teams p FULL JOIN source_teams s USING (team)
    WHERE p.team IS NULL OR s.team IS NULL OR p.season IS DISTINCT FROM s.season;
    IF mismatch_rows <> 0 THEN
        RAISE EXCEPTION 'house Elo snapshot does not cover the computed team set'
            USING ERRCODE = '22023';
    END IF;

    SELECT count(*) INTO old_source_rows FROM analytics.house_elo_game;
    SELECT count(*) INTO old_mart_rows FROM marts.house_elo_game;

    DELETE FROM analytics.house_elo_game;
    INSERT INTO analytics.house_elo_game(
        game_id, season, week, season_type, start_date, neutral_site,
        home_team, away_team, home_pregame_elo, away_pregame_elo,
        home_postgame_elo, away_postgame_elo, home_win_prob,
        expected_home_margin, actual_home_margin, mov_multiplier,
        cfbd_home_pregame_elo, cfbd_away_pregame_elo
    )
    SELECT game_id, season, week, season_type, start_date, neutral_site,
        home_team, away_team, home_pregame_elo, away_pregame_elo,
        home_postgame_elo, away_postgame_elo, home_win_prob,
        expected_home_margin, actual_home_margin, mov_multiplier,
        cfbd_home_pregame_elo, cfbd_away_pregame_elo
    FROM pg_catalog.jsonb_populate_recordset(NULL::analytics.house_elo_game, p_rows);

    DELETE FROM analytics.house_elo_current;
    INSERT INTO analytics.house_elo_current(
        team, season, rating, games_played, last_game_id,
        last_game_date, low_confidence, updated_at
    )
    SELECT s.team, s.season, s.rating, s.games_played, s.last_game_id,
        s.last_game_date, s.low_confidence, pg_catalog.clock_timestamp()
    FROM pg_catalog.jsonb_to_recordset(p_snapshot) AS s(
        team text, season bigint, rating numeric, games_played bigint,
        last_game_id bigint, last_game_date timestamptz, low_confidence boolean
    );

    REFRESH MATERIALIZED VIEW marts.house_elo_game;
    -- REFRESH now retains AccessExclusiveLock through commit. Recheck the
    -- registered identity to close the pre-refresh DROP/rename/recreate race.
    IF (SELECT l.relation_oid FROM meta.asset_publication_locks l
            WHERE l.asset_key = 'marts.house_elo_game')
        IS DISTINCT FROM pg_catalog.to_regclass('marts.house_elo_game') THEN
        RAISE EXCEPTION 'house Elo mart relation changed during publication'
            USING ERRCODE = '40001';
    END IF;
    SELECT count(*) INTO refreshed_mart_rows FROM marts.house_elo_game;
    IF refreshed_mart_rows <> parsed_source_rows THEN
        RAISE EXCEPTION 'house Elo mart row count differs from its source';
    END IF;

    publication_time := pg_catalog.clock_timestamp();
    publication_outcome := CASE WHEN eligible_completed_rows = 0
        THEN 'expected_no_data' ELSE 'succeeded' END;
    source_coverage := pg_catalog.jsonb_build_object(
        'complete', true, 'mode', 'full', 'scope', 'source-wide',
        'start_season', p_start_season, 'end_season', p_end_season,
        'eligible_scheduled_games', eligible_scheduled_rows,
        'eligible_completed_games', eligible_completed_rows,
        'excluded_game_ids', pg_catalog.to_jsonb(p_excluded_game_ids));
    mart_coverage := source_coverage || pg_catalog.jsonb_build_object(
        'input_generation_id', p_source_generation_id);
    observations := pg_catalog.jsonb_build_object(
        'publisher', 'compute_house_elo', 'mode', 'full',
        'input_asset', 'core.games', 'input_digest', p_input_digest,
        'expected_source_generation_id', p_expected_source_generation_id,
        'expected_mart_generation_id', p_expected_mart_generation_id,
        'excluded_game_ids', pg_catalog.to_jsonb(p_excluded_game_ids));

    INSERT INTO meta.asset_receipts(
        generation_id, operation_run_id, asset_key, outcome, coverage,
        source_watermark, input_observations, row_delta, request_digest, published_at
    ) VALUES (
        p_source_generation_id, p_operation_run_id, 'analytics.house_elo_game',
        publication_outcome, source_coverage, p_input_digest, observations,
        pg_catalog.jsonb_build_object('previous_rows', old_source_rows,
            'published_rows', parsed_source_rows, 'snapshot_rows', parsed_snapshot_rows),
        request_digest_value, publication_time
    ), (
        p_mart_generation_id, p_operation_run_id, 'marts.house_elo_game',
        publication_outcome, mart_coverage, p_input_digest, observations,
        pg_catalog.jsonb_build_object('observed_previous_rows', old_mart_rows,
            'published_rows', refreshed_mart_rows), request_digest_value, publication_time
    );

    INSERT INTO meta.asset_receipt_inputs(
        generation_id, input_asset_key, input_coverage_key, input_generation_id
    ) VALUES (p_mart_generation_id, 'analytics.house_elo_game', 'source-wide',
        p_source_generation_id);

    INSERT INTO meta.asset_current_generations(asset_key, coverage_key, generation_id)
    VALUES
        ('analytics.house_elo_game', 'source-wide', p_source_generation_id),
        ('marts.house_elo_game', 'source-wide', p_mart_generation_id)
    ON CONFLICT (asset_key, coverage_key) DO UPDATE
    SET generation_id = EXCLUDED.generation_id;

    RETURN QUERY SELECT p_source_generation_id, p_mart_generation_id, false,
        parsed_source_rows, refreshed_mart_rows;
END
$function$;
CREATE OR REPLACE FUNCTION warehouse_publication.get_house_elo_state(
    p_start_season bigint,
    p_end_season bigint
)
RETURNS TABLE (source_generation uuid, mart_generation uuid, input_digest text)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = '' AS $function$
DECLARE max_season bigint;
BEGIN
    IF p_start_season IS DISTINCT FROM 1869 OR p_end_season IS NULL
        OR p_end_season < p_start_season THEN
        RAISE EXCEPTION 'house Elo publication requires full history beginning in 1869'
            USING ERRCODE = '22023';
    END IF;
    IF EXISTS (
        SELECT 1 FROM core.games g
        WHERE g.id <> ALL(ARRAY[
            401540999,401545766,401545768,401545773,401545780,401545781,
            401549719,401550299,401552878,401552884,401640992,401833535,
            401866625,401873412,401908999
        ]::bigint[]) AND g.season IS NULL
    ) THEN
        RAISE EXCEPTION 'eligible core.games rows require a season' USING ERRCODE = '22023';
    END IF;
    SELECT max(g.season) INTO max_season FROM core.games g
    WHERE g.id <> ALL(ARRAY[
        401540999,401545766,401545768,401545773,401545780,401545781,
        401549719,401550299,401552878,401552884,401640992,401833535,
        401866625,401873412,401908999
    ]::bigint[]);
    IF max_season IS NOT NULL AND p_end_season < max_season THEN
        RAISE EXCEPTION 'house Elo publication end season does not cover current schedule'
            USING ERRCODE = '22023';
    END IF;
    PERFORM pg_catalog.set_config('TimeZone', 'UTC', true);
    RETURN QUERY SELECT
        (SELECT p.generation_id FROM meta.asset_current_generations p
         WHERE p.asset_key = 'analytics.house_elo_game' AND p.coverage_key = 'source-wide'),
        (SELECT p.generation_id FROM meta.asset_current_generations p
         WHERE p.asset_key = 'marts.house_elo_game' AND p.coverage_key = 'source-wide'),
        (SELECT pg_catalog.md5(COALESCE(pg_catalog.string_agg(
                    pg_catalog.md5(pg_catalog.to_jsonb(g)::text), '' ORDER BY g.id), ''))
         FROM core.games g);
END
$function$;
