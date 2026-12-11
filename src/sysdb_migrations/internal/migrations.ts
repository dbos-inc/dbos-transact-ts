import { SHARED_MIGRATION_BASE, type DBMigration } from '../migration_runner';

export { SHARED_MIGRATION_BASE };

/**
 * Pad a language's own history out to SHARED_MIGRATION_BASE - 1. Earlier indices
 * stay per-language, safe to skip only because the schemas converge.
 */
function padToSharedBase(migrations: DBMigration[]): DBMigration[] {
  const padding: DBMigration[] = Array.from({ length: SHARED_MIGRATION_BASE - 1 - migrations.length }, () => ({
    pg: [],
  }));
  return [...migrations, ...padding];
}

export function allMigrations(
  schemaName: string = 'dbos',
  opts?: { useListenNotify?: boolean; isCockroach?: boolean },
): ReadonlyArray<DBMigration> {
  const useListenNotify = opts?.useListenNotify ?? true;
  const isCockroach = opts?.isCockroach ?? false;
  const c = isCockroach ? '' : 'CONCURRENTLY';
  const history: DBMigration[] = [
    {
      name: '20240123182943_schema',
      pg: [`CREATE SCHEMA IF NOT EXISTS "${schemaName}"`],
    },
    {
      name: '20240123182944_dbos_migrations',
      pg: [
        `create table "${schemaName}"."dbos_migrations" ("version" bigint not null, constraint "dbos_migrations_pkey" primary key ("version"))`,
      ],
    },
    {
      name: '20240123183021_tables',
      pg: [
        `create table "${schemaName}"."operation_outputs" ("workflow_uuid" text not null, "function_id" int4 not null, "function_name" text not null default '', "output" text, "error" text, constraint "operation_outputs_pkey" primary key ("workflow_uuid", "function_id"))`,
        `create table "${schemaName}"."workflow_inputs" ("workflow_uuid" text not null, "inputs" text not null, constraint "workflow_inputs_pkey" primary key ("workflow_uuid"))`,
        `create table "${schemaName}"."workflow_status" ("workflow_uuid" text, "status" text, "name" text, "authenticated_user" text, "assumed_role" text, "authenticated_roles" text, "request" text, "output" text, "error" text, "executor_id" text, constraint "workflow_status_pkey" primary key ("workflow_uuid"))`,
        `create table "${schemaName}"."notifications" ("message_uuid" text not null default gen_random_uuid(), "destination_uuid" text not null, "topic" text, "message" text not null, "created_at_epoch_ms" bigint not null default (EXTRACT(EPOCH FROM now()) * 1000.0)::bigint)`,
        `create table "${schemaName}"."workflow_events" ("workflow_uuid" text not null, "key" text not null, "value" text not null, constraint "workflow_events_pkey" primary key ("workflow_uuid", "key"))`,
      ],
    },
    {
      name: '20240123183025_indexes',
      pg: [`create index "idx_workflow_topic" on "${schemaName}"."notifications" ("destination_uuid", "topic")`],
    },
    {
      name: '20240123183030_triggers',
      pg: useListenNotify
        ? [
            `CREATE OR REPLACE FUNCTION "${schemaName}".notifications_function() RETURNS TRIGGER AS $$
    DECLARE
        payload text := NEW.destination_uuid || '::' || NEW.topic;
    BEGIN
        PERFORM pg_notify('dbos_notifications_channel', payload);
        RETURN NEW;
    END;
    $$ LANGUAGE plpgsql;`,
            `CREATE TRIGGER dbos_notifications_trigger
    AFTER INSERT ON "${schemaName}".notifications
    FOR EACH ROW EXECUTE FUNCTION "${schemaName}".notifications_function();`,
            `CREATE OR REPLACE FUNCTION "${schemaName}".workflow_events_function() RETURNS TRIGGER AS $$
    DECLARE
        payload text := NEW.workflow_uuid || '::' || NEW.key;
    BEGIN
        PERFORM pg_notify('dbos_workflow_events_channel', payload);
        RETURN NEW;
    END;
    $$ LANGUAGE plpgsql;`,
            `CREATE TRIGGER dbos_workflow_events_trigger
    AFTER INSERT ON "${schemaName}".workflow_events
    FOR EACH ROW EXECUTE FUNCTION "${schemaName}".workflow_events_function();`,
          ]
        : [],
    },
    {
      name: '20240124015239_status_timestamp',
      pg: [
        `alter table "${schemaName}"."workflow_status" add column "created_at" bigint not null default (EXTRACT(EPOCH FROM now()) * 1000.0)::bigint, add column "updated_at" bigint not null default (EXTRACT(EPOCH FROM now()) * 1000.0)::bigint`,
      ],
    },
    {
      name: '20240201213211_replica_identity',
      pg: [
        `alter table "${schemaName}"."notifications" add column if not exists "message_uuid" text not null default gen_random_uuid()`,
        `alter table "${schemaName}"."notifications" add constraint "notifications_pkey" primary key ("message_uuid")`,
      ],
    },
    {
      name: '20240205223925_foreign_keys',
      pg: [
        `create index "workflow_status_created_at_index" on "${schemaName}"."workflow_status" ("created_at")`,
        `alter table "${schemaName}"."operation_outputs" add constraint "operation_outputs_workflow_uuid_foreign" foreign key ("workflow_uuid") references "${schemaName}"."workflow_status" ("workflow_uuid") on update CASCADE on delete CASCADE`,
        `alter table "${schemaName}"."workflow_inputs" add constraint "workflow_inputs_workflow_uuid_foreign" foreign key ("workflow_uuid") references "${schemaName}"."workflow_status" ("workflow_uuid") on update CASCADE on delete CASCADE`,
        // Previous versions may call this "notifications_destination_uuid_foreign".
        `alter table "${schemaName}"."notifications" add constraint "notifications_destination_uuid_fkey" foreign key ("destination_uuid") references "${schemaName}"."workflow_status" ("workflow_uuid") on update CASCADE on delete CASCADE`,
        // Previous versions may call this "workflow_events_workflow_uuid_foreign".
        `alter table "${schemaName}"."workflow_events" add constraint "workflow_events_workflow_uuid_fkey" foreign key ("workflow_uuid") references "${schemaName}"."workflow_status" ("workflow_uuid") on update CASCADE on delete CASCADE`,
      ],
    },
    {
      name: '20240207192338_executor_id_index',
      pg: [`create index "workflow_status_executor_id_index" on "${schemaName}"."workflow_status" ("executor_id")`],
    },
    {
      name: '20240430090000_tables',
      pg: [
        `create table "${schemaName}"."scheduler_state" ("workflow_fn_name" text not null, "last_run_time" bigint not null, constraint "scheduler_state_pkey" primary key ("workflow_fn_name"))`,
      ],
    },
    {
      name: '20240516004341_application_version',
      pg: [
        `alter table "${schemaName}"."workflow_status" add column "application_version" text, add column "application_id" text`,
      ],
    },
    {
      name: '20240517000000_status_class_config',
      pg: [
        `alter table "${schemaName}"."workflow_status" add column "class_name" varchar(255) default null, add column "config_name" varchar(255) default null`,
      ],
    },
    {
      name: '20240621000000_workflow_tries',
      pg: [`alter table "${schemaName}"."workflow_status" add column "recovery_attempts" bigint default 0`],
    },
    {
      name: '20240924000000_workflowqueue',
      pg: [
        `alter table "${schemaName}"."workflow_status" add column "queue_name" text default null`,
        `create table "${schemaName}"."workflow_queue" ("queue_name" text not null, "workflow_uuid" text not null, "created_at_epoch_ms" bigint not null default (EXTRACT(EPOCH FROM now())*1000)::bigint, "started_at_epoch_ms" bigint, "completed_at_epoch_ms" bigint, constraint "workflow_queue_pkey" primary key ("workflow_uuid"))`,
        `alter table "${schemaName}"."workflow_queue" add constraint "workflow_queue_workflow_uuid_foreign" foreign key ("workflow_uuid") references "${schemaName}"."workflow_status" ("workflow_uuid") on update CASCADE on delete CASCADE`,
      ],
    },
    {
      name: '20241009150000_event_dispatch_kv',
      pg: [
        `create table "${schemaName}"."event_dispatch_kv" ("service_name" text not null, "workflow_fn_name" text not null, "key" text not null, "value" text, "update_seq" decimal(38, 0), "update_time" decimal(38, 15), constraint "event_dispatch_kv_pkey" primary key ("service_name", "workflow_fn_name", "key"))`,
      ],
    },
    {
      name: '20250312171547_function_name_op_outputs',
      pg: [
        `alter table "${schemaName}"."operation_outputs" add column if not exists "function_name" text not null default ''`,
      ],
    },
    {
      name: '20250319190617_add_childid_opoutputs',
      pg: [`alter table "${schemaName}"."operation_outputs" add column "child_workflow_id" text`],
    },
    {
      name: '20252101000000_workflow_queues_executor_id',
      pg: [`alter table "${schemaName}"."workflow_queue" add column "executor_id" text`],
    },
    {
      name: '20252501190959_queue_dedup_id',
      pg: [
        `alter table "${schemaName}"."workflow_queue" add column "deduplication_id" text`,
        `alter table "${schemaName}"."workflow_queue" add constraint "workflow_queue_queue_name_deduplication_id_unique" unique ("queue_name", "deduplication_id")`,
      ],
    },
    {
      name: '20252505000000_workflow_timeout',
      pg: [
        `alter table "${schemaName}"."workflow_status" add column "workflow_timeout_ms" bigint, add column "workflow_deadline_epoch_ms" bigint`,
      ],
    },
    {
      name: '20252512000000_queue_priority',
      pg: [`alter table "${schemaName}"."workflow_queue" add column "priority" int4 not null default '0'`],
    },
    {
      name: '20252523000000_consolidate_inputs',
      pg: [`alter table "${schemaName}"."workflow_status" add column "inputs" text null`],
    },
    {
      name: '20252528000000_consolidate_queues',
      pg: [
        `alter table "${schemaName}"."workflow_status" add column "started_at_epoch_ms" bigint null, add column "deduplication_id" text null, add column "priority" int4 not null default '0'`,
        `alter table "${schemaName}"."workflow_status" add constraint "uq_workflow_status_queue_name_dedup_id" unique ("queue_name", "deduplication_id")`,
        `create index "workflow_status_status_index" on "${schemaName}"."workflow_status" ("status")`,
      ],
    },
    {
      name: '20252806000000_streaming',
      pg: [
        `create table "${schemaName}"."streams" ("workflow_uuid" text not null, "key" text not null, "value" text not null, "offset" int4 not null, constraint "streams_pkey" primary key ("workflow_uuid", "key", "offset"))`,
        // Previous versions may call this "streams_workflow_uuid_foreign".
        `alter table "${schemaName}"."streams" add constraint "streams_workflow_uuid_fkey" foreign key ("workflow_uuid") references "${schemaName}"."workflow_status" ("workflow_uuid") on update CASCADE on delete CASCADE`,
      ],
    },
    {
      name: '20252810000000_partitioned_queues',
      pg: [`alter table "${schemaName}"."workflow_status" add column "queue_partition_key" text`],
    },
    /**
     * Supports the rate-limit COUNT at src/system_database.ts:2078 by aligning the
     * query with a queue_name/status/started_at index so the planner can choose it
     * instead of falling back to the uq_workflow_status_queue_name_dedup_id unique
     * index, which forces a scan across all statuses.
     */
    {
      name: '20252950000000_workflow_status_queue_status_started_index',
      pg: [
        `create index "idx_workflow_status_queue_status_started" on "${schemaName}"."workflow_status" ("queue_name", "status", "started_at_epoch_ms")`,
      ],
    },
    {
      pg: [
        `ALTER TABLE "${schemaName}".workflow_status ADD COLUMN forked_from TEXT;`,
        `create index "idx_workflow_status_forked_from" on "${schemaName}"."workflow_status" ("forked_from")`,
      ],
    },
    {
      pg: [
        `ALTER TABLE "${schemaName}".operation_outputs ADD COLUMN started_at_epoch_ms BIGINT, ADD COLUMN completed_at_epoch_ms BIGINT;`,
      ],
    },
    {
      pg: [`ALTER TABLE "${schemaName}"."workflow_status" ADD COLUMN "owner_xid" TEXT DEFAULT NULL`],
    },
    {
      pg: [
        `
        CREATE TABLE "${schemaName}".workflow_events_history (
            workflow_uuid TEXT NOT NULL,
            function_id INT4 NOT NULL,
            key TEXT NOT NULL,
            value TEXT NOT NULL,
            PRIMARY KEY (workflow_uuid, function_id, key),
            FOREIGN KEY (workflow_uuid) REFERENCES "${schemaName}".workflow_status(workflow_uuid)
                ON UPDATE CASCADE ON DELETE CASCADE
        );
        `,
        `ALTER TABLE "${schemaName}".streams ADD COLUMN function_id INT4 NOT NULL DEFAULT 0;`,
      ],
    },
    {
      pg: [
        `ALTER TABLE "${schemaName}"."workflow_status" ADD COLUMN "parent_workflow_id" TEXT DEFAULT NULL;`,
        `CREATE INDEX "idx_workflow_status_parent_workflow_id" ON "${schemaName}"."workflow_status" ("parent_workflow_id");`,
      ],
    },
    {
      pg: [
        `ALTER TABLE "${schemaName}"."workflow_status" ADD COLUMN "serialization" TEXT DEFAULT NULL`,
        `ALTER TABLE "${schemaName}"."notifications" ADD COLUMN "serialization" TEXT DEFAULT NULL`,
        `ALTER TABLE "${schemaName}"."workflow_events" ADD COLUMN "serialization" TEXT DEFAULT NULL`,
        `ALTER TABLE "${schemaName}"."workflow_events_history" ADD COLUMN "serialization" TEXT DEFAULT NULL`,
        `ALTER TABLE "${schemaName}"."operation_outputs" ADD COLUMN "serialization" TEXT DEFAULT NULL`,
        `ALTER TABLE "${schemaName}"."streams" ADD COLUMN "serialization" TEXT DEFAULT NULL`,
      ],
    },
    {
      pg: [
        `CREATE TABLE "${schemaName}"."workflow_schedules" (
          schedule_id TEXT PRIMARY KEY,
          schedule_name TEXT NOT NULL UNIQUE,
          workflow_name TEXT NOT NULL,
          workflow_class_name TEXT,
          schedule TEXT NOT NULL,
          status TEXT NOT NULL DEFAULT 'ACTIVE',
          context TEXT NOT NULL
        )`,
      ],
    },
    {
      pg: [
        `ALTER TABLE "${schemaName}"."notifications" ADD COLUMN "consumed" BOOLEAN NOT NULL DEFAULT false`,
        `CREATE INDEX "idx_notifications" ON "${schemaName}"."notifications" ("destination_uuid", "topic")`,
      ],
    },
    {
      pg: [
        `CREATE TABLE "${schemaName}"."application_versions" (
          "version_id" TEXT NOT NULL,
          "version_name" TEXT NOT NULL UNIQUE,
          "version_timestamp" BIGINT NOT NULL DEFAULT (EXTRACT(EPOCH FROM now()) * 1000.0)::bigint,
          "created_at" BIGINT NOT NULL DEFAULT (EXTRACT(EPOCH FROM now()) * 1000.0)::bigint,
          CONSTRAINT "application_versions_pkey" PRIMARY KEY ("version_id")
        )`,
      ],
    },
    {
      pg: [
        `CREATE FUNCTION "${schemaName}".enqueue_workflow(
            workflow_name TEXT,
            queue_name TEXT,
            positional_args JSON[] DEFAULT ARRAY[]::JSON[],
            named_args JSON DEFAULT '{}'::JSON,
            class_name TEXT DEFAULT NULL,
            config_name TEXT DEFAULT NULL,
            workflow_id TEXT DEFAULT NULL,
            app_version TEXT DEFAULT NULL,
            timeout_ms BIGINT DEFAULT NULL,
            deadline_epoch_ms BIGINT DEFAULT NULL,
            deduplication_id TEXT DEFAULT NULL,
            priority INTEGER DEFAULT NULL,
            queue_partition_key TEXT DEFAULT NULL
        ) RETURNS TEXT AS $$
        DECLARE
            v_workflow_id TEXT;
            v_serialized_inputs TEXT;
            v_owner_xid TEXT;
            v_now BIGINT;
            v_recovery_attempts INTEGER := 0;
            v_priority INTEGER;
        BEGIN

            -- Validate required parameters
            IF workflow_name IS NULL OR workflow_name = '' THEN
                RAISE EXCEPTION 'Workflow name cannot be null or empty';
            END IF;
            IF queue_name IS NULL OR queue_name = '' THEN
                RAISE EXCEPTION 'Queue name cannot be null or empty';
            END IF;
            IF named_args IS NOT NULL AND jsonb_typeof(named_args::jsonb) != 'object' THEN
                RAISE EXCEPTION 'Named args must be a JSON object';
            END IF;
            IF workflow_id IS NOT NULL AND workflow_id = '' THEN
                RAISE EXCEPTION 'Workflow ID cannot be an empty string if provided.';
            END IF;

            v_workflow_id := COALESCE(workflow_id, gen_random_uuid()::TEXT);
            v_owner_xid := gen_random_uuid()::TEXT;
            v_priority := COALESCE(priority, 0);
            v_serialized_inputs := json_build_object(
                'positionalArgs', positional_args,
                'namedArgs', named_args
            )::TEXT;
            v_now := EXTRACT(epoch FROM now()) * 1000;

            INSERT INTO "${schemaName}".workflow_status (
                workflow_uuid, status, inputs,
                name, class_name, config_name,
                queue_name, deduplication_id, priority, queue_partition_key,
                application_version,
                created_at, updated_at, recovery_attempts,
                workflow_timeout_ms, workflow_deadline_epoch_ms,
                parent_workflow_id, owner_xid, serialization
            ) VALUES (
                v_workflow_id, 'ENQUEUED', v_serialized_inputs,
                workflow_name, class_name, config_name,
                queue_name, deduplication_id, v_priority, queue_partition_key,
                app_version,
                v_now, v_now, v_recovery_attempts,
                timeout_ms, deadline_epoch_ms,
                NULL, v_owner_xid, 'portable_json'
            )
            ON CONFLICT (workflow_uuid)
            DO UPDATE SET
                updated_at = EXCLUDED.updated_at;

            RETURN v_workflow_id;

        EXCEPTION
            WHEN unique_violation THEN
                RAISE EXCEPTION 'DBOS queue duplicated'
                   USING DETAIL = format('Workflow %s with queue %s and deduplication ID %s already exists', v_workflow_id, queue_name, deduplication_id),
                        ERRCODE = 'unique_violation';
        END;
        $$ LANGUAGE plpgsql;`,
        `CREATE FUNCTION "${schemaName}".send_message(
            destination_id TEXT,
            message JSON,
            topic TEXT DEFAULT NULL,
            message_id TEXT DEFAULT NULL
        ) RETURNS VOID AS $$
        DECLARE
            v_topic TEXT := COALESCE(topic, '__null__topic__');
            v_message_id TEXT := COALESCE(message_id, gen_random_uuid()::TEXT);
        BEGIN
            INSERT INTO "${schemaName}".notifications (
                destination_uuid, topic, message, message_uuid, serialization
            ) VALUES (
                destination_id, v_topic, message, v_message_id, 'portable_json'
            )
            ON CONFLICT (message_uuid) DO NOTHING;
        EXCEPTION
            WHEN foreign_key_violation THEN
                RAISE EXCEPTION 'DBOS non-existent workflow'
                   USING DETAIL = format('Destination workflow %s does not exist', destination_id),
                        ERRCODE = 'foreign_key_violation';
        END;
        $$ LANGUAGE plpgsql;`,
      ],
    },
    {
      pg: [
        `ALTER TABLE "${schemaName}"."workflow_schedules" ADD COLUMN "last_fired_at" TEXT DEFAULT NULL`,
        `ALTER TABLE "${schemaName}"."workflow_schedules" ADD COLUMN "automatic_backfill" BOOLEAN NOT NULL DEFAULT FALSE`,
        `ALTER TABLE "${schemaName}"."workflow_schedules" ADD COLUMN "cron_timezone" TEXT DEFAULT NULL`,
      ],
    },
    {
      pg: [
        `ALTER TABLE "${schemaName}"."workflow_status" ADD COLUMN "delay_until_epoch_ms" BIGINT DEFAULT NULL`,
        `CREATE INDEX "idx_workflow_status_delayed" ON "${schemaName}"."workflow_status" ("delay_until_epoch_ms") WHERE status = 'DELAYED'`,
      ],
    },
    {
      pg: [`ALTER TABLE "${schemaName}"."workflow_schedules" ADD COLUMN "queue_name" TEXT DEFAULT NULL`],
    },
    {
      pg: [`ALTER TABLE "${schemaName}"."workflow_status" ADD COLUMN "was_forked_from" BOOLEAN NOT NULL DEFAULT FALSE`],
    },
    {
      pg: [
        `CREATE INDEX "idx_operation_outputs_completed_at_function_name" ON "${schemaName}"."operation_outputs" ("completed_at_epoch_ms", "function_name")`,
      ],
    },
    {
      pg: isCockroach
        ? []
        : [
            `ALTER FUNCTION "${schemaName}".enqueue_workflow(
            TEXT, TEXT, JSON[], JSON, TEXT, TEXT, TEXT, TEXT, BIGINT, BIGINT, TEXT, INTEGER, TEXT
        ) SET search_path = pg_catalog, pg_temp;`,
            `ALTER FUNCTION "${schemaName}".send_message(
            TEXT, JSON, TEXT, TEXT
        ) SET search_path = pg_catalog, pg_temp;`,
            ...(useListenNotify
              ? [
                  `ALTER FUNCTION "${schemaName}".notifications_function() SET search_path = pg_catalog, pg_temp;`,
                  `ALTER FUNCTION "${schemaName}".workflow_events_function() SET search_path = pg_catalog, pg_temp;`,
                ]
              : []),
          ],
    },
    {
      pg: [
        `CREATE TABLE "${schemaName}"."queues" (
          "queue_id" TEXT PRIMARY KEY DEFAULT gen_random_uuid()::TEXT,
          "name" TEXT NOT NULL UNIQUE,
          "concurrency" INT4,
          "worker_concurrency" INT4,
          "rate_limit_max" INT4,
          "rate_limit_period_sec" DOUBLE PRECISION,
          "priority_enabled" BOOLEAN NOT NULL DEFAULT FALSE,
          "partition_queue" BOOLEAN NOT NULL DEFAULT FALSE,
          "polling_interval_sec" DOUBLE PRECISION NOT NULL DEFAULT 1.0,
          "created_at" BIGINT NOT NULL DEFAULT (EXTRACT(EPOCH FROM now()) * 1000.0)::bigint,
          "updated_at" BIGINT NOT NULL DEFAULT (EXTRACT(EPOCH FROM now()) * 1000.0)::bigint
        )`,
      ],
    },
    // Migrations below replace broad indexes on workflow_status with partial
    // indexes targeted at individual query patterns (recovery, troubleshooting,
    // dequeue, rate-limit count). Each index DDL runs CONCURRENTLY on Postgres
    // for safe online deployment; CockroachDB ignores the keyword.
    {
      online: true,
      pg: [`DROP INDEX ${c} IF EXISTS "${schemaName}"."idx_workflow_status_forked_from"`],
    },
    {
      online: true,
      pg: [
        `CREATE INDEX ${c} IF NOT EXISTS "idx_workflow_status_forked_from" ON "${schemaName}"."workflow_status" ("forked_from") WHERE "forked_from" IS NOT NULL`,
      ],
    },
    {
      online: true,
      pg: [`DROP INDEX ${c} IF EXISTS "${schemaName}"."idx_workflow_status_parent_workflow_id"`],
    },
    {
      online: true,
      pg: [
        `CREATE INDEX ${c} IF NOT EXISTS "idx_workflow_status_parent_workflow_id" ON "${schemaName}"."workflow_status" ("parent_workflow_id") WHERE "parent_workflow_id" IS NOT NULL`,
      ],
    },
    {
      online: true,
      pg: [`DROP INDEX ${c} IF EXISTS "${schemaName}"."workflow_status_executor_id_index"`],
    },
    {
      online: true,
      pg: [
        `CREATE UNIQUE INDEX ${c} IF NOT EXISTS "uq_workflow_status_dedup_id" ON "${schemaName}"."workflow_status" ("queue_name", "deduplication_id") WHERE "deduplication_id" IS NOT NULL`,
      ],
    },
    {
      // CockroachDB stores `UNIQUE (...)` constraints as unique indexes, so
      // they must be dropped with DROP INDEX rather than ALTER TABLE DROP CONSTRAINT.
      pg: isCockroach
        ? [`DROP INDEX IF EXISTS "${schemaName}"."uq_workflow_status_queue_name_dedup_id" CASCADE`]
        : [
            `ALTER TABLE "${schemaName}"."workflow_status" DROP CONSTRAINT IF EXISTS "uq_workflow_status_queue_name_dedup_id"`,
          ],
    },
    {
      online: true,
      pg: [
        `CREATE INDEX ${c} IF NOT EXISTS "idx_workflow_status_pending" ON "${schemaName}"."workflow_status" ("created_at") WHERE "status" = 'PENDING'`,
      ],
    },
    {
      online: true,
      pg: [
        `CREATE INDEX ${c} IF NOT EXISTS "idx_workflow_status_failed" ON "${schemaName}"."workflow_status" ("status", "created_at") WHERE "status" IN ('ERROR', 'CANCELLED', 'MAX_RECOVERY_ATTEMPTS_EXCEEDED')`,
      ],
    },
    {
      online: true,
      pg: [`DROP INDEX ${c} IF EXISTS "${schemaName}"."workflow_status_status_index"`],
    },
    {
      online: true,
      pg: [
        `CREATE INDEX ${c} IF NOT EXISTS "idx_workflow_status_in_flight" ON "${schemaName}"."workflow_status" ("queue_name", "status", "priority", "created_at") WHERE "status" IN ('ENQUEUED', 'PENDING')`,
      ],
    },
    {
      pg: [
        `ALTER TABLE "${schemaName}"."workflow_status" ADD COLUMN IF NOT EXISTS "rate_limited" BOOLEAN NOT NULL DEFAULT FALSE`,
      ],
    },
    {
      online: true,
      pg: [
        `CREATE INDEX ${c} IF NOT EXISTS "idx_workflow_status_rate_limited" ON "${schemaName}"."workflow_status" ("queue_name", "started_at_epoch_ms") WHERE "rate_limited" = TRUE`,
      ],
    },
    {
      online: true,
      pg: [`DROP INDEX ${c} IF EXISTS "${schemaName}"."idx_workflow_status_queue_status_started"`],
    },
    // ADD COLUMN with no default is catalog-only; the partial index built in
    // the same transaction covers zero rows, so no CONCURRENTLY is needed.
    {
      pg: [
        `ALTER TABLE "${schemaName}"."workflow_status" ADD COLUMN IF NOT EXISTS "completed_at" BIGINT`,
        `CREATE INDEX IF NOT EXISTS "idx_workflow_status_completed_at" ON "${schemaName}"."workflow_status" ("completed_at") WHERE "completed_at" IS NOT NULL`,
      ],
    },
    {
      online: true,
      pg: [
        `CREATE INDEX ${c} IF NOT EXISTS "idx_workflow_status_started_at" ON "${schemaName}"."workflow_status" ("started_at_epoch_ms") WHERE "started_at_epoch_ms" IS NOT NULL`,
      ],
    },
    {
      pg: [
        `DROP FUNCTION IF EXISTS "${schemaName}".enqueue_workflow(
            TEXT, TEXT, JSON[], JSON, TEXT, TEXT, TEXT, TEXT, BIGINT, BIGINT, TEXT, INTEGER, TEXT
        )`,
        `CREATE OR REPLACE FUNCTION "${schemaName}".enqueue_workflow(
            workflow_name TEXT,
            queue_name TEXT,
            positional_args JSON[] DEFAULT ARRAY[]::JSON[],
            named_args JSON DEFAULT '{}'::JSON,
            class_name TEXT DEFAULT NULL,
            config_name TEXT DEFAULT NULL,
            workflow_id TEXT DEFAULT NULL,
            app_version TEXT DEFAULT NULL,
            timeout_ms BIGINT DEFAULT NULL,
            deadline_epoch_ms BIGINT DEFAULT NULL,
            deduplication_id TEXT DEFAULT NULL,
            priority INT4 DEFAULT NULL,
            queue_partition_key TEXT DEFAULT NULL,
            authenticated_user TEXT DEFAULT NULL,
            authenticated_roles TEXT DEFAULT NULL,
            delay_until_epoch_ms BIGINT DEFAULT NULL
        ) RETURNS TEXT AS $$
        DECLARE
            v_workflow_id TEXT;
            v_serialized_inputs TEXT;
            v_owner_xid TEXT;
            v_now BIGINT;
            v_recovery_attempts INT4 := 0;
            v_priority INT4;
            v_status TEXT;
        BEGIN

            -- Validate required parameters
            IF workflow_name IS NULL OR workflow_name = '' THEN
                RAISE EXCEPTION 'Workflow name cannot be null or empty';
            END IF;
            IF queue_name IS NULL OR queue_name = '' THEN
                RAISE EXCEPTION 'Queue name cannot be null or empty';
            END IF;
            IF named_args IS NOT NULL AND jsonb_typeof(named_args::jsonb) != 'object' THEN
                RAISE EXCEPTION 'Named args must be a JSON object';
            END IF;
            IF workflow_id IS NOT NULL AND workflow_id = '' THEN
                RAISE EXCEPTION 'Workflow ID cannot be an empty string if provided.';
            END IF;
            IF delay_until_epoch_ms IS NOT NULL AND delay_until_epoch_ms < 0 THEN
                RAISE EXCEPTION 'delay_until_epoch_ms must be >= 0';
            END IF;

            v_workflow_id := COALESCE(workflow_id, gen_random_uuid()::TEXT);
            v_owner_xid := gen_random_uuid()::TEXT;
            v_priority := COALESCE(priority, 0);
            v_serialized_inputs := json_build_object(
                'positionalArgs', positional_args,
                'namedArgs', named_args
            )::TEXT;
            v_now := EXTRACT(epoch FROM now()) * 1000;
            v_status := CASE WHEN delay_until_epoch_ms IS NULL THEN 'ENQUEUED' ELSE 'DELAYED' END;

            INSERT INTO "${schemaName}".workflow_status (
                workflow_uuid, status, inputs,
                name, class_name, config_name,
                queue_name, deduplication_id, priority, queue_partition_key,
                application_version,
                created_at, updated_at, recovery_attempts,
                workflow_timeout_ms, workflow_deadline_epoch_ms,
                parent_workflow_id, owner_xid, serialization,
                authenticated_user, authenticated_roles,
                delay_until_epoch_ms
            ) VALUES (
                v_workflow_id, v_status, v_serialized_inputs,
                workflow_name, class_name, config_name,
                queue_name, deduplication_id, v_priority, queue_partition_key,
                app_version,
                v_now, v_now, v_recovery_attempts,
                timeout_ms, deadline_epoch_ms,
                NULL, v_owner_xid, 'portable_json',
                authenticated_user, authenticated_roles,
                delay_until_epoch_ms
            )
            ON CONFLICT (workflow_uuid)
            DO UPDATE SET
                updated_at = EXCLUDED.updated_at;

            RETURN v_workflow_id;

        EXCEPTION
            WHEN unique_violation THEN
                RAISE EXCEPTION 'DBOS queue duplicated'
                   USING DETAIL = format('Workflow %s with queue %s and deduplication ID %s already exists', v_workflow_id, queue_name, deduplication_id),
                        ERRCODE = 'unique_violation';
        END;
        $$ LANGUAGE plpgsql;`,
        ...(isCockroach
          ? []
          : [
              `ALTER FUNCTION "${schemaName}".enqueue_workflow(
            TEXT, TEXT, JSON[], JSON, TEXT, TEXT, TEXT, TEXT, BIGINT, BIGINT, TEXT, INT4, TEXT, TEXT, TEXT, BIGINT
        ) SET search_path = pg_catalog, pg_temp`,
            ]),
      ],
    },
    {
      name: '20250527_streams_trigger',
      // Notify a blocked stream reader as soon as a value is written, mirroring
      // the notifications/workflow_events triggers above. Gated on useListenNotify
      // only: deployments without LISTEN/NOTIFY (e.g. CockroachDB) use polling.
      pg: useListenNotify
        ? [
            `
    CREATE OR REPLACE FUNCTION "${schemaName}".streams_function() RETURNS TRIGGER AS $$
    DECLARE
        payload text := NEW.workflow_uuid || '::' || NEW.key;
    BEGIN
        PERFORM pg_notify('dbos_streams_channel', payload);
        RETURN NEW;
    END;
    $$ LANGUAGE plpgsql;

    ALTER FUNCTION "${schemaName}".streams_function() SET search_path = pg_catalog, pg_temp;

    DROP TRIGGER IF EXISTS dbos_streams_trigger ON "${schemaName}".streams;
    CREATE TRIGGER dbos_streams_trigger
    AFTER INSERT ON "${schemaName}".streams
    FOR EACH ROW EXECUTE FUNCTION "${schemaName}".streams_function();
  `,
          ]
        : [],
    },
    // ADD COLUMN with no default is catalog-only; the GIN index built in the same
    // transaction covers zero rows, so no CONCURRENTLY is needed. The index serves
    // containment (@>) filters on workflow attributes; on CockroachDB, USING GIN
    // creates an inverted index.
    {
      pg: [
        `ALTER TABLE "${schemaName}"."workflow_status" ADD COLUMN IF NOT EXISTS "attributes" JSONB`,
        `CREATE INDEX IF NOT EXISTS "idx_workflow_status_attributes" ON "${schemaName}"."workflow_status" USING GIN ("attributes") WHERE "attributes" IS NOT NULL`,
      ],
    },
    // ADD COLUMN with no default is catalog-only; the partial index built in the
    // same transaction covers zero rows (no existing row has a non-NULL
    // schedule_name), so no CONCURRENTLY is needed. The index serves filters on
    // the named schedule that enqueued a workflow.
    {
      pg: [
        `ALTER TABLE "${schemaName}"."workflow_status" ADD COLUMN IF NOT EXISTS "schedule_name" TEXT`,
        `CREATE INDEX IF NOT EXISTS "idx_workflow_status_schedule_name" ON "${schemaName}"."workflow_status" ("schedule_name") WHERE "schedule_name" IS NOT NULL`,
      ],
    },
    // Debounce support: an absolute cap on how far bounces may extend a delayed
    // workflow's delay, and a flag marking the deduplication ID as a debounce key
    // to clear on the DELAYED->ENQUEUED transition.
    {
      pg: [
        `ALTER TABLE "${schemaName}"."workflow_status" ADD COLUMN IF NOT EXISTS "debounce_deadline_epoch_ms" BIGINT DEFAULT NULL`,
        `ALTER TABLE "${schemaName}"."workflow_status" ADD COLUMN IF NOT EXISTS "is_debounced" BOOLEAN NOT NULL DEFAULT FALSE`,
      ],
    },
    // Drop the per-row streams NOTIFY trigger (added above); notifications are now coalesced off the write path. Gated on useListenNotify like the trigger.
    {
      name: '20250714_drop_streams_trigger',
      pg: useListenNotify
        ? [
            `DROP TRIGGER IF EXISTS dbos_streams_trigger ON "${schemaName}".streams`,
            `DROP FUNCTION IF EXISTS "${schemaName}".streams_function()`,
          ]
        : [],
    },
    // Drop the per-row workflow_events NOTIFY trigger; event writes are now coalesced off the write path. The notifications trigger is kept: messages can be sent from anywhere, including processes with no notifier to buffer them. Gated on useListenNotify like the trigger.
    {
      name: '20250716_drop_workflow_events_trigger',
      pg: useListenNotify
        ? [
            `DROP TRIGGER IF EXISTS dbos_workflow_events_trigger ON "${schemaName}".workflow_events`,
            `DROP FUNCTION IF EXISTS "${schemaName}".workflow_events_function()`,
          ]
        : [],
    },
    {
      name: '20250721_workflow_status_partition_dequeue_index',
      online: true,
      pg: [
        `CREATE INDEX ${c} IF NOT EXISTS "idx_workflow_status_partition_dequeue" ON "${schemaName}"."workflow_status" ("queue_name", "status", "queue_partition_key", "priority", "created_at") WHERE "status" IN ('ENQUEUED', 'PENDING') AND "queue_partition_key" IS NOT NULL`,
      ],
    },
    // Trailing workflow ID totalizes the dequeue order; built before the old index is dropped so no window is left without one.
    {
      name: '20250723_workflow_status_partition_dequeue_index_v2',
      online: true,
      pg: [
        `CREATE INDEX ${c} IF NOT EXISTS "idx_workflow_status_partition_dequeue_v2" ON "${schemaName}"."workflow_status" ("queue_name", "status", "queue_partition_key", "priority", "created_at", "workflow_uuid") WHERE "status" IN ('ENQUEUED', 'PENDING') AND "queue_partition_key" IS NOT NULL`,
      ],
    },
    // Superseded by idx_workflow_status_partition_dequeue_v2.
    {
      name: '20250723_drop_workflow_status_partition_dequeue_index',
      online: true,
      pg: [`DROP INDEX ${c} IF EXISTS "${schemaName}"."idx_workflow_status_partition_dequeue"`],
    },
    // Long-abandoned tables whose contents moved onto workflow_status; dropping them leaves the schema identical to every other SDK's at the shared base.
    {
      name: '20250725_drop_consolidated_tables',
      pg: [
        `DROP TABLE IF EXISTS "${schemaName}"."workflow_inputs"`,
        `DROP TABLE IF EXISTS "${schemaName}"."workflow_queue"`,
        `DROP TABLE IF EXISTS "${schemaName}"."scheduler_state"`,
      ],
    },
  ];

  return [...padToSharedBase(history), ...sharedMigrations(schemaName, isCockroach)];
}

/**
 * Migrations from SHARED_MIGRATION_BASE on, defined identically by every SDK at the
 * same index so applications in different languages can share a system database.
 */
function sharedMigrations(schemaName: string, isCockroach: boolean): DBMigration[] {
  return [
    // NULL means unclaimed: any application may read and claim the row. One table per migration, so a blocked table does not hold the others' locks.
    {
      name: '100_workflow_status_application_name',
      pg: [
        `ALTER TABLE "${schemaName}"."workflow_status" ADD COLUMN IF NOT EXISTS "application_name" TEXT DEFAULT NULL`,
      ],
    },
    {
      name: '101_queues_application_name',
      pg: [`ALTER TABLE "${schemaName}"."queues" ADD COLUMN IF NOT EXISTS "application_name" TEXT DEFAULT NULL`],
    },
    {
      name: '102_workflow_schedules_application_name',
      pg: [
        `ALTER TABLE "${schemaName}"."workflow_schedules" ADD COLUMN IF NOT EXISTS "application_name" TEXT DEFAULT NULL`,
      ],
    },
    {
      name: '103_application_versions_application_name',
      pg: [
        `ALTER TABLE "${schemaName}"."application_versions" ADD COLUMN IF NOT EXISTS "application_name" TEXT DEFAULT NULL`,
      ],
    },
    {
      name: '104_operation_outputs_application_name',
      pg: [
        `ALTER TABLE "${schemaName}"."operation_outputs" ADD COLUMN IF NOT EXISTS "application_name" TEXT DEFAULT NULL`,
      ],
    },
    // Callers omitting the trailing application_name enqueue an unclaimed workflow.
    {
      name: '105_enqueue_workflow_application_name',
      pg: [
        `DROP FUNCTION IF EXISTS "${schemaName}".enqueue_workflow(
    TEXT, TEXT, JSON[], JSON, TEXT, TEXT, TEXT, TEXT, BIGINT, BIGINT, TEXT, INT4, TEXT, TEXT, TEXT, BIGINT
)`,
        `CREATE OR REPLACE FUNCTION "${schemaName}".enqueue_workflow(
    workflow_name TEXT,
    queue_name TEXT,
    positional_args JSON[] DEFAULT ARRAY[]::JSON[],
    named_args JSON DEFAULT '{}'::JSON,
    class_name TEXT DEFAULT NULL,
    config_name TEXT DEFAULT NULL,
    workflow_id TEXT DEFAULT NULL,
    app_version TEXT DEFAULT NULL,
    timeout_ms BIGINT DEFAULT NULL,
    deadline_epoch_ms BIGINT DEFAULT NULL,
    deduplication_id TEXT DEFAULT NULL,
    priority INT4 DEFAULT NULL,
    queue_partition_key TEXT DEFAULT NULL,
    authenticated_user TEXT DEFAULT NULL,
    authenticated_roles TEXT DEFAULT NULL,
    delay_until_epoch_ms BIGINT DEFAULT NULL,
    application_name TEXT DEFAULT NULL
) RETURNS TEXT AS $$
DECLARE
    v_workflow_id TEXT;
    v_serialized_inputs TEXT;
    v_owner_xid TEXT;
    v_now BIGINT;
    v_recovery_attempts INT4 := 0;
    v_priority INT4;
    v_status TEXT;
BEGIN

    -- Validate required parameters
    IF workflow_name IS NULL OR workflow_name = '' THEN
        RAISE EXCEPTION 'Workflow name cannot be null or empty';
    END IF;
    IF queue_name IS NULL OR queue_name = '' THEN
        RAISE EXCEPTION 'Queue name cannot be null or empty';
    END IF;
    IF named_args IS NOT NULL AND jsonb_typeof(named_args::jsonb) != 'object' THEN
        RAISE EXCEPTION 'Named args must be a JSON object';
    END IF;
    IF workflow_id IS NOT NULL AND workflow_id = '' THEN
        RAISE EXCEPTION 'Workflow ID cannot be an empty string if provided.';
    END IF;
    IF delay_until_epoch_ms IS NOT NULL AND delay_until_epoch_ms < 0 THEN
        RAISE EXCEPTION 'delay_until_epoch_ms must be >= 0';
    END IF;

    v_workflow_id := COALESCE(workflow_id, gen_random_uuid()::TEXT);
    v_owner_xid := gen_random_uuid()::TEXT;
    v_priority := COALESCE(priority, 0);
    v_serialized_inputs := json_build_object(
        'positionalArgs', positional_args,
        'namedArgs', named_args
    )::TEXT;
    v_now := EXTRACT(epoch FROM now()) * 1000;
    v_status := CASE WHEN delay_until_epoch_ms IS NULL THEN 'ENQUEUED' ELSE 'DELAYED' END;

    INSERT INTO "${schemaName}".workflow_status (
        workflow_uuid, status, inputs,
        name, class_name, config_name,
        queue_name, deduplication_id, priority, queue_partition_key,
        application_version,
        created_at, updated_at, recovery_attempts,
        workflow_timeout_ms, workflow_deadline_epoch_ms,
        parent_workflow_id, owner_xid, serialization,
        authenticated_user, authenticated_roles,
        delay_until_epoch_ms, application_name
    ) VALUES (
        v_workflow_id, v_status, v_serialized_inputs,
        workflow_name, class_name, config_name,
        queue_name, deduplication_id, v_priority, queue_partition_key,
        app_version,
        v_now, v_now, v_recovery_attempts,
        timeout_ms, deadline_epoch_ms,
        NULL, v_owner_xid, 'portable_json',
        authenticated_user, authenticated_roles,
        delay_until_epoch_ms, application_name
    )
    ON CONFLICT (workflow_uuid)
    DO UPDATE SET
        updated_at = EXCLUDED.updated_at;

    RETURN v_workflow_id;

EXCEPTION
    WHEN unique_violation THEN
        RAISE EXCEPTION 'DBOS queue duplicated'
            USING DETAIL = format('Workflow %s with queue %s and deduplication ID %s already exists', v_workflow_id, queue_name, deduplication_id),
                ERRCODE = 'unique_violation';
END;
$$ LANGUAGE plpgsql;`,
        ...(isCockroach
          ? []
          : [
              `ALTER FUNCTION "${schemaName}".enqueue_workflow(
    TEXT, TEXT, JSON[], JSON, TEXT, TEXT, TEXT, TEXT, BIGINT, BIGINT, TEXT, INT4, TEXT, TEXT, TEXT, BIGINT, TEXT
) SET search_path = pg_catalog, pg_temp`,
            ]),
      ],
    },
    // Half of the key replacing version_name's global uniqueness, which will be dropped in a future version.
    {
      name: '106_application_versions_owner_key',
      pg: [
        `CREATE UNIQUE INDEX IF NOT EXISTS "uq_application_versions_owner_version"
    ON "${schemaName}"."application_versions" ("application_name", "version_name")
    WHERE "application_name" IS NOT NULL`,
      ],
    },
    // The other half, unclaimed rows counting as one owner. Online because every pre-upgrade row is unclaimed, so this one indexes them all.
    {
      name: '107_application_versions_unclaimed_key',
      online: true,
      pg: [
        `CREATE UNIQUE INDEX ${isCockroach ? '' : 'CONCURRENTLY'} IF NOT EXISTS "uq_application_versions_unclaimed_version"
    ON "${schemaName}"."application_versions" ("version_name")
    WHERE "application_name" IS NULL`,
      ],
    },
    // Any of these being set partitions the queue; each applies per partition.
    {
      name: '108_queue_partition_limits',
      pg: [
        `ALTER TABLE "${schemaName}"."queues" ADD COLUMN IF NOT EXISTS "partition_concurrency" INT4 DEFAULT NULL`,
        `ALTER TABLE "${schemaName}"."queues" ADD COLUMN IF NOT EXISTS "partition_worker_concurrency" INT4 DEFAULT NULL`,
        `ALTER TABLE "${schemaName}"."queues" ADD COLUMN IF NOT EXISTS "partition_rate_limit_max" INT4 DEFAULT NULL`,
        `ALTER TABLE "${schemaName}"."queues" ADD COLUMN IF NOT EXISTS "partition_rate_limit_period_sec" DOUBLE PRECISION DEFAULT NULL`,
      ],
    },
    // Payloads move off workflow_status so a status update no longer rewrites a large input.
    {
      name: '109_workflow_payload_tables',
      pg: [
        `CREATE TABLE IF NOT EXISTS "${schemaName}"."workflow_input" (
    workflow_uuid TEXT NOT NULL PRIMARY KEY,
    inputs TEXT,
    retention_timestamp BIGINT NOT NULL DEFAULT (EXTRACT(epoch FROM now()) * 1000.0)::bigint
)`,
        `CREATE TABLE IF NOT EXISTS "${schemaName}"."workflow_output" (
    workflow_uuid TEXT NOT NULL PRIMARY KEY,
    output TEXT,
    error TEXT,
    retention_timestamp BIGINT NOT NULL DEFAULT (EXTRACT(epoch FROM now()) * 1000.0)::bigint
)`,
        `CREATE INDEX IF NOT EXISTS "idx_workflow_input_retention"
    ON "${schemaName}"."workflow_input" ("retention_timestamp")`,
        `CREATE INDEX IF NOT EXISTS "idx_workflow_output_retention"
    ON "${schemaName}"."workflow_output" ("retention_timestamp")`,
      ],
    },
    // Sweep order only: the payload sweep deletes by absence of a status row, so this bounds a round rather than deciding what it may delete.
    {
      name: '110_operation_outputs_retention_timestamp',
      pg: [
        `ALTER TABLE "${schemaName}"."operation_outputs"
    ADD COLUMN IF NOT EXISTS "retention_timestamp" BIGINT NOT NULL DEFAULT (EXTRACT(epoch FROM now()) * 1000.0)::bigint`,
      ],
    },
    {
      name: '111_operation_outputs_retention_index',
      online: true,
      pg: [
        `CREATE INDEX ${isCockroach ? '' : 'CONCURRENTLY'} IF NOT EXISTS "idx_operation_outputs_retention"
    ON "${schemaName}"."operation_outputs" ("retention_timestamp")`,
      ],
    },
    // Steps are reclaimed by the payload sweep now, so the cascade that used to do it is gone.
    // Both names are dropped: this SDK created the constraint under the knex name, other SDKs under the Postgres default.
    {
      name: '112_drop_operation_outputs_foreign_key',
      pg: [
        `ALTER TABLE "${schemaName}"."operation_outputs"
    DROP CONSTRAINT IF EXISTS "operation_outputs_workflow_uuid_foreign"`,
        `ALTER TABLE "${schemaName}"."operation_outputs"
    DROP CONSTRAINT IF EXISTS "operation_outputs_workflow_uuid_fkey"`,
      ],
    },
    // Same signature as 105, so no DROP is needed; the body gains the workflow_input write.
    {
      name: '113_enqueue_workflow_split_input',
      pg: [
        `CREATE OR REPLACE FUNCTION "${schemaName}".enqueue_workflow(
    workflow_name TEXT,
    queue_name TEXT,
    positional_args JSON[] DEFAULT ARRAY[]::JSON[],
    named_args JSON DEFAULT '{}'::JSON,
    class_name TEXT DEFAULT NULL,
    config_name TEXT DEFAULT NULL,
    workflow_id TEXT DEFAULT NULL,
    app_version TEXT DEFAULT NULL,
    timeout_ms BIGINT DEFAULT NULL,
    deadline_epoch_ms BIGINT DEFAULT NULL,
    deduplication_id TEXT DEFAULT NULL,
    priority INT4 DEFAULT NULL,
    queue_partition_key TEXT DEFAULT NULL,
    authenticated_user TEXT DEFAULT NULL,
    authenticated_roles TEXT DEFAULT NULL,
    delay_until_epoch_ms BIGINT DEFAULT NULL,
    application_name TEXT DEFAULT NULL
) RETURNS TEXT AS $$
DECLARE
    v_workflow_id TEXT;
    v_serialized_inputs TEXT;
    v_owner_xid TEXT;
    v_now BIGINT;
    v_recovery_attempts INT4 := 0;
    v_priority INT4;
    v_status TEXT;
BEGIN

    -- Validate required parameters
    IF workflow_name IS NULL OR workflow_name = '' THEN
        RAISE EXCEPTION 'Workflow name cannot be null or empty';
    END IF;
    IF queue_name IS NULL OR queue_name = '' THEN
        RAISE EXCEPTION 'Queue name cannot be null or empty';
    END IF;
    IF named_args IS NOT NULL AND jsonb_typeof(named_args::jsonb) != 'object' THEN
        RAISE EXCEPTION 'Named args must be a JSON object';
    END IF;
    IF workflow_id IS NOT NULL AND workflow_id = '' THEN
        RAISE EXCEPTION 'Workflow ID cannot be an empty string if provided.';
    END IF;
    IF delay_until_epoch_ms IS NOT NULL AND delay_until_epoch_ms < 0 THEN
        RAISE EXCEPTION 'delay_until_epoch_ms must be >= 0';
    END IF;

    v_workflow_id := COALESCE(workflow_id, gen_random_uuid()::TEXT);
    v_owner_xid := gen_random_uuid()::TEXT;
    v_priority := COALESCE(priority, 0);
    v_serialized_inputs := json_build_object(
        'positionalArgs', positional_args,
        'namedArgs', named_args
    )::TEXT;
    v_now := EXTRACT(epoch FROM now()) * 1000;
    v_status := CASE WHEN delay_until_epoch_ms IS NULL THEN 'ENQUEUED' ELSE 'DELAYED' END;

    INSERT INTO "${schemaName}".workflow_status (
        workflow_uuid, status,
        name, class_name, config_name,
        queue_name, deduplication_id, priority, queue_partition_key,
        application_version,
        created_at, updated_at, recovery_attempts,
        workflow_timeout_ms, workflow_deadline_epoch_ms,
        parent_workflow_id, owner_xid, serialization,
        authenticated_user, authenticated_roles,
        delay_until_epoch_ms, application_name
    ) VALUES (
        v_workflow_id, v_status,
        workflow_name, class_name, config_name,
        queue_name, deduplication_id, v_priority, queue_partition_key,
        app_version,
        v_now, v_now, v_recovery_attempts,
        timeout_ms, deadline_epoch_ms,
        NULL, v_owner_xid, 'portable_json',
        authenticated_user, authenticated_roles,
        delay_until_epoch_ms, application_name
    )
    ON CONFLICT (workflow_uuid)
    DO UPDATE SET
        updated_at = EXCLUDED.updated_at;

    INSERT INTO "${schemaName}".workflow_input (
        workflow_uuid, inputs, retention_timestamp
    ) VALUES (
        v_workflow_id, v_serialized_inputs, v_now
    )
    ON CONFLICT (workflow_uuid) DO NOTHING;

    RETURN v_workflow_id;

EXCEPTION
    WHEN unique_violation THEN
        RAISE EXCEPTION 'DBOS queue duplicated'
            USING DETAIL = format('Workflow %s with queue %s and deduplication ID %s already exists', v_workflow_id, queue_name, deduplication_id),
                ERRCODE = 'unique_violation';
END;
$$ LANGUAGE plpgsql;`,
        ...(isCockroach
          ? []
          : [
              `ALTER FUNCTION "${schemaName}".enqueue_workflow(
    TEXT, TEXT, JSON[], JSON, TEXT, TEXT, TEXT, TEXT, BIGINT, BIGINT, TEXT, INT4, TEXT, TEXT, TEXT, BIGINT, TEXT
) SET search_path = pg_catalog, pg_temp`,
            ]),
      ],
    },
    // Duplicate of idx_workflow_topic, which covers the same columns in the same order.
    {
      name: '114_drop_idx_notifications',
      online: true,
      pg: [`DROP INDEX ${isCockroach ? '' : 'CONCURRENTLY'} IF EXISTS "${schemaName}"."idx_notifications"`],
    },
    // application_name is INCLUDEd, not a key column: app-scoped counts run index-only without inviting a BitmapOr on it.
    {
      name: '115_workflow_status_in_flight_index_v2',
      online: true,
      pg: [
        `CREATE INDEX ${isCockroach ? '' : 'CONCURRENTLY'} IF NOT EXISTS "idx_workflow_status_in_flight_v2" ON "${schemaName}"."workflow_status" ("queue_name", "status", "priority", "created_at") INCLUDE ("application_name") WHERE "status" IN ('ENQUEUED', 'PENDING')`,
      ],
    },
    // Superseded by idx_workflow_status_in_flight_v2.
    {
      name: '116_drop_workflow_status_in_flight_index',
      online: true,
      pg: [`DROP INDEX ${isCockroach ? '' : 'CONCURRENTLY'} IF EXISTS "${schemaName}"."idx_workflow_status_in_flight"`],
    },
    // INCLUDEs application_name, as idx_workflow_status_in_flight_v2 does.
    {
      name: '117_workflow_status_partition_dequeue_index_v3',
      online: true,
      pg: [
        `CREATE INDEX ${isCockroach ? '' : 'CONCURRENTLY'} IF NOT EXISTS "idx_workflow_status_partition_dequeue_v3" ON "${schemaName}"."workflow_status" ("queue_name", "status", "queue_partition_key", "priority", "created_at", "workflow_uuid") INCLUDE ("application_name") WHERE "status" IN ('ENQUEUED', 'PENDING') AND "queue_partition_key" IS NOT NULL`,
      ],
    },
    // Superseded by idx_workflow_status_partition_dequeue_v3.
    {
      name: '118_drop_workflow_status_partition_dequeue_index_v2',
      online: true,
      pg: [
        `DROP INDEX ${isCockroach ? '' : 'CONCURRENTLY'} IF EXISTS "${schemaName}"."idx_workflow_status_partition_dequeue_v2"`,
      ],
    },
    // INCLUDEs application_name, as idx_workflow_status_in_flight_v2 does.
    {
      name: '119_operation_outputs_completed_at_function_name_index_v2',
      online: true,
      pg: [
        `CREATE INDEX ${isCockroach ? '' : 'CONCURRENTLY'} IF NOT EXISTS "idx_operation_outputs_completed_at_function_name_v2" ON "${schemaName}"."operation_outputs" ("completed_at_epoch_ms", "function_name") INCLUDE ("application_name")`,
      ],
    },
    // Superseded by idx_operation_outputs_completed_at_function_name_v2.
    {
      name: '120_drop_operation_outputs_completed_at_function_name_index',
      online: true,
      pg: [
        `DROP INDEX ${isCockroach ? '' : 'CONCURRENTLY'} IF EXISTS "${schemaName}"."idx_operation_outputs_completed_at_function_name"`,
      ],
    },
    // Records which recv consumed a notification, so a rewind can delete the
    // messages the discarded run took delivery of.
    {
      name: '121_notifications_consumed_by_function_id',
      pg: [`ALTER TABLE "${schemaName}"."notifications" ADD COLUMN IF NOT EXISTS "consumed_by_function_id" INT4`],
    },
    // Holds only active workflows with a deadline, so the timeout sweep reads just the expired ones.
    {
      name: '122_workflow_status_deadline_index',
      online: true,
      pg: [
        `CREATE INDEX ${isCockroach ? '' : 'CONCURRENTLY'} IF NOT EXISTS "idx_workflow_status_deadline" ON "${schemaName}"."workflow_status" ("workflow_deadline_epoch_ms") WHERE "status" IN ('ENQUEUED', 'PENDING', 'DELAYED') AND "workflow_deadline_epoch_ms" IS NOT NULL`,
      ],
    },
    // Token of the insert that created the row; owner_xid holds the executing owner's.
    {
      name: '123_workflow_status_creator_xid',
      pg: [`ALTER TABLE "${schemaName}"."workflow_status" ADD COLUMN IF NOT EXISTS "creator_xid" TEXT DEFAULT NULL`],
    },
    // Bound global latest-version selection independently of deployment history.
    {
      name: '124_application_versions_timestamp_index',
      online: true,
      pg: [
        `CREATE INDEX ${isCockroach ? '' : 'CONCURRENTLY'} IF NOT EXISTS "idx_application_versions_timestamp" ON "${schemaName}"."application_versions" ("version_timestamp" DESC)`,
      ],
    },
    // Supports separate newest-owned and newest-unclaimed probes during dequeue.
    {
      name: '125_application_versions_owner_timestamp_index',
      online: true,
      pg: [
        `CREATE INDEX ${isCockroach ? '' : 'CONCURRENTLY'} IF NOT EXISTS "idx_application_versions_owner_timestamp" ON "${schemaName}"."application_versions" ("application_name", "version_timestamp" DESC)`,
      ],
    },
    // Topic a SUSPENDED recv waits on.
    {
      name: '126_workflow_status_suspend_key',
      pg: [`ALTER TABLE "${schemaName}"."workflow_status" ADD COLUMN IF NOT EXISTS "suspend_key" TEXT DEFAULT NULL`],
    },
    // Holds only suspended rows, so the wake-up sweep reads just the ones due.
    {
      name: '127_workflow_status_suspended_index',
      online: true,
      pg: [
        `CREATE INDEX ${isCockroach ? '' : 'CONCURRENTLY'} IF NOT EXISTS "idx_workflow_status_suspended" ON "${schemaName}"."workflow_status" ("delay_until_epoch_ms") WHERE "status" = 'SUSPENDED'`,
      ],
    },
    // idx_workflow_status_deadline, with a predicate that also covers SUSPENDED workflows.
    {
      name: '128_workflow_status_deadline_index_v2',
      online: true,
      pg: [
        `CREATE INDEX ${isCockroach ? '' : 'CONCURRENTLY'} IF NOT EXISTS "idx_workflow_status_deadline_v2" ON "${schemaName}"."workflow_status" ("workflow_deadline_epoch_ms") WHERE "status" IN ('ENQUEUED', 'PENDING', 'DELAYED', 'SUSPENDED') AND "workflow_deadline_epoch_ms" IS NOT NULL`,
      ],
    },
    // Superseded by idx_workflow_status_deadline_v2.
    {
      name: '129_drop_workflow_status_deadline_index',
      online: true,
      pg: [`DROP INDEX ${isCockroach ? '' : 'CONCURRENTLY'} IF EXISTS "${schemaName}"."idx_workflow_status_deadline"`],
    },
    // send_message also wakes a SUSPENDED recv on its topic, as every SDK send does.
    {
      name: '130_send_message_wakes_suspended',
      pg: [
        `CREATE OR REPLACE FUNCTION "${schemaName}".send_message(
            destination_id TEXT,
            message JSON,
            topic TEXT DEFAULT NULL,
            message_id TEXT DEFAULT NULL
        ) RETURNS VOID AS $$
        DECLARE
            v_topic TEXT := COALESCE(topic, '__null__topic__');
            v_message_id TEXT := COALESCE(message_id, gen_random_uuid()::TEXT);
        BEGIN
            INSERT INTO "${schemaName}".notifications (
                destination_uuid, topic, message, message_uuid, serialization
            ) VALUES (
                destination_id, v_topic, message, v_message_id, 'portable_json'
            )
            ON CONFLICT (message_uuid) DO NOTHING;
            UPDATE "${schemaName}".workflow_status
            -- Status is tested in SET, not WHERE, so the planner cannot scan idx_workflow_status_suspended.
            SET delay_until_epoch_ms = CASE WHEN status = 'SUSPENDED' THEN 0 ELSE delay_until_epoch_ms END
            WHERE workflow_uuid = destination_id
                AND suspend_key = v_topic;
        EXCEPTION
            WHEN foreign_key_violation THEN
                RAISE EXCEPTION 'DBOS non-existent workflow'
                   USING DETAIL = format('Destination workflow %s does not exist', destination_id),
                        ERRCODE = 'foreign_key_violation';
        END;
        $$ LANGUAGE plpgsql;`,
        ...(isCockroach
          ? []
          : [
              `ALTER FUNCTION "${schemaName}".send_message(
            TEXT, JSON, TEXT, TEXT
        ) SET search_path = pg_catalog, pg_temp;`,
            ]),
      ],
    },
    // Objects stored with DBOS.storeExternalObject, so garbage collection can find those whose owner is gone.
    {
      name: '131_external_objects',
      pg: [
        `CREATE TABLE IF NOT EXISTS "${schemaName}"."external_objects" (
          "object_key" TEXT NOT NULL,
          "store_id" TEXT NOT NULL,
          "workflow_uuid" TEXT NOT NULL,
          "created_at" BIGINT NOT NULL,
          PRIMARY KEY ("store_id", "object_key")
        )`,
        `CREATE INDEX IF NOT EXISTS "idx_external_objects_store_created_at" ON "${schemaName}"."external_objects" ("store_id", "created_at")`,
      ],
    },
    // Queue position is read after any row lock the enqueuing transaction waited on, so it follows lock order.
    {
      name: '132_enqueue_workflow_clock_timestamp',
      pg: [
        `CREATE OR REPLACE FUNCTION "${schemaName}".enqueue_workflow(
    workflow_name TEXT,
    queue_name TEXT,
    positional_args JSON[] DEFAULT ARRAY[]::JSON[],
    named_args JSON DEFAULT '{}'::JSON,
    class_name TEXT DEFAULT NULL,
    config_name TEXT DEFAULT NULL,
    workflow_id TEXT DEFAULT NULL,
    app_version TEXT DEFAULT NULL,
    timeout_ms BIGINT DEFAULT NULL,
    deadline_epoch_ms BIGINT DEFAULT NULL,
    deduplication_id TEXT DEFAULT NULL,
    priority INT4 DEFAULT NULL,
    queue_partition_key TEXT DEFAULT NULL,
    authenticated_user TEXT DEFAULT NULL,
    authenticated_roles TEXT DEFAULT NULL,
    delay_until_epoch_ms BIGINT DEFAULT NULL,
    application_name TEXT DEFAULT NULL
) RETURNS TEXT AS $$
DECLARE
    v_workflow_id TEXT;
    v_serialized_inputs TEXT;
    v_owner_xid TEXT;
    v_recovery_attempts INT4 := 0;
    v_priority INT4;
    v_status TEXT;
BEGIN

    -- Validate required parameters
    IF workflow_name IS NULL OR workflow_name = '' THEN
        RAISE EXCEPTION 'Workflow name cannot be null or empty';
    END IF;
    IF queue_name IS NULL OR queue_name = '' THEN
        RAISE EXCEPTION 'Queue name cannot be null or empty';
    END IF;
    IF named_args IS NOT NULL AND jsonb_typeof(named_args::jsonb) != 'object' THEN
        RAISE EXCEPTION 'Named args must be a JSON object';
    END IF;
    IF workflow_id IS NOT NULL AND workflow_id = '' THEN
        RAISE EXCEPTION 'Workflow ID cannot be an empty string if provided.';
    END IF;
    IF delay_until_epoch_ms IS NOT NULL AND delay_until_epoch_ms < 0 THEN
        RAISE EXCEPTION 'delay_until_epoch_ms must be >= 0';
    END IF;

    v_workflow_id := COALESCE(workflow_id, gen_random_uuid()::TEXT);
    v_owner_xid := gen_random_uuid()::TEXT;
    v_priority := COALESCE(priority, 0);
    v_serialized_inputs := json_build_object(
        'positionalArgs', positional_args,
        'namedArgs', named_args
    )::TEXT;
    v_status := CASE WHEN delay_until_epoch_ms IS NULL THEN 'ENQUEUED' ELSE 'DELAYED' END;

    INSERT INTO "${schemaName}".workflow_status (
        workflow_uuid, status,
        name, class_name, config_name,
        queue_name, deduplication_id, priority, queue_partition_key,
        application_version,
        recovery_attempts,
        workflow_timeout_ms, workflow_deadline_epoch_ms,
        parent_workflow_id, owner_xid, serialization,
        authenticated_user, authenticated_roles,
        delay_until_epoch_ms, application_name
    ) VALUES (
        v_workflow_id, v_status,
        workflow_name, class_name, config_name,
        queue_name, deduplication_id, v_priority, queue_partition_key,
        app_version,
        v_recovery_attempts,
        timeout_ms, deadline_epoch_ms,
        NULL, v_owner_xid, 'portable_json',
        authenticated_user, authenticated_roles,
        delay_until_epoch_ms, application_name
    )
    ON CONFLICT (workflow_uuid)
    DO UPDATE SET
        updated_at = EXCLUDED.updated_at;

    INSERT INTO "${schemaName}".workflow_input (
        workflow_uuid, inputs
    ) VALUES (
        v_workflow_id, v_serialized_inputs
    )
    ON CONFLICT (workflow_uuid) DO NOTHING;

    RETURN v_workflow_id;

EXCEPTION
    WHEN unique_violation THEN
        RAISE EXCEPTION 'DBOS queue duplicated'
            USING DETAIL = format('Workflow %s with queue %s and deduplication ID %s already exists', v_workflow_id, queue_name, deduplication_id),
                ERRCODE = 'unique_violation';
END;
$$ LANGUAGE plpgsql;`,
        ...(isCockroach
          ? []
          : [
              `ALTER FUNCTION "${schemaName}".enqueue_workflow(
    TEXT, TEXT, JSON[], JSON, TEXT, TEXT, TEXT, TEXT, BIGINT, BIGINT, TEXT, INT4, TEXT, TEXT, TEXT, BIGINT, TEXT
) SET search_path = pg_catalog, pg_temp`,
            ]),
        `ALTER TABLE "${schemaName}"."workflow_status"
    ALTER COLUMN "created_at" SET DEFAULT (EXTRACT(EPOCH FROM clock_timestamp()) * 1000.0)::bigint,
    ALTER COLUMN "updated_at" SET DEFAULT (EXTRACT(EPOCH FROM clock_timestamp()) * 1000.0)::bigint`,
      ],
    },
    // Statement time, as inputs follow their status row: never stamped before its created_at.
    {
      name: '133_workflow_input_retention_clock_timestamp',
      pg: [
        `ALTER TABLE "${schemaName}"."workflow_input"
    ALTER COLUMN "retention_timestamp" SET DEFAULT (EXTRACT(EPOCH FROM clock_timestamp()) * 1000.0)::bigint`,
      ],
    },
    // Set with completed_at while workflow archiving is configured; cleared once archived.
    {
      name: '134_workflow_status_archive_pending',
      pg: [
        `ALTER TABLE "${schemaName}"."workflow_status" ADD COLUMN IF NOT EXISTS "archive_pending" BOOLEAN DEFAULT NULL`,
      ],
    },
    // Empty unless archiving is configured; each application's archiver scans its own rows in completion order.
    {
      name: '135_workflow_status_archive_pending_index',
      online: true,
      pg: [
        `CREATE INDEX ${isCockroach ? '' : 'CONCURRENTLY'} IF NOT EXISTS "idx_workflow_status_archive_pending" ON "${schemaName}"."workflow_status" ("application_name", "completed_at", "workflow_uuid") WHERE "archive_pending" IS TRUE`,
      ],
    },
    // Workflows SUSPENDED awaiting this one's result; woken when it completes.
    {
      name: '136_workflow_status_result_waiter_ids',
      pg: [
        `ALTER TABLE "${schemaName}"."workflow_status" ADD COLUMN IF NOT EXISTS "result_waiter_ids" TEXT[] DEFAULT NULL`,
      ],
    },
    // Durable object a workflow method runs on.
    {
      name: '137_workflow_status_object',
      pg: [
        `ALTER TABLE "${schemaName}"."workflow_status" ADD COLUMN IF NOT EXISTS "object_name" TEXT DEFAULT NULL`,
        `ALTER TABLE "${schemaName}"."workflow_status" ADD COLUMN IF NOT EXISTS "object_id" TEXT DEFAULT NULL`,
      ],
    },
    // Durable object state; no foreign key, so deleting workflows never touches it.
    {
      name: '138_durable_object_state',
      pg: [
        `CREATE TABLE IF NOT EXISTS "${schemaName}"."durable_object_state" (
    "application_name" TEXT NOT NULL,
    "object_name" TEXT NOT NULL,
    "object_id" TEXT NOT NULL,
    "key" TEXT NOT NULL,
    "value" TEXT NOT NULL,
    "serialization" TEXT,
    "updated_at" BIGINT NOT NULL DEFAULT (EXTRACT(EPOCH FROM clock_timestamp()) * 1000.0)::bigint,
    PRIMARY KEY ("application_name", "object_name", "object_id", "key")
)`,
      ],
    },
    // Schedules targeting a durable object's method, and the partition their runs are enqueued under.
    {
      name: '139_workflow_schedules_object',
      pg: [
        `ALTER TABLE "${schemaName}"."workflow_schedules" ADD COLUMN IF NOT EXISTS "object_name" TEXT DEFAULT NULL`,
        `ALTER TABLE "${schemaName}"."workflow_schedules" ADD COLUMN IF NOT EXISTS "object_id" TEXT DEFAULT NULL`,
        `ALTER TABLE "${schemaName}"."workflow_schedules" ADD COLUMN IF NOT EXISTS "queue_partition_key" TEXT DEFAULT NULL`,
      ],
    },
    // Lists one type of durable object's workflows by date; ordinary workflows add no entries.
    {
      name: '140_workflow_status_object_index',
      online: true,
      pg: [
        `CREATE INDEX ${isCockroach ? '' : 'CONCURRENTLY'} IF NOT EXISTS "idx_workflow_status_object" ON "${schemaName}"."workflow_status" ("object_name", "created_at") INCLUDE ("application_name") WHERE "object_name" IS NOT NULL`,
      ],
    },
    // enqueue_workflow gains object_name and object_id; drop the old signature so no ambiguous overload remains.
    {
      name: '141_enqueue_workflow_object',
      pg: [
        `DROP FUNCTION IF EXISTS "${schemaName}".enqueue_workflow(
    TEXT, TEXT, JSON[], JSON, TEXT, TEXT, TEXT, TEXT, BIGINT, BIGINT, TEXT, INT4, TEXT, TEXT, TEXT, BIGINT, TEXT
)`,
        `CREATE OR REPLACE FUNCTION "${schemaName}".enqueue_workflow(
    workflow_name TEXT,
    queue_name TEXT,
    positional_args JSON[] DEFAULT ARRAY[]::JSON[],
    named_args JSON DEFAULT '{}'::JSON,
    class_name TEXT DEFAULT NULL,
    config_name TEXT DEFAULT NULL,
    workflow_id TEXT DEFAULT NULL,
    app_version TEXT DEFAULT NULL,
    timeout_ms BIGINT DEFAULT NULL,
    deadline_epoch_ms BIGINT DEFAULT NULL,
    deduplication_id TEXT DEFAULT NULL,
    priority INT4 DEFAULT NULL,
    queue_partition_key TEXT DEFAULT NULL,
    authenticated_user TEXT DEFAULT NULL,
    authenticated_roles TEXT DEFAULT NULL,
    delay_until_epoch_ms BIGINT DEFAULT NULL,
    application_name TEXT DEFAULT NULL,
    object_name TEXT DEFAULT NULL,
    object_id TEXT DEFAULT NULL
) RETURNS TEXT AS $$
DECLARE
    v_workflow_id TEXT;
    v_serialized_inputs TEXT;
    v_owner_xid TEXT;
    v_recovery_attempts INT4 := 0;
    v_priority INT4;
    v_status TEXT;
BEGIN

    -- Validate required parameters
    IF workflow_name IS NULL OR workflow_name = '' THEN
        RAISE EXCEPTION 'Workflow name cannot be null or empty';
    END IF;
    IF queue_name IS NULL OR queue_name = '' THEN
        RAISE EXCEPTION 'Queue name cannot be null or empty';
    END IF;
    IF named_args IS NOT NULL AND jsonb_typeof(named_args::jsonb) != 'object' THEN
        RAISE EXCEPTION 'Named args must be a JSON object';
    END IF;
    IF workflow_id IS NOT NULL AND workflow_id = '' THEN
        RAISE EXCEPTION 'Workflow ID cannot be an empty string if provided.';
    END IF;
    IF delay_until_epoch_ms IS NOT NULL AND delay_until_epoch_ms < 0 THEN
        RAISE EXCEPTION 'delay_until_epoch_ms must be >= 0';
    END IF;
    IF (object_name IS NULL) != (object_id IS NULL) THEN
        RAISE EXCEPTION 'object_name and object_id must be given together';
    END IF;
    IF object_name = '' OR object_id = '' THEN
        RAISE EXCEPTION 'object_name and object_id cannot be empty strings';
    END IF;
    IF object_name IS NOT NULL AND (class_name IS NOT NULL OR config_name IS NOT NULL) THEN
        RAISE EXCEPTION 'object_name and object_id cannot be combined with class_name or config_name';
    END IF;

    v_workflow_id := COALESCE(workflow_id, gen_random_uuid()::TEXT);
    v_owner_xid := gen_random_uuid()::TEXT;
    v_priority := COALESCE(priority, 0);
    v_serialized_inputs := json_build_object(
        'positionalArgs', positional_args,
        'namedArgs', named_args
    )::TEXT;
    v_status := CASE WHEN delay_until_epoch_ms IS NULL THEN 'ENQUEUED' ELSE 'DELAYED' END;

    INSERT INTO "${schemaName}".workflow_status (
        workflow_uuid, status,
        name, class_name, config_name,
        queue_name, deduplication_id, priority, queue_partition_key,
        application_version,
        recovery_attempts,
        workflow_timeout_ms, workflow_deadline_epoch_ms,
        parent_workflow_id, owner_xid, serialization,
        authenticated_user, authenticated_roles,
        delay_until_epoch_ms, application_name,
        object_name, object_id
    ) VALUES (
        v_workflow_id, v_status,
        workflow_name, class_name, config_name,
        queue_name, deduplication_id, v_priority, queue_partition_key,
        app_version,
        v_recovery_attempts,
        timeout_ms, deadline_epoch_ms,
        NULL, v_owner_xid, 'portable_json',
        authenticated_user, authenticated_roles,
        delay_until_epoch_ms, application_name,
        object_name, object_id
    )
    ON CONFLICT (workflow_uuid)
    DO UPDATE SET
        updated_at = EXCLUDED.updated_at;

    INSERT INTO "${schemaName}".workflow_input (
        workflow_uuid, inputs
    ) VALUES (
        v_workflow_id, v_serialized_inputs
    )
    ON CONFLICT (workflow_uuid) DO NOTHING;

    RETURN v_workflow_id;

EXCEPTION
    WHEN unique_violation THEN
        RAISE EXCEPTION 'DBOS queue duplicated'
            USING DETAIL = format('Workflow %s with queue %s and deduplication ID %s already exists', v_workflow_id, queue_name, deduplication_id),
                ERRCODE = 'unique_violation';
END;
$$ LANGUAGE plpgsql;`,
        ...(isCockroach
          ? []
          : [
              `ALTER FUNCTION "${schemaName}".enqueue_workflow(
    TEXT, TEXT, JSON[], JSON, TEXT, TEXT, TEXT, TEXT, BIGINT, BIGINT, TEXT, INT4, TEXT, TEXT, TEXT, BIGINT, TEXT, TEXT, TEXT
) SET search_path = pg_catalog, pg_temp`,
            ]),
      ],
    },
    // Lists workflows by object ID, with or without the object's type.
    {
      name: '142_workflow_status_object_id_index',
      online: true,
      pg: [
        `CREATE INDEX ${isCockroach ? '' : 'CONCURRENTLY'} IF NOT EXISTS "idx_workflow_status_object_id" ON "${schemaName}"."workflow_status" ("object_id", "created_at") INCLUDE ("application_name") WHERE "object_id" IS NOT NULL`,
      ],
    },
  ];
}
