CREATE TABLE IF NOT EXISTS {{prefix}}schema_migrations (id INTEGER PRIMARY KEY CHECK (id=1), version INTEGER NOT NULL, store_id TEXT NOT NULL, protocol_version INTEGER NOT NULL);

CREATE TABLE IF NOT EXISTS {{prefix}}sessions (
            session_id TEXT PRIMARY KEY, parent_session_id TEXT, created_by_session_id TEXT,
            root_session_id TEXT NOT NULL, depth INTEGER NOT NULL DEFAULT 0,
            session_kind TEXT NOT NULL CHECK (session_kind IN ('agent','workflow_driver','background')),
            descriptor_json TEXT NOT NULL, descriptor_hash TEXT NOT NULL,
            next_descriptor_json TEXT, next_descriptor_hash TEXT,
            creation_identity_hash TEXT NOT NULL, creation_call_ref_json TEXT,
            creation_tool_call_id TEXT, start_input_message_id TEXT,
            tenant_id TEXT NOT NULL, principal_id TEXT NOT NULL, result_route_json TEXT,
            cancel_propagation TEXT NOT NULL CHECK (cancel_propagation IN ('linked','independent')),
            lifecycle TEXT NOT NULL DEFAULT 'open'
                CHECK (lifecycle IN ('open','suspended','closing','closed')),
            next_seq INTEGER NOT NULL DEFAULT 1 CHECK (next_seq>=1),
            send_index INTEGER NOT NULL DEFAULT 0 CHECK (send_index>=0),
            execution_state TEXT NOT NULL DEFAULT 'idle'
                CHECK (execution_state IN ('idle','queued','running')),
            owner_epoch INTEGER NOT NULL DEFAULT 0 CHECK (owner_epoch>=0),
            owner_node_id TEXT, owner_boot_id TEXT, owner_lease_until_ms INTEGER,
            inbox_version INTEGER NOT NULL DEFAULT 0 CHECK (inbox_version>=0),
            cancel_reason TEXT, last_compact_seq INTEGER NOT NULL DEFAULT 0,
            background_version INTEGER NOT NULL DEFAULT 0, runtime_version INTEGER NOT NULL DEFAULT 0,
            wake_inbox_seq INTEGER NOT NULL DEFAULT 0,
            wake_pending_count INTEGER NOT NULL DEFAULT 0,
            pending_count INTEGER NOT NULL DEFAULT 0,
            pending_bytes INTEGER NOT NULL DEFAULT 0,
            ready_item_json TEXT, pending_tool_seq INTEGER,
            cancel_seq INTEGER NOT NULL DEFAULT 0, cancel_by TEXT,
            fold_stats_json TEXT,
            created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL,
            CHECK (length(descriptor_hash)=64), CHECK (length(creation_identity_hash)=64),
            CHECK ((owner_node_id IS NULL AND owner_boot_id IS NULL AND owner_lease_until_ms IS NULL)
                OR (owner_node_id IS NOT NULL AND owner_boot_id IS NOT NULL AND owner_lease_until_ms IS NOT NULL)),
            CHECK ((execution_state='running' AND owner_node_id IS NOT NULL)
                OR (execution_state IN ('idle','queued') AND owner_node_id IS NULL))
            );

CREATE TABLE IF NOT EXISTS {{prefix}}follow_up_queue (
            id INTEGER PRIMARY KEY AUTOINCREMENT, session_id TEXT NOT NULL, item_id TEXT NOT NULL,
            inbox_version INTEGER NOT NULL DEFAULT 0,
            kind TEXT NOT NULL DEFAULT 'user' CHECK (kind IN
                ('user','agent_result','workflow_result','workflow_node_result','background_result',
                 'managed_effect_result','workflow_continue','system_notice')),
            priority TEXT NOT NULL DEFAULT 'normal' CHECK (priority IN ('normal','urgent')),
            wake INTEGER NOT NULL DEFAULT 1 CHECK (wake IN (0,1)),
            status TEXT NOT NULL DEFAULT 'pending'
                CHECK (status IN ('pending','delivered','void','waiting_continuation')),
            reply_to_session_id TEXT, reply_result_kind TEXT,
            content_json TEXT NOT NULL, content_bytes INTEGER NOT NULL DEFAULT 0,
            meta_json TEXT NOT NULL, request_hash TEXT NOT NULL,
            result_kind TEXT, created_at INTEGER NOT NULL, expires_at INTEGER,
            delivered_at INTEGER, delivered_seq INTEGER, delivered_send_index INTEGER,
            terminal_status TEXT, result_seq INTEGER, result_send_index INTEGER,
            result_json TEXT, cancel_by TEXT,
            error_code TEXT, error_detail TEXT, result_delivery_error TEXT, completed_at INTEGER,
            continuation_of TEXT, continuation_index INTEGER,
            CHECK (length(request_hash)=64),
            CHECK (result_kind IS NULL OR result_kind IN
                ('agent_result','workflow_result','workflow_node_result','background_result',
                 'managed_effect_result')),
            CHECK (reply_result_kind IS NULL OR reply_result_kind IN
                ('agent_result','workflow_result','workflow_node_result','background_result',
                 'managed_effect_result')),
            CHECK (terminal_status IS NULL OR
                terminal_status IN ('completed','failed','cancelled','interrupted')),
            CHECK (continuation_index IS NULL OR continuation_index>=1),
            CHECK ((continuation_of IS NULL AND continuation_index IS NULL)
                OR (continuation_of IS NOT NULL AND continuation_index IS NOT NULL)),
            CHECK ((status='pending' AND delivered_send_index IS NULL AND delivered_seq IS NULL
                    AND terminal_status IS NULL)
                OR (status='waiting_continuation' AND delivered_send_index IS NOT NULL
                    AND terminal_status IS NULL)
                OR (status='void' AND delivered_send_index IS NULL AND result_send_index IS NULL
                    AND terminal_status IS NOT NULL)
                OR (status='delivered' AND delivered_send_index IS NOT NULL)),
            CHECK (status<>'delivered' OR
                (terminal_status IS NULL AND result_send_index IS NULL AND result_seq IS NULL
                    AND completed_at IS NULL)
                OR (terminal_status IS NOT NULL AND result_send_index IS NOT NULL
                    AND completed_at IS NOT NULL))
            );

CREATE TABLE IF NOT EXISTS {{prefix}}messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT, session_id TEXT NOT NULL, seq INTEGER NOT NULL, role TEXT NOT NULL,
            name TEXT, content TEXT, tool_calls_json TEXT, tool_call_id TEXT,
            round_index INTEGER, state TEXT NOT NULL DEFAULT 'active', meta_json TEXT,
            send_index INTEGER, created_at INTEGER NOT NULL);

CREATE TABLE IF NOT EXISTS {{prefix}}session_runtime_state (
            session_id TEXT NOT NULL, state_key TEXT NOT NULL, value_json TEXT,
            updated_at INTEGER NOT NULL, PRIMARY KEY (session_id,state_key)
            );

CREATE TABLE IF NOT EXISTS {{prefix}}project_messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT, session_id TEXT NOT NULL, send_index INTEGER NOT NULL,
            kind TEXT NOT NULL, content_json TEXT NOT NULL, rendered_text TEXT,
            source_seq_lo INTEGER, source_seq_hi INTEGER,
            completed_through_send_index INTEGER NOT NULL DEFAULT 0,
            compact_from_send INTEGER, compact_to_send INTEGER,
            projector_version INTEGER NOT NULL DEFAULT 0, token_estimate INTEGER,
            created_at INTEGER NOT NULL);

CREATE UNIQUE INDEX IF NOT EXISTS {{prefix}}uq_inbox_item ON {{prefix}}follow_up_queue(session_id,item_id);

CREATE UNIQUE INDEX IF NOT EXISTS {{prefix}}uq_inbox_continuation ON {{prefix}}follow_up_queue(session_id,continuation_of,continuation_index);

CREATE UNIQUE INDEX IF NOT EXISTS {{prefix}}uq_messages_session_seq ON {{prefix}}messages(session_id,seq);

CREATE UNIQUE INDEX IF NOT EXISTS {{prefix}}uq_project_send_kind ON {{prefix}}project_messages(session_id,send_index,kind);

CREATE INDEX IF NOT EXISTS {{prefix}}idx_sessions_parent ON {{prefix}}sessions(parent_session_id,session_kind,session_id);

CREATE INDEX IF NOT EXISTS {{prefix}}idx_sessions_root ON {{prefix}}sessions(root_session_id,execution_state,depth,session_id);

CREATE INDEX IF NOT EXISTS {{prefix}}idx_session_recovery ON {{prefix}}sessions(execution_state,owner_lease_until_ms,session_id);

CREATE INDEX IF NOT EXISTS {{prefix}}idx_sessions_node_active ON {{prefix}}sessions(owner_node_id,execution_state,owner_boot_id);

CREATE INDEX IF NOT EXISTS {{prefix}}idx_sessions_lifecycle ON {{prefix}}sessions(lifecycle,execution_state,updated_at,session_id);

CREATE INDEX IF NOT EXISTS {{prefix}}idx_inbox_session_status ON {{prefix}}follow_up_queue(session_id,status,priority,id);

CREATE INDEX IF NOT EXISTS {{prefix}}idx_inbox_delivered_send ON {{prefix}}follow_up_queue(session_id,delivered_send_index,id);

CREATE INDEX IF NOT EXISTS {{prefix}}idx_inbox_output ON {{prefix}}follow_up_queue(session_id,terminal_status,completed_at,id);

CREATE INDEX IF NOT EXISTS {{prefix}}idx_messages_session_state ON {{prefix}}messages(session_id,state,seq);

CREATE INDEX IF NOT EXISTS {{prefix}}idx_messages_send ON {{prefix}}messages(session_id,send_index,seq);

CREATE INDEX IF NOT EXISTS {{prefix}}idx_runtime_retention ON {{prefix}}session_runtime_state(updated_at,session_id,state_key);

CREATE INDEX IF NOT EXISTS {{prefix}}idx_runtime_state_key ON {{prefix}}session_runtime_state(state_key,session_id);

CREATE INDEX IF NOT EXISTS {{prefix}}idx_project_coverage ON {{prefix}}project_messages(session_id,kind,projector_version,source_seq_hi,completed_through_send_index);

CREATE INDEX IF NOT EXISTS {{prefix}}idx_project_compact_order ON {{prefix}}project_messages(session_id,kind,send_index,compact_to_send);

CREATE INDEX IF NOT EXISTS {{prefix}}idx_projection_session_id ON {{prefix}}project_messages(session_id,id);

INSERT INTO {{prefix}}schema_migrations (id,version,store_id,protocol_version) VALUES (1,18,'{{store_id}}',43) ON CONFLICT(id) DO NOTHING;
