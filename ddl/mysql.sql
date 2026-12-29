CREATE TABLE IF NOT EXISTS {{prefix}}schema_migrations (id INTEGER PRIMARY KEY CHECK (id=1), version INTEGER NOT NULL, store_id VARCHAR(64) NOT NULL, protocol_version INTEGER NOT NULL) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS {{prefix}}sessions (
            session_id VARCHAR(255) PRIMARY KEY, parent_session_id VARCHAR(255), created_by_session_id VARCHAR(255),
            root_session_id VARCHAR(255) NOT NULL, depth BIGINT NOT NULL DEFAULT 0,
            session_kind VARCHAR(64) NOT NULL CHECK (session_kind IN ('agent','workflow_driver','background')),
            descriptor_json LONGTEXT NOT NULL, descriptor_hash VARCHAR(64) NOT NULL,
            next_descriptor_json LONGTEXT, next_descriptor_hash VARCHAR(64),
            creation_identity_hash VARCHAR(64) NOT NULL, creation_call_ref_json LONGTEXT,
            creation_tool_call_id VARCHAR(255), start_input_message_id VARCHAR(64),
            tenant_id VARCHAR(255) NOT NULL, principal_id VARCHAR(255) NOT NULL, result_route_json LONGTEXT,
            cancel_propagation VARCHAR(64) NOT NULL CHECK (cancel_propagation IN ('linked','independent')),
            lifecycle VARCHAR(64) NOT NULL DEFAULT 'open'
                CHECK (lifecycle IN ('open','suspended','closing','closed')),
            next_seq BIGINT NOT NULL DEFAULT 1 CHECK (next_seq>=1),
            send_index BIGINT NOT NULL DEFAULT 0 CHECK (send_index>=0),
            execution_state VARCHAR(64) NOT NULL DEFAULT 'idle'
                CHECK (execution_state IN ('idle','queued','running')),
            owner_epoch BIGINT NOT NULL DEFAULT 0 CHECK (owner_epoch>=0),
            owner_node_id VARCHAR(64), owner_boot_id VARCHAR(64), owner_lease_until_ms BIGINT,
            inbox_version BIGINT NOT NULL DEFAULT 0 CHECK (inbox_version>=0),
            cancel_reason LONGTEXT, last_compact_seq BIGINT NOT NULL DEFAULT 0,
            background_version BIGINT NOT NULL DEFAULT 0, runtime_version BIGINT NOT NULL DEFAULT 0,
            wake_inbox_seq BIGINT NOT NULL DEFAULT 0,
            wake_pending_count BIGINT NOT NULL DEFAULT 0,
            pending_count BIGINT NOT NULL DEFAULT 0,
            pending_bytes BIGINT NOT NULL DEFAULT 0,
            ready_item_json LONGTEXT, pending_tool_seq BIGINT,
            cancel_seq BIGINT NOT NULL DEFAULT 0, cancel_by VARCHAR(64),
            fold_stats_json LONGTEXT,
            created_at BIGINT NOT NULL, updated_at BIGINT NOT NULL,
            CHECK (length(descriptor_hash)=64), CHECK (length(creation_identity_hash)=64),
            CHECK ((owner_node_id IS NULL AND owner_boot_id IS NULL AND owner_lease_until_ms IS NULL)
                OR (owner_node_id IS NOT NULL AND owner_boot_id IS NOT NULL AND owner_lease_until_ms IS NOT NULL)),
            CHECK ((execution_state='running' AND owner_node_id IS NOT NULL)
                OR (execution_state IN ('idle','queued') AND owner_node_id IS NULL))
            , KEY {{prefix}}idx_sessions_parent (parent_session_id,session_kind,session_id), KEY {{prefix}}idx_sessions_root (root_session_id,execution_state,depth,session_id), KEY {{prefix}}idx_session_recovery (execution_state,owner_lease_until_ms,session_id), KEY {{prefix}}idx_sessions_node_active (owner_node_id,execution_state,owner_boot_id), KEY {{prefix}}idx_sessions_lifecycle (lifecycle,execution_state,updated_at,session_id)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE IF NOT EXISTS {{prefix}}follow_up_queue (
            id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY, session_id VARCHAR(255) NOT NULL, item_id VARCHAR(64) NOT NULL,
            inbox_version BIGINT NOT NULL DEFAULT 0,
            kind VARCHAR(64) NOT NULL DEFAULT 'user' CHECK (kind IN
                ('user','agent_result','workflow_result','workflow_node_result','background_result',
                 'managed_effect_result','workflow_continue','system_notice')),
            priority VARCHAR(64) NOT NULL DEFAULT 'normal' CHECK (priority IN ('normal','urgent')),
            wake BIGINT NOT NULL DEFAULT 1 CHECK (wake IN (0,1)),
            status VARCHAR(64) NOT NULL DEFAULT 'pending'
                CHECK (status IN ('pending','delivered','void','waiting_continuation')),
            reply_to_session_id VARCHAR(255), reply_result_kind VARCHAR(64),
            content_json LONGTEXT NOT NULL, content_bytes BIGINT NOT NULL DEFAULT 0,
            meta_json LONGTEXT NOT NULL, request_hash VARCHAR(64) NOT NULL,
            result_kind VARCHAR(64), created_at BIGINT NOT NULL, expires_at BIGINT,
            delivered_at BIGINT, delivered_seq BIGINT, delivered_send_index BIGINT,
            terminal_status VARCHAR(64), result_seq BIGINT, result_send_index BIGINT,
            result_json LONGTEXT, cancel_by VARCHAR(64),
            error_code VARCHAR(64), error_detail LONGTEXT, result_delivery_error LONGTEXT, completed_at BIGINT,
            continuation_of VARCHAR(64), continuation_index BIGINT,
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
            , UNIQUE KEY {{prefix}}uq_inbox_item (session_id,item_id), UNIQUE KEY {{prefix}}uq_inbox_continuation (session_id,continuation_of,continuation_index), KEY {{prefix}}idx_inbox_session_status (session_id,status,priority,id), KEY {{prefix}}idx_inbox_delivered_send (session_id,delivered_send_index,id), KEY {{prefix}}idx_inbox_output (session_id,terminal_status,completed_at,id)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE IF NOT EXISTS {{prefix}}messages (
            id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY, session_id VARCHAR(255) NOT NULL, seq BIGINT NOT NULL, role VARCHAR(64) NOT NULL,
            name VARCHAR(255), content LONGTEXT, tool_calls_json LONGTEXT, tool_call_id VARCHAR(255),
            round_index BIGINT, state VARCHAR(64) NOT NULL DEFAULT 'active', meta_json LONGTEXT,
            send_index BIGINT, created_at BIGINT NOT NULL, UNIQUE KEY {{prefix}}uq_messages_session_seq (session_id,seq), KEY {{prefix}}idx_messages_session_state (session_id,state,seq), KEY {{prefix}}idx_messages_send (session_id,send_index,seq)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE IF NOT EXISTS {{prefix}}session_runtime_state (
            session_id VARCHAR(255) NOT NULL, state_key VARCHAR(255) NOT NULL, value_json LONGTEXT,
            updated_at BIGINT NOT NULL, PRIMARY KEY (session_id,state_key)
            , KEY {{prefix}}idx_runtime_retention (updated_at,session_id,state_key), KEY {{prefix}}idx_runtime_state_key (state_key,session_id)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE IF NOT EXISTS {{prefix}}project_messages (
            id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY, session_id VARCHAR(255) NOT NULL, send_index BIGINT NOT NULL,
            kind VARCHAR(64) NOT NULL, content_json LONGTEXT NOT NULL, rendered_text LONGTEXT,
            source_seq_lo BIGINT, source_seq_hi BIGINT,
            completed_through_send_index BIGINT NOT NULL DEFAULT 0,
            compact_from_send BIGINT, compact_to_send BIGINT,
            projector_version BIGINT NOT NULL DEFAULT 0, token_estimate BIGINT,
            created_at BIGINT NOT NULL, UNIQUE KEY {{prefix}}uq_project_send_kind (session_id,send_index,kind), KEY {{prefix}}idx_project_coverage (session_id,kind,projector_version,source_seq_hi,completed_through_send_index), KEY {{prefix}}idx_project_compact_order (session_id,kind,send_index,compact_to_send), KEY {{prefix}}idx_projection_session_id (session_id,id)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

INSERT IGNORE INTO {{prefix}}schema_migrations (id,version,store_id,protocol_version) VALUES (1,18,'{{store_id}}',43);
