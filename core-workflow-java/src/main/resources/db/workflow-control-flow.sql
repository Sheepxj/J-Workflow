CREATE TABLE IF NOT EXISTS workflow_graph_run (
    run_id VARCHAR(64) PRIMARY KEY,
    status VARCHAR(32) NOT NULL,
    revision BIGINT NOT NULL,
    snapshot_version INT NOT NULL,
    definition_hash VARCHAR(64) NOT NULL,
    state_json LONGTEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS workflow_graph_lease (
    run_id VARCHAR(64) PRIMARY KEY,
    owner_id VARCHAR(64),
    epoch BIGINT NOT NULL,
    expires_at BIGINT NOT NULL,
    FOREIGN KEY (run_id) REFERENCES workflow_graph_run(run_id) ON DELETE CASCADE
);
