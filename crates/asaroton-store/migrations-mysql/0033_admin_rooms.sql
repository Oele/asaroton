CREATE TABLE IF NOT EXISTS admin_room_blocks (
    room_id VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin PRIMARY KEY,
    operator_id LONGTEXT NOT NULL
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS admin_room_tasks (
    task_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
    room_id VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL,
    action VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    status VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    updated_ms BIGINT NOT NULL,
    active_room VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin UNIQUE,
    outcome LONGTEXT,
    failure LONGTEXT,
    KEY admin_tasks_room (room_id, updated_ms)
) ENGINE=InnoDB;
