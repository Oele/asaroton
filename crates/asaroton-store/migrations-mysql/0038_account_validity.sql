-- A missing limit leaves the ordinary account lifetime unchanged.
CREATE TABLE IF NOT EXISTS admin_account_validity (
    user_pk BIGINT PRIMARY KEY,
    deadline BIGINT NOT NULL,
    FOREIGN KEY(user_pk) REFERENCES users(id) ON DELETE CASCADE
) ENGINE=InnoDB;
