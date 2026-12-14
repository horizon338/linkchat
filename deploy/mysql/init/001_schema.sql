CREATE DATABASE IF NOT EXISTS linkchat DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
USE linkchat;

CREATE TABLE IF NOT EXISTS im_user (
    id          BIGINT       NOT NULL AUTO_INCREMENT,
    username    VARCHAR(32)  NOT NULL,
    password    VARCHAR(100) NOT NULL,
    nickname    VARCHAR(32)  NOT NULL,
    avatar      VARCHAR(255) DEFAULT NULL,
    created_at  DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (id),
    UNIQUE KEY uk_username (username)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;

CREATE TABLE IF NOT EXISTS im_conversation (
    id          BIGINT      NOT NULL AUTO_INCREMENT,
    type        TINYINT     NOT NULL COMMENT '1: single, 2: group',
    name        VARCHAR(64) DEFAULT NULL,
    owner_id    BIGINT      NOT NULL DEFAULT 0,
    biz_key     VARCHAR(64) DEFAULT NULL COMMENT 'single chat unique key s:min:max',
    last_seq    BIGINT      NOT NULL DEFAULT 0,
    created_at  DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at  DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    PRIMARY KEY (id),
    UNIQUE KEY uk_biz_key (biz_key)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;

CREATE TABLE IF NOT EXISTS im_conversation_member (
    id              BIGINT      NOT NULL AUTO_INCREMENT,
    conversation_id BIGINT      NOT NULL,
    user_id         BIGINT      NOT NULL,
    role            TINYINT     NOT NULL DEFAULT 0 COMMENT '0 member, 1 owner',
    joined_at       DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (id),
    UNIQUE KEY uk_conv_user (conversation_id, user_id),
    KEY idx_user (user_id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;

CREATE TABLE IF NOT EXISTS im_message (
    id              BIGINT      NOT NULL,
    conversation_id BIGINT      NOT NULL,
    seq             BIGINT      NOT NULL,
    sender_id       BIGINT      NOT NULL,
    client_msg_id   VARCHAR(64) NOT NULL,
    type            VARCHAR(16) NOT NULL DEFAULT 'TEXT',
    content         TEXT,
    file_id         BIGINT      DEFAULT NULL,
    extra           JSON        DEFAULT NULL,
    status          VARCHAR(16) NOT NULL DEFAULT 'SENDING',
    created_at      DATETIME(3) NOT NULL,
    PRIMARY KEY (id),
    UNIQUE KEY uk_conv_seq (conversation_id, seq),
    UNIQUE KEY uk_sender_client (sender_id, client_msg_id),
    KEY idx_conv_created (conversation_id, created_at)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;

CREATE TABLE IF NOT EXISTS im_message_inbox (
    id              BIGINT      NOT NULL AUTO_INCREMENT,
    request_hash    CHAR(64)    NOT NULL,
    conversation_id BIGINT      NOT NULL,
    message_id      BIGINT      NOT NULL,
    sender_id       BIGINT      NOT NULL,
    created_at      DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (id),
    UNIQUE KEY uk_request_hash (request_hash)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;

CREATE TABLE IF NOT EXISTS im_read_receipt (
    conversation_id BIGINT      NOT NULL,
    user_id         BIGINT      NOT NULL,
    last_read_seq   BIGINT      NOT NULL DEFAULT 0,
    updated_at      DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    PRIMARY KEY (conversation_id, user_id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;

CREATE TABLE IF NOT EXISTS im_file (
    id           BIGINT       NOT NULL AUTO_INCREMENT,
    upload_id    CHAR(36)     DEFAULT NULL,
    uploader_id  BIGINT       NOT NULL,
    file_name    VARCHAR(255) NOT NULL,
    content_type VARCHAR(128) DEFAULT NULL,
    size         BIGINT       NOT NULL DEFAULT 0,
    sha256       CHAR(64)     DEFAULT NULL,
    bucket       VARCHAR(64)  NOT NULL,
    object_key   VARCHAR(512) DEFAULT NULL,
    status       VARCHAR(16)  NOT NULL DEFAULT 'UPLOADING' COMMENT 'UPLOADING, ACTIVE, CLEANED',
    message_id   BIGINT       DEFAULT NULL,
    created_at   DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at   DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    PRIMARY KEY (id),
    UNIQUE KEY uk_upload_id (upload_id),
    KEY idx_sha (uploader_id, sha256, status),
    KEY idx_orphan (status, message_id, created_at)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;

CREATE TABLE IF NOT EXISTS im_dead_letter (
    id         BIGINT       NOT NULL AUTO_INCREMENT,
    source     VARCHAR(64)  NOT NULL,
    ref_key    VARCHAR(128) DEFAULT NULL,
    payload    MEDIUMTEXT,
    reason     VARCHAR(512) DEFAULT NULL,
    created_at DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (id),
    KEY idx_created (created_at)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;
