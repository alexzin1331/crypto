CREATE SCHEMA IF NOT EXISTS crypto;

CREATE TABLE IF NOT EXISTS crypto.tokens (
    id SERIAL UNIQUE PRIMARY KEY,
    token_name VARCHAR(255) UNIQUE NOT NULL --e.g. BTC, ETH
);

CREATE TABLE IF NOT EXISTS crypto.user_crypto(
    user_id INT,
    crypto_id INT,
    PRIMARY KEY (user_id, crypto_id)
);