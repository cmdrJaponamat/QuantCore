CREATE TABLE market_bars (
    bar_id VARCHAR NOT NULL,
    revision BIGINT NOT NULL CHECK (revision > 0),
    source_id VARCHAR NOT NULL,
    market_segment_id VARCHAR NOT NULL,
    source_market_mapping_id VARCHAR NOT NULL,
    instrument_id VARCHAR NOT NULL,
    timeframe VARCHAR NOT NULL,
    open_time TIMESTAMPTZ NOT NULL,
    close_time TIMESTAMPTZ NOT NULL,
    open DECIMAL(38,18) NOT NULL,
    high DECIMAL(38,18) NOT NULL,
    low DECIMAL(38,18) NOT NULL,
    close DECIMAL(38,18) NOT NULL,
    volume DECIMAL(38,18) NOT NULL,
    quote_currency VARCHAR NOT NULL,
    volume_unit VARCHAR NOT NULL,
    is_closed BOOLEAN NOT NULL,
    first_response_id VARCHAR NOT NULL,
    available_at TIMESTAMPTZ NOT NULL,
    content_fingerprint VARCHAR NOT NULL,
    PRIMARY KEY (bar_id, revision),
    FOREIGN KEY (source_id, first_response_id) REFERENCES source_responses (source_id, response_id)
);
CREATE TABLE bar_deliveries (
    source_id VARCHAR NOT NULL,
    response_id VARCHAR NOT NULL,
    bar_id VARCHAR NOT NULL,
    revision BIGINT NOT NULL,
    PRIMARY KEY (source_id, response_id, bar_id),
    FOREIGN KEY (bar_id, revision) REFERENCES market_bars (bar_id, revision),
    FOREIGN KEY (source_id, response_id) REFERENCES source_responses (source_id, response_id)
);
