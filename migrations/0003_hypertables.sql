SELECT create_hypertable('trades', 'executed_at', if_not_exists => TRUE);
SELECT create_hypertable('pnl_snapshots', 'snapshot_at', if_not_exists => TRUE);
SELECT create_hypertable(
    'candles',
    'open_time',
    partitioning_column => 'symbol',
    number_partitions => 4,
    if_not_exists => TRUE
);
