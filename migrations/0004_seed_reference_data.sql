INSERT INTO system_settings (key, value, description)
VALUES
    ('blockchain_mode', 'testnet', 'Global blockchain mode'),
    ('eth_mainnet_rpc_url', '', 'Ethereum mainnet RPC URL'),
    ('eth_testnet_rpc_url', '', 'Ethereum testnet RPC URL'),
    ('bsc_mainnet_rpc_url', 'https://bsc-dataseed1.binance.org', 'BSC mainnet RPC URL'),
    ('bsc_testnet_rpc_url', '', 'BSC testnet RPC URL'),
    ('trx_mainnet_rpc_url', 'https://api.trongrid.io', 'Tron mainnet API URL'),
    ('trx_testnet_rpc_url', 'https://api.nileex.io', 'Tron testnet API URL'),
    ('eth_mainnet_usdt_address', '0xdAC17F958D2ee523a2206206994597C13D831ec7', 'Ethereum mainnet USDT contract'),
    ('eth_testnet_usdt_address', '0x7169D38820dfd117C3FA1f22a697dBA58d90BA06', 'Ethereum testnet USDT contract'),
    ('bsc_mainnet_usdt_address', '0x55d398326f99059fF775485246999027B3197955', 'BSC mainnet USDT contract'),
    ('bsc_testnet_usdt_address', '0x337610d27c682E347C9cD60BD4b3b107C9d34dDd', 'BSC testnet USDT contract'),
    ('trx_mainnet_usdt_address', 'TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t', 'Tron mainnet USDT contract'),
    ('trx_testnet_usdt_address', 'TXYZopYRdj2D9XRtbG411XZZ3kM5VkAeBf', 'Tron testnet USDT contract'),
    ('payment_confirmations_mainnet', '12', 'Required confirmations on mainnet'),
    ('payment_confirmations_testnet', '1', 'Required confirmations on testnet'),
    ('payment_scan_blocks', '3000', 'Historical blocks scanned per poll'),
    ('payment_poll_interval_secs', '15', 'Payment monitor polling interval'),
    ('invoice_default_expiry_hours', '24', 'Default invoice expiry in hours')
ON CONFLICT (key) DO NOTHING;

INSERT INTO invoice_types (code, name, description)
VALUES
    ('SUBSCRIPTION', 'Langganan Platform', 'Biaya akses platform bulanan atau tahunan'),
    ('BOT_USAGE', 'Biaya Penggunaan Bot', 'Biaya berdasarkan jumlah bot aktif atau trading activity'),
    ('API_ACCESS', 'Akses API', 'Biaya akses API untuk integrasi pihak ketiga'),
    ('TOP_UP', 'Top Up Saldo', 'Pengisian saldo internal platform'),
    ('PENALTY', 'Penalti', 'Biaya penalti atau denda platform'),
    ('CUSTOM', 'Kustom', 'Tagihan kustom oleh admin')
ON CONFLICT (code) DO NOTHING;
