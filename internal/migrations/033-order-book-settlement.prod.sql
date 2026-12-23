-- =============================================================================
-- GENERATED FILE — DO NOT EDIT BY HAND
-- =============================================================================
-- Source : internal/migrations/033-order-book-settlement.sql
-- Script : scripts/generate_prod_migrations.py
--
-- Manual-apply mainnet override. The embedded migration loader skips
-- *.prod.sql, so apply via:
--
--     kwil-cli exec-sql --file <this file> --sync \
--         --private-key $PRIVATE_KEY --provider $PROVIDER
--
-- Prerequisite: erc20-bridge/000-extension.prod.sql must be applied
-- FIRST so the eth_truf and eth_usdc bridge instances exist.
-- =============================================================================

CREATE OR REPLACE ACTION ob_batch_unlock_collateral(
    $query_id INT,
    $bridge TEXT,
    $pids INT[],
    $wallet_hexes TEXT[],
    $amounts NUMERIC(78, 0)[],
    $outcomes BOOL[]
) PRIVATE {
    -- 0. Check every entry before any money moves: the four arrays line up, and
    --    each entry has a participant, an outcome, a 0x-prefixed 42-char wallet
    --    and a positive amount. NULL is checked on its own: kwil evaluates
    --    TRUE OR NULL as NULL, so a combined "IS NULL OR ..." would let it pass.
    $entry_count INT := COALESCE(array_length($wallet_hexes), 0);
    if COALESCE(array_length($pids), 0) != $entry_count
        OR COALESCE(array_length($amounts), 0) != $entry_count
        OR COALESCE(array_length($outcomes), 0) != $entry_count {
        ERROR('Batch unlock arrays must have the same length');
    }

    -- The wallet's length and prefix come from the query: SQL functions such
    -- as length() cannot run inside the body of a loop over a query.
    for $entry in
        SELECT u.pid, u.wallet_hex, u.amount, u.outcome,
               length(u.wallet_hex) AS wallet_len,
               LOWER(substring(u.wallet_hex, 1, 2)) AS wallet_prefix
        FROM UNNEST($pids, $wallet_hexes, $amounts, $outcomes) AS u(pid, wallet_hex, amount, outcome)
    {
        $chk_pid INT := $entry.pid;
        $chk_wallet TEXT := $entry.wallet_hex;
        $chk_amount NUMERIC(78, 0) := $entry.amount;
        $chk_outcome BOOL := $entry.outcome;
        $chk_wallet_len INT := $entry.wallet_len;
        $chk_wallet_prefix TEXT := $entry.wallet_prefix;

        if $chk_pid IS NULL {
            ERROR('Batch unlock participant is required');
        }
        if $chk_outcome IS NULL {
            ERROR('Batch unlock outcome is required');
        }
        if $chk_wallet IS NULL {
            ERROR('Batch unlock wallet is required');
        }
        if $chk_wallet_len != 42 OR $chk_wallet_prefix != '0x' {
            ERROR('Invalid batch unlock wallet format (expected 0x-prefixed hex, 42 chars)');
        }
        if $chk_amount IS NULL {
            ERROR('Batch unlock amount is required');
        }
        if $chk_amount <= 0::NUMERIC(78, 0) {
            ERROR('Batch unlock amount must be positive');
        }
    }

    -- 1. Call precompile for each unlock (Safe in loops)
    for $payout in
        SELECT u.wallet_hex, u.amount
        FROM UNNEST($wallet_hexes, $amounts) AS u(wallet_hex, amount)
    {
        if $bridge = 'eth_usdc' {
            eth_usdc.unlock($payout.wallet_hex, $payout.amount);
        } else if $bridge = 'eth_truf' {
            eth_truf.unlock($payout.wallet_hex, $payout.amount);
        } else {
            ERROR('Invalid bridge. Supported: eth_usdc, eth_truf');
        }
    }

    -- 2. Record all impacts using a loop to avoid "unknown variable" in INSERT...SELECT
    $next_id INT;
    for $row in SELECT COALESCE(MAX(id), 0::INT) + 1 as val FROM ob_net_impacts {
        $next_id := $row.val;
    }

    for $imp in
        SELECT pid, outcome, amount
        FROM UNNEST($pids, $outcomes, $amounts) AS u(pid, outcome, amount)
    {
        $cur_pid INT := $imp.pid;
        $cur_outcome BOOL := $imp.outcome;
        $cur_amount NUMERIC(78,0) := $imp.amount;

        if $cur_pid IS NOT NULL {
            ob_record_net_impact($next_id, $query_id, $cur_pid, $cur_outcome, 0::INT8, $cur_amount, FALSE);
            $next_id := $next_id + 1;
        }
    }
};

CREATE OR REPLACE ACTION distribute_fees(
    $query_id INT,
    $total_fees NUMERIC(78, 0),
    $winning_outcome BOOL
) PRIVATE {
    $bridge TEXT;
    $query_components BYTEA;
    
    $min_pid INT;
    $remainder NUMERIC(78, 0) := '0'::NUMERIC(78, 0);
    $pids INT[];
    $wallet_hexes TEXT[];
    $amounts NUMERIC(78, 0)[];
    $outcomes BOOL[];

    for $row in SELECT bridge, query_components FROM ob_queries WHERE id = $query_id {
        $bridge := $row.bridge;
        $query_components := $row.query_components;
    }

    -- 75/12.5/12.5 split
    $lp_share NUMERIC(78, 0) := ($total_fees * 75::NUMERIC(78, 0)) / 100::NUMERIC(78, 0);
    $infra_share NUMERIC(78, 0) := ($total_fees * 125::NUMERIC(78, 0)) / 1000::NUMERIC(78, 0);
    $lp_share := $lp_share + ($total_fees - $lp_share - (2::NUMERIC(78, 0) * $infra_share));

    -- Pre-compute block_count and create parent distribution record early
    -- so DP and validator detail rows can reference it via FK
    $block_count INT := 0;
    for $row in SELECT COUNT(DISTINCT block) as cnt FROM ob_rewards WHERE query_id = $query_id { $block_count := $row.cnt; }

    $lp_count INT := 0;
    $actual_fees_distributed NUMERIC(78, 0) := '0'::NUMERIC(78, 0);
    $distribution_id INT;
    for $row in SELECT COALESCE(MAX(id), 0) + 1 as val FROM ob_fee_distributions { $distribution_id := $row.val; }

    -- PRE-INSERT PARENT RECORD with placeholders (updated at end with final values)
    INSERT INTO ob_fee_distributions (
        id, query_id, total_fees_distributed, total_dp_fees, total_validator_fees, total_lp_count, block_count, distributed_at
    ) VALUES (
        $distribution_id, $query_id, '0'::NUMERIC(78, 0), '0'::NUMERIC(78, 0), '0'::NUMERIC(78, 0), 0, $block_count, @block_timestamp
    );

    -- Payout Data Provider
    $dp_addr BYTEA;
    for $row in tn_utils.unpack_query_components($query_components) { $dp_addr := $row.data_provider; }

    $actual_dp_fees NUMERIC(78, 0) := '0'::NUMERIC(78, 0);
    if $dp_addr IS NOT NULL AND $infra_share > '0'::NUMERIC(78, 0) {
        $dp_wallet_hex TEXT := '0x' || encode($dp_addr, 'hex');
        if $bridge = 'eth_usdc' {
            eth_usdc.unlock($dp_wallet_hex, $infra_share); 
        } else if $bridge = 'eth_truf' {
            eth_truf.unlock($dp_wallet_hex, $infra_share); 
        }$actual_dp_fees := $infra_share;

        -- Ensure DP has a participant record so the fee is tracked in ob_net_impacts
        $dp_pid INT;
        for $p in SELECT id FROM ob_participants WHERE wallet_address = $dp_addr { $dp_pid := $p.id; }
        if $dp_pid IS NULL {
            INSERT INTO ob_participants (id, wallet_address)
            SELECT COALESCE(MAX(id), 0) + 1, $dp_addr
            FROM ob_participants;
            for $p in SELECT id FROM ob_participants WHERE wallet_address = $dp_addr { $dp_pid := $p.id; }
        }
        if $dp_pid IS NOT NULL {
            $next_id_dp INT;
            for $row in SELECT COALESCE(MAX(id), 0::INT) + 1 as val FROM ob_net_impacts { $next_id_dp := $row.val; }
            ob_record_net_impact($next_id_dp, $query_id, $dp_pid, $winning_outcome, 0::INT8, $infra_share, FALSE);

            -- Record DP in distribution details so indexer picks it up
            INSERT INTO ob_fee_distribution_details (distribution_id, participant_id, wallet_address, reward_amount, total_reward_percent)
            VALUES ($distribution_id, $dp_pid, $dp_addr, $infra_share, 12.50::NUMERIC(10, 2));
        }
    }

    -- Payout Validators (split evenly among all active validators)
    $actual_validator_fees NUMERIC(78, 0) := '0'::NUMERIC(78, 0);

    if $infra_share > '0'::NUMERIC(78, 0) {
        $validator_count INT := tn_utils.get_validator_count();

        if $validator_count > 0 {
            $per_validator NUMERIC(78, 0) := $infra_share / $validator_count::NUMERIC(78, 0);
            $val_remainder NUMERIC(78, 0) := $infra_share - ($per_validator * $validator_count::NUMERIC(78, 0));
            $first_validator BOOL := TRUE;
            $val_pct NUMERIC(10, 2) := 12.50::NUMERIC(10, 2) / $validator_count::NUMERIC(10, 2);
            $val_pct_remainder NUMERIC(10, 2) := 12.50::NUMERIC(10, 2) - ($val_pct * $validator_count::NUMERIC(10, 2));

            for $v in tn_utils.get_validators() {
                -- Extract row fields to local variables (Kuneiform SQL generator limitation)
                $v_wallet_hex TEXT := $v.wallet_hex;
                $v_wallet_bytes BYTEA := $v.wallet_bytes;
                $v_payout NUMERIC(78, 0) := $per_validator;
                $v_pct NUMERIC(10, 2) := $val_pct;

                -- Give remainder to first validator (deterministic: sorted by pubkey)
                if $first_validator {
                    $v_payout := $v_payout + $val_remainder;
                    $v_pct := $v_pct + $val_pct_remainder;
                    $first_validator := FALSE;
                }

                -- Skip validators with zero payout (e.g., infra_share < validator_count)
                if $v_payout > '0'::NUMERIC(78, 0) {
                    -- Unlock funds via bridge
                    if $bridge = 'eth_usdc' {
                        eth_usdc.unlock($v_wallet_hex, $v_payout); 
                    } else if $bridge = 'eth_truf' {
                        eth_truf.unlock($v_wallet_hex, $v_payout); 
                    }-- Ensure validator has a participant record
                    $v_pid INT;
                    for $p in SELECT id FROM ob_participants WHERE wallet_address = $v_wallet_bytes { $v_pid := $p.id; }
                    if $v_pid IS NULL {
                        INSERT INTO ob_participants (id, wallet_address)
                        SELECT COALESCE(MAX(id), 0) + 1, $v_wallet_bytes
                        FROM ob_participants;
                        for $p in SELECT id FROM ob_participants WHERE wallet_address = $v_wallet_bytes { $v_pid := $p.id; }
                    }
                    if $v_pid IS NOT NULL {
                        $next_id_val INT;
                        for $row in SELECT COALESCE(MAX(id), 0::INT) + 1 as val FROM ob_net_impacts { $next_id_val := $row.val; }
                        ob_record_net_impact($next_id_val, $query_id, $v_pid, $winning_outcome, 0::INT8, $v_payout, FALSE);

                        -- Record validator in distribution details so indexer picks it up
                        INSERT INTO ob_fee_distribution_details (distribution_id, participant_id, wallet_address, reward_amount, total_reward_percent)
                        VALUES ($distribution_id, $v_pid, $v_wallet_bytes, $v_payout, $v_pct)
                        ON CONFLICT (distribution_id, participant_id) DO UPDATE
                        SET reward_amount = ob_fee_distribution_details.reward_amount + $v_payout,
                            total_reward_percent = ob_fee_distribution_details.total_reward_percent + $v_pct;
                    }

                    $actual_validator_fees := $actual_validator_fees + $v_payout;
                }
            }
        }
    }

    -- LP Distribution
    -- NOTE: sample_lp_rewards() is called in process_settlement() BEFORE ob_positions are deleted,
    -- so the final sample reads the live order book. Do NOT call it here.

    if $block_count > 0 {
        for $row in SELECT MIN(participant_id) as val FROM ob_rewards WHERE query_id = $query_id { $min_pid := $row.val; }

        -- Each LP gets its share of the summed percentages, rounded down, and
        -- the LP with the lowest id also gets the remainder, so the payouts add
        -- up to lp_share. reward_percent has 2 decimals, so x100 is an exact
        -- integer. Division rounds half up, so the floor is (n - n % d) / d.
        $pct_total NUMERIC(78, 0) := '0'::NUMERIC(78, 0);
        for $row in SELECT SUM(reward_percent) as s FROM ob_rewards WHERE query_id = $query_id {
            $pct_total := ($row.s::NUMERIC(78, 2) * 100::NUMERIC(78, 2))::NUMERIC(78, 0);
        }

        $total_calc NUMERIC(78, 0) := '0'::NUMERIC(78, 0);
        if $pct_total > '0'::NUMERIC(78, 0) {
            for $res in
                SELECT participant_id, SUM(reward_percent) as reward_percent
                FROM ob_rewards WHERE query_id = $query_id GROUP BY participant_id
            {
                $num_tmp NUMERIC(78, 0) := $lp_share * ($res.reward_percent::NUMERIC(78, 2) * 100::NUMERIC(78, 2))::NUMERIC(78, 0);
                $reward_tmp NUMERIC(78, 0) := ($num_tmp - ($num_tmp % $pct_total)) / $pct_total;
                $total_calc := $total_calc + $reward_tmp;
            }
        }
        $remainder := $lp_share - $total_calc;

        for $res in
            WITH reward_summary AS (
                SELECT r.participant_id, p.wallet_address, SUM(r.reward_percent) as reward_percent
                FROM ob_rewards r JOIN ob_participants p ON r.participant_id = p.id
                WHERE r.query_id = $query_id GROUP BY r.participant_id, p.wallet_address
            )
            SELECT participant_id, wallet_address, '0x' || encode(wallet_address, 'hex') as wallet_hex, reward_percent
            FROM reward_summary ORDER BY wallet_address
        {
            $reward_final NUMERIC(78, 0) := '0'::NUMERIC(78, 0);
            if $pct_total > '0'::NUMERIC(78, 0) {
                $num_final NUMERIC(78, 0) := $lp_share * ($res.reward_percent::NUMERIC(78, 2) * 100::NUMERIC(78, 2))::NUMERIC(78, 0);
                $reward_final := ($num_final - ($num_final % $pct_total)) / $pct_total;
            }
            if $res.participant_id = $min_pid { $reward_final := $reward_final + $remainder; }

            if $reward_final > '0'::NUMERIC(78, 0) {
                $pids := array_append($pids, $res.participant_id);
                $wallet_hexes := array_append($wallet_hexes, $res.wallet_hex);
                $amounts := array_append($amounts, $reward_final);
                $outcomes := array_append($outcomes, $winning_outcome);

                -- Record LP audit detail (skip if percent rounds to 0 at NUMERIC(10,2) precision)
                $curr_pid INT := $res.participant_id;
                $curr_wallet BYTEA := $res.wallet_address;
                $curr_reward NUMERIC(78,0) := $reward_final;
                $curr_pct NUMERIC(10,2) := $res.reward_percent::NUMERIC(10, 2);

                if $curr_pct > 0.00::NUMERIC(10, 2) {
                    INSERT INTO ob_fee_distribution_details (distribution_id, participant_id, wallet_address, reward_amount, total_reward_percent)
                    VALUES ($distribution_id, $curr_pid, $curr_wallet, $curr_reward, $curr_pct)
                    ON CONFLICT (distribution_id, participant_id) DO UPDATE
                    SET reward_amount = ob_fee_distribution_details.reward_amount + $curr_reward,
                        total_reward_percent = ob_fee_distribution_details.total_reward_percent + $curr_pct;
                }
            }
        }

        if COALESCE(array_length($pids), 0) > 0 {
            $lp_count := array_length($pids);
            $actual_fees_distributed := $lp_share;
            ob_batch_unlock_collateral($query_id, $bridge, $pids, $wallet_hexes, $amounts, $outcomes);
        }
    }

    -- UPDATE SUMMARY with final values
    UPDATE ob_fee_distributions
    SET total_fees_distributed = $actual_fees_distributed,
        total_dp_fees = $actual_dp_fees,
        total_validator_fees = $actual_validator_fees,
        total_lp_count = $lp_count
    WHERE id = $distribution_id;

    if $lp_count > 0 { DELETE FROM ob_rewards WHERE query_id = $query_id; }
};
