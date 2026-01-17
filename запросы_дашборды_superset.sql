--1. Количество срабатываний фрод-правил (Онлайн) Linechart
    SELECT
        toStartOfHour(dt) as hour,
        count() as count
    FROM v_unified_transactions
    WHERE dt > now() - INTERVAL 24 HOUR
    GROUP BY hour
    ORDER BY hour;

--2. Количество срабатываний фрод-правил (Онлайн) PIE CHART
    SELECT
        rule,
        count() as count
    FROM (
        SELECT
            replace(replace(arrayJoin(splitByChar(',', rules_triggered)), '["', ''), '"]', '') as rule
        FROM v_unified_transactions
        WHERE result = 'FRAUD' AND rules_triggered != '' AND rules_triggered != '[]'
    )
    GROUP BY rule
    ORDER BY count DESC;
--3. Heatmap по странам (Каждый час)
      SELECT
          country,
          toStartOfHour(dt) as hour,
          count() as fraud_count -- Можно заменить на sum(amount) если нужна сумма
      FROM v_unified_transactions
      WHERE result = 'FRAUD' AND dt > now() - INTERVAL 24 HOUR -- Смотрим за последние 24 часа
      GROUP BY country, hour;
--4. Общий счетчик заблокированных --counter
        SELECT count() as blocked_count
        FROM v_unified_transactions
        WHERE result = 'FRAUD';
--5. Динамика заблокированных (онлайн):
        SELECT toStartOfMinute(dt) as minute, count() as blocked
        FROM v_unified_transactions -- Лучше брать из ONLINE слоя, если возможно
        WHERE result = 'FRAUD' AND dt > now() - INTERVAL 30 MINUTE
        GROUP BY minute
        ORDER BY minute;
--6. Счетчик "спасенных" денег (Онлайн)
    SELECT sum(amount) as saved_money
    FROM v_unified_transactions
    WHERE result = 'FRAUD';






