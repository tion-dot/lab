SELECT COUNT(*) AS transactions FROM contract_transaction;

SELECT agency_code, COUNT(*) AS transactions, SUM(obligation_cents) AS net_cents
FROM contract_transaction
GROUP BY agency_code
ORDER BY transactions DESC, agency_code ASC NULLS LAST
LIMIT 10;

-- Полуоткрытый интервал [начало, конец). Замените даты для другого периода.
SELECT COUNT(*) AS transactions, SUM(obligation_cents) AS net_cents
FROM contract_transaction
WHERE action_date >= '2024-06-01' AND action_date < '2024-06-08';
