SET statement_timeout = '15s';
SELECT 'a' ~ (repeat('(?:', 5000) || 'a' || repeat(')', 5000)) AS regex_5000;
SELECT 42 AS after_5000;
SELECT 'a' ~ (repeat('(?:', 10000) || 'a' || repeat(')', 10000)) AS regex_10000;
SELECT 42 AS after_10000;
