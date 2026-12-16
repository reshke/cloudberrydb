SET statement_timeout = '15s';
SELECT 'a' ~ (repeat('(?:', 300) || 'a' || repeat(')', 300)) AS regex_300;
SELECT 42 AS after_300;
SELECT 'a' ~ (repeat('(?:', 800) || 'a' || repeat(')', 800)) AS regex_800;
SELECT 42 AS after_800;
SELECT 'a' ~ (repeat('(?:', 1500) || 'a' || repeat(')', 1500)) AS regex_1500;
SELECT 42 AS final_followup;
