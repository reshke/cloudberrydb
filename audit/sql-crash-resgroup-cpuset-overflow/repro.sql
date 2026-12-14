SELECT format(
    'CREATE RESOURCE GROUP cpuset_overflow WITH (concurrency=2, cpuset=%L);',
    repeat('0', 2048) || ';0')
\gexec
