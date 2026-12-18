TRUNCATE merge_concurrent_probe.target;
INSERT INTO merge_concurrent_probe.target SELECT g, 0 FROM generate_series(1, 1000) g;
