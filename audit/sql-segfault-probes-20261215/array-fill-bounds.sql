\set ON_ERROR_STOP 0
SELECT array_dims(array_fill(1, ARRAY[1], ARRAY[2147483647]));
SELECT array_dims(array_fill(1, ARRAY[2], ARRAY[2147483646]));
SELECT array_dims(array_fill(1, ARRAY[2], ARRAY[2147483647]));
SELECT array_dims(array_fill(1, ARRAY[1], ARRAY[-2147483648]));
SELECT array_dims(array_fill(1, ARRAY[2], ARRAY[-2147483648]));
SELECT array_dims(array_fill(1, ARRAY[0], ARRAY[2147483647]));
SELECT array_dims(array_fill(1, ARRAY[0], ARRAY[-2147483648]));
SELECT 42;
