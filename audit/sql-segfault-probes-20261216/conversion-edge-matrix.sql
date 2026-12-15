-- Exercise byte-length and lead/trail boundaries in SQL-callable encoding
-- conversions. Expected conversion errors are caught one input at a time.
SET statement_timeout = '300s';

DO $f$
DECLARE
    all_encodings text[] := ARRAY[
        'SQL_ASCII', 'EUC_JP', 'EUC_CN', 'EUC_KR', 'EUC_TW',
        'EUC_JIS_2004', 'UTF8', 'MULE_INTERNAL', 'LATIN1', 'LATIN2',
        'LATIN3', 'LATIN4', 'LATIN5', 'LATIN6', 'LATIN7', 'LATIN8',
        'LATIN9', 'LATIN10', 'WIN1256', 'WIN1258', 'WIN866', 'WIN874',
        'KOI8R', 'WIN1251', 'WIN1252', 'ISO_8859_5', 'ISO_8859_6',
        'ISO_8859_7', 'ISO_8859_8', 'WIN1250', 'WIN1253', 'WIN1254',
        'WIN1255', 'WIN1257', 'KOI8U', 'SJIS', 'BIG5', 'GBK', 'UHC',
        'GB18030', 'JOHAB'
    ];
    multibyte_encodings text[] := ARRAY[
        'EUC_CN', 'EUC_TW', 'EUC_JIS_2004', 'MULE_INTERNAL',
        'GBK', 'UHC', 'GB18030', 'JOHAB'
    ];
    enc text;
    lead bytea;
    calls bigint := 0;
    b0 integer;
    b1 integer;
BEGIN
    -- Every individual byte, including NUL, high-bit and terminal lead bytes.
    FOREACH enc IN ARRAY all_encodings LOOP
        FOR b0 IN 0..255 LOOP
            BEGIN
                PERFORM convert_from(decode(lpad(to_hex(b0), 2, '0'), 'hex'), enc);
            EXCEPTION WHEN OTHERS THEN
                NULL;
            END;
            calls := calls + 1;
        END LOOP;
    END LOOP;

    -- Exhaust every two-byte sequence whose first byte has the high bit set
    -- for encodings not covered by the earlier random conversion corpus.
    FOREACH enc IN ARRAY multibyte_encodings LOOP
        FOR b0 IN 128..255 LOOP
            FOR b1 IN 0..255 LOOP
                lead := decode(lpad(to_hex(b0), 2, '0') ||
                               lpad(to_hex(b1), 2, '0'), 'hex');
                BEGIN
                    PERFORM convert_from(lead, enc);
                EXCEPTION WHEN OTHERS THEN
                    NULL;
                END;
                calls := calls + 1;
            END LOOP;
        END LOOP;
    END LOOP;
    RAISE NOTICE 'conversion boundary calls attempted: %', calls;
END
$f$;

SELECT 42;
