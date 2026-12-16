\set ON_ERROR_STOP on
DO $$
DECLARE
    depth integer;
    s text;
    doc xml;
    input text;
    xpath_expr text;
BEGIN
    FOREACH depth IN ARRAY ARRAY[0, 1, 2, 8, 64, 256, 512, 1024, 2048, 4096]
    LOOP
        s := repeat('<a>', depth) || 'value' || repeat('</a>', depth);
        BEGIN
            doc := xmlparse(document s);
            PERFORM xpath('count(//a)', doc);
            PERFORM xpath_exists('//a', doc);
            PERFORM xml_is_well_formed_document(s);
        EXCEPTION WHEN OTHERS THEN
            NULL;
        END;
    END LOOP;

    FOREACH input IN ARRAY ARRAY[
        '', '<r/>', '<r><a>v</a></r>', '<r><a></r>', '<r a="x" a="y"/>',
        '<r xmlns:p="urn:x"><p:a>v</p:a></r>',
        '<r xmlns:p=""><p:a/></r>', '<r><!--x--><![CDATA[y]]></r>',
        '<!DOCTYPE r [<!ENTITY x "x">]><r>&x;</r>',
        '<?xml version="1.0" encoding="UTF-8"?><r>é漢🙂</r>',
        '<r>&#0;</r>', '<r>&#x110000;</r>', '<r><![CDATA[unterminated</r>',
        '<r><?pi x?></r>', '<r xmlns="urn:x"><a xmlns=""/></r>',
        '<r><a/><b/></r>trailing', '<r><a>&amp;&lt;&gt;</a></r>'
    ]
    LOOP
        BEGIN
            doc := xmlparse(document input);
            PERFORM xpath('/r/*', doc);
            PERFORM xpath('count(//*)', doc);
            PERFORM xml_is_well_formed_document(input);
        EXCEPTION WHEN OTHERS THEN
            NULL;
        END;
    END LOOP;

    FOREACH xpath_expr IN ARRAY ARRAY[
        '', '/', '//a', 'count(//a)', '//*[', 'ancestor::node()//a',
        'substring("abc", -1, 3)', 'concat("a", "b")',
        'namespace::*', 'id("x")', '1 div 0', 'foo(', '///a',
        'string(/r/a[999999999999999999999])'
    ]
    LOOP
        BEGIN
            PERFORM xpath(xpath_expr, xmlparse(document '<r><a id="x">v</a></r>'));
        EXCEPTION WHEN OTHERS THEN
            NULL;
        END;
    END LOOP;

    -- Large but bounded attribute and text nodes exercise libxml buffer paths.
    BEGIN
        s := '<r a="' || repeat('x', 65536) || '">' || repeat('y', 262144) || '</r>';
        doc := xmlparse(document s);
        PERFORM xpath('string(/r)', doc);
    EXCEPTION WHEN OTHERS THEN
        NULL;
    END;
END
$$;

SELECT 42;
