#include "postgres.h"
#include "fmgr.h"
#include "utils/builtins.h"

PG_MODULE_MAGIC;
PG_FUNCTION_INFO_V1(false_type_in);
PG_FUNCTION_INFO_V1(false_type_out);
PG_FUNCTION_INFO_V1(false_type_analyze);

Datum
false_type_in(PG_FUNCTION_ARGS)
{
    PG_RETURN_POINTER(cstring_to_text(PG_GETARG_CSTRING(0)));
}

Datum
false_type_out(PG_FUNCTION_ARGS)
{
    PG_RETURN_CSTRING(text_to_cstring(PG_GETARG_TEXT_PP(0)));
}

Datum
false_type_analyze(PG_FUNCTION_ARGS)
{
    PG_RETURN_BOOL(false);
}
