# Self-referencing thesaurus dictionary probe

## Source candidate

`thesaurus_init()` in `src/backend/tsearch/dict_thesaurus.c` resolves its
configured subdictionary through `lookup_ts_dictionary_cache()`. The cache
entry has no recursive-initialization guard in this branch, so a self-reference
looked worth testing for unbounded initialization recursion.

## Result

On the assert build, creating a thesaurus dictionary with the built-in sample
file and then altering its `Dictionary` option to reference itself failed in
`verify_dictoptions()` with `ERROR: forbidden call of thesaurus or nested
call`. The error occurs while the proposed options are validated, before the
catalog update. No signal 11, ASan report, or server restart occurred. This
candidate is not a confirmed crash and is not counted as a finding.

The SQL and client result are retained here to avoid repeating the same test.
