/*-------------------------------------------------------------------------
 *
 * rowtypes.h
 *	Declarations for generic composite type helpers.
 *
 *-------------------------------------------------------------------------
 */
#ifndef ROWTYPES_H
#define ROWTYPES_H

#include "access/htup_details.h"

extern void record_validate_tuple(HeapTuple tuple, TupleDesc tupdesc);

#endif							/* ROWTYPES_H */
