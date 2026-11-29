#include <postgres.h>

#include <fmgr.h>
#include <h3api.h>

#include "type.h"

H3Index
h3_get_arg_index(Datum arg)
{
	H3Index index = DatumGetH3Index(arg);

	if (!isValidIndex(index))
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						errmsg("Invalid H3 index")));

	return index;
}

H3Index
h3_get_arg_cell(Datum arg)
{
	H3Index cell = DatumGetH3Index(arg);

	if (!isValidCell(cell))
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						errmsg("Invalid H3 cell index")));

	return cell;
}

void
h3_assert(int error)
{
	if (error)
		ereport(ERROR, (
						errcode(ERRCODE_EXTERNAL_ROUTINE_EXCEPTION),
						errmsg(
							"H3 error %i: %s",
							error,
							describeH3Error(error)
						),
						errhint("https://h3geo.org/docs/library/errors#table-of-error-codes")));
}
