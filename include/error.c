#include <postgres.h>

#include <fmgr.h>
#include <h3api.h>
#include <utils/builtins.h>
#include <utils/guc.h>

#include "type.h"

H3Index
h3_get_arg_cell(Datum arg)
{
	H3Index cell = DatumGetH3Index(arg);

	char *strict = GetConfigOptionByName("h3.strict", NULL, true);
	bool strict_enabled = false;

	if (strict)
	{
		parse_bool(strict, &strict_enabled);
		pfree(strict);
	}

	if (strict_enabled && !isValidCell(cell))
		ereport(ERROR, (errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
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
