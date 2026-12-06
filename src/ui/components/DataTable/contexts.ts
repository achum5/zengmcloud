import { createContext } from "react";
import type { SelectedRows } from "./useBulkSelectRows.ts";
import type { MetadataType, Props, RowSelect, SortBy } from "./index.tsx";

export const DataTableContext = createContext<
	{
		// One entry per displayed column, in display order
		colAlignClasses: (string | undefined)[];
		highlightCols: number[];
		isFiltered: boolean;
		rowSelect: RowSelect | undefined;
		selectedRows: SelectedRows<MetadataType>;
		showBulkSelectCheckboxes: boolean;
		showRowLabels: boolean | undefined;
		sortBys: SortBy[] | undefined;
	} & Pick<Props, "clickable" | "disableBulkSelectKeys">
>({} as any);
