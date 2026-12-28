import type {
	Col,
	DataTableRow,
	MetadataType,
	Props,
	SortBy,
	SuperCol,
} from "./index.tsx";
import { normalizeIntl } from "../../../common/normalizeIntl.ts";
import { orderBy } from "../../../common/utils.ts";
import {
	coarsenRating,
	isCoarsenedRatingCol,
} from "../../../common/coarsenRating.ts";
import createFilterFunction from "./createFilterFunction.ts";
import getSearchVal from "./getSearchVal.tsx";
import getSortVal from "./getSortVal.tsx";
import type { State } from "./loadStateFromCache.ts";

// Last resort for a table that shows ratings but has no Name column to break
// ties with. A fixed pseudo-random number per row, from its key (the pid, for
// a player table) - FNV-1a, which scatters consecutive keys, and consecutive
// keys are exactly the correlation being hidden.
const scrambleKey = (key: DataTableRow["key"]) => {
	const str = String(key);
	let hash = 2166136261;
	for (let i = 0; i < str.length; i++) {
		hash ^= str.charCodeAt(i);
		hash = Math.imul(hash, 16777619);
	}
	return hash >>> 0;
};

// The highest tens digit a coarsened rating can show (100 floors to 10).
// Anything above it in a rating column can only be an exact rating.
const MAX_TENS_DIGIT = 10;

// Which cells of a table row hold ratings from ONE ratings row of a player (or
// team), as a group id per column - undefined for a column that isn't one.
//
// The scale a rating is shown on belongs to its ratings row, not to the one
// number: player.format floors a row whole or leaves it whole (Coarse
// Ratings' one per-row rule, seasonShownCoarse). So the cells of one group are
// on one scale together. By default that is every rating column of the table
// row. A super column header splits them, because each one is a different
// ratings row (Draft History's At Draft / Current / Peak), and so do the
// columns named for another season of his (Peak Ovr, Rookie Ovr). Prog is a
// difference between two rows, so it is in no group.
export const ratingScaleGroups = (
	cols: readonly Col[],
	superCols: readonly SuperCol[] | undefined,
): (number | undefined)[] => {
	const ids = new Map<string, number>();
	const groups: (number | undefined)[] = [];
	let superColIndex = 0;
	let superColUsed = 0;
	for (const col of cols) {
		// (A table's super columns cover its columns in their original order,
		// as they are given here.)
		const superCol = superCols?.[superColIndex];
		const key = col.key;
		if (isCoarsenedRatingCol(key) && key !== "Prog") {
			const season = key === "Peak Ovr" || key === "Rookie Ovr" ? key : "row";
			const id = `${superCol ? superColIndex : -1}:${season}`;
			let group = ids.get(id);
			if (group === undefined) {
				group = ids.size;
				ids.set(id, group);
			}
			groups.push(group);
		} else {
			groups.push(undefined);
		}
		if (superCol) {
			superColUsed += 1;
			if (superColUsed >= superCol.colspan) {
				superColIndex += 1;
				superColUsed = 0;
			}
		}
	}
	return groups;
};

type RowsProps = {
	// The "hide ratings ones digit" mode is on, so every rating column is a
	// ten-way tie and the tiebreak has to come from somewhere that isn't the
	// hidden digit.
	coarseRatings?: boolean;
	state: State;
} & Pick<Props<MetadataType>, "cols" | "rankCol" | "rows" | "superCols">;

// The rows that are to be shown, in order, as they were given: their cells
// are for displayRows. (A table can have 100,000s of rows, and shows a page of
// them. A row's data may be made only when it's asked for, so it's asked for
// once where several cells of it are looked at.)
export const filterAndSortRows = ({
	coarseRatings,
	cols,
	rows,
	state,
	superCols,
}: Omit<RowsProps, "rankCol" | "state"> & {
	state: Pick<State, "enableFilters" | "filters" | "searchText" | "sortBys">;
}): DataTableRow<MetadataType>[] => {
	const filterFunctions = state.enableFilters
		? state.filters.map((filter, i) =>
				createFilterFunction(
					filter,
					cols[i] ? cols[i].sortType : undefined,
					cols[i] ? cols[i].searchType : undefined,
				),
			)
		: [];
	const skipFiltering = state.searchText === "" && !state.enableFilters;
	const searchText = normalizeIntl(state.searchText);
	const rowsFiltered = skipFiltering
		? rows
		: rows.filter((row) => {
				const { data } = row;

				// Search
				if (state.searchText !== "") {
					let found = false;

					for (let i = 0; i < data.length; i++) {
						// cols[i] might be undefined if number of columns in a table changed
						if (cols[i]?.noSearch) {
							continue;
						}

						if (normalizeIntl(getSearchVal(data[i])).includes(searchText)) {
							found = true;
							break;
						}
					}

					if (!found) {
						return false;
					}
				}

				// Filter
				if (state.enableFilters) {
					for (let i = 0; i < data.length; i++) {
						// cols[i] might be undefined if number of columns in a table changed
						if (cols[i]?.noSearch) {
							continue;
						}

						if (filterFunctions[i] && filterFunctions[i]!(data[i]) === false) {
							return false;
						}
					}
				}

				return true;
			});

	if (state.sortBys === undefined) {
		return rowsFiltered;
	}

	const colIndex = (sortBy: SortBy) => {
		const i = sortBy[0];
		if (typeof i !== "number" || i >= cols.length) {
			return 0;
		}
		return i;
	};

	const valueIn = (data: DataTableRow["data"], i: number) =>
		getSortVal(data[i >= data.length ? 0 : i], cols[i]!.sortType);
	const valueOf = (row: DataTableRow<MetadataType>, i: number) =>
		valueIn(row.data, i);

	// A rating cell on the exact scale, in Coarse Ratings, beside the tens
	// digits everyone else shows (see the sort below).
	//
	// The page can say so for the whole row (coarseExempt: Player Ratings'
	// prospects). Where it doesn't, the row says it: its scale is its ratings
	// row's (ratingScaleGroups), and a tens digit is never above 10, so one
	// rating above 10 in a group puts every cell of the group on the exact
	// scale - a weak prospect's 8 Ovr is exact, his 16 Pot says so. Read off
	// one cell alone, an exact 8 (that Ovr, any big man's three-point
	// rating) was taken for a tens digit, the 80s, and sorted above every
	// 50.
	const scaleGroups = coarseRatings ? ratingScaleGroups(cols, superCols) : [];
	const exactGroupsOf = new Map<DataTableRow<MetadataType>, Set<number>>();
	const exactGroups = (row: DataTableRow<MetadataType>) => {
		let exact = exactGroupsOf.get(row);
		if (!exact) {
			exact = new Set();
			const { data } = row;
			const numCols = Math.min(cols.length, data.length);
			for (let j = 0; j < numCols; j++) {
				const group = scaleGroups[j];
				if (group === undefined || exact.has(group)) {
					continue;
				}
				const value = valueIn(data, j);
				if (typeof value === "number" && value > MAX_TENS_DIGIT) {
					exact.add(group);
				}
			}
			exactGroupsOf.set(row, exact);
		}
		return exact;
	};

	const sortKeys: ((row: DataTableRow<MetadataType>) => any)[] = [];
	const orders: ("asc" | "desc")[] = [];

	for (const sortBy of state.sortBys) {
		const i = colIndex(sortBy);
		const order = sortBy[1];

		if (cols[i]?.blanksLast) {
			sortKeys.push((row) => {
				const value = valueOf(row, i);
				return value === -Infinity || value == null || value === "" ? 1 : 0;
			});
			orders.push("asc");
		}

		// A row exempt from the coarsening (a draft prospect, when the setting
		// spares them) still carries exact ratings, so its 78 sits in the same
		// column as everyone else's 7. Compared straight, 78 beats every real 8
		// and the whole draft class floats to the top of the table.
		//
		// So where the column mixes the two scales, an exact row sorts by the
		// decade it would have shown, and within the decade it is one of the
		// tie like everyone else, broken by name below (Alex, 12-21: an
		// undrafted free agent's exact 56 Pot shows in his alphabetical place
		// among the 5s). Nothing in where he lands says anything about the
		// others' ones digits, or his own place among them.
		//
		// Exempt rows are more than the prospects - a retired player, this
		// device's own team, seasons once shown exact - and few pages flag
		// them, so the cell's group says it (exactGroups above). Prog, a
		// year-over-year change, is in no group: a difference is never read
		// as a rating. A column with only exact rows (a draft class, your own
		// roster) sorts by its numbers.
		const group = scaleGroups[i];
		const exactAt = (row: DataTableRow<MetadataType>) =>
			!!row.coarseExempt ||
			(group !== undefined && exactGroups(row).has(group));
		if (
			coarseRatings &&
			isCoarsenedRatingCol(cols[i]?.key) &&
			rowsFiltered.some(exactAt) &&
			!rowsFiltered.every(exactAt)
		) {
			sortKeys.push((row) => {
				const value = valueOf(row, i);
				if (exactAt(row) && typeof value === "number") {
					return coarsenRating(value);
				}
				return value;
			});
			orders.push(order);
			continue;
		}

		sortKeys.push((row) => valueOf(row, i));
		orders.push(order);
	}

	// Sorting by a coarsened rating puts everyone in a decade on the same
	// number, and every one of them SHOULD tie - that's the mode working. But
	// a stable sort then breaks those ties by the order the rows arrived in,
	// which is the order the worker read them out of the database, and draft
	// classes are written to it best-first. So "sort by Ovr" quietly ranked
	// the 6s from 69 down to 60: the exact digit the mode exists to hide.
	//
	// Break the tie by name instead. Alphabetical says nothing about a rating,
	// it's the same order clicking the Name header gives, and it's stable, so
	// the table doesn't reshuffle between renders. Always ascending, whichever
	// way the ratings are pointing - if the names flipped too, reading the two
	// directions against each other would hand the digit straight back.
	const tieBreak =
		coarseRatings &&
		state.sortBys.some((sortBy) => isCoarsenedRatingCol(cols[sortBy[0]]?.key));
	const nameIndex = tieBreak ? cols.findIndex((col) => col.key === "Name") : -1;

	const tieBreakKey =
		nameIndex >= 0
			? (row: DataTableRow<MetadataType>) =>
					getSortVal(row.data[nameIndex], cols[nameIndex]!.sortType)
			: // No name to sort on, so fall back to scattering the tie. Never
				// leave it to the incoming order, which is the leak.
				(row: DataTableRow<MetadataType>) => scrambleKey(row.key);

	return orderBy(
		rowsFiltered,
		tieBreak ? [...sortKeys, tieBreakKey] : sortKeys,
		tieBreak ? [...orders, "asc"] : orders,
	);
};

// The cells of some of those rows, as they're shown: the columns that are, in
// their order. start: how many rows come before these.
export const displayRows = (
	rows: DataTableRow<MetadataType>[],
	{
		cols,
		rankCol,
		start = 0,
		state,
	}: Pick<RowsProps, "cols" | "rankCol" | "state"> & { start?: number },
) => {
	const colOrderFiltered = state.colOrder.filter(
		({ hidden, colIndex }) => !hidden && cols[colIndex],
	);

	return rows.map((row, i) => {
		const { data, ...rest } = row;
		return {
			...rest,
			data: colOrderFiltered.map(({ colIndex }) =>
				colIndex === rankCol ? start + i + 1 : data[colIndex],
			),
		};
	});
};

export const processRows = (props: RowsProps) =>
	displayRows(filterAndSortRows(props), props);
