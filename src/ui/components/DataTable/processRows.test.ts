import { assert, describe, test } from "vitest";
import { displayRows, filterAndSortRows, processRows } from "./processRows.ts";
import type { Col, DataTableRow, SortBy } from "./index.tsx";
import type { State } from "./loadStateFromCache.ts";

// In "hide ratings ones digit" mode every player in a decade shows the same
// number, and every one of them should tie. But a stable sort breaks that tie
// by the order the rows arrived in - and the worker reads players out of the
// database in pid order, which within a draft class is best-first. Sorting by
// Ovr therefore used to rank the 6s from 69 down to 60, which is the exact
// digit the mode exists to hide. The tiebreak is the player's name.

const cols: Col[] = [
	{ key: "Name", title: "Name" },
	{ key: "Ovr", title: "Ovr", sortType: "number" },
	{ key: "Age", title: "Age", sortType: "number" },
];

// Everyone shows a 6, listed the way the worker would hand them over: best
// true rating first, which is what must not survive to the screen.
const NAMES_BY_HIDDEN_RATING = [
	"Young Zeb",
	"Adams Mike",
	"Turner Cole",
	"Baker Ray",
	"Nolan Pete",
	"Cole Ivan",
];

const rows: DataTableRow[] = NAMES_BY_HIDDEN_RATING.map((name, i) => ({
	key: i + 1,
	data: [name, 6, 25],
}));

const state = (sortBys: SortBy[]): State =>
	({
		colOrder: cols.map((_, colIndex) => ({ colIndex })),
		currentPage: 1,
		enableFilters: false,
		filters: [],
		controls: "full",
		perPage: 100,
		prevName: "test",
		searchText: "",
		showSelectColumnsModal: false,
		sortBys,
		stickyCols: 0,
	}) as unknown as State;

const names = (coarseRatings: boolean, sortBys: SortBy[], rowsIn = rows) =>
	processRows({
		coarseRatings,
		cols,
		rows: rowsIn,
		state: state(sortBys),
	}).map((row) => row.data[0]);

const BY_OVR: SortBy[] = [[1, "desc"]];
const BY_AGE: SortBy[] = [[2, "desc"]];

const ALPHABETICAL = [...NAMES_BY_HIDDEN_RATING].sort();

describe("coarsened rating ties", () => {
	test("without the mode, ties keep the order they came in", () => {
		assert.deepEqual(names(false, BY_OVR), NAMES_BY_HIDDEN_RATING);
	});

	test("with the mode, everyone on the same number sorts by name", () => {
		assert.deepEqual(names(true, BY_OVR), ALPHABETICAL);
	});

	// Flipping the arrow reverses the ratings, not the players inside a decade -
	// two directions read against each other would give the digit back.
	test("names stay A-Z whichever way the ratings point", () => {
		assert.deepEqual(names(true, [[1, "asc"]]), ALPHABETICAL);
	});

	// Sorting by something that isn't a rating leaks nothing, and the incoming
	// order there is usually meaningful (roster order, draft order).
	test("a non-rating column is left alone even in the mode", () => {
		assert.deepEqual(names(true, BY_AGE), NAMES_BY_HIDDEN_RATING);
	});

	test("the ratings still sort ahead of the tiebreak", () => {
		const mixed: DataTableRow[] = [
			{ key: 1, data: ["Zeb", 5, 25] },
			{ key: 2, data: ["Yves", 7, 25] },
			{ key: 3, data: ["Xan", 6, 25] },
			{ key: 4, data: ["Abe", 5, 25] },
		];
		assert.deepEqual(names(true, BY_OVR, mixed), ["Yves", "Xan", "Abe", "Zeb"]);
	});

	// Nothing to alphabetize by, but the incoming order still can't be allowed
	// to stand - it's the leak.
	test("a table with no Name column scatters the tie instead", () => {
		const nameless: Col[] = [{ key: "Ovr", title: "Ovr", sortType: "number" }];
		const namelessRows: DataTableRow[] = [1, 2, 3, 4, 5, 6, 7, 8].map(
			(pid) => ({
				key: pid,
				data: [6],
			}),
		);
		const keys = processRows({
			coarseRatings: true,
			cols: nameless,
			rows: namelessRows,
			state: {
				...state([[0, "desc"]]),
				colOrder: [{ colIndex: 0 }],
			},
		}).map((row) => row.key);
		assert.notDeepEqual(keys, [1, 2, 3, 4, 5, 6, 7, 8]);
		assert.deepEqual([...keys].sort(), [1, 2, 3, 4, 5, 6, 7, 8]);
	});
});

// The prospects exemption spares undrafted players from the coarsening, so
// Player Ratings shows them at full resolution next to everyone else's tens
// digit. Compared as plain numbers, a prospect's 78 beats every real 8 and the
// entire draft class sat above the league.
describe("rows exempt from the coarsening", () => {
	// Deliberately interleaved on the way in, so nothing here can pass on the
	// incoming order alone.
	const mixed: DataTableRow[] = [
		{ key: 1, data: ["Prospect 78", 78, 20], coarseExempt: true },
		{ key: 2, data: ["Real 8", 8, 28] },
		{ key: 3, data: ["Prospect 71", 71, 19], coarseExempt: true },
		{ key: 4, data: ["Real 7", 7, 27] },
		{ key: 5, data: ["Prospect 85", 85, 20], coarseExempt: true },
		{ key: 6, data: ["Real 8 also", 8, 26] },
	];

	// In the decade he'd have shown, and in it by name with everyone else on
	// that digit (Alex, 12-21), so his place says nothing about anyone's ones
	// digit.
	test("a prospect sorts in his decade, by name", () => {
		assert.deepEqual(names(true, BY_OVR, mixed), [
			"Prospect 85",
			"Real 8",
			"Real 8 also",
			"Prospect 71",
			"Prospect 78",
			"Real 7",
		]);
	});

	// Flipping the arrow reverses the decades; the names stay A-Z.
	test("names stay A-Z with the arrow flipped", () => {
		assert.deepEqual(names(true, [[1, "asc"]], mixed), [
			"Prospect 71",
			"Prospect 78",
			"Real 7",
			"Prospect 85",
			"Real 8",
			"Real 8 also",
		]);
	});

	// Exact ratings are what the exemption is FOR, so ordering prospects by
	// their real number hides nothing.
	test("prospects on the same digit rank by their exact rating", () => {
		const class2005: DataTableRow[] = [
			{ key: 1, data: ["Bravo", 71, 20], coarseExempt: true },
			{ key: 2, data: ["Alpha", 79, 19], coarseExempt: true },
			{ key: 3, data: ["Charlie", 75, 20], coarseExempt: true },
		];
		assert.deepEqual(names(true, BY_OVR, class2005), [
			"Alpha",
			"Charlie",
			"Bravo",
		]);
	});

	// A retired player reads exact in every list, and not every page flags his
	// row - so a rating above 10, which no tens digit can be, is read as exact
	// and goes in its decade all the same.
	test("an exact rating sorts by its decade, flagged or not", () => {
		const roster: DataTableRow[] = [
			{ key: 1, data: ["Retired 67", 67, 30] },
			{ key: 2, data: ["Active 7", 7, 27] },
			{ key: 3, data: ["Retired 72", 72, 33] },
			{ key: 4, data: ["Active 6", 6, 25] },
		];
		assert.deepEqual(names(true, BY_OVR, roster), [
			"Active 7",
			"Retired 72",
			"Active 6",
			"Retired 67",
		]);
	});

	// The exemption only exists because the mode is on. With it off nobody is
	// coarsened, so there is nothing to fold back.
	test("without the mode the exact numbers just sort", () => {
		assert.deepEqual(names(false, BY_OVR, mixed), [
			"Prospect 85",
			"Prospect 78",
			"Prospect 71",
			"Real 8",
			"Real 8 also",
			"Real 7",
		]);
	});

	// Age isn't a rating - it was never coarsened, so it sorts on its face value
	// for prospect and veteran alike.
	test("a non-rating column is untouched", () => {
		assert.deepEqual(names(true, BY_AGE, mixed), [
			"Real 8",
			"Real 7",
			"Real 8 also",
			"Prospect 78",
			"Prospect 85",
			"Prospect 71",
		]);
	});
});

// A rating's scale is its ratings row's - format floors a row whole or not at
// all - so an exact rating of 10 or under is read as exact when its row shows
// a rating no tens digit can be. Read off the one number, the Draft page's
// prospect with an 8 Ovr (16 Pot) sorted above every 50, as if 8 meant 80-89.
describe("a rating is on its row's scale", () => {
	const draftCols: Col[] = [
		{ key: "Name", title: "Name" },
		{ key: "Ovr", title: "Ovr", sortType: "number" },
		{ key: "Pot", title: "Pot", sortType: "number" },
	];
	const sortedBy = (
		colsIn: Col[],
		rowsIn: DataTableRow[],
		sortBys: SortBy[],
		superCols?: { title: string; colspan: number }[],
	) =>
		processRows({
			coarseRatings: true,
			cols: colsIn,
			rows: rowsIn,
			state: {
				...state(sortBys),
				colOrder: colsIn.map((_, colIndex) => ({ colIndex })),
			} as State,
			superCols,
		}).map((row) => row.data[0]);

	// Undrafted prospects, spared the coarsening, and the page flags none.
	const prospects: DataTableRow[] = [
		{ key: 1, data: ["Weak", 8, 16] },
		{ key: 2, data: ["Best", 50, 59] },
		{ key: 3, data: ["Next", 49, 59] },
		{ key: 4, data: ["Low", 20, 33] },
	];

	test("an exact 8 Ovr sorts as 8, high to low", () => {
		assert.deepEqual(sortedBy(draftCols, prospects, [[1, "desc"]]), [
			"Best",
			"Next",
			"Low",
			"Weak",
		]);
	});

	test("and low to high", () => {
		assert.deepEqual(sortedBy(draftCols, prospects, [[1, "asc"]]), [
			"Weak",
			"Low",
			"Next",
			"Best",
		]);
	});

	// A big man's exact three-point rating beside tens digits: his row's Ovr
	// says it's exact, so it goes in with the players showing a 0.
	test("an exact individual rating under 10, among tens digits", () => {
		const ratingCols: Col[] = [
			{ key: "Name", title: "Name" },
			{ key: "Ovr", title: "Ovr", sortType: "number" },
			{ key: "rating:tp", title: "3Pt", sortType: "number" },
		];
		const league: DataTableRow[] = [
			{ key: 1, data: ["Own center", 45, 8] },
			{ key: 2, data: ["Shooter", 5, 7] },
			{ key: 3, data: ["Other center", 4, 0] },
		];
		assert.deepEqual(sortedBy(ratingCols, league, [[2, "desc"]]), [
			"Shooter",
			"Other center",
			"Own center",
		]);
	});

	// Draft History: a super column per ratings row. His At Draft row was
	// exact (a prospect), his Current row is a tens digit - the one doesn't
	// make the other exact.
	test("each super column is its own ratings row", () => {
		const historyCols: Col[] = [
			{ key: "Name", title: "Name" },
			{ key: "Ovr", title: "Ovr", sortType: "number" },
			{ key: "Pot", title: "Pot", sortType: "number" },
			{ key: "Ovr", title: "Ovr", sortType: "number" },
			{ key: "Pot", title: "Pot", sortType: "number" },
		];
		const superCols = [
			{ title: "", colspan: 1 },
			{ title: "At Draft", colspan: 2 },
			{ title: "Current", colspan: 2 },
		];
		const picks: DataTableRow[] = [
			{ key: 1, data: ["Drafted 45", 45, 60, 5, 6] },
			{ key: 2, data: ["Retired", 48, 60, 52, 52] },
			{ key: 3, data: ["Drafted 40", 40, 55, 6, 6] },
		];
		assert.deepEqual(sortedBy(historyCols, picks, [[3, "desc"]], superCols), [
			"Drafted 40",
			"Drafted 45",
			"Retired",
		]);
	});

	// A tens digit never reads exact on its own row's say-so when nothing in
	// the row is above 10.
	test("a coarse row stays coarse", () => {
		const rowsIn: DataTableRow[] = [
			{ key: 1, data: ["Seven", 7, 9] },
			{ key: 2, data: ["Exact 72", 72, 75] },
			{ key: 3, data: ["Six", 6, 6] },
		];
		assert.deepEqual(sortedBy(draftCols, rowsIn, [[1, "desc"]]), [
			"Exact 72",
			"Seven",
			"Six",
		]);
	});
});

// A blanksLast column (Draft History's Redraft) keeps its empty cells at the
// bottom in both directions.
describe("blanksLast", () => {
	const redraftCols: Col[] = [
		{ key: "Name", title: "Name" },
		{ key: "Redraft", title: "Redraft", sortType: "number", blanksLast: true },
	];
	const redraftRows: DataTableRow[] = [
		{ key: 1, data: ["Blank", { value: null, sortValue: undefined }] },
		{ key: 2, data: ["Third", { value: 3, sortValue: 3 }] },
		{ key: 3, data: ["First", { value: 1, sortValue: 1 }] },
		{ key: 4, data: ["Second", { value: 2, sortValue: 2 }] },
	];
	const sorted = (order: "asc" | "desc") =>
		processRows({
			coarseRatings: false,
			cols: redraftCols,
			rows: redraftRows,
			state: {
				...state([[1, order]]),
				colOrder: redraftCols.map((_, colIndex) => ({ colIndex })),
			} as State,
		}).map((row) => row.data[0]);

	test("ascending", () => {
		assert.deepEqual(sorted("asc"), ["First", "Second", "Third", "Blank"]);
	});

	test("descending", () => {
		assert.deepEqual(sorted("desc"), ["Third", "Second", "First", "Blank"]);
	});
});

describe("a page of a long table", () => {
	const props = {
		cols: [{ key: "#", title: "#" }, ...cols],
		rankCol: 0,
		rows: rows.map(({ key, data }) => ({ key, data: [null, ...data] })),
		state: {
			...state([[1, "asc"]]),
			colOrder: [0, 1, 2, 3].map((colIndex) => ({ colIndex })),
		},
	};

	test("is the same rows as that part of the whole table", () => {
		const page = displayRows(filterAndSortRows(props).slice(2, 4), {
			...props,
			start: 2,
		});
		assert.deepEqual(page, processRows(props).slice(2, 4));
		assert.deepEqual(
			page.map(({ data }) => data[0]),
			[3, 4],
		);
	});

	test("rows that make their cells when asked aren't asked for each cell", () => {
		let made = 0;
		const lazyRows = props.rows.map(({ key, data }) => ({
			key,
			get data() {
				made += 1;
				return data;
			},
		}));
		const ordered = filterAndSortRows({
			...props,
			rows: lazyRows,
			state: { ...props.state, searchText: "e" },
		});
		assert.isAtMost(made, 2 * lazyRows.length);

		made = 0;
		displayRows(ordered.slice(0, 2), props);
		assert.strictEqual(made, 2);
	});
});
