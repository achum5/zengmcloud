import { assert, test, vi } from "vitest";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import type { Props, SortBy } from "../DataTable/index.tsx";
import type { State } from "../DataTable/loadStateFromCache.ts";
import { processRows } from "../DataTable/processRows.ts";
import type { OfferType } from "./Offer.tsx";

const ABBREVS = ["UTA", "PHI", "PHX", "SAC", "MIA", "BOS"];

let table: Props<any> | undefined;
vi.mock("../DataTable/index.tsx", () => ({
	DataTable: (props: Props<any>) => {
		table = props;
		return null;
	},
}));
// What the cells draw needs a browser, and isn't what's tested
vi.mock("../SaveTrade.tsx", () => ({ SaveTrade: () => null }));
vi.mock("../HelpPopover.tsx", () => ({ HelpPopover: () => null }));
vi.mock("../TradeMood.tsx", () => ({
	TradeMoodButton: () => null,
	TradeMoodValue: () => null,
}));
vi.mock("../wrappedCurrency.ts", () => ({ wrappedCurrency: () => null }));
vi.mock("../TeamAbbrevLink.tsx", () => ({
	wrappedTeamAbbrevLink: ({ abbrev }: { abbrev: string }) => abbrev,
}));
vi.mock("../../views/Trade/Summary.tsx", () => ({
	OvrChange: () => null,
	getToTids: () => [],
}));
vi.mock("../../util/local.ts", () => ({
	useLocal: () => ({
		hideTeamRatings: true,
		teamInfoCache: ABBREVS.map((abbrev) => ({ abbrev })),
		userTid: 99,
	}),
}));

const { OfferTable } = await import("./OfferTable.tsx");

// [your change, the other team's], by tid
const CHANGES: [number, number][] = [
	[15, -1],
	[16, -9],
	[11, -5],
	[19, -12],
	[8, 0],
	[13, 3],
];

const sorted = (colIndex: number, order: "asc" | "desc") => {
	const offers = CHANGES.map(([yours, other], tid) => ({
		tid,
		won: 1,
		lost: 1,
		payroll: 0,
		sides: [{ tid: 99 }, { tid, won: 1, lost: 1, payroll: 0 }],
		summary: {
			teams: [
				{ ovrBefore: 50, ovrAfter: 50 + yours },
				{ ovrBefore: 50, ovrAfter: 50 + other },
			],
		},
	})) as unknown as OfferType[];
	renderToStaticMarkup(
		createElement(OfferTable, {
			assetCols: [],
			challengeNoRatings: false,
			getAssetColContents: () => [],
			handleNegotiate: () => {},
			hideTradeMood: true,
			offers,
			salaryCap: 100000,
			salaryCapType: "soft",
		}),
	);
	const { cols, rows } = table!;
	const sortBys: SortBy[] = [[colIndex, order]];
	return processRows({
		// The league shows coarse ratings too, which must not touch a team's change
		coarseRatings: true,
		cols,
		rows,
		state: {
			colOrder: cols.map((_, i) => ({ colIndex: i })),
			enableFilters: false,
			filters: [],
			searchText: "",
			sortBys,
		} as unknown as State,
	}).map((row) => ABBREVS[row.key as number]);
};

test("offers sort by the symbols shown, and by team within the same symbols", () => {
	// ++++ PHI SAC, +++ BOS PHX UTA, ++ MIA
	assert.deepEqual(sorted(3, "desc"), [
		"PHI",
		"SAC",
		"BOS",
		"PHX",
		"UTA",
		"MIA",
	]);
	assert.deepEqual(sorted(3, "asc"), [
		"MIA",
		"BOS",
		"PHX",
		"UTA",
		"PHI",
		"SAC",
	]);
	// + BOS, 0 MIA, - PHX UTA, -- PHI, --- SAC
	assert.deepEqual(sorted(4, "desc"), [
		"BOS",
		"MIA",
		"PHX",
		"UTA",
		"PHI",
		"SAC",
	]);
});
