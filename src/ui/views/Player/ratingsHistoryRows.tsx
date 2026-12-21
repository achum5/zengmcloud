import clsx from "clsx";
import type { DataTableRow } from "../../components/DataTable/index.tsx";
import { wrappedSkillsBlock } from "../../components/SkillsBlock.tsx";
import {
	historyPeriods,
	type HistoryPeriod,
	stateThrough,
} from "../../../common/ratingsLog.ts";
import type {
	RatingsHistory,
	RatingsHistoryState,
} from "../../../common/types.ts";
import { ratingChangeClass } from "./ratingChangeClass.ts";

// A SEASON'S RATINGS THROUGH IT, in the player page's ratings table. Tapping
// a season's caret opens its periods between last season's row and its own:
// preseason, then months (or stretches of league days), each opening into
// weeks, each into the days something changed (common/ratingsLog.ts
// historyPeriods). A period's row shows his ratings at its end, as the
// season's row shows them; a number that moved since the row above it is
// tinted like a season's. A period's own periods open above it, so the row
// above is always the one before it. A season with more than one row (a long
// injury's loss starts one) has each of its rows where it falls: the periods
// before it above it, the ones after below.

// Which seasons and periods are open: `${pid}:${season}` and
// `${pid}:${season}:${period key}`.
export type OpenHistory = ReadonlySet<string>;

export const seasonHistoryKey = (pid: number, season: number) =>
	`${pid}:${season}`;

// The caret beside a season or a period that opens.
export const HistoryCaret = ({ open }: { open: boolean }) => (
	<span
		className={clsx(
			"ratings-history-caret glyphicon glyphicon-triangle-right",
			open && "open",
		)}
		aria-hidden
	/>
);

type Shown = { level: number; period: HistoryPeriod; row: number };

export const ratingsHistoryRows = ({
	pid,
	season,
	history,
	open,
	toggle,
	ratingKeys,
	before,
	beforeCoarse,
	seasonRows,
	coarse,
	showRatings,
	sortValue,
}: {
	pid: number;
	season: number;
	history: RatingsHistory;
	open: OpenHistory;
	toggle: (key: string) => void;
	// The table's columns' ratings, "ovr" and "pot" first.
	ratingKeys: readonly string[];
	// The row above the season's periods (last season's), and whether it's
	// shown on the tens digit.
	before: Record<string, unknown> | undefined;
	beforeCoarse: boolean;
	// The season's own rows, in order, and whether each is on the tens digit.
	seasonRows: readonly {
		ratings: Record<string, unknown>;
		coarse: boolean;
	}[];
	coarse: boolean;
	showRatings: boolean;
	// The season's first row's place in the table's order (its others' are
	// the next ones): each period goes just before the row it comes before.
	sortValue: number;
}): DataTableRow[] => {
	// (Each row where it falls only when the log has where they all began.)
	const rows =
		history.rows !== undefined && history.rows.length === seasonRows.length - 1
			? history.rows
			: undefined;
	const periods = historyPeriods({
		start: history.start,
		regular: history.regular,
		since: history.since,
		through: history.through,
		days: history.days,
		rows,
		roundName: (round) =>
			round < 0
				? "Play-in"
				: (history.roundNames?.[round] ?? `Round ${round + 1}`),
	});

	// Each period in the order shown: an open one's own periods first.
	const shown: Shown[] = [];
	const add = (list: HistoryPeriod[], level: number, row: number) => {
		for (const period of list) {
			const periodRow = period.row ?? row;
			if (
				period.children &&
				open.has(`${seasonHistoryKey(pid, season)}:${period.key}`)
			) {
				add(period.children, level + 1, periodRow);
			}
			shown.push({ level, period, row: periodRow });
		}
	};
	add(periods, 0, 0);
	const perRow = new Map<number, number>();
	for (const { row } of shown) {
		perRow.set(row, (perRow.get(row) ?? 0) + 1);
	}

	let above: { ratings: Record<string, unknown>; coarse: boolean } = {
		ratings: before ?? {},
		coarse: beforeCoarse,
	};
	let lastRow = 0;
	let inRow = 0;
	return shown.map(({ level, period, row }) => {
		if (row !== lastRow) {
			// (Below one of the season's rows: that's the row above.)
			above = seasonRows[row - 1] ?? above;
			lastRow = row;
			inRow = 0;
		}
		inRow += 1;
		const state: RatingsHistoryState = stateThrough(
			history.open,
			history.days,
			period.to,
		);
		const previous = above;
		above = { ratings: state.ratings, coarse };
		const key = `${seasonHistoryKey(pid, season)}:${period.key}`;
		const isOpen = open.has(key);
		const indent = { paddingLeft: `${0.9 * level}em` };
		const label = period.children ? (
			<button
				type="button"
				className="ratings-history-period"
				style={indent}
				onClick={() => toggle(key)}
				title={period.title}
				aria-expanded={isOpen}
			>
				<HistoryCaret open={isOpen} />
				{period.label}
			</button>
		) : (
			<span
				className="ratings-history-period ratings-history-leaf"
				style={indent}
				title={period.title}
			>
				{period.label}
			</span>
		);
		return {
			key: `history-${key}`,
			// (Only beside its season, in the table's order by year.)
			classNames: ({ sortBys }) =>
				clsx(
					"ratings-history-row",
					sortBys !== undefined &&
						sortBys.length > 0 &&
						sortBys[0]![0] !== 0 &&
						"d-none",
				),
			data: [
				{
					value: label,
					searchValue: season,
					sortValue: sortValue + row - 1 + inRow / (perRow.get(row)! + 1),
				},
				null,
				null,
				state.pos,
				...ratingKeys.map((rating) =>
					showRatings
						? {
								value: state.ratings[rating],
								classNames: ratingChangeClass(
									state.ratings[rating],
									previous.ratings[rating],
									coarse,
									previous.coarse,
								),
							}
						: null,
				),
				wrappedSkillsBlock({
					className: "skills-alone",
					skills: state.skills,
				}),
				null,
			],
		};
	});
};
