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
// above is always the one before it.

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

type Shown = { level: number; period: HistoryPeriod };

export const ratingsHistoryRows = ({
	pid,
	season,
	history,
	open,
	toggle,
	ratingKeys,
	before,
	beforeCoarse,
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
	coarse: boolean;
	showRatings: boolean;
	// The season's row's place in the table's order: its periods go just
	// before it.
	sortValue: number;
}): DataTableRow[] => {
	const periods = historyPeriods({
		start: history.start,
		regular: history.regular,
		since: history.since,
		through: history.through,
		days: history.days,
		roundName: (round) =>
			round < 0
				? "Play-in"
				: (history.roundNames?.[round] ?? `Round ${round + 1}`),
	});

	// Each period in the order shown: an open one's own periods first.
	const shown: Shown[] = [];
	const add = (list: HistoryPeriod[], level: number) => {
		for (const period of list) {
			if (
				period.children &&
				open.has(`${seasonHistoryKey(pid, season)}:${period.key}`)
			) {
				add(period.children, level + 1);
			}
			shown.push({ level, period });
		}
	};
	add(periods, 0);

	let above: { ratings: Record<string, unknown>; coarse: boolean } = {
		ratings: before ?? {},
		coarse: beforeCoarse,
	};
	return shown.map(({ level, period }, i) => {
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
					sortValue: sortValue - 1 + (i + 1) / (shown.length + 1),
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
