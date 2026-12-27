import type { RouteParams } from "../../ui/router/types.ts";
import { defineView } from "../util/defineView.ts";
import { g } from "../util/index.ts";
import {
	firstPantheonSeason,
	loadPantheon,
	pantheonLastName,
	rankPantheon,
	seatPantheon,
	type PantheonRow,
} from "../util/pantheon.ts";

// The season he is drawn in: his best for the team he did the most for (his
// Hall of Fame team).
const faceSeason = (row: PantheonRow) => {
	const lines = row.career.regular;
	const teams = new Map<number, number>();
	for (const { tid, value } of lines) {
		teams.set(tid, (teams.get(tid) ?? 0) + value);
	}
	let best: (typeof lines)[number] | undefined;
	for (const line of lines) {
		const more = best ? teams.get(line.tid)! - teams.get(best.tid)! : 1;
		if (!best || more > 0 || (more === 0 && line.value > best.value)) {
			best = line;
		}
	}
	return (best ?? row.career.playoffs[0]!).season;
};

export default defineView({
	id: "pantheon",
	processInputs: (params: RouteParams<"pantheon">) => {
		const season = Number.parseInt(params.season ?? "");
		return {
			season: Number.isNaN(season) ? ("current" as const) : season,
		};
	},
	load: async ({ inputs, prevInputs, updateEvents }) => {
		if (
			updateEvents.has("firstRun") ||
			updateEvents.has("gameSim") ||
			updateEvents.has("playerMovement") ||
			updateEvents.has("newPhase") ||
			updateEvents.has("liveGames") ||
			inputs.season !== prevInputs?.season
		) {
			const { careers, bests } = await loadPantheon(
				updateEvents.has("firstRun"),
			);
			const through =
				inputs.season === "current" ? g.get("season") : inputs.season;
			const rows = rankPantheon(careers, bests, through);
			const levels = seatPantheon(rows);

			// (Two on the pyramid with the same last name go by their first
			// initials too.)
			const lastNames = new Map<string, number>();
			for (const row of levels.flatMap((level) => level.rows)) {
				lastNames.set(
					pantheonLastName(row),
					(lastNames.get(pantheonLastName(row)) ?? 0) + 1,
				);
			}

			// The seasons to look back on, the season going on left out.
			const seasons: number[] = [];
			const firstSeason = firstPantheonSeason(careers, bests) ?? Infinity;
			for (let year = g.get("season") - 1; year >= firstSeason; year--) {
				seasons.push(year);
			}

			return {
				season: inputs.season,
				seasons,
				levels: levels.map(({ rows: seated, ...level }) => ({
					...level,
					players: seated.map((row) => ({
						pid: row.career.pid,
						rank: row.rank,
						name:
							lastNames.get(pantheonLastName(row))! > 1 &&
							row.career.lastName &&
							row.career.firstName
								? `${row.career.firstName[0]}. ${row.career.lastName}`
								: pantheonLastName(row),
						active: row.career.retiredYear > through,
						faceSeason: faceSeason(row),
					})),
				})),
			};
		}
	},
});
