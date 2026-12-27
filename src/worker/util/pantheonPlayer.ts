import type { AwardSettings } from "../../common/types.ts";
import { g } from "./index.ts";
import {
	honorOf,
	loadPantheon,
	pantheonLastName,
	PANTHEON_CATEGORIES,
	PANTHEON_POINTS,
	rankPantheon,
	seatPantheon,
	type PantheonRow,
} from "./pantheon.ts";

const link = (row: PantheonRow | undefined) =>
	row && {
		pid: row.career.pid,
		rank: row.rank,
		lastName: pantheonLastName(row),
		name: `${row.career.firstName} ${row.career.lastName}`.trim(),
		total: row.total,
	};

const awardNames = (settings: AwardSettings) => {
	const names = {
		mvp: "MVP",
		finalsMvp: "Finals MVP",
		dpoy: "Defensive Player of the Year",
		allLeague: "All-League",
		allDefensive: "All-Defensive",
	};
	for (const key of [
		"finalsMvp",
		"dpoy",
		"allLeague",
		"allDefensive",
	] as const) {
		const setting = settings.find(
			(row) =>
				honorOf(
					{
						season: 0,
						shortName: row.shortName,
						name: row.name,
						rank: 1,
						numTeams: row.numTeams,
					} as Parameters<typeof honorOf>[0],
					settings,
				)?.honor === key,
		);
		if (setting) {
			names[key] = setting.name;
		}
	}
	return names;
};

// What he averaged over those seasons.
const averages = (
	lines: PantheonRow["career"]["regular"],
	seasons: readonly number[],
) => {
	const played = lines.filter((line) => seasons.includes(line.season));
	const sum = (key: "gp" | "pts" | "trb" | "ast") =>
		played.reduce((total, line) => total + line[key], 0);
	const gp = sum("gp");
	return {
		seasons,
		pts: gp > 0 ? sum("pts") / gp : 0,
		trb: gp > 0 ? sum("trb") / gp : 0,
		ast: gp > 0 ? sum("ast") / gp : 0,
	};
};

// The Pantheon on a player's page: his place in it (after that season, or
// today) and everything his points come from. Undefined if he isn't in it.
export const getPlayerPantheon = async ({
	pid,
	season,
}: {
	pid: number;
	season: number | "current";
}) => {
	const { careers, bests } = await loadPantheon(false);
	const through = season === "current" ? g.get("season") : season;
	const rows = rankPantheon(careers, bests, through);
	const levels = seatPantheon(rows);
	const level = levels.find((other) =>
		other.rows.some((row) => row.career.pid === pid),
	);
	if (!level) {
		return undefined;
	}
	const row = level.rows.find((other) => other.career.pid === pid)!;
	const seated = levels
		.flatMap((other) => other.rows)
		.sort((a, b) => a.rank - b.rank);
	const i = seated.indexOf(row);

	const honors = row.career.honors.filter((honor) => honor.season <= through);
	const count = (key: string, rank?: number) =>
		honors.filter(
			({ honor, rank: his }) =>
				honor === key && (rank === undefined || rank === his),
		).length;
	const mostOf = (key: string) =>
		Math.max(0, ...honors.filter((r) => r.honor === key).map((r) => r.rank));
	const byRank = (key: string) =>
		Array.from({ length: mostOf(key) }, (_, i) => count(key, i + 1));

	const leader = new Map<string, number>();
	for (const { honor, stat } of honors) {
		if (honor === "leader" && stat) {
			leader.set(stat, (leader.get(stat) ?? 0) + 1);
		}
	}

	const titleSeasons = new Set(row.titles.map((title) => title.season));
	const mvpSeasons = new Set(
		honors
			.filter(({ honor, rank }) => honor === "mvp" && rank === 1)
			.map(({ season }) => season),
	);

	return {
		season,
		name: link(row)!.name,
		rank: row.rank,
		total: row.total,
		level: level.name,
		categories: PANTHEON_CATEGORIES.map((key) => ({
			key,
			points: row.points[key],
			rank:
				row.points[key] > 0
					? 1 + rows.filter((r) => r.points[key] > row.points[key]).length
					: undefined,
		}))
			.filter((category) => category.points > 0)
			.sort((a, b) => b.points - a.points),
		names: awardNames(g.get("awards")),
		worth: PANTHEON_POINTS,
		peak: averages(row.career.regular, row.peak),
		playoffPeak: averages(row.career.playoffs, row.playoffPeak),
		club42: row.club42,
		quality: row.seasons.filter((season) => season.quality).length,
		titles: row.titles,
		mvp: byRank("mvp"),
		finalsMvp: count("finalsMvp"),
		allLeague: byRank("allLeague"),
		allDefensive: count("allDefensive"),
		allStar: count("allStar"),
		dpoy: count("dpoy"),
		leader: [...leader],
		seasons: row.seasons.map(({ season, share }) => ({
			season,
			share,
			title: titleSeasons.has(season),
			mvp: mvpSeasons.has(season),
		})),
		ahead: link(seated[i - 1]),
		behind: link(seated[i + 1]),
	};
};
