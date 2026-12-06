import { makeDate } from "../../../common/calendarDates.ts";
import { sidOfTid } from "../../../common/college.ts";
import type {
	BracketologyEdition,
	CollegeBracketology,
} from "../../../common/collegeTypes.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { league } from "../index.ts";
import { collegeCalendar, collegeDayOf, collegeWeekday } from "./calendar.ts";
import { pollScores } from "./polls.ts";
import { placeNational, powerRatings, projectionInputs } from "./postseason.ts";

// THE PROJECTED BRACKET, as bracketologists put theirs out: the field as the
// committee would pick it, each conference's automatic bid going to its
// leader until its tournament is over. Like the real ones (ESPN's checked
// 12-06), not every day: a preseason one, then each Tuesday through
// January, Tuesdays and Fridays in February, every day from March 1 through
// the morning of Selection Sunday, the last one before the real field.
// Every edition of the season is kept, so a team's movement since the last
// one shows, and once the field is out, how close the last one was.

const TUESDAY = 2;
const FRIDAY = 5;

// The college days an edition comes out, in order (0: preseason).
export const editionDays = (season: number) => {
	const calendar = collegeCalendar(season);
	const feb1 = collegeDayOf(season, makeDate(season, 2, 1));
	const mar1 = collegeDayOf(season, makeDate(season, 3, 1));
	const days = [0];
	// From the Tuesday after opening week (opening night is a Monday).
	for (let day = calendar.opener + 8; day <= calendar.selectionSunday; day++) {
		const weekday = collegeWeekday(season, day);
		if (
			day >= mar1 ||
			weekday === TUESDAY ||
			(day >= feb1 && weekday === FRIDAY)
		) {
			days.push(day);
		}
	}
	return days;
};

const current = () => {
	const bracketology = g.get("collegeBracketology");
	return bracketology?.season === g.get("season") ? bracketology : undefined;
};

const publish = async (
	day: number,
	through: number,
	final: boolean,
	preseasonScores?: Map<number, number>,
) => {
	const season = g.get("season");
	const inputs = await projectionInputs(season, preseasonScores);
	if (!inputs) {
		return;
	}
	const { placed, entries, autos, openingAl, out } = placeNational(
		inputs.autoBids,
		inputs.scores,
		inputs.cidBySid,
	);
	const where = new Map<number, [number, number]>();
	for (const [key, entry] of placed) {
		const [region, seed] = key.split("-").map(Number) as [number, number];
		for (const sid of entry.sids) {
			where.set(sid, [region, seed]);
		}
	}
	const edition: BracketologyEdition = {
		day,
		through,
		...(final ? { final: true as const } : {}),
		field: entries.flatMap((entry) =>
			entry.sids.map(
				(sid) => [sid, ...where.get(sid)!] as [number, number, number],
			),
		),
		autos,
		openingAtLarge: openingAl,
		out: out.slice(0, 8),
	};
	const bracketology: CollegeBracketology = {
		season,
		editions: [
			...(current()?.editions ?? []).filter((e) => e.day !== day),
			edition,
		],
	};
	await league.setGameAttributes({ collegeBracketology: bracketology });
};

// When the season starts: from the preseason rosters, as the Top 25 is.
export const preseasonBracketology = async () => {
	await league.setGameAttributes({ collegeBracketology: undefined });
	await publish(0, 0, false, await pollScores(g.get("season")));
};

// After a college night is played (and after each pro day, for nights with
// no games): the edition out the next morning, if one is due. If the sim
// went past some, only the latest.
export const bracketologyTick = async (playedThrough: number) => {
	const season = g.get("season");
	const editions = current()?.editions ?? [];
	const last = editions.at(-1);
	if (last?.final) {
		return;
	}
	const due = editionDays(season).filter(
		(day) => day <= playedThrough + 1 && day > (last?.day ?? -1),
	);
	const day = due.at(-1);
	if (day === undefined) {
		return;
	}
	await publish(
		day,
		playedThrough,
		day >= collegeCalendar(season).selectionSunday,
	);
};

// THE TEAM SHEET, as the committee reads one: record, power rating rank
// (results only, like the real ranking), and wins and losses by quadrant,
// from where a game was and how good the opponent is by that rank. The
// real cutoffs are for 365 teams (Q1 home 1-30, neutral 1-50, road 1-75;
// Q2 31-75, 51-100, 76-135; Q3 76-160, 101-200, 136-240), scaled to the
// league's number of schools.
const QUADRANT_CUTOFFS = {
	home: [30, 75, 160],
	neutral: [50, 100, 200],
	away: [75, 135, 240],
} as const;

export const quadrantOf = (
	site: keyof typeof QUADRANT_CUTOFFS,
	oppRank: number,
	numSchools: number,
) => {
	const scale = numSchools / 365;
	const cutoffs = QUADRANT_CUTOFFS[site];
	for (let q = 0; q < cutoffs.length; q++) {
		if (oppRank <= Math.round(cutoffs[q]! * scale)) {
			return q;
		}
	}
	return 3;
};

export type TeamSheet = {
	won: number;
	lost: number;
	rank: number | undefined;
	// [won, lost] by quadrant, 1 to 4.
	quadrants: [number, number][];
};

// Every school's team sheet with the season's games through `through`.
export const teamSheets = async (season: number, through: number) => {
	const games = (
		await idb.merged.games.getAll(
			{ collegeSeason: season },
			{
				map: (game) => ({
					day: game.day ?? 0,
					neutralSite: game.neutralSite,
					teams: [
						{ tid: game.teams[0].tid, pts: game.teams[0].pts },
						{ tid: game.teams[1].tid, pts: game.teams[1].pts },
					] as const,
				}),
			},
		)
	).filter((game) => game.day <= through);
	const ratings = powerRatings(games);
	const ranks = new Map(
		[...ratings.entries()]
			.sort((a, b) => b[1] - a[1])
			.map(([sid], i) => [sid, i + 1]),
	);
	const numSchools = (await idb.cache.schools.getAll()).length;
	const sheets = new Map<number, TeamSheet>();
	const sheetOf = (sid: number) => {
		let sheet = sheets.get(sid);
		if (!sheet) {
			sheet = {
				won: 0,
				lost: 0,
				rank: ranks.get(sid),
				quadrants: [
					[0, 0],
					[0, 0],
					[0, 0],
					[0, 0],
				],
			};
			sheets.set(sid, sheet);
		}
		return sheet;
	};
	for (const game of games) {
		for (const i of [0, 1] as const) {
			const sid = sidOfTid(game.teams[i].tid);
			const opp = sidOfTid(game.teams[1 - i]!.tid);
			const won = game.teams[i].pts > game.teams[1 - i]!.pts;
			const sheet = sheetOf(sid);
			if (won) {
				sheet.won += 1;
			} else {
				sheet.lost += 1;
			}
			const site = game.neutralSite ? "neutral" : i === 0 ? "home" : "away";
			const q = quadrantOf(site, ranks.get(opp) ?? numSchools, numSchools);
			sheet.quadrants[q]![won ? 0 : 1] += 1;
		}
	}
	return { sheets, sheetOf };
};
