import { formatGameDate, makeDate } from "../../../common/calendarDates.ts";
import {
	collegeDayDate,
	schoolTid,
	sidOfTid,
} from "../../../common/college.ts";
import { collegePlayoffRow } from "../../../common/collegePlayoffSeries.ts";
import { collegeRegionNames } from "../../../common/collegeTourneyNames.ts";
import type {
	BracketologyEdition,
	CollegeBracketology,
} from "../../../common/collegeTypes.ts";
import type { LiveShown } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { league } from "../index.ts";
import { collegeCalendar, collegeDayOf, collegeWeekday } from "./calendar.ts";
import { pollScores } from "./polls.ts";
import { collegeEfficiency } from "./efficiency.ts";
import {
	bracketOfPlaced,
	placeNational,
	powerRatings,
	projectionInputs,
} from "./postseason.ts";
import {
	getCollegeSeasonTournaments,
	getSchoolTeams,
	schoolTeamBrief,
} from "./read.ts";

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
// (Pages only, liveShown: without a game still being played live.)
export const teamSheets = async (
	season: number,
	through: number,
	liveShown?: LiveShown,
) => {
	const games = (
		await idb.merged.games.getAll(
			{ collegeSeason: season },
			{
				map: (game) => ({
					gid: game.gid,
					day: game.day ?? 0,
					neutralSite: game.neutralSite,
					teams: [
						{ tid: game.teams[0].tid, pts: game.teams[0].pts },
						{ tid: game.teams[1].tid, pts: game.teams[1].pts },
					] as const,
				}),
			},
		)
	).filter((game) => game.day <= through && !liveShown?.hides(game.gid));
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

const editionLabel = (season: number, day: number, final: boolean) =>
	day === 0
		? "Preseason"
		: `${formatGameDate(collegeDayDate(season, day))}${final ? " (Final)" : ""}`;

// THE NATIONAL TOURNAMENT PAGE BEFORE ITS FIELD IS PICKED (views/
// playoffs.ts): an edition of the season's projected bracket, the bracket
// as the real one is drawn (row, recordOf), the seed list down the S-curve with each
// team's sheet, the bubble, bids by conference, and moves since the edition
// before. Undefined once the field is picked, or with no edition out yet.
export const bracketologyPage = async (
	season: number,
	editionIn: number | "latest",
	liveShown?: LiveShown,
) => {
	const bracketology = g.get("collegeBracketology");
	if (
		bracketology?.season !== season ||
		(await getCollegeSeasonTournaments(season)).some(
			(row) =>
				row.college.kind === "ncaa" &&
				(!liveShown || liveShown.playoffSeries(row)),
		)
	) {
		return undefined;
	}
	const editions = bracketology.editions;
	const isFinal = (i: number) => !!editions[i]?.final;
	const options = editions.map((e, i) => ({
		key: i,
		label: editionLabel(season, e.day, isFinal(i)),
	}));
	const index =
		editionIn === "latest" || editionIn >= editions.length || editionIn < 0
			? editions.length - 1
			: editionIn;
	const edition = editions[index];
	if (!edition) {
		return undefined;
	}
	const previous = index > 0 ? editions[index - 1] : undefined;

	// When it's out, and the next one (only for the latest).
	const days = editionDays(season);
	const nextDay =
		index === editions.length - 1 && !isFinal(index)
			? days.find((day) => day > edition.day)
			: undefined;

	const schools = await getSchoolTeams(season, liveShown);
	const schoolOf = (sid: number) => schools.get(schoolTid(sid));
	const confs = g.get("collegeConfs") ?? [];
	const confOf = (sid: number) =>
		confs.find((c) => c.cid === schoolOf(sid)?.seasonAttrs.cid);
	const { sheetOf } = await teamSheets(season, edition.through, liveShown);
	// Efficiency ratings rank through the same night (collegeLevel/
	// efficiency.ts), with the power rating on the team sheet as the real
	// ones list the predictive ratings beside the committee's.
	const effRanks = new Map(
		[...(await collegeEfficiency(season, edition.through, liveShown)).ratings]
			.sort(([, a], [, b]) => b.o - b.d - (a.o - a.d))
			.map(([tid], i) => [sidOfTid(tid), i + 1]),
	);
	const autos = new Set(edition.autos);
	const openingAtLarge = new Set(edition.openingAtLarge);
	const prevSeeds = previous
		? new Map(previous.field.map(([sid, , seed]) => [sid, seed]))
		: undefined;

	const teamRow = (sid: number) => {
		const sheet = sheetOf(sid);
		return {
			...schoolTeamBrief(sid, schoolOf(sid)),
			conf: confOf(sid)?.abbrev ?? "",
			won: sheet.won,
			lost: sheet.lost,
			rank: sheet.rank,
			effRank: effRanks.get(sid),
			quadrants: sheet.quadrants,
		};
	};
	const seedList = edition.field.map(([sid, region, seed], i) => ({
		...teamRow(sid),
		overall: i + 1,
		seed,
		regionName: collegeRegionNames(g.get("collegeTourneyNames"))[region] ?? "",
		auto: autos.has(sid),
		opening:
			edition.field.filter(([, r, s]) => r === region && s === seed).length > 1,
		prevSeed: prevSeeds ? (prevSeeds.get(sid) ?? null) : undefined,
	}));

	// The bubble: the last at-large teams in (the last four with a bye past
	// the opening round, and the last four in), the first ones out.
	const atLarge = edition.field
		.map(([sid]) => sid)
		.filter((sid) => !autos.has(sid));
	const byes = atLarge.filter((sid) => !openingAtLarge.has(sid));
	const bubbleRow = (sid: number) => ({
		...teamRow(sid),
		seed: edition.field.find(([s]) => s === sid)?.[2],
		prevSeed: prevSeeds ? (prevSeeds.get(sid) ?? null) : undefined,
	});
	const bubble = [
		...(openingAtLarge.size > 0
			? [{ title: "Last four byes", teams: byes.slice(-4).map(bubbleRow) }]
			: []),
		{ title: "Last four in", teams: atLarge.slice(-4).map(bubbleRow) },
		{ title: "First four out", teams: edition.out.slice(0, 4).map(bubbleRow) },
		{ title: "Next four out", teams: edition.out.slice(4, 8).map(bubbleRow) },
	];
	const inField = new Set(edition.field.map(([sid]) => sid));
	const movingIn = previous
		? edition.field
				.map(([sid]) => sid)
				.filter((sid) => !prevSeeds!.has(sid))
				.map((sid) => schoolTeamBrief(sid, schoolOf(sid)))
		: [];
	const movingOut = previous
		? previous.field
				.map(([sid]) => sid)
				.filter((sid) => !inField.has(sid))
				.map((sid) => schoolTeamBrief(sid, schoolOf(sid)))
		: [];

	// Bids by conference: most first.
	const byConf = new Map<number, typeof seedList>();
	for (const row of seedList) {
		const cid = confOf(sidOfTid(row.tid))?.cid ?? -1;
		byConf.set(cid, [...(byConf.get(cid) ?? []), row]);
	}
	const conferences = [...byConf.entries()]
		.map(([cid, rows]) => {
			const conf = confs.find((c) => c.cid === cid);
			return {
				cid,
				name: conf?.name ?? "",
				abbrev: conf?.abbrev ?? "",
				teams: rows.map((row) => ({
					tid: row.tid,
					abbrev: row.abbrev,
					region: row.region,
					seed: row.seed,
					auto: row.auto,
				})),
			};
		})
		.sort(
			(a, b) => b.teams.length - a.teams.length || a.name.localeCompare(b.name),
		);

	// The bracket as the real one is drawn, for the Tournament page to draw
	// as it draws the real one, each team's record as of this edition.
	const placed = new Map<string, { sids: number[] }>();
	for (const [sid, region, seed] of edition.field) {
		const key = `${region}-${seed}`;
		placed.set(key, { sids: [...(placed.get(key)?.sids ?? []), sid] });
	}
	const row = collegePlayoffRow(
		bracketOfPlaced(season, placed, -1),
		season,
		(sid) => schoolOf(sid)?.seasonAttrs.cid ?? 0,
	);
	const recordOf = (tid: number) => {
		const sheet = sheetOf(sidOfTid(tid));
		return { won: sheet.won, lost: sheet.lost };
	};

	return {
		edition: index,
		editions: options,
		next:
			nextDay === undefined
				? undefined
				: formatGameDate(collegeDayDate(season, nextDay), "long"),
		row,
		recordOf,
		seedList,
		bubble,
		movingIn,
		movingOut,
		conferences,
	};
};
