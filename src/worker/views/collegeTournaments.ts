import { collegeEfficiency } from "../core/collegeLevel/efficiency.ts";
import { collegeRegionNames } from "../../common/collegeTourneyNames.ts";
import { collegeDayDate, schoolTid, sidOfTid } from "../../common/college.ts";
import { formatGameDate } from "../../common/calendarDates.ts";
import {
	collegePlayoffRow,
	collegeTourneyIdOfRow,
	collegeTourneyPageOfRow,
	type CollegePlayoffSeries,
} from "../../common/collegePlayoffSeries.ts";
import { schoolLogo } from "../../common/collegeLogo.ts";
import type { PlayoffSeriesTeam } from "../../common/types.ts";
import { editionDays, teamSheets } from "../core/collegeLevel/bracketology.ts";
import { bracketOfPlaced } from "../core/collegeLevel/postseason.ts";
import { schoolPostseasonRecords } from "../core/collegeLevel/headToHead.ts";
import {
	getCollegeSeasonTournaments,
	getSchools,
	getSchoolSeasons,
} from "../core/collegeLevel/read.ts";
import { schoolBrief } from "./top25.ts";
import { g } from "../util/index.ts";

// THE COLLEGE LEVEL (/playoffs/<season>/college): its tournaments are rows
// of this store too (common/collegePlayoffSeries.ts), each drawn as the pros'
// bracket is. Only the teams come from somewhere else: schools, their record
// going in being the season's less its postseason games. (Also the
// projected brackets', collegeProjection.)
export const collegeTournamentOf = async (season: number) => {
	const schools = await getSchools();
	const seasonRows = new Map(
		(await getSchoolSeasons(season)).map((ss) => [ss.tid, ss]),
	);
	const postseason = await schoolPostseasonRecords(season);
	// (conf: a conference tournament's, with each school's conference
	// record too.)
	const augmentTeam = (team: PlayoffSeriesTeam, conf?: boolean) => {
		const s = team.tid >= 0 ? schools.get(sidOfTid(team.tid)) : undefined;
		const ss = seasonRows.get(team.tid);
		const post = postseason.get(team.tid);
		return {
			...team,
			abbrev: s?.abbrev ?? "",
			region: s?.region ?? "",
			colors:
				s?.colors ??
				(["#000000", "#cccccc", "#ffffff"] as [string, string, string]),
			imgURL: s ? schoolLogo(s) : undefined,
			regularSeason: {
				won: (ss?.won ?? 0) - (post?.won ?? 0),
				lost: (ss?.lost ?? 0) - (post?.lost ?? 0),
			},
			confRecord:
				conf && ss ? { won: ss.wonConf, lost: ss.lostConf } : undefined,
		};
	};
	const schoolName = (tid: number | undefined) => {
		const s = tid === undefined ? undefined : schools.get(sidOfTid(tid));
		return s
			? {
					tid: schoolTid(s.sid),
					abbrev: s.abbrev,
					name: `${s.region} ${s.name}`,
				}
			: undefined;
	};
	const tournament = (row: CollegePlayoffSeries, projected?: boolean) => {
		const conf = row.college.kind === "confTourney";
		// (Before its first game: the night it starts.)
		const firstNight = row.college.nights?.[0]?.[0];
		const started = row.series.some((round) =>
			round.some((m) => m.home.pts !== undefined || m.away?.pts !== undefined),
		);
		return {
			key: row.season,
			page: collegeTourneyPageOfRow(row),
			id: collegeTourneyIdOfRow(row),
			kind: row.college.kind,
			name: row.college.name,
			cid: row.college.cid,
			regions: row.college.regions,
			series: row.series.map((round) =>
				round.map(({ home, away, ...matchup }) => ({
					...matchup,
					home: augmentTeam(home, conf),
					away: away ? augmentTeam(away, conf) : undefined,
				})),
			),
			champion: schoolName(row.college.champion),
			mvp: row.college.mvp,
			// As it would be if its regular season ended now
			// (projectedConfTourneys).
			projected: !!projected,
			starts:
				conf && !started && firstNight !== undefined
					? formatGameDate(collegeDayDate(row.college.season, firstNight))
					: undefined,
		};
	};
	return { tournament, schools };
};

const editionLabel = (season: number, day: number, final: boolean) =>
	day === 0
		? "Preseason"
		: `${formatGameDate(collegeDayDate(season, day))}${final ? " (Final)" : ""}`;

// THE NATIONAL TOURNAMENT PAGE BEFORE ITS FIELD IS PICKED: the projected
// bracket (collegeLevel/bracketology.ts), an edition of the season's, the
// bracket as the real one is drawn, the seed list down the S-curve with each
// team's sheet, the bubble, bids by conference, and moves since the edition
// before. Undefined once the field is picked, or with no edition out yet.
export const collegeProjection = async (
	season: number,
	editionIn: number | "latest",
) => {
	const bracketology = g.get("collegeBracketology");
	if (
		bracketology?.season !== season ||
		(await getCollegeSeasonTournaments(season)).some(
			(row) => row.college.kind === "ncaa",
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

	const schools = await getSchools();
	const confs = g.get("collegeConfs") ?? [];
	const confOf = (sid: number) =>
		confs.find((c) => c.cid === schools.get(sid)?.cid);
	const { sheetOf } = await teamSheets(season, edition.through);
	// Efficiency ratings rank through the same night (collegeLevel/
	// efficiency.ts), with the power rating on the team sheet as the real
	// ones list the predictive ratings beside the committee's.
	const effRanks = new Map(
		[...(await collegeEfficiency(season, edition.through)).ratings]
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
			...schoolBrief(sid, schools),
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
				.map((sid) => schoolBrief(sid, schools))
		: [];
	const movingOut = previous
		? previous.field
				.map(([sid]) => sid)
				.filter((sid) => !inField.has(sid))
				.map((sid) => schoolBrief(sid, schools))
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

	// The bracket, drawn as the Tournament page draws the real one, each
	// team's record as of this edition.
	const placed = new Map<string, { sids: number[] }>();
	for (const [sid, region, seed] of edition.field) {
		const key = `${region}-${seed}`;
		placed.set(key, { sids: [...(placed.get(key)?.sids ?? []), sid] });
	}
	const { tournament } = await collegeTournamentOf(season);
	const drawn = tournament(
		collegePlayoffRow(
			bracketOfPlaced(season, placed, -1),
			season,
			(sid) => schools.get(sid)?.cid ?? 0,
		),
	);
	const bracket = {
		...drawn,
		series: drawn.series.map((round) =>
			round.map((matchup) => {
				const record = (team: (typeof matchup)["home"]) => {
					if (team.tid < 0) {
						return team;
					}
					const sheet = sheetOf(sidOfTid(team.tid));
					return {
						...team,
						regularSeason: { won: sheet.won, lost: sheet.lost },
					};
				};
				return {
					...matchup,
					home: record(matchup.home),
					away: matchup.away ? record(matchup.away) : undefined,
				};
			}),
		),
	};

	return {
		edition: index,
		editions: options,
		next:
			nextDay === undefined
				? undefined
				: formatGameDate(collegeDayDate(season, nextDay), "long"),
		bracket,
		seedList,
		bubble,
		movingIn,
		movingOut,
		conferences,
	};
};
