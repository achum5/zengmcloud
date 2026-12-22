import { getLiveShown } from "../util/liveGameShown.ts";
import { collegeDayDate, schoolTid, sidOfTid } from "../../common/college.ts";
import {
	comingDraftClass,
	lastPickNow,
	PROJECTED_IN,
} from "../core/collegeLevel/draftClass.ts";
import { collegeNightsDated } from "../core/collegeLevel/proDays.ts";
import { gameRank, schoolRanksNow } from "../core/collegeLevel/ranks.ts";
import {
	getSchoolGames,
	lastCollegeGameDay,
} from "../core/collegeLevel/read.ts";
import { shownSchoolSid } from "../core/collegeLevel/shownSchool.ts";
import { flaggedCollegePlayers } from "../core/collegeLevel/watchScope.ts";
import { idb } from "../db/index.ts";
import { defineView } from "../util/defineView.ts";
import { g } from "../util/index.ts";
import { processEvents, schoolTeams } from "./news.ts";
import { formatPlayersWatchList } from "./watchList.ts";

// THE SCOUTING REPORT (Alex 12-18, the college side): each player flagged on
// this device's Watch List who is at a school this season - his last game's
// line, his season beside his last five games, where the draft board has
// him - and the news about them. Checked once a night, as a scout's sheet.

// A box score line of his, as the report shows it.
export type ReportLine = {
	min: number;
	pts: number;
	trb: number;
	ast: number;
	stl: number;
	blk: number;
	tov: number;
	fg: number;
	fga: number;
	tp: number;
	tpa: number;
	ft: number;
	fta: number;
	pm: number;
};

const NUM_RECENT = 5;
const NUM_NEWS = 12;

const lineOf = (p: any): ReportLine => ({
	min: p.min ?? 0,
	pts: p.pts ?? 0,
	trb: (p.orb ?? 0) + (p.drb ?? 0),
	ast: p.ast ?? 0,
	stl: p.stl ?? 0,
	blk: p.blk ?? 0,
	tov: p.tov ?? 0,
	fg: p.fg ?? 0,
	fga: p.fga ?? 0,
	tp: p.tp ?? 0,
	tpa: p.tpa ?? 0,
	ft: p.ft ?? 0,
	fta: p.fta ?? 0,
	pm: p.pm ?? 0,
});

const getReport = async () => {
	const season = g.get("season");
	const scope = await flaggedCollegePlayers(season);
	const atSchool = [...new Set([...scope.byTid.values()].flat())];
	const { players: formatted, stats } = await formatPlayersWatchList(
		atSchool,
		{ playoffs: "regularSeason", statType: "perGame" },
		"college",
	);

	// Each of their schools' games this season, oldest first.
	const gamesByTid = new Map<
		number,
		Awaited<ReturnType<typeof getSchoolGames>>
	>();
	for (const tid of scope.tids) {
		gamesByTid.set(tid, await getSchoolGames(sidOfTid(tid), season));
	}
	const lastNight = await lastCollegeGameDay(season);
	const dated = collegeNightsDated(season);
	const ranks = schoolRanksNow(await getLiveShown());
	const board = atSchool.length > 0 ? await comingDraftClass() : undefined;

	const players = formatted.map((p) => {
		const tid = p.college?.tid;
		const games = tid === undefined ? [] : (gamesByTid.get(tid) ?? []);

		// His school's last game, and his line in it (none: he didn't play).
		let last;
		const lastGame = games.at(-1);
		if (lastGame && tid !== undefined) {
			const i = lastGame.teams[0].tid === tid ? 0 : 1;
			const own = lastGame.teams[i];
			const opp = lastGame.teams[i === 0 ? 1 : 0];
			const box = (own.players ?? []).find((row: any) => row.pid === p.pid);
			last = {
				gid: lastGame.gid,
				date: dated ? collegeDayDate(season, lastGame.day) : undefined,
				day: lastGame.day,
				lastNight: lastGame.day === lastNight,
				home: i === 0,
				oppTid: opp.tid,
				oppRank: gameRank(lastGame, i === 0 ? 1 : 0),
				pts: own.pts,
				oppPts: opp.pts,
				overtimes: lastGame.overtimes,
				line: box && (box.min ?? 0) > 0 ? lineOf(box) : undefined,
			};
		}

		// His last games played, for how he's trending.
		const recent: ReportLine[] = [];
		for (let j = games.length - 1; j >= 0 && recent.length < NUM_RECENT; j--) {
			const game = games[j]!;
			const box = game.teams
				.flatMap((t) => t.players ?? [])
				.find((row: any) => row.pid === p.pid);
			if (box && (box.min ?? 0) > 0) {
				recent.push(lineOf(box));
			}
		}
		const avg = (key: keyof ReportLine) =>
			recent.length === 0
				? undefined
				: recent.reduce((sum, row) => sum + row[key], 0) / recent.length;

		// Where the scouts' board has him for the coming draft
		// (collegeLevel/draftClass.ts, as his page and Draft Scouting do).
		const odds = board?.odds.get(p.pid);
		const shown = board?.shown.get(p.pid);
		const draft = odds
			? {
					season: board!.draftSeason,
					chance: odds.chance,
					pick: shown && shown.pick <= lastPickNow() ? shown.pick : undefined,
					// (Projected to go back to school: where he'd go if he went.)
					ifGoes: !odds.final && odds.chance < PROJECTED_IN,
				}
			: undefined;

		return {
			...p,
			rank: tid === undefined ? undefined : ranks.get(sidOfTid(tid)),
			last,
			recent: {
				gp: recent.length,
				pts: avg("pts"),
				trb: avg("trb"),
				ast: avg("ast"),
			},
			draft,
		};
	});

	// The news about them this season and last, newest first.
	const events = (
		await Promise.all(
			[season, season - 1].map((s) => idb.merged.events.getAll({ season: s })),
		)
	)
		.flat()
		.filter((event) => (event.pids ?? []).some((pid) => scope.pids.has(pid)))
		.sort((a, b) => b.eid - a.eid);
	const news = await processEvents(events, {
		college: true,
		level: "all",
		limit: NUM_NEWS,
		watchOnly: true,
	});

	const userSid = shownSchoolSid();
	return {
		players,
		stats,
		news,
		teams: await schoolTeams(),
		season,
		lastNight:
			lastNight === undefined
				? undefined
				: {
						day: lastNight,
						date: dated ? collegeDayDate(season, lastNight) : undefined,
					},
		userTid: userSid === undefined ? -1 : schoolTid(userSid),
	};
};

export default defineView({
	id: "scoutingReport",
	load: async ({ updateEvents }) => {
		if (
			updateEvents.has("firstRun") ||
			updateEvents.has("watchList") ||
			updateEvents.has("gameSim") ||
			updateEvents.has("playerMovement") ||
			updateEvents.has("newPhase")
		) {
			if (!g.get("collegeLevel")) {
				return { collegeLevel: false as const };
			}
			return { collegeLevel: true as const, ...(await getReport()) };
		}
	},
});
