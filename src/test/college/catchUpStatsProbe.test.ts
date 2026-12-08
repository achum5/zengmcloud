import * as fakeIndexedDB from "fake-indexeddb";
import { afterAll, assert, beforeAll, test } from "vitest";
import { addDays } from "../../common/calendarDates.ts";
import {
	collegeDayDate,
	isSchoolTid,
	schoolTid,
} from "../../common/college.ts";
import { PHASE } from "../../common/constants.ts";
import { makeSeededRandom } from "../../common/random.ts";
import { resetCache, resetG } from "../helpers.ts";
import { catchUpCollegeSeason } from "../../worker/core/collegeLevel/season.ts";
import { connectLeague, idb } from "../../worker/db/index.ts";
import { g } from "../../worker/util/index.ts";
import api from "../../worker/api/index.ts";
import leaders from "../../worker/views/leaders.ts";
import awardRaces from "../../worker/views/awardRaces.ts";
import teamStats from "../../worker/views/teamStats.ts";
import playerStats from "../../worker/views/playerStats.ts";

// PROBE (CATCHUP_STATS=1): college turned on at mid-January (Alex
// 2026-12-08: "stats should be literally just like if it had been simming
// the entire time"). After the catch-up, every school's record, team stats,
// box scores and players' lines agree with each other, and the college
// pages (Leaders, Award Races, Team Stats, Player Stats, the stats popover)
// read them.

const SEASON = 2027;
const PRO_DAYS = 89;

const IDB_GLOBALS = [
	"IDBCursor",
	"IDBCursorWithValue",
	"IDBDatabase",
	"IDBIndex",
	"IDBObjectStore",
	"IDBOpenDBRequest",
	"IDBRequest",
	"IDBTransaction",
	"IDBKeyRange",
] as const;
const previousGlobals = new Map<string, unknown>();

beforeAll(async () => {
	for (const name of [...IDB_GLOBALS, "indexedDB"]) {
		previousGlobals.set(name, (globalThis as any)[name]);
	}
	for (const name of IDB_GLOBALS) {
		(globalThis as any)[name] = fakeIndexedDB[name];
	}
	globalThis.indexedDB = new fakeIndexedDB.IDBFactory();
	resetG();
	idb.league = await connectLeague(1);
});

afterAll(() => {
	idb.league.close();
	// @ts-expect-error
	idb.league = undefined;
	for (const [name, value] of previousGlobals) {
		if (value === undefined) {
			delete (globalThis as any)[name];
		} else {
			(globalThis as any)[name] = value;
		}
	}
});

const load = async (view: any, params: Record<string, unknown>) =>
	view.load({
		inputs: view.processInputs(params),
		updateEvents: new Set(["firstRun"]),
		prevInputs: undefined,
		prevOutput: {},
		conditions: {} as any,
	});

const env = (globalThis as any).process?.env ?? {};

test.skipIf(!env.CATCHUP_STATS)(
	"catch-up: records, team stats, box scores and lines agree; pages read them",
	{ timeout: 900_000 },
	async () => {
		Math.random = makeSeededRandom(5);
		resetG();
		g.setWithoutSavingToDB("season", SEASON);
		g.setWithoutSavingToDB("phase", PHASE.REGULAR_SEASON);
		g.setWithoutSavingToDB("nbaCalendar", true);
		g.setWithoutSavingToDB("collegeLevel", true);
		idb.meta = {
			get: async () => undefined,
			put: async () => {},
		} as any;
		await resetCache({});
		const opener = collegeDayDate(SEASON, 1);
		const played = 42;
		for (let day = 1; day <= PRO_DAYS; day++) {
			const row = {
				gid: day,
				day,
				homeTid: 0,
				awayTid: 1,
				date: addDays(opener, 2 * (day - 1)),
			};
			if (day <= played) {
				await idb.cache.games.put({
					...row,
					season: SEASON,
					teams: [{ tid: 0 }, { tid: 1 }],
				} as any);
			} else {
				await idb.cache.schedule.put(row as any);
			}
		}
		await catchUpCollegeSeason();

		const out: Record<string, unknown> = {};
		const bad: Record<string, unknown[]> = {};
		const flag = (k: string, v: unknown) => {
			const list = (bad[k] ??= []);
			if (list.length < 5) {
				list.push(v);
			}
		};

		// Box scores: games per school, its points.
		const games = Object.values(await idb.cache.collegeGamesByKey()).filter(
			(game: any) => game.season === SEASON && isSchoolTid(game.teams[0].tid),
		) as any[];
		const boxGp = new Map<number, number>();
		const boxPts = new Map<number, number>();
		for (const game of games) {
			for (const t of game.teams) {
				boxGp.set(t.tid, (boxGp.get(t.tid) ?? 0) + 1);
				boxPts.set(t.tid, (boxPts.get(t.tid) ?? 0) + t.pts);
			}
		}
		out.boxScores = games.length;

		// Players' lines this season, by school.
		const linePts = new Map<number, number>();
		const lineMaxGp = new Map<number, number>();
		let lines = 0;
		let linesWithAdv = 0;
		for (const p of await idb.cache.players.getAllWithSchools()) {
			for (const row of p.stats) {
				if (row.season !== SEASON || !isSchoolTid(row.tid)) {
					continue;
				}
				lines += 1;
				const gp = row.gp ?? 0;
				if (gp > 0 && (row.per !== 0 || row.ewa !== 0)) {
					linesWithAdv += 1;
				}
				linePts.set(row.tid, (linePts.get(row.tid) ?? 0) + (row.pts ?? 0));
				lineMaxGp.set(row.tid, Math.max(lineMaxGp.get(row.tid) ?? 0, gp));
			}
		}
		out.lines = lines;
		out.linesWithAdv = linesWithAdv;

		// Each school: record = team stats gp = box scores; players' points =
		// team points = box score points; nobody played more games than his
		// school.
		let schools = 0;
		for (const s of await idb.cache.schools.getAll()) {
			const tid = schoolTid(s.sid);
			const ts = await idb.cache.teamSeasons.indexGet(
				"teamSeasonsBySeasonTid",
				[SEASON, tid],
			);
			const stats = (await idb.cache.teamStats.getAllSchools()).filter(
				(row) => row.season === SEASON && row.tid === tid,
			);
			const gp = stats.reduce((sum, row) => sum + row.gp, 0);
			const pts = stats.reduce((sum, row) => sum + row.pts, 0);
			const record = ts ? ts.won + ts.lost : -1;
			schools += 1;
			if (record !== gp) {
				flag("record vs team stats gp", { sid: s.sid, record, gp });
			}
			if ((boxGp.get(tid) ?? 0) !== gp && games.length > 0) {
				flag("box scores vs gp", { sid: s.sid, box: boxGp.get(tid), gp });
			}
			if ((linePts.get(tid) ?? 0) !== pts) {
				flag("players' points vs team", {
					sid: s.sid,
					players: linePts.get(tid),
					pts,
				});
			}
			if (games.length > 0 && (boxPts.get(tid) ?? 0) !== pts) {
				flag("box points vs team", { sid: s.sid, box: boxPts.get(tid), pts });
			}
			if ((lineMaxGp.get(tid) ?? 0) > gp) {
				flag("player gp > school gp", { sid: s.sid });
			}
		}
		out.schools = schools;

		// The pages.
		const lead = await load(leaders, {
			season: String(SEASON),
			playoffs: "college",
			statType: "perGame",
		});
		out.leaders = lead.categories
			?.slice(0, 3)
			.map((c: any) => [c.stat, c.leaders?.length, c.leaders?.[0]?.stat]);
		const races = await load(awardRaces, {
			season: String(SEASON),
			type: "college",
		});
		out.awardRaces = races.awardCandidates
			?.slice(0, 3)
			.map((a: any) => [
				a.name,
				a.players?.length,
				JSON.stringify(a.players?.[0]?.stats),
			]);
		const ts = await load(teamStats, {
			season: String(SEASON),
			playoffs: "college",
		});
		out.teamStats = [ts.teams?.length, ts.teams?.[0]?.stats?.gp];
		const ps = await load(playerStats, {
			season: String(SEASON),
			team: "college",
			statType: "perGame",
			playoffs: "regularSeason",
		});
		out.playerStats = [ps.players?.length, ps.players?.[0]?.stats?.pts];

		// The popover on the top scorer.
		const top = ps.players?.toSorted(
			(a: any, b: any) => b.stats.pts - a.stats.pts,
		)[0];
		if (top) {
			const pop: any = await api.main.ratingsStatsPopoverInfo({
				pid: top.pid,
			});
			out.popover = [top.name, top.stats.pts, pop.type, pop.stats?.pts];
			if (Math.abs(pop.stats.pts - top.stats.pts) > 0.05) {
				flag("popover vs Player Stats", out.popover);
			}
		}

		console.log(JSON.stringify({ out, bad }));
		assert.deepEqual(bad, {});
	},
);
