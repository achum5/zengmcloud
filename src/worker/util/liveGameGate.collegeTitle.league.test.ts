import { afterAll, assert, beforeAll, test } from "vitest";
import { sidOfTid } from "../../common/college.ts";
import { PHASE } from "../../common/constants.ts";
import { makeSeededRandom } from "../../common/random.ts";
import { type LivePage, pageLeaks, readPages } from "../../test/livePages.ts";
import { createLeague } from "../../test/college/proCollegeRun.ts";
import {
	collegeNightTicks,
	playCollegeNights,
} from "../core/collegeLevel/season.ts";
import { phase } from "../core/index.ts";
import { idb } from "../db/index.ts";
import { g } from "./index.ts";
import { markLiveEvents } from "./liveGameGate.ts";
import { setLiveClockProvider } from "./liveSpoilers.ts";

// THE NATIONAL TITLE GAME LIVE: its champion, what the title gives out and
// the final Top 25 are on no college page till it's over.
// (liveGameGate.collegePages.league.test.ts, a regular season game.)

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;
const conditions = {} as any;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(29);
	(idb as any).league = undefined;
	await createLeague(9414, true);
	await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
	// Every night before the title game's.
	for (let night = 1; ; night++) {
		const left = await playCollegeNights(night);
		await collegeNightTicks(night);
		if (left.length === 1 && left[0]!.kind === "ncaa") {
			break;
		}
		assert.isNotEmpty(left);
	}
}, 1_200_000);

afterAll(() => {
	Math.random = realRandom;
	setLiveClockProvider(undefined);
});

test("no college page has the champion while the title game is live", async () => {
	const { day, gid, homeTid, awayTid } = (
		await idb.cache.collegeSchedule()
	)[0]!;
	const pages: Record<string, LivePage> = {
		awardsRecords: { id: "awardsRecords", params: { type: "college" } },
		countries: { id: "countries", params: { level: "college" } },
		dailySchedule: { id: "dailySchedule", params: { type: "college" } },
		hallOfFame: { id: "hallOfFame", params: { type: "college" } },
		history: { id: "history", params: { type: "college" } },
		historyAll: { id: "historyAll", params: { type: "college" } },
		playerStats: { id: "playerStats", params: { team: "college" } },
		playoffs: { id: "playoffs", params: { type: "college" } },
		powerRankings: { id: "powerRankings", params: { playoffs: "college" } },
		standings: { id: "standings", params: { type: "college" } },
		teamRecords: { id: "teamRecords", params: { type: "college" } },
		teamStats: { id: "teamStats", params: { playoffs: "college" } },
		top25: { id: "top25", params: {} },
		top25Ballots: { id: "top25Ballots", params: {} },
	};
	for (const tid of [homeTid, awayTid]) {
		const team = `${g.get("schoolInfoCache")[sidOfTid(tid)]!.abbrev}_${tid}`;
		for (const id of [
			"gameLog",
			"leagueDashboard",
			"news",
			"roster",
			"schedule",
			"teamHistory",
		]) {
			pages[`${id}${tid}`] = { id, params: { team } };
		}
		for (const p of await idb.cache.players.indexGetAll("playersByTid", tid)) {
			pages[`player${p.pid}`] = {
				id: "player",
				params: { pid: String(p.pid), level: "college" },
			};
		}
	}

	const before = await readPages(pages);
	setLiveClockProvider(() => new Set([gid]));
	await markLiveEvents(gid);
	await playCollegeNights(day);
	await collegeNightTicks(day);
	assert.isDefined(await idb.merged.games.get(gid));
	assert.deepEqual(
		pageLeaks(before, await readPages(pages), {
			allowed: [
				/^schedule\d+\.canLiveSimFirstGame$/,
				/\.live$/,
				/^dailySchedule\.previews/,
				/\.(gids|spread|returnOdds)$/,
				// (Mood.)
				/\.willingToSign$/,
			],
			tolerance: 0.1,
		}).slice(0, 60),
		[],
	);

	// And once it's over, it's there.
	setLiveClockProvider(undefined);
	const over = pageLeaks(before, await readPages(pages), { tolerance: 0.1 });
	for (const name of ["awardsRecords", "historyAll", "playoffs", "top25"]) {
		assert.isTrue(
			over.some((line) => line.startsWith(name)),
			name,
		);
	}
}, 600_000);
