import { afterAll, assert, beforeAll, test } from "vitest";
import { sidOfTid } from "../../common/college.ts";
import { PHASE } from "../../common/constants.ts";
import { makeSeededRandom } from "../../common/random.ts";
import { type LivePage, pageLeaks, readPages } from "../../test/livePages.ts";
import { createLeague } from "../../test/college/proCollegeRun.ts";
import setGameAttributes from "../core/league/setGameAttributes.ts";
import {
	collegeGidsTonight,
	playOwnCollegeGame,
} from "../core/collegeLevel/season.ts";
import { schoolBarGames } from "../core/collegeLevel/topBar.ts";
import { game, phase } from "../core/index.ts";
import { idb } from "../db/index.ts";
import { g } from "./index.ts";
import local from "./local.ts";
import {
	setLiveClockProvider,
	setLiveSpoilerProvider,
} from "./liveSpoilers.ts";

// THE COLLEGE SIDE OF liveGameGate.pages.league.test.ts: a college game
// still being played live, and every college page reads as it did before it.

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;
const conditions = {} as any;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(29);
	(idb as any).league = undefined;
	await createLeague(9412, true);
	await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
	await setGameAttributes({ aiTradesFactor: 0 });
	await game.play(14, conditions);
}, 1_200_000);

afterAll(() => {
	Math.random = realRandom;
	setLiveSpoilerProvider(undefined);
	setLiveClockProvider(undefined);
});

test("every college page reads as before a game while it is live", async () => {
	const tonight = await collegeGidsTonight();
	assert.isAbove(tonight.length, 0);
	const row = (await idb.cache.collegeSchedule()).find(
		(x) => x.gid === tonight[0],
	)!;
	const { gid, homeTid: tid } = row;
	const team = `${g.get("schoolInfoCache")[sidOfTid(tid)]!.abbrev}_${tid}`;
	const players = await idb.cache.players.indexGetAll("playersByTid", tid);
	const pid = String(players[0]!.pid);

	const pages: Record<string, LivePage> = {
		awardRaces: { id: "awardRaces", params: { type: "college" } },
		calendar: { id: "calendar", params: { team } },
		colleges: { id: "colleges", params: { level: "college" } },
		countries: { id: "countries", params: { level: "college" } },
		dashboard: { id: "leagueDashboard", params: { team } },
		dailySchedule: { id: "dailySchedule", params: { type: "college" } },
		draftScouting: { id: "draftScouting", params: {} },
		gameLog: { id: "gameLog", params: { team } },
		headToHeadAll: { id: "headToHeadAll", params: { level: "college" } },
		history: { id: "history", params: { type: "college" } },
		injuries: { id: "injuries", params: { team: "college" } },
		leaders: { id: "leaders", params: { playoffs: "college" } },
		leagueStats: { id: "leagueStats", params: { team: "college" } },
		lineups: { id: "lineups", params: { team } },
		news: { id: "news", params: { team } },
		player: { id: "player", params: { pid, level: "college" } },
		playerFeats: { id: "playerFeats", params: { team: "college" } },
		playerGameLog: { id: "playerGameLog", params: { pid, page: "college" } },
		playerRatings: { id: "playerRatings", params: { team: "college" } },
		playerStatDists: { id: "playerStatDists", params: { type: "college" } },
		playerStats: { id: "playerStats", params: { team: "college" } },
		playoffs: { id: "playoffs", params: { type: "college" } },
		powerRankings: { id: "powerRankings", params: { playoffs: "college" } },
		roster: { id: "roster", params: { team } },
		rotation: { id: "rotation", params: { team } },
		schedule: { id: "schedule", params: { team } },
		sportsbook: { id: "sportsbook", params: { level: "college" } },
		standings: { id: "standings", params: { type: "college" } },
		teamGraphs: {
			id: "teamGraphs",
			params: {
				playoffsX: "college",
				playoffsY: "college",
				statTypeX: "team",
				statX: "pts",
				statTypeY: "powerRankings",
				statY: "rank",
			},
		},
		teamHistory: { id: "teamHistory", params: { team } },
		teamRecords: { id: "teamRecords", params: { type: "college" } },
		teamStatDists: { id: "teamStatDists", params: { type: "college" } },
		teamStats: { id: "teamStats", params: { playoffs: "college" } },
		top25: { id: "top25", params: {} },
		top25Ballots: { id: "top25Ballots", params: {} },
		watchList: { id: "watchList", params: { playoffs: "college" } },
	};

	// (Watched live: its user's own game, before the rest of the night.)
	const before = await readPages(pages);
	const onBar = async () =>
		(await schoolBarGames(sidOfTid(tid))).find((x) => x.gid === gid);
	const toCome = await onBar();
	assert.isNotEmpty((before.sportsbook as any).board.championship);
	assert.isDefined(await playOwnCollegeGame(gid, true, async () => true));
	assert.isDefined((await idb.cache.collegeGamesByKey())[gid]);
	// The scores bar: still to come till it's over, its line as it was.
	const shown = await onBar();
	assert.isDefined(shown);
	assert.isUndefined(shown!.teams[0].pts);
	assert.isUndefined(shown!.teams[1].pts);
	assert.isDefined(shown!.spread);
	assert.strictEqual(shown!.spread, toCome!.spread);
	// (Its players' advanced stats are worked out again against tonight's
	// league, a hair from what they were after their last game.)
	assert.deepEqual(
		pageLeaks(before, await readPages(pages), {
			allowed: [
				/^schedule\.canLiveSimFirstGame$/,
				/\.live$/,
				/^sportsbook\.board\.games/,
			],
			tolerance: 0.1,
		}).slice(0, 40),
		[],
	);

	// And once it's over, it's there.
	setLiveClockProvider(undefined);
	local.liveSimGid = undefined;
	assert.isDefined((await onBar())!.teams[0].pts);
	const over = pageLeaks(before, await readPages(pages), { tolerance: 0.1 });
	for (const name of ["dailySchedule", "roster", "standings", "teamStats"]) {
		assert.isTrue(
			over.some((line) => line.startsWith(name)),
			name,
		);
	}
}, 600_000);
