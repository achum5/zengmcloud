import { afterAll, afterEach, assert, beforeAll, test, vi } from "vitest";
import { isCollegeGid, isSchoolTid, sidOfTid } from "../../common/college.ts";
import { PHASE } from "../../common/constants.ts";
import { makeSeededRandom } from "../../common/random.ts";
import { conditions, createLeague } from "../../test/college/proCollegeRun.ts";
import type {
	ExhibitionGameAttributes,
	ExhibitionTeam,
} from "../../ui/views/Exhibition/index.tsx";
import { COLLEGE_RULES } from "../core/collegeLevel/rules.ts";
import { phase } from "../core/index.ts";
import { connectLeague, idb } from "../db/index.ts";
import { g, helpers } from "../util/index.ts";
import * as toUI from "../util/toUI.ts";
import {
	getSeasonInfo,
	getSeasons,
	simExhibitionGame,
} from "./exhibitionGame.ts";
import { ratingsStatsPopoverInfo } from "./ratingsStatsPopoverInfo.ts";

// A league's schools in exhibition games: against its pros, and each other.

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;
const LID = 9761;
// (The exhibition page's g isn't the league's.)
let season: number;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(23);
	(idb as any).league = undefined;
	await createLeague(LID, true);
	await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
	await idb.cache.flush();
	season = g.get("season");
}, 600_000);

afterEach(() => {
	vi.restoreAllMocks();
});

afterAll(() => {
	Math.random = realRandom;
});

const info = (side: 0 | 1, level: "pro" | "college", tid?: number) =>
	getSeasonInfo({
		type: "league",
		lid: LID,
		season,
		side,
		level,
		tid,
	});

const play = async (
	teams: [ExhibitionTeam, ExhibitionTeam],
	gameAttributes: unknown,
	collegeRules: boolean,
) => {
	const calls = vi.spyOn(toUI, "toUI").mockResolvedValue(undefined as any);
	await simExhibitionGame(
		{
			neutralSite: false,
			healInjuries: true,
			gameAttributes: gameAttributes as ExhibitionGameAttributes,
			collegeRules,
			phase: PHASE.REGULAR_SEASON,
			teams,
		},
		conditions,
	);
	const { liveSim } = (calls.mock.calls as any[]).find(
		(call) => call[0] === "realtimeUpdate",
	)[1][2];
	calls.mockRestore();
	const pts = [0, 0];
	for (const e of liveSim.events) {
		if (e.type === "stat" && e.s === "pts") {
			pts[e.t]! += e.amt;
		}
	}
	return { box: liveSim.initialBoxScore, pts };
};

test("a pro team plays a school, and schools each other", async () => {
	assert.deepStrictEqual(await getSeasons(LID), {
		seasonStart: season,
		seasonEnd: season,
		college: { seasonStart: season, seasonEnd: season },
	});

	// (Opened with no league open.)
	helpers.resetG();
	const pro = await info(0, "pro");
	assert.isTrue(pro.teams.every((t) => !isSchoolTid(t.tid)));
	assert.isTrue(pro.teams.every((t) => t.players.length >= 13));

	// All of the season's schools, the players of the one picked.
	const list = await info(1, "college");
	assert.isAbove(list.teams.length, 300);
	assert.isTrue(
		list.teams.every(
			(t) =>
				isSchoolTid(t.tid) &&
				t.rosterLater &&
				t.hideOvr &&
				t.players.length === 0,
		),
	);
	assert.strictEqual(
		list.gameAttributes.numPeriods,
		COLLEGE_RULES.numPeriods as number,
	);
	const pick = async (side: 0 | 1, i: number) => {
		const { teams } = await info(side, "college", list.teams[i]!.tid);
		assert.strictEqual(teams.length, 1);
		const t = teams[0]!;
		assert.strictEqual(t.tid, list.teams[i]!.tid);
		assert.isFalse(t.rosterLater);
		assert.isAtLeast(t.players.length, 8);
		return t;
	};

	// The pros at home, by their rules: nothing about it is a college game's
	// but the school.
	const school = await pick(1, 0);
	for (const t of [pro.teams[0]!, school]) {
		const p = t.players[0]!;
		const popover = await ratingsStatsPopoverInfo({ pid: p.pid });
		assert.strictEqual(popover.name, `${p.firstName} ${p.lastName}`);
	}
	const mixed = await play([pro.teams[0]!, school], pro.gameAttributes, false);
	assert.isFalse(isCollegeGid(mixed.box.gid));
	assert.isUndefined(mixed.box.teams[0].sid);
	assert.strictEqual(mixed.box.teams[1].sid, sidOfTid(school.tid));
	assert.isAbove(mixed.pts[0]!, mixed.pts[1]! + 15);

	// Two schools, by college rules.
	const college = await play(
		[await pick(0, 1), await pick(1, 2)],
		list.gameAttributes,
		true,
	);
	assert.isTrue(isCollegeGid(college.box.gid));
	for (const points of college.pts) {
		assert.isAbove(points, 35);
		assert.isBelow(points, 130);
	}
}, 60_000);

test("coarse ratings follow the players out of their league, at its level only", async () => {
	const league = await connectLeague(LID);
	for (const [key, value] of [
		["hideRatingsOnesDigit", true],
		["hideRatingsOnesDigitLevel", "pro"],
	] as const) {
		await league.put("gameAttributes", { key, value });
	}
	league.close();

	const pro = (await info(0, "pro")).teams[0]!;
	const list = await info(1, "college");
	const school = (await info(1, "college", list.teams[0]!.tid)).teams[0]!;
	for (const [t, coarse] of [
		[pro, true],
		[school, false],
	] as const) {
		assert.strictEqual(!!t.coarseRatings, coarse);
		for (const p of t.players) {
			const { hgt } = p.ratings.at(-1)! as any;
			const popover = await ratingsStatsPopoverInfo({ pid: p.pid });
			assert.strictEqual(popover.coarseRatings, coarse);
			const shown = popover.ratings as any;
			if (coarse) {
				assert.strictEqual(shown.hgt, Math.floor(hgt / 10));
				assert.isAtMost(shown.ovr, 10);
				assert.isAtMost(shown.pot, 10);
			} else {
				assert.strictEqual(shown.hgt, hgt);
			}
		}
	}
}, 60_000);

test("a finished season's schools say how it ended, in their league's words", async () => {
	const league = await connectLeague(LID);
	await league.put("gameAttributes", { key: "phase", value: PHASE.DRAFT });
	await league.put("gameAttributes", {
		key: "collegeSecondTourneyName",
		value: "Harbor Classic",
	});
	const [row] = (
		await league.getAllFromIndex("teamSeasons", "season, tid")
	).filter((row) => row.season === season && isSchoolTid(row.tid));
	await league.put("teamSeasons", {
		...row!,
		playoffRoundsWon: -1,
		secondSeed: 3,
		secondRoundsWon: 1,
	} as any);
	league.close();

	const { teams } = await info(1, "college");
	assert.strictEqual(
		teams.find((t) => t.tid === row!.tid)!.seasonInfo!.roundsWonText,
		"made Harbor Classic",
	);
}, 60_000);
