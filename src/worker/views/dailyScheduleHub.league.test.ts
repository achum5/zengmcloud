import { afterAll, assert, beforeAll, test } from "vitest";
import { PHASE } from "../../common/constants.ts";
import { makeSeededRandom } from "../../common/random.ts";
import type { View } from "../../common/types.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { createArenaLeague } from "../../test/arena/runLeague.ts";
import { game, phase } from "../core/index.ts";
import standings from "./standings.ts";
import dailySchedule from "./dailySchedule.ts";
import {
	computeStandingsAsOf,
	recapGamesForDay,
} from "../util/getDayGamesForRecap.ts";
import { namedIn } from "../util/recapDay.ts";

// The league hub's front page (a night that's over): the standings as of
// the night (its table, the recaps' race) are the Standings page's as it
// stood that night - the same order, tiebreakers and all, and the same
// lines under the places; each story's man is the one its headline names.

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;
const conditions = {} as any;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(4417);
	(idb as any).league = undefined;
	await createArenaLeague(5113);
	await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
}, 600_000);

afterAll(() => {
	Math.random = realRandom;
});

const lastDayPlayed = async () => {
	let day = -1;
	for (const x of await idb.cache.games.getAll()) {
		if (x.season === g.get("season") && x.day !== undefined && x.day > day) {
			day = x.day;
		}
	}
	return day;
};

const standingsPage = async () =>
	(await (standings as any).load({
		inputs: { season: g.get("season"), type: "conf", conf: undefined },
		updateEvents: new Set(["firstRun"]),
		prevInputs: undefined,
		prevOutput: {},
		conditions,
	})) as {
		rankingGroups: { conf: { tid: number }[][] };
		maxPlayoffSeed: number;
		maxPlayoffSeedNoPlayIn: number;
	};

test("each night's standings are the Standings page's that night", async () => {
	const season = g.get("season");
	const nights: {
		day: number;
		page: Awaited<ReturnType<typeof standingsPage>>;
	}[] = [];
	for (let i = 0; i < 10; i++) {
		await game.play(1, conditions);
		nights.push({ day: await lastDayPlayed(), page: await standingsPage() });
	}

	const allGames = await idb.merged.games.getAll({ season });
	let tied = 0;
	for (const { day, page } of nights) {
		const asOf = await computeStandingsAsOf(season, day, allGames);
		for (const [i, conf] of asOf.confs.entries()) {
			const want = page.rankingGroups.conf[i]!.map((t) => t.tid);
			assert.deepEqual(
				conf.teams.map((t) => t.tid),
				want,
				`day ${day}, ${conf.name}`,
			);
			for (const [k, t] of conf.teams.entries()) {
				const next = conf.teams[k + 1];
				if (next && next.won === t.won && next.lost === t.lost) {
					tied += 1;
				}
			}
		}
		assert.deepEqual(
			asOf.lines,
			[...new Set([page.maxPlayoffSeedNoPlayIn, page.maxPlayoffSeed])].filter(
				(n) => n > 0,
			),
		);
	}
	// (Ties broken, not just records sorted.)
	assert.isAbove(tied, 10);
}, 600_000);

test("each story's man is the one its headline names first, its headline without the score", async () => {
	const season = g.get("season");
	let day = -1;
	for (const x of await idb.cache.games.getAll()) {
		if (x.season === season && x.day !== undefined && x.day > day) {
			day = x.day;
		}
	}
	const view = (await (dailySchedule as any).load({
		inputs: { season, day, cid: undefined, college: false },
		updateEvents: new Set(["firstRun"]),
		prevInputs: undefined,
		prevOutput: {},
		conditions,
	})) as View<"dailySchedule">;
	const front = view.front!;
	assert.notProperty(front, "plays");
	const games = await recapGamesForDay({ season, day });
	let named = 0;
	for (const story of front.stories) {
		assert.notProperty(story, "play");
		// (Its score is on the score line over it, not in its headline.)
		const w = story.winnerTid === story.home.tid ? story.home : story.away;
		const l = story.winnerTid === story.home.tid ? story.away : story.home;
		assert.notInclude(story.headline, `${w.pts}-${l.pts}`);
		assert.notMatch(story.headline, /\s{2}|\s,|,$/);
		assert.isFalse(
			story.headline.includes("\u0001") || story.headline.includes("\u0002"),
		);
		const first = namedIn(
			story.headline,
			games.find((x) => x.gid === story.gid)!,
		)[0];
		if (first) {
			named += 1;
			assert.strictEqual(story.man?.pid, first.pid, story.headline);
		}
	}
	assert.isAbove(named, 0);
}, 600_000);

test("a preseason move is no headline months in, today's is", async () => {
	const season = g.get("season");
	const roster = await idb.cache.players.indexGetAll("playersByTid", 0);
	const signed = (pid: number) => ({
		type: "freeAgent" as const,
		text: "signed",
		pids: [pid],
		tids: [0],
		season,
		score: 0,
	});
	const [old, fresh] = [roster[0]!, roster[1]!];
	for (const p of [old, fresh]) {
		p.valueFuzz = 90;
		await idb.cache.players.put(p);
	}
	const day = await lastDayPlayed();
	const last = (await idb.cache.games.getAll()).find((x) => x.day === day)!;
	// (Put on a calendar, a night a week: the preseason's line has no date.)
	const dateOf = (n: number) =>
		new Date(Date.UTC(2027, 9, 19) + n * 7 * 86400000)
			.toISOString()
			.slice(0, 10);
	for (const x of await idb.cache.games.getAll()) {
		x.date = dateOf(x.day!);
		await idb.cache.games.put(x);
	}
	for (const e of await idb.cache.events.getAll()) {
		await idb.cache.events.delete(e.eid);
	}
	const oldEid = await idb.cache.events.add(signed(old.pid) as any);
	const newEid = await idb.cache.events.add({
		...signed(fresh.pid),
		date: last.date,
	} as any);
	const { front } = (await (dailySchedule as any).load({
		inputs: { season, day, cid: undefined, college: false },
		updateEvents: new Set(["firstRun"]),
		prevInputs: undefined,
		prevOutput: {},
		conditions,
	})) as View<"dailySchedule">;
	const news = front!.news.map((x) => x.key);
	assert.include(news, `signing${newEid}`);
	assert.notInclude(news, `signing${oldEid}`);
	assert.deepStrictEqual(
		front!.wire.map((x) => x.eid),
		[newEid],
	);
}, 600_000);
