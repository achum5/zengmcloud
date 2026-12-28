import { afterAll, assert, beforeAll, test } from "vitest";
import { PHASE } from "../../common/constants.ts";
import { makeSeededRandom } from "../../common/random.ts";
import { createArenaLeague } from "../../test/arena/runLeague.ts";
import { freeAgents, draft, game, phase } from "../core/index.ts";
import { idb } from "../db/index.ts";
import { g } from "./index.ts";
import { getSeasonSoFar, type SeasonSoFar } from "./seasonSoFar.ts";

// THE SEASON SO FAR AS A LEAGUE PLAYS: one night in, some weeks in, and over a
// whole season to read:
//
//   SOFAR_LOG=/tmp/sofar.txt npx vitest --run --project basketball \
//     src/worker/util/seasonSoFar.league.test.ts
const nodeEnv: Record<string, string | undefined> =
	(globalThis as any).process?.env ?? {};
const LOG = nodeEnv.SOFAR_LOG;
const SEED = Number(nodeEnv.SOFAR_SEED ?? 12);
const STOPS = LOG ? [1, 6, 15, 25, 40, 40, 200] : [1, 24];

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;
const conditions = {} as any;
const read: SeasonSoFar[] = [];
const log: string[] = [];

const look = async (when: string) => {
	const t0 = performance.now();
	const x = await getSeasonSoFar({ season: g.get("season") });
	const ms = performance.now() - t0;
	read.push(x);
	const man = (p: any) =>
		`${p.name} ${p.gp} gp ${p.pts.toFixed(1)}/${p.reb.toFixed(1)}/${p.ast.toFixed(1)}${p.was ? ` was ${p.was.pts.toFixed(1)}/${p.was.reb.toFixed(1)}/${p.was.ast.toFixed(1)}` : ""} ${p.why ?? ""}${p.pick ? ` pick ${p.pick}` : ""}`;
	const story = (s: any) =>
		`  ${s.weight.toFixed(0).padStart(3)} ${s.kind.padEnd(9)} ${s.headline} | ${s.detail ?? ""}${s.since ? ` | ${s.since.name} ${s.since.won}-${s.since.lost} since` : ""} | ${s.date ?? s.day ?? ""}${s.fresh ? " NEW" : ""}`;
	log.push(
		`\n======== ${when} (${ms.toFixed(0)} ms, ${JSON.stringify(x).length} bytes)`,
		...x.words.map((bits) =>
			bits.map((b) => (typeof b === "string" ? b : b.text)).join(""),
		),
		"TOP",
		...x.top.map(story),
		"BREAKOUTS",
		...x.breakouts.map(man),
		"DECLINES",
		...x.declines.map(man),
		"ROOKIES",
		...x.rookies.map(man),
		"SURPRISES",
		...x.surprises.map((t) => JSON.stringify(t)),
		"LETDOWNS",
		...x.letdowns.map((t) => JSON.stringify(t)),
		"RACES",
		...x.races.map((r) => `${r.name}: ${r.men.map(man).join(" / ")}`),
		"GAMES",
		...x.bestGames.map((b) => `${b.name}: ${b.line} in ${b.result}`),
		"MOVES",
		...x.moves.map(story),
		"ABSENCES",
		...x.absences.map((b) => JSON.stringify(b)),
		...x.timeline.flatMap((group) => [
			`-- ${group.key} ${group.days ?? ""}`,
			...group.stories.map(story),
		]),
	);
};

const summer = async () => {
	while (g.get("phase") !== PHASE.PRESEASON) {
		if (g.get("phase") === PHASE.DRAFT) {
			await draft.runPicks({ type: "untilEnd" }, conditions);
		}
		if (g.get("phase") === PHASE.FREE_AGENCY) {
			// (Goes on to the preseason by itself.)
			await freeAgents.play(30, conditions);
		} else {
			await phase.newPhase((g.get("phase") + 1) as any, conditions);
		}
	}
};

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(SEED);
	(idb as any).league = undefined;
	await createArenaLeague(9430 + SEED);
	await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
	if (LOG) {
		// (A season before it, to be better or worse than.)
		while (g.get("phase") <= PHASE.PLAYOFFS) {
			await game.play(30, conditions);
		}
		await summer();
		await look("preseason");
		await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
	}
	let played = 0;
	for (const n of STOPS) {
		for (let i = 0; i < n && g.get("phase") <= PHASE.PLAYOFFS; i += 25) {
			await game.play(Math.min(25, n - i), conditions);
		}
		played += n;
		await look(`${played} days in, phase ${g.get("phase")}`);
	}
	if (LOG) {
		const { writeFileSync } = await importNode("node:fs");
		writeFileSync(LOG, log.join("\n"));
	}
}, 1_800_000);

afterAll(() => {
	Math.random = realRandom;
});

test("one night in, it's that night", () => {
	const x = read[LOG ? 1 : 0]!;
	assert.isAbove(x.top.length, 0);
	assert.deepStrictEqual(x.breakouts, []);
	assert.deepStrictEqual(x.surprises, []);
});

test("every line reads as written", () => {
	for (const x of read) {
		const lines = [
			...x.words.map((bits) =>
				bits.map((b) => (typeof b === "string" ? b : b.text)).join(""),
			),
			...[...x.top, ...x.timeline.flatMap((group) => group.stories)].flatMap(
				(s) => [s.headline, s.detail ?? ""],
			),
		];
		for (const line of lines) {
			assert.notMatch(line, /undefined|NaN|Infinity|\[object| {2}/);
		}
	}
});

test("the top stories are told once, the biggest first in", () => {
	for (const { top } of read) {
		const keys = top.map((s) => s.key);
		assert.strictEqual(new Set(keys).size, keys.length);
	}
});
