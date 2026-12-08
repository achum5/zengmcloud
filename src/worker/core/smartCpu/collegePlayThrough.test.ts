import { assert, beforeAll, test } from "vitest";
import { g } from "../../util/index.ts";
import { worthsOfRuns } from "./collegePlayThrough.ts";
import type { CollegeFuturesRuns } from "../sportsbook/collegeFutures.ts";

// A win's worth to a school, read off the season's runs: what a win more
// does to its season (the field, its games won there, the title), its true
// strength in the run held apart.

beforeAll(() => {
	g.setWithoutSavingToDB("smartCpu", true);
});

const runsOf = (
	n: number,
	iterations: number,
	fill: (
		it: number,
		i: number,
	) => {
		em: number;
		wins: number;
		confWins: number;
		field: boolean;
		champion?: boolean;
		nationalWins?: number;
	},
) => {
	const runs: CollegeFuturesRuns = {
		trueEm: new Float32Array(n * iterations),
		confWins: new Uint8Array(n * iterations),
		confChampion: new Uint8Array(n * iterations),
		field: new Uint8Array(n * iterations),
		nationalWins: new Uint8Array(n * iterations),
		title: new Uint8Array(n * iterations),
	};
	const wins = new Map<number, Uint8Array>();
	for (let i = 0; i < n; i++) {
		wins.set(i, new Uint8Array(iterations));
	}
	for (let it = 0; it < iterations; it++) {
		for (let i = 0; i < n; i++) {
			const x = fill(it, i);
			const at = it * n + i;
			runs.trueEm[at] = x.em;
			runs.confWins[at] = x.confWins;
			runs.confChampion[at] = x.champion ? 1 : 0;
			runs.field[at] = x.field ? 1 : 0;
			runs.nationalWins[at] = x.nationalWins ?? 0;
			wins.get(i)![it] = x.wins;
		}
	}
	return { runs, wins };
};

test("a bubble school's wins are worth its chance of the field; a school with nothing riding, nothing", () => {
	const iterations = 2000;
	let seed = 1;
	const rand = () => {
		seed = (seed * 16807) % 2147483647;
		return seed / 2147483647;
	};
	const { runs, wins } = runsOf(3, iterations, (_it, i) => {
		const em = rand() * 4 - 2;
		const w = Math.round(18 + em + rand() * 6);
		if (i === 0) {
			// On the bubble: in with 21 wins or more.
			return { em, wins: w, confWins: 9, field: w >= 21 };
		}
		if (i === 1) {
			// Never in.
			return { em, wins: w, confWins: 9, field: false };
		}
		// A one-bid league's school: in only as its tournament's champion.
		const champion = rand() < 0.3;
		return { em, wins: w, confWins: 9, field: champion, champion };
	});
	const worth = worthsOfRuns([0, 1, 2], wins, runs, iterations);
	const bubble = worth.get(0)!;
	const out = worth.get(1)!;
	const oneBid = worth.get(2)!;
	assert.isAbove(bubble.win, 0.001);
	assert.strictEqual(out.win, 0);
	assert.strictEqual(out.field, 0);
	// Its regular season wins don't decide it.
	assert.isBelow(oneBid.win, bubble.win / 5);
	assert.isAbove(oneBid.field, 0.25);
	assert.strictEqual(oneBid.atLarge, 0);
	assert.isAbove(bubble.atLarge, 0.2);
});
