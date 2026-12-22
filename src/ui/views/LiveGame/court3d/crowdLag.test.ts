import { assert, test } from "vitest";
import { fanLooks } from "./bowlFans.ts";
import {
	CROWD_LAG_MS,
	CROWD_LAG_N,
	fanLagOf,
	fanPaceOf,
	seatUnits,
	wavingAt,
} from "./crowdLag.ts";
import { crowdAt, crowdLagAt, crowdUp, roadAt, standCode } from "./scene.ts";
import { compile } from "./testGame.ts";

// EACH FAN HIS OWN PERSON: the crowd no longer goes up, waves and claps as
// three blocks on one beat - each fan goes by the crowd as it was however
// quick he is, at his own pace, and the visitors' fans have their own side.

const { tl } = compile("a", 140, 240);

test("each look back is the crowd as it was that long ago", () => {
	const lag = crowdLagAt(tl, 600_000, 1234);
	const want = new Float32Array(4);
	for (let k = 0; k < CROWD_LAG_N; k++) {
		standCode(crowdAt(tl, 600_000 - k * CROWD_LAG_MS, 1234), want, 0);
		assert.deepEqual([...lag.subarray(k * 4, k * 4 + 4)], [...want], `${k}`);
	}
});

test("a roar brings the seats up over a few tenths of a second, not at once", () => {
	const roar = tl.fx.find((f) => f.kind === "roar" && f.team === 1)!;
	assert.isDefined(roar);
	// (Most fans quick off the mark, a few slow: see fanLagOf.)
	const slots = new Array<number>(CROWD_LAG_N).fill(0);
	for (let i = 0; i < 2000; i++) {
		slots[fanLagOf(seatUnits(i)[0])]! += 1;
	}
	assert.isAbove(slots[0]! + slots[1]! + slots[2]! + slots[3]!, 1200);
	assert.isAbove(slots[6]! + slots[7]!, 100);
	// A beat after it: the quick ones are up, the slowest not yet.
	const lag = crowdLagAt(tl, roar.t + 300, 0);
	assert.isAbove(lag[0]!, 0.9);
	assert.isBelow(lag[(CROWD_LAG_N - 1) * 4]!, 0.1);
});

test("arms going: each fan at his own pace, not all on one beat", () => {
	for (const arms of [1, 2, 3, 4]) {
		for (const now of [0.5, 7.3, 61.9]) {
			let out = 0;
			for (let i = 0; i < 1000; i++) {
				const [, u, when, more] = seatUnits(i);
				out += wavingAt(arms, now, fanPaceOf(u), when, more) ? 1 : 0;
			}
			const share = out / 1000;
			const [lo, hi] = arms === 2 || arms === 4 ? [0.15, 0.45] : [0.35, 0.65];
			assert.isAbove(share, lo, `${arms} @${now}`);
			assert.isBelow(share, hi, `${arms} @${now}`);
		}
	}
});

test("the visitors' fans: up for their team's big plays, not the home team's", () => {
	let road = 0;
	let home = 0;
	for (const f of tl.fx) {
		if (f.kind !== "roar" || f.t > tl.beats.at(-1)!.actionStart - 10_000) {
			continue;
		}
		const at = f.t + 800;
		if (
			tl.fx.some(
				(g) => g !== f && g.kind === "roar" && Math.abs(g.t - f.t) < 4000,
			)
		) {
			continue;
		}
		if (f.team === 0) {
			road += 1;
			assert.isAbove(roadAt(tl, at, 0).up, 0.9, `road @${f.t}`);
			assert.isBelow(crowdUp(tl, at), 0.1, `building @${f.t}`);
		} else if (f.team === 1) {
			home += 1;
			assert.isAbove(crowdUp(tl, at), 0.9, `building @${f.t}`);
			const r = roadAt(tl, at, 0);
			assert.isTrue(r.up < 0.1 || !!r.still, `road @${f.t}`);
		}
	}
	assert.isAbove(road, 2);
	assert.isAbove(home, 2);
});

test("the visitors' fans: some in their team's colors, the rest as they came", () => {
	const HOME = {
		abbrev: "CLE",
		colors: ["#860038", "#fdbb30", "#041e42"] as [string, string, string],
	};
	const AWAY = {
		abbrev: "SAC",
		colors: ["#5a2d81", "#63727a", "#000000"] as [string, string, string],
	};
	const looks = fanLooks(HOME, AWAY, "x", undefined, false);
	const road = looks.filter((l) => l.roadFan);
	assert.isAbove(road.length, 3);
	for (const l of road) {
		assert.isFalse(l.homeFan);
	}
	assert.isTrue(road.some((l) => l.color === "#5a2d81"));
});
