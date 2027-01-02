import { readFileSync } from "node:fs";
import { gunzipSync } from "node:zlib";
import { afterAll, assert, beforeAll, describe, test } from "vitest";
import { compileStaged } from "./director.ts";
import { setNets } from "./learned/load.ts";
import { netsForTests } from "./learned/forTests.ts";
import { setFinishes, unpackFinishes } from "./moves/finish.ts";
import { setNet } from "./mover/men.ts";
import { readNet } from "./mover/net.ts";
import { mergeCourt, partsOf, type Staged } from "./parts.ts";
import { type Broken, refereed } from "./referee.ts";
import { gidOf } from "./testGame.ts";
import { withShotsAt } from "../../../../common/shotSpots.ts";
import { simRealGame } from "../../../../worker/core/GameSim.basketball/realGameForTests.ts";

// NOBODY BREAKS A RULE THE GAME DOES NOT HAVE HIM BREAK (referee.ts): games the
// real sim played, staged as the court stages them, watched all through by a
// referee. What he would blow for is not a choice the engine leaves a man
// (rules.ts) - so a call here is the engine letting somebody do it: mend that,
// not the one case of it.
//
// A few minutes of a game by default, from all through it. All of one, or of any
// other: REFEREE=<seed> (some ten minutes).
//
// The men are the ones the court draws, moving by themselves (mover/): what counts
// is where their feet come down, not where they were sent.

const env = (globalThis as { process?: { env: Record<string, string> } })
	.process?.env;
const whole = env?.REFEREE;
const SEED = whole ? Number(whole) : 11;
// (One part in so many of it, from this one on.)
const EVERY = whole ? 1 : 5;
const FROM = whole ? 0 : 2;

// Past what the rule allows by no more than this (feet, or seconds), nobody in
// the building sees it: half a second over in the lane, a heel on the line, his
// back foot sliding as he sets off. No more than so many of them a part.
const UNSEEN: Partial<Record<Broken["rule"], number>> = {
	threeSeconds: 1,
	defensiveThree: 1,
	outOfBounds: 0.35,
	offTheFloor: 0.35,
	throwInLine: 0.35,
	goaltending: 0.4,
	shotClock: 0.15,
};
const MOST_UNSEEN = 2;
// (A travel is one however close. But a foot may come down a frame before the ball has
// left his hand: one of them in so many parts - some two hundred times somebody has it.)
const TRAVEL_IN = 9;

const shipped = (name: string) => {
	const file = readFileSync(`public/img/moves/${name}`);
	return new Uint8Array(file[0] === 0x1f ? gunzipSync(file) : file);
};

const game = await simRealGame(SEED);

describe("3D: a referee has nothing to call", () => {
	beforeAll(async () => {
		setNets(await netsForTests());
		setFinishes(unpackFinishes(shipped("finishes.bin")));
		setNet(readNet(shipped("mover.bin")));
	});
	afterAll(() => {
		setNets(undefined);
		setFinishes([]);
		setNet(undefined);
	});

	const events = withShotsAt(game.events);
	const parts = partsOf(events);
	const stage = (k: number) =>
		compileStaged({
			...game,
			events,
			gid: gidOf(`referee-${SEED}`),
			step: true,
			possession: true,
			floor: false,
			learned: true,
			part: parts[k]!,
			last: k === parts.length - 1,
		}) as Staged;
	const travels: string[] = [];
	let before: { k: number; tl: Staged } | undefined;
	for (let k = FROM; k < parts.length; k += EVERY) {
		test(`part ${k + 1} of ${parts.length}`, { timeout: 180_000 }, () => {
			const tl = stage(k);
			// (Taken over in the middle of a play: with what went before it.)
			const was = !tl.live
				? undefined
				: before?.k === k - 1
					? before.tl
					: stage(k - 1);
			before = { k, tl };
			const calls = refereed(was ? mergeCourt(was, tl) : tl, events, tl.from);
			const said = (c: Broken) =>
				`${c.rule}: ${c.pid} at ${c.t}, by ${c.by.toFixed(2)} ${c.say ?? ""}`;
			travels.push(...calls.filter((c) => c.rule === "travel").map(said));
			const seen = calls.filter(
				(c) => c.rule !== "travel" && c.by > (UNSEEN[c.rule] ?? 0) + 1e-6,
			);
			assert.deepEqual(seen.map(said), []);
			assert.isAtMost(calls.length, MOST_UNSEEN, calls.map(said).join("\n"));
		});
	}
	test("nobody travels", () => {
		const looked = Math.ceil((parts.length - FROM) / EVERY);
		assert.isAtMost(
			travels.length,
			Math.ceil(looked / TRAVEL_IN),
			travels.join("\n"),
		);
	});
});
