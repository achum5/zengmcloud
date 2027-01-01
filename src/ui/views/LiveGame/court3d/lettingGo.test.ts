import { setFlagsFromString } from "node:v8";
import { runInNewContext } from "node:vm";
import { expect, test } from "vitest";
import { crewAt } from "./crew.ts";
import { crewFor } from "./crewWho.ts";
import { compileCourtPart } from "./director.ts";
import { mergeCourt, partsOf, type Staged } from "./parts.ts";
import { bodyOf } from "./poses.ts";
import { cutAhead, momentAt } from "./scene.ts";
import { withSpots } from "./shotSpots.ts";
import { fakeGame, stepped } from "./testGame.ts";

// A LIVE GAME, EACH PART OF IT GONE ON INTO AS IT IS BUILT: a new picture of
// the game every few seconds, what was worked out off the one before (every
// man's steps, his strides, the passes caught) let go of with it. Something kept
// by a piece of the game that is in both of them - a flight of the ball, an act
// - with the picture it was for held beside it kept them all, for as long as the
// game was on.
test("3D: the picture of a game gone on from is let go of", async () => {
	setFlagsFromString("--expose-gc");
	const gc = runInNewContext("gc") as () => void;
	const { events, players } = fakeGame("parts", 50);
	const input = { events, players, gid: 3, step: stepped, oneEnd: true };
	const parts = partsOf(events).slice(0, 3);
	const staged = parts.map((part) => {
		const tl: Staged = withSpots(compileCourtPart(input, part, false));
		tl.staging = 1;
		return tl;
	});
	const body = bodyOf();
	const bodyFor = () => body;
	const crew = crewFor(3, undefined, undefined);
	const watch = (tl: Staged, from: number, to: number) => {
		for (const piece of cutAhead(tl, from, players, bodyFor, crew)) {
			piece();
		}
		for (let t = from; t < to; t += 50) {
			momentAt(tl, t, players, bodyFor, { rate: 1, wall: t });
			crewAt(tl, t, crew);
		}
	};
	let on = staged[0]!;
	const gone: WeakRef<Staged>[] = [];
	for (const next of staged.slice(1)) {
		// (To the end of this one, and on from there - its last passes and
		// shots in both of them.)
		const at = on.end;
		on = mergeCourt(on, next);
		gone.push(new WeakRef(on));
		watch(on, at - 10_000, Math.min(on.end, at + 20_000));
	}
	const last = gone.pop()!;
	await new Promise((resolve) => {
		setTimeout(resolve, 0);
	});
	gc();
	expect(gone.map((x) => x.deref() === undefined)).toEqual([true]);
	expect(last.deref()).toBe(on);
}, 60_000);
