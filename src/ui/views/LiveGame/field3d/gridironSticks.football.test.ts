import { assert, beforeAll, test } from "vitest";
import { chainCrewFor, chainId } from "./chains.ts";
import { compileField, type FieldTimeline, type Play } from "./director.ts";
import { momentAt } from "./evaluate.ts";
import { gridironBody, gridironState } from "./gridiron.ts";
import { sticksKey, sticksMesh, sticksOf } from "./gridironSticks.ts";
import { FLOATS } from "./gridironSolids.ts";
import { simGames } from "./testGames.ts";

let tl: FieldTimeline;
beforeAll(async () => {
	const [game] = await simGames([23]);
	tl = compileField({
		events: game!.events,
		players: game!.roster,
		gid: 23,
		nfl: true,
	});
}, 60_000);
const bodies = new Map(
	chainCrewFor(23).map((c) => [c.id, gridironBody(c.hgt, c.weight)]),
);
const at = (t: number) => sticksOf(momentAt(tl, t), (id) => bodies.get(id));
const down = (p: Play) => p.kind === "run" || p.kind === "pass";

test("each pole in the hands of the man who has it, up, on the line it marks", () => {
	let checked = 0;
	for (const p of tl.plays.filter(down).slice(0, 25)) {
		const m = momentAt(tl, p.snap);
		const { sticks, down: showing } = at(p.snap);
		assert.equal(showing, p.down);
		assert.lengthOf(sticks, 4);
		for (const s of sticks) {
			const man = m.players.find((q) => q.id === chainId(s.who))!;
			const d = Math.hypot(s.at.x - man.x, s.at.y - man.y);
			if (s.over === 0) {
				assert.isAbove(d, 0.7, s.who);
				assert.isBelow(d, 2.2, s.who);
				assert.deepEqual(
					gridironState(man, bodies.get(man.id)!).grips,
					["hook", "hook"],
					s.who,
				);
				checked += 1;
			}
		}
	}
	assert.isAbove(checked, 60);
});

test("the two of them at the line on a first down side by side, not in each other", () => {
	let firsts = 0;
	for (const p of tl.plays.filter(down)) {
		const { players } = momentAt(tl, p.snap + 300);
		const [box, rear] = (["box", "rear"] as const).map((c) =>
			players.find((q) => q.id === chainId(c))!,
		);
		const d = Math.hypot(box!.x - rear!.x, box!.y - rear!.y);
		assert.isAbove(d, 1.9, `play ${p.i}`);
		firsts += d < 3 ? 1 : 0;
	}
	assert.isAbove(firsts, 10);
});

test("a pole laid down goes over to it, and lies on the turf", () => {
	const p = tl.plays.find(
		(q) =>
			q.kind === "extraPoint" &&
			q.chains[0]!.legs.some((l) => l.arms === "holdPole"),
	)!;
	assert.isDefined(p);
	let was = 0;
	for (let t = p.t0; t < p.snap; t += 16) {
		const s = at(t).sticks.find((q) => q.who === "box")!;
		assert.isBelow(Math.abs(s.over - was), 0.2);
		was = s.over;
	}
	assert.equal(was, 1);
	const { v } = sticksMesh({
		down: 1,
		sticks: at(p.snap - 1).sticks.filter((q) => q.who === "box"),
	});
	for (let i = 2; i < v.length; i += FLOATS) {
		assert.isAtLeast(v[i]!, -0.02);
		assert.isAtMost(v[i]!, 0.5);
	}
});

test("nothing made again for poles that are where they were", () => {
	const p = tl.plays.find((q) => down(q) && q.down === 2)!;
	assert.equal(sticksKey(at(p.snap)), sticksKey(at(p.snap + 200)));
});
