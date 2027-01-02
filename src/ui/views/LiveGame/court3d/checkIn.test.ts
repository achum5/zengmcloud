import { assert, test } from "vitest";
import { evalPlayer, shownAt } from "./evaluate.ts";
import { crewAt } from "./crew.ts";
import { crewFor } from "./crewWho.ts";
import { STRIP_MS } from "./timelineBits.ts";
import { benchStates, inWarmup } from "./scene.ts";
import { wrapAngle } from "./turnCurve.ts";
import { compileStepped, gidOf } from "./testGame.ts";

// A sub goes to the scorer's table before he comes on - out of his chair
// while play goes on, down on a knee in front of the table, his warm-up top
// pulled off - and comes on from there. Off the floor a man wears his
// warm-up top until he has played; after that, his uniform.

const SEEDS = ["check-a", "check-b", "check-c"];

test("subs check in at the table and come on from there", () => {
	let subs = 0;
	let checked = 0;
	for (const seed of SEEDS) {
		const { events, tl } = compileStepped(seed, 150);
		for (const e of events) {
			if (e.type === "sub" && !e.silent) {
				subs += e.pids?.length ?? 0;
			}
		}
		for (const ci of tl.checkIns ?? []) {
			checked += 1;
			// (On at the end of a break, out of the huddle he was stood in with the
			// rest of them - see the director's outOfHuddle.)
			if (ci.path.length === 1) {
				assert.isTrue(
					tl.huddles!.some(
						(h) =>
							h.team === ci.team && ci.t0 > h.called && ci.t1 < h.t1 + 2600,
					),
				);
				assert.isAtMost(ci.strip + STRIP_MS, ci.t1);
				continue;
			}
			assert.isBelow(ci.t0, ci.kneel);
			assert.isBelow(ci.kneel, ci.strip);
			assert.isAtMost(ci.strip + STRIP_MS, ci.t1);
			// Down there a few seconds at least.
			assert.isAtLeast(ci.strip - ci.kneel, 600);
			const spot = ci.path.at(-1)!;
			// In front of the table, off the floor.
			assert.isBelow(spot.y, -3);
			assert.isAbove(spot.y, -5);
			// Not on the floor while he waits.
			for (let t = ci.t0; t < ci.t1 - 1; t += 250) {
				assert.isFalse(
					evalPlayer(tl, ci.pid, t).shown,
					`${seed} ${ci.pid} at ${t}`,
				);
			}
			// And on from the table.
			const on = evalPlayer(tl, ci.pid, ci.t1 + 1);
			assert.isTrue(on.shown);
			assert.isBelow(Math.hypot(on.x - spot.x, on.y - spot.y), 1.5);
		}
	}
	assert.isAbove(subs, 30);
	assert.isAtLeast(checked / subs, 0.75);
}, 240_000);

test("nobody is anywhere else, or turned round, a frame later", () => {
	const { tl, players } = compileStepped("check-a", 150);
	const roster = players.map((p) => ({ pid: p.pid, team: p.team }));
	const STEP = 1000 / 60;
	const at = (pid: number, t: number) =>
		shownAt(tl, pid, t)
			? evalPlayer(tl, pid, t)
			: benchStates(
					{ tl, roster, now: t, moment: { t } },
					new Set(
						roster.filter((p) => shownAt(tl, p.pid, t)).map((p) => p.pid),
					),
				).find((b) => b.st.pid === pid)?.st;
	let looked = 0;
	for (const ci of (tl.checkIns ?? []).slice(0, 16)) {
		// All the way from his chair to a second after he is on.
		for (let t = ci.t0 + 1; t < ci.t1 + 1000; t += STEP) {
			const a = at(ci.pid, t);
			const b = at(ci.pid, t + STEP);
			if (!a || !b) {
				continue;
			}
			looked += 1;
			// (15 feet a second; 600 degrees a second - on the floor already, the
			// play asking him to come round quick, twice that.)
			assert.isBelow(
				Math.hypot(b.x - a.x, b.y - a.y),
				0.3,
				`${ci.pid} at ${t}`,
			);
			assert.isBelow(
				Math.abs(wrapAngle(b.yaw - a.yaw)),
				t < ci.t1 ? 0.18 : 0.35,
				`${ci.pid} turned at ${t}, ${t - ci.t1} on`,
			);
		}
	}
	assert.isAbove(looked, 1000);
}, 60_000);

test("the warm-up top comes off once a man has played, or at the table", () => {
	const { tl, players } = compileStepped("check-a", 150);
	let fresh = 0;
	for (const p of players) {
		const tr = tl.tracks.get(p.pid)!;
		const firstOn = tr.shown.find(([, on]) => on)?.[0];
		if (firstOn === undefined) {
			assert.isTrue(inWarmup(tl, p.pid, tl.end));
			continue;
		}
		assert.isFalse(inWarmup(tl, p.pid, firstOn + 1));
		assert.isFalse(inWarmup(tl, p.pid, tl.end));
		if (firstOn > 1000) {
			fresh += 1;
			assert.isTrue(inWarmup(tl, p.pid, firstOn - 30_000));
			const ci = tl.checkIns?.find(
				(c) => c.t1 <= firstOn + 200 && c.pid === p.pid,
			);
			if (ci) {
				assert.isTrue(inWarmup(tl, p.pid, ci.strip));
				assert.isFalse(inWarmup(tl, p.pid, ci.strip + STRIP_MS));
			}
		}
	}
	assert.isAbove(fresh, 0);
}, 60_000);

test("the scorer's table is staffed, sitting behind it", () => {
	const { tl } = compileStepped("check-a", 40);
	const crew = crewFor(gidOf("check-a"), undefined, undefined);
	const table = crew.filter((m) => m.role === "table");
	assert.isAtLeast(table.length, 3);
	for (const t of [5000, 60_000, tl.end - 1000]) {
		const states = crewAt(tl, t, crew).states.filter((s) =>
			table.some((m) => m.pid === s.pid),
		);
		assert.strictEqual(states.length, table.length);
		for (const s of states) {
			assert.strictEqual(s.anim, "sit");
			// Behind the table (its back edge is 7.2 feet off the floor).
			assert.isBelow(s.y, -7.2);
			// Facing the floor.
			assert.isAbove(Math.sin(s.yaw), 0.6);
		}
	}
}, 60_000);
