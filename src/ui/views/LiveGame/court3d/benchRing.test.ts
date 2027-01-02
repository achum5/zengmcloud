import { assert, describe, test } from "vitest";
import { BENCH_SAT } from "./benchLife.ts";
import { chairsFor } from "./benchChairs.ts";
import { chairsOf, ringPlan } from "./benchRing.ts";
import { evalPlayer, shownAt, whereIs } from "./evaluate.ts";
import { benchStates } from "./scene.ts";
import {
	fakeGame,
	inParts,
	playedCourt,
	playedGame,
	stepped,
} from "./testGame.ts";

// THE BENCH OVER A BREAK (see benchRing.ts): up, chairs carried out for the
// five, hands slapped with them as they come in, round them listening - and
// back in their chairs after.

const NOBODY: ReadonlySet<number> = new Set();

describe("the bench over a break", () => {
	const { events, players } = playedGame("bench ring", 90, undefined, 13);
	const tl = playedCourt({ events, players, gid: 5 });
	const roster = players.map((p) => ({ pid: p.pid, team: p.team }));
	const chairs = chairsFor(tl, roster, NOBODY);
	const frame = (t: number) => ({ tl, roster, now: t, moment: { t } });
	const huddles = (tl.huddles ?? []).filter((h) => h.t0 > h.called);
	const at = (t: number) => {
		const on = new Set(
			roster.filter((p) => shownAt(tl, p.pid, t)).map((p) => p.pid),
		);
		return new Map(benchStates(frame(t), on).map((b) => [b.st.pid, b.st]));
	};

	test("a chair is where each of the five sits, before he sits", () => {
		assert.isAtLeast(huddles.length, 4);
		// (The one in a hundred carried out round somebody in the way of it.)
		let late = 0;
		let seats = 0;
		for (const h of huddles) {
			for (const s of h.seats) {
				seats++;
				const down = tl.tracks
					.get(s.pid)!
					.acts.find((a) => a.anim === "chairDown" && a.t0 >= h.called)!;
				const out = chairsOf(frame(down.t0 + 420), h, chairs, down.t0 + 420);
				const near = Math.min(
					...out.map((c) => Math.hypot(c.x - s.at.x, c.y - s.at.y) + c.z),
				);
				if (near > 0.3) {
					late++;
				}
			}
			assert.strictEqual(
				chairsOf(frame(h.t1 + 11_900), h, chairs, h.t1 + 11_900).length,
				0,
			);
		}
		assert.isAtMost(late, Math.ceil(seats / 100));
	});

	test("nobody walks through anybody, nor jumps", () => {
		let closest = Infinity;
		let where = "";
		let brushes = 0;
		for (const h of huddles) {
			const ring = ringPlan(frame(h.called), h, chairs);
			let prev: ReturnType<typeof at> | undefined;
			for (let t = h.called; t < h.t1 + 12_500; t += 50) {
				const now = at(t);
				for (const m of ring.men.values()) {
					const A = now.get(m.pid);
					if (!A) {
						continue;
					}
					const B = prev?.get(m.pid);
					if (B) {
						const d = Math.hypot(A.x - B.x, A.y - B.y);
						assert.isBelow(d, 0.75, `${m.pid} ${t} ${B.anim} ${A.anim}`);
					}
					const others = [
						...[...now.values()].filter((o) => o.team === h.team),
						...[...tl.tracks.keys()]
							.filter((pid) => shownAt(tl, pid, t))
							.map((pid) => ({ pid, ...whereIs(tl, pid, t) })),
					];
					for (const o of others) {
						const d = Math.hypot(A.x - o.x, A.y - o.y);
						if (o.pid !== m.pid && ring.men.has(o.pid) && d < closest) {
							closest = d;
							where = `${m.pid} ${A.anim} ${A.x.toFixed(1)},${A.y.toFixed(1)} ${o.pid} ${ring.men.has(o.pid) ? now.get(o.pid)?.anim : h.seats.some((s) => s.pid === o.pid) ? "five" : "other"} at ${t - h.called} of ${h.t1 - h.called}`;
						}
						brushes += o.pid !== m.pid && d < 1 ? 1 : 0;
					}
				}
				prev = now;
			}
			const after = at(h.t1 + 12_400);
			for (const m of ring.men.values()) {
				const st = after.get(m.pid);
				if (
					st &&
					!tl.checkIns?.some(
						(c) => c.pid === m.pid && c.t0 < h.t1 + 14_000 && c.t1 > h.t1,
					)
				) {
					assert.isTrue(BENCH_SAT.has(st.anim), `${m.pid} ${st.anim}`);
				}
			}
		}
		// (A shoulder brushed on the way by, now and then, in twenty breaks: so
		// many moments of it, of 20 a second.)
		assert.isAbove(closest, 0.5, where);
		assert.isBelow(brushes / huddles.length, 4);
	}, 120_000);

	test("the five have hands to slap on their way in", () => {
		let slaps = 0;
		let men = 0;
		for (const h of huddles) {
			const ring = ringPlan(frame(h.called), h, chairs);
			const s = ring.hands.filter((x) => x.kind === "slap");
			slaps += s.length;
			men += new Set(s.map((x) => x.b)).size;
			for (const x of s) {
				const A = at(x.t).get(x.a)!;
				const B = evalPlayer(tl, x.b, x.t);
				assert.isBelow(Math.hypot(A.x - B.x, A.y - B.y), 4.2);
			}
		}
		assert.isAtLeast(men / huddles.length, 1);
		assert.isAtLeast(slaps, 10);
	});
});

// As every device has a game, in parts: the end of a period has its five sat
// there still as it ends, and nobody of the bench is off back to his chair
// before the break is over - which had all of them walking back through each
// other as soon as they were there. And a man subbed out just as a break is
// called is at his own chair before he is anywhere else.
test("in parts: round the five till the break is over, nobody inside anybody", () => {
	const { events, players } = fakeGame("b 17", 70, undefined, 17);
	const tl = inParts({ events, players, gid: 7, step: stepped });
	const roster = players.map((p) => ({ pid: p.pid, team: p.team }));
	const chairs = chairsFor(tl, roster, NOBODY);
	let stays = 0;
	let apart = Infinity;
	let where = "";
	for (const h of tl.huddles ?? []) {
		const at = { tl, roster, now: h.called, moment: { t: h.called } };
		const ring = ringPlan(at, h, chairs);
		const up = h.seats.some(({ pid }) =>
			tl.tracks
				.get(pid)!
				.acts.some(
					(a) => a.anim === "chairUp" && a.t0 > h.called && a.t1 <= h.t1 + 100,
				),
		);
		stays += up ? 0 : 1;
		for (const m of ring.men.values()) {
			if (Number.isFinite(m.to)) {
				assert.isAbove(m.to, h.t1 - 4500, `${m.pid} in ${h.called}`);
			}
		}
		for (let t = h.called; t < h.t1 + 12_000; t += 200) {
			const on = new Set(
				roster.filter((p) => shownAt(tl, p.pid, t)).map((p) => p.pid),
			);
			const men = benchStates({ tl, roster, now: t, moment: { t } }, on)
				.map((b) => b.st)
				.filter((st) => st.team === h.team && ring.men.has(st.pid));
			for (const [i, A] of men.entries()) {
				for (const B of men.slice(i + 1)) {
					const d = Math.hypot(A.x - B.x, A.y - B.y);
					if (d < apart) {
						apart = d;
						where = `${A.pid} ${B.pid} at ${t - h.called} of ${h.t1 - h.called}`;
					}
				}
			}
		}
	}
	assert.isAbove(stays, 0);
	assert.isAbove(apart, 0.85, where);
	for (const sd of tl.sitDowns ?? []) {
		const was = evalPlayer(tl, sd.pid, sd.t - 1);
		const st = benchStates(
			{ tl, roster, now: sd.t, moment: { t: sd.t + 300 } },
			NOBODY as Set<number>,
		).find((b) => b.st.pid === sd.pid)!.st;
		assert.isBelow(Math.hypot(was.x - st.x, was.y - st.y), 0.6, `${sd.pid}`);
	}
}, 240_000);
