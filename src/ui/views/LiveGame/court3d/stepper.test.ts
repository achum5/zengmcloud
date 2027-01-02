import { assert, describe, test } from "vitest";
import { evalPlayer, floorSpotOf, weightSpotOf } from "./evaluate.ts";
import { fastAt } from "./pictureSpeed.ts";
import { rimX } from "./geometry.ts";
import { compileCourt } from "./director.ts";
import { follow, meetAtJoins, toMoves, wantFrom } from "./stepper.ts";
import { fakeGame, gidOf } from "./testGame.ts";

describe("3D: a man stepped", () => {
	test("a cut is run to the corner, planted and gone - not rounded off", () => {
		// (15 feet a second up the floor, then across it.)
		const want = (t: number) =>
			t < 2000
				? { x: 10 + (15 * t) / 1000, y: 10 }
				: { x: 40, y: 10 + (15 * (t - 2000)) / 1000 };
		const none = {
			hit: () => false,
			next: () => Infinity,
			last: () => -Infinity,
		};
		const s = follow(wantFrom(want), 0, 4000, none);
		let near = Infinity;
		let least = Infinity;
		for (const q of s) {
			if (q.t > 1500 && q.t < 2500) {
				near = Math.min(near, Math.hypot(q.x - 40, q.y - 10));
				least = Math.min(least, Math.hypot(q.vx, q.vy));
			}
		}
		assert.isBelow(near, 1);
		assert.isBelow(least, 9);
		const end = s.at(-1)!;
		assert.isBelow(Math.abs(end.x - 40), 0.5);
		assert.isAbove(end.vy, 12);
	});

	test("a man sat an hour is laid out in one go, not from every step of it", () => {
		const s = Array.from({ length: 5000 }, (_, i) => ({
			t: i * 50,
			x: 40,
			y: 10,
			vx: 0,
			vy: 0,
		}));
		let asked = 0;
		const pinned = {
			hit: () => {
				asked += 1;
				return false;
			},
			next: () => Infinity,
			last: () => -Infinity,
		};
		toMoves(s, () => undefined, pinned, true);
		assert.isBelow(asked, 3 * s.length);
	});

	// (A part's play has him under the other rim as the next takes over, forty
	// feet and more from where he is: he was there over the last two and a half
	// seconds, at 34 to 48 ft/s - 2026-12-25.)
	test("a man far from where the next part takes him over sets off in time", () => {
		const at = 20_000;
		for (const [far, from] of [
			[45, 8000],
			[25, 8000],
			[25, 4000],
		] as const) {
			const spot = { x: 50, y: 25 };
			const tr: any = {
				pid: 1,
				team: 0,
				moves: [
					{ t0: 0, t1: 1, from: spot, to: spot, anim: "walk", v0: 0, v1: 0 },
				],
				acts: [],
				arms: [],
				faces: [],
				looks: [],
				shown: [[0, true]],
			};
			const want = { x: 50 - far, y: 25, vx: 0, vy: 0 };
			const to = {
				t: at,
				at: new Map([[1, want]]),
				hand: undefined,
				since: at - from,
			};
			meetAtJoins({ tracks: new Map([[1, tr]]), ball: [] } as any, { to });
			let top = 0;
			let was = floorSpotOf(tr, at - from - 100)!;
			for (let t = at - from; t <= at; t += 100) {
				const q = floorSpotOf(tr, t)!;
				top = Math.max(top, Math.hypot(q.x - was.x, q.y - was.y) * 10);
				was = q;
			}
			assert.isBelow(Math.hypot(was.x - want.x, was.y - want.y), 0.05);
			assert.isBelow(top, 15, `${far} ft in ${from} ms`);
		}
	});
});

// (Done on somebody, or at him.)
const ON_HIM = new Set([
	"contest",
	"boxOut",
	"screen",
	"bump",
	"hack",
	"fight",
	"reach",
	"poke",
]);

describe("3D: the ten stepped", () => {
	// (One game, laid out twice: as the director has it, and stepped.)
	const game = fakeGame("a", 60);
	const laid = compileCourt({ ...game, gid: gidOf("a") });
	const stepped = compileCourt({ ...game, gid: gidOf("a"), step: true });
	// (And two more, where one game has too few of a thing to judge by.)
	const three = [
		{ laid, stepped },
		...["b", "c"].map((seed) => {
			const more = { ...fakeGame(seed, 60), gid: gidOf(seed) };
			return {
				laid: compileCourt(more),
				stepped: compileCourt({ ...more, step: true }),
			};
		}),
	];

	test("the play is where and when it was: every act where the director has it", () => {
		let acts = 0;
		const errs: number[] = [];
		const clear: number[] = [];
		for (const { laid, stepped } of three) {
			for (const tr of laid.tracks.values()) {
				if (tr.pid < 0) {
					continue;
				}
				const st = stepped.tracks.get(tr.pid)!;
				for (const a of tr.acts) {
					const t = (a.t0 + a.t1) / 2;
					const A = weightSpotOf(tr, t);
					const B = weightSpotOf(st, t);
					if (!A || !B) {
						continue;
					}
					acts += 1;
					const err = Math.hypot(A.x - B.x, A.y - B.y);
					errs.push(err);
					if (!ON_HIM.has(a.anim)) {
						clear.push(err);
					}
				}
			}
		}
		assert.isAbove(acts, 1500);
		// (To a hair: the runs it is laid down as bend a little less than the
		// steps do - see KNOT_PINNED. Over twelve games .04, any one of them
		// .02 to .14.)
		clear.sort((x, y) => x - y);
		assert.isAbove(clear.length, 1000);
		assert.isBelow(clear[Math.floor(clear.length * 0.95)]!, 0.08);
		// (Up against a man - a contest, a box-out, a screen, a foul - he is
		// kept off that man where that man really is, after: a foot or so off,
		// now and then. Right at a foot over thirteen games, .96 to 1.01 with
		// the plays drawn otherwise; any three of them .8 to 1.1.)
		errs.sort((x, y) => x - y);
		assert.isBelow(errs[Math.floor(errs.length * 0.99)]!, 1.25);
		assert.deepEqual(
			stepped.beats.map((b) => [b.i, b.actionStart]),
			laid.beats.map((b) => [b.i, b.actionStart]),
		);
	});

	test("stepped, a man is never far off where the play wants him", () => {
		// (Off it while he takes a beat to react, and catches up: a step or
		// two at most - and the moves of his own it has him make on top of
		// it, round the arc, a crossover, his man's with him: a few feet.)
		const off: number[] = [];
		for (const tr of laid.tracks.values()) {
			if (tr.pid < 0) {
				continue;
			}
			const st = stepped.tracks.get(tr.pid)!;
			for (let t = 0; t < laid.end; t += 250) {
				const A = weightSpotOf(tr, t);
				const B = weightSpotOf(st, t);
				if (A && B) {
					off.push(Math.hypot(A.x - B.x, A.y - B.y));
				}
			}
		}
		off.sort((a, b) => a - b);
		assert.isAbove(off.length, 1000);
		assert.isBelow(off[Math.floor(off.length * 0.5)]!, 0.4);
		assert.isBelow(off[Math.floor(off.length * 0.99)]!, 4);
	});

	test("stepped, nobody gets going, turns or pulls up harder than a man can", () => {
		let hard = 0;
		let n = 0;
		for (const tr of stepped.tracks.values()) {
			if (tr.pid < 0) {
				continue;
			}
			for (let t = 0; t < stepped.end; t += 100) {
				if (fastAt(stepped, t) > 1.01) {
					continue;
				}
				const a = evalPlayer(stepped, tr.pid, t - 100);
				const b = evalPlayer(stepped, tr.pid, t);
				const c = evalPlayer(stepped, tr.pid, t + 100);
				if (
					!a.shown ||
					!b.shown ||
					!c.shown ||
					tr.acts.some((x) => x.t0 < t + 150 && x.t1 > t - 150)
				) {
					continue;
				}
				n += 1;
				// (Feet a second, a second.)
				const ax = (c.x - 2 * b.x + a.x) / 0.01;
				const ay = (c.y - 2 * b.y + a.y) / 0.01;
				if (Math.hypot(ax, ay) > 40) {
					hard += 1;
				}
			}
		}
		assert.isAbove(n, 1000);
		assert.isBelow(hard / n, 0.01);
	});

	test("the man with the ball works his man where he stands - and his man goes with him", () => {
		let probes = 0;
		let followed = 0;
		// (All three games: one alone has too few to tell.)
		for (const { laid, stepped } of three) {
			for (const tr of laid.tracks.values()) {
				if (tr.pid < 0) {
					continue;
				}
				const st = stepped.tracks.get(tr.pid)!;
				for (let t = 0; t < laid.end; t += 200) {
					const A = weightSpotOf(tr, t);
					const B = weightSpotOf(st, t);
					const A0 = weightSpotOf(tr, t - 300);
					const A1 = weightSpotOf(tr, t + 300);
					const ball = laid.ball.findLast((s) => s.t0 <= t);
					if (
						!A ||
						!B ||
						!A0 ||
						!A1 ||
						ball?.kind !== "hold" ||
						ball.pid !== tr.pid ||
						// (Where the play has him standing.)
						Math.hypot(A1.x - A0.x, A1.y - A0.y) > 0.3 ||
						Math.hypot(B.x - A.x, B.y - A.y) < 0.8
					) {
						continue;
					}
					// Off where the play had him, working his man: the nearest of
					// theirs off where the play had him the same way, a beat on.
					probes += 1;
					const dx = B.x - A.x;
					const dy = B.y - A.y;
					let near: number | undefined;
					let nd = 7;
					for (const o of laid.tracks.values()) {
						if (o.pid < 0 || o.team === tr.team) {
							continue;
						}
						const Q = weightSpotOf(o, t);
						if (Q && Math.hypot(Q.x - A.x, Q.y - A.y) < nd) {
							nd = Math.hypot(Q.x - A.x, Q.y - A.y);
							near = o.pid;
						}
					}
					if (near === undefined) {
						continue;
					}
					const C = weightSpotOf(laid.tracks.get(near)!, t + 300);
					const D = weightSpotOf(stepped.tracks.get(near)!, t + 300);
					if (
						C &&
						D &&
						((D.x - C.x) * dx + (D.y - C.y) * dy) / Math.hypot(dx, dy) > 0.3
					) {
						followed += 1;
					}
				}
			}
		}
		assert.isAbove(probes, 30);
		assert.isAbove(followed / probes, 0.5);
	});

	test("on defense a man goes a beat after his man - not with him, nor ahead of him", () => {
		// (How well his going matches his man's, a given time after.)
		// (How his going changes, a tenth of a second either side.)
		const vel = (pid: number, t: number) => {
			const a = evalPlayer(stepped, pid, t - 150);
			const b = evalPlayer(stepped, pid, t - 50);
			const c = evalPlayer(stepped, pid, t + 50);
			const d = evalPlayer(stepped, pid, t + 150);
			return {
				x: (d.x - c.x - (b.x - a.x)) * 10,
				y: (d.y - c.y - (b.y - a.y)) * 10,
			};
		};
		const LAGS = [-200, -100, 0, 50, 100, 150, 200, 250, 300, 400, 500];
		const sums = LAGS.map(() => 0);
		let n = 0;
		for (let t = 1000; t < stepped.end - 1000; t += 100) {
			if (fastAt(stepped, t) > 1.01) {
				continue;
			}
			const ball = stepped.ball.findLast((s) => s.t0 <= t);
			const holder =
				ball?.kind === "hold" ? stepped.tracks.get(ball.pid) : undefined;
			if (!holder) {
				continue;
			}
			for (const o of stepped.tracks.values()) {
				if (o.pid < 0 || o.team !== holder.team) {
					continue;
				}
				const P = evalPlayer(stepped, o.pid, t);
				const vm = vel(o.pid, t);
				if (
					!P.shown ||
					Math.hypot(vm.x, vm.y) < 0.5 ||
					Math.hypot(P.x - rimX(o.team), P.y - 25) > 30
				) {
					continue;
				}
				let near: number | undefined;
				let nd = 6;
				for (const d of stepped.tracks.values()) {
					if (d.pid < 0 || d.team === o.team) {
						continue;
					}
					const Q = evalPlayer(stepped, d.pid, t);
					if (Q.shown && Math.hypot(Q.x - P.x, Q.y - P.y) < nd) {
						nd = Math.hypot(Q.x - P.x, Q.y - P.y);
						near = d.pid;
					}
				}
				if (near === undefined) {
					continue;
				}
				n += 1;
				LAGS.forEach((L, k) => {
					const vd = vel(near!, t + L);
					sums[k]! += vm.x * vd.x + vm.y * vd.y;
				});
			}
		}
		assert.isAbove(n, 200);
		const best = LAGS[sums.indexOf(Math.max(...sums))]!;
		assert.isAtLeast(best, 100);
		assert.isAtMost(best, 300);
	});

	test("off the ball, from one spot behind the line to another, a man goes round it - not across inside it", () => {
		const beyond = (team: number, p: { x: number; y: number }) => {
			const depth = team === 0 ? p.x : 94 - p.x;
			return depth < 14
				? Math.abs(p.y - 25) - 22
				: Math.hypot(depth - 5.25, p.y - 25) - 23.75;
		};
		let runs = 0;
		let round = 0;
		for (const { laid, stepped } of three) {
			for (const tr of laid.tracks.values()) {
				if (tr.pid < 0) {
					continue;
				}
				for (const m of tr.moves) {
					const mid = (m.t0 + m.t1) / 2;
					const A = floorSpotOf(tr, mid);
					const B = floorSpotOf(stepped.tracks.get(tr.pid)!, mid);
					const off = laid.poss.findLast((p) => p[0] <= mid)?.[1];
					const ball = laid.ball.findLast((s) => s.t0 <= mid);
					if (
						!A ||
						!B ||
						off !== tr.team ||
						(ball?.kind === "hold" && ball.pid === tr.pid) ||
						Math.hypot(m.to.x - m.from.x, m.to.y - m.from.y) < 6 ||
						beyond(tr.team, m.from) < 0 ||
						beyond(tr.team, m.to) < 0 ||
						beyond(tr.team, A) > -0.5 ||
						beyond(tr.team, A) < -3 ||
						tr.acts.some((x) => x.t0 < mid + 600 && x.t1 > mid - 600)
					) {
						continue;
					}
					runs += 1;
					// (On the line, more or less: see KNOT_TOL.)
					if (beyond(tr.team, B) > -0.3) {
						round += 1;
					}
				}
			}
		}
		assert.isAbove(runs, 10);
		assert.isAbove(round / runs, 0.7);
	});

	test("the help goes with the ball too: a man off the ball shifts the way the man with it works his man", () => {
		let n = 0;
		let went = 0;
		for (const tr of laid.tracks.values()) {
			if (tr.pid < 0) {
				continue;
			}
			const st = stepped.tracks.get(tr.pid)!;
			for (let t = 0; t < laid.end; t += 200) {
				const A = floorSpotOf(tr, t);
				const B = floorSpotOf(st, t);
				const A0 = floorSpotOf(tr, t - 300);
				const A1 = floorSpotOf(tr, t + 300);
				const ball = laid.ball.findLast((s) => s.t0 <= t);
				if (
					!A ||
					!B ||
					!A0 ||
					!A1 ||
					ball?.kind !== "hold" ||
					ball.pid !== tr.pid ||
					Math.hypot(A1.x - A0.x, A1.y - A0.y) > 0.3 ||
					Math.hypot(B.x - A.x, B.y - A.y) < 0.8
				) {
					continue;
				}
				const dx = (B.x - A.x) / Math.hypot(B.x - A.x, B.y - A.y);
				const dy = (B.y - A.y) / Math.hypot(B.x - A.x, B.y - A.y);
				// (Theirs 10 to 20 feet off him - the help, not his man.)
				for (const o of laid.tracks.values()) {
					const Q = o.pid >= 0 && o.team !== tr.team && floorSpotOf(o, t);
					if (!Q) {
						continue;
					}
					const g = Math.hypot(Q.x - A.x, Q.y - A.y);
					if (g < 10 || g > 20) {
						continue;
					}
					const C = floorSpotOf(o, t + 300);
					const D = floorSpotOf(stepped.tracks.get(o.pid)!, t + 300);
					if (!C || !D) {
						continue;
					}
					n += 1;
					if ((D.x - C.x) * dx + (D.y - C.y) * dy > 0.05) {
						went += 1;
					}
				}
			}
		}
		assert.isAbove(n, 20);
		assert.isAbove(went / n, 0.5);
	});

	test("going from one side of his line to the other, the man with the ball takes it across with him - and has it back for what comes next", () => {
		let n = 0;
		let goes = 0;
		let up = 0;
		let put = 0;
		for (const { laid, stepped } of three) {
			// The crossovers the stepping puts in: on the move, not the
			// director's - nor those keeping it away from a man of theirs (see
			// "the ball away from him", below).
			const had = new Set(laid.ball.map((s) => `${s.kind} ${s.t0}`));
			const crosses = stepped.ball.filter(
				(s) =>
					s.kind === "hold" &&
					s.style === "cross" &&
					!s.still &&
					!s.away &&
					!had.has(`${s.kind} ${s.t0}`),
			);
			put += crosses.length;
			// Each into the hand on the side he heads off to: off where the play
			// has him, more to that side of his way a beat on. (In at his man:
			// way out, bringing it up, he switches hands now and then whichever
			// way he goes - some of those too.)
			for (const c of crosses) {
				if (c.kind !== "hold") {
					continue;
				}
				const lt = laid.tracks.get(c.pid)!;
				const st = stepped.tracks.get(c.pid)!;
				const at = floorSpotOf(lt, c.t0);
				if (at && Math.hypot(at.x - rimX(lt.team), at.y - 25) >= 40) {
					up += 1;
					continue;
				}
				const A0 = floorSpotOf(lt, c.t0 - 150);
				const A1 = floorSpotOf(lt, c.t0 + 450);
				const B0 = floorSpotOf(st, c.t0 - 150);
				const B1 = floorSpotOf(st, c.t0 + 450);
				if (!A0 || !A1 || !B0 || !B1) {
					continue;
				}
				const L = Math.hypot(A1.x - A0.x, A1.y - A0.y);
				if (L < 0.5) {
					continue;
				}
				// (His left, going the way he goes - (fy, -fx), as bodyPoint has
				// it: the floor's y runs toward the camera.)
				const lx = (A1.y - A0.y) / L;
				const ly = -(A1.x - A0.x) / L;
				const off0 = (B0.x - A0.x) * lx + (B0.y - A0.y) * ly;
				const off1 = (B1.x - A1.x) * lx + (B1.y - A1.y) * ly;
				n += 1;
				// (Out of his right hand into his left: off to his left.)
				if ((c.hand === "R") === off1 > off0) {
					goes += 1;
				}
			}
		}
		assert.isAbove(put, 5);
		assert.isAbove(n, 5);
		assert.isAbove(goes / n, 0.8, `${goes}/${n}`);
		assert.isAbove(up, 0);
		// And whatever he does next with it - a pass, a shot, picked up - it
		// is in the hand it was always going to be in - all but the odd one (1
		// in 60 to 100 over twelve games).
		const handBefore = (ball: typeof laid.ball, t: number) => {
			const s = ball.findLast((x) => x.t0 < t);
			return s?.kind === "hold" && s.style === "dribble"
				? (s.hand ?? "R")
				: undefined;
		};
		let ends = 0;
		const other: number[] = [];
		for (const { laid, stepped } of three) {
			// (Picked up into both hands and passed on, it can come up from either
			// - from the one away from his man, say. Bounced to him too: off the
			// floor and on to the man.)
			const passedOn = (t: number) => {
				const k = stepped.ball.findIndex(
					(x) =>
						x.kind === "hold" && x.style === "hold" && Math.abs(x.t0 - t) < 1,
				);
				const n = stepped.ball[k + 1];
				const m = stepped.ball[k + 2];
				const to =
					n?.kind !== "fly"
						? undefined
						: "pid" in n.to
							? n.to
							: m?.kind === "fly" && !("pid" in m.from) && "pid" in m.to
								? m.to
								: undefined;
				return (
					k >= 0 &&
					n?.kind === "fly" &&
					"pid" in n.from &&
					to !== undefined &&
					to.pid !== n.from.pid
				);
			};
			// (Not picked up there after all: his man right up on him, he went
			// on dribbling, the ball away from him - see "the ball away from
			// him", below.)
			const keptOn = (t: number) => {
				const x = stepped.ball.findLast((y) => y.t0 <= t);
				return x?.kind === "hold" && x.style === "dribble";
			};
			// (Nor backing a man down: it is in the hand away from him, whichever
			// that is - see postGame.ts.)
			const postedUp = (t: number) =>
				[...stepped.tracks.values()].some((tr) =>
					tr.backs?.some((b) => t >= b.t0 && t <= b.t1),
				);
			laid.ball.forEach((s) => {
				if (
					postedUp(s.t0) ||
					(s.kind === "hold" && s.style !== "hold") ||
					(s.kind === "hold" && passedOn(s.t0)) ||
					(s.kind === "hold" && keptOn(s.t0))
				) {
					return;
				}
				const was = handBefore(laid.ball, s.t0);
				if (was === undefined) {
					return;
				}
				ends += 1;
				// (The same pick-up, or the same shot: the steps can have it less
				// than a frame sooner.)
				const same = stepped.ball.findLast((x) => x.t0 <= s.t0);
				const at =
					same?.kind === s.kind && s.t0 - same.t0 < 1000 / 60 ? same.t0 : s.t0;
				if (handBefore(stepped.ball, at) !== was) {
					other.push(s.t0);
				}
			});
		}
		assert.isAbove(ends, 20);
		// (3 in 100 of them over seven games; no more than twice that in three.)
		assert.isAtMost(other.length / ends, 0.06, other.join(", "));
	});

	// THE BALL AWAY FROM HIM: a man of theirs close in front, on the side he
	// has it, and he has it over in the other hand - through his legs with
	// the man tight on him, stood. (Not always: a shot after it goes up from
	// the hand it was to go up from.)
	test("the man with the ball keeps it away from the man on him", () => {
		const exposed = (tl: typeof laid) => {
			let n = 0;
			let on = 0;
			let k = 0;
			for (let t = 20_000; t < tl.end - 1000; t += 100) {
				if (fastAt(tl, t) > 1) {
					continue;
				}
				// (Not on its way across from one hand to the other: in neither
				// hand, then.)
				while (k + 1 < tl.ball.length && tl.ball[k + 1]!.t0 <= t) {
					k += 1;
				}
				const crossing = (pid: number) => {
					for (let j = k; j >= 0 && j > k - 12; j--) {
						const s = tl.ball[j]!;
						if (s.kind === "hold" && s.pid === pid) {
							return s.style === "cross";
						}
					}
					return false;
				};
				for (const tr of tl.tracks.values()) {
					const H = { ...evalPlayer(tl, tr.pid, t), ...weightSpotOf(tr, t) };
					if (
						!H.shown ||
						H.dribbleHand === undefined ||
						H.holding ||
						crossing(tr.pid)
					) {
						continue;
					}
					// (The way he faces: the way he is going, going; else the
					// rim.)
					const H1 = weightSpotOf(tr, t + 150) ?? H;
					const vx = (H1.x - H.x) / 0.15;
					const vy = (H1.y - H.y) / 0.15;
					const sp = Math.hypot(vx, vy);
					const L = Math.hypot(rimX(tr.team) - H.x, 25 - H.y) || 1;
					const fx = sp > 3 ? vx / sp : (rimX(tr.team) - H.x) / L;
					const fy = sp > 3 ? vy / sp : (25 - H.y) / L;
					let near: { d: number; lat: number } | undefined;
					for (const o of tl.tracks.values()) {
						if (o.pid < 0 || o.team === tr.team) {
							continue;
						}
						const D = { ...evalPlayer(tl, o.pid, t), ...weightSpotOf(o, t) };
						const dx = D.x - H.x;
						const dy = D.y - H.y;
						const d = Math.hypot(dx, dy);
						if (D.shown && d < 4 && dx * fx + dy * fy > 0) {
							// (Out to his left: above 0 - his left (fy, -fx), as
							// bodyPoint has it.)
							if (!near || d < near.d) {
								near = { d, lat: dx * fy - dy * fx };
							}
						}
					}
					if (!near || Math.abs(near.lat) < 0.4) {
						continue;
					}
					n += 1;
					if (near.lat > 0 === (H.dribbleHand === "L")) {
						on += 1;
					}
				}
			}
			return on / n;
		};
		const before = exposed(laid);
		const after = exposed(stepped);
		// (Played up on his ball hand, as a man on the ball is - so, laid out
		// with the ball where it was, mostly on his side.)
		assert.isBelow(after, before - 0.03, `${before} -> ${after}`);
		const away = stepped.ball.filter(
			(s) => s.kind === "hold" && s.style === "cross" && s.away,
		);
		assert.isAbove(away.length, 10);
		// (Through his legs only stood with the man tight on him: now and
		// then - once in a game or none, so over all three of them.)
		assert.isAbove(
			three
				.flatMap((g) => g.stepped.ball)
				.filter(
					(s) =>
						s.kind === "hold" &&
						s.style === "cross" &&
						s.away &&
						s.move !== "front",
				).length,
			0,
		);
	}, 600_000);
});
