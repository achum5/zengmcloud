import { assert, describe, test } from "vitest";
import {
	bodyPoint,
	evalBall,
	evalPlayer,
	gripped,
	holdOf,
	onRim,
	poseOf,
	withBody,
	type PlayerState,
} from "./evaluate.ts";
import { BALL_R } from "./geometry.ts";
import { bodyOf, dribbleIn, skeleton } from "./poses.ts";
import { compileStepped, fakeGame, gidOf } from "./testGame.ts";
import { compileCourt, type CourtTimeline } from "./director.ts";

const body = bodyOf();

// The ball as it is drawn: in his picture, held the way his move holds it,
// while he holds it (see sculpt.ts) - on its own, where it is, otherwise.
const drawn = (tl: CourtTimeline, t: number) => {
	const b = evalBall(tl, t, () => body);
	if (b.holder === undefined) {
		return { at: b, holder: undefined };
	}
	const st = withBody(evalPlayer(tl, b.holder, t), body);
	return {
		at: st.holding ? bodyPoint(st, holdOf(st, body, poseOf(st)).ball) : b,
		holder: b.holder,
	};
};

// His hands as they are drawn (see sculpt.ts): the middle of each palm.
const palms = (st0: PlayerState) => {
	const st = withBody(st0, body);
	const q = poseOf(st);
	const held =
		st.holding || st.grip !== undefined ? holdOf(st, body, q) : undefined;
	const sk = held
		? gripped(held.sk, st, body, q)
		: onRim(skeleton(body, q), st, body);
	return [sk.armR, sk.armL].map((arm) => {
		const tip = arm.tip ?? arm.end;
		return bodyPoint(st, {
			f: (arm.end.f + tip.f) / 2,
			s: (arm.end.s + tip.s) / 2,
			u: (arm.end.u + tip.u) / 2,
		});
	});
};

const gap = (a: { x: number; y: number; z: number }, b: typeof a) =>
	Math.hypot(a.x - b.x, a.y - b.y, a.z - b.z);

describe("the ball in his hands", () => {
	test("an in-and-out works the ball in only in the hand that sells it", () => {
		// (Taken across into the other hand in the middle of one - away from
		// a man reaching for it - that hand bounces it beside him.)
		for (const [anim, sells, other] of [
			["dribbleInOutR", "R", "L"],
			["dribbleInOutBigL", "L", "R"],
		] as const) {
			assert.isAbove(dribbleIn(anim, 0.5, sells), 0);
			assert.isAbove(dribbleIn(anim, 0.5), 0);
			assert.equal(dribbleIn(anim, 0.5, other), 0);
		}
	});

	test("the dribbling hand and ball keep their height across crossover boundaries", () => {
		const tl = compileCourt({
			...fakeGame("hands", 70),
			gid: gidOf("hands"),
			step: true,
			possession: true,
		});
		let checked = 0;
		for (const [i, seg] of tl.ball.entries()) {
			const prev = tl.ball[i - 1];
			if (
				seg.kind !== "hold" ||
				prev?.kind !== "hold" ||
				seg.pid !== prev.pid ||
				seg.style === prev.style ||
				seg.style === "hold" ||
				prev.style === "hold"
			) {
				continue;
			}
			const before = drawn(tl, seg.t0 - 0.1).at;
			const after = drawn(tl, seg.t0 + 0.1).at;
			for (const t of [seg.t0 - 0.1, seg.t0 + 0.1]) {
				assert.closeTo(evalPlayer(tl, seg.pid, t).lift ?? 0, 0, 1e-5);
			}
			// Include pose blending and leg clearance in the drawn-ball check.
			assert.isBelow(gap(before, after), 1 / 12);
			checked++;
		}
		assert.isAbove(checked, 50);
	}, 900_000);

	test("the ball stays in place as a shot fake gives way to another hold", () => {
		let transitions = 0;
		// (Two games: one this short may not have one in it.)
		for (const tl of ["b", "c"].map((seed) => compileStepped(seed, 90).tl)) {
			for (const [i, seg] of tl.ball.entries()) {
				if (seg.kind !== "hold" || seg.style !== "hold") {
					continue;
				}
				// (However many pieces he holds it for: as his fake ends, or the
				// one gives way to the next.)
				const at = [
					seg.t0,
					...(tl.tracks.get(seg.pid)?.acts ?? [])
						.filter((a) => a.anim === "shotFake")
						.map((a) => a.t1),
				];
				const end = tl.ball[i + 1]?.t0 ?? tl.end;
				for (const t of at) {
					const before = drawn(tl, t - 0.01);
					const after = drawn(tl, t + 0.01);
					if (
						t >= seg.t0 &&
						t < end - 0.01 &&
						before.holder === seg.pid &&
						after.holder === seg.pid &&
						evalPlayer(tl, seg.pid, t - 0.01).anim === "shotFake"
					) {
						assert.isBelow(gap(before.at, after.at), 0.01);
						transitions++;
					}
				}
			}
		}
		assert.isAbove(transitions, 0);
	}, 900_000);

	test("a loose ball drops from the hand the pass reached", () => {
		// (Not every game has one: the first that does.)
		let contacts = 0;
		for (const game of ["b", "c", "d", "e", "f", "g"]) {
			if (contacts > 0) {
				break;
			}
			const { tl } = compileStepped(game, 50);
			for (const [i, seg] of tl.ball.entries()) {
				const prev = tl.ball[i - 1];
				if (
					seg.kind === "bounce" &&
					prev?.kind === "fly" &&
					"pid" in prev.to &&
					prev.t1 === seg.t0
				) {
					const before = evalBall(tl, seg.t0 - 0.01, () => body);
					const after = evalBall(tl, seg.t0 + 0.01, () => body);
					assert.isBelow(gap(before, after), 0.01);
					contacts++;
				}
			}
		}
		assert.isAbove(contacts, 0);
	}, 900_000);

	// Taken into his hands - up off his dribble, off the floor - it comes up
	// into them, not into his picture at his chest in a frame: the ball as
	// drawn never jumps from one frame to the next while one man has it.
	test("never jumps into his hands", () => {
		// (Two a game at the most - and any one game may have none or four of
		// them, so over three.)
		const GAMES = ["hands", "a", "b"];
		const snaps: string[] = [];
		for (const game of GAMES) {
			const { tl } = compileStepped(game, 70);
			const fast = (t: number) =>
				tl.fast.some(([a, b]) => t >= a - 80 && t < b + 80);
			const DT = 16;
			const end = Math.min(tl.end, 600_000);
			let a = drawn(tl, 0);
			let b = drawn(tl, DT);
			let c = drawn(tl, 2 * DT);
			for (let t = 3 * DT; t < end; t += DT) {
				const d = drawn(tl, t);
				const one =
					b.holder !== undefined &&
					a.holder === b.holder &&
					b.holder === c.holder &&
					c.holder === d.holder;
				if (one && !fast(t)) {
					const s0 = gap(a.at, b.at);
					const s1 = gap(b.at, c.at);
					const s2 = gap(c.at, d.at);
					// (Far more in the one frame than in those either side.)
					if (s1 > 0.35 && s1 > 2.5 * Math.max(s0, s2, 0.05)) {
						snaps.push(`${game} ${t - DT} ${b.holder} ${s1.toFixed(2)}`);
					}
				}
				a = b;
				b = c;
				c = d;
			}
		}
		assert.isAtMost(snaps.length, 2 * GAMES.length, snaps.join(", "));
	}, 900_000);

	// Only his legs changing part way through a pass - into another
	// stride, or a step aside - his arms go on with the throw: a stride
	// changed a tenth of a second or more before it goes, they are where the
	// pass has them as it goes (not held back where they were as his stride
	// changed, a foot or two behind). And never there in a jump: no hand of
	// his goes more than a foot and a half between one frame and the next
	// as it goes - nor as the ball goes out of his dribble and away, his
	// hands eased on from it as out of any move.
	test("a change of stride during a pass does not hold the throwing arm back", () => {
		const tl = compileCourt({
			...fakeGame("hands", 70),
			gid: gidOf("hands"),
			step: true,
			possession: true,
		});
		let checked = 0;
		let frames = 0;
		for (const seg of tl.ball) {
			if (seg.kind !== "fly" || !("pid" in seg.from)) {
				continue;
			}
			const pid = seg.from.pid;
			const st = evalPlayer(tl, pid, seg.t0 - 0.1);
			if (!st.anim.startsWith("pass")) {
				continue;
			}
			let last: ReturnType<typeof palms> | undefined;
			for (let t = seg.t0 - 100; t < seg.t0 + 100; t += 1000 / 60) {
				const now = palms(evalPlayer(tl, pid, t));
				if (last) {
					for (const i of [0, 1]) {
						assert.isBelow(gap(now[i]!, last[i]!), 1.5);
					}
					frames++;
				}
				last = now;
			}
			const f = st.from;
			if (
				f?.anim !== st.anim ||
				(f.dribble === undefined) !== (st.dribble === undefined)
			) {
				continue;
			}
			// (Changed this long before it goes: the same change found then - the
			// move broken off gone on a little way, slowing: see goesOn.)
			const then = evalPlayer(tl, pid, seg.t0 - 100.1).from;
			if (then?.anim !== f.anim || Math.abs(then.phase - f.phase) > 0.2) {
				continue;
			}
			// (All the way there - or, a long way for them to go, as far as they
			// would have been with no change at all: see evaluate.ts PASS_LATE.)
			assert.isBelow(f.arms ?? f.w, 0.27);
			checked++;
		}
		assert.isAbove(checked, 0);
		assert.isAbove(frames, 0);
	}, 900_000);

	// A pass goes out of his hands - not up off the floor out of a bounce
	// of his dribble, as if it had passed itself.
	test("a pass leaves from the hands", () => {
		const { tl } = compileStepped("hands", 70);
		let passes = 0;
		const bad: string[] = [];
		const thrown: string[] = [];
		for (const s of tl.ball) {
			// (A pass: to a man of his own. Picked off or stripped, it goes
			// from wherever it was.)
			if (
				s.kind !== "fly" ||
				!("pid" in s.from) ||
				!("pid" in s.to) ||
				tl.tracks.get(s.from.pid)?.team !== tl.tracks.get(s.to.pid)?.team
			) {
				continue;
			}
			passes += 1;
			const { pid } = s.from;
			const t = s.t0 + 1;
			const ball = evalBall(tl, t, () => body);
			const off =
				Math.min(...palms(evalPlayer(tl, pid, t)).map((p) => gap(p, ball))) -
				BALL_R;
			if (off > 0.3) {
				bad.push(`${Math.round(s.t0)} ${pid} ${off.toFixed(2)}`);
			}
			// (And his hand goes on from where it let it go: one of his hands a
			// third of a foot over the moment the ball was gone, on every pass out
			// of one hand - one in ten.)
			const [was, now, next] = [-1, 1, 3].map((ms) =>
				palms(evalPlayer(tl, pid, s.t0 + ms)),
			);
			const jump = Math.max(
				...[0, 1].map(
					(k) => gap(was![k]!, now![k]!) - gap(now![k]!, next![k]!),
				),
			);
			if (jump > 0.15) {
				thrown.push(`${Math.round(s.t0)} ${pid} ${jump.toFixed(2)}`);
			}
		}
		// (Not counting an official's: the ball in to the man who takes it
		// out after a timeout.)
		assert.isAbove(passes, 90);
		assert.isAtMost(bad.length, 1, bad.join(", "));
		assert.isAtMost(thrown.length, 1, thrown.join(", "));
	}, 900_000);
});
