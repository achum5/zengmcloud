import { assert, describe, test } from "vitest";
import { boardBall } from "./board.ts";
import { compileCourt } from "./director.ts";
import {
	ACROSS_MOST,
	fightOver,
	type Hand,
	handsFor,
	LEG_LEAST,
	looseTo,
	meetsAt,
	STAND_LOW,
	standing,
	TAP,
} from "./fight.ts";
import { fakeGame, gidOf } from "./testGame.ts";

const GRAVITY = 32.2;

describe("3D game: misses fought for", () => {
	test("the farther out he is, the farther he lets it come down", () => {
		const share = (his: number, most: number) => {
			let n = 0;
			for (let k = 0; k < 1000; k++) {
				n += (meetsAt(his, (k + 0.5) / 1000, 7, 0.5) ?? 0) <= most ? 1 : 0;
			}
			return n / 1000;
		};
		for (const most of [0, 5.8, 7]) {
			let last = 0;
			for (const his of [0, 5, 8, 12, 18, 30]) {
				const is = share(his, most);
				assert(is >= last, `${his} ft, under ${most}: ${is} after ${last}`);
				last = is;
			}
		}
		assert.closeTo(share(22, 0), 0.49, 0.02);
		assert.closeTo(share(3, Infinity), 1, 1e-9);
		assert.isBelow(share(3, 7), 0.2);
	});

	test("one coming down past the top of a jump is caught standing, at a height those hands are at", () => {
		assert.isUndefined(standing(STAND_LOW - 0.1));
		assert.isUndefined(standing(9));
		for (let z = STAND_LOW; z < handsFor("board").u + 0.2; z += 0.1) {
			const how = standing(z);
			assert(how, `${z} ft up`);
			assert.isAtMost(Math.abs(handsFor(how).u - z), 1, `${how} at ${z} ft`);
		}
	});

	test("about as many as NBA ones, off as many different hands, for as long", () => {
		const n = 20_000;
		const who: Record<Hand, number[]> = { self: [], mate: [], other: [] };
		for (let k = 0; k < n; k++) {
			const f = fightOver(k % 97, 10_000 + k * 137, false);
			if (f) {
				who[f.whose].push(f.lasts);
			}
		}
		const all = Object.values(who).flat();
		// (NBA defenders': 0.27, and an eighth more for those that come to nothing.)
		assert.closeTo(all.length / n, 0.3, 0.02);
		// (One in four his own, but for those too far out from where it falls.)
		assert.closeTo(who.self.length / all.length, 0.22, 0.03);
		assert.closeTo(who.other.length / all.length, 0.35, 0.03);
		all.sort((a, b) => a - b);
		// (NBA: 0.2/0.3/0.5/0.9/1.3, the 10th to the 90th of a hundred, and a man
		// far out waits longer for it: LASTS_FAR.)
		assert.closeTo(all[Math.floor(all.length * 0.1)]!, 0.25, 0.08);
		assert.closeTo(all[Math.floor(all.length * 0.5)]!, 0.6, 0.08);
		assert.closeTo(all[Math.floor(all.length * 0.9)]!, 1.4, 0.2);
	});

	test("the farther out he is, the likelier a hand sends it to him", () => {
		const share = (his: number, own: boolean) => {
			let n = 0;
			for (let k = 0; k < 4000; k++) {
				n += fightOver(k % 97, 10_000 + k * 137, own, his) ? 1 : 0;
			}
			return n / 4000;
		};
		for (const own of [false, true]) {
			assert.isBelow(share(3, own), 0.16);
			assert.isAbove(share(16, own), share(7, own) + 0.08);
		}
		assert.isAbove(share(22, true), 0.5);
		assert.isAbove(share(22, true), share(22, false) + 0.08);
	});

	test("off a hand, it goes as a tapped ball does: under gravity, no faster than a hand knocks one, to where he can be", () => {
		const at = { x: 80, y: 27, z: 8.6 };
		// (Whoever knocked it, up under it on the side away from the rim: the
		// men it goes to behind him.)
		const by = { spot: { x: 79.4, y: 27 }, peak: 2 };
		let seen = 0;
		let past = 0;
		for (let s = LEG_LEAST; s <= 1.5; s += 0.05) {
			for (const P of [
				{ x: 78, y: 28 },
				{ x: 74, y: 22 },
				{ x: 66, y: 30 },
			]) {
				const to = looseTo(at, s, P, TAP, by);
				if (!to) {
					continue;
				}
				seen += 1;
				// (There in time, at a man's pace.)
				assert.isAtMost(
					Math.hypot(to.spot.x - P.x, to.spot.y - P.y) / s,
					6.5 + 1e-6,
				);
				const over = to.hop ? to.hop.s : s;
				const end = to.hop ? to.hop.F : to.C;
				assert.isAtMost(
					Math.hypot(end.x - at.x, end.y - at.y) / over,
					ACROSS_MOST + 1e-6,
				);
				const vz = (end.z - at.z) / over + (GRAVITY * over) / 2;
				assert.isTrue(vz >= -9 - 1e-6 && vz <= 13 + 1e-6, `${vz}`);
				// (By his head as he comes down, not through it.)
				let near = Infinity;
				for (let u = 0.03; u < over; u += 0.03) {
					const fell = (GRAVITY * u * u) / 2;
					near = Math.min(
						near,
						Math.hypot(
							at.x + ((end.x - at.x) * u) / over - by.spot.x,
							at.y + ((end.y - at.y) * u) / over - by.spot.y,
							at.z + vz * u - fell - Math.max(0, by.peak - fell) - 5.45,
						),
					);
				}
				past += near >= 0.8 ? 1 : 0;
			}
		}
		assert.isAtLeast(seen, 40);
		assert.isAtLeast(past / seen, 0.75);
	});

	// (A man of the shooter's side 18 ft out or farther, 1.5 s: the ball goes 19
	// ft to him at the median and he is a foot farther out than he was.)
	test("off a hand, it goes to him, not he to it", () => {
		const at = { x: 8, y: 25, z: 9.5 };
		const by = { spot: { x: 7, y: 25 }, peak: 1 };
		for (const d of [10, 14, 18, 22]) {
			const P = { x: at.x + d, y: 27 };
			for (const across of [4, 10.5, 19]) {
				const to = looseTo(at, 1.4, P, { up: 2.5, across }, by);
				assert(to);
				const comes = Math.hypot(to.spot.x - P.x, to.spot.y - P.y);
				assert(comes < 5, `${d} ft off, ${across} ft/s: ${comes}`);
			}
		}
	});

	test("the man the game gives the rebound to has it off the last of the hands on it", () => {
		const seed = "fight";
		const { events, players } = fakeGame(seed, 150);
		const tl = compileCourt({ events, players, gid: gidOf(seed) });
		let fought = 0;
		let boards = 0;
		tl.ball.forEach((s, i) => {
			const shot = tl.ball[i - 1];
			if (s.kind !== "path" || shot?.kind !== "fly" || !("pid" in shot.from)) {
				return;
			}
			const team = tl.tracks.get(shot.from.pid)!.team;
			const b = boardBall(tl.ball, team, shot.t0, shot.from.pid);
			if (!b) {
				return;
			}
			boards += 1;
			if (b.fought === undefined) {
				return;
			}
			fought += 1;
			// (Somebody up with a hand at it as it is knocked loose.)
			const t = b.top - b.fought;
			assert.isTrue(
				[...tl.tracks.values()].some((tr) =>
					tr.acts.some(
						(a) =>
							(a.anim === "rebound" || a.anim === "board") &&
							a.jump !== undefined &&
							a.t0 + a.jump[0] * (a.t1 - a.t0) < t &&
							a.t0 + a.jump[1] * (a.t1 - a.t0) > t,
					),
				),
				`nobody up for it at ${Math.round(t)}`,
			);
		});
		assert.isAtLeast(boards, 15);
		assert.isAtLeast(fought, 2);
		assert.isAtMost(fought, boards * 0.4);
	}, 120_000);
});
