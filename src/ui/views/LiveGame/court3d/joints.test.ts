import { assert, test } from "vitest";
import {
	evalPlayer,
	gripped,
	holdOf,
	onRim,
	poseOf,
	shownAt,
	withBody,
} from "./evaluate.ts";
import {
	bodyOf,
	footSlope,
	footUnder,
	JOINT_MOST,
	skeleton,
	type Limb,
	type V3,
} from "./poses.ts";
import { compileStepped, playedGame, gidOf, playedCourt } from "./testGame.ts";

// HIS JOINTS GO WHERE A MAN'S GO. Through whole games, every man on the
// floor, sampled: no foot down wrung round from where its leg points past
// what a hip and a knee turn; no bone of an arm or a leg drawn longer or
// shorter than it is - but for a cartoon's reach up over that big head,
// both bones of the arm the same way; no arm swung back behind him past
// what a shoulder does, no elbow folded past what an elbow does, no wrist
// bent past what a wrist does; no ankle, no toes past what they do.

const D = 180 / Math.PI;
const body = bodyOf();
const len = (a: V3, b: V3) => Math.hypot(a.f - b.f, a.s - b.s, a.u - b.u);

const FOOT_MOST = 50;
const SHOULDER_BACK = -75;
const ELBOW_MOST = 155;
const WRIST_MOST = 90;
// (A bone's length as drawn, to its own: within this much - and an arm up
// over his head, its two bones stretched together, by no more than this.)
const BONE = 0.015;
const REACH_MOST = 1.17;

test("his joints go where a man's go", () => {
	const bad: Record<string, string[]> = {};
	const note = (what: string, ex: string) => {
		const list = (bad[what] ??= []);
		if (list.length < 3) {
			list.push(ex);
		}
	};
	let samples = 0;
	for (const seed of ["joints-a", "joints-b"]) {
		const { tl, players } = compileStepped(seed, 45);
		for (let t = 0; t < tl.end; t += 137) {
			if (tl.fast.some(([a, b]) => t >= a && t < b)) {
				continue;
			}
			for (const p of players) {
				if (!shownAt(tl, p.pid, t)) {
					continue;
				}
				const st0 = evalPlayer(tl, p.pid, t);
				if (!st0.shown) {
					continue;
				}
				samples++;
				const st = withBody(st0, body);
				const q = poseOf(st);
				const at = `${seed} @${t} #${p.pid} ${st.anim}`;
				for (const [name, v] of [
					["foot", q.footN],
					["foot", q.footF],
				] as const) {
					if (Math.abs(v) > FOOT_MOST) {
						note(`${name} turned ${Math.round(v)}`, at);
					}
				}
				for (const v of [q.shN, q.shF]) {
					if (v < SHOULDER_BACK) {
						note("shoulder swung back past a shoulder's", `${at} ${v}`);
					}
				}
				for (const v of [q.elN, q.elF]) {
					if (v > ELBOW_MOST) {
						note("elbow folded past an elbow's", `${at} ${v}`);
					}
				}
				for (const v of [q.wrN, q.wrF]) {
					if (Math.abs(v) > WRIST_MOST) {
						note("wrist bent past a wrist's", `${at} ${v}`);
					}
				}
				const held =
					st.holding || st.grip !== undefined ? holdOf(st, body, q) : undefined;
				const sk = held
					? gripped(held.sk, st, body, q)
					: onRim(skeleton(body, q), st, body);
				const bones = (l: Limb, a: number, b: number, arm: boolean) => {
					const r1 = len(l.root, l.mid) / a;
					const r2 = len(l.mid, l.end) / b;
					if (arm && Math.abs(r1 - r2) <= BONE * 2 && r1 >= 1 - BONE) {
						if (r1 > REACH_MOST) {
							note("arm stretched past its reach", `${at} ${r1}`);
						}
						return;
					}
					for (const r of [r1, r2]) {
						if (Math.abs(r - 1) > BONE) {
							note(
								`${arm ? "arm" : "leg"} bone ${r > 1 ? "stretched" : "shrunk"}`,
								`${at} ${r.toFixed(3)}`,
							);
						}
					}
				};
				bones(sk.armR, body.upper, body.fore, true);
				bones(sk.armL, body.upper, body.fore, true);
				bones(sk.legR, body.thigh, body.shin, false);
				bones(sk.legL, body.thigh, body.shin, false);
				// (Nor an ankle past what an ankle does, however his foot is
				// planned: see JOINT_MOST. Under nought, folded up. His foot
				// itself, that is, down off the line to the end of his toes by
				// as much as they are bent up, and up off it by as much as that
				// slopes. Nor those past what toes do.)
				for (const { mid, end, tip, toes = 0 } of [
					sk.legR,
					sk.legL,
				] as Limb[]) {
					if (toes < 0 || toes * D > JOINT_MOST.toes + 0.1) {
						note("toes past what toes do", `${at} ${(toes * D).toFixed(0)}`);
					}
					const along =
						((end.f - mid.f) * (tip!.f - end.f) +
							(end.s - mid.s) * (tip!.s - end.s) +
							(end.u - mid.u) * (tip!.u - end.u)) /
						(len(mid, end) * len(end, tip!));
					const opens =
						(Math.asin(along) + footUnder(toes) - footSlope(body)) * D;
					if (opens > 61 || opens < -JOINT_MOST.ankleFolds - 1) {
						note("ankle past an ankle's", `${at} ${opens.toFixed(0)}`);
					}
				}
			}
		}
	}
	assert.isAbove(samples, 5000);
	assert.deepStrictEqual(bad, {});
}, 600_000);

// THE SAME FOR THE POSSESSION SIM'S MEN, whose legs reach for feet planned
// step by step (see reachFeet): easing a foot onto the plan or off it - up
// off the floor into a stride's own swing, down onto it, up into a jump - a
// leg is bent there, each bone its own length. (Before: the knee slid in a
// straight line from where his move's own leg had it to where the plan's
// did, the thigh and shin drawn up to a third short or long for a frame or
// four at every step.)
// And their trunks: his shoulders at the top of his chest, the ball in his
// hands or not, turned no further on his hips than a waist turns; and his
// chest never thrown over his hips and back as he leaves the floor off a run
// (it was, 25 ft a second and more, his way of running forgotten in the
// frame his feet were up).
test("easing onto planned feet, a leg's bones keep their length, and his trunk is a trunk", () => {
	const seed = "joints-feet";
	const { events, players: plain } = playedGame(seed, 30);
	// (Each with ratings, so each steps his own way - see possession/gait.ts.)
	const players = plain.map((p, i) => {
		const big = ["PG", "SG", "SF", "PF", "C"].indexOf(p.pos ?? "SF") / 4;
		return {
			...p,
			ratings: {
				hgt: 20 + 65 * big,
				spd: 80 - 40 * big + (i % 3) * 5,
				jmp: 70 - 30 * big,
				stre: 40 + 35 * big,
				diq: 45 + (i % 4) * 8,
				oiq: 45 + (i % 5) * 6,
			},
		};
	});
	const tl = playedCourt({
		events,
		players,
		gid: gidOf(seed),
		step: true,
		possession: true,
	});
	const bad: string[] = [];
	const trunks: string[] = [];
	const chests = new Map<number, { t: number; at: V3; spun: boolean }>();
	let eased = 0;
	let seen = 0;
	let through = 0;
	for (let t = 0; t < tl.end; t += 23) {
		if (tl.fast.some(([a, b]) => t >= a && t < b)) {
			continue;
		}
		for (const p of players) {
			if (!shownAt(tl, p.pid, t)) {
				continue;
			}
			const st0 = evalPlayer(tl, p.pid, t);
			if (!st0.shown) {
				continue;
			}
			const him = withBody(st0, body);
			const q = poseOf(him);
			const own = skeleton(body, q);
			const { chest, pelvis, armR, armL } =
				him.holding || him.grip !== undefined
					? gripped(holdOf(him, body, q).sk, him, body, q)
					: own;
			const neck = {
				f: (armR.root.f + armL.root.f) / 2,
				s: (armR.root.s + armL.root.s) / 2,
				u: (armR.root.u + armL.root.u) / 2,
			};
			const off = Math.abs(len(chest, neck) - body.shoulderDrop);
			const turned = Math.atan2(
				own.armR.root.f - own.armL.root.f,
				own.armL.root.s - own.armR.root.s,
			);
			const hips = Math.atan2(
				own.legR.root.f - own.legL.root.f,
				own.legL.root.s - own.legR.root.s,
			);
			const waist = Math.abs(turned - hips) * D;
			// (Off his hips, the floor's way round.)
			const c = Math.cos(him.yaw);
			const s = Math.sin(him.yaw);
			const f0 = chest.f - pelvis.f;
			const s0 = chest.s - pelvis.s;
			// (Spun round in a spin move, bent over, his chest goes round as fast
			// as he does: his own way round, then.)
			const spun = him.anim === "spinMove" || him.anim === "spinMoveDeep";
			const over = spun
				? { f: f0, s: s0, u: chest.u - pelvis.u }
				: {
						f: f0 * c + s0 * s,
						s: f0 * s - s0 * c,
						u: chest.u - pelvis.u,
					};
			const was = chests.get(p.pid);
			const thrown =
				was && was.spun === spun && t - was.t < 30
					? len(over, was.at) / ((t - was.t) / 1000)
					: 0;
			chests.set(p.pid, { t, at: over, spun });
			if ((off > 0.05 || waist > 60 || thrown > 17) && trunks.length < 5) {
				trunks.push(
					`@${t} #${p.pid} ${him.anim} off ${off.toFixed(2)} waist ${waist.toFixed(0)} thrown ${thrown.toFixed(0)}`,
				);
			}
			if (!st0.feet) {
				continue;
			}
			if (st0.feet.some((f) => f.w > 0.02 && f.w < 0.98)) {
				eased++;
			}
			const st = him;
			const sk = own;
			// (Nor do his knees go through each other: round, a touch between
			// them - see kneesApart. As deep in each other as they are round.)
			seen++;
			if (len(sk.legR.mid, sk.legL.mid) < body.kneeR * 0.9) {
				through++;
			}
			for (const l of [sk.legR, sk.legL]) {
				for (const r of [
					len(l.root, l.mid) / body.thigh,
					len(l.mid, l.end) / body.shin,
				]) {
					if (Math.abs(r - 1) > BONE && bad.length < 5) {
						bad.push(`@${t} #${p.pid} ${st.anim} ${r.toFixed(3)}`);
					}
				}
			}
		}
	}
	assert.isAbove(eased, 500);
	// (One frame in four thousand, 01-02.)
	assert.isBelow(through / seen, 0.0003);
	assert.deepStrictEqual(trunks, []);
	assert.deepStrictEqual(bad, []);
}, 600_000);
