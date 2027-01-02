import { assert, describe, test } from "vitest";
import { heightInAir } from "./bounce.ts";
import { crossMs } from "./dribbleClock.ts";
import { physiqueOf } from "./ratings.ts";
import { BALL_R } from "./geometry.ts";
import { holdOf, poseOf, type PlayerState } from "./evaluate.ts";
import { CLEAN } from "./jumpers.ts";
import {
	ANIMS,
	ATHLETE,
	bodyOf,
	CARTOON,
	footSlope,
	footUnder,
	gripOf,
	headOf,
	holdBall,
	JOINT_MOST,
	LAYUPS,
	MOVE_BALL,
	moveAnim,
	baseOf,
	moveFloor,
	ownWay,
	poseAt,
	releaseAt,
	RUN_STYLE_MID,
	skeleton,
	stoodHeights,
	type Limb,
	styledStance,
	underPalm,
	waysOf,
	type AnimName,
	type Hand,
	type V3,
} from "./poses.ts";

const mix = (a: V3, b: V3, u: number): V3 => ({
	f: a.f + (b.f - a.f) * u,
	s: a.s + (b.s - a.s) * u,
	u: a.u + (b.u - a.u) * u,
});
// How far a point is from the segment a-b.
const away = (p: V3, a: V3, b: V3): number => {
	const d = { f: b.f - a.f, s: b.s - a.s, u: b.u - a.u };
	const l2 = d.f * d.f + d.s * d.s + d.u * d.u;
	const t =
		l2 > 0
			? Math.max(
					0,
					Math.min(
						1,
						((p.f - a.f) * d.f + (p.s - a.s) * d.s + (p.u - a.u) * d.u) / l2,
					),
				)
			: 0;
	const q = mix(a, b, t);
	return Math.hypot(p.f - q.f, p.s - q.s, p.u - q.u);
};

describe("3D poses", () => {
	// Nobody runs quite like anybody else - and each man the same way every
	// time: his own lean, swing of his arms, bend at the elbows; and down in
	// his stance, sat right down in it or playing it taller. Not with the
	// ball.
	test("each man runs his own way, and always the same way", () => {
		const at = (pid: number, anim: AnimName) =>
			poseOf({
				pid,
				team: 0,
				shown: true,
				x: 0,
				y: 0,
				z: 0,
				yaw: 0,
				anim,
				phase: 0.3,
				moving: true,
			} as PlayerState);
		const leans = [];
		const swings = [];
		const knees = [];
		for (let pid = 1; pid <= 20; pid++) {
			const q = at(pid, "run");
			assert.deepEqual(at(pid, "run"), q);
			leans.push(q.lean);
			swings.push(q.shN - q.shF);
			knees.push(at(pid, "stance").kneeN);
			assert.deepEqual(at(pid, "dribble"), at(pid + 100, "dribble"));
		}
		assert.isAbove(Math.max(...leans) - Math.min(...leans), 5);
		assert.isAbove(Math.max(...knees) - Math.min(...knees), 8);
		assert.isAbove(
			Math.max(...swings) / Math.min(...swings.filter((x) => x > 0)),
			1.3,
		);
	});

	// A body is anchored at its feet and jumps are added on top, so every
	// moment of every animation has to stand on the floor - otherwise a body
	// would sink through the hardwood or hover between steps.
	test("every pose stands on the floor, hands where a hand can be", () => {
		for (const [hgt, weight] of [
			[70, 170],
			[78, 215],
			[88, 290],
		] as const) {
			const body = bodyOf(hgt, weight);
			for (const anim of Object.keys(ANIMS) as AnimName[]) {
				for (let k = 0; k <= 12; k++) {
					const q = poseAt(anim, k / 12);
					const sk = skeleton(body, q);
					const sole = Math.min(sk.legR.end.u, sk.legL.end.u);
					// (Up in a jump his heels are drawn up off it - see
					// Pose.curlN - from where his legs would have stood him.)
					const down = skeleton(body, {
						...q,
						curlN: 0,
						curlF: 0,
						raiseN: 0,
						raiseF: 0,
					});
					// (Its ankle that high over it: flat on its sole, or no higher
					// than up on its heel or on the ball of it - see ankleGives,
					// ankleWithin.)
					const ankle = Math.min(down.legR.end.u, down.legL.end.u);
					assert.isAtLeast(ankle, body.ankleH - 1e-9, `${anim} ${k}`);
					assert.isAtMost(ankle, body.ankleH + body.foot * 0.3, `${anim} ${k}`);
					assert.isAtLeast(sole, body.ankleH - 1e-9, `${anim} ${k}`);
					assert.deepEqual(sk.pelvis, down.pelvis, `${anim} ${k}`);
					for (const hand of [sk.armR.end, sk.armL.end]) {
						for (const v of [hand.f, hand.s, hand.u]) {
							assert.isTrue(Number.isFinite(v), `${anim} ${k}`);
						}
						assert.isBelow(Math.abs(hand.f), body.H, `${anim} ${k}`);
						assert.isBelow(Math.abs(hand.s), body.H * 0.6, `${anim} ${k}`);
						assert.isBelow(hand.u, body.H * 1.35, `${anim} ${k}`);
					}
					// The head is on top of the shoulders.
					assert.isAbove(sk.head.u, sk.chest.u, `${anim} ${k}`);
				}
			}
		}
	});

	// Every finish at the rim, as NBA film has it: the ball carried up his
	// shooting side - beside his head, never pushed up from in front of his
	// face - and let go off the one hand, the other off it.
	test("a finish at the rim goes up his side and off one hand", () => {
		const body = bodyOf(78);
		for (const base of LAYUPS) {
			for (const anim of [base, ...waysOf(base as AnimName)] as AnimName[]) {
				for (let u = 0.2; u <= 0.6 + 1e-9; u += 0.05) {
					const { sk, ball } = holdBall(body, poseAt(anim, u), anim);
					if (Math.abs(ball.u - sk.head.u) < 0.5) {
						assert.isAbove(Math.abs(ball.s), 0.5, `${anim} ${u}`);
					}
				}
				const { sk, ball } = holdBall(body, poseAt(anim, 0.6), anim);
				const off = Math.hypot(
					sk.armL.end.f - ball.f,
					sk.armL.end.s - ball.s,
					sk.armL.end.u - ball.u,
				);
				assert.isAbove(off, 1, anim);
			}
		}
	});

	test("a held ball is in his hands, whatever the move", () => {
		const body = bodyOf(80, 230);
		for (const anim of Object.keys(ANIMS) as AnimName[]) {
			for (let k = 0; k <= 12; k++) {
				const { sk, ball } = holdBall(body, poseAt(anim, k / 12), anim);
				const d = (h: { f: number; s: number; u: number }) =>
					Math.hypot(h.f - ball.f, h.s - ball.s, h.u - ball.u);
				// The shooting hand under it, or palming it - and in a two-hand
				// hold the other hand on its side too. (Up on a jumper the guide
				// hand only gets as close as a cartoon's short arm reaches.)
				// (Going off a shooter's fingers, it is as near his hand, all the
				// way out to the tips of them - see offFingers.)
				const from = sk.armR.end;
				const tip = gripOf(anim) === "shot" ? (sk.armR.tip ?? from) : from;
				const near = Math.min(
					...[0, 0.25, 0.5, 0.75, 1].map((w) =>
						d({
							f: from.f + (tip.f - from.f) * w,
							s: from.s + (tip.s - from.s) * w,
							u: from.u + (tip.u - from.u) * w,
						}),
					),
				);
				assert.isBelow(near, 0.75, `${anim} ${k}`);
				if (gripOf(anim) === "two" || gripOf(anim) === "hip") {
					assert.isBelow(d(sk.armL.end), 0.75, `${anim} ${k}`);
				}
				// Out in front of him, up over his head, out wide of him or
				// round behind his back - not in his chest; or down by his hip
				// in his triple threat, clear of it.
				assert.isTrue(
					ball.f > sk.chest.f + 0.2 ||
						ball.u > sk.chest.u + 0.5 ||
						Math.abs(ball.s - sk.chest.s) > 1.1 ||
						ball.f < sk.chest.f - 0.9 ||
						(ball.u < sk.chest.u - 0.9 &&
							Math.hypot(ball.f - sk.pelvis.f, ball.s - sk.pelvis.s) > 0.8),
					`${anim} ${k}`,
				);
			}
		}
	});

	// Held in both hands and straight into a move that has it all in one
	// hand from the start - a windmill out of a rebound, a pass pushed out of
	// a hold - the ball goes over from the one hold to the other as he eases
	// out of the first: not across into the one hand in the frame the move
	// starts.
	test("the ball goes over from one hold to the next, not across in a frame", () => {
		const body = bodyOf();
		const base = {
			pid: 1,
			team: 0,
			shown: true,
			x: 0,
			y: 0,
			z: 0,
			yaw: 0,
			moving: false,
			holding: true,
		} as const;
		const gap = (a: V3, b: V3) => Math.hypot(a.f - b.f, a.s - b.s, a.u - b.u);
		let pairs = 0;
		for (const was of ["hold", "board", "triple"] as AnimName[]) {
			for (const anim of Object.keys(ANIMS) as AnimName[]) {
				const g = gripOf(anim);
				if (g !== "push" && g !== "pull" && g !== "cup") {
					continue;
				}
				pairs += 1;
				const at = (w: number) => {
					const st: PlayerState = {
						...base,
						anim,
						phase: 0,
						from: { anim: was, phase: 0.5, w, held: true },
					};
					return holdOf(st, body, poseOf(st)).ball;
				};
				const before: PlayerState = { ...base, anim: was, phase: 0.5 };
				const after: PlayerState = { ...base, anim, phase: 0 };
				// Where he had it as the move began - and, all the way into it,
				// where it holds it.
				assert.isBelow(
					gap(at(1), holdOf(before, body, poseOf(before)).ball),
					0.01,
					`${was} > ${anim}`,
				);
				assert.isBelow(
					gap(at(0.001), holdOf(after, body, poseOf(after)).ball),
					0.02,
					`${was} > ${anim}`,
				);
			}
		}
		assert.isAbove(pairs, 8);
	});

	// Hands on his hips, arms folded, bent over with his hands on his knees:
	// each hand where it goes - not held out wide in the air, as an arm that
	// only bends in the plane it swings out in would put it.
	test("hands on hips, arms folded, hands on knees", () => {
		const b = bodyOf();
		const gap = (a: V3, c: V3) => Math.hypot(a.f - c.f, a.s - c.s, a.u - c.u);
		const hips = skeleton(b, poseAt("hips", 0));
		for (const [arm, side] of [
			[hips.armR, -1],
			[hips.armL, 1],
		] as const) {
			// The hand at his waist, by his side - the elbow out wide of it.
			assert.isBelow(Math.abs(arm.end.u - hips.pelvis.u - 0.34), 0.2);
			assert.isBelow(Math.abs(side * arm.end.s - b.hipW - 0.26), 0.2);
			assert.isAbove(side * arm.mid.s, side * arm.end.s + 0.25);
		}
		const folded = skeleton(b, poseAt("crossed", 0));
		for (const [arm, side] of [
			[folded.armR, -1],
			[folded.armL, 1],
		] as const) {
			// Across in front of his chest, over at the other arm.
			assert.isBelow(side * arm.end.s, 0);
			assert.isAbove(arm.end.f, folded.chest.f + 0.2);
			assert.isAbove(arm.end.u, folded.pelvis.u + 0.6);
		}
		// A flex: fists up past his shoulders, elbows out wide of them.
		const flex = skeleton(b, poseAt("flex", 0.5));
		for (const [arm, side] of [
			[flex.armR, -1],
			[flex.armL, 1],
		] as const) {
			assert.isAbove(arm.end.u, arm.root.u + 0.3);
			assert.isAbove(side * arm.mid.s, side * arm.end.s + 0.2);
			assert.isBelow(Math.abs(arm.mid.u - arm.root.u), 0.45);
		}
		const bent = skeleton(b, poseAt("crouch", 0));
		assert.isBelow(gap(bent.armR.end, bent.legR.mid), 0.5);
		assert.isBelow(gap(bent.armL.end, bent.legL.mid), 0.5);
	});

	// Two men the same height and weight are not the same man: what he is
	// good at says what his weight is made of (see Physique).
	test("his own build: strength and spring", () => {
		const plain = bodyOf(79, 220);
		const strong = bodyOf(79, 220, undefined, { strength: 1 });
		const weak = bodyOf(79, 220, undefined, { strength: 0 });
		// As tall, the same skeleton...
		assert.strictEqual(strong.H, weak.H);
		assert.strictEqual(strong.thigh, weak.thigh);
		// ...the stronger wider across the shoulders and deeper in the chest,
		// thicker in the arm and leg, trimmer round the middle.
		assert.isAbove(strong.shoulderW, plain.shoulderW);
		assert.isAbove(plain.shoulderW, weak.shoulderW);
		assert.isAbove(strong.upperR, weak.upperR * 1.15);
		assert.isAbove(strong.thighR, weak.thighR);
		assert.isAbove(strong.depth, weak.depth);
		assert.isBelow(strong.belly!, 1);
		assert.isAbove(weak.belly!, 1);
		// A heavy man's weight is muscle or it is his middle.
		const big = bodyOf(82, 290, undefined, { strength: 0 });
		assert.isAbove(big.belly!, weak.belly!);
		// An athlete: more leg under him, less waist.
		const spry = bodyOf(79, 220, undefined, { athletic: 1 });
		const slow = bodyOf(79, 220, undefined, { athletic: 0 });
		assert.isAbove(spry.calfR, slow.calfR);
		assert.isBelow(spry.belly!, slow.belly!);
		// (And never longer or shorter in any of him: where his hands meet
		// another man's, and the rim, are set in feet.)
		for (const k of ["upper", "fore", "thigh", "shin", "torso"] as const) {
			assert.strictEqual(strong[k], plain[k]);
			assert.strictEqual(spry[k], plain[k]);
		}
		// An ordinary man in everything is the man with nothing known of him.
		const mid = bodyOf(79, 220, undefined, { strength: 0.5, athletic: 0.5 });
		for (const k of Object.keys(plain) as (keyof typeof plain)[]) {
			assert.closeTo(mid[k]!, plain[k]!, 1e-9);
		}
		assert.closeTo(mid.belly!, 1, 1e-9);
	});

	test("his build read off his ratings", () => {
		assert.isUndefined(physiqueOf(undefined));
		const ph = physiqueOf({ stre: 80, jmp: 35, spd: 35, hgt: 50 })!;
		assert.strictEqual(ph.strength, 1);
		assert.strictEqual(ph.athletic, 0);
		assert.isUndefined(physiqueOf({ stre: 60 })!.athletic);
	});

	test("a seven-footer stands taller than a six-footer", () => {
		const tall = skeleton(bodyOf(84), poseAt("ready", 0));
		const short = skeleton(bodyOf(72), poseAt("ready", 0));
		assert.isAbove(tall.head.u, short.head.u);
		// And near as tall as he is, settled into his knees - some inches
		// under it: his head is smaller than the cartoon's was, and nothing
		// else of him any longer (see ATHLETE).
		const top = tall.head.u + bodyOf(84).headR;
		assert.closeTo(top, 6.7, 0.5);
		assert.isAbove(top, 6.3);
	});

	test("his head a quarter bigger than life, a tall man's hardly bigger than a short one's", () => {
		// (Crown to chin, inches: a man's his height.)
		for (const [hgt, real] of [
			[72, 9.35],
			[78, 9.7],
			[84, 10.05],
		] as const) {
			const b = bodyOf(hgt);
			const sk = skeleton(b, poseAt("easy", 0));
			// (Crown to chin as his face is drawn: 2.45 head radii, its middle
			// 0.15 of one over his head's - see gpu/heads3d.ts.)
			const crown = sk.head.u + b.headR * 1.375;
			const chin = sk.head.u - b.headR * 1.075;
			assert.closeTo((12 * (crown - chin)) / real, 1.25, 0.03, `${hgt}`);
		}
	});

	// Each move's hands are placed round where it lets the ball go and where
	// the ball bounces, so its path goes round him - across in front of his
	// knees, through the gap between his legs, behind his seat - for a small
	// guard and a big man alike, either hand.
	test("a dribble move's ball goes round his legs, never through them", () => {
		for (const [hgt, weight] of [
			[70, 175],
			[76, 200],
			[84, 255],
		] as const) {
			const body = bodyOf(hgt, weight);
			for (const move of ["front", "legs", "back"] as const) {
				for (const [from, own] of [
					["R", false],
					["L", false],
					["R", true],
					["L", true],
				] as const) {
					const to: Hand = from === "R" ? "L" : "R";
					// (And a man's own way of it: see moveWith.)
					const anim = own
						? (waysOf(moveAnim(move, from))[0] ?? moveAnim(move, from))
						: moveAnim(move, from);
					const under = (at: number, hand: Hand) => {
						const sk = skeleton(body, poseAt(anim, at));
						return underPalm(hand === "R" ? sk.armR : sk.armL);
					};
					const floor = { ...moveFloor(body, move, to, true), u: BALL_R };
					for (let k = 0; k <= 50; k++) {
						const ph = k / 50;
						const { inHand, down } = MOVE_BALL[move];
						const flown = (x: V3, y: V3, t0: number, t1: number): V3 => {
							const u = (ph - t0) / (t1 - t0);
							return {
								...mix(x, y, u),
								u: heightInAir(x.u, y.u, ((t1 - t0) * crossMs({})) / 1000, u),
							};
						};
						const ball =
							ph <= inHand[0]
								? under(ph, from)
								: ph >= inHand[1]
									? under(ph, to)
									: ph < down
										? flown(under(inHand[0], from), floor, inHand[0], down)
										: flown(floor, under(inHand[1], to), down, inHand[1]);
						const sk = skeleton(body, poseAt(anim, ph));
						const pel = sk.pelvis;
						// His shorts' legs, knees, shins and shoes, hips and seat - a
						// little thicker than sculpt.ts makes them.
						const parts: [V3, V3, number][] = [
							[
								{ ...pel, s: -body.hipW },
								{ ...pel, s: body.hipW },
								body.thighR * 1.32,
							],
							[
								{
									...pel,
									f: pel.f - 0.02,
									s: -body.hipW * 0.55,
									u: pel.u + 0.17,
								},
								{
									...pel,
									f: pel.f - 0.02,
									s: body.hipW * 0.55,
									u: pel.u + 0.17,
								},
								body.thighR * 1.2,
							],
						];
						for (const leg of [sk.legR, sk.legL]) {
							const tip = leg.tip ?? leg.end;
							parts.push(
								[
									mix(leg.root, leg.mid, 0.16),
									mix(leg.root, leg.mid, 0.84),
									body.thighR * 1.4,
								],
								[leg.mid, leg.mid, body.kneeR],
								[mix(leg.mid, leg.end, 0.1), leg.end, body.calfR * 0.95],
								[
									mix(leg.end, tip, -0.32),
									mix(leg.end, tip, 1.04),
									body.ankleR * 1.35,
								],
							);
						}
						for (const [a, b, r] of parts) {
							assert.isAbove(
								away(ball, a, b) - r - BALL_R,
								-0.08,
								`${hgt}in ${move} from ${from} at ${ph}`,
							);
						}
					}
				}
			}
		}
	});

	// Each man's own way of a move the play has him make (see ownWay) is
	// his every time - and every way of it is somebody's.
	test("each man at the line as one real shooter, every one somebody's", () => {
		const seen = new Set<string>();
		for (let pid = 0; pid < 400; pid++) {
			const own = ownWay("setShot", pid, 0);
			assert.strictEqual(ownWay("setShot", pid, 7000), own, `${pid}`);
			seen.add(own);
		}
		assert.deepEqual(
			[...seen].sort(),
			CLEAN.map((id) => `jumper_line${id}`).sort(),
		);
	});

	test("each man his own way of a move, the same every time", () => {
		for (const anim of [
			"board",
			"poke",
			"contest",
			"screen",
			"fade",
			"jab",
			"shotFake",
			"triple",
			"boxOut",
			"dribbleHesi",
			"dribbleJab",
			"block",
			"flex",
			"headHands",
			"postUp",
			"laneSet",
			"dunk1",
			"thanks",
			"tomahawk",
			"spotUp",
			"roar",
			"celebrate",
			"pass",
			"passBounce",
			"floater",
			"hook",
			"takeCharge",
			"chargeDown",
			"dribbleInOutR",
			"dribbleInOutL",
			"spinMove",
			"reach",
			"goggles",
			"shimmy",
			"chestPound",
			"stepBack",
			"dunk",
			"euroStep",
		] as AnimName[]) {
			const seen = new Set<string>();
			for (let pid = 0; pid < 400; pid++) {
				const own = ownWay(anim, pid, 0);
				assert.strictEqual(ownWay(anim, pid, 7000), own, `${anim} ${pid}`);
				assert.strictEqual(baseOf(own), anim, `${anim} ${pid}`);
				seen.add(own);
			}
			assert.isTrue(seen.has(anim), anim);
			assert.isAbove(seen.size, 1, anim);
			// (Every way of it somebody's, and known for what it is.)
			for (const way of waysOf(anim)) {
				assert.isTrue(seen.has(way), `${anim}: ${way}`);
			}
		}
	});

	// Where the play has the ball meet his hand - worked out from the plain
	// move (a poke's hit, a board's catch, a dunk thrown down) - his own way
	// of it has his hand there too.
	test("a man's own way of a move meets the ball where the move does", () => {
		const meets: [AnimName, AnimName[], number[]][] = [
			["poke", ["pokeSwipe", "pokeChop"], [0.38, 0.42, 0.46]],
			["board", ["boardTuck", "boardSplit", "boardHigh"], [0.26, 400 / 1100]],
			// (A dunk, from the slam on: each its own way up to it.)
			["dunk", ["dunkPump", "dunkKnee"], [0.445, 0.5, 0.66]],
			["dunk1", ["dunkPump1", "dunk1Wing"], [0.445, 0.5, 0.66]],
			["layup", ["layupClutch", "layupHop"], [0.6, 0.65, 0.72]],
			// (A pass let go as late as six tenths of the way through it.)
			["pass", ["passSnap"], [0.2, 0.4, 0.5, 0.6]],
			["passBounce", ["passBounceSnap"], [0.2, 0.4, 0.5, 0.6]],
			["floater", ["floaterKick"], [0.3, 0.5, 0.6, 0.64]],
			["hook", ["hookSky"], [0.3, 0.45, 0.55, 0.6]],
			["hack", ["hackHandsUp"], [0.26, 0.35, 0.44]],
		];
		for (const [base, ways, ats] of meets) {
			for (const way of ways) {
				for (const at of ats) {
					const a = releaseAt(base, at);
					const b = releaseAt(way, at);
					assert.isBelow(
						Math.hypot(a.f - b.f, a.s - b.s, a.u - b.u),
						0.02,
						`${way} ${at}`,
					);
				}
			}
		}
	});

	// And going up for a block with both hands, the one at the ball is
	// where it is going up with the one.
	test("a block with both hands has the hand at the ball where the one hand's is", () => {
		const body = bodyOf();
		for (const at of [0.3, 0.4, 0.5, 0.6]) {
			const a = skeleton(body, poseAt("block", at)).armR.end;
			const b = skeleton(body, poseAt("blockTwo", at)).armR.end;
			assert.isBelow(
				Math.hypot(a.f - b.f, a.s - b.s, a.u - b.u),
				1e-6,
				`${at}`,
			);
		}
		// (And a hand reached in for it, his own way, where the plain reach
		// has it - got to anywhere from three tenths of the way through to
		// about half.)
		for (const at of [0.3, 0.4, 0.45, 0.48]) {
			const a = skeleton(body, poseAt("reach", at)).armR.end;
			const b = skeleton(body, poseAt("reachSwipe", at)).armR.end;
			assert.isBelow(
				Math.hypot(a.f - b.f, a.s - b.s, a.u - b.u),
				0.02,
				`reach ${at}`,
			);
		}
		// (And swatted, up at it the same till it is hit and gone.)
		for (const at of [0.3, 0.4, 0.45, 0.5]) {
			const a = skeleton(body, poseAt("block", at)).armR.end;
			const b = skeleton(body, poseAt("blockSwat", at)).armR.end;
			assert.isBelow(
				Math.hypot(a.f - b.f, a.s - b.s, a.u - b.u),
				1e-6,
				`swat ${at}`,
			);
		}
	});

	test("poses blend smoothly - no joint jumps between nearby moments", () => {
		const body = bodyOf();
		for (const anim of Object.keys(ANIMS) as AnimName[]) {
			let prev = skeleton(body, poseAt(anim, 0));
			for (let k = 1; k <= 200; k++) {
				const sk = skeleton(body, poseAt(anim, k / 200));
				const d = Math.hypot(
					sk.armR.end.f - prev.armR.end.f,
					sk.armR.end.u - prev.armR.end.u,
				);
				assert.isBelow(d, 0.23 * (body.upper + body.fore), `${anim} ${k}`);
				prev = sk;
			}
		}
	});

	test("the new sim's men slide in their stance with their hands low and working - never both arms out level like a plane's wings", () => {
		const body = bodyOf();
		// (From in front: an arm out to his side, no more than this far
		// below level - degrees.)
		const wing = (root: V3, end: V3, side: 1 | -1) => {
			const out = (end.s - root.s) * side;
			return (
				out > 0.6 && Math.atan2(root.u - end.u, out) < (30 * Math.PI) / 180
			);
		};
		for (const anim of ["shuffle", "slide", "back"] as const) {
			for (const hands of [0.1, 0.5, 0.9]) {
				const style = { ...RUN_STYLE_MID, hands, depth: 0.62 };
				for (let k = 0; k <= 20; k++) {
					const sk = skeleton(
						body,
						styledStance(poseAt(anim, k / 20), anim, style),
					);
					const both =
						wing(sk.armR.root, sk.armR.end, -1) &&
						wing(sk.armL.root, sk.armL.end, 1);
					assert.isFalse(both, `${anim} ${hands} ${k}`);
					// (His lead hand down about his hip.)
					assert.isBelow(sk.armR.end.u - sk.armR.root.u, -0.7);
				}
			}
		}
	});

	// "Ankles do not bend like that ... we can use genuine human biology"
	// (Alex, 12-22). His feet were set level with the floor whatever his shins
	// did: flat in line with them, his legs out along a table, or folded right
	// back on them, down on one knee.
	//
	// Every joint, in every one of his moves, inside of what people measure:
	// hips, knees and ankles from the CDC's joint study's men of 20 to 44 (each
	// its average, and what the loosest have over it), a planted ankle's fold
	// from the lunge test's norms, toes from runners' in their shoes.
	test("no joint goes past what a man's does", () => {
		const body = bodyOf(79);
		const D = 180 / Math.PI;
		const sub = (a: V3, b: V3) => ({
			f: a.f - b.f,
			s: a.s - b.s,
			u: a.u - b.u,
		});
		const dot = (a: V3, b: V3) => a.f * b.f + a.s * b.s + a.u * b.u;
		const angle = (a: V3, b: V3) =>
			Math.acos(
				Math.max(
					-1,
					Math.min(1, dot(a, b) / Math.sqrt(dot(a, a) * dot(b, b) || 1)),
				),
			) * D;
		const over = new Set<string>();
		const within = (
			anim: string,
			joint: string,
			v: number,
			[least, most]: readonly [number, number],
		) => {
			if (v < least || v > most) {
				over.add(`${anim} ${joint} ${v.toFixed(0)}`);
			}
		};
		for (const anim of Object.keys(ANIMS) as AnimName[]) {
			for (let k = 0; k <= 20; k++) {
				const sk = skeleton(body, poseAt(anim, k / 20));
				const up = sub(sk.chest, sk.pelvis);
				for (const l of [sk.legR, sk.legL] as Limb[]) {
					const thigh = sub(l.mid, l.root);
					const shin = sub(l.end, l.mid);
					// (Opened, its toes pointed away; under nought, folded up.)
					// (His foot itself, that is: down off the line to the end of
					// his toes by as much as those are bent up, and up off it by
					// as much as that slopes, his foot flat.)
					const toes = l.toes ?? 0;
					within(
						anim,
						"ankle",
						90 -
							angle(shin, sub(l.tip!, l.end)) +
							(footUnder(toes) - footSlope(body)) * D,
						[-JOINT_MOST.ankleFolds - 1, 62],
					);
					within(anim, "toes", toes * D, [0, JOINT_MOST.toes + 0.1]);
					within(anim, "knee", angle(thigh, shin), [0, 153]);
					within(anim, "hip", 180 - angle(thigh, up), [0, 145]);
				}
				for (const l of [sk.armR, sk.armL]) {
					const fore = sub(l.end, l.mid);
					within(anim, "elbow", angle(sub(l.mid, l.root), fore), [0, 155]);
					if (l.tip) {
						within(anim, "wrist", angle(fore, sub(l.tip, l.end)), [0, 82.1]);
					}
				}
				within(anim, "neck", angle(up, sub(sk.head, sk.chest)), [0, 75]);
			}
		}
		assert.deepStrictEqual([...over], []);
		// (Lying along the floor, his toes up; down on one knee, his heel.)
		const out = skeleton(body, poseAt("legsOut", 0)).legR as Limb;
		assert.isAbove(out.tip!.u - out.end.u, body.foot * 0.5);
		const kneel = skeleton(body, poseAt("kneel", 0)).legR as Limb;
		assert.isAbove(kneel.end.u - kneel.tip!.u, body.foot * 0.3);
		// (And that foot's toes bent under it, on the floor; those of one flat
		// on the floor, or up in the air, not.)
		assert.isAbove(kneel.toes! * D, 30);
		assert.isBelow(kneel.tip!.u, body.ankleR * 1.35);
		const toes = (l: Limb) => (l.toes ?? 0) * D;
		for (const anim of ["easy", "sit"] as const) {
			assert.isBelow(toes(skeleton(body, poseAt(anim, 0.5)).legR), 1, anim);
		}
		const rebound = poseAt("rebound", 0.5);
		assert.isAbove(toes(skeleton(body, rebound).legR), 10);
		assert.isBelow(toes(skeleton(body, { ...rebound, up: 2 }).legR), 1);
	});
});

describe("sat in a chair lower than his legs are long", () => {
	test("his feet stay on the floor, his knee up, no bone of him any longer", () => {
		for (const hgt of [74, 80, 87]) {
			const b = bodyOf(hgt);
			for (const low of [0.1, 0.25, 0.4]) {
				for (const anim of ["sitTalk", "sitListen"] as const) {
					const q = poseAt(anim, 0.3);
					const was = skeleton(b, q);
					const sk = skeleton(b, { ...q, up: -low });
					for (const k of ["legR", "legL"] as const) {
						const l = sk[k];
						const at = `${anim} ${hgt} ${low}`;
						assert.isAbove(l.end.u, low + b.ankleH - 1e-6, at);
						assert.isAbove(l.tip!.u, low, at);
						assert.isAtLeast(l.mid.u, was[k].mid.u, at);
						const long = (p: V3, o: V3) =>
							Math.hypot(p.f - o.f, p.s - o.s, p.u - o.u);
						assert.closeTo(long(l.root, l.mid), b.thigh, 1e-6, at);
						assert.closeTo(long(l.mid, l.end), b.shin, 1e-6, at);
					}
				}
			}
		}
	});
});

describe("his head alone", () => {
	test("where his skeleton has it, sat in a chair or up on his feet: a camera on him goes by it", () => {
		for (const hgt of [74, 80, 87]) {
			const b = bodyOf(hgt);
			for (const anim of [
				"sitTalk",
				"planePhone",
				"tableSit",
				"easy",
				"guard",
			] as const) {
				const q = poseAt(anim, 0.3);
				const was = skeleton(b, q).head;
				const head = headOf(b, q);
				for (const k of ["f", "s", "u"] as const) {
					assert.closeTo(head[k], was[k], 1e-6, `${anim} ${hgt} ${k}`);
				}
			}
		}
	});
});

describe("how tall a man stands", () => {
	test("he stands his listed height, in his shoes, short or tall, however he is proportioned - the top of a head drawn bigger than life an inch over it", () => {
		for (let hgt = 60; hgt <= 92; hgt++) {
			for (const p of [ATHLETE, CARTOON]) {
				const b = bodyOf(hgt, 215, p);
				const crown = stoodHeights(b).crown * 12;
				const over = p === ATHLETE ? crown - (hgt + 1.25) : 0;
				assert.closeTo(crown - over, hgt + 1.25, 1e-9, `${hgt} listed`);
				assert.isAtLeast(over, 0, `${hgt} listed`);
				assert.isBelow(over, 1.5, `${hgt} listed`);
				// Stood easy on the floor, as he is in a game, all but all of it.
				const { head } = skeleton(b, poseAt("easy", 0));
				const eased =
					(head.u + (stoodHeights(b).crown - stoodHeights(b).head)) * 12;
				assert.closeTo(eased, crown, 0.75, `${hgt} listed, stood easy`);
			}
		}
	});
});
