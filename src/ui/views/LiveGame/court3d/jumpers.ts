// THE JUMPER LIBRARY. Every man's jump shot is two halves, as a coach
// would break it down: his BASE - how he gathers it in his legs, how deep he
// dips, how long and how he hangs in the air, what his legs do up there,
// how he comes down - and his RELEASE - where he carries the ball in the
// dip, the path it takes up past his face, where he sets it, how quickly he
// goes through the set point, the release, how he holds the follow-through
// and what his guide hand does. Any base goes with any release.
//
// Which a man has is his own, the same every game, from what he is (see
// jumperFor): a pure shooter's is compact and smooth and held, a poor
// shooter's pushed from in front of his face; a big's set high over his
// head with little lift, a small springy guard's up quick and high. A man's
// own pick, when he has one (`own`), goes ahead of all that - the place a
// per-player chooser plugs in.
//
// Only numbers here (degrees, fractions of the shot, feet): poses.ts turns
// each base-release pair into an act's keys (see jumperAnims there), and
// nothing here imports it. Plain arithmetic only - no Math.sin and the
// like - so the keys are the same to the bit on every device (the ball
// leaves his fingers where releaseAt says, while the game is staged).

// The joint angles each key sets (a subset of poses.ts Pose).
export type JumperKey = Partial<{
	hipN: number;
	kneeN: number;
	hipF: number;
	kneeF: number;
	shN: number;
	elN: number;
	shF: number;
	elF: number;
	abN: number;
	abF: number;
	wrN: number;
	wrF: number;
	lean: number;
	wide: number;
	toe: number;
	tuck: number;
	free: number;
	tilt: number;
	twist: number;
	nod: number;
}>;

// HOW HE GOES UP AND COMES DOWN (fractions of the whole shot, from the
// start of his dip to settled after landing).
export type JumperBase = {
	// Off the floor and back down on it.
	off: number;
	land: number;
	// Bent at the knees as he has the ball, and at the bottom of his dip -
	// when that is, his hips sat back that much more than his knees' bend
	// alone puts them, and his chest that far over his feet (degrees).
	knee0: number;
	dip: number;
	dipAt: number;
	dipHip: number;
	dipLean: number;
	// His feet apart (feet).
	wide: number;
	// In the air: each knee's bend and each thigh up in front of him
	// (degrees) - not locked out straight - and his chest's lean (back,
	// under 0: a fade).
	airKnee: number;
	airHip: number;
	airLean: number;
	// The guide-hand side leg out in front of him at the top (a thigh this
	// far up, the knee bent that much: a kick), and his feet split one ahead
	// of the other in the air and as he lands (degrees, near leg back).
	kickHip: number;
	kickKnee: number;
	// (The kick with the shooting-hand side leg instead: a one-legged fade.)
	kickNear?: boolean;
	split: number;
	// His heels drawn up under him as he hangs (degrees, near leg, far leg -
	// see poses.ts hung).
	curlN: number;
	curlF: number;
	// Down on his toes, into his knees (degrees) - and settled.
	landKnee: number;
	landLean: number;
	knee1: number;
};

// HOW HE GETS IT UP AND OFF. (The shooting arm is "N", the guide arm "F" -
// a left-hander's the same, mirrored.)
export type JumperRelease = {
	// The ball as he has it (shoulder, elbow - degrees).
	holdSh: number;
	holdEl: number;
	// Down in the dip: carried in his shot pocket at his hip, close in to
	// him - the shooting arm's shoulder and elbow, the wrist cocked back
	// under it.
	pocketSh: number;
	pocketEl: number;
	pocketWr: number;
	// Up past his chest on the way up, the elbow in under the ball (its
	// swing out from his side, under 0 in toward his middle).
	liftSh: number;
	liftEl: number;
	liftAb: number;
	// The set point - when he gets there and how long he holds it there (a
	// two-motion shot holds, a one-motion one goes straight on through) -
	// with the shoulder, elbow, the elbow's swing out (a flared elbow over
	// 0) and the wrist's cock.
	setAt: number;
	setHold: number;
	setSh: number;
	setEl: number;
	setAb: number;
	setWr: number;
	// Let go: when, his arm all but up (shoulder, elbow) - his elbow still
	// opening, his forearm under the ball, not out behind it - and then out
	// at the rim, straight; the guide hand off it as it goes, or pushing it
	// along with the shooting hand.
	release: number;
	goSh: number;
	goEl: number;
	relSh: number;
	relEl: number;
	push: boolean;
	// The wrist snapped through, and the follow-through held up till this
	// far through the shot, or let straight down (gone by then).
	snap: number;
	holdTo: number;
	// The guide arm after it lets go: up beside the shooting arm (shoulder,
	// elbow), and how far its hand turns out.
	guideSh: number;
	guideEl: number;
	guideAb: number;
};

export type JumperTiming = { off: number; land: number; release: number };

// The ones there are. Names say what each is, not whose.
export const BASE_IDS = [
	"square",
	"kick",
	"split",
	"tuck",
	"push",
	"fade",
	"fadeOne",
] as const;
export const RELEASE_IDS = ["pure", "quick", "high", "set", "push"] as const;
export type BaseId = (typeof BASE_IDS)[number];
export type ReleaseId = (typeof RELEASE_IDS)[number];
export type JumperStyle = { base: BaseId; release: ReleaseId };
export type JumperAnim = `jumper_${BaseId}_${ReleaseId}`;
export const jumperAnim = (s: JumperStyle): JumperAnim =>
	`jumper_${s.base}_${s.release}`;
export const isJumperAnim = (anim: string): anim is JumperAnim =>
	anim.startsWith("jumper_");

// Square up, straight up and down: the stock jumper's legs.
const SQUARE: JumperBase = {
	off: 0.3,
	land: 0.8,
	knee0: 30,
	dip: 62,
	dipAt: 0.15,
	dipHip: 10,
	dipLean: 16,
	wide: 0.24,
	airKnee: 14,
	airHip: 10,
	airLean: 6,
	kickHip: 0,
	kickKnee: 0,
	split: 0,
	curlN: 4,
	curlF: 6,
	landKnee: 40,
	landLean: 10,
	knee1: 24,
};
export const BASES: Record<BaseId, JumperBase> = {
	square: SQUARE,
	// The guide-side knee kicked up and out in front of him at the top.
	kick: { ...SQUARE, kickHip: 34, kickKnee: 30, curlF: 0 },
	// Feet split in the air and landing one ahead of the other.
	split: { ...SQUARE, split: 12, wide: 0.26 },
	// Heels drawn right up under him, knees bent: a sit in the air.
	tuck: { ...SQUARE, airKnee: 26, airHip: 16, curlN: 22, curlF: 26 },
	// A poor shooter: down longer, less of him off the floor.
	push: {
		...SQUARE,
		off: 0.33,
		land: 0.8,
		dip: 66,
		dipAt: 0.18,
		dipLean: 18,
		airKnee: 14,
		airHip: 6,
		curlN: 10,
		curlF: 14,
	},
	// A fadeaway: leaning back away from his man as he rises, his legs out
	// in front of him - the far one more - coming down a step back. (Real
	// fades drift about 2.7 ft back off the floor: the director's to move
	// him.)
	fade: {
		...SQUARE,
		off: 0.27,
		land: 0.82,
		knee0: 34,
		dip: 58,
		dipAt: 0.12,
		dipHip: 4,
		dipLean: 11,
		wide: 0.21,
		airKnee: 20,
		airHip: 22,
		airLean: -14,
		kickHip: 12,
		kickKnee: 22,
		curlN: 2,
		curlF: 2,
		landKnee: 36,
		landLean: 2,
		knee1: 28,
	},
	// The one-legged fade: the same lean back, the knee on his shooting
	// side driven up in front of him.
	fadeOne: {
		...SQUARE,
		off: 0.27,
		land: 0.82,
		knee0: 34,
		dip: 58,
		dipAt: 0.12,
		dipHip: 4,
		dipLean: 11,
		wide: 0.18,
		airKnee: 18,
		airHip: 12,
		airLean: -14,
		kickHip: 44,
		kickKnee: 60,
		kickNear: true,
		curlN: 0,
		curlF: 2,
		landKnee: 36,
		landLean: 2,
		knee1: 28,
	},
};

// Compact, up through the middle of him to a set point over his forehead,
// gone just before the top, the gooseneck held all the way down.
const PURE: JumperRelease = {
	holdSh: 18,
	holdEl: 118,
	pocketSh: -18,
	pocketEl: 112,
	pocketWr: 30,
	liftSh: 70,
	liftEl: 112,
	liftAb: -10,
	setAt: 0.36,
	setHold: 0.02,
	setSh: 124,
	setEl: 62,
	setAb: -12,
	setWr: 72,
	release: 0.47,
	goSh: 158,
	goEl: 14,
	relSh: 152,
	relEl: 6,
	push: false,
	snap: -104,
	holdTo: 0.92,
	guideSh: 136,
	guideEl: 28,
	guideAb: 10,
};
export const RELEASES: Record<ReleaseId, JumperRelease> = {
	pure: PURE,
	// Set lower, in front of his forehead, straight on through it in one
	// motion - and let down sooner.
	quick: {
		...PURE,
		setAt: 0.33,
		setHold: 0,
		setSh: 112,
		setEl: 56,
		release: 0.44,
		holdTo: 0.8,
	},
	// Set high over his head, the arm all but straight up at the top.
	high: {
		...PURE,
		setSh: 136,
		setEl: 64,
		goSh: 167,
		goEl: 8,
		relSh: 166,
		relEl: 3,
		guideSh: 120,
		guideEl: 50,
	},
	// Two motions: up to the set point, a beat there, and on.
	set: { ...PURE, setAt: 0.33, setHold: 0.07, release: 0.5 },
	// A poor shooter's push: up in front of his face, elbow out, both hands
	// on it till late, out at the rim more than up, nothing held.
	push: {
		...PURE,
		pocketSh: 0,
		pocketEl: 104,
		liftSh: 60,
		liftEl: 112,
		liftAb: -2,
		setAt: 0.42,
		setHold: 0.05,
		setSh: 100,
		setEl: 72,
		setAb: 4,
		setWr: 64,
		release: 0.52,
		goSh: 134,
		goEl: 16,
		relSh: 130,
		relEl: 12,
		push: true,
		snap: -30,
		holdTo: 0.6,
		guideSh: 100,
		guideEl: 50,
		guideAb: 6,
	},
};

// In use in the game (built from film - see the top; the old jumpers in
// poses.ts only for a shot staged without one).
export const JUMPER_LIBRARY = true;

// When, through the shot, he leaves the floor, lets it go and lands.
export const jumperTiming = (s: JumperStyle): JumperTiming => ({
	off: BASES[s.base].off,
	land: BASES[s.base].land,
	release: RELEASES[s.release].release,
});
// ... the same, by the picture's name.
export const jumperTimingOf = (anim: JumperAnim): JumperTiming => {
	const [, base, release] = anim.split("_") as [string, BaseId, ReleaseId];
	return jumperTiming({ base, release });
};

// When he starts reaching for the floor - and when he is down on it, into
// his knees.
const reachingAt = (b: JumperBase) => b.land - (b.land - b.off) * 0.1;
const downAt = (b: JumperBase) => Math.min(0.97, b.land + 0.06);

// HIS LEGS through the shot: the keys, each joint it sets.
export const baseKeys = (b: JumperBase): [number, JumperKey][] => {
	const air = (u: number, k: number): JumperKey => {
		// (How far into the kick or split: all of it at the top.)
		const kick = b.split > 0 ? 0 : b.kickHip * k;
		const kickN = b.split > 0 ? -b.split * k : b.kickNear ? kick : 0;
		const kickF = b.split > 0 ? b.split * k : b.kickNear ? 0 : kick;
		const knee = b.kickKnee * k;
		return {
			hipN: b.airHip + kickN,
			kneeN: b.airKnee + (b.kickNear ? knee : 0),
			hipF: b.airHip + kickF,
			kneeF: b.airKnee + (b.kickNear ? 0 : knee),
			lean: b.airLean,
			wide: b.wide - 0.04,
			toe: 1,
		};
	};
	const air0 = b.off + (b.land - b.off) * 0.12;
	const top = b.off + (b.land - b.off) * 0.45;
	const air1 = reachingAt(b);
	return [
		[
			0,
			{
				hipN: 0,
				kneeN: b.knee0,
				hipF: 2,
				kneeF: b.knee0 + 2,
				lean: 8,
				wide: b.wide,
				toe: 0,
			},
		],
		[
			b.dipAt,
			{
				hipN: b.dipHip,
				kneeN: b.dip,
				hipF: b.dipHip,
				kneeF: b.dip + 2,
				lean: b.dipLean,
				wide: b.wide,
				toe: 0,
			},
		],
		// Driving up out of it: legs all but straight, up onto his toes.
		[
			b.off - 0.04,
			{
				hipN: 4,
				kneeN: 16,
				hipF: 4,
				kneeF: 18,
				lean: 7,
				wide: b.wide,
				toe: 0.4,
			},
		],
		[
			b.off,
			{ ...air(b.off, 0), hipN: 2, kneeN: 6, hipF: 2, kneeF: 8, lean: 4 },
		],
		[air0, air(air0, 0.4)],
		[top, air(top, 1)],
		[air1, air(air1, 0.5)],
		// Reaching for the floor, toes first.
		[
			b.land,
			{
				...air(b.land, 0.2),
				kneeN: 12,
				kneeF: 14,
				hipN: 4,
				hipF: 4 + (b.split > 0 ? b.split * 0.6 : 0),
				lean: Math.min(5, b.airLean * 0.5),
				toe: 0,
			},
		],
		[
			downAt(b),
			{
				hipN: 6 - b.split * 0.5,
				kneeN: b.landKnee,
				hipF: 6 + b.split * 0.5,
				kneeF: b.landKnee + 2,
				lean: b.landLean,
				wide: b.wide + 0.02,
				toe: 0,
			},
		],
		[
			1,
			{
				hipN: 0 - b.split * 0.5,
				kneeN: b.knee1,
				hipF: 2 + b.split * 0.5,
				kneeF: b.knee1 + 2,
				lean: 6,
				wide: b.wide,
				toe: 0,
			},
		],
	];
};

// Two sets of keys, each its own joints, as one: every key of either has the
// joints of both, those of the other where it has them then.
const together = (
	a: [number, JumperKey][],
	b: [number, JumperKey][],
): [number, JumperKey][] => {
	const at = (keys: [number, JumperKey][], u: number): JumperKey => {
		let was: JumperKey = {};
		let from = 0;
		for (const [t, k] of keys) {
			const now = { ...was, ...k };
			if (t >= u) {
				if (t === u) {
					return now;
				}
				const w = (u - from) / (t - from);
				const mixed: JumperKey = { ...was };
				for (const j of Object.keys(was) as (keyof JumperKey)[]) {
					mixed[j] = was[j]! + (now[j]! - was[j]!) * w;
				}
				return mixed;
			}
			was = now;
			from = t;
		}
		return was;
	};
	// (Two keys at one time, but for the last of its decimals, are one.)
	const times = [...a, ...b]
		.map(([t]) => t)
		.sort((x, y) => x - y)
		.filter((t, i, all) => i === 0 || t - all[i - 1]! > 1e-6);
	const first = b[0]![0];
	return times.map((t) => [
		t,
		t < first ? at(a, t) : { ...at(a, t), ...at(b, t) },
	]);
};

// HIS ARMS through the shot: the keys, each joint it sets.
export const releaseKeys = (
	r: JumperRelease,
	b: JumperBase,
): [number, JumperKey][] => {
	const setTo = r.setAt + r.setHold;
	// (Gone through the last of the way up to the release.)
	const going = setTo + (r.release - setTo) * 0.5;
	const snapAt = r.release + 0.05;
	const held = Math.max(snapAt + 0.04, r.holdTo);
	// (As far through the time up as it is through the way up: the ball comes up
	// at one speed, not whipped up to his chest and then slowed to the set.)
	const lift = b.dipAt + (r.setAt - b.dipAt) * 0.6;
	const keys: [number, JumperKey][] = [
		[
			0,
			{
				shN: r.holdSh,
				elN: r.holdEl,
				shF: r.holdSh - 2,
				elF: r.holdEl + 4,
				abN: 8,
				abF: 8,
				wrN: 10,
				wrF: 0,
				tuck: 0,
				free: 0,
			},
		],
		// The ball in his shot pocket, at his hip.
		[
			b.dipAt,
			{
				shN: r.pocketSh,
				elN: r.pocketEl,
				abN: 6,
				wrN: r.pocketWr,
				shF: r.pocketSh - 4,
				elF: r.pocketEl + 8,
				abF: 8,
				wrF: 0,
				tuck: 0.4,
				free: 0,
			},
		],
		// Up past his chest, close in to him.
		[
			lift,
			{
				shN: r.liftSh,
				elN: r.liftEl,
				abN: r.liftAb,
				wrN: (r.pocketWr + r.setWr) / 2,
				shF: r.liftSh - 6,
				elF: r.liftEl,
				abF: -4,
				tuck: 1,
			},
		],
		// The set point, the guide hand on the side of the ball.
		[
			r.setAt,
			{
				shN: r.setSh,
				elN: r.setEl,
				abN: r.setAb,
				wrN: r.setWr,
				shF: r.setSh - 6,
				elF: r.setEl - 4,
				abF: -10,
				wrF: 25,
				tuck: 1,
				free: 0,
			},
		],
	];
	if (r.setHold > 0) {
		keys.push([
			setTo,
			{ shN: r.setSh + 2, elN: r.setEl - 3, wrN: r.setWr, free: 0 },
		]);
	}
	keys.push(
		[
			going,
			{
				shN: (r.setSh + r.goSh) / 2 + 3,
				elN: (r.setEl + r.relEl) / 2 - 6,
				wrN: r.setWr - 18,
				free: 0,
			},
		],
		// Let go: up over him, and on out at the rim.
		[
			r.release,
			{
				shN: r.goSh,
				elN: r.goEl,
				abN: r.setAb * 0.6,
				wrN: 14,
				free: r.push ? 0.4 : 1,
				...(r.push ? { shF: r.relSh - 18, elF: 40 } : {}),
			},
		],
		// The snap, and the gooseneck held.
		[
			snapAt,
			{
				shN: r.relSh + 1,
				elN: r.relEl + 1,
				wrN: r.snap * 0.8,
				free: 1,
			},
		],
		[
			held,
			{
				shN: r.relSh - 2,
				elN: r.relEl + 3,
				wrN: r.snap,
			},
		],
		// And down, the shooting arm (the guide hand comes down before it: see
		// guideKeys).
		[
			Math.min(0.99, held + (1 - held) * 0.3),
			{
				shN: r.relSh - 4 - (r.holdTo < b.land ? 30 : 0),
				elN: r.relEl + 4 + (r.holdTo < b.land ? 40 : 0),
				wrN: r.snap * 0.95,
			},
		],
		[
			Math.min(0.995, held + (1 - held) * 0.65),
			{
				shN: r.holdTo < b.land ? 80 : r.relSh - 8,
				elN: r.holdTo < b.land ? 66 : r.relEl + 6,
				abN: r.holdTo < b.land ? 52 : r.setAb * 0.6,
				wrN: r.snap * 0.9,
			},
		],
		[
			1,
			{
				shN: r.holdTo < b.land ? 18 : r.relSh - 12,
				elN: r.holdTo < b.land ? 38 : r.relEl + 8,
				...(r.holdTo < b.land ? { abN: 18 } : {}),
			},
		],
	);
	return together(keys, guideKeys(r, b, snapAt, held));
};

// HIS GUIDE HAND, off the ball: up beside the shooting arm as he hangs, and
// down as he comes down onto the floor - out to his side, its elbow giving,
// not the arm swung down straight out in front of him - over the quarter of
// a second and more an arm takes to come down, before the shooting arm,
// whose follow-through he may hold till he is settled. On its own time, not
// that one's: waiting for it to be done, the guide hand had what was left of
// the shot to get to his side in, a twentieth of a second. (At his legs'
// own keys: no more of them for it.)
const guideKeys = (
	r: JumperRelease,
	b: JumperBase,
	snapAt: number,
	held: number,
): [number, JumperKey][] => {
	return [
		[snapAt, { shF: r.guideSh, elF: r.guideEl, abF: r.guideAb, wrF: 12 }],
		[
			Math.min(held, reachingAt(b)),
			{ shF: r.guideSh - 6, elF: r.guideEl + 4, abF: r.guideAb, wrF: 12 },
		],
		[downAt(b), { shF: 84, elF: 70, abF: 52, wrF: 10 }],
		[1, { shF: 10, elF: 32, abF: 12, wrF: 0 }],
	];
};

// WHICH IS HIS. What the game knows of him, each 0 (next to none) to 1 (as
// good as they come) - see ratings.ts levelOf; nothing known, the stock
// one. `draw` is a number from 0 to 1 that is his own (his pid's), the same
// every game, to tell apart men otherwise alike.
export type ShooterTraits = {
	// How good a shooter: his jumper (fg, tp, ft).
	touch?: number;
	// How tall, how springy, how strong.
	tall?: number;
	spring?: number;
	strong?: number;
};
// Under this a shooter pushes it (see PUSH_BELOW in director.ts, the same).
export const PUSH_FROM = 0.3;
export const STOCK: JumperStyle = { base: "square", release: "pure" };
export const jumperFor = (
	t: ShooterTraits,
	draw: number,
	draw2: number,
	own?: JumperStyle,
): JumperStyle => {
	if (own) {
		return own;
	}
	if (t.touch === undefined) {
		return STOCK;
	}
	if (t.touch < PUSH_FROM) {
		return {
			base: draw2 < 0.6 ? "push" : "split",
			release: "push",
		};
	}
	const tall = t.tall ?? 0.5;
	const spring = t.spring ?? 0.5;
	// His release: a pure shooter's quick or pure, a tall man's high, the
	// rest a set shot as often as not.
	const releases: [ReleaseId, number][] = [
		["pure", 0.3 + 0.8 * t.touch],
		["quick", 0.15 + 0.6 * t.touch * (1 - tall)],
		["high", 0.1 + 0.9 * tall],
		["set", 0.45 * (1 - t.touch)],
	];
	// His legs: straight up and down mostly; the springy kick a leg or sit
	// in the air, the big and strong split their feet.
	const bases: [BaseId, number][] = [
		["square", 1],
		["kick", 0.1 + 0.4 * spring],
		["tuck", 0.05 + 0.35 * spring * (1 - tall)],
		["split", 0.1 + 0.35 * tall * (t.strong ?? 0.5)],
	];
	return { base: pick(bases, draw2), release: pick(releases, draw) };
};
const pick = <T>(odds: [T, number][], r: number): T => {
	const total = odds.reduce((a, [, w]) => a + w, 0);
	let x = r * total;
	for (const [k, w] of odds) {
		x -= w;
		if (x <= 0) {
			return k;
		}
	}
	return odds.at(-1)![0];
};
