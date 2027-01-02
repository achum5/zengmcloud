// THE BODY AND HOW IT MOVES.
//
// A player is a skeleton - hips, knees, shoulders, elbows - posed by a
// handful of joint angles, then turned to face wherever he faces on the floor.
// Angles are in degrees in the plane he faces along: 0 points straight down,
// positive swings forward. A knee bends backward from its thigh, an elbow
// forward from its upper arm. N is his right side (his shooting and dribbling
// hand), F his left.
//
// Everything here is plain arithmetic, so the director and the tests can ask
// where a hand is without a canvas.

import type { Torso } from "./bodyShape.ts";
import {
	atEye,
	CAM_FINGERS_L,
	CAM_LAP_DOWN,
	CAM_REST_FINGERS_L,
	CAM_REST_L,
	camPoint,
	CAM_FINGERS_R,
	CAM_FLARE_L,
	CAM_FLARE_R,
	CAM_WRIST_L,
	CAM_WRIST_R,
	EYE_OF_HEAD,
	lapAt,
} from "./cameraHold.ts";
import {
	IN_HANDS_FINGERS,
	IN_HANDS_FLARE,
	IN_HANDS_WRIST,
	inHandsAt,
	inHandsPoint,
	inHandsWay,
} from "./inHands.ts";
import {
	handDepth,
	handThrough,
	handLies,
	IN_HAND,
	type InHand,
	LIES_LOW,
	LIES_TOP,
	palmDown,
	STROKE,
} from "./bounce.ts";
import { armMoved } from "./contact.ts";
import { HUNG_APART, HUNG_FLARE, hungWrist } from "./hungHold.ts";
import { pow, sameEverywhere, sameLog, samePow } from "./sameMath.ts";
import {
	BACKS,
	CLEAN,
	FORM_IDS,
	type FormId,
	type HeldAnim,
	heldAnim,
	isJumperAnim,
	type JumperAnim,
	jumperAnim,
	jumperKeys,
	type JumperStyle,
	type JumperTiming,
	type LineAnim,
	lineAnim,
	lineHeld,
	lineKeys,
	type ShotKey,
	shotTurn,
} from "./jumpers.ts";
import { type OnFloor, plantedAt as heldFeet } from "./moves/plant.ts";
import type { FingerGrip } from "./handRig.ts";
import type { Moved } from "./moves/read.ts";
import { shoulderRise, shouldersSet } from "./trunk.ts";
import { carriedOn } from "./moves/retarget.ts";

export type Pose = {
	hipN: number;
	kneeN: number;
	hipF: number;
	kneeF: number;
	shN: number;
	elN: number;
	shF: number;
	elF: number;
	lean: number;
	// How far each arm swings out from his side (degrees), and how far apart
	// his feet are spread (feet) - a defensive stance is wide and arms out.
	abN: number;
	abF: number;
	wide: number;
	// And each foot on its own (added to that): stepping out into a stance
	// a foot at a time.
	wideN: number;
	wideF: number;
	// The hand's bend at the wrist, the same way the elbow bends: positive
	// tips the fingers back over the top (a hand cocked under the ball),
	// negative folds them forward and down (a shooter's follow-through).
	wrN: number;
	wrF: number;
	// Holding the ball in both hands, how far his elbows swing out wide
	// (degrees) - a rebounder chinning it, keeping it away from hands.
	flare: number;
	// Each elbow swung out wide of the line from its shoulder to its hand
	// (degrees), the hand where it was - a dribbler's, the ball up high out
	// in front of him: see dribbleArm.
	elbowN: number;
	elbowF: number;
	// How much his hips flex to keep his feet under him as his knees bend
	// (0 to 1): all the way standing or crouched, none mid-stride.
	plant: number;
	// How much of his weight is on a chair (0 to 1): his hips as high as it is,
	// however long his legs are (see satOn).
	seat: number;
	// His elbows tucked in under the ball (0 to 1): a jumper's arms come up
	// in front of his face, not out wide past his head.
	tuck: number;
	// On a jumper, how far his guide hand has come off the ball (0 to 1): on
	// its side as he brings it up, then still in the air beside it while the
	// shooting hand lets it go alone.
	free: number;
	// His toes pointed down (0 to 1): up off the floor in a jump.
	toe: number;
	// And each foot on its own (added to that): up on its toes, pushing off
	// a stride.
	toeN: number;
	toeF: number;
	// Up off the floor, each knee bent that much more (degrees) and each thigh
	// brought up in front of him that much more (degrees): his heels drawn up
	// under him as he hangs. On top of his knee's and his hip's own bend, and
	// not the same thing - bending those brings his hips down over his feet
	// (see skeleton), where this leaves his hips where they are and lifts his
	// feet.
	curlN: number;
	curlF: number;
	raiseN: number;
	raiseF: number;
	// His hips and legs turned under him from the way he faces (degrees,
	// round to his left positive): going one way while he looks another.
	legs: number;
	// And each leg on its own (added to that): turning where he stands, the
	// foot he turns on left where it was, the other stepping round.
	spinN: number;
	spinF: number;
	// And each foot on the floor turned on its own from where its leg points
	// (degrees, the same way round): his foot left pointing where it came
	// down as he turns over it on the run - his knee round with it, his
	// ankle where it is.
	footN: number;
	footF: number;
	// His shoulders turned on his hips about his spine (degrees, round to his
	// left positive), and his upper body tipped to his side (degrees, his left
	// shoulder down positive): a crossover's dip, an arm wrapped behind him.
	twist: number;
	tilt: number;
	// The line across his hips tipped (degrees, his right hip up positive):
	// on the run the hip of the leg swinging through is let down off the one
	// he stands on, every step. And his ribs bent over on his back past what
	// it is tipped (degrees, his left shoulder down positive): his shoulders'
	// line answers his hips', where his back's middle goes neither way much.
	hipTilt: number;
	sideBend: number;
	// (How much those two lines are just so - as men on film have them, see
	// moves/bearing.ts - and not worked out from his back's lean to a side,
	// as in a pose made by hand, 0 to 1: see trunk.ts.)
	lines: number;
	// (How much his shoulders go up with his arms, as a real man's do, and his arms
	// are only as long as they are - see shoulderRise - 0 to 1: in place of a raised
	// arm drawn out longer, see stretchOf.)
	girdle: number;
	// All of him leaning over his feet (degrees): forward (getting going
	// hard: his weight out ahead of them; back, pulling up, they out ahead of
	// it), and over to his left (into a turn to his left). Round the foot
	// he has down - see overFeet.
	pitch: number;
	roll: number;
	// And all of him turned over, his legs with the rest: laid out on the
	// floor on his chest, his side or his back. A turn about the one line
	// (degrees, along each of forward, his left and up), from stood up to how
	// he lies; he rests on whatever of him is lowest - see laidOver.
	layF: number;
	layS: number;
	layU: number;
	// Each hand on his hip, his elbow out to the side (0 to 1); each forearm
	// folded across his chest, the hand at the other arm (0 to 1) - arms
	// crossed; each hand on his knee, bent over (0 to 1); and each fist up
	// by his head with the elbow out level with his shoulder - a flex (0 to
	// 1). (Not angles: worked out from where the hand goes.)
	onHipN: number;
	onHipF: number;
	foldN: number;
	foldF: number;
	// His hands in a T, calling time (0 to 1): his right flat across in
	// front of his face, his left stood up under the middle of it.
	teeN: number;
	teeF: number;
	// Each hand up on top of his head, the elbow out (0 to 1): a chance
	// blown, a play he can't believe.
	onHeadN: number;
	onHeadF: number;
	onKneeN: number;
	onKneeF: number;
	flexN: number;
	flexF: number;
	// Each arm round someone held close in front of him (0 to 1), how far he
	// is pressed in against them (0 at arm's length, his hands on their
	// shoulders, to 1), and a pat on their back: his right hand up off it (0
	// to 1). Where his arms go for it, and how far he bends to them, is
	// worked out from the two of them as they are (see embrace.ts), as is
	// his right hand in another man's (`shake`, 0 to 1).
	hugN: number;
	hugF: number;
	hugIn: number;
	hugPat: number;
	shake: number;
	// His head bowed on his neck (degrees; back, looking up, under 0).
	nod: number;
	// His neck as a man's on film goes with what he does (degrees): on forward
	// past where his lean has it, and over to his left - his face with it.
	neckOn: number;
	neckBy: number;
	// (And on forward with his lean, his face held level: see filmNeck.)
	neckOut: number;
	// Each hand up at his face (0 to 1): over his mouth (`faceHi` 0) or up
	// over his eyes (1) - both, his face in his hands.
	faceN: number;
	faceF: number;
	faceHi: number;
	// Each hand holding a squeeze bottle up to his mouth (0 to 1): out in
	// front of it and a little over it, the spout in his mouth, its end
	// tipped up (see DRINK, benchHeld.ts).
	drinkN: number;
	drinkF: number;
	// Each hand flat on his chest, over his heart (0 to 1).
	heartN: number;
	heartF: number;
	// His hands together in front of him (0 to 1): so far out in front of
	// his chest and up from it (feet - at his chin, pressed together, he
	// prays), and so far apart (clapping, they come together and apart).
	clasp: number;
	claspOut: number;
	claspUp: number;
	claspApart: number;
	// The hands gripping the edge of something in front of him (0 to 1): the
	// fingers over and down the front of it, not up - a lectern's sides (see
	// pressStage.ts).
	claspGrip: number;
	// A camera up to his eye (0 to 1): a photographer's, his right hand round
	// its grip, his left under its lens; or rested on his left thigh, down on
	// a knee between shots, his right hand on its grip, his left laid on it
	// (see cameraHold.ts).
	camera: number;
	cameraLap: number;
	// Something held up in both hands to look at (0 to 1): his phone, his
	// cards - its face to his eyes, its foot in his hands, its middle where
	// claspOut and claspUp put his hands together (see inHands.ts).
	inHands: number;
	// Something held up by its two top corners, hanging from his hands (a
	// jersey by its shoulders): claspOut and claspUp where they are (see
	// hungHold.ts).
	hung: number;
	// His face: grinning (0 to 1), and shouting (0 to 1 - see yellOf in
	// figure.ts).
	grin: number;
	yell: number;
};

// A table of poses, written out in a function run once: the code that puts one
// together is by far more than the table, and a file's own code is held as long
// as the page is - a function's is let go once it has run (3 MB, everywhere a
// game is staged or drawn).
const made = <T>(table: () => T): T => table();

const BASE: Pose = {
	hipN: -6,
	kneeN: 14,
	hipF: 8,
	kneeF: 16,
	shN: 18,
	elN: 38,
	shF: 26,
	elF: 44,
	lean: 6,
	abN: 14,
	abF: 14,
	wide: 0.08,
	wideN: 0,
	wideF: 0,
	wrN: 0,
	wrF: 0,
	flare: 0,
	elbowN: 0,
	elbowF: 0,
	plant: 1,
	seat: 0,
	tuck: 0,
	free: 0,
	toe: 0,
	toeN: 0,
	toeF: 0,
	curlN: 0,
	curlF: 0,
	raiseN: 0,
	raiseF: 0,
	legs: 0,
	spinN: 0,
	spinF: 0,
	footN: 0,
	footF: 0,
	twist: 0,
	tilt: 0,
	hipTilt: 0,
	sideBend: 0,
	lines: 0,
	girdle: 0,
	pitch: 0,
	roll: 0,
	layF: 0,
	layS: 0,
	layU: 0,
	onHipN: 0,
	onHipF: 0,
	foldN: 0,
	teeN: 0,
	teeF: 0,
	onHeadN: 0,
	onHeadF: 0,
	foldF: 0,
	onKneeN: 0,
	onKneeF: 0,
	flexN: 0,
	flexF: 0,
	hugN: 0,
	hugF: 0,
	hugIn: 0,
	hugPat: 0,
	shake: 0,
	nod: 0,
	neckOn: 0,
	neckBy: 0,
	neckOut: 0,
	faceN: 0,
	faceF: 0,
	faceHi: 0,
	drinkN: 0,
	drinkF: 0,
	heartN: 0,
	heartF: 0,
	clasp: 0,
	claspOut: 0.8,
	claspUp: 0,
	claspApart: 0,
	claspGrip: 0,
	camera: 0,
	cameraLap: 0,
	inHands: 0,
	hung: 0,
	grin: 0,
	yell: 0,
};
export const pose = (o: Partial<Pose>): Pose => ({ ...BASE, ...o });

// An overhead pass is let go this far (0 to 1) through his act (see
// passOverhead): his arms come up with it and over, and it leaves his hands
// there, up as high as they go - whenever his act begins and ends (see
// spliceFloor in floor/inGame.ts, and the alley-oop's LOB_WIND and
// LOB_FOLLOW).
export const OVERHEAD_LET = 0.59;
// A flat pass is loaded this far through - and starts there, where there is
// no time to draw the ball back first (see passHands.ts).
export const PASS_LOADED = 0.2;
// (Up there with it from this far through it.)
export const OVERHEAD_UP = 0.38;

// The same pose the other way round: his left doing what his right did.
const SIDES: [keyof Pose, keyof Pose][] = [
	["hipN", "hipF"],
	["kneeN", "kneeF"],
	["shN", "shF"],
	["elN", "elF"],
	["abN", "abF"],
	["wrN", "wrF"],
	["elbowN", "elbowF"],
	["toeN", "toeF"],
	["curlN", "curlF"],
	["raiseN", "raiseF"],
	["wideN", "wideF"],
	["onHipN", "onHipF"],
	["foldN", "foldF"],
	["teeN", "teeF"],
	["onHeadN", "onHeadF"],
	["onKneeN", "onKneeF"],
	["flexN", "flexF"],
	["hugN", "hugF"],
	["faceN", "faceF"],
	["drinkN", "drinkF"],
	["heartN", "heartF"],
];
export const mirror = (q: Pose): Pose => {
	const out = {
		...q,
		twist: -q.twist,
		tilt: -q.tilt,
		hipTilt: -q.hipTilt,
		sideBend: -q.sideBend,
		roll: -q.roll,
		layF: -q.layF,
		layU: -q.layU,
		legs: -q.legs,
		spinN: -q.spinF,
		spinF: -q.spinN,
		footN: -q.footF,
		footF: -q.footN,
	};
	for (const [n, f] of SIDES) {
		out[n] = q[f];
		out[f] = q[n];
	}
	return out;
};

// (Each angle named, not gone through by name: a few hundred of these are made
// for every frame of ten men, and looked up one by one by a name only known as
// it runs, they were most of what a man's pose cost.)
export const lerpPose = (a: Pose, b: Pose, f: number): Pose => {
	// (None of the way: as he is - only his arms easing over, say.)
	if (f === 0) {
		return { ...a };
	}
	return {
		...a,
		hipN: a.hipN + (b.hipN - a.hipN) * f,
		kneeN: a.kneeN + (b.kneeN - a.kneeN) * f,
		hipF: a.hipF + (b.hipF - a.hipF) * f,
		kneeF: a.kneeF + (b.kneeF - a.kneeF) * f,
		shN: a.shN + (b.shN - a.shN) * f,
		elN: a.elN + (b.elN - a.elN) * f,
		shF: a.shF + (b.shF - a.shF) * f,
		elF: a.elF + (b.elF - a.elF) * f,
		lean: a.lean + (b.lean - a.lean) * f,
		abN: a.abN + (b.abN - a.abN) * f,
		abF: a.abF + (b.abF - a.abF) * f,
		wide: a.wide + (b.wide - a.wide) * f,
		wideN: a.wideN + (b.wideN - a.wideN) * f,
		wideF: a.wideF + (b.wideF - a.wideF) * f,
		wrN: a.wrN + (b.wrN - a.wrN) * f,
		wrF: a.wrF + (b.wrF - a.wrF) * f,
		flare: a.flare + (b.flare - a.flare) * f,
		elbowN: a.elbowN + (b.elbowN - a.elbowN) * f,
		elbowF: a.elbowF + (b.elbowF - a.elbowF) * f,
		plant: a.plant + (b.plant - a.plant) * f,
		seat: a.seat + (b.seat - a.seat) * f,
		tuck: a.tuck + (b.tuck - a.tuck) * f,
		free: a.free + (b.free - a.free) * f,
		toe: a.toe + (b.toe - a.toe) * f,
		toeN: a.toeN + (b.toeN - a.toeN) * f,
		toeF: a.toeF + (b.toeF - a.toeF) * f,
		curlN: a.curlN + (b.curlN - a.curlN) * f,
		curlF: a.curlF + (b.curlF - a.curlF) * f,
		raiseN: a.raiseN + (b.raiseN - a.raiseN) * f,
		raiseF: a.raiseF + (b.raiseF - a.raiseF) * f,
		legs: a.legs + (b.legs - a.legs) * f,
		spinN: a.spinN + (b.spinN - a.spinN) * f,
		spinF: a.spinF + (b.spinF - a.spinF) * f,
		footN: a.footN + (b.footN - a.footN) * f,
		footF: a.footF + (b.footF - a.footF) * f,
		twist: a.twist + (b.twist - a.twist) * f,
		tilt: a.tilt + (b.tilt - a.tilt) * f,
		hipTilt: a.hipTilt + (b.hipTilt - a.hipTilt) * f,
		sideBend: a.sideBend + (b.sideBend - a.sideBend) * f,
		lines: a.lines + (b.lines - a.lines) * f,
		girdle: a.girdle + (b.girdle - a.girdle) * f,
		pitch: a.pitch + (b.pitch - a.pitch) * f,
		roll: a.roll + (b.roll - a.roll) * f,
		layF: a.layF + (b.layF - a.layF) * f,
		layS: a.layS + (b.layS - a.layS) * f,
		layU: a.layU + (b.layU - a.layU) * f,
		onHipN: a.onHipN + (b.onHipN - a.onHipN) * f,
		onHipF: a.onHipF + (b.onHipF - a.onHipF) * f,
		foldN: a.foldN + (b.foldN - a.foldN) * f,
		foldF: a.foldF + (b.foldF - a.foldF) * f,
		teeN: a.teeN + (b.teeN - a.teeN) * f,
		teeF: a.teeF + (b.teeF - a.teeF) * f,
		onHeadN: a.onHeadN + (b.onHeadN - a.onHeadN) * f,
		onHeadF: a.onHeadF + (b.onHeadF - a.onHeadF) * f,
		onKneeN: a.onKneeN + (b.onKneeN - a.onKneeN) * f,
		onKneeF: a.onKneeF + (b.onKneeF - a.onKneeF) * f,
		flexN: a.flexN + (b.flexN - a.flexN) * f,
		flexF: a.flexF + (b.flexF - a.flexF) * f,
		hugN: a.hugN + (b.hugN - a.hugN) * f,
		hugF: a.hugF + (b.hugF - a.hugF) * f,
		hugIn: a.hugIn + (b.hugIn - a.hugIn) * f,
		hugPat: a.hugPat + (b.hugPat - a.hugPat) * f,
		shake: a.shake + (b.shake - a.shake) * f,
		nod: a.nod + (b.nod - a.nod) * f,
		neckOn: a.neckOn + (b.neckOn - a.neckOn) * f,
		neckBy: a.neckBy + (b.neckBy - a.neckBy) * f,
		neckOut: a.neckOut + (b.neckOut - a.neckOut) * f,
		faceN: a.faceN + (b.faceN - a.faceN) * f,
		faceF: a.faceF + (b.faceF - a.faceF) * f,
		faceHi: a.faceHi + (b.faceHi - a.faceHi) * f,
		drinkN: a.drinkN + (b.drinkN - a.drinkN) * f,
		drinkF: a.drinkF + (b.drinkF - a.drinkF) * f,
		heartN: a.heartN + (b.heartN - a.heartN) * f,
		heartF: a.heartF + (b.heartF - a.heartF) * f,
		clasp: a.clasp + (b.clasp - a.clasp) * f,
		claspOut: a.claspOut + (b.claspOut - a.claspOut) * f,
		claspUp: a.claspUp + (b.claspUp - a.claspUp) * f,
		claspApart: a.claspApart + (b.claspApart - a.claspApart) * f,
		claspGrip: a.claspGrip + (b.claspGrip - a.claspGrip) * f,
		camera: a.camera + (b.camera - a.camera) * f,
		cameraLap: a.cameraLap + (b.cameraLap - a.cameraLap) * f,
		inHands: a.inHands + (b.inHands - a.inHands) * f,
		hung: a.hung + (b.hung - a.hung) * f,
		grin: a.grin + (b.grin - a.grin) * f,
		yell: a.yell + (b.yell - a.yell) * f,
	};
};

export const keyedPose = (keys: [number, Pose][], u: number): Pose => {
	for (let i = 1; i < keys.length; i++) {
		const [u1, p1] = keys[i]!;
		if (u <= u1) {
			const [u0, p0] = keys[i - 1]!;
			return lerpPose(p0, p1, u1 === u0 ? 1 : (u - u0) / (u1 - u0));
		}
	}
	return keys.at(-1)![1];
};

// Or on a smooth curve through them, not straight from one to the next:
// each angle coming into a key and on out of it at one speed, never past
// it (a monotone cubic - see slopesOf). (Football's acts.)
export const keyedSmooth = (keys: [number, Pose][], u: number): Pose => {
	for (let i = 1; i < keys.length; i++) {
		const [u1, p1] = keys[i]!;
		if (u <= u1) {
			const [u0, p0] = keys[i - 1]!;
			if (u1 === u0) {
				return p1;
			}
			const h = u1 - u0;
			const t = (u - u0) / h;
			const { m0, m1, moves } = curveOf(keys, i - 1);
			const a = (2 * t - 3) * t * t + 1;
			const b = ((t - 2) * t + 1) * t * h;
			const c = (3 - 2 * t) * t * t;
			const d = (t - 1) * t * t * h;
			const out = { ...p0 };
			for (const k of moves) {
				out[k] = a * p0[k] + b * m0[k] + c * p1[k] + d * m1[k];
			}
			return out;
		}
	}
	return keys.at(-1)![1];
};
// How fast each angle goes through each key (a unit of phase): where it
// turns back, or holds, none; otherwise a mean of the way in and the way
// out weighted to the shorter (Fritsch-Carlson, as PCHIP has it - the
// ends from the two ways next to them, no faster than three times the
// one).
// (And which of his angles move at all from each to the next: a move has most of
// a body's eighty where they were, and those are as they are.)
// (Each stretch worked out as he gets to it: a fall off film has seventy keys, and all
// of them at once were a frame late on a phone.)
type Curve = { m0: Pose; m1: Pose; moves: (keyof Pose)[] };
const movesOver = (p0: Pose, p1: Pose, m0: Pose, m1: Pose): (keyof Pose)[] =>
	(Object.keys(p0) as (keyof Pose)[]).filter(
		(k) => p0[k] !== p1[k] || m0[k] !== 0 || m1[k] !== 0,
	);
const curves = new WeakMap<
	[number, Pose][],
	{ slopes: Pose[]; over: Curve[] }
>();
const curveOf = (keys: [number, Pose][], i: number): Curve => {
	let c = curves.get(keys);
	if (!c) {
		c = { slopes: [], over: [] };
		curves.set(keys, c);
	}
	let o = c.over[i];
	if (!o) {
		const m0 = (c.slopes[i] ??= slopeOf(keys, i));
		const m1 = (c.slopes[i + 1] ??= slopeOf(keys, i + 1));
		o = { m0, m1, moves: movesOver(keys[i]![1], keys[i + 1]![1], m0, m1) };
		c.over[i] = o;
	}
	return o;
};
const slopeOf = (keys: [number, Pose][], i: number): Pose => {
	const n = keys.length;
	const out = { ...keys[0]![1] };
	const angles = Object.keys(out) as (keyof Pose)[];
	// (The two ways it is worked out from: into it and out of it, or, at an end, the
	// one next to it and the next one in.)
	const at = i === 0 ? 0 : i + 1 < n ? i - 1 : n - 2;
	const next = i === 0 ? 1 : i + 1 < n ? i : n - 3;
	const [u0, p0] = keys[at]!;
	const [u1, p1] = keys[at + 1]!;
	const [u2, p2] = keys[next] ?? keys[0]!;
	const [u3, p3] = keys[next + 1] ?? keys[0]!;
	const h0 = u1 - u0;
	const h1 = n < 3 ? 0 : u3 - u2;
	const w0 = 2 * h1 + h0;
	const w1 = h1 + 2 * h0;
	for (const k of angles) {
		const d0 = h0 > 0 ? (p1[k] - p0[k]) / h0 : 0;
		const d1 = h1 > 0 ? (p3[k] - p2[k]) / h1 : 0;
		if (i > 0 && i + 1 < n) {
			out[k] = d0 * d1 <= 0 ? 0 : (w0 + w1) / (w0 / d0 + w1 / d1);
			continue;
		}
		const m = ((2 * h0 + h1) * d0 - h0 * d1) / (h0 + h1);
		out[k] =
			n < 3 || h0 + h1 <= 0
				? d0
				: m * d0 <= 0
					? 0
					: d0 * d1 < 0 && Math.abs(m) > 3 * Math.abs(d0)
						? 3 * d0
						: m;
	}
	return out;
};

// Sat down on the floor: legs out in front of him, leaning back on his
// hands. (His ankles lowest, at the floor, sit him on it.)
const SAT_DOWN = pose({
	hipN: 92,
	kneeN: 8,
	hipF: 88,
	kneeF: 20,
	shN: -8,
	elN: 46,
	abN: 30,
	shF: -12,
	elF: 48,
	abF: 30,
	lean: -26,
	wide: 0.5,
	plant: 0,
});
// The same on something hard and flat, both heels on it - a table to be
// treated on, a mat: his knees hardly up off it.
const LEGS_FLAT: Pose = {
	...SAT_DOWN,
	hipN: 93,
	kneeN: 8,
	hipF: 95,
	kneeF: 13,
};
// The dance team's eight counts (see dance). A hand on the hip: the arm
// down and back, bent, the elbow out.
const DANCE: Pose[] = [
	pose({
		shN: 10,
		elN: 20,
		abN: 15,
		shF: 10,
		elF: 20,
		abF: 15,
		kneeN: 30,
		kneeF: 30,
		lean: 6,
	}),
	pose({
		shN: 170,
		elN: 8,
		abN: 10,
		shF: -10,
		elF: 100,
		abF: 45,
		kneeN: 8,
		kneeF: 14,
		tilt: 6,
		twist: 8,
	}),
	pose({
		shN: 10,
		elN: 6,
		abN: 85,
		shF: 10,
		elF: 6,
		abF: 85,
		kneeN: 26,
		kneeF: 26,
	}),
	pose({
		shN: 160,
		elN: 6,
		abN: 35,
		shF: 160,
		elF: 6,
		abF: 35,
		kneeN: 6,
		kneeF: 6,
		lean: -4,
	}),
	pose({
		shN: 70,
		elN: 70,
		abN: -25,
		shF: 70,
		elF: 70,
		abF: -25,
		kneeN: 28,
		kneeF: 28,
		lean: 8,
		tilt: -6,
	}),
	pose({
		shN: -10,
		elN: 100,
		abN: 45,
		shF: 170,
		elF: 8,
		abF: 10,
		kneeN: 14,
		kneeF: 8,
		tilt: -6,
		twist: -8,
	}),
	pose({
		shN: 90,
		elN: 4,
		abN: 10,
		shF: 90,
		elF: 4,
		abF: 10,
		kneeN: 30,
		kneeF: 30,
		lean: 10,
	}),
	pose({
		shN: 172,
		elN: 4,
		abN: 15,
		shF: 172,
		elF: 4,
		abF: 15,
		kneeN: 4,
		kneeF: 4,
		lean: -6,
	}),
];
// Both arms the same way (degrees): raised in front of him, bent at the
// elbow - reaching for a man's hands in front of him.
const arms = (sh: number, el: number) => ({
	shN: sh,
	elN: el,
	abN: 0,
	shF: sh,
	elF: el,
	abF: 0,
});
// Taking a charge: braced for it, chest out and arms in; then going over
// backward, arms flung up.
const CHARGE_BRACE = pose({
	hipN: 10,
	kneeN: 34,
	hipF: 18,
	kneeF: 36,
	shN: 40,
	elN: 124,
	abN: 30,
	shF: 40,
	elF: 124,
	abF: 30,
	lean: -6,
	wide: 0.42,
});
const STARE = pose({
	hipN: -4,
	kneeN: 5,
	hipF: 8,
	kneeF: 14,
	shN: 4,
	elN: 34,
	abN: 24,
	shF: -4,
	elF: 40,
	abF: 26,
	lean: -3,
	wide: 0.42,
	nod: -16,
});
const STARE_IN: Pose = {
	...STARE,
	lean: 7,
	nod: -22,
	shN: -4,
	shF: -10,
	kneeF: 20,
};
const CHARGE_FALLING = pose({
	hipN: 56,
	kneeN: 66,
	hipF: 46,
	kneeF: 58,
	shN: 128,
	elN: 30,
	abN: 30,
	shF: 136,
	elF: 34,
	abF: 30,
	lean: -36,
	wide: 0.46,
	plant: 0,
});
// (And his own way of it: his arms crossed over his chest, kept there
// going down, then out behind him to the floor.)
const CHARGE_BRACE_FOLD = pose({
	...CHARGE_BRACE,
	foldN: 1,
	foldF: 1,
});
const CHARGE_FALLING_FOLD = pose({
	...CHARGE_FALLING,
	shN: 40,
	elN: 124,
	shF: 40,
	elF: 124,
	foldN: 1,
	foldF: 1,
});
const CHARGE_HANDS_BACK = pose({
	...CHARGE_FALLING,
	hipN: 76,
	kneeN: 36,
	hipF: 68,
	kneeF: 40,
	shN: -20,
	elN: 30,
	abN: 34,
	shF: -24,
	elF: 32,
	abF: 34,
	lean: -32,
});
// Sat on the floor, sat up off his hands to give them to a teammate.
const PULLED_SAT = { ...SAT_DOWN, lean: -14 };
// Leaning over a teammate on the floor, both hands out to his: how far over
// (lean), his hips and knees, and his arms (see arms).
const HELPING = (
	lean: number,
	hipN: number,
	kneeN: number,
	hipF: number,
	kneeF: number,
	sh: number,
	el: number,
) =>
	pose({
		hipN,
		kneeN,
		hipF,
		kneeF,
		...arms(sh, el),
		lean,
		wide: 0.34,
	});
// Sat on a chair in the huddle at a break: his thighs out level in front of
// him and his shins straight down, bent forward over them to listen, his
// hands on his knees. (His hips over the seat; his ankles lowest, at the
// floor, sit him at its height - see huddleChairs.)
const CHAIR_SAT = pose({
	hipN: 90,
	kneeN: 90,
	hipF: 94,
	kneeF: 100,
	lean: 24,
	shN: 30,
	elN: 20,
	shF: 28,
	elF: 24,
	abN: 8,
	abF: 8,
	onKneeN: 1,
	onKneeF: 1,
	wide: 0.5,
	plant: 0,
	seat: 1,
});
// On his way down onto it, or up off it: his weight over his feet, his hips
// going back over the seat.
const CHAIR_LOWER = pose({
	hipN: 58,
	kneeN: 74,
	hipF: 60,
	kneeF: 78,
	lean: 30,
	shN: 34,
	elN: 30,
	shF: 32,
	elF: 32,
	abN: 10,
	abF: 10,
	wide: 0.46,
	plant: 0.5,
});
// Set to go up for the tip (see tipSet, tip).
const TIP_READY = pose({
	hipN: 30,
	kneeN: 40,
	hipF: 12,
	kneeF: 40,
	shN: 2,
	elN: 52,
	abN: 10,
	shF: 12,
	elF: 34,
	abF: 20,
	lean: 13,
	nod: -14,
	wide: 0.55,
});
// The official's, the ball up over his forehead in both hands (see toss).
const TOSS_UP = {
	shN: 112,
	elN: 84,
	abN: -20,
	wrN: 66,
	shF: 108,
	elF: 84,
	abF: -2,
	wrF: 16,
	tuck: 0.8,
	nod: -12,
	free: 0,
	kneeN: 6,
	kneeF: 6,
	hipN: 3,
	hipF: 3,
};
// (Up off the one foot, his other knee brought up: see passDump.)
const DUMP_LEGS = { hipN: 78, kneeN: 92, hipF: -10, kneeF: 22, toe: 1 };
const P = made(() => ({
	// Standing easy but live, the way a man spaced out on the floor does:
	// a little sunk at the knees, feet a shade wider than his hips and one
	// a half step ahead, leaning into it, his arms hanging loose at his
	// sides - the upper arm straight down from the shoulder, the elbow a
	// little bent, the hand by the front of his thigh. (NBA men off the ball
	// on broadcast film, the camera solved off the painted lines: the upper
	// arm 1 to 7 degrees back of plumb whatever they lean, the elbow 30 to
	// 40 - ours carried them 25 degrees out in front, hands held out ahead
	// of his hips.)
	ready: pose({
		hipN: 2,
		kneeN: 26,
		hipF: 14,
		kneeF: 28,
		lean: 10,
		shN: -14,
		elN: 30,
		shF: -12,
		elF: 34,
		abN: 14,
		abF: 16,
		wide: 0.36,
	}),
	// Down in a defensive stance: one hand up at the ball, chest high and
	// bent, the other low and out to the side in the lane - not both arms
	// held out flat like a scarecrow.
	stance: pose({
		hipN: 24,
		kneeN: 50,
		hipF: 28,
		kneeF: 54,
		shN: 22,
		elN: 40,
		abN: 32,
		wrN: -6,
		shF: 48,
		elF: 56,
		abF: 18,
		wrF: 16,
		lean: 14,
		wide: 0.85,
	}),
	// Off the ball on defense, with the ball live somewhere else (the new
	// possession sim's men): up on his feet, knees soft, weight on the balls
	// of his feet, his elbows in at his sides and his hands up a little in
	// front of him, live - not sat down in a stance he holds only up on the
	// ball. (NBA defenders off the ball on broadcast film: the upper arm
	// hanging plumb, 3 to 9 degrees either side of it, the elbow 32 to 69,
	// most about 50 - ours held the whole arm out ahead of him, near
	// straight.)
	help: pose({
		hipN: 5,
		kneeN: 16,
		hipF: 11,
		kneeF: 19,
		lean: 7,
		shN: -12,
		elN: 46,
		shF: -10,
		elF: 50,
		abN: 13,
		abF: 15,
		wide: 0.32,
	}),
	// Stood easy, the ball dead - a whistle, a free throw: up straight, his
	// knees all but locked, feet under his hips, arms hanging loose at his
	// sides. (NBA men stood on the lane at a free throw, on broadcast film:
	// lean 1 to 11, most about 3; the upper arms hanging a little behind
	// plumb, 6 to 13 degrees, the elbows given 26 to 35 - ours held the
	// arms a little out in front, near straight.)
	easy: pose({
		hipN: -2,
		kneeN: 6,
		hipF: 4,
		kneeF: 8,
		lean: 3,
		shN: -10,
		elN: 30,
		shF: -9,
		elF: 32,
		abN: 9,
		abF: 9,
		wide: 0.22,
	}),
	// On the lane for the last free throw, the shooter with the ball: bent
	// over in his legs, hands on his knees, watching the rim... (Bent right
	// over at the waist: NBA men on the lane on film lean 48 to 62 degrees,
	// most near 60, hands on or by their knees till it leaves the shooter's
	// hand - ours leant 34.)
	laneWait: pose({
		hipN: 34,
		kneeN: 46,
		hipF: 38,
		kneeF: 50,
		lean: 59,
		shN: 6,
		elN: 8,
		abN: 10,
		shF: 8,
		elF: 8,
		abF: 10,
		onKneeN: 1,
		onKneeF: 1,
		wide: 0.55,
	}),
	// ...and as he goes up into it, hands off them and up in front of his
	// chest, down in his legs - to go as it leaves the shooter's hand.
	laneGo: pose({
		hipN: 26,
		kneeN: 54,
		hipF: 30,
		kneeF: 58,
		lean: 24,
		shN: 18,
		elN: 104,
		abN: 24,
		wrN: 20,
		shF: 18,
		elF: 104,
		abF: 24,
		wrF: 20,
		wide: 0.62,
	}),
	// The ball in both hands, live: knees bent and weight forward, ready
	// to go with it - not stood up straight. In close: his elbows in by his
	// ribs, a touch back, the forearms coming up so the ball's held in to
	// his belly. (NBA tracking, stood holds, SportVU: the ball 0.96 ft from
	// where he stands, the middle of them, its middle 4.3 ft up - ours held
	// it out at arm's length, 1.8 ft out in front of him.)
	hold: pose({
		hipN: -4,
		kneeN: 40,
		hipF: 22,
		kneeF: 42,
		shN: -6,
		elN: 132,
		shF: -10,
		elF: 136,
		lean: 14,
		wide: 0.3,
	}),
	// Just caught: the ball still out in front of his chest, giving with it
	// on its way in to where he holds it - as a catch ends, and the move
	// after it takes the ball the rest of the way in (see blendInto in
	// evaluate.ts), not his arms dropped from up out in front to in by his
	// ribs in the tenth of a second the catch has after the ball gets there.
	gathered: pose({
		hipN: -4,
		kneeN: 40,
		hipF: 22,
		kneeF: 42,
		shN: 36,
		elN: 92,
		shF: 30,
		elF: 98,
		lean: 14,
		wide: 0.3,
	}),
	catch: pose({
		hipN: -8,
		kneeN: 20,
		hipF: 10,
		kneeF: 22,
		shN: 92,
		elN: 26,
		shF: 86,
		elF: 30,
		lean: 6,
	}),
	// Out to his side for one thrown there.
	catchSide: pose({
		hipN: -8,
		kneeN: 26,
		hipF: 14,
		kneeF: 24,
		shN: 84,
		elN: 20,
		abN: 20,
		shF: 86,
		elF: 24,
		abF: -14,
		lean: 8,
		twist: -30,
		tilt: 5,
		wide: 0.3,
	}),
	// Up high for one thrown over the top: both hands up over his head.
	catchHigh: pose({
		hipN: -6,
		kneeN: 14,
		hipF: 8,
		kneeF: 16,
		shN: 150,
		elN: 22,
		shF: 146,
		elF: 26,
		lean: -2,
	}),
	// Down for one bounced to him: knees bent, hands out low in front.
	catchLow: pose({
		hipN: -14,
		kneeN: 40,
		hipF: 16,
		kneeF: 42,
		shN: 42,
		elN: 18,
		shF: 38,
		elF: 22,
		lean: 16,
	}),
	// Stepping into it: the left foot out toward him, the right behind, his
	// chest leaned on over it - the arms driven straight out from his chest
	// at the man, let go a touch under level, his hands as high as his
	// shoulders: the ball comes off his chest, never up past his chin. (Film
	// of a chest pass side on - USA Basketball's passing drills: let go with
	// the arms 14 degrees under level, the ball's middle just under his
	// shoulders, and held there on through, 15 under; the hands as far apart
	// as they were on the ball, not flung out to his sides.)
	passOut: pose({
		hipN: -24,
		kneeN: 16,
		hipF: 38,
		kneeF: 26,
		shN: 78,
		elN: 6,
		abN: -8,
		wrN: -14,
		shF: 76,
		elF: 8,
		abF: -8,
		wrF: -14,
		lean: 17,
		wide: 0.16,
	}),
	// And on through it, the ball gone: the arms held out at the man, the
	// hands come off it to as wide as his shoulders, turned out - thumbs
	// down, palms out (the same film: the arms left out where they let it
	// go, the hands opened, not flung).
	passThrough: pose({
		hipN: -24,
		kneeN: 16,
		hipF: 38,
		kneeF: 26,
		shN: 77,
		elN: 4,
		abN: 2,
		wrN: -24,
		shF: 75,
		elF: 6,
		abF: 2,
		wrF: -24,
		lean: 17,
		wide: 0.16,
	}),
	// Loading a pass: the ball drawn down and back beside his hip in both
	// hands, his shoulders turned with it and his knees bent, the step out to
	// the man coming - then whipped up and out from there. (Broadcast film, 60
	// frames a second: held there a fifth of a second and more, the ball gone
	// a tenth after it starts up.)
	passWind: pose({
		hipN: -10,
		kneeN: 40,
		hipF: 14,
		kneeF: 40,
		shN: 2,
		elN: 92,
		shF: 20,
		elF: 84,
		lean: 13,
		twist: -20,
		wide: 0.26,
	}),
	// A bounce pass let go: arms driven out and down at the floor two thirds
	// of the way to him, over a bent front knee (film side on: let go with
	// the arms a third of the way down from level, the ball at his waist) -
	// then on through, the arms coming back up to 20 degrees under level as
	// the ball goes, the hands as far apart as they were on it.
	passBounceOut: pose({
		hipN: -26,
		kneeN: 30,
		hipF: 42,
		kneeF: 46,
		shN: 57,
		elN: 4,
		abN: -6,
		shF: 55,
		elF: 6,
		abF: -6,
		lean: 21,
	}),
	passBounceOn: pose({
		hipN: -26,
		kneeN: 28,
		hipF: 42,
		kneeF: 44,
		shN: 68,
		elN: 2,
		abN: -6,
		wrN: -18,
		shF: 66,
		elF: 4,
		abF: -6,
		wrF: -18,
		lean: 20,
	}),
	// A pass pushed off the dribble with one hand: the ball come up into his
	// right hand at his side, his palm behind it, wrist cocked back - then
	// the arm driven out at the man, a step into it, the other arm out for
	// balance.
	// (See passNoLook, passBehind and the rest.)
	noLookLoad: pose({
		hipN: -8,
		kneeN: 28,
		hipF: 16,
		kneeF: 30,
		wide: 0.3,
		shN: 12,
		elN: 88,
		abN: 34,
		wrN: 58,
		shF: 34,
		elF: 82,
		abF: 12,
		lean: 12,
		twist: -10,
		tilt: 2,
	}),
	noLookOut: pose({
		hipN: -8,
		kneeN: 28,
		hipF: 16,
		kneeF: 30,
		wide: 0.3,
		shN: 40,
		elN: 14,
		abN: 66,
		wrN: 40,
		shF: 40,
		elF: 80,
		abF: 12,
		lean: 12,
		twist: -2,
		tilt: 4,
	}),
	noLookFlick: pose({
		hipN: -8,
		kneeN: 28,
		hipF: 16,
		kneeF: 30,
		wide: 0.3,
		shN: 44,
		elN: 12,
		abN: 70,
		wrN: -46,
		shF: 40,
		elF: 78,
		abF: 14,
		lean: 12,
		twist: 2,
		tilt: 3,
	}),
	behindStart: pose({
		hipN: -8,
		kneeN: 28,
		hipF: 16,
		kneeF: 30,
		wide: 0.3,
		shN: 22,
		elN: 46,
		abN: 40,
		wrN: 14,
		shF: 34,
		elF: 60,
		abF: 26,
		lean: 12,
		twist: -8,
	}),
	behindWide: pose({
		hipN: -8,
		kneeN: 28,
		hipF: 16,
		kneeF: 30,
		wide: 0.3,
		shN: 4,
		elN: 30,
		abN: 58,
		wrN: 8,
		shF: 32,
		elF: 84,
		abF: 12,
		lean: 9,
		twist: -22,
		tilt: -3,
	}),
	behindRound: pose({
		hipN: -8,
		kneeN: 28,
		hipF: 16,
		kneeF: 30,
		wide: 0.3,
		shN: -46,
		elN: 24,
		abN: 26,
		wrN: 4,
		shF: 32,
		elF: 84,
		abF: 12,
		lean: 8,
		twist: -28,
	}),
	behindOut: pose({
		hipN: -8,
		kneeN: 28,
		hipF: 16,
		kneeF: 30,
		wide: 0.3,
		shN: -50,
		elN: 26,
		abN: -38,
		wrN: -18,
		shF: 32,
		elF: 84,
		abF: 12,
		lean: 6,
		twist: -26,
		tilt: 3,
	}),
	behindFlick: pose({
		hipN: -8,
		kneeN: 28,
		hipF: 16,
		kneeF: 30,
		wide: 0.3,
		shN: -46,
		elN: 34,
		abN: -44,
		wrN: -52,
		shF: 32,
		elF: 84,
		abF: 12,
		lean: 6,
		twist: -20,
		tilt: 3,
	}),
	behindDone: pose({
		hipN: -8,
		kneeN: 28,
		hipF: 16,
		kneeF: 30,
		wide: 0.3,
		shN: -12,
		elN: 26,
		abN: 40,
		wrN: -20,
		shF: 32,
		elF: 84,
		abF: 12,
		lean: 8,
		twist: -10,
	}),
	wrapLoad: pose({
		hipN: 6,
		kneeN: 52,
		hipF: 20,
		kneeF: 58,
		wide: 0.7,
		wideN: 0.3,
		shN: 14,
		elN: 62,
		abN: 48,
		wrN: 30,
		shF: 36,
		elF: 84,
		abF: 14,
		lean: 26,
		twist: -14,
		tilt: -8,
	}),
	wrapOut: pose({
		hipN: 14,
		kneeN: 60,
		hipF: 12,
		kneeF: 50,
		wide: 0.8,
		wideN: 0.5,
		shN: 50,
		elN: 10,
		abN: 60,
		wrN: 4,
		shF: 30,
		elF: 88,
		abF: 14,
		lean: 30,
		twist: 6,
		tilt: -14,
	}),
	wrapHook: pose({
		hipN: 14,
		kneeN: 56,
		hipF: 12,
		kneeF: 46,
		wide: 0.8,
		wideN: 0.5,
		shN: 62,
		elN: 22,
		abN: 42,
		wrN: -48,
		shF: 28,
		elF: 88,
		abF: 14,
		lean: 28,
		twist: 14,
		tilt: -12,
	}),
	whipLoad: pose({
		hipN: -8,
		kneeN: 28,
		hipF: 16,
		kneeF: 30,
		wide: 0.3,
		shN: 58,
		elN: 92,
		abN: 62,
		wrN: 46,
		shF: 40,
		elF: 80,
		abF: 16,
		lean: 8,
		twist: -34,
		tilt: -4,
	}),
	whipOver: pose({
		hipN: -8,
		kneeN: 28,
		hipF: 16,
		kneeF: 30,
		wide: 0.3,
		shN: 92,
		elN: 58,
		abN: 48,
		wrN: 40,
		shF: 40,
		elF: 78,
		abF: 16,
		lean: 12,
		twist: -8,
		tilt: 2,
	}),
	whipOut: pose({
		hipN: -8,
		kneeN: 28,
		hipF: 16,
		kneeF: 30,
		wide: 0.3,
		shN: 104,
		elN: 14,
		abN: 20,
		wrN: 10,
		shF: 30,
		elF: 84,
		abF: 14,
		lean: 16,
		twist: 20,
		tilt: 8,
	}),
	whipThrough: pose({
		hipN: -8,
		kneeN: 28,
		hipF: 16,
		kneeF: 30,
		wide: 0.3,
		shN: 82,
		elN: 10,
		abN: -24,
		wrN: -46,
		shF: 14,
		elF: 80,
		abF: 14,
		lean: 20,
		twist: 34,
		tilt: 10,
	}),
	touchTake: pose({
		hipN: -6,
		kneeN: 24,
		hipF: 12,
		kneeF: 26,
		wide: 0.22,
		shN: 104,
		elN: 44,
		shF: 100,
		elF: 46,
		wrN: 30,
		wrF: 30,
		lean: 6,
	}),
	touchGive: pose({
		hipN: -6,
		kneeN: 28,
		hipF: 14,
		kneeF: 30,
		wide: 0.22,
		shN: 98,
		elN: 62,
		shF: 94,
		elF: 64,
		wrN: 44,
		wrF: 44,
		lean: 5,
	}),
	touchOn: pose({
		hipN: -10,
		kneeN: 22,
		hipF: 18,
		kneeF: 24,
		wide: 0.22,
		shN: 104,
		elN: 22,
		shF: 100,
		elF: 26,
		wrN: 0,
		wrF: 0,
		lean: 10,
	}),
	touchThrough: pose({
		hipN: -10,
		kneeN: 22,
		hipF: 18,
		kneeF: 24,
		wide: 0.22,
		shN: 100,
		elN: 12,
		shF: 96,
		elF: 16,
		abN: 20,
		abF: 20,
		wrN: -34,
		wrF: -34,
		lean: 10,
	}),
	dumpUp: pose({
		...DUMP_LEGS,
		shN: 104,
		elN: 84,
		abN: 14,
		wrN: 40,
		shF: 96,
		elF: 84,
		abF: 12,
		lean: 6,
		twist: -6,
	}),
	dumpShow: pose({
		...DUMP_LEGS,
		shN: 128,
		elN: 58,
		abN: 20,
		wrN: 46,
		shF: 70,
		elF: 88,
		abF: 16,
		lean: 4,
		twist: -4,
	}),
	dumpOut: pose({
		...DUMP_LEGS,
		shN: 66,
		elN: 18,
		abN: 40,
		wrN: 30,
		shF: 50,
		elF: 78,
		abF: 20,
		lean: 14,
		twist: 4,
		tilt: -4,
	}),
	dumpThrough: pose({
		...DUMP_LEGS,
		hipN: 60,
		kneeN: 78,
		shN: 54,
		elN: 16,
		abN: 42,
		wrN: -44,
		shF: 40,
		elF: 72,
		abF: 20,
		lean: 16,
		twist: 8,
		tilt: -4,
	}),
	dumpLand: pose({
		hipN: 22,
		kneeN: 48,
		hipF: 10,
		kneeF: 44,
		wide: 0.4,
		shN: 28,
		elN: 48,
		abN: 26,
		shF: 44,
		elF: 56,
		abF: 22,
		lean: 18,
	}),
	pushLoad: pose({
		hipN: -6,
		kneeN: 32,
		hipF: 14,
		kneeF: 34,
		shN: 18,
		elN: 104,
		abN: 30,
		wrN: 70,
		shF: 30,
		elF: 54,
		abF: 30,
		lean: 12,
		twist: -14,
		wide: 0.3,
	}),
	pushOut: pose({
		hipN: -22,
		kneeN: 18,
		hipF: 34,
		kneeF: 28,
		shN: 96,
		elN: 10,
		abN: 14,
		wrN: 78,
		shF: 36,
		elF: 50,
		abF: 34,
		lean: 16,
		twist: 10,
		wide: 0.18,
	}),
	pushFlick: pose({
		hipN: -22,
		kneeN: 18,
		hipF: 34,
		kneeF: 28,
		shN: 94,
		elN: 6,
		abN: 14,
		wrN: -24,
		shF: 34,
		elF: 50,
		abF: 34,
		lean: 15,
		twist: 10,
		wide: 0.18,
	}),
	// The same pushed at the floor - a bounce pass off the dribble: the arm
	// driven down and out, low over his front knee.
	pushBounceOut: pose({
		hipN: -24,
		kneeN: 30,
		hipF: 40,
		kneeF: 44,
		shN: 54,
		elN: 8,
		abN: 14,
		wrN: 76,
		shF: 34,
		elF: 50,
		abF: 34,
		lean: 24,
		twist: 10,
		wide: 0.2,
	}),
	pushBounceFlick: pose({
		hipN: -24,
		kneeN: 30,
		hipF: 40,
		kneeF: 44,
		shN: 50,
		elN: 4,
		abN: 14,
		wrN: -28,
		shF: 32,
		elF: 50,
		abF: 34,
		lean: 23,
		twist: 10,
		wide: 0.2,
	}),
	// ROUND THE MAN IN FRONT OF HIM (see learned/overTop.ts AROUND): his arm
	// out to his side, clear of him, and the ball let go from out there - his
	// weight over onto that foot - and pushed at the floor the same way.
	sideLoad: pose({
		hipN: -4,
		kneeN: 34,
		hipF: 12,
		kneeF: 34,
		shN: 24,
		elN: 84,
		abN: 46,
		wrN: 68,
		shF: 30,
		elF: 54,
		abF: 30,
		lean: 13,
		twist: -8,
		tilt: 5,
		wide: 0.34,
	}),
	sideOut: pose({
		hipN: -14,
		kneeN: 32,
		hipF: 24,
		kneeF: 24,
		shN: 74,
		elN: 10,
		abN: 48,
		wrN: 74,
		shF: 34,
		elF: 50,
		abF: 32,
		lean: 15,
		twist: 8,
		tilt: 9,
		wide: 0.34,
	}),
	sideFlick: pose({
		hipN: -14,
		kneeN: 32,
		hipF: 24,
		kneeF: 24,
		shN: 72,
		elN: 6,
		abN: 46,
		wrN: -22,
		shF: 32,
		elF: 50,
		abF: 32,
		lean: 14,
		twist: 10,
		tilt: 8,
		wide: 0.34,
	}),
	sideBounceOut: pose({
		hipN: -18,
		kneeN: 42,
		hipF: 30,
		kneeF: 38,
		shN: 46,
		elN: 8,
		abN: 50,
		wrN: 74,
		shF: 32,
		elF: 50,
		abF: 32,
		lean: 22,
		twist: 8,
		tilt: 9,
		wide: 0.36,
	}),
	sideBounceFlick: pose({
		hipN: -18,
		kneeN: 42,
		hipF: 30,
		kneeF: 38,
		shN: 42,
		elN: 4,
		abN: 48,
		wrN: -26,
		shF: 30,
		elF: 50,
		abF: 32,
		lean: 21,
		twist: 10,
		tilt: 8,
		wide: 0.36,
	}),
	// Out the side of him, his arm out from his shoulder.
	wideOut: pose({
		hipN: -10,
		kneeN: 28,
		hipF: 18,
		kneeF: 30,
		shN: 34,
		elN: 12,
		abN: 78,
		wrN: 70,
		shF: 32,
		elF: 52,
		abF: 30,
		lean: 12,
		twist: 6,
		tilt: 8,
		wide: 0.32,
	}),
	wideFlick: pose({
		hipN: -10,
		kneeN: 28,
		hipF: 18,
		kneeF: 30,
		shN: 32,
		elN: 8,
		abN: 80,
		wrN: -20,
		shF: 32,
		elF: 52,
		abF: 30,
		lean: 12,
		twist: 6,
		tilt: 8,
		wide: 0.32,
	}),
	wideBounceOut: pose({
		hipN: -10,
		kneeN: 28,
		hipF: 18,
		kneeF: 30,
		shN: 22,
		elN: 10,
		abN: 58,
		wrN: 68,
		shF: 32,
		elF: 52,
		abF: 30,
		lean: 18,
		twist: 6,
		tilt: 9,
		wide: 0.32,
	}),
	wideBounceFlick: pose({
		hipN: -10,
		kneeN: 28,
		hipF: 18,
		kneeF: 30,
		shN: 18,
		elN: 6,
		abN: 56,
		wrN: -24,
		shF: 32,
		elF: 52,
		abF: 30,
		lean: 17,
		twist: 6,
		tilt: 9,
		wide: 0.32,
	}),
	// An overhead pass: the ball up over his head, then whipped forward. Stood
	// up tall for it, the ball cocked behind his head as high as his arms
	// go - up over the top of a man, not at his face (see OVERHEAD_LET). (His
	// weight back over the foot he throws off: it stays where it is all through
	// it, and the other steps out into the pass.)
	overheadUp: pose({
		hipN: -20,
		kneeN: 14,
		hipF: 10,
		kneeF: 22,
		shN: 174,
		elN: 40,
		shF: 170,
		elF: 44,
		lean: -4,
	}),
	// Let go up over the top: the arms come forward from behind his head,
	// near straight, and the ball leaves his hands up over his forehead, as
	// high as they reach out there - the wrists snapped over - before they
	// follow on through and down. (Stepping into it, that foot off the floor.)
	overheadLet: pose({
		hipN: -22,
		kneeN: 14,
		hipF: 44,
		kneeF: 76,
		shN: 164,
		elN: 8,
		wrN: -20,
		shF: 160,
		elF: 10,
		wrF: -20,
		lean: 2,
	}),
	overheadOut: pose({
		hipN: -16,
		kneeN: 16,
		hipF: 34,
		kneeF: 24,
		shN: 118,
		elN: 4,
		shF: 112,
		elF: 8,
		lean: 12,
	}),
	gather: pose({
		hipN: -14,
		kneeN: 52,
		hipF: 14,
		kneeF: 52,
		shN: 40,
		elN: 95,
		shF: 34,
		elF: 100,
		lean: 10,
	}),
	land: pose({
		hipN: -6,
		kneeN: 40,
		hipF: 14,
		kneeF: 44,
		shN: 34,
		elN: 30,
		shF: 22,
		elF: 36,
		lean: 8,
	}),
	// A rebound pulled down and chinned: feet wide, knees bent, the ball
	// tight under his chin and his elbows out.
	chin: pose({
		hipN: -10,
		kneeN: 42,
		hipF: 12,
		kneeF: 44,
		shN: 0,
		elN: 160,
		shF: 0,
		elF: 160,
		lean: 10,
		wide: 0.55,
		flare: 62,
	}),
	// Dribbling where he stands, low.
	dribbling: pose({
		hipN: -14,
		kneeN: 34,
		hipF: 16,
		kneeF: 36,
		lean: 12,
		shN: 32,
		elN: 18,
		shF: 52,
		elF: 62,
	}),
	// Dribbling where he stands, sizing his man up: down in his legs, the
	// other arm out, bent, between the ball and his man.
	sizeUp: pose({
		hipN: 2,
		kneeN: 58,
		hipF: 30,
		kneeF: 60,
		lean: 17,
		wide: 0.48,
		shN: 32,
		elN: 18,
		// (The other arm low out in front of him, bent, ready - the forearm
		// hanging down and forward from the elbow, the hand out in front of
		// his thigh, as NBA handlers sizing a man up carry it - not up at
		// his man, nor level out in front of his belly.)
		shF: 12,
		elF: 30,
		abF: 18,
	}),
	// Triple threat: caught and facing up, knees bent, the ball on his hip -
	// ready to shoot it, drive it or move it.
	triple: pose({
		hipN: -6,
		kneeN: 62,
		hipF: 16,
		kneeF: 64,
		lean: 28,
		shN: -45,
		elN: 60,
		abN: 15,
		shF: -15,
		elF: 90,
		abF: -30,
		wide: 0.52,
	}),
	// A jab step: his lead foot stabbed out at his man, the ball ripped
	// through low to his hip.
	jabOut: pose({
		hipN: -6,
		kneeN: 58,
		hipF: 54,
		kneeF: 40,
		lean: 30,
		shN: -40,
		elN: 56,
		shF: -12,
		elF: 86,
		abN: 18,
		abF: -30,
		wide: 0.4,
	}),
	// A shot fake: the ball up on his shooting hand toward the set point, as
	// if to shoot - stood up out of his lean, but still down in his legs,
	// ready to go by his man when he bites (as a man faking in motion
	// capture is: CMU 78, trial 22 - his knees still bent 45 degrees under
	// the ball up over his head).
	fakeUp: pose({
		hipN: 6,
		kneeN: 36,
		hipF: 12,
		kneeF: 38,
		lean: 6,
		wide: 0.32,
		shN: 116,
		elN: 56,
		abN: -14,
		wrN: 70,
		shF: 108,
		elF: 64,
		abF: -10,
		wrF: 20,
		tuck: 1,
	}),
	// Clapping for the ball: hands apart, and together.
	clapOpen: pose({
		shN: 70,
		elN: 56,
		abN: 18,
		shF: 70,
		elF: 56,
		abF: 18,
		lean: 2,
	}),
	clapShut: pose({
		shN: 72,
		elN: 52,
		abN: -10,
		shF: 72,
		elF: 52,
		abF: -10,
		lean: 2,
	}),
}));

// Hands up as a target for a pass on its way: out in front of him over his
// belt, fingers up, palms to the ball, a ball and a half apart. (The catches off
// film - see targetAt: 19 inches in front of his hips, 10 to 14 over them, 16
// apart. Ours were 30 apart and as high as his chest.)
const TARGET: Partial<Pose> = {
	shN: 44,
	elN: 74,
	shF: 38,
	elF: 78,
	abN: 6,
	abF: 6,
	wrN: 50,
	wrF: 50,
};

type RunMode =
	| "run"
	| "jog"
	| "sprint"
	| "dribble"
	| "dribbleWalk"
	| "back"
	| "slide"
	| "walk"
	| "carry"
	| "drift"
	| "shuffle"
	| "sideStep"
	| "closeout"
	| "backWalk"
	| "shakeWalk";
// A defensive slide: how far he goes each step-and-close (feet), and how
// far apart his feet are, closed up (see "shuffle").
const SLIDE_STRIDE = 1.8;
export const SLIDE_NARROW = 0.2;
// (And how far each foot is turned out - degrees: 14 caught on the
// defender, a little less here so a foot down turned with his hips stays
// short of how far a foot turns - see evaluate.ts FOOT_MOST.)
const SLIDE_TOE = 10;
// HOW HE RUNS - AND WALKS.
//
// The way a body really goes: each foot planted while it is down, going
// back under him exactly as fast as he goes forward, so it never skates -
// rolling up onto its toes to push off - then folding up behind him, the
// knee driven through and the foot reached out and pulled back to land. His
// hips sink over each planted foot and spring up off it (on a run, up off
// the floor between steps), and his arms swing against his legs. Worked out
// on a typical player's legs: anybody else's are the same in proportion.
type Gait = {
	// Feet a stride (a step of each foot): the anim's.
	stride: number;
	// How much of a stride each foot is down: over half a walk (a foot always
	// down), under half a run.
	duty: number;
	// How far ahead of his hips a foot lands, as a share of how far it goes
	// back under him while it is down.
	ahead: number;
	// How high his hips ride (feet, on legs that stand them GAIT_LEGS up: as
	// much of the way up on longer or shorter ones - see hipsAt), and how far
	// they rise and fall each step: lowest over the planted foot, or
	// - negative, walking - highest, vaulting over it.
	hips: number;
	bob: number;
	// How far through its time down a heel comes up, and how far up onto its
	// toes the foot has rolled as it leaves the floor (degrees: as high as a
	// foot all in one piece would have it so far over - bent at the ball, its
	// heel is further over than that, and further on).
	flat: number;
	roll: number;
	// Through the swing, keys of how far through it, hip and knee - the first
	// key's hip and knee from where they were as the foot left the floor.
	swing: [number, number, number][];
	// Forward lean; how far the arms swing forward and back (degrees, about
	// his side), the elbow's bend and how much more it bends in front; his
	// shoulders turned with them; and his feet's spread.
	lean: number;
	armFwd: number;
	armBack: number;
	elbow: number;
	pump: number;
	twist: number;
	wide: number;
	// How far out from his sides his arms are held (degrees; 10, unsaid).
	ab?: number;
	// When through the stride his right arm is furthest back (unsaid, 0.03:
	// as his right foot lands, a beat behind - a walk's). Running, a little
	// before it lands: each arm swings against its own leg's thigh.
	armAt?: number;
};
type GaitMode =
	| "run"
	| "jog"
	| "sprint"
	| "dribble"
	| "dribbleWalk"
	| "dribbleStroll"
	| "walk"
	| "carry"
	| "drift"
	| "backpedal"
	| "backWalk"
	| "chop";
// Giving ground in his stance (see "back"): feet a stride.
const BACKPEDAL_STRIDE = 3.8;
// Walking backward up on his feet (see "backWalk"): feet a stride.
const BACK_WALK_STRIDE = 3.4;
const GAITS: Record<GaitMode, Gait> = {
	// (As people run - fit to motion capture, nine strides at 11-14 ft/s
	// (CMU subjects 9 and 16; tools/court3d-mocap): off the floor on a
	// straight back leg, the heel folding up behind him as soon as it is up
	// and the thigh coming through; leaning into it; his arms bent past a
	// right angle, swinging less than his legs do, each against its own
	// leg's thigh - so a little ahead of a walk's. (The swing's first keys
	// come sooner than the fit had them - its foot was off the floor once
	// the ball of it was, the toes still pushing: so it had the leg go on
	// back straight after it was up, a kick back through the air that no
	// runner makes. Likewise each running gait's.) Bent further over at the
	// waist than the capture's lab runners: NBA players running the floor in
	// a game, off broadcast film with the camera solved off the painted
	// lines, lean 22 to 28 degrees at 10 to 18 ft/s - the capture's 14 had
	// him stood up running. Likewise the jog and the sprint.)
	run: {
		stride: 8.6,
		duty: 0.3,
		ahead: 0.28,
		hips: 2.72,
		bob: 0.16,
		flat: 0.45,
		roll: 32,
		swing: [
			[0.1, -3, 16],
			[0.25, -14, 68],
			[0.4, 6, 96],
			[0.55, 26, 108],
			[0.7, 40, 86],
			[0.85, 36, 42],
		],
		lean: 22,
		armFwd: 13,
		armBack: 33,
		elbow: 100,
		pump: 12,
		twist: 9,
		armAt: -0.14,
		wide: -0.04,
	},
	sprint: {
		stride: 12.4,
		duty: 0.25,
		ahead: 0.27,
		hips: 2.72,
		bob: 0.14,
		flat: 0.4,
		roll: 35,
		swing: [
			[0.1, 0, 22],
			[0.25, -22, 76],
			[0.4, 8, 118],
			[0.55, 40, 126],
			[0.7, 62, 96],
			[0.85, 60, 50],
		],
		lean: 24,
		armFwd: 56,
		armBack: 46,
		elbow: 84,
		pump: 16,
		twist: 10,
		armAt: -0.14,
		wide: -0.06,
	},
	// (The run's way, easier - fit to motion capture at 9 ft/s: his arms
	// held back, swinging little.)
	jog: {
		stride: 6.2,
		duty: 0.34,
		ahead: 0.28,
		hips: 2.78,
		bob: 0.16,
		flat: 0.5,
		roll: 27,
		swing: [
			[0.1, -2, 14],
			[0.25, -12, 62],
			[0.4, 6, 92],
			[0.55, 24, 104],
			[0.7, 36, 86],
			[0.85, 32, 46],
		],
		lean: 18,
		armFwd: -5,
		armBack: 33,
		elbow: 100,
		pump: 10,
		twist: 8,
		armAt: -0.14,
		wide: -0.02,
	},
	// (Pushing it up the floor - fit to motion capture of a speed dribble at
	// 13-14 ft/s (CMU subject 78): lower than a run, longer through the
	// legs, leaning well into it, his shoulders turning with it. See
	// dribbleArm for the ball. His hips ride higher and spring more than the
	// capture's: NBA handlers bringing it up, measured off broadcast film,
	// bend about 50 degrees over the planted foot and leave it on a near
	// straight leg. And the other arm carried bent about a right angle, the
	// hand by his hip, swinging a little with his stride - as NBA guards
	// pushing it carry it off broadcast film: the capture's drove it well back
	// behind him, all but straight, 61 degrees - a sprinter's without the
	// ball.) Leant over it as NBA guards pushing it are, off broadcast film
	// with the camera solved off the painted lines: 30 to 38 degrees at 15 to
	// 18 ft/s, more getting going (see DRIVE_LEAN) - the capture's 20 had him
	// stood up over it. Whether or not a man is in front of him (see
	// attacking).
	dribble: {
		stride: 8.2,
		duty: 0.33,
		ahead: 0.28,
		hips: 2.66,
		bob: 0.2,
		flat: 0.45,
		roll: 30,
		swing: [
			[0.1, -4, 14],
			[0.25, -22, 66],
			[0.4, 0, 101],
			[0.55, 25, 111],
			[0.7, 45, 87],
			[0.85, 44, 43],
		],
		lean: 28,
		armFwd: 14,
		armBack: 28,
		elbow: 84,
		pump: 10,
		twist: 10,
		armAt: -0.18,
		wide: 0,
		ab: 12,
	},
	dribbleWalk: {
		stride: 4.4,
		duty: 0.6,
		ahead: 0.4,
		hips: 2.6,
		bob: -0.06,
		flat: 0.55,
		roll: 21,
		// (Low in his legs, the foot is carried clear of the floor, coming down
		// onto it at the end - not skimming it through the second half.)
		swing: [
			[0.12, 4, 18],
			[0.36, 22, 79],
			[0.66, 47, 76],
			[0.88, 49, 51],
		],
		// (Bent well over the ball, as a man dribbling it at a walk in motion
		// capture is - CMU 6, trial 12: 25 to 30 degrees at 4 ft/s.)
		lean: 22,
		armFwd: 16,
		armBack: 12,
		elbow: 40,
		pump: 8,
		twist: 3,
		wide: 0.16,
	},
	// Walking it up easy, nobody near him (see easy): a walk - a 2K26 walk-up,
	// stood up tall on easy, all but straight legs - on dribbleWalk's beat
	// and stride, so his feet keep to the floor whichever way he is about it.
	dribbleStroll: {
		stride: 4.4,
		duty: 0.6,
		ahead: 0.39,
		hips: 2.84,
		bob: -0.1,
		flat: 0.5,
		roll: 26,
		swing: [
			[0.12, 3, 16],
			[0.36, 16, 44],
			[0.66, 28, 24],
			[0.88, 26, 6],
		],
		lean: 4,
		armFwd: 14,
		armBack: 14,
		elbow: 14,
		pump: 8,
		twist: 3,
		wide: 0.06,
		ab: 2,
	},
	// (As a player walks - a 2K26 walk: his arms hanging loose at his
	// sides, close in, swinging a little; the foot carried through just
	// clear of the floor. His hips no higher: his leg reaches the floor
	// where his foot lands as it is. NBA men walking about with the ball
	// dead, on broadcast film, at 2.5 to 3 ft/s: up straight, lean -2 to
	// 10, most 2 or 3 - as ours; the arms swinging from about 5 degrees in
	// front of plumb to 25 behind it, the elbows given about 25 - ours swung
	// 14 either way, near straight.)
	walk: {
		stride: 4.8,
		duty: 0.6,
		ahead: 0.4,
		hips: 2.86,
		bob: -0.1,
		flat: 0.5,
		roll: 26,
		swing: [
			[0.12, 3, 16],
			[0.36, 16, 44],
			[0.66, 28, 24],
			[0.88, 26, 6],
		],
		lean: 3,
		armFwd: 5,
		armBack: 25,
		elbow: 24,
		pump: 8,
		twist: 3,
		wide: 0.02,
		ab: 0,
	},
	carry: {
		stride: 4.6,
		duty: 0.6,
		ahead: 0.4,
		hips: 2.84,
		bob: -0.08,
		flat: 0.5,
		roll: 24,
		swing: [
			[0.12, 4, 20],
			[0.36, 12, 62],
			[0.66, 28, 36],
			[0.88, 27, 10],
		],
		lean: 6,
		armFwd: 0,
		armBack: 0,
		elbow: 0,
		pump: 0,
		twist: 0,
		wide: 0.04,
	},
	drift: {
		stride: 3.8,
		duty: 0.6,
		ahead: 0.4,
		hips: 2.66,
		bob: -0.05,
		flat: 0.55,
		roll: 20,
		swing: [
			[0.12, 4, 18],
			[0.36, 24, 77],
			[0.66, 44, 72],
			[0.88, 45, 51],
		],
		lean: 9,
		armFwd: 0,
		armBack: 0,
		elbow: 0,
		pump: 0,
		twist: 0,
		wide: 0.1,
	},
	// Low, short steps - played backward (see "back").
	backpedal: {
		stride: BACKPEDAL_STRIDE,
		duty: 0.58,
		ahead: 0.27,
		// (Down in his stance as NBA defenders are in a game - knees bent
		// 40-55 degrees off broadcast film - not squatted past a right angle.
		// And bent over at the waist as they are, up on their man: 29 to 37
		// degrees, off film with the camera solved off the painted lines.)
		hips: 2.62,
		bob: -0.04,
		flat: 0.5,
		roll: 24,
		// (Run backward, the end of the swing is the start: the foot picked
		// up off the floor in front of him, not dragged back along it.)
		swing: [
			[0.12, 2, 16],
			[0.36, 16, 72],
			[0.66, 42, 78],
			[0.88, 46, 64],
		],
		lean: 30,
		armFwd: 0,
		armBack: 0,
		elbow: 0,
		pump: 0,
		twist: 0,
		wide: 0.72,
	},
	// Walking backward, up on his feet - easing off from the ball while he
	// watches it, a defender off the ball sinking back toward the rim: not
	// down in a backpedal. Short steps, the foot picked up in front of him
	// and set down behind (see "backpedal"), his arms easy at his sides.
	backWalk: {
		stride: BACK_WALK_STRIDE,
		duty: 0.62,
		ahead: 0.36,
		hips: 2.84,
		bob: -0.05,
		flat: 0.5,
		roll: 20,
		swing: [
			[0.12, 2, 14],
			[0.36, 12, 46],
			[0.66, 26, 42],
			[0.88, 28, 24],
		],
		lean: 5,
		armFwd: 6,
		armBack: 6,
		elbow: 20,
		pump: 4,
		twist: 2,
		wide: 0.08,
		ab: 12,
	},
	// Closing out on a shooter: short, choppy steps, sat down in his legs.
	chop: {
		stride: 2.6,
		duty: 0.55,
		ahead: 0.24,
		hips: 2.5,
		bob: -0.03,
		flat: 0.5,
		roll: 24,
		swing: [
			[0.12, 2, 16],
			[0.36, 19, 80],
			[0.66, 44, 84],
			[0.88, 46, 64],
		],
		lean: 16,
		armFwd: 0,
		armBack: 0,
		elbow: 0,
		pump: 0,
		twist: 0,
		wide: 0.5,
	},
};
export const isGait = (mode: string): mode is GaitMode => mode in GAITS;

// A leg through its stride (`phi`, 0 as the foot lands): hip and knee, how
// high the ankle is off the floor (feet), and the foot rolled onto its toes
// (0 to 1, as `toe`).
type Leg = { hip: number; knee: number; z: number; toe: number };
type GaitFit = {
	b: Body;
	// Where the leg is as the foot leaves the floor and as it lands, and how
	// fast its angles are going there (degrees through the whole swing).
	off: Leg;
	land: Leg;
	hipKeys: [number, number][];
	kneeKeys: [number, number][];
	hipOut: number;
	kneeOut: number;
	hipIn: number;
	kneeIn: number;
};
// The foot pointed down as `toe` 1 (see skeleton).
export const POINT = 55;
// HIS FOOT IS ALL ONE PIECE from his ankle to his toe joint, TOE_JOINT of
// his foot ahead of it and so far down from it (toeDrop): his ankle is up
// where a man's is, over the top of his shoe's tongue, his toes' joint down
// in the front of it. So his foot level on the floor, the line from the one
// to the other slopes (footSlope) - and pointed, all of it turns, about his
// ankle or about his toes, whichever stays put.
export const TOE_JOINT = 0.72;
const toeDrop = (b: Body) => b.ankleH - b.ankleR;
export const footSlope = (b: Body) =>
	Math.atan2(toeDrop(b), b.foot * TOE_JOINT);
// (The same, as so far along and down of each foot of that line: any man's.)
export const footWay = (): readonly [on: number, down: number] => {
	const on = ATHLETE.foot * TOE_JOINT;
	const down = ATHLETE.ankle - ATHLETE.ankleR;
	const long = Math.sqrt(on * on + down * down);
	return [on / long, down / long];
};
// (How much higher his ankle is, his foot up so far on his toes, radians.)
const heelRise = (b: Body, a: number) =>
	b.foot * TOE_JOINT * Math.sin(a) + toeDrop(b) * (Math.cos(a) - 1);
// (His toe joint off an ankle at E, his foot pointed down so far from level
// (radians), the way (df, ds) goes along the floor - and no lower than it is
// on it, his foot flat.)
const toeOff = (b: Body, E: V3, point: number, df: number, ds: number): V3 => {
	const toe = b.foot * TOE_JOINT;
	const drop = toeDrop(b);
	const c = Math.cos(point);
	const sn = Math.sin(point);
	const on = toe * c - drop * sn;
	const under = Math.max(0, b.ankleR - (E.u - drop));
	return v3(
		E.f + on * df,
		E.s + on * ds,
		E.u - drop * c - toe * sn + under * (1 - sn),
	);
};
// HIS FOOT BENDS AT THE BALL. A man's heel comes up off the floor over the
// ball of his foot, his toes lying flat on it: a shoe tipped up onto its toe
// cap like a board is nobody's. BALL of the way from his ankle to his toe
// joint (where his shoe is widest, and a man's toes hinge).
export const BALL = 0.65;
// (The middle of the ball of his foot off the floor, his foot flat on it: by
// how long his foot is.)
const BALL_UP = 0.1633;
const ballH = (b: Body) => b.foot * BALL_UP;
// How far over a foot is pitched with his heel up so high, and how far ahead
// his ankle comes over his toes: his toes flat on the floor at first, his
// foot rolling on over the ends of them only as his heel comes right up - so
// that they bend 43 degrees at the most, then less again as he goes off
// them, as runners' in their shoes do (44.7, give or take 8: Zhang et al.
// 2022, dual fluoroscopy). (His toes up off the floor themselves from
// TOES_LIFT.from degrees of it on, that much more of it from there.)
const TOES_LIFT = { from: 22, by: 0.00032 } as const;
const toesLift = (pitch: number) => {
	// (Multiplied out: a power is each browser's own - see sameMath.ts.)
	const up = Math.max(0, pitch - TOES_LIFT.from);
	return TOES_LIFT.by * up * up * up;
};
// (Worked out once, his heel up a HEEL_UP'th of the way at a time: feet are
// all in one proportion. Up to HEEL_ON degrees so, then on up to standing
// straight up on the ends of his toes.)
const HEEL_UP = 64;
const HEEL_ON = 70;
let heelUps:
	| { most: number; pitch: Float64Array; over: Float64Array }
	| undefined;
const heelUp = (b: Body, of: "pitch" | "over", up: number): number => {
	if (!heelUps) {
		const foot = b.foot * TOE_JOINT;
		const back = BALL * foot;
		const on = foot - back;
		const ball = ballH(b);
		const drop = b.ankleH - ball;
		const at = (deg: number, toes: number) => {
			const a = deg * RAD;
			const t = toes * RAD;
			return [
				on * Math.sin(t) +
					ball * Math.cos(t) +
					back * Math.sin(a) +
					drop * Math.cos(a) -
					b.ankleH,
				foot -
					on * Math.cos(t) +
					ball * Math.sin(t) -
					back * Math.cos(a) +
					drop * Math.sin(a),
			] as const;
		};
		const top = foot + b.ankleR - b.ankleH;
		const pitch = new Float64Array(HEEL_UP + 2);
		const over = new Float64Array(HEEL_UP + 2);
		const last = at(HEEL_ON, toesLift(HEEL_ON));
		let deg = 0;
		for (let i = 1; i < pitch.length; i++) {
			const u = (top * i) / HEEL_UP;
			while (deg < HEEL_ON && at(deg, toesLift(deg))[0] < u) {
				deg += 0.02;
			}
			const more = Math.min(1, (u - last[0]) / (top - last[0]));
			pitch[i] = deg < HEEL_ON ? deg : HEEL_ON + (90 - HEEL_ON) * more;
			over[i] =
				(deg < HEEL_ON
					? at(deg, toesLift(deg))[1]
					: last[1] + (foot + ball - last[1]) * more) / b.H;
		}
		heelUps = { most: top / b.H, pitch, over };
	}
	const table = heelUps[of];
	const x = Math.min(1, Math.max(0, up / (heelUps.most * b.H))) * HEEL_UP;
	const i = Math.floor(x);
	return (
		(table[i]! + (table[i + 1]! - table[i]!) * (x - i)) *
		(of === "over" ? b.H : 1)
	);
};
// Hip and knee to put the ankle `f` ahead of the hip and `u` up from it
// (negative, below).
const legTo = (
	b: Body,
	f: number,
	u: number,
	T: number = b.thigh,
	S: number = b.shin,
) => {
	const d = Math.max(1e-6, Math.min(Math.hypot(f, u), (T + S) * 0.9995));
	const inner = Math.acos(
		Math.max(-1, Math.min(1, (T * T + S * S - d * d) / (2 * T * S))),
	);
	const beta = Math.acos(
		Math.max(-1, Math.min(1, (T * T + d * d - S * S) / (2 * T * d))),
	);
	return {
		hip: (Math.atan2(f, -u) + beta) / RAD,
		knee: 180 - inner / RAD,
	};
};
// The hips' height through a leg's stride (the same for both legs: a step
// is half a stride), a typical player's: as straight in the leg as the gait
// was measured, however long his legs are.
const GAIT_LEGS = 2.925;
let longer = 0;
const hipsBy = (hips: number, bob: number, duty: number, phi: number) =>
	hips * (longer ||= bodyOf().hipH / GAIT_LEGS) -
	(bob / 2) * Math.cos(2 * Math.PI * (2 * phi - duty));
const hipsAt = (g: Gait, phi: number) => hipsBy(g.hips, g.bob, g.duty, phi);
// A foot while it is down: going back under him, and late on up onto its
// toes - the toes staying put on the floor as the heel comes up, his ankle
// on ahead over them as far as a foot bent at the ball has it (see heelUp).
const plantedAt = (g: Gait, b: Body, phi: number): Leg => {
	const toe = b.foot * TOE_JOINT;
	const drop = toeDrop(b);
	const r = Math.max(0, Math.min(1, (phi / g.duty - g.flat) / (1 - g.flat)));
	const z = heelRise(b, g.roll * RAD) * r * r;
	// (Pointed as far as has his ankle that high over his toes.)
	const point = Math.max(
		0,
		Math.asin(Math.min(1, (z + drop) / Math.hypot(toe, drop))) - footSlope(b),
	);
	const f = g.ahead * g.stride * g.duty - g.stride * phi + heelUp(b, "over", z);
	// (Onto the hip and knee worked out for it, made just now.)
	const leg = legTo(b, f, z + b.ankleH - hipsAt(g, phi)) as Leg;
	leg.z = z;
	leg.toe = point / RAD / POINT;
	return leg;
};
const fits = new Map<GaitMode, GaitFit>();
const gaitFit = (mode: GaitMode): GaitFit => {
	let fit = fits.get(mode);
	if (!fit) {
		const g = GAITS[mode];
		const b = bodyOf();
		const off = plantedAt(g, b, g.duty);
		const land = plantedAt(g, b, 0);
		const e = 1e-4;
		const before = plantedAt(g, b, g.duty - e);
		const after = plantedAt(g, b, e);
		const span = (1 - g.duty) / e;
		const [first, ...rest] = g.swing;
		fit = {
			b,
			off,
			land,
			hipKeys: [
				[0, off.hip],
				[first![0], off.hip + first![1]],
				...rest.map((k): [number, number] => [k[0], k[1]]),
				[1, land.hip],
			],
			kneeKeys: [
				[0, off.knee],
				[first![0], off.knee + first![2]],
				...rest.map((k): [number, number] => [k[0], k[2]]),
				[1, land.knee],
			],
			hipOut: (off.hip - before.hip) * span,
			kneeOut: (off.knee - before.knee) * span,
			hipIn: (after.hip - land.hip) * span,
			kneeIn: (after.knee - land.knee) * span,
		};
		fits.set(mode, fit);
	}
	return fit;
};
// Smoothly through keys (Catmull-Rom), going `out` at the first and `into`
// the last as fast as given.
const spline = (
	keys: [number, number][],
	s: number,
	out: number,
	into: number,
): number => {
	let i = 0;
	while (i < keys.length - 2 && s > keys[i + 1]![0]) {
		i++;
	}
	const [s0, v0] = keys[i]!;
	const [s1, v1] = keys[i + 1]!;
	const h = s1 - s0;
	const t = (s - s0) / h;
	const t2 = t * t;
	const t3 = t2 * t;
	return (
		(2 * t3 - 3 * t2 + 1) * v0 +
		(t3 - 2 * t2 + t) * h * splineSlope(keys, i, out, into) +
		(-2 * t3 + 3 * t2) * v1 +
		(t3 - t2) * h * splineSlope(keys, i + 1, out, into)
	);
};
// (How steep the spline is at its `j`th key.)
const splineSlope = (
	keys: [number, number][],
	j: number,
	out: number,
	into: number,
): number =>
	j === 0
		? out
		: j === keys.length - 1
			? into
			: (keys[j + 1]![1] - keys[j - 1]![1]) /
				(keys[j + 1]![0] - keys[j - 1]![0]);
const legAt = (mode: GaitMode, phi: number): Leg => {
	const g = GAITS[mode];
	const fit = gaitFit(mode);
	if (phi < g.duty) {
		return plantedAt(g, fit.b, phi);
	}
	const s = (phi - g.duty) / (1 - g.duty);
	const hip = spline(fit.hipKeys, s, fit.hipOut, fit.hipIn);
	const knee = spline(fit.kneeKeys, s, fit.kneeOut, fit.kneeIn);
	const { b } = fit;
	const u =
		-b.thigh * Math.cos(hip * RAD) - b.shin * Math.cos((hip - knee) * RAD);
	// The foot pointed as it came off the floor, then square with his shin
	// - hanging toes down as his heel comes up behind him, level to land.
	const w = Math.min(1, s / 0.2);
	const square = Math.max(0, Math.min(1, (knee - hip + 10) / POINT));
	return {
		hip,
		knee,
		z: hipsAt(g, phi) + u - b.ankleH,
		toe: fit.off.toe + (square - fit.off.toe) * w,
	};
};
const frac = (x: number) => x - Math.floor(x);
// How high off the floor he is (feet), `ph` through a stride: his lower
// ankle's height (see skeleton, which puts it on the floor).
const gaitLift = (mode: GaitMode, ph: number): number =>
	Math.min(legAt(mode, frac(ph)).z, legAt(mode, frac(ph + 0.5)).z);
const gaitPose = (mode: GaitMode, ph: number): Pose => {
	const g = GAITS[mode];
	const r = legAt(mode, frac(ph));
	const l = legAt(mode, frac(ph + 0.5));
	// How far forward his right arm is (-1 to 1): back as his right foot
	// lands, forward as his left does - a beat behind his legs.
	const a = -Math.cos(2 * Math.PI * (ph - (g.armAt ?? 0.03)));
	const mid = (g.armFwd - g.armBack) / 2;
	const amp = (g.armFwd + g.armBack) / 2;
	return pose({
		hipN: r.hip,
		kneeN: r.knee,
		hipF: l.hip,
		kneeF: l.knee,
		toeN: r.toe,
		toeF: l.toe,
		lean: g.lean,
		wide: g.wide,
		shN: mid + amp * a,
		elN: g.elbow + g.pump * a,
		abN: (g.ab ?? 10) - 4 * a,
		shF: mid - amp * a,
		elF: g.elbow - g.pump * a,
		abF: (g.ab ?? 10) + 4 * a,
		twist: g.twist * a,
		plant: 0,
	});
};

const stride = (ph: number, mode: RunMode): Pose => {
	const a = Math.sin(2 * Math.PI * ph);
	const c = Math.cos(2 * Math.PI * ph);
	if (mode === "shuffle") {
		// A defensive slide, a push step: down in his stance, the lead foot
		// stepping out while the trail foot stays planted, then the trail foot
		// closing up behind it - never crossing, never touching. Over half a
		// stride his feet spread as far as he goes (SLIDE_STRIDE), so each
		// sits still on the floor while the other moves; his knees straighten
		// a little as they spread, so his hips stay level the whole way.
		//
		// (Down as low as a real one - motion capture of a defender sliding
		// side to side, tools/court3d-mocap: his knees bent past a right angle
		// as his feet come together, his chest out over them, his feet turned
		// out a little and his knees out over them - not straight-legged from
		// in front.)
		const spread = ph < 0.5 ? ph * 2 : 2 - ph * 2;
		// (Not as low as the drill, though: NBA defenders up on the ball in a
		// game, posed off broadcast film, bend their knees 40-55 degrees, not
		// past a right angle, their chest up over their feet - sat down any
		// lower, arms out, he looks like a spider.)
		const knee = 58 - 8 * spread * spread;
		// His hands active, low and out from him: one out at the ball, the
		// other down and out in the lane, both working a little with each
		// push - his elbows bent, not his arms held up and out like wings.
		return pose({
			hipN: 26,
			hipF: 30,
			kneeN: knee,
			kneeF: knee + 2,
			lean: 32,
			shN: 16 + 5 * spread,
			elN: 40,
			abN: 30 + 4 * spread,
			wrN: -6,
			shF: 28 + 5 * spread,
			elF: 52,
			abF: 22 + 3 * spread,
			wrF: 14,
			wide: SLIDE_NARROW + (SLIDE_STRIDE / 2) * spread,
			footN: -SLIDE_TOE,
			footF: SLIDE_TOE,
		});
	}
	if (mode === "sideStep") {
		// Off the ball, sliding along the arc with his eyes on it: the same
		// push step and close as a defensive slide - each foot still on the
		// floor while the other moves - but up out of a stance, his hands
		// loose and a little out in front of him (up, held out at his chest,
		// he looks to be pushing something along).
		const spread = ph < 0.5 ? ph * 2 : 2 - ph * 2;
		const knee = 26 - 10 * spread * spread;
		return pose({
			hipN: 10,
			hipF: 12,
			kneeN: knee,
			kneeF: knee + 2,
			lean: 6,
			shN: 8 + 3 * spread,
			elN: 24,
			abN: 13 + 3 * spread,
			wrN: 6,
			shF: 10 + 3 * spread,
			elF: 26,
			abF: 13 + 3 * spread,
			wrF: 6,
			wide: SLIDE_NARROW + (SLIDE_STRIDE / 2) * spread,
		});
	}
	if (mode === "closeout") {
		// Closing out on a shooter: short, choppy steps to break down, sat
		// down in his legs, his left hand high at the shot - face to face, the
		// hand on the ball's side, reaching with each chop - and the right
		// down at his hip and out to the side, a hand on the drive.
		return {
			...gaitPose("chop", ph),
			shN: 14 + 5 * a,
			elN: 30,
			abN: 50,
			wrN: -12,
			shF: 152 + 4 * c,
			elF: 18,
			abF: 16,
		};
	}
	if (mode === "backWalk") {
		return gaitPose("backWalk", -ph);
	}
	if (mode === "shakeWalk") {
		// The handshake line after a college game: walking on, his right hand
		// held out low to the side for each of theirs coming by (see
		// handshake.ts), his left swinging with his stride.
		return {
			...gaitPose("walk", ph),
			shN: 34,
			elN: 24,
			abN: 24,
			wrN: 6,
		};
	}
	if (isGait(mode)) {
		const q = gaitPose(mode, ph);
		// How far forward his left arm swings (-1 to 1).
		const left = Math.cos(2 * Math.PI * (ph - 0.03));
		if (mode === "dribble") {
			// Pushing it up the floor: the other arm swinging with his stride
			// as it would without the ball (gaitPose's) - each arm its own
			// swing, whichever hand has it. (The dribbling arm rides the ball -
			// see dribbleArm.)
			return q;
		}
		if (mode === "dribbleWalk") {
			// Working it, a step at a time: the other arm hanging bent by his
			// side, the hand out in front of his thigh, going a little with
			// his stride - each its own way through it, for whichever is the
			// other arm (see freeArm). (Up between the ball and his man only
			// with him right up on him: see protect. It was up out in front
			// of him all the time, the forearm level and out to the side - a
			// tray carried along.)
			const right = -left;
			return {
				...q,
				shN: 10 + 7 * right,
				elN: 30,
				abN: 16,
				shF: 10 + 7 * left,
				elF: 30,
				abF: 16,
			};
		}
		if (mode === "carry") {
			return { ...q, shN: 36, elN: 92, shF: 30, elF: 98 };
		}
		if (mode === "drift") {
			// Off the ball, sliding along the arc: hands up ready for it.
			return {
				...q,
				shN: 42,
				elN: 58,
				shF: 40,
				elF: 60,
				abN: 16,
				abF: 16,
				wrN: 20,
				wrF: 20,
			};
		}
		return q;
	}
	// In his stance, low, short steps, hands active - one up at the ball, the
	// other low and out. Giving ground, a walk's planted steps run backward:
	// each foot landing behind him on its toes, coming forward under him as
	// fast as he goes back, then swinging back past the other; stepping up
	// (a slide), the same run forward.
	return {
		...gaitPose("backpedal", mode === "back" ? -ph : ph),
		shN: 18 + 4 * a,
		elN: 40,
		abN: 30,
		shF: 28 - 4 * a,
		elF: 50,
		abF: 22,
	};
};

// Mid-stride, his feet are where his stride puts them - not planted under
// him. (Sliding, they are: under him all the way, so as his knees
// straighten with each push his feet don't creep forward along the floor.)
const runPose = (ph: number, mode: RunMode): Pose => ({
	...stride(ph, mode),
	plant: mode === "shuffle" || mode === "sideStep" ? 1.25 : 0,
});

// A JUMP SHOT, each one a real man's off film (see jumpers.ts): down into his legs
// with the ball, up through it all in one piece, let go just before the top of his
// jump, the wrist snapping through - and held there all the way down.
//
// When, through the act, one with no man's own timing: off the floor, back down on
// it, and the ball gone. (Off the floor for 0.59 of it: in a one-second act, as long
// as gravity keeps a jump of about a foot and a half in the air.)
export const JUMPER = { off: 0.28, land: 0.87, release: 0.55 };
const shotPose = (k: ShotKey): Pose =>
	pose({ ...k, plant: 0, lines: 1, girdle: 1, neckOut: filmNeck(k.lean) });
const shot = (s: JumperStyle, T?: JumperTiming): [number, Pose][] =>
	jumperKeys(s, armsTold, T).map(([u, k]) => [u, shotPose(k)]);
// The same of any other jump, whose keys say when his toes are pointed (up
// off the floor): his heels up as far as they are. (And only as far as the
// play has him off the floor - see hanging in evaluate.ts.)
const hangs = (
	keys: [number, Pose][],
	n: number,
	f: number,
	raise = 0,
): [number, Pose][] =>
	keys.map(([u, q]) => [
		u,
		{
			...q,
			curlN: q.curlN + n * q.toe,
			curlF: q.curlF + f * q.toe,
			raiseN: q.raiseN + raise * q.toe,
			raiseF: q.raiseF + raise * q.toe,
		},
	]);
// Leaning off balance as he goes up, to his left or his right - away from
// a hand right up at it: tipped over at the top, and back up as he lands.
const LEAN_TILT = 14;
const leaning = (keys: [number, Pose][], side: 1 | -1): [number, Pose][] => {
	const by = (u: number) =>
		u < 0.24
			? 0
			: u < 0.42
				? (u - 0.24) / 0.18
				: u < 0.84
					? 1
					: Math.max(0, (1 - u) / 0.16);
	const at = [...new Set([...keys.map(([u]) => u), 0.42, 0.84])].sort(
		(a, b) => a - b,
	);
	return at.map((u) => {
		const q = keyedPose(keys, u);
		return [u, { ...q, tilt: q.tilt + side * LEAN_TILT * by(u) }];
	});
};
// THE JUMPER LIBRARY: every man's there is, the same going back from his man, and
// each leaning off balance to his left and to his right - as an act's keys.
// (Each made as somebody shoots it, and only the last few held on to: a game has
// thirty or so of them - each man his own - and one is made again in a fraction of a
// millisecond, where all of them would be more than every other jump there is, held
// everywhere a game is staged or drawn. In the shared math whoever asks first, the
// picture or the staging: see sameMath.ts.)
type LibraryAct = { kind: "act"; n: number; keys: [number, Pose][] };
const SHOTS_HELD = 8;
const shotsHeld: { keys: [number, Pose][] | undefined }[] = [];
const shotLater = (make: () => [number, Pose][]): LibraryAct => {
	const own: (typeof shotsHeld)[number] = { keys: undefined };
	return {
		kind: "act",
		n: 12,
		get keys() {
			if (shotsHeld[0] !== own) {
				own.keys ??= sameEverywhere(make);
				const at = shotsHeld.indexOf(own);
				if (at > 0) {
					shotsHeld.splice(at, 1);
				}
				shotsHeld.unshift(own);
				if (shotsHeld.length > SHOTS_HELD) {
					shotsHeld.pop()!.keys = undefined;
				}
			}
			return own.keys!;
		},
	};
};
const JUMPER_LIBRARY = Object.fromEntries([
	...FORM_IDS.flatMap((form) =>
		[undefined, ...BACKS].flatMap((back) => {
			const style = { form, back };
			const name = jumperAnim(style);
			const own = shotLater(() => shot(style));
			return [
				[name, own],
				[`${name}_L`, shotLater(() => leaning(own.keys, 1))],
				[`${name}_R`, shotLater(() => leaning(own.keys, -1))],
			];
		}),
	),
	...FORM_IDS.map((id) => [
		lineAnim(id),
		shotLater(() => lineKeys(id, armsTold).map(([u, k]) => [u, shotPose(k)])),
	]),
]) as Record<
	JumperAnim | `${Exclude<JumperAnim, LineAnim>}_${"L" | "R"}`,
	LibraryAct
>;
// AT THE LINE, THE BALL GONE: his follow-through held till it gets there, and down -
// out to his side, the elbow giving, not swung down straight out in front of him.
const LINE_HELD = Object.fromEntries(
	FORM_IDS.map((id) => [
		heldAnim(id),
		shotLater(() => {
			const own = JUMPER_LIBRARY[lineAnim(id)].keys.at(-1)![1];
			const held = shotPose(lineHeld(id, armsTold));
			return [
				[0, own],
				[0.3, held],
				[0.7, { ...held, shN: held.shN - 6, wrN: held.wrN + 14 }],
				[
					0.86,
					{
						...held,
						shN: 86,
						elN: 64,
						abN: 48,
						wrN: -24,
						shF: 30,
						elF: 44,
						abF: 30,
						elbowN: 0,
						elbowF: 0,
					},
				],
				[1, P.ready],
			];
		}),
	]),
) as Record<HeldAnim, LibraryAct>;
// (One of them by another name, at the timing of a man with none of his own.)
const stock = (form: FormId, T: JumperTiming = JUMPER) =>
	shotLater(() => shot({ form }, T));

// DRIBBLE MOVES - one bounce each, keyed through it: 0 the ball in the hand
// it leaves, about 0.42 on the floor, 1 up in the other hand. Written for the
// ball leaving his right hand; the left-handed ones are their mirror images.
// Low and wide, the off arm up as a bar - and the whole of him in it, not
// just the ball changing hands. Each one's hands are placed so the ball's
// path (evaluate.ts) goes round his legs, never through them.
const MOVE_STANCE: Partial<Pose> = {
	hipN: 24,
	kneeN: 56,
	hipF: 28,
	kneeF: 58,
	lean: 20,
	wide: 0.55,
};
// A crossover: his right shoulder dipped to sell the right, the ball pushed
// hard across in front of his knees, low, everything shifting left as it
// comes up into his left hand - and his right arm up as the bar.
const CROSS_FRONT: [number, Pose][] = [
	[
		0,
		pose({
			...MOVE_STANCE,
			hipN: 18,
			kneeN: 66,
			tilt: -13,
			twist: -17,
			shN: 25,
			elN: 46,
			abN: 7,
			wrN: 22,
			shF: 50,
			elF: 72,
			abF: 30,
		}),
	],
	[
		0.27,
		pose({
			...MOVE_STANCE,
			hipN: 22,
			kneeN: 60,
			tilt: -6,
			twist: -7,
			shN: 38,
			elN: 11,
			abN: 7,
			wrN: -2,
			shF: 46,
			elF: 64,
			abF: 26,
		}),
	],
	[
		0.5,
		pose({
			...MOVE_STANCE,
			tilt: 3,
			twist: 5,
			shN: 32,
			elN: 2,
			abN: -7,
			wrN: -20,
			shF: 46,
			elF: 3,
			abF: 10,
			wrF: 10,
		}),
	],
	[
		0.75,
		pose({
			...MOVE_STANCE,
			hipF: 22,
			kneeF: 62,
			tilt: 8,
			twist: 10,
			shN: 32,
			elN: 46,
			abN: 6,
			shF: 38,
			elF: 20,
			abF: 13,
			wrF: 10,
		}),
	],
	[
		1,
		pose({
			...MOVE_STANCE,
			hipF: 18,
			kneeF: 66,
			tilt: 11,
			twist: 15,
			shN: 46,
			elN: 66,
			abN: 28,
			shF: 27,
			elF: 54,
			abF: 10,
			wrF: 24,
		}),
	],
];
// Between his legs: his left foot well out in front, down low, the ball
// pushed from beside his right knee through the gap between his legs and
// taken in his left hand behind that front leg.
const LEGS_STANCE: Partial<Pose> = {
	hipN: -16,
	kneeN: 58,
	hipF: 42,
	kneeF: 64,
	lean: 22,
	wide: 0.75,
};
const CROSS_LEGS: [number, Pose][] = [
	[
		0,
		pose({
			...LEGS_STANCE,
			hipF: 34,
			kneeF: 58,
			twist: 6,
			shN: -26,
			elN: 68,
			abN: 30,
			wrN: 22,
			shF: 50,
			elF: 72,
			abF: 30,
		}),
	],
	[
		0.27,
		pose({
			...LEGS_STANCE,
			twist: 9,
			shN: 5,
			elN: 18,
			abN: 26,
			wrN: -24,
			shF: 14,
			elF: 30,
			abF: 26,
		}),
	],
	[
		0.5,
		pose({
			...LEGS_STANCE,
			twist: 10,
			tilt: 2,
			shN: 2,
			elN: 2,
			abN: 15,
			wrN: -20,
			shF: -26,
			elF: 0,
			abF: 22,
			wrF: 14,
		}),
	],
	[
		0.76,
		pose({
			...LEGS_STANCE,
			twist: 8,
			tilt: 5,
			shN: 30,
			elN: 44,
			abN: 16,
			shF: -33,
			elF: 26,
			abF: 32,
			wrF: 24,
		}),
	],
	[
		1,
		pose({
			...LEGS_STANCE,
			twist: 6,
			tilt: 5,
			shN: 46,
			elN: 66,
			abN: 28,
			shF: -38,
			elF: 92,
			abF: 29,
			wrF: 24,
		}),
	],
];
// Behind his back: the ball drawn back along his right hip on the outside
// of his hand, his right shoulder turned back so the arm can wrap behind his
// seat and push it toward his left heel; it bounces behind him by that foot
// and comes up into his left hand at his side.
const BACK_STANCE: Partial<Pose> = { ...MOVE_STANCE, lean: 14, wide: 0.4 };
const CROSS_BACK: [number, Pose][] = [
	[
		0,
		pose({
			...BACK_STANCE,
			twist: -2,
			shN: 24,
			elN: 50,
			abN: 20,
			wrN: 14,
			shF: 50,
			elF: 72,
			abF: 30,
		}),
	],
	[
		0.18,
		pose({
			...BACK_STANCE,
			twist: -13,
			shN: -11,
			elN: 46,
			abN: 22,
			wrN: -4,
			shF: 38,
			elF: 58,
			abF: 30,
		}),
	],
	[
		0.27,
		pose({
			...BACK_STANCE,
			twist: -18,
			tilt: -2,
			shN: -20,
			elN: 22,
			abN: 32,
			wrN: -10,
			shF: 24,
			elF: 47,
			abF: 30,
		}),
	],
	[
		0.36,
		pose({
			...BACK_STANCE,
			twist: -22,
			tilt: -3,
			shN: -27,
			elN: 7,
			abN: 18,
			wrN: -20,
			shF: 8,
			elF: 34,
			abF: 29,
		}),
	],
	[
		0.5,
		pose({
			...BACK_STANCE,
			twist: -16,
			tilt: -2,
			shN: -35,
			elN: 1,
			abN: -5,
			wrN: -30,
			shF: -38,
			elF: 32,
			abF: 29,
			wrF: 10,
		}),
	],
	[
		0.66,
		pose({
			...BACK_STANCE,
			twist: -6,
			tilt: 2,
			shN: -38,
			elN: 78,
			abN: 14,
			shF: -26,
			elF: 0,
			abF: 29,
			wrF: 16,
		}),
	],
	[
		0.82,
		pose({
			...BACK_STANCE,
			twist: 2,
			tilt: 4,
			shN: 30,
			elN: 56,
			abN: 24,
			shF: -35,
			elF: 66,
			abF: 31,
			wrF: 20,
		}),
	],
	[
		1,
		pose({
			...BACK_STANCE,
			twist: 6,
			tilt: 6,
			shN: 46,
			elN: 66,
			abN: 28,
			shF: -17,
			elF: 94,
			abF: 24,
			wrF: 24,
		}),
	],
];
// Where each move lets go of the ball and where it hits the floor (how far
// through its bounce), and where on the floor - in his frame, as a share of
// his height, for the ball leaving his right hand (his left mirrors it):
// across in front of his shins, and on the move out in front of his
// stride; in the gap between his legs; behind him by the heel of the foot
// on the side it is going to. The keys above put his hands round these, so
// the ball's path between them (evaluate.ts) goes round his legs, never
// through them. (Behind his back, the hand has furthest to take it before
// it lets go - from out in front to behind his hip - so it holds on
// longer.)
// (NBA tracking: a crossover goes down 0.1 ft in front of his hips, half of
// them between 0.6 behind and 0.75 in front - under him, not out in front
// of his knees: ours went down 1.5 ft out stood, 2.1 on the move. His
// knees out over his toes, his legs running on, are as near in as it
// comes.)
export const MOVE_BALL: Record<
	DribbleMove,
	{ inHand: InHand; down: number; f: number; s: number }
> = {
	front: { inHand: [0.27, 0.6], down: 0.42, f: 0.18, s: 0 },
	legs: { inHand: [0.27, 0.6], down: 0.42, f: 0.11, s: 0.064 },
	back: { inHand: [0.36, 0.66], down: 0.5, f: -0.143, s: 0.08 },
};
const ON_THE_MOVE_F = 0.22;
// (Behind his back on the move: down past the outside of the foot on that
// side, his strides running on over it.)
const ON_THE_MOVE_S = 0.14;
// Where a move's bounce hits the floor (feet, his frame): the ball going to
// `to`, him standing through it or not.
export const moveFloor = (
	b: Body,
	move: DribbleMove,
	to: Hand,
	still: boolean,
	// (Between his feet as his stride has them then: see dribbleClock.ts.)
	gap?: { f: number; s: number },
): { f: number; s: number } => {
	const m = MOVE_BALL[move];
	if (gap) {
		return gap;
	}
	return {
		f: (move === "front" && !still ? ON_THE_MOVE_F : m.f) * b.H,
		s:
			(to === "L" ? 1 : -1) *
			(move === "back" && !still ? ON_THE_MOVE_S : m.s) *
			b.H,
	};
};

const mirrorKeys = (keys: [number, Pose][]): [number, Pose][] =>
	keys.map(([u, q]) => [u, mirror(q)]);
// A KILLER CROSSOVER, some men's own (see moveWith): the same crossover
// sold harder - the shoulder dipped deeper, the turn of him bigger, down
// lower and wider in his legs. (His hands from it as ever: the ball's path
// goes by them - see moveBallAt.)
const CROSS_FRONT_WIDE: [number, Pose][] = CROSS_FRONT.map(([u, q]) => [
	u,
	{
		...q,
		tilt: q.tilt * 1.5,
		twist: q.twist * 1.35,
		wide: q.wide + 0.12,
		hipN: q.hipN + 4,
		hipF: q.hipF + 4,
		kneeN: q.kneeN + 6,
		kneeF: q.kneeF + 6,
		lean: q.lean + 3,
	},
]);

// His own way between his legs: lunged deeper, the front knee well out
// over his toe, down lower, the turn of him bigger.
const CROSS_LEGS_LOW: [number, Pose][] = CROSS_LEGS.map(([u, q]) => [
	u,
	{
		...q,
		twist: q.twist * 1.5,
		wide: q.wide + 0.14,
		hipN: q.hipN - 6,
		kneeN: q.kneeN + 14,
		hipF: q.hipF + 10,
		kneeF: q.kneeF + 14,
		lean: q.lean + 6,
	},
]);
// And his own way behind his back: wrapped round him tighter, his
// shoulders turned further with it and down lower over it.
const CROSS_BACK_WRAP: [number, Pose][] = CROSS_BACK.map(([u, q]) => [
	u,
	{
		...q,
		twist: q.twist * 1.4,
		tilt: q.tilt * 1.6,
		hipN: q.hipN + 8,
		hipF: q.hipF + 8,
		kneeN: q.kneeN + 12,
		kneeF: q.kneeF + 12,
		lean: q.lean + 6,
	},
]);

// THE FINISH AT THE RIM, as NBA men lay it in (2K26's layup packages, and
// film): the dribble picked up a stride out, the last step - off his left
// foot for his right hand - planted long out in front of him, heel first,
// and the body carried on over it; his right knee driven up as he goes up
// off it, the ball carried up past his face in both hands, his left coming
// off it near the top to keep his man off, the right arm reaching all the
// way out and up to the glass; let go at the top, the wrist flicked after
// it; down onto the foot he went up off, then the other, still going.
// Every finish is a pair: its LEGS (one foot, both, a hop) and its ARMS (how
// it goes up and off). (Fractions of the act: off the floor at 0.24, let go
// at 0.6 - 0.5 a floater - down at 0.93, as the director has it.)
type FinishRow = [number, Partial<Pose>];
const FINISH_LEG_KEYS: (keyof Pose)[] = [
	"hipN",
	"kneeN",
	"hipF",
	"kneeF",
	"toe",
	"wide",
	"lean",
];
// Off one foot: the plant foot out in front at the start and carried past
// under him to leave the floor behind him (as far as his last stride takes
// him: no slide), the other knee swung through and driven up.
const LEGS_ONE: FinishRow[] = [
	[0, { hipN: -26, kneeN: 44, hipF: 30, kneeF: 14, toe: 0, lean: 6 }],
	[0.1, { hipN: 4, kneeN: 88, hipF: 28, kneeF: 72, toe: 0, lean: 12 }],
	[0.19, { hipN: 60, kneeN: 100, hipF: 8, kneeF: 50, toe: 0.4, lean: 7 }],
	[0.24, { hipN: 88, kneeN: 98, hipF: -10, kneeF: 12, toe: 1, lean: 3 }],
	[0.4, { hipN: 100, kneeN: 100, hipF: -12, kneeF: 26, toe: 1, lean: 0 }],
	[0.52, { hipN: 96, kneeN: 102, hipF: -4, kneeF: 30, toe: 1, lean: -2 }],
	[0.6, { hipN: 90, kneeN: 98, hipF: -2, kneeF: 32, toe: 1, lean: -2 }],
	[0.7, { hipN: 70, kneeN: 86, hipF: 2, kneeF: 34, toe: 1, lean: -1 }],
	[0.8, { hipN: 44, kneeN: 62, hipF: 8, kneeF: 30, toe: 0.8, lean: 1 }],
	[0.86, { hipN: 28, kneeN: 44, hipF: 14, kneeF: 22, toe: 0.5, lean: 4 }],
	[0.93, { hipN: 22, kneeN: 52, hipF: 16, kneeF: 44, toe: 0, lean: 10 }],
	[1, { hipN: 4, kneeN: 30, hipF: 6, kneeF: 30, toe: 0, lean: 7 }],
];
// Off both: a jump stop, landed with both feet out in front of him, down
// low over them - and straight up off the two, legs long under him.
const LEGS_TWO: FinishRow[] = [
	[
		0,
		{ hipN: 34, kneeN: 52, hipF: 30, kneeF: 48, wide: 0.42, toe: 0, lean: 16 },
	],
	[
		0.13,
		{ hipN: 58, kneeN: 88, hipF: 56, kneeF: 86, wide: 0.42, toe: 0, lean: 26 },
	],
	[0.24, { hipN: 6, kneeN: 10, hipF: 4, kneeF: 8, wide: 0.3, toe: 1, lean: 5 }],
	[
		0.4,
		{ hipN: 18, kneeN: 36, hipF: 12, kneeF: 30, wide: 0.24, toe: 1, lean: 1 },
	],
	[
		0.6,
		{ hipN: 16, kneeN: 32, hipF: 10, kneeF: 28, wide: 0.24, toe: 1, lean: 0 },
	],
	[
		0.8,
		{ hipN: 24, kneeN: 26, hipF: 22, kneeF: 24, wide: 0.3, toe: 0.7, lean: 2 },
	],
	[
		0.93,
		{ hipN: 34, kneeN: 60, hipF: 32, kneeF: 58, wide: 0.4, toe: 0, lean: 14 },
	],
	[1, { hipN: 10, kneeN: 32, hipF: 10, kneeF: 32, wide: 0.3, toe: 0, lean: 8 }],
];
// A hop into it: the same two feet, on the go - not as deep, nor as long.
const LEGS_HOP: FinishRow[] = [
	[
		0,
		{ hipN: 26, kneeN: 40, hipF: 22, kneeF: 38, wide: 0.36, toe: 0, lean: 12 },
	],
	[
		0.12,
		{ hipN: 46, kneeN: 76, hipF: 44, kneeF: 74, wide: 0.36, toe: 0, lean: 20 },
	],
	[
		0.24,
		{ hipN: 20, kneeN: 22, hipF: 2, kneeF: 10, wide: 0.28, toe: 1, lean: 5 },
	],
	[
		0.4,
		{ hipN: 70, kneeN: 84, hipF: -6, kneeF: 30, wide: 0.2, toe: 1, lean: 0 },
	],
	...LEGS_ONE.slice(5),
];
// A floater: up off one foot as a layup, the knee not driven as high.
const LEGS_FLOAT: FinishRow[] = LEGS_ONE.map(([t, r]) => [
	t,
	t > 0.15 && t < 0.85
		? { ...r, hipN: r.hipN! * 0.8, kneeN: r.kneeN! * 0.9 }
		: r,
]);
// A reverse: leaning away from the rim behind him at the top.
const LEGS_REVERSE: FinishRow[] = LEGS_ONE.map(([t, r]) => [
	t,
	t >= 0.4 && t <= 0.7 ? { ...r, lean: r.lean! - 6 } : r,
]);
// THE ARMS. Picked up at his right hip in both hands, up past his chest
// and face, and - the left hand off it near the top - the right arm all
// the way up and out to the glass, the wrist cocked behind it, let go and
// flicked; held up a beat, and down.
const ARMS_PICK: FinishRow[] = [
	[0, { shN: 34, elN: 100, abN: 10, wrN: 0, shF: 46, elF: 104, abF: -8 }],
	[0.1, { shN: 58, elN: 108, abN: 6, wrN: 10, shF: 62, elF: 108, abF: -6 }],
];
const ARMS_DOWN: FinishRow[] = [
	[
		0.8,
		{ shN: 140, elN: 24, abN: 4, wrN: -40, shF: 58, elF: 50, abF: 8, tuck: 0 },
	],
	[
		0.86,
		{ shN: 118, elN: 38, abN: 4, wrN: -26, shF: 48, elF: 50, abF: 6, tuck: 0 },
	],
	[
		0.93,
		{ shN: 64, elN: 46, abN: 8, wrN: -10, shF: 30, elF: 38, abF: 6, tuck: 0 },
	],
	[
		1,
		{ shN: 22, elN: 28, abN: 12, wrN: 0, shF: 16, elF: 24, abF: 10, tuck: 0 },
	],
];
const ARMS_OVER: FinishRow[] = [
	...ARMS_PICK,
	// (Up his shooting side as he goes up off the floor - past his chest and
	// his shoulder, beside his head, not across in front of his face: the
	// other hand on it as far up as his ear, then off it.)
	[0.19, { shN: 76, elN: 100, abN: 12, wrN: 20, shF: 74, elF: 104, abF: -6 }],
	[
		0.24,
		{
			shN: 98,
			elN: 88,
			abN: 14,
			wrN: 26,
			shF: 92,
			elF: 96,
			abF: -4,
			tuck: 0.3,
		},
	],
	[
		0.4,
		{
			shN: 140,
			elN: 46,
			abN: 12,
			wrN: 30,
			shF: 118,
			elF: 66,
			abF: 6,
			tuck: 0.4,
		},
	],
	[
		0.52,
		{
			shN: 160,
			elN: 14,
			abN: 8,
			wrN: 18,
			shF: 104,
			elF: 60,
			abF: 14,
			tuck: 0.4,
		},
	],
	[
		0.6,
		{ shN: 167, elN: 4, abN: 6, wrN: -8, shF: 96, elF: 58, abF: 16, tuck: 0.4 },
	],
	[
		0.7,
		{
			shN: 162,
			elN: 8,
			abN: 6,
			wrN: -46,
			shF: 80,
			elF: 54,
			abF: 12,
			tuck: 0.4,
		},
	],
	...ARMS_DOWN,
];
// A double clutch: up with it high, as if to lay it up - pulled down away
// from the hand coming at it, held a beat in the air, and reached back up
// and out to lay it in round him. (Let go just as the plain layup is - so
// the play has the ball leave his hand where it does either way: see
// clutchWith.)
const ARMS_CLUTCH: FinishRow[] = [
	...ARMS_PICK,
	[
		0.2,
		{ shN: 132, elN: 34, abN: 6, wrN: 30, shF: 108, elF: 40, abF: 0, tuck: 1 },
	],
	[
		0.38,
		{
			shN: 54,
			elN: 104,
			abN: 18,
			wrN: 40,
			shF: 50,
			elF: 100,
			abF: 18,
			tuck: 0,
		},
	],
	...ARMS_OVER.filter(([t]) => t >= 0.52),
];
// Under it: carried up palm up, the arm out long and up at the rim, and
// rolled off his fingertips.
const ARMS_UNDER: FinishRow[] = [
	...ARMS_PICK,
	[0.1, { free: 0 }],
	[
		0.19,
		{
			free: 0.55,
			shN: 84,
			elN: 84,
			abN: 2,
			wrN: 38,
			shF: 86,
			elF: 92,
			abF: -4,
		},
	],
	[
		0.24,
		{ free: 1, shN: 100, elN: 66, abN: 2, wrN: 44, shF: 94, elF: 84, abF: 0 },
	],
	[0.4, { shN: 128, elN: 30, abN: 2, wrN: 50, shF: 92, elF: 66, abF: 6 }],
	[0.52, { shN: 142, elN: 10, abN: 2, wrN: 50, shF: 80, elF: 58, abF: 10 }],
	[0.6, { shN: 148, elN: 4, abN: 2, wrN: 24, shF: 72, elF: 54, abF: 12 }],
	[0.7, { shN: 150, elN: 4, abN: 2, wrN: -6, shF: 64, elF: 52, abF: 10 }],
	...ARMS_DOWN,
];
// Scooped: the ball swung up from down by his hip, underhand, the arm all
// but straight, and let go out in front at his head.
const ARMS_SCOOP: FinishRow[] = [
	[
		0,
		{ free: 0, shN: 28, elN: 70, abN: 10, wrN: 30, shF: 46, elF: 100, abF: -8 },
	],
	[0.1, { shN: 22, elN: 46, abN: 10, wrN: 44, shF: 58, elF: 100, abF: -6 }],
	[
		0.24,
		{ free: 1, shN: 40, elN: 28, abN: 8, wrN: 54, shF: 72, elF: 88, abF: 0 },
	],
	[0.4, { shN: 88, elN: 18, abN: 6, wrN: 56, shF: 80, elF: 70, abF: 6 }],
	[0.52, { shN: 116, elN: 12, abN: 4, wrN: 52, shF: 74, elF: 60, abF: 10 }],
	[0.6, { shN: 128, elN: 8, abN: 4, wrN: 30, shF: 68, elF: 56, abF: 12 }],
	[0.7, { shN: 136, elN: 8, abN: 4, wrN: 0, shF: 60, elF: 52, abF: 10 }],
	...ARMS_DOWN,
];
// Strong, off both feet (NBA film: a big gathering it through contact):
// the ball taken low in both hands at his hip as he lands the jump stop, sat
// down over it - and up off the two of them with it carried up his shooting
// side past his shoulder, the other hand on it to his ear and then off it
// and up between it and the man on him; the shooting arm reaching all the
// way up and out to the glass and the ball let go off his fingers at the
// top. (Never pushed up from in front of his face in both hands.)
const ARMS_POWER: FinishRow[] = [
	[0, { shN: 40, elN: 92, abN: 12, wrN: 10, shF: 54, elF: 100, abF: -10 }],
	[0.13, { shN: 30, elN: 84, abN: 14, wrN: 14, shF: 44, elF: 96, abF: -10 }],
	[
		0.24,
		{
			shN: 74,
			elN: 100,
			abN: 14,
			wrN: 22,
			shF: 70,
			elF: 106,
			abF: -6,
			tuck: 0.3,
		},
	],
	[
		0.4,
		{
			shN: 138,
			elN: 50,
			abN: 12,
			wrN: 30,
			shF: 122,
			elF: 64,
			abF: 4,
			tuck: 0.4,
		},
	],
	[
		0.52,
		{
			shN: 160,
			elN: 14,
			abN: 8,
			wrN: 18,
			shF: 116,
			elF: 56,
			abF: 12,
			tuck: 0.4,
		},
	],
	[
		0.6,
		{
			shN: 167,
			elN: 4,
			abN: 6,
			wrN: -8,
			shF: 110,
			elF: 54,
			abF: 14,
			tuck: 0.4,
		},
	],
	[
		0.7,
		{
			shN: 162,
			elN: 8,
			abN: 6,
			wrN: -46,
			shF: 90,
			elF: 54,
			abF: 12,
			tuck: 0.4,
		},
	],
	...ARMS_DOWN,
];
// A floater: up in front of his face early, pushed up soft and high with
// the one hand on the way up (let go at 0.5), the wrist flicked after it
// and held.
const ARMS_FLOAT: FinishRow[] = [
	...ARMS_PICK,
	[0.19, { shN: 104, elN: 86, abN: 4, wrN: 36, shF: 96, elF: 92, abF: -4 }],
	[0.24, { shN: 116, elN: 74, abN: 4, wrN: 40, shF: 100, elF: 84, abF: 0 }],
	[
		0.4,
		{ shN: 146, elN: 36, abN: 4, wrN: 34, shF: 96, elF: 66, abF: 6, tuck: 1 },
	],
	[
		0.5,
		{ shN: 158, elN: 14, abN: 4, wrN: 10, shF: 84, elF: 60, abF: 10, tuck: 1 },
	],
	[
		0.6,
		{ shN: 164, elN: 6, abN: 4, wrN: -36, shF: 72, elF: 56, abF: 12, tuck: 1 },
	],
	[
		0.7,
		{ shN: 162, elN: 6, abN: 4, wrN: -44, shF: 62, elF: 54, abF: 10, tuck: 1 },
	],
	...ARMS_DOWN,
];
// His own floater: the same, let go - then his right leg kicked on out in
// front of him and the other arm out for balance as he comes down, the
// shooting arm held up through it.
const LEGS_FLOAT_KICK: FinishRow[] = [
	...LEGS_FLOAT.filter(([t]) => t <= 0.7),
	[0.77, { hipN: 76, kneeN: 18, hipF: 6, kneeF: 30, toe: 1, lean: -5 }],
	[0.86, { hipN: 44, kneeN: 20, hipF: 14, kneeF: 22, toe: 0.5, lean: 0 }],
	...LEGS_FLOAT.filter(([t]) => t >= 0.93),
];
const ARMS_FLOAT_KICK: FinishRow[] = [
	...ARMS_FLOAT.filter(([t]) => t <= 0.7),
	[
		0.8,
		{ shN: 150, elN: 16, abN: 4, wrN: -40, shF: 64, elF: 30, abF: 44, tuck: 0 },
	],
	...ARMS_DOWN.filter(([t]) => t >= 0.86),
];
// OFF A LOB, caught up in the air and laid straight in (NBA, 40 alley-oop
// layups in SportVU: the ball met 10.0 ft up, given with a tenth of a foot,
// gone again 0.2 s on from as high, the middle half 9.6 to 10.6): both hands
// swung low through his last strides (see LOB_UP_N) and thrown up over his
// head as he leaves the floor, up there for it as it comes; it is taken in the two of them, and - never brought down to his
// chest - the left comes off it as the right carries it on up to the glass.
// (`free`: how far off it his left is - see holdBall.) Up longer than a
// layup: let go at 0.65 (see laidIn in learned/lobs.ts).
const ARMS_LOBBED: FinishRow[] = [
	[0, { shN: -26, elN: 56, abN: 14, shF: -22, elF: 58, abF: 14 }],
	[0.1, { shN: -44, elN: 46, abN: 16, shF: -40, elF: 48, abF: 16 }],
	[0.17, { shN: 14, elN: 64, abN: 10, shF: 12, elF: 66, abF: 10 }],
	[0.24, { shN: 92, elN: 72, abN: 6, shF: 88, elF: 74, abF: 6 }],
	[0.34, { shN: 150, elN: 30, abN: 4, wrN: 8, shF: 146, elF: 34, abF: 4 }],
	[
		0.46,
		{ shN: 162, elN: 12, abN: 2, wrN: 12, shF: 158, elF: 16, abF: 2, free: 0 },
	],
	[
		0.53,
		{
			shN: 160,
			elN: 18,
			abN: 0,
			wrN: 24,
			shF: 152,
			elF: 26,
			abF: 4,
			free: 0.1,
		},
	],
	[
		0.59,
		{
			shN: 164,
			elN: 12,
			abN: -4,
			wrN: 16,
			shF: 138,
			elF: 44,
			abF: 10,
			free: 0.55,
			tuck: 0.4,
		},
	],
	[
		0.65,
		{
			shN: 168,
			elN: 4,
			abN: -6,
			wrN: -8,
			shF: 120,
			elF: 54,
			abF: 14,
			free: 1,
			tuck: 0.4,
		},
	],
	[
		0.73,
		{
			shN: 162,
			elN: 8,
			abN: -2,
			wrN: -46,
			shF: 88,
			elF: 54,
			abF: 12,
			free: 1,
			tuck: 0.4,
		},
	],
	...ARMS_DOWN,
];
const rowAt = (rows: FinishRow[], u: number, k: keyof Pose): number => {
	let prev: [number, number] | undefined;
	for (const [t, r] of rows) {
		const v = r[k];
		if (v === undefined) {
			continue;
		}
		if (t >= u) {
			if (!prev || t === prev[0]) {
				return v;
			}
			return prev[1] + ((v - prev[1]) * (u - prev[0])) / (t - prev[0]);
		}
		prev = [t, v];
	}
	return prev ? prev[1] : BASE[k];
};
// A finish's keys: its arms (rows, or another act's keys - whatever of the
// pose they set) on its legs, at every time either has a key.
const finishKeys = (
	legs: FinishRow[],
	arms: FinishRow[] | [number, Pose][],
	own: Partial<Pose> = {},
): [number, Pose][] => {
	const times = [
		...new Set([...legs.map(([t]) => t), ...arms.map(([t]) => t)]),
	].sort((a, b) => a - b);
	const full = arms.length > 0 && Object.keys(arms[0]![1]).length >= 40;
	return times.map((t) => {
		const p = full
			? { ...keyedPose(arms as [number, Pose][], t) }
			: pose(
					Object.fromEntries(
						(
							[
								...new Set(arms.flatMap(([, r]) => Object.keys(r))),
							] as (keyof Pose)[]
						).map((k) => [k, rowAt(arms as FinishRow[], t, k)]),
					),
				);
		for (const k of FINISH_LEG_KEYS) {
			if (
				t <= legs.at(-1)![0] + 1e-9 &&
				legs.some(([, r]) => r[k] !== undefined)
			) {
				p[k] = rowAt(legs, t, k);
			}
		}
		for (const [k, v] of Object.entries(own) as [keyof Pose, number][]) {
			p[k] += v;
		}
		return [t, p];
	});
};
// (The old keys some of the finishes still draw their arms from.)
const LAYUP_START = pose({
	hipN: 10,
	kneeN: 40,
	hipF: -20,
	kneeF: 30,
	shN: 45,
	elN: 90,
	shF: 40,
	elF: 95,
	lean: 14,
});
const LAYUP_DOWN: [number, Pose][] = finishKeys(
	LEGS_ONE.slice(-4),
	ARMS_DOWN,
).filter(([t]) => t >= 0.8);
// Up off the left foot, the right knee driving.
const LAYUP_KNEE = { hipN: 94, kneeN: 102, hipF: -16, kneeF: 24, toe: 1 };

// The finishes at the rim besides the plain layup (a layup's words cover
// all of them) - as the play has them: a man's own way of one is drawn on
// top (see ownWay).
export const LAYUPS = new Set<string>([
	"layup",
	"fingerRoll",
	"powerLayup",
	"scoop",
	"reverseLayup",
]);

// "loop" anims play on the clock, "cycle" ones on distance covered (so feet
// never skate), "act" ones across their own span from 0 to 1.
type Anim =
	| { kind: "loop"; n: number; fps: number; pose: (i: number) => Pose }
	| { kind: "cycle"; n: number; stride: number; pose: (i: number) => Pose }
	| { kind: "act"; n: number; keys: [number, Pose][] };
// A MOVE, ANY SPORT'S: a basketball move (an Anim), or another sport's -
// which may also stand still, and need not say how many frames an act is.
export type MoveDef =
	| Anim
	| { kind: "still"; pose: Pose }
	| { kind: "act"; keys: [number, Pose][] };

// Down for a ball on the floor: knees bent deep, hands either side of it
// where it lies (see PICKUP_REACH - his lean sets how far out that is).
const PICKUP_LOW = pose({
	hipN: 50,
	kneeN: 134,
	hipF: 86,
	kneeF: 140,
	shN: 26,
	elN: 10,
	shF: 26,
	elF: 10,
	abN: -4,
	abF: -4,
	lean: 54,
	wide: 0.42,
});

// An in-and-out on the dribble (the ball in his right hand): his right
// shoulder and his weight going left as if he is crossing it over, his hand
// working the ball in toward the middle - then out again, the ball still in
// the same hand (see dribbleIn).
const IN_OUT: [number, Pose][] = [
	[0, P.sizeUp],
	[
		0.4,
		pose({
			...P.sizeUp,
			hipN: 10,
			kneeN: 50,
			hipF: 22,
			kneeF: 68,
			lean: 21,
			tilt: 7,
			twist: 13,
			shF: 40,
			elF: 66,
			abF: 36,
		}),
	],
	[
		0.56,
		pose({
			...P.sizeUp,
			hipN: 8,
			kneeN: 52,
			hipF: 24,
			kneeF: 66,
			lean: 20,
			tilt: 5,
			twist: 10,
			shF: 38,
			elF: 68,
			abF: 36,
		}),
	],
	[1, P.sizeUp],
];

// His own in-and-out, sold harder: his shoulders dipped and turned
// further with it, down lower, his weight thrown on over his left leg.
const IN_OUT_BIG: [number, Pose][] = IN_OUT.map(([u, q]) => [
	u,
	u === 0 || u === 1
		? q
		: {
				...q,
				twist: q.twist * 1.6,
				tilt: q.tilt * 1.7,
				lean: q.lean + 4,
				kneeN: q.kneeN + 6,
				kneeF: q.kneeF + 10,
				hipF: q.hipF + 6,
				wide: q.wide + 0.1,
			},
]);

// Round in a spin move: down low, his back turning on his man, the ball
// pulled round low at his right hip, his left arm up as a bar.
const SPIN_LOW = pose({
	hipN: 36,
	kneeN: 66,
	hipF: 38,
	kneeF: 64,
	shN: -20,
	elN: 90,
	abN: 10,
	shF: 40,
	elF: 70,
	abF: 34,
	lean: 18,
	tilt: -6,
	wide: 0.52,
});

// His own way round: down deeper in his legs, wider, and the bar arm up
// higher into his man.
const SPIN_DEEP = pose({
	...SPIN_LOW,
	hipN: 44,
	kneeN: 80,
	hipF: 46,
	kneeF: 78,
	shF: 56,
	elF: 66,
	abF: 44,
	lean: 22,
	tilt: -9,
	wide: 0.62,
});

// Never still, stood ready: he settles down into his knees and back up, his
// shoulders swaying over his hips, his hands drifting - slowly.
const READY_SWAY: Pose[] = [
	P.ready,
	{
		...P.ready,
		hipN: 6,
		kneeN: 32,
		hipF: 18,
		kneeF: 34,
		lean: 12,
		tilt: 2.5,
		twist: 5,
		shN: -18,
		elN: 26,
		shF: -8,
		elF: 40,
	},
	{ ...P.ready, kneeN: 24, kneeF: 26, lean: 9, shN: -12, elN: 36 },
	{
		...P.ready,
		hipN: 5,
		kneeN: 31,
		hipF: 17,
		kneeF: 33,
		lean: 11,
		tilt: -2.5,
		twist: -5,
		shN: -10,
		elN: 38,
		shF: -16,
		elF: 28,
	},
];

// In a bro hug (see dapHug): leaned in and turned to him, his head off to
// his own side of the other man's, the gripped right hand folded up against
// his chest, his left arm reached out past his side - round the other man's
// back, and patting it, where that is (see embrace.ts dapped).
const HUG = pose({
	shN: -10,
	elN: 150,
	abN: 0,
	shF: 70,
	elF: 40,
	abF: 8,
	lean: 14,
	twist: -18,
	tilt: 4,
	kneeN: 16,
	kneeF: 18,
	shake: 1,
	hugF: 1,
	hugIn: 1,
});
const HUG_PAT = { ...HUG, hugPat: 1 };
// Coming in to it, his arm out round him; and let go again, his hands back off
// the man the way they came, not through him: his elbows by his sides.
const HUG_COMING = pose({
	shN: -34,
	elN: 105,
	abN: 14,
	shF: 50,
	elF: 40,
	abF: 30,
	lean: 10,
	shake: 1,
	hugF: 0.7,
});
const HUG_GOING = pose({
	shN: -24,
	elN: 105,
	abN: 10,
	shF: 0,
	elF: 80,
	abF: 24,
	lean: 3,
	kneeN: 8,
	kneeF: 9,
	shake: 0.5,
	hugF: 0.62,
});
// (Still right up by him, his right arm back at his side, not down in front.)
const HUG_GONE = pose({
	hipN: -2,
	kneeN: 6,
	hipF: 4,
	kneeF: 8,
	lean: -1,
	shN: -30,
	elN: 34,
	shF: -12,
	elF: 34,
	abN: 16,
	abF: 12,
	wide: 0.22,
});
// And held in a long hug (see below), this far apart, feet to feet: someone
// a good deal shorter, and two men much of a height - those over to his
// left this far, each head past the other's.
export const EMBRACE = { apart: 1.24, manApart: 1.28, manSide: 0.3 };

// HELD IN A LONG HUG - his family, his name just read (see draftStage.ts).
// Pressed in close, both arms right round them, held and rocked a little
// side to side; and at the last pulled back a little, his hands still on
// them, before he lets go. The two of them have it as their sizes do (see
// embrace.ts): how far each bends to the other, whose arms are over whose
// shoulders, and where his hands lie on their back. Here, how each of them
// holds himself in it: him down in his knees to them, his shoulders tipped
// so his head is past theirs; them up into him; and two men much of a
// height, with a couple of pats on the back.
const HOLD = pose({
	lean: 10,
	kneeN: 18,
	kneeF: 20,
	tilt: -9,
	hugN: 1,
	hugF: 1,
	hugIn: 1,
});
const HOLD_ROCK = { ...HOLD, tilt: -5, twist: 6 };
// (Reaching for them as they come in; and pulled back to look at them,
// his hands on their shoulders.)
const HOLD_REACH = {
	...HOLD,
	lean: 6,
	kneeN: 14,
	kneeF: 16,
	tilt: -3,
	hugN: 0.55,
	hugF: 0.55,
	hugIn: 0.5,
};
const HOLD_BACK = {
	...HOLD,
	lean: 7,
	kneeN: 16,
	kneeF: 18,
	tilt: 0,
	hugIn: 0,
};
const HELD = pose({
	lean: 4,
	kneeN: 8,
	kneeF: 10,
	tilt: -7,
	hugN: 1,
	hugF: 1,
	hugIn: 1,
});
const HELD_ROCK = { ...HELD, tilt: -4, twist: 6 };
const HELD_REACH = {
	...HELD,
	lean: 3,
	tilt: -2,
	hugN: 0.5,
	hugF: 0.5,
	hugIn: 0.5,
};
const HELD_BACK = { ...HELD, lean: 0, tilt: 0, hugIn: 0 };
const MAN_HOLD = pose({
	lean: 9,
	kneeN: 14,
	kneeF: 16,
	tilt: -8,
	hugN: 1,
	hugF: 1,
	hugIn: 1,
});
const MAN_PAT = { ...MAN_HOLD, hugPat: 1 };
const MAN_ROCK = { ...MAN_HOLD, tilt: -5, twist: 5 };
const MAN_REACH = {
	...MAN_HOLD,
	lean: 6,
	tilt: -3,
	hugN: 0.55,
	hugF: 0.55,
	hugIn: 0.5,
};
const MAN_BACK = { ...MAN_HOLD, lean: -5, tilt: 0, hugIn: 0 };
// A handshake, held out, gripped, pumped.
const SHAKE_OUT = pose({ shake: 0.6, lean: 4, kneeN: 8, kneeF: 9, grin: 0.8 });
const SHAKE_ON = pose({ shake: 1, lean: 5, kneeN: 8, kneeF: 9, grin: 1 });
const SHAKE: [number, Pose][] = [
	[0, { ...P.easy, grin: 0.6 }],
	[0.18, SHAKE_OUT],
	[0.3, SHAKE_ON],
	[1, SHAKE_ON],
];
// The keys of a long hug, given its pose held, rocked, reached in and
// pulled back - and patted, if it is.
const embraceKeys = (
	hold: Pose,
	rock: Pose,
	reach: Pose,
	back: Pose,
	pat?: Pose,
): [number, Pose][] => [
	[0, P.ready],
	[0.1, reach],
	[0.2, hold],
	[0.34, rock],
	...(pat
		? ([
				[0.42, hold],
				[0.47, pat],
				[0.52, hold],
				[0.57, pat],
				[0.62, hold],
			] as [number, Pose][])
		: ([
				[0.48, hold],
				[0.62, rock],
			] as [number, Pose][])),
	[0.72, hold],
	[0.8, back],
	[0.86, back],
	[1, P.ready],
];
// Two men in that hug stand this far apart (feet, middle to middle, the way
// they face) and this far over to each one's right of the other - right
// shoulder to right shoulder, the gripped hands between their chests, heads
// past each other's; and it lasts this long (ms).
export const HUG_APART = 1.07;
export const HUG_SIDE = 1.23;
export const HUG_MS = 1700;

// A poke at the ball, as the hand gets to it and on through it: each man's
// own way of going at it (see pokeWith) meets it here, the same as the
// plain poke.
const POKE_IN = pose({
	hipN: 42,
	kneeN: 66,
	hipF: 30,
	kneeF: 62,
	lean: 30,
	wide: 0.75,
	tilt: -8,
	twist: -10,
	shN: 64,
	elN: 4,
	abN: -4,
	wrN: -26,
	shF: 116,
	elF: 34,
	abF: 24,
});
const POKE_SET = pose({
	hipN: 30,
	kneeN: 64,
	hipF: 36,
	kneeF: 66,
	lean: 20,
	wide: 0.8,
	shN: 46,
	elN: 44,
	abN: 40,
	shF: 120,
	elF: 30,
	abF: 22,
});
// (Straight on from POKE_IN as the plain poke goes: this far on, that.)
const POKE_ON = 0.46;
const POKE_THROUGH = pose({
	hipN: 41.3,
	kneeN: 66,
	hipF: 30,
	kneeF: 62,
	lean: 29.3,
	wide: 0.75,
	tilt: -6.9,
	twist: -11.5,
	shN: 61.1,
	elN: 6.2,
	abN: -9.1,
	wrN: -20.2,
	shF: 114.5,
	elF: 34.7,
	abF: 24,
});

// Up for a board, as the ball gets to his hands - and just past it (the
// plain board's, straight on from one to the next).
const BOARD_UP = pose({
	hipN: -4,
	kneeN: 20,
	hipF: 10,
	kneeF: 40,
	shN: 172,
	elN: 4,
	shF: 168,
	elF: 8,
	lean: 0,
	toe: 1,
});
const BOARD_AT_IT = pose({
	hipN: -4.92,
	kneeN: 21.83,
	hipF: 10,
	kneeF: 40.92,
	shN: 161.92,
	elN: 25.08,
	shF: 157.46,
	elF: 29.54,
	lean: 0.92,
	toe: 0.817,
});

// A hand in for the ball at full reach (see reach) - and his own way of
// it (see reachSwipe): the hand there just the same, the other arm out
// wide for his balance, and then swept on through and across.
const REACH_OUT = pose({
	hipN: -24,
	kneeN: 40,
	hipF: 36,
	kneeF: 50,
	shN: 100,
	elN: 0,
	shF: -24,
	elF: 34,
	abF: 30,
	lean: 26,
	twist: -8,
});
const REACH_ONTO = lerpPose(REACH_OUT, P.stance, 0.05 / 0.55);
const REACH_WIDE = { shF: 26, elF: 22, abF: 72 };

// Stood easy (see easy): his weight from one leg onto the other and back.
const EASY_SWAY: Pose[] = [
	P.easy,
	{
		...P.easy,
		kneeN: 2,
		hipF: 7,
		kneeF: 17,
		tilt: -2.5,
		twist: 3,
		shN: P.easy.shN - 2,
		shF: P.easy.shF + 3,
	},
	{ ...P.easy, kneeN: 7, kneeF: 9, lean: 4 },
	{
		...P.easy,
		hipN: 1,
		kneeN: 16,
		kneeF: 3,
		tilt: 2.5,
		twist: -3,
		shN: P.easy.shN + 4,
		shF: P.easy.shF - 3,
	},
];
// (Off the ball on defense: his weight eased from foot to foot, a hand
// coming up a little and down - live, but easy.)
const HELP_SWAY: Pose[] = [
	P.help,
	{
		...P.help,
		kneeN: 12,
		hipF: 14,
		kneeF: 24,
		tilt: -2,
		twist: 4,
		shN: -9,
		elN: 52,
		abN: 16,
	},
	{ ...P.help, kneeN: 18, kneeF: 20, lean: 8 },
	{
		...P.help,
		hipN: 8,
		kneeN: 23,
		kneeF: 14,
		tilt: 2,
		twist: -4,
		shF: -7,
		elF: 56,
		abF: 18,
	},
];

// ---- DRAFT NIGHT (see draftStage.ts) ----------------------------------------
// HOW HE TAKES HIS NAME BEING READ - the ways the men in the green room take
// it, as the broadcasts show them: a moment in his chair, then another up on
// his feet before his family get to him. A man in a suit, up straight - not
// down in a stance at a dead ball.
//
// Sat up at his family's table waiting on it: up straight in his chair, his
// hands in his lap.
const SAT = pose({
	hipN: 86,
	kneeN: 84,
	hipF: 90,
	kneeF: 92,
	lean: 6,
	shN: 22,
	elN: 56,
	abN: 12,
	shF: 24,
	elF: 58,
	abF: 12,
	wrN: -10,
	wrF: -10,
	wide: 0.42,
	plant: 0,
	seat: 1,
});
const sat = (o: Partial<Pose>): Pose => ({ ...SAT, ...o });
const stood = (o: Partial<Pose>): Pose => ({ ...P.easy, ...o });
// His forearms on a table he is sat up to, his hands together on it.
const ON_TABLE: Partial<Pose> = {
	clasp: 1,
	claspOut: 1.2,
	claspUp: -1.05,
	claspApart: 0.03,
	shN: 46,
	elN: 54,
	abN: 6,
	shF: 46,
	elF: 54,
	abF: 6,
};
// Stood up straight for a picture, smiling, his feet under him, his arms
// down at his sides - his weight from one foot to the other.
const PHOTO_STAND: Pose[] = [
	[0, 0],
	[1.2, 1.5],
	[0, 0.5],
	[-1.2, -1.5],
].map(([tilt, twist]) =>
	stood({
		tilt: tilt!,
		twist: twist!,
		lean: 0.5,
		nod: -1,
		shN: 5,
		elN: 14,
		abN: 5,
		shF: 5,
		elF: 14,
		abF: 5,
		grin: 1,
	}),
);
// (His hands in front of his belt, busy: a man at work with them, before
// they are put on what it is.)
const atWaist = (i: number): Partial<Pose> => ({
	shN: [30, 34, 31, 35][i % 4]!,
	elN: 62,
	abN: 6,
	shF: [33, 30, 34, 31][i % 4]!,
	elF: 60,
	abF: 6,
});
// His hands on the edges of a podium in front of him (see pressStage.ts).
const ON_PODIUM: Partial<Pose> = {
	claspOut: 0.62,
	claspUp: -1.05,
	claspApart: 1.3,
	claspGrip: 0.6,
};
// His new jersey held up in front of him by its shoulders, at the top of his
// chest (see the press conference - its back to the cameras: see
// gpu/hung.ts), and hanging from his hands at his waist.
const JERSEY_HELD = stood({
	hung: 1,
	claspOut: 0.92,
	claspUp: -0.5,
	grin: 1,
});
const JERSEY_LOW = stood({
	hung: 1,
	claspOut: 0.75,
	claspUp: -1.35,
	grin: 1,
});
// The same, grinning all the way through.
const grinning = (keys: [number, Pose][]): [number, Pose][] =>
	keys.map(([u, q]) => [u, { ...q, grin: Math.max(q.grin, 1) }]);
// Hands clapping (see clasp): together and apart, so many times, from
// `from` to `to` of the way through - so far out in front of him, so high.
const claps = (
	base: Pose,
	n: number,
	from: number,
	to: number,
	out: number,
	up: number,
): [number, Pose][] => {
	const keys: [number, Pose][] = [];
	const step = (to - from) / (n * 2);
	for (let i = 0; i < n * 2; i++) {
		keys.push([
			from + step * (i + 1),
			{
				...base,
				clasp: 1,
				claspOut: out,
				claspUp: up,
				claspApart: i % 2 === 0 ? 0.5 : 0,
			},
		]);
	}
	return keys;
};
// Up out of his chair at the table.
const TABLE_UP: [number, Pose][] = [
	[0, SAT],
	[
		0.3,
		pose({
			hipN: 60,
			kneeN: 78,
			hipF: 62,
			kneeF: 82,
			lean: 32,
			shN: 26,
			elN: 40,
			shF: 28,
			elF: 42,
			abN: 12,
			abF: 12,
			wide: 0.4,
			plant: 0.5,
		}),
	],
	[
		0.65,
		pose({
			hipN: 16,
			kneeN: 22,
			hipF: 20,
			kneeF: 24,
			lean: 12,
			shN: 12,
			elN: 24,
			shF: 14,
			elF: 26,
			abN: 10,
			abF: 10,
			wide: 0.28,
		}),
	],
	[1, P.easy],
];
// His arms up over his head, out wide, to the sky - looking up at it.
const TO_SKY = stood({
	shN: 150,
	elN: 24,
	abN: 34,
	shF: 150,
	elF: 24,
	abF: 34,
	nod: -30,
	lean: -6,
	yell: 0.5,
});
// His arms open wide.
const ARMS_OPEN = stood({
	shN: 50,
	elN: 24,
	abN: 64,
	shF: 50,
	elF: 24,
	abF: 64,
	wrN: 20,
	wrF: 20,
	lean: -4,
	nod: -6,
	grin: 1,
});
// A fist up over his head.
const FIST_UP = stood({ shN: 168, elN: 10, abN: 12, nod: -8, yell: 0.7 });
// Waving to the room, his hand up by his head.
const WAVE = (out: number) =>
	stood({ shN: 140, elN: 40, abN: out, wrN: 10, nod: -4, grin: 1 });
const waving = (from: number, to: number): [number, Pose][] => {
	const keys: [number, Pose][] = [];
	const n = 5;
	for (let i = 0; i < n; i++) {
		keys.push([from + ((to - from) * i) / (n - 1), WAVE(i % 2 ? 46 : 26)]);
	}
	return keys;
};

// ---- ON THE BENCH (see benchLife.ts) ------------------------------------------
// HOW A MAN SITS ON THE BENCH WATCHING, as the broadcasts show the benches
// (Alex's 1080p game videos, 2026-12-01): in the low chair, his knees as
// high as his seat (as "sit" has him), each his own way and holding it -
// bent forward, his forearms on his thighs and his hands together between
// his knees (the most of them); forward with his arms folded on his knees;
// sat back with his arms folded; a hand up at his chin; his hands on his
// knees; slumped back, his hands in his lap.
const ON_BENCH = pose({
	hipN: 110,
	kneeN: 110,
	hipF: 106,
	kneeF: 106,
	shN: 30,
	elN: 52,
	shF: 26,
	elF: 56,
	lean: -6,
	abN: 14,
	abF: 14,
	wide: 0.35,
	seat: 1,
});
const benched = (o: Partial<Pose>): Pose => ({ ...ON_BENCH, ...o });
// Bent forward over his knees, his forearms on his thighs, his hands
// clasped between his knees, looking up at the play (fitted: elbows on the
// middle of his thighs, hands in by his knees).
const BENCH_LEAN = benched({
	lean: 26,
	clasp: 1,
	claspOut: 0.72,
	claspUp: -0.9,
	claspApart: 0.05,
	nod: -24,
});
// Forward over his knees, his arms folded on them.
const BENCH_FOLD = benched({ lean: 27, foldN: 1, foldF: 1, nod: -28 });
// Sat back, his arms folded.
const BENCH_BACK = benched({ lean: -6, foldN: 1, foldF: 1, nod: 2 });
// A hand up at his chin, the other on his thigh.
const BENCH_CHIN = benched({
	lean: 14,
	faceN: 1,
	faceHi: 0,
	onKneeF: 1,
	nod: -4,
});
// Sat up, his hands on his knees.
const BENCH_KNEES = benched({ lean: 8, onKneeN: 1, onKneeF: 1, nod: -4 });
// Slumped back in it, his hands in his lap.
const BENCH_SLUMP = benched({
	lean: -12,
	shN: 12,
	elN: 74,
	abN: 22,
	shF: 10,
	elF: 78,
	abF: 22,
	wide: 0.45,
	nod: 8,
});
// Down beside his chair for his bottle, his near hand on the floor by it, his
// other on his knee; back over his near shoulder for his towel off the back
// of his chair.
const BENCH_REACH_DOWN = benched({
	lean: 38,
	tilt: -14,
	twist: -10,
	shN: 8,
	elN: 12,
	abN: 24,
	nod: 18,
	onKneeF: 1,
});
const BENCH_REACH_BACK = benched({
	lean: -4,
	twist: -28,
	tilt: 6,
	shN: -38,
	elN: 50,
	abN: 34,
	nod: 4,
	onKneeF: 1,
});
// (Each way of sitting breathes: two frames a little apart, slowly.)
const breathing = (q: Pose) => (i: number) =>
	i ? { ...q, lean: q.lean + 2, nod: q.nod - 2 } : q;
// HANDS SLAPPED with the man in the next chair (see benchUpFive), up high
// between them: when, and his arm then.
export const FIVE_AT = 0.52;
const FIVE_UP = { sh: 155, el: 10, ab: 4, twist: -6, tilt: -2, tuck: 1 };

// A TOWEL WAVED over his head (see benchUpTowel): from and to how far
// through, swung side to side so many times - his arm out to his side and
// back in, the towel hanging from his fist the other way (see benchHeld.ts).
export const TOWEL_WAVE = { from: 0.14, to: 0.84, swings: 3, out: 16 };
export const towelSwing = (phase: number): number => {
	const u = (phase - TOWEL_WAVE.from) / (TOWEL_WAVE.to - TOWEL_WAVE.from);
	return u <= 0 || u >= 1
		? 0
		: Math.sin(u * TOWEL_WAVE.swings * 2 * Math.PI) * Math.sin(u * Math.PI);
};
const towelWave = (): [number, Pose][] => {
	const keys: [number, Pose][] = [];
	const n = TOWEL_WAVE.swings * 4;
	for (let i = 1; i < n; i++) {
		const u = TOWEL_WAVE.from + ((TOWEL_WAVE.to - TOWEL_WAVE.from) * i) / n;
		const w = towelSwing(u);
		keys.push([
			u,
			stood({
				shN: 168 - 4 * Math.abs(w),
				elN: 18,
				abN: 24 + TOWEL_WAVE.out * w,
				shF: 118,
				elF: 34,
				abF: 32,
				yell: 1,
				nod: -8,
				lean: -3,
			}),
		]);
	}
	return keys;
};

// Down on a knee, a board on the other, his left hand on its edge.
const atBoard = (o: Partial<Pose>): Pose =>
	pose({
		hipN: -4,
		kneeN: 100,
		hipF: 92,
		kneeF: 94,
		twist: 8,
		shF: 16,
		elF: 35,
		abF: 5,
		wide: 0.2,
		...o,
	});
// Down on one knee (his right), the other up in front of him.
const kneeling = (i: number): Partial<Pose> => ({
	hipN: -4,
	kneeN: 100,
	hipF: 92,
	kneeF: 94,
	lean: 8 + i,
	shN: 38,
	elN: 58,
	shF: 44,
	elF: 52,
	wide: 0.2,
});
// (Nothing in his hands: his forearms on that knee, the one across the other,
// and over it.)
const kneelRest = (i: number): Pose =>
	pose({
		...kneeling(i),
		lean: 18 + i,
		nod: -8,
		shF: 9,
		elF: 69,
		abF: -5,
		shN: 10,
		elN: 60,
		abN: -33,
	});

// (His front leg, his back one, thigh and knee, and his trunk: the thigh and
// shin that reach from his hips, going back and down, to a front foot that
// stays and a back one that steps.)
const KNEEL_LEGS: [number, number, number, number, number, number][] = [
	[0.1, 9, 15, 10, 38, 7],
	[0.2, 18, 26, 8, 54, 12],
	[0.3, 30, 40, -2, 57, 17],
	[0.4, 41, 52, -13, 53, 20],
	[0.5, 53, 63, -15, 59, 22],
	[0.6, 63, 70, -8, 76, 22],
	[0.7, 74, 80, -4, 88, 21],
	[0.8, 84, 88, -3, 95, 20],
	[0.9, 90, 93, -4, 98, 19],
];
const KNEEL_DOWN_KEYS: [number, Pose][] = [
	[0, P.easy],
	...KNEEL_LEGS.map(([u, hipF, kneeF, hipN, kneeN, lean]): [number, Pose] => {
		const w = u * u * (3 - 2 * u);
		return [
			u,
			{
				...lerpPose(P.easy, kneelRest(0), w),
				hipF,
				kneeF,
				hipN,
				kneeN,
				lean,
			},
		];
	}),
	[1, kneelRest(0)],
];

// THE DUNK. NBA men on film (a frame at a time): on the run, a long last
// stride planted heel first out in front of him, all but straight, his trunk up
// over it; carried over it, the other knee driven up as high as his hip and the
// leg he goes up off out straight behind him as it leaves the floor; that knee
// coming down again as his arm goes over, his heels up behind him. Off both
// feet, a hop onto the two of them out in front, down over them and up. Either
// way the ball is at his waist as he plants, at his chest as his feet leave the
// floor, up past his face a third of the way to the rim, over his head only for
// the last third of it - and down through the rim. Never up over his head from
// the off, floated in under it.
// Thrown down with the rim to hang on, he swings in under it, his knees up in
// front of him, and back; on through it at any pace, his arms come down past
// his face as he does, and he is down on the floor and going.
// (Fractions of the act: off the floor at 0.16, thrown down at 0.445, hung on
// the rim from 0.502 to 0.651 if he hangs, down at 0.9 - see director.ts.)
//
// Every dunk is a pair, as every finish is: its LEGS and its ARMS.
const LEGS_DUNK_ONE: FinishRow[] = [
	[0, { hipN: -26, kneeN: 46, hipF: 32, kneeF: 12, toe: 0, lean: 1 }],
	[0.06, { hipN: 0, kneeN: 86, hipF: 26, kneeF: 46, toe: 0, lean: 5 }],
	[0.12, { hipN: 56, kneeN: 102, hipF: 8, kneeF: 40, toe: 0.4, lean: 5 }],
	[0.16, { hipN: 84, kneeN: 100, hipF: -14, kneeF: 12, toe: 1, lean: 3 }],
	[0.25, { hipN: 90, kneeN: 98, hipF: -20, kneeF: 34, toe: 1, lean: 0 }],
	[0.34, { hipN: 70, kneeN: 92, hipF: -16, kneeF: 48, toe: 1, lean: -3 }],
	[0.4, { hipN: 48, kneeN: 76, hipF: -10, kneeF: 50, toe: 1, lean: -3 }],
	[0.445, { hipN: 36, kneeN: 58, hipF: -2, kneeF: 42, toe: 1, lean: 6 }],
	[0.502, { hipN: 18, kneeN: 40, hipF: -4, kneeF: 38, toe: 1, lean: 6 }],
	[0.66, { hipN: 6, kneeN: 28, hipF: 8, kneeF: 34, toe: 1, lean: 2 }],
	[0.78, { hipN: 18, kneeN: 34, hipF: 4, kneeF: 28, toe: 0.6, lean: 4 }],
	[0.86, { hipN: 28, kneeN: 40, hipF: 12, kneeF: 24, toe: 0.3, lean: 6 }],
	[0.93, { hipN: 34, kneeN: 66, hipF: 20, kneeF: 56, toe: 0, lean: 15 }],
	[1, { hipN: 8, kneeN: 36, hipF: 4, kneeF: 32, toe: 0, lean: 9 }],
];
const LEGS_DUNK_TWO: FinishRow[] = [
	[
		0,
		{ hipN: 34, kneeN: 48, hipF: 26, kneeF: 44, wide: 0.38, toe: 0, lean: 13 },
	],
	[
		0.08,
		{ hipN: 58, kneeN: 90, hipF: 52, kneeF: 86, wide: 0.38, toe: 0, lean: 26 },
	],
	[0.16, { hipN: 4, kneeN: 8, hipF: 0, kneeF: 8, wide: 0.28, toe: 1, lean: 6 }],
	[
		0.25,
		{ hipN: 12, kneeN: 40, hipF: 4, kneeF: 48, wide: 0.22, toe: 1, lean: 0 },
	],
	[
		0.34,
		{ hipN: 8, kneeN: 54, hipF: 0, kneeF: 66, wide: 0.22, toe: 1, lean: -4 },
	],
	[
		0.4,
		{ hipN: 6, kneeN: 54, hipF: 0, kneeF: 66, wide: 0.22, toe: 1, lean: -3 },
	],
	[
		0.445,
		{ hipN: 24, kneeN: 44, hipF: 18, kneeF: 50, wide: 0.24, toe: 1, lean: 6 },
	],
	[
		0.502,
		{ hipN: 14, kneeN: 32, hipF: 8, kneeF: 38, wide: 0.24, toe: 1, lean: 6 },
	],
	[
		0.66,
		{ hipN: 4, kneeN: 24, hipF: 8, kneeF: 32, wide: 0.24, toe: 1, lean: 2 },
	],
	[
		0.78,
		{ hipN: 14, kneeN: 28, hipF: 12, kneeF: 30, wide: 0.3, toe: 0.6, lean: 4 },
	],
	[
		0.86,
		{ hipN: 24, kneeN: 32, hipF: 20, kneeF: 30, wide: 0.36, toe: 0.3, lean: 7 },
	],
	[
		0.93,
		{ hipN: 38, kneeN: 68, hipF: 36, kneeF: 66, wide: 0.4, toe: 0, lean: 17 },
	],
	[1, { hipN: 12, kneeN: 36, hipF: 10, kneeF: 34, wide: 0.3, toe: 0, lean: 9 }],
];
// (His swing in under the rim as he hangs on it: his knees up in front of him
// and his feet back under them, one further than the other, and down again as
// he lets go of it.)
const SWUNG: FinishRow[] = [
	[0.445, { curlN: 0, curlF: 0, raiseN: 0, raiseF: 0 }],
	[0.502, { curlN: 26, curlF: 12, raiseN: 20, raiseF: 8 }],
	[0.58, { curlN: 48, curlF: 34, raiseN: 40, raiseF: 26 }],
	[0.66, { curlN: 34, curlF: 30, raiseN: 24, raiseF: 14 }],
	[0.78, { curlN: 0, curlF: 0, raiseN: 0, raiseF: 0 }],
];
// (Off both, but his left knee driven up as he goes and kept up.)
const LEGS_DUNK_KNEE: FinishRow[] = LEGS_DUNK_TWO.map(([t, r]) => {
	const up = t <= 0.16 || t >= 0.66 ? 0 : t < 0.3 ? 0.8 : t < 0.42 ? 1 : 0.6;
	return [
		t,
		{
			...r,
			hipF: r.hipF! + (74 - r.hipF!) * up,
			kneeF: r.kneeF! + (102 - r.kneeF!) * up,
		},
	];
});
// The ball, in the one hand (his right) or both: at his waist, his chest, past
// his face, up over his head and down through it...
type ArmRow = [number, Partial<Pose>];
const SLAM_N: ArmRow[] = [
	[0, { shN: 26, elN: 96, abN: 10, wrN: 0 }],
	[0.08, { shN: 34, elN: 104, abN: 8, wrN: 0 }],
	[0.16, { shN: 60, elN: 112, abN: 6, wrN: 6 }],
	[0.25, { shN: 110, elN: 94, abN: 6, wrN: 14 }],
	[0.33, { shN: 156, elN: 58, abN: 0, wrN: 20 }],
	[0.374, { shN: 185, elN: 36, abN: -10, wrN: 16 }],
	[0.412, { shN: 182, elN: 20, abN: -10, wrN: -20 }],
	[0.446, { shN: 178, elN: 5, abN: -10, wrN: -58 }],
	[0.502, { shN: 170, elN: 6, abN: -8, wrN: -30 }],
	[0.66, { shN: 174, elN: 4, abN: -6, wrN: 0 }],
	[0.78, { shN: 126, elN: 34, abN: 6, wrN: 0 }],
	[0.9, { shN: 58, elN: 48, abN: 14, wrN: 0 }],
	[1, { shN: 20, elN: 40, abN: 12, wrN: 0 }],
];
// (Not hung on: on down out of it, his elbow bending as his hand comes off the
// rim past his face, down in front of him by the time he is on the floor.)
const DOWN_N: ArmRow[] = [
	[0.47, { shN: 146, elN: 44, abN: -4, wrN: -56 }],
	[0.502, { shN: 122, elN: 88, abN: 4, wrN: -44 }],
	[0.6, { shN: 88, elN: 96, abN: 12, wrN: -24 }],
	[0.72, { shN: 58, elN: 82, abN: 16, wrN: -8 }],
	[0.9, { shN: 40, elN: 62, abN: 18, wrN: 0 }],
	[1, { shN: 18, elN: 46, abN: 12, wrN: 0 }],
];
const bothOn = (
	rows: ArmRow[],
	// (How far out from his sides his arms are, his hands on the ball.)
	apart = (_t: number) => -4,
	// (And his elbows in under it: see Pose.tuck.)
	tuck?: (t: number) => number,
): FinishRow[] =>
	rows.map(([t, r]) => [
		t,
		{
			...r,
			shF: r.shN! - (t < 0.5 ? 3 : 1),
			elF: r.elN! + 3,
			abF: t < 0.75 ? apart(t) : r.abN!,
			abN: t < 0.75 ? apart(t) : r.abN!,
			wrF: r.wrN!,
			...(tuck ? { tuck: tuck(t) } : {}),
		},
	]);
// ... and his other arm, if it is not on it: a hand on the ball till it is up
// by his face, then out to his side, keeping his man off and his balance, down
// as he swings through...
const FREE_F: ArmRow[] = [
	[0, { shF: 40, elF: 104, abF: -8 }],
	[0.08, { shF: 48, elF: 108, abF: -8 }],
	[0.16, { shF: 66, elF: 106, abF: -4 }],
	[0.25, { shF: 82, elF: 84, abF: 12 }],
	[0.33, { shF: 72, elF: 58, abF: 32 }],
	[0.4, { shF: 60, elF: 42, abF: 44 }],
	[0.446, { shF: 44, elF: 40, abF: 40 }],
	[0.502, { shF: 34, elF: 44, abF: 36 }],
	[0.66, { shF: 22, elF: 50, abF: 34 }],
	[0.78, { shF: 38, elF: 44, abF: 34 }],
	[0.9, { shF: 40, elF: 42, abF: 26 }],
	[1, { shF: 22, elF: 40, abF: 14 }],
];
// ... or flung up and out like a wing.
const WING_F: ArmRow[] = [
	...FREE_F.slice(0, 3),
	[0.25, { shF: 100, elF: 60, abF: 34 }],
	[0.33, { shF: 122, elF: 26, abF: 56 }],
	[0.4, { shF: 128, elF: 20, abF: 62 }],
	[0.446, { shF: 108, elF: 22, abF: 60 }],
	[0.502, { shF: 90, elF: 28, abF: 54 }],
	[0.66, { shF: 44, elF: 44, abF: 42 }],
	...FREE_F.slice(-3),
];
// (Thrown down in the one hand, that arm goes up over the rim by his other
// shoulder dropping away under it, not out to his side.)
const REACHES: ArmRow[] = [
	[0, { tilt: 0 }],
	[0.16, { tilt: 0 }],
	[0.33, { tilt: 6 }],
	[0.4, { tilt: 11 }],
	[0.446, { tilt: 13 }],
	[0.502, { tilt: 10 }],
	[0.66, { tilt: 6 }],
	[0.78, { tilt: 2 }],
	[0.9, { tilt: 0 }],
	[1, { tilt: 0 }],
];
// (In both of them he is no more square under it: NBA men off film, 8 two-handed
// dunks, had it a third of a foot and more off to one side of the middle of their
// hips as it went.)
const OVER_ONE: FinishRow[] = [
	[0.25, { tilt: 0 }],
	[0.374, { tilt: -9 }],
	[0.446, { tilt: -12 }],
	[0.502, { tilt: -10 }],
	[0.66, { tilt: -4 }],
	[0.78, { tilt: 0 }],
];
const overOne = (rows: FinishRow[]): FinishRow[] =>
	rows.map(([t, r]) => [t, { ...r, tilt: rowAt(OVER_ONE, t, "tilt") }]);
const armsOf = (n: ArmRow[], f: ArmRow[]): FinishRow[] =>
	[...new Set([...n, ...f].map(([t]) => t))]
		.sort((a, b) => a - b)
		.map((t) => {
			const r: Partial<Pose> = {};
			for (const rows of [n, f, REACHES]) {
				for (const k of Object.keys(rows[0]![1]) as (keyof Pose)[]) {
					r[k] = rowAt(rows, t, k);
				}
			}
			return [t, r];
		});
// (What is done with it on the way up: over at the top as any other.)
const upBy = (rise: ArmRow[], from: ArmRow[] = SLAM_N, at = 0.4): ArmRow[] => [
	...rise,
	...from.filter(([t]) => t >= at),
];
// Pumped: up past his face with it, down to his chest, and up again.
const PUMP_N = upBy([
	...SLAM_N.slice(0, 2),
	[0.16, { shN: 72, elN: 104, abN: 6, wrN: 6 }],
	[0.21, { shN: 138, elN: 54, abN: 6, wrN: 10 }],
	[0.29, { shN: 50, elN: 108, abN: 14, wrN: 0 }],
	[0.36, { shN: 164, elN: 52, abN: 8, wrN: 16 }],
]);
// Cocked way back behind his head, and whipped over.
const TOMA_N = upBy(
	[
		...SLAM_N.slice(0, 3),
		[0.25, { shN: 128, elN: 100, abN: 14, wrN: 16 }],
		[0.32, { shN: 182, elN: 88, abN: 12, wrN: 24 }],
		[0.36, { shN: 203, elN: 78, abN: 8, wrN: 24 }],
		[0.402, { shN: 192, elN: 42, abN: 4, wrN: 0 }],
	],
	SLAM_N,
	0.44,
);
// Cupped in his right, down past his hip, back and up behind him and over the
// top - straight out from his side where it is all one which way round the arm
// has come: from there it has come up over - and down through the rim.
const MILL_N = upBy(
	[
		[0, { shN: 26, elN: 90, abN: 8, wrN: 0 }],
		[0.087, { shN: 6, elN: 14, abN: 20, wrN: 0 }],
		[0.16, { shN: -46, elN: 8, abN: 50, wrN: 0 }],
		[0.2555, { shN: -64, elN: 4, abN: 90, wrN: 0 }],
		[0.256, { shN: 204, elN: 4, abN: 90, wrN: 0 }],
		[0.376, { shN: 192, elN: 12, abN: 22, wrN: 0 }],
	],
	SLAM_N,
	0.44,
);
// Tucked in at his chest in both hands as he goes round, up over his head as he
// comes square again.
const ROUND_N = upBy(
	[
		[0, { shN: 26, elN: 92, abN: 0, wrN: 0 }],
		[0.087, { shN: 22, elN: 36, abN: 0, wrN: 0 }],
		[0.16, { shN: 44, elN: 112, abN: 0, wrN: 0 }],
		[0.232, { shN: 52, elN: 108, abN: 0, wrN: 0 }],
		[0.304, { shN: 92, elN: 82, abN: 0, wrN: 0 }],
		[0.376, { shN: 172, elN: 40, abN: 0, wrN: 10 }],
	],
	SLAM_N,
	0.4,
);
// (His knees up under him going round.)
const LEGS_DUNK_ROUND: FinishRow[] = [
	...LEGS_DUNK_TWO.slice(0, 2),
	[
		0.16,
		{ hipN: 8, kneeN: 24, hipF: 14, kneeF: 32, wide: 0.24, toe: 1, lean: 6 },
	],
	[
		0.232,
		{ hipN: 44, kneeN: 78, hipF: 52, kneeF: 86, wide: 0.2, toe: 1, lean: 2 },
	],
	[
		0.31,
		{ hipN: 34, kneeN: 68, hipF: 44, kneeF: 78, wide: 0.2, toe: 1, lean: 0 },
	],
	...LEGS_DUNK_TWO.filter(([t]) => t >= 0.4),
];
// (Each dunk: what his right does with it, his other arm - or both on it - and
// his legs off both feet, if not as most.)
type DunkMove = { n: ArmRow[]; f?: ArmRow[]; legs?: FinishRow[] };
const DUNK_MOVES = {
	dunk: { n: SLAM_N },
	dunkKnee: { n: SLAM_N, legs: LEGS_DUNK_KNEE },
	dunk1: { n: SLAM_N, f: FREE_F },
	dunk1Wing: { n: SLAM_N, f: WING_F },
	dunkPump: { n: PUMP_N },
	dunkPump1: { n: PUMP_N, f: FREE_F },
	windmill: { n: MILL_N, f: FREE_F },
	dunk360: { n: ROUND_N, legs: LEGS_DUNK_ROUND },
	tomahawk: { n: TOMA_N, f: FREE_F },
	tomahawkTwo: { n: TOMA_N },
} satisfies Record<string, DunkMove>;
type DunkName = keyof typeof DUNK_MOVES;
// OFF A LOB (see Act.thrownUp). NBA men on film: nothing in his hands to carry
// up, he swings both arms, low and back behind him in his last strides, up
// past his face only as he leaves the floor; goes up under the ball, chest up
// at it, and has it at the full reach of his arms a third to two thirds of the
// way up; then takes it to the rim - drawn back behind his head, or down by his
// ear in both hands when he has the time - and throws it down. His legs: off
// the one foot, that leg left trailing, the other coming down to it, his heels
// up behind him or the two of them split wide; off both, his heels come up
// behind him as he arches back for it. (It is in his hands at LOB_MET of the
// move, whenever that is: the act's clock has it there - see meetsLob
// in dunkUp.ts.)
export const LOB_MET = 0.27;
const LOB_UP_N: ArmRow[] = [
	[0, { shN: -30, elN: 58, abN: 14, wrN: 0 }],
	[0.07, { shN: -52, elN: 44, abN: 16, wrN: 0 }],
	[0.115, { shN: 6, elN: 62, abN: 8, wrN: 0 }],
	[0.16, { shN: 92, elN: 74, abN: 0, wrN: 4 }],
	[0.21, { shN: 142, elN: 44, abN: -2, wrN: 12 }],
	[LOB_MET, { shN: 168, elN: 10, abN: -2, wrN: 14 }],
];
// (Both hands: his arms come in to it over his head, a ball's width between
// them as it gets there.)
const LOB_IN: FinishRow[] = [
	[0.07, { abN: 14, tuck: 0 }],
	[0.16, { abN: -4, tuck: 0.4 }],
	[0.21, { abN: -8, tuck: 0.6 }],
	[LOB_MET, { abN: -11, tuck: 0.8 }],
	[0.33, { abN: -8, tuck: 0.6 }],
	[0.42, { abN: -4, tuck: 0 }],
];
const lobApart = (t: number): number => rowAt(LOB_IN, t, "abN");
const lobTuck = (t: number): number => rowAt(LOB_IN, t, "tuck");
// (Straight back behind his head with it and over.)
const LOB_SLAM_N = upBy(
	[
		...LOB_UP_N,
		[0.29, { shN: 172, elN: 14, abN: -2, wrN: 22 }],
		[0.335, { shN: 181, elN: 48, abN: -4, wrN: 22 }],
		[0.375, { shN: 183, elN: 38, abN: -8, wrN: 6 }],
	],
	SLAM_N,
	0.41,
);
// (Down by his ear, and up again.)
const LOB_DRAWN_N = upBy(
	[
		...LOB_UP_N,
		[0.285, { shN: 164, elN: 26, abN: 0, wrN: 18 }],
		[0.33, { shN: 132, elN: 96, abN: 6, wrN: 14 }],
		[0.375, { shN: 158, elN: 70, abN: 0, wrN: 20 }],
	],
	SLAM_N,
	0.415,
);
// (Way back, his elbow up over his ear.)
const LOB_TOMA_N = upBy(
	[
		...LOB_UP_N,
		[0.29, { shN: 174, elN: 18, abN: 2, wrN: 22 }],
		[0.335, { shN: 192, elN: 80, abN: 8, wrN: 26 }],
		[0.375, { shN: 200, elN: 78, abN: 8, wrN: 22 }],
		[0.41, { shN: 188, elN: 38, abN: 2, wrN: -4 }],
	],
	SLAM_N,
	0.44,
);
// (Going to get it in the one hand, his other goes up after it part of the
// way, and out to his side as he brings it over.)
const LOB_FREE_F: ArmRow[] = [
	[0, { shF: -26, elF: 56, abF: 14 }],
	[0.07, { shF: -46, elF: 42, abF: 18 }],
	[0.115, { shF: 4, elF: 60, abF: 10 }],
	[0.16, { shF: 78, elF: 76, abF: 6 }],
	[0.21, { shF: 118, elF: 58, abF: 12 }],
	[LOB_MET, { shF: 128, elF: 46, abF: 20 }],
	[0.335, { shF: 98, elF: 50, abF: 36 }],
	...FREE_F.filter(([t]) => t >= 0.4),
];
const LOB_WING_F: ArmRow[] = [
	...LOB_FREE_F.slice(0, 6),
	[0.335, { shF: 126, elF: 28, abF: 52 }],
	...WING_F.filter(([t]) => t >= 0.4),
];
const legsBy = (from: FinishRow[], air: FinishRow[]): FinishRow[] => [
	...from.filter(([t]) => t <= 0.16),
	...air,
	...from.filter(([t]) => t > 0.446),
];
// (The leg he goes up off as long as it was as he left the floor, nearly, so
// his hips go up as his jump does: his heels come up behind him by their own
// fields, over and above how they hang - see HEELS.)
const LEGS_LOB_ONE = legsBy(LEGS_DUNK_ONE, [
	[0.22, { hipN: 84, kneeN: 94, hipF: -12, kneeF: 12, toe: 1, lean: -1 }],
	[0.28, { hipN: 66, kneeN: 88, hipF: -10, kneeF: 16, toe: 1, lean: -6 }],
	[0.35, { hipN: 44, kneeN: 76, hipF: -8, kneeF: 26, toe: 1, lean: -7 }],
	[0.4, { hipN: 36, kneeN: 66, hipF: -5, kneeF: 34, toe: 1, lean: -2 }],
	[0.445, { hipN: 36, kneeN: 58, hipF: -2, kneeF: 42, toe: 1, lean: 6 }],
]);
const LEGS_LOB_SPLIT = legsBy(LEGS_DUNK_ONE, [
	[0.22, { hipN: 90, kneeN: 88, hipF: -12, kneeF: 12, toe: 1, lean: -1 }],
	[0.28, { hipN: 84, kneeN: 64, hipF: -10, kneeF: 16, toe: 1, lean: -5 }],
	[0.35, { hipN: 72, kneeN: 50, hipF: -8, kneeF: 26, toe: 1, lean: -6 }],
	[0.4, { hipN: 58, kneeN: 52, hipF: -5, kneeF: 34, toe: 1, lean: -2 }],
	[0.445, { hipN: 42, kneeN: 56, hipF: -2, kneeF: 42, toe: 1, lean: 6 }],
]);
const LEGS_LOB_TWO = legsBy(LEGS_DUNK_TWO, [
	[
		0.22,
		{ hipN: 6, kneeN: 16, hipF: 0, kneeF: 20, wide: 0.25, toe: 1, lean: -1 },
	],
	[
		0.28,
		{ hipN: 2, kneeN: 22, hipF: -4, kneeF: 26, wide: 0.28, toe: 1, lean: -7 },
	],
	[
		0.35,
		{ hipN: 4, kneeN: 30, hipF: -2, kneeF: 36, wide: 0.3, toe: 1, lean: -7 },
	],
	[
		0.4,
		{ hipN: 10, kneeN: 38, hipF: 4, kneeF: 44, wide: 0.28, toe: 1, lean: -2 },
	],
	[
		0.445,
		{ hipN: 24, kneeN: 44, hipF: 18, kneeF: 50, wide: 0.24, toe: 1, lean: 6 },
	],
]);
// (His heels, up behind him as he goes up and arches back for it, and down
// again as he throws it down.)
const HEELS_ONE: ArmRow[] = [
	[0.16, { curlF: 0, raiseF: 0 }],
	[0.22, { curlF: 6, raiseF: -8 }],
	[0.28, { curlF: 28, raiseF: -12 }],
	[0.35, { curlF: 38, raiseF: -10 }],
	[0.4, { curlF: 28, raiseF: -4 }],
	[0.5, { curlF: 0, raiseF: 0 }],
];
const HEELS_SPLIT: ArmRow[] = [
	[0.16, { curlF: 0, raiseF: 0 }],
	[0.22, { curlF: 2, raiseF: -12 }],
	[0.28, { curlF: 8, raiseF: -20 }],
	[0.35, { curlF: 12, raiseF: -20 }],
	[0.4, { curlF: 8, raiseF: -10 }],
	[0.5, { curlF: 0, raiseF: 0 }],
];
const HEELS_TWO: ArmRow[] = [
	[0.16, { curlN: 0, curlF: 0 }],
	[0.22, { curlN: 12, curlF: 2 }],
	[0.28, { curlN: 36, curlF: 12 }],
	[0.35, { curlN: 44, curlF: 20 }],
	[0.4, { curlN: 30, curlF: 14 }],
	[0.5, { curlN: 0, curlF: 0 }],
];
const LOB_MOVES: Partial<Record<DunkName, DunkMove & { split?: true }>> = {
	dunk: { n: LOB_SLAM_N },
	dunkKnee: { n: LOB_DRAWN_N, split: true },
	dunk1: { n: LOB_SLAM_N, f: LOB_FREE_F },
	dunk1Wing: { n: LOB_SLAM_N, f: LOB_WING_F, split: true },
	dunkPump: { n: LOB_DRAWN_N },
	dunkPump1: { n: LOB_DRAWN_N, f: LOB_FREE_F },
	tomahawk: { n: LOB_TOMA_N, f: LOB_FREE_F, split: true },
	tomahawkTwo: { n: LOB_TOMA_N },
};
// (As he goes up for it - off the `one` foot, or both; a 360 off both - and
// down from it: `hung` on the rim, or on through it. Or `thrownUp` to him.)
const dunkKeys = (
	name: DunkName,
	one: boolean,
	hung: boolean,
	thrownUp = false,
): [number, Pose][] => {
	const lob = thrownUp ? LOB_MOVES[name] : undefined;
	const { n, f, legs }: DunkMove = lob ?? DUNK_MOVES[name];
	const rows = hung ? n : [...n.filter(([t]) => t <= 0.446), ...DOWN_N];
	const under = lob
		? one
			? lob.split
				? LEGS_LOB_SPLIT
				: LEGS_LOB_ONE
			: LEGS_LOB_TWO
		: ((one && name !== "dunk360" ? LEGS_DUNK_ONE : legs) ?? LEGS_DUNK_TWO);
	const arms = f
		? armsOf(rows, f)
		: overOne(bothOn(rows, lob && lobApart, lob && lobTuck));
	if (lob) {
		const heels = one ? (lob.split ? HEELS_SPLIT : HEELS_ONE) : HEELS_TWO;
		const swung = hung ? SWUNG : [];
		return finishKeys(under, [
			...arms,
			...[...heels, ...swung].map(([t]): FinishRow => [t, {}]),
		]).map(([t, p]) => {
			const at = (k: keyof Pose) =>
				(t > 0.16 && t < 0.5 ? rowAt(heels, t, k) : 0) +
				(hung && t > 0.445 && t < 0.78 ? rowAt(SWUNG, t, k) : 0);
			return [
				t,
				{
					...p,
					curlN: at("curlN"),
					curlF: at("curlF"),
					raiseN: at("raiseN"),
					raiseF: at("raiseF"),
				},
			];
		});
	}
	return hung
		? finishKeys(under, [
				...arms,
				...SWUNG.map(([t]): FinishRow => [t, {}]),
			]).map(([t, p]) => [
				t,
				t > 0.445 && t < 0.78
					? {
							...p,
							curlN: rowAt(SWUNG, t, "curlN"),
							curlF: rowAt(SWUNG, t, "curlF"),
							raiseN: rowAt(SWUNG, t, "raiseN"),
							raiseF: rowAt(SWUNG, t, "raiseF"),
						}
					: p,
			])
		: finishKeys(under, arms);
};
const twoArmDunk = { kind: "act", n: 12 } as const;
const oneArmDunk = { kind: "act", n: 12, oneArmRim: true } as const;

// Rim protection starts from a staggered plant. Load both knees before
// takeoff, then lead with the elbow and finish extending just before the
// director's contact at 0.42. The second arm either follows or balances.
const blockRise = (both: boolean): [number, Pose][] => [
	[
		0,
		pose({
			hipN: 23,
			kneeN: 56,
			hipF: 34,
			kneeF: 54,
			shN: 46,
			elN: 92,
			shF: 40,
			elF: 96,
			lean: 12,
		}),
	],
	[
		0.06,
		pose({
			hipN: 31,
			kneeN: 72,
			hipF: 42,
			kneeF: 70,
			shN: 66,
			elN: 86,
			shF: both ? 62 : 50,
			elF: 88,
			lean: 17,
		}),
	],
	[
		0.22,
		pose({
			hipN: 6,
			kneeN: 22,
			hipF: 16,
			kneeF: 32,
			shN: 128,
			elN: 42,
			shF: both ? 122 : 84,
			elF: both ? 46 : 60,
			abF: both ? 14 : 22,
			lean: 4,
			toe: 0.85,
		}),
	],
];

// A leap for joy (see joyLeap): off the floor from so far through it to so
// far.
export const JOY_LEAP = { off: 0.32, land: 0.8 } as const;
const JOY_DOWN: Partial<Pose> = {
	shN: 112,
	elN: 84,
	abN: 24,
	shF: 108,
	elF: 88,
	abF: 26,
	kneeN: 26,
	kneeF: 28,
	lean: 6,
	wide: 0.3,
	yell: 0.5,
	grin: 1,
};
// ARM IN ARM with the men either side of him: a hand over the shoulders of each
// (see embrace.ts, which has them there: hugN his right, hugF his left) - with
// nobody that side of him, that arm up for joy.
const LINKED: Partial<Pose> = {
	hugN: 1,
	hugF: 1,
	shN: 142,
	elN: 46,
	abN: 24,
	shF: 138,
	elF: 52,
	abF: 26,
	wide: 0.3,
	grin: 1,
};
// THE TROPHY IN HIS HANDS: one each side of its base (feet apart), so far
// out in front of him and up from his chest - held there, up over his head,
// held out to somebody, down on its stand. And handed over: both of them
// with hold of it between so far through and so far.
export const TROPHY_WIDE = 0.62;
const TROPHY_AT = {
	chest: {
		clasp: 1,
		claspApart: TROPHY_WIDE,
		claspOut: 0.86,
		claspUp: -0.5,
	},
	high: {
		clasp: 1,
		claspApart: TROPHY_WIDE,
		claspOut: 0.5,
		claspUp: 2.45,
		lean: -6,
		nod: -16,
		kneeN: 10,
		kneeF: 12,
		wide: 0.4,
		yell: 1,
		grin: 1,
	},
	out: {
		clasp: 1,
		claspApart: TROPHY_WIDE,
		claspOut: 1.5,
		claspUp: -0.45,
		lean: 7,
		grin: 1,
	},
	stand: {
		clasp: 1,
		claspApart: TROPHY_WIDE,
		claspOut: 1.45,
		claspUp: -1.1,
		lean: 14,
		nod: 14,
		kneeN: 18,
		kneeF: 20,
		grin: 0.6,
	},
} satisfies Record<string, Partial<Pose>>;
export const TROPHY_PASS = { in: 0.42, out: 0.62 } as const;

// (Both arms: out to his sides, palms out; clapping, so far apart, so far
// down in it; lifting the house.)
const spread = (sh: number, el: number, ab: number, lean: number) =>
	pose({
		shN: sh,
		elN: el,
		abN: ab,
		wrN: 38,
		shF: sh,
		elF: el,
		abF: ab,
		wrF: 38,
		lean,
	});
const clapped = (apart: number, down: number) =>
	pose({
		clasp: 1,
		claspOut: 1.05,
		claspUp: -0.35 - 2 * down,
		claspApart: apart,
		lean: 8 + 40 * down,
		nod: 4,
	});
const lifted = (sh: number, el: number, ab: number) =>
	pose({
		shN: sh,
		elN: el,
		abN: ab,
		wrN: 48,
		shF: sh,
		elF: el,
		abF: ab,
		wrF: 48,
		lean: 2 - sh / 25,
		nod: -4,
	});

// An official holding up how many shots: a hand up by his shoulder, out in
// front of him, his fingers the number (see sculpt.ts signalOf).
const SHOTS_UP = {
	kind: "act",
	n: 4,
	keys: [
		[0, pose({ shN: 104, elN: 74, abN: 20, shF: -4, elF: 22 })],
		[0.3, pose({ shN: 112, elN: 64, abN: 20, shF: -4, elF: 22, lean: -1 })],
		[1, pose({ shN: 110, elN: 66, abN: 20, shF: -5, elF: 22, lean: -1 })],
	] as [number, Pose][],
} as const;
const HANDS_ON_HIPS = pose({
	shN: -6,
	elN: 56,
	abN: 30,
	shF: -6,
	elF: 56,
	abF: 30,
	onHipN: 1,
	onHipF: 1,
});
const animsMade = <T extends Record<string, Anim>>(table: () => T): T =>
	made(table);
export const ANIMS = animsMade(() => ({
	// Never still: he settles down into his knees and back up, his
	// shoulders swaying over his hips, his hands drifting - easy, but at a
	// player's tempo, not a sleepwalker's: round in about two seconds.
	ready: {
		kind: "loop",
		n: 4,
		fps: 1.9,
		pose: (i) => READY_SWAY[i]!,
	},
	// Off the ball on defense, up on his feet (see P.help): round in about
	// four seconds.
	help: {
		kind: "loop",
		n: 4,
		fps: 1,
		pose: (i) => HELP_SWAY[i]!,
	},
	// Live in his stance: hands working - one up into the lane, then the
	// other - and his weight sinking into his heels and back up onto his toes.
	stance: {
		kind: "loop",
		n: 4,
		fps: 2.8,
		pose: (i) =>
			[
				P.stance,
				{
					...P.stance,
					hipN: 28,
					kneeN: 56,
					hipF: 32,
					kneeF: 60,
					shN: 40,
					elN: 52,
					abN: 30,
					shF: 46,
					elF: 50,
					twist: 4,
				},
				{ ...P.stance, hipN: 20, kneeN: 46, hipF: 24, kneeF: 50 },
				{
					...P.stance,
					hipN: 27,
					kneeN: 55,
					hipF: 31,
					kneeF: 59,
					shN: 18,
					elN: 34,
					abN: 44,
					shF: 68,
					elF: 60,
					twist: -4,
				},
			][i]!,
	},
	// Up on the man with the ball: down in his legs, feet wide, one hand up
	// at the ball and the other down and out - trading them as he goes. Bent
	// well over at the waist, his chest out over his knees: NBA defenders up
	// on the ball on broadcast film, the camera solved off the painted lines,
	// lean 29 to 37 degrees (see GAITS.backpedal).
	guard: {
		kind: "loop",
		n: 2,
		fps: 2.2,
		pose: (i) =>
			pose({
				hipN: 24,
				kneeN: 54,
				hipF: 30,
				kneeF: 56,
				lean: 32,
				wide: 0.95,
				...(i
					? { shN: 20, elN: 44, abN: 26, shF: 66, elF: 36, abF: 20 }
					: { shN: 66, elN: 36, abN: 20, shF: 20, elF: 44, abF: 26 }),
			}),
	},
	// Stood easy while the ball is dead: his weight shifted slowly from one
	// leg onto the other and back - the hip over the leg he stands on, the
	// other knee given, his shoulders the other way.
	easy: {
		kind: "loop",
		n: 4,
		fps: 0.5,
		pose: (i) => EASY_SWAY[i]!,
	},
	// On the lane for the last free throw, from when the shooter has the
	// ball till it leaves his hand: down onto his knees, and up off them
	// as he shoots.
	laneSet: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.easy],
			[0.3, P.laneWait],
			[0.72, { ...P.laneWait, kneeN: 50, kneeF: 54 }],
			[1, P.laneGo],
		],
	},
	// His own ways of waiting on the lane for it (see ownWay) - stood up
	// over it, his arms hanging at his sides (an NBA man on the lane on
	// film, the last free throw: lean 11, the upper arms a little behind
	// plumb, the elbows given 35 to 60 - not held up in front of his chest,
	// which nobody on film did)...
	laneSetUp: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.easy],
			[
				0.3,
				pose({
					hipN: 8,
					kneeN: 20,
					hipF: 12,
					kneeF: 22,
					lean: 9,
					shN: -12,
					elN: 42,
					abN: 5,
					shF: -14,
					elF: 36,
					abF: 6,
					wide: 0.4,
				}),
			],
			[
				0.72,
				pose({
					hipN: 12,
					kneeN: 28,
					hipF: 16,
					kneeF: 30,
					lean: 12,
					shN: -12,
					elN: 46,
					abN: 6,
					shF: -14,
					elF: 40,
					abF: 7,
					wide: 0.44,
				}),
			],
			[1, P.laneGo],
		],
	},
	// ...or stood with his hands on his hips till it goes up.
	laneSetHips: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.easy],
			[
				0.3,
				pose({
					hipN: 6,
					kneeN: 18,
					hipF: 10,
					kneeF: 20,
					lean: 1,
					onHipN: 1,
					onHipF: 1,
					wide: 0.45,
				}),
			],
			[
				0.72,
				pose({
					hipN: 16,
					kneeN: 36,
					hipF: 20,
					kneeF: 40,
					lean: 14,
					onHipN: 0.6,
					onHipF: 0.6,
					wide: 0.5,
				}),
			],
			[1, P.laneGo],
		],
	},
	// (Breathing with it: never quite still.)
	hold: {
		kind: "loop",
		n: 2,
		fps: 1.6,
		pose: (i) => (i ? { ...P.hold, kneeN: 44, kneeF: 46, lean: 15 } : P.hold),
	},
	// Boxing out: his back into the man behind him, sat down low and wide,
	// eyes on the ball - and his arms as NBA men's are on film (box-outs
	// lifted off the Jazz-Lakers broadcast, the camera solved off the
	// court's lines, one more off Thunder-Suns the same): the upper arms
	// down by his sides, a little out and forward (about 10 degrees, film
	// -9 to 21), the elbows bent (80-100) so his forearms come up in front
	// of him - not held up and out at his shoulders, as a coaching drawing
	// has it. Chest up over it: 15 at the waist (film men -8 to 23, a man
	// backing in upright).
	boxOut: {
		kind: "loop",
		n: 2,
		fps: 2.2,
		pose: (i) =>
			pose({
				hipN: 40,
				kneeN: 76 + i * 6,
				hipF: 44,
				kneeF: 78 + i * 6,
				lean: 15,
				shN: 10 + i * 4,
				elN: 85,
				abN: 12,
				shF: 10 - i * 4,
				elF: 85,
				abF: 12,
				wide: 1.05,
			}),
	},
	// His own ways of putting a body on a man for the board (see
	// boxOutWith): his hands up in front of his chest, ready for it...
	boxOutHigh: {
		kind: "loop",
		n: 2,
		fps: 2.2,
		pose: (i) =>
			pose({
				hipN: 38,
				kneeN: 72 + i * 6,
				hipF: 42,
				kneeF: 74 + i * 6,
				lean: 20,
				shN: 33 + i * 4,
				elN: 62,
				abN: 4,
				shF: 33 - i * 4,
				elF: 62,
				abF: 4,
				wide: 1.0,
			}),
	},
	// ...or one arm out wide at his shoulder, feeling for him and taking up
	// the room, the other down and bent, barring him - backing into him
	// upright.
	boxOutWide: {
		kind: "loop",
		n: 2,
		fps: 2.2,
		pose: (i) =>
			pose({
				hipN: 42,
				kneeN: 78 + i * 6,
				hipF: 46,
				kneeF: 80 + i * 6,
				lean: 8,
				shN: 82 + i * 4,
				elN: 82,
				abN: 32,
				shF: 18 - i * 4,
				elF: 105,
				abF: 10,
				wide: 1.1,
			}),
	},
	// Run into a screen: knocked back a step by it, then the shoulder down
	// and fighting his way round it, back into his stance.
	bump: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.stance],
			[
				0.22,
				pose({
					hipN: 12,
					kneeN: 34,
					hipF: 24,
					kneeF: 38,
					lean: -8,
					shN: 78,
					elN: 72,
					abN: 30,
					shF: 64,
					elF: 84,
					abF: 26,
					wide: 0.45,
				}),
			],
			[
				0.62,
				pose({
					hipN: 22,
					kneeN: 48,
					hipF: 34,
					kneeF: 52,
					lean: 24,
					shN: 58,
					elN: 98,
					abN: 42,
					shF: 42,
					elF: 102,
					abF: 38,
					wide: 0.55,
				}),
			],
			[1, P.stance],
		],
	},
	// Getting over a screen, the screener on his right: thin, up out of his
	// stance and side on to him, his right arm up over the front of him and his
	// left in against his own chest; his shoulder and his hips through; then
	// down and after his man, that arm pulled through behind him.
	getOver: {
		kind: "act",
		n: 8,
		keys: [
			[0, P.stance],
			[
				0.34,
				pose({
					hipN: 16,
					kneeN: 40,
					hipF: 20,
					kneeF: 42,
					lean: 12,
					tilt: 7,
					twist: 14,
					shN: 104,
					elN: 58,
					abN: 4,
					shF: 34,
					elF: 104,
					abF: -6,
					wide: 0.45,
				}),
			],
			[
				0.58,
				pose({
					hipN: 20,
					kneeN: 46,
					hipF: 28,
					kneeF: 48,
					lean: 21,
					tilt: 4,
					twist: -10,
					shN: 74,
					elN: 66,
					abN: 16,
					shF: 48,
					elF: 92,
					abF: 2,
					wide: 0.45,
				}),
			],
			[
				0.8,
				pose({
					hipN: 24,
					kneeN: 50,
					hipF: 32,
					kneeF: 52,
					lean: 27,
					twist: -14,
					shN: 10,
					elN: 62,
					abN: 14,
					shF: 58,
					elF: 78,
					abF: 8,
					wide: 0.5,
				}),
			],
			[1, P.stance],
		],
	},
	// Fighting a box-out: leaning into the man in front, one arm up over him
	// for the ball, the other hand on his back.
	fight: {
		kind: "loop",
		n: 2,
		fps: 2.4,
		pose: (i) =>
			pose({
				hipN: 18,
				kneeN: 44,
				hipF: 40,
				kneeF: 52,
				lean: 24 + i * 4,
				shN: 150 + i * 8,
				elN: 22,
				abN: 18,
				shF: 70,
				elF: 56,
				abF: 24,
				wide: 0.5,
			}),
	},
	// Sat in his triple threat, the ball on his hip, rocking a little.
	triple: {
		kind: "loop",
		n: 2,
		fps: 2.2,
		pose: (i) =>
			i
				? {
						...P.triple,
						kneeN: P.triple.kneeN + 5,
						kneeF: P.triple.kneeF + 5,
						lean: P.triple.lean + 2,
					}
				: P.triple,
	},
	// His own ways of facing up with it (see tripleWith): chinned, his
	// elbows out...
	tripleHigh: {
		kind: "loop",
		n: 2,
		fps: 2.2,
		pose: (i) =>
			pose({
				...P.chin,
				hipN: -10,
				kneeN: 54 + i * 5,
				hipF: 20,
				kneeF: 56 + i * 5,
				lean: 22 + i * 2,
				wide: 0.46,
				flare: 50,
			}),
	},
	// ...or sweeping it low from one hip across to the other.
	tripleSweep: {
		kind: "loop",
		n: 4,
		fps: 1.8,
		pose: (i) =>
			[
				P.triple,
				pose({
					...P.triple,
					kneeN: P.triple.kneeN + 6,
					kneeF: P.triple.kneeF + 6,
					lean: P.triple.lean + 4,
					shN: -24,
					elN: 40,
					abN: -2,
					shF: -24,
					elF: 44,
					abF: 2,
				}),
				pose({
					...P.triple,
					twist: 18,
					tilt: 4,
					shN: -15,
					elN: 90,
					abN: -30,
					shF: -45,
					elF: 60,
					abF: 15,
				}),
				pose({
					...P.triple,
					kneeN: P.triple.kneeN + 6,
					kneeF: P.triple.kneeF + 6,
					lean: P.triple.lean + 4,
					shN: -24,
					elN: 40,
					abN: -2,
					shF: -24,
					elF: 44,
					abF: 2,
				}),
			][i]!,
	},
	// A jab step at his man and back.
	jab: {
		kind: "act",
		n: 8,
		keys: [
			[0, P.triple],
			[0.32, P.jabOut],
			[0.6, P.jabOut],
			[1, P.triple],
		],
	},
	// Up as if to shoot, and back down - down past where he was, loaded to
	// go, then up to it.
	shotFake: {
		kind: "act",
		n: 8,
		keys: [
			[0, P.triple],
			[0.34, P.fakeUp],
			[0.56, P.fakeUp],
			[
				0.82,
				pose({
					...P.triple,
					hipN: -4,
					kneeN: 60,
					hipF: 34,
					kneeF: 62,
					lean: 22,
				}),
			],
			[1, P.triple],
		],
	},
	// A rip-through: the jab, and the ball swept through low across him -
	// from his hip, past his knees, to the other hip - and back.
	jabRip: {
		kind: "act",
		n: 8,
		keys: [
			[0, P.triple],
			[0.26, P.jabOut],
			[
				0.5,
				pose({
					...P.jabOut,
					kneeN: 50,
					lean: 28,
					twist: 20,
					tilt: 8,
					shN: 26,
					elN: 46,
					abN: -14,
					shF: 6,
					elF: 52,
					abF: 30,
				}),
			],
			[0.74, P.jabOut],
			[1, P.triple],
		],
	},
	// A big shot fake: up on his toes with it, the ball up over his head -
	// selling it all the way - and back down.
	shotFakeBig: {
		kind: "act",
		n: 8,
		keys: [
			[0, P.triple],
			[
				0.36,
				pose({
					...P.fakeUp,
					kneeN: 8,
					kneeF: 10,
					lean: 0,
					toe: 0.7,
					shN: 140,
					elN: 46,
					shF: 132,
					elF: 54,
				}),
			],
			[
				0.54,
				pose({
					...P.fakeUp,
					kneeN: 10,
					kneeF: 12,
					lean: 0,
					toe: 0.6,
					shN: 138,
					elN: 48,
					shF: 130,
					elF: 56,
				}),
			],
			[1, P.triple],
		],
	},
	// Sizing his man up: down in his legs, rocking - weight forward as if
	// to go, back on his heels, a dip of the shoulder - the other arm out,
	// bent, between the ball and his man. (The dribbling arm rides the
	// ball - see dribbleArm.)
	// (Round about every second - a rock to every other bounce of his
	// dribble, in time with it, not drifting through it at half its pace.)
	dribbleIdle: {
		kind: "loop",
		n: 4,
		fps: 4.2,
		pose: (i) =>
			pose({
				...P.sizeUp,
				...[
					{},
					{
						hipN: 6,
						kneeN: 64,
						hipF: 34,
						kneeF: 66,
						lean: 21,
						twist: 7,
						shF: 16,
						elF: 28,
						abF: 20,
					},
					{ kneeN: 54, kneeF: 56, lean: 14 },
					{
						hipN: 0,
						kneeN: 62,
						hipF: 28,
						kneeF: 64,
						lean: 15,
						twist: -6,
						tilt: 3,
						shF: 8,
						elF: 36,
						abF: 18,
					},
				][i],
			}),
	},
	// His own ways of standing there with it (see idleWith): rocking side
	// to side with the bounce, his weight going from foot to foot...
	dribbleIdleRock: {
		kind: "loop",
		n: 4,
		fps: 4.2,
		pose: (i) =>
			pose({
				...P.sizeUp,
				...[
					{
						hipN: 6,
						kneeN: 64,
						hipF: 26,
						kneeF: 54,
						lean: 18,
						tilt: -6,
						twist: -9,
					},
					{ kneeN: 58, kneeF: 58, lean: 17, tilt: 0, twist: 0 },
					{
						hipN: -2,
						kneeN: 52,
						hipF: 34,
						kneeF: 66,
						lean: 18,
						tilt: 6,
						twist: 9,
						shF: 14,
						elF: 30,
						abF: 20,
					},
					{ kneeN: 58, kneeF: 58, lean: 17, tilt: 0, twist: 0 },
				][i],
			}),
	},
	// ...or sat right down low, pounding it.
	dribbleIdleLow: {
		kind: "loop",
		n: 4,
		fps: 4.2,
		pose: (i) =>
			pose({
				...P.sizeUp,
				hipN: 12,
				kneeN: 74,
				hipF: 38,
				kneeF: 76,
				lean: 24,
				wide: 0.58,
				...[
					{},
					{ kneeN: 78, kneeF: 80, lean: 26, twist: 5 },
					{ kneeN: 72, kneeF: 74, lean: 23 },
					{ kneeN: 78, kneeF: 80, lean: 26, twist: -4, tilt: 2 },
				][i],
			}),
	},
	// A jab on the dribble: his foot stabbed at his man, his shoulder and
	// head going with it as if he is gone - and back.
	dribbleJab: {
		kind: "act",
		n: 8,
		keys: [
			[0, P.sizeUp],
			[
				0.3,
				pose({
					...P.sizeUp,
					hipN: 58,
					kneeN: 74,
					hipF: -6,
					kneeF: 30,
					lean: 32,
					twist: 16,
					tilt: -4,
					shF: 44,
					elF: 62,
					abF: 46,
					wide: 0.52,
				}),
			],
			[
				0.55,
				pose({
					...P.sizeUp,
					hipN: 52,
					kneeN: 72,
					hipF: -2,
					kneeF: 32,
					lean: 29,
					twist: 12,
					shF: 40,
					elF: 64,
					abF: 44,
					wide: 0.5,
				}),
			],
			[1, P.sizeUp],
		],
	},
	// A hesitation: up out of his stance as if he is pulling up - chest up,
	// his eyes at the rim - and back down low.
	dribbleHesi: {
		kind: "act",
		n: 8,
		keys: [
			[0, P.sizeUp],
			[
				0.35,
				pose({
					...P.sizeUp,
					hipN: 0,
					kneeN: 26,
					hipF: 14,
					kneeF: 28,
					lean: 6,
					shF: 42,
					elF: 84,
					abF: 24,
					wide: 0.38,
				}),
			],
			[
				0.55,
				pose({
					...P.sizeUp,
					hipN: 0,
					kneeN: 28,
					hipF: 14,
					kneeF: 30,
					lean: 8,
					shF: 40,
					elF: 82,
					abF: 26,
					wide: 0.38,
				}),
			],
			[1, P.sizeUp],
		],
	},
	// His own ways of them (see ownWay): the hesitation leant back on, his
	// shoulders back and his chest up, as if to rise up over his man...
	dribbleHesiBack: {
		kind: "act",
		n: 8,
		keys: [
			[0, P.sizeUp],
			[
				0.35,
				pose({
					...P.sizeUp,
					hipN: -4,
					kneeN: 30,
					hipF: 12,
					kneeF: 34,
					lean: -2,
					shF: 46,
					elF: 80,
					abF: 30,
					wide: 0.42,
				}),
			],
			[
				0.58,
				pose({
					...P.sizeUp,
					hipN: -4,
					kneeN: 32,
					hipF: 12,
					kneeF: 36,
					lean: 0,
					shF: 44,
					elF: 80,
					abF: 30,
					wide: 0.42,
				}),
			],
			[1, P.sizeUp],
		],
	},
	// ...and the jab a long, deep step in at him.
	dribbleJabDeep: {
		kind: "act",
		n: 8,
		keys: [
			[0, P.sizeUp],
			[
				0.3,
				pose({
					...P.sizeUp,
					hipN: 66,
					kneeN: 82,
					hipF: -12,
					kneeF: 26,
					lean: 36,
					twist: 18,
					tilt: -5,
					shF: 46,
					elF: 58,
					abF: 48,
					wide: 0.58,
				}),
			],
			[
				0.55,
				pose({
					...P.sizeUp,
					hipN: 60,
					kneeN: 80,
					hipF: -8,
					kneeF: 28,
					lean: 33,
					twist: 14,
					shF: 42,
					elF: 60,
					abF: 46,
					wide: 0.56,
				}),
			],
			[1, P.sizeUp],
		],
	},
	// A rocker step: his foot stabbed in at his man as if he is gone, then
	// rocked back up tall off it - chest up, eyes at the rim, as if he is
	// pulling up - and back down in his stance.
	dribbleRocker: {
		kind: "act",
		n: 8,
		keys: [
			[0, P.sizeUp],
			[
				0.24,
				pose({
					...P.sizeUp,
					hipN: 56,
					kneeN: 76,
					hipF: -8,
					kneeF: 30,
					lean: 31,
					twist: 15,
					tilt: -4,
					shF: 46,
					elF: 60,
					abF: 46,
					wide: 0.54,
				}),
			],
			[
				0.36,
				pose({
					...P.sizeUp,
					hipN: 46,
					kneeN: 70,
					hipF: -4,
					kneeF: 32,
					lean: 27,
					twist: 12,
					tilt: -3,
					shF: 44,
					elF: 62,
					abF: 44,
					wide: 0.52,
				}),
			],
			[
				0.6,
				pose({
					...P.sizeUp,
					hipN: 2,
					kneeN: 22,
					hipF: 12,
					kneeF: 26,
					lean: 3,
					twist: 2,
					shF: 40,
					elF: 86,
					abF: 22,
					wide: 0.4,
				}),
			],
			[
				0.74,
				pose({
					...P.sizeUp,
					hipN: 2,
					kneeN: 24,
					hipF: 12,
					kneeF: 28,
					lean: 4,
					shF: 38,
					elF: 84,
					abF: 24,
					wide: 0.4,
				}),
			],
			[1, P.sizeUp],
		],
	},
	// Shaking his man: down low, his shoulders snapped one way and the
	// other and back - his head and the ball going with them, his feet
	// where they are.
	dribbleShake: {
		kind: "act",
		n: 8,
		keys: [
			[0, P.sizeUp],
			[
				0.2,
				pose({
					...P.sizeUp,
					kneeN: 64,
					kneeF: 62,
					lean: 21,
					twist: -26,
					tilt: -10,
					shF: 30,
					elF: 70,
					abF: 30,
				}),
			],
			[
				0.42,
				pose({
					...P.sizeUp,
					kneeN: 60,
					kneeF: 66,
					lean: 21,
					twist: 25,
					tilt: 10,
					shF: 42,
					elF: 66,
					abF: 42,
				}),
			],
			[
				0.62,
				pose({
					...P.sizeUp,
					kneeN: 64,
					kneeF: 62,
					lean: 20,
					twist: -18,
					tilt: -7,
					shF: 30,
					elF: 72,
					abF: 30,
				}),
			],
			[
				0.8,
				pose({
					...P.sizeUp,
					kneeN: 60,
					kneeF: 62,
					lean: 19,
					twist: 6,
					tilt: 2,
				}),
			],
			[1, P.sizeUp],
		],
	},
	hurt: {
		kind: "loop",
		n: 2,
		fps: 1.2,
		pose: (i) =>
			pose({
				hipN: 46,
				kneeN: 104,
				hipF: 14,
				kneeF: 40,
				lean: 38 + i * 4,
				shN: 40,
				elN: 30,
				shF: 26,
				elF: 40,
			}),
	},
	// Down on the floor, his legs out in front of him: both hands on the
	// knee, rocking with it - or folded over, holding his ankle.
	hurtKnee: {
		kind: "loop",
		n: 2,
		fps: 0.9,
		pose: (i) =>
			pose({
				hipN: 90,
				kneeN: 6,
				hipF: 88,
				kneeF: 2,
				lean: 30 + i * 8,
				shN: 60,
				elN: 34,
				abN: 8,
				shF: 56,
				elF: 38,
				abF: 8,
				wide: 0.3,
				plant: 0,
			}),
	},
	hurtAnkle: {
		kind: "loop",
		n: 2,
		fps: 0.8,
		pose: (i) =>
			pose({
				hipN: 92,
				kneeN: 4,
				hipF: 88,
				kneeF: 2,
				lean: 46 + i * 6,
				shN: 76,
				elN: 10,
				abN: 6,
				shF: 72,
				elF: 14,
				abF: 6,
				wide: 0.24,
				plant: 0,
			}),
	},
	// Bent over, both hands up to his face.
	hurtHead: {
		kind: "loop",
		n: 2,
		fps: 0.7,
		pose: (i) =>
			pose({
				hipN: 20,
				kneeN: 30,
				hipF: 16,
				kneeF: 28,
				lean: 32 + i * 4,
				shN: 118 + i * 4,
				elN: 130,
				abN: 16,
				shF: 114,
				elF: 132,
				abF: 16,
				wrN: 30,
				wrF: 30,
				wide: 0.3,
			}),
	},
	// Holding the hurt hand in the other, shaking it out.
	hurtHand: {
		kind: "loop",
		n: 2,
		fps: 2.4,
		pose: (i) =>
			pose({
				hipN: 6,
				kneeN: 18,
				hipF: 10,
				kneeF: 20,
				lean: 16,
				shN: 46,
				elN: 98,
				abN: 4,
				shF: 40 + i * 6,
				elF: 92,
				abF: 2,
				wrF: -30 + i * 40,
				wide: 0.25,
			}),
	},
	// The arm hanging, a hand clutching at the shoulder.
	hurtArm: {
		kind: "loop",
		n: 2,
		fps: 0.8,
		pose: (i) =>
			pose({
				hipN: 4,
				kneeN: 16,
				hipF: 8,
				kneeF: 18,
				lean: 12 + i * 3,
				shN: 76,
				elN: 142,
				abN: 4,
				shF: 4,
				elF: 8,
				abF: 6,
				tilt: -6,
				wide: 0.25,
			}),
	},
	run: { kind: "cycle", n: 6, stride: 8.6, pose: (i) => runPose(i / 6, "run") },
	jog: { kind: "cycle", n: 6, stride: 6.2, pose: (i) => runPose(i / 6, "jog") },
	sprint: {
		kind: "cycle",
		n: 6,
		stride: 12.4,
		pose: (i) => runPose(i / 6, "sprint"),
	},
	dribble: {
		kind: "cycle",
		n: 6,
		stride: 8.2,
		pose: (i) => runPose(i / 6, "dribble"),
	},
	dribbleWalk: {
		kind: "cycle",
		n: 6,
		stride: 4.4,
		pose: (i) => runPose(i / 6, "dribbleWalk"),
	},
	// Backing his man down in the post: low and wide, his back to the rim,
	// one arm out to keep him there.
	post: {
		kind: "cycle",
		n: 6,
		stride: 2.6,
		// (Short, choppy steps back into him, each foot planted - see
		// "closeout" - run backward.)
		pose: (i) => {
			const a = Math.sin((2 * Math.PI * i) / 6);
			return {
				...gaitPose("chop", -i / 6),
				shN: 34,
				elN: 26 + 14 * Math.abs(a),
				shF: 70,
				elF: 50,
				abF: 40,
				lean: 24,
			};
		},
	},
	back: {
		kind: "cycle",
		n: 6,
		stride: BACKPEDAL_STRIDE,
		pose: (i) => runPose(i / 6, "back"),
	},
	// Walking backward up on his feet, eyes on the ball.
	backWalk: {
		kind: "cycle",
		n: 6,
		stride: BACK_WALK_STRIDE,
		pose: (i) => runPose(i / 6, "backWalk"),
	},
	// A defender sliding with his man: the same low steps, eyes on the ball,
	// stepping up (giving ground, he backpedals - see stepsOf).
	slide: {
		kind: "cycle",
		n: 6,
		stride: BACKPEDAL_STRIDE,
		pose: (i) => runPose(i / 6, "slide"),
	},
	// Setting a screen: down over a wide base (his feet his steps' own - see
	// footsteps.ts SET TO BE RUN INTO), near upright, his hands in together low
	// in front of him, one holding the other's wrist, to take the hit.
	screen: {
		kind: "loop",
		n: 2,
		fps: 0.8,
		pose: (i) =>
			pose({
				hipN: -2,
				kneeN: 44 + i * 4,
				hipF: 2,
				kneeF: 46 + i * 4,
				lean: 9,
				shN: -20,
				elN: 74,
				elbowN: 60,
				shF: -18,
				elF: 80,
				elbowF: 60,
				abN: -20,
				abF: -23,
				wide: 1.35,
			}),
	},
	// Set the same with his arms folded across his chest.
	screenChest: {
		kind: "loop",
		n: 2,
		fps: 0.8,
		pose: (i) =>
			pose({
				hipN: -2,
				kneeN: 44 + i * 4,
				hipF: 2,
				kneeF: 46 + i * 4,
				lean: 8,
				foldN: 0.9,
				foldF: 0.9,
				wide: 1.35,
			}),
	},
	// Or square, his chest out, his arms down at his sides, elbows bent.
	screenWide: {
		kind: "loop",
		n: 2,
		fps: 0.8,
		pose: (i) =>
			pose({
				hipN: -2,
				kneeN: 46 + i * 4,
				hipF: 2,
				kneeF: 48 + i * 4,
				lean: 7,
				shN: -20,
				elN: 54,
				elbowN: 30,
				shF: -16,
				elF: 58,
				elbowF: 30,
				abN: 2,
				abF: 2,
				wide: 1.45,
			}),
	},
	// Sealed in the post: low and wide, one arm holding his man off, the
	// other up asking for the ball.
	postUp: {
		kind: "loop",
		n: 2,
		fps: 1.9,
		pose: (i) =>
			pose({
				hipN: 20,
				kneeN: 52,
				hipF: 24,
				kneeF: 54,
				lean: 14,
				shN: 138 + i * 8,
				elN: 26,
				shF: 66,
				elF: 36,
				abF: 46,
				wide: 0.75,
			}),
	},
	// His own ways of it (see ownWay): sealed with both arms out wide and
	// his seat into his man...
	postUpSeal: {
		kind: "loop",
		n: 2,
		fps: 1.9,
		pose: (i) =>
			pose({
				hipN: 24,
				kneeN: 58,
				hipF: 28,
				kneeF: 60,
				lean: 18,
				shN: 60 + i * 6,
				elN: 70,
				abN: 58,
				shF: 60 - i * 6,
				elF: 70,
				abF: 58,
				wide: 0.85,
			}),
	},
	// ...or a hand held out to the side, a target for the pass, the other
	// arm into his man.
	postUpTarget: {
		kind: "loop",
		n: 2,
		fps: 1.9,
		pose: (i) =>
			pose({
				hipN: 20,
				kneeN: 52,
				hipF: 24,
				kneeF: 54,
				lean: 14,
				shN: 70 + i * 6,
				elN: 18,
				abN: 62,
				wrN: 30,
				shF: 66,
				elF: 40,
				abF: 46,
				wide: 0.75,
			}),
	},
	walk: {
		kind: "cycle",
		n: 6,
		stride: 4.8,
		pose: (i) => runPose(i / 6, "walk"),
	},
	// Walking along the handshake line, a hand out (see handshake.ts).
	shakeWalk: {
		kind: "cycle",
		n: 6,
		stride: 4.8,
		pose: (i) => runPose(i / 6, "shakeWalk"),
	},
	carry: {
		kind: "cycle",
		n: 6,
		stride: 4.6,
		pose: (i) => runPose(i / 6, "carry"),
	},
	// Drifting along the arc off the ball, eyes on it.
	drift: {
		kind: "cycle",
		n: 6,
		stride: 3.8,
		pose: (i) => runPose(i / 6, "drift"),
	},
	// A defender sliding sideways with his man, square to him.
	shuffle: {
		kind: "cycle",
		n: 6,
		stride: SLIDE_STRIDE,
		pose: (i) => runPose(i / 6, "shuffle"),
	},
	// A shooter sliding along the arc, square to the ball.
	sideStep: {
		kind: "cycle",
		n: 6,
		stride: SLIDE_STRIDE,
		pose: (i) => runPose(i / 6, "sideStep"),
	},
	// Running at a shooter and breaking down in front of him, a hand up.
	closeout: {
		kind: "cycle",
		n: 6,
		stride: 2.6,
		pose: (i) => runPose(i / 6, "closeout"),
	},
	...JUMPER_LIBRARY,
	shoot: stock(0),
	shootKick: stock(7),
	shootSplit: stock(15),
	setShot: JUMPER_LIBRARY.jumper_line0,
	layup: {
		kind: "act",
		n: 10,
		keys: finishKeys(LEGS_ONE, ARMS_OVER),
	},
	// The finger roll: carried up under the ball, his arm reaching out long
	// for the rim with his palm up under it - and rolled off his fingertips.
	fingerRoll: {
		kind: "act",
		n: 10,
		keys: finishKeys(LEGS_ONE, ARMS_UNDER),
	},
	// A double clutch: up with it high, as if to lay it up - pulled down
	// away from the hand coming at it, held a beat in the air, and reached
	// back up and out to lay it in round him.
	layupClutch: {
		kind: "act",
		n: 10,
		keys: finishKeys(LEGS_ONE, ARMS_CLUTCH),
	},
	// A hop into it: a jump stop on both feet, the ball in both hands at his
	// chest, and up off the two of them - let go just as the plain layup is.
	layupHop: {
		kind: "act",
		n: 10,
		keys: finishKeys(LEGS_HOP, ARMS_OVER),
	},
	// Off a lob: up for it with both hands, caught up there and laid in with
	// the one - off one foot on the run, or off both (see Act.lobbed).
	lobLayup: {
		kind: "act",
		n: 10,
		keys: finishKeys(LEGS_ONE, ARMS_LOBBED),
	},
	lobLayupTwo: {
		kind: "act",
		n: 10,
		keys: finishKeys(LEGS_TWO, ARMS_LOBBED),
	},
	// The floater: up off one foot short of the big, the ball brought up in
	// front of his face and pushed up soft and high over him with one hand -
	// let go early, on the way up, the wrist flicked after it.
	floater: {
		kind: "act",
		n: 10,
		keys: finishKeys(LEGS_FLOAT, ARMS_FLOAT),
	},
	// His own floater: the same, let go - then his right leg kicked on out
	// in front of him and the other arm out for balance as he comes down,
	// the shooting arm held up through it as in the plain one.
	floaterKick: {
		kind: "act",
		n: 10,
		keys: finishKeys(LEGS_FLOAT_KICK, ARMS_FLOAT_KICK),
	},
	// Low and quick under a man coming over to block it: the ball swung up
	// from his hip, underhand, and lifted up off the glass.
	scoop: {
		kind: "act",
		n: 10,
		keys: finishKeys(LEGS_ONE, ARMS_SCOOP),
	},
	// Strong to the rim: a jump stop, gathered low on both feet, and up off
	// both with it in both hands - laid up over the front of the rim.
	powerLayup: {
		kind: "act",
		n: 10,
		keys: finishKeys(LEGS_TWO, ARMS_POWER),
	},
	// Two hands: up with it over his head, cocked behind it at the top, then
	// thrown down over the front of the rim - and hanging on it.
	dunk: { ...twoArmDunk, keys: dunkKeys("dunk", false, true) },
	// His own two-hander: his left knee driven up.
	dunkKnee: {
		...twoArmDunk,
		keys: dunkKeys("dunkKnee", false, true),
	},
	// One hand, the other out for balance - or flung up and out.
	dunk1: { ...oneArmDunk, keys: dunkKeys("dunk1", false, true) },
	dunk1Wing: { ...oneArmDunk, keys: dunkKeys("dunk1Wing", false, true) },
	// A double pump: up with it, pumped down to his chest in the air, back up
	// over his head - and thrown down like any other. In both hands or one.
	dunkPump: { ...twoArmDunk, keys: dunkKeys("dunkPump", false, true) },
	dunkPump1: { ...oneArmDunk, keys: dunkKeys("dunkPump1", false, true) },
	// A windmill.
	windmill: { ...oneArmDunk, keys: dunkKeys("windmill", false, true) },
	// A 360 (NBA 2K's "Athletic 360s"), an athlete's flier instead of the
	// windmill: right round in the air (evaluate.ts spinYawAt turns him).
	dunk360: {
		...twoArmDunk,
		keys: dunkKeys("dunk360", false, true),
	},
	// Cocked way back behind his head and whipped over: one hand, or both.
	tomahawk: { ...oneArmDunk, keys: dunkKeys("tomahawk", false, true) },
	tomahawkTwo: { ...twoArmDunk, keys: dunkKeys("tomahawkTwo", false, true) },
	// A hook from the post: side-on, the shooting arm sweeping up over his
	// head, the other arm up to keep the defender off.
	hook: {
		kind: "act",
		n: 8,
		keys: [
			[0, P.gather],
			[
				0.3,
				pose({
					free: 0.9,
					hipN: 34,
					kneeN: 70,
					hipF: -4,
					kneeF: 12,
					shN: 105,
					elN: 20,
					abN: 70,
					shF: 95,
					elF: 70,
					abF: 22,
					lean: 6,
					toe: 0.8,
				}),
			],
			[
				0.55,
				pose({
					free: 1,
					hipN: 42,
					kneeN: 82,
					hipF: -2,
					kneeF: 14,
					shN: 172,
					elN: 8,
					abN: 26,
					shF: 92,
					elF: 74,
					abF: 22,
					lean: -2,
					toe: 1,
				}),
			],
			[
				0.8,
				pose({
					free: 1,
					hipN: 20,
					kneeN: 40,
					hipF: 0,
					kneeF: 18,
					shN: 158,
					elN: 46,
					abN: 20,
					shF: 70,
					elF: 50,
					lean: 0,
					toe: 0.5,
				}),
			],
			[1, P.land],
		],
	},
	// His own hook: the same, the knee driven up higher - and the ball let
	// go, the other arm thrown up straight as a bar.
	hookSky: {
		kind: "act",
		n: 8,
		keys: [
			[0, P.gather],
			[
				0.3,
				pose({
					free: 0.9,
					hipN: 34,
					kneeN: 70,
					hipF: -4,
					kneeF: 12,
					shN: 105,
					elN: 20,
					abN: 70,
					shF: 95,
					elF: 70,
					abF: 22,
					lean: 6,
					toe: 0.8,
				}),
			],
			[
				0.55,
				pose({
					free: 1,
					hipN: 42,
					kneeN: 82,
					hipF: -2,
					kneeF: 14,
					shN: 172,
					elN: 8,
					abN: 26,
					shF: 92,
					elF: 74,
					abF: 22,
					lean: -2,
					toe: 1,
				}),
			],
			[
				0.67,
				pose({
					free: 1,
					hipN: 64,
					kneeN: 104,
					hipF: -1,
					kneeF: 16,
					shN: 166,
					elN: 26,
					abN: 23,
					shF: 124,
					elF: 26,
					abF: 38,
					lean: -1,
					toe: 0.76,
				}),
			],
			[
				0.8,
				pose({
					free: 1,
					hipN: 30,
					kneeN: 54,
					hipF: 0,
					kneeF: 18,
					shN: 158,
					elN: 46,
					abN: 20,
					shF: 88,
					elF: 44,
					lean: 0,
					toe: 0.5,
				}),
			],
			[1, P.land],
		],
	},
	// A turnaround fadeaway: up and drifting back, legs out in front.
	fade: shotLater(() => shot({ form: 31, back: "back" }, JUMPER)),
	fadeOne: shotLater(() => shot({ form: 31, back: "one" }, JUMPER)),
	// Arms up and bent: the flex after a big finish.
	flex: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.land],
			[
				0.3,
				pose({
					hipN: -10,
					kneeN: 26,
					hipF: 14,
					kneeF: 30,
					shN: 140,
					elN: 110,
					abN: 30,
					shF: 140,
					elF: 110,
					abF: 30,
					flexN: 1,
					flexF: 1,
					lean: -6,
					wide: 0.5,
				}),
			],
			[
				0.75,
				pose({
					hipN: -10,
					kneeN: 22,
					hipF: 14,
					kneeF: 26,
					shN: 140,
					elN: 120,
					abN: 30,
					shF: 140,
					elF: 120,
					abF: 30,
					flexN: 1,
					flexF: 1,
					lean: -8,
					wide: 0.5,
				}),
			],
			[1, P.ready],
		],
	},
	// A roar after a big finish: down in a wide crouch, fists low and out at
	// his sides, leaning into it - and up out of it.
	roar: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.land],
			[
				0.25,
				pose({
					hipN: 34,
					kneeN: 62,
					hipF: 38,
					kneeF: 66,
					shN: 14,
					elN: 100,
					abN: 32,
					shF: 14,
					elF: 100,
					abF: 32,
					lean: 22,
					wide: 0.62,
				}),
			],
			[
				0.7,
				pose({
					hipN: 38,
					kneeN: 66,
					hipF: 42,
					kneeF: 70,
					shN: 10,
					elN: 110,
					abN: 36,
					shF: 10,
					elF: 110,
					abF: 36,
					lean: 26,
					wide: 0.64,
				}),
			],
			[1, P.ready],
		],
	},
	// The same stood up tall, his head back and his fists out and down -
	// letting the building have it.
	roarUp: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.land],
			[
				0.25,
				pose({
					hipN: -8,
					kneeN: 18,
					hipF: 12,
					kneeF: 22,
					shN: 26,
					elN: 40,
					abN: 44,
					shF: 26,
					elF: 40,
					abF: 44,
					lean: -12,
					wide: 0.5,
				}),
			],
			[
				0.7,
				pose({
					hipN: -8,
					kneeN: 16,
					hipF: 12,
					kneeF: 20,
					shN: 22,
					elN: 46,
					abN: 48,
					shF: 22,
					elF: 46,
					abF: 48,
					lean: -15,
					wide: 0.52,
				}),
			],
			[1, P.ready],
		],
	},
	// Pounding his chest with his fist, twice.
	chestPound: {
		kind: "act",
		n: 8,
		keys: [
			[0, P.land],
			[0.18, pose({ shN: 30, elN: 108, abN: -26, lean: -4 })],
			[0.32, pose({ shN: 42, elN: 84, abN: 8, lean: -5 })],
			[0.46, pose({ shN: 30, elN: 108, abN: -26, lean: -4 })],
			[0.6, pose({ shN: 42, elN: 84, abN: 8, lean: -5 })],
			[0.74, pose({ shN: 30, elN: 108, abN: -26, lean: -6 })],
			[1, P.ready],
		],
	},
	// Calling the set from the top, the ball on the bounce: his free hand
	// up.
	callPlay: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.dribbling],
			[0.22, { ...P.dribbling, shF: 166, elF: 16, abF: 16, wrF: 8 }],
			[0.78, { ...P.dribbling, shF: 162, elF: 22, abF: 18, wrF: 10 }],
			[1, P.dribbling],
		],
	},
	// Off the ball and ready for it: down in his stance, hands up and out to
	// show the passer a target.
	spotUp: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.ready],
			[
				0.25,
				pose({
					hipN: 16,
					kneeN: 40,
					hipF: 22,
					kneeF: 42,
					lean: 14,
					shN: 62,
					elN: 64,
					shF: 58,
					elF: 66,
					abN: 18,
					abF: 18,
					wrN: 30,
					wrF: 30,
					wide: 0.45,
				}),
			],
			[
				0.8,
				pose({
					hipN: 18,
					kneeN: 44,
					hipF: 24,
					kneeF: 46,
					lean: 15,
					shN: 66,
					elN: 60,
					shF: 60,
					elF: 64,
					abN: 18,
					abF: 18,
					wrN: 30,
					wrF: 30,
					wide: 0.45,
				}),
			],
			[1, P.ready],
		],
	},
	// Spotted up his own way: sat lower, the hands at his hip, ready to
	// catch it and go up.
	spotUpLow: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.ready],
			[
				0.25,
				pose({
					hipN: 24,
					kneeN: 56,
					hipF: 30,
					kneeF: 58,
					lean: 18,
					shN: 34,
					elN: 88,
					shF: 30,
					elF: 92,
					abN: 20,
					abF: 20,
					wrN: 36,
					wrF: 36,
					wide: 0.5,
				}),
			],
			[
				0.75,
				pose({
					hipN: 26,
					kneeN: 58,
					hipF: 32,
					kneeF: 60,
					lean: 19,
					shN: 36,
					elN: 86,
					shF: 32,
					elF: 90,
					abN: 20,
					abF: 20,
					wrN: 36,
					wrF: 36,
					wide: 0.5,
				}),
			],
			[1, P.ready],
		],
	},
	// Calling for it, a hand up.
	callBall: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.ready],
			[
				0.25,
				pose({
					shN: 158,
					elN: 18,
					abN: 16,
					wrN: 20,
					shF: 22,
					elF: 34,
					lean: 2,
				}),
			],
			[
				0.55,
				pose({
					shN: 148,
					elN: 28,
					abN: 24,
					wrN: 26,
					shF: 24,
					elF: 36,
					lean: 2,
				}),
			],
			[
				0.75,
				pose({
					shN: 160,
					elN: 14,
					abN: 14,
					wrN: 16,
					shF: 22,
					elF: 34,
					lean: 2,
				}),
			],
			[1, P.ready],
		],
	},
	// Two claps: here!
	clapCall: {
		kind: "act",
		n: 8,
		keys: [
			[0, P.ready],
			[0.2, P.clapOpen],
			[0.32, P.clapShut],
			[0.46, P.clapOpen],
			[0.58, P.clapShut],
			[0.78, P.clapOpen],
			[1, P.ready],
		],
	},
	// Off the ball in his stance, his hands up and working into the lane.
	stanceHands: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.stance],
			[
				0.3,
				{ ...P.stance, shN: 122, elN: 28, abN: 30, shF: 108, elF: 34, abF: 34 },
			],
			[
				0.7,
				{ ...P.stance, shN: 104, elN: 38, abN: 36, shF: 128, elF: 26, abF: 28 },
			],
			[1, P.stance],
		],
	},
	// Denying the pass to his man: an arm straight out into the way of it,
	// his palm out, his head round to the ball.
	stanceDeny: {
		kind: "act",
		n: 5,
		keys: [
			[0, P.stance],
			[
				0.3,
				{
					...P.stance,
					shN: 70,
					elN: 6,
					abN: 70,
					wrN: 40,
					twist: -10,
				},
			],
			[
				0.8,
				{
					...P.stance,
					shN: 72,
					elN: 8,
					abN: 66,
					wrN: 40,
					twist: -8,
				},
			],
			[1, P.stance],
		],
	},
	// Both arms spread out wide, palms out - making himself big in the
	// way of a pass.
	stanceWide: {
		kind: "act",
		n: 5,
		keys: [
			[0, P.stance],
			[
				0.3,
				{
					...P.stance,
					shN: 84,
					elN: 12,
					abN: 78,
					wrN: 34,
					shF: 84,
					elF: 12,
					abF: 78,
					wrF: 34,
				},
			],
			[
				0.8,
				{
					...P.stance,
					shN: 88,
					elN: 14,
					abN: 74,
					wrN: 30,
					shF: 80,
					elF: 10,
					abF: 80,
					wrF: 36,
				},
			],
			[1, P.stance],
		],
	},
	// Slapping the floor with both hands - down in it, locked in.
	floorSlap: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.stance],
			[
				0.28,
				pose({
					hipN: 68,
					kneeN: 94,
					hipF: 72,
					kneeF: 98,
					lean: 56,
					shN: 40,
					elN: 20,
					abN: 18,
					shF: 40,
					elF: 20,
					abF: 18,
					wide: 0.95,
				}),
			],
			[
				0.45,
				pose({
					hipN: 84,
					kneeN: 116,
					hipF: 88,
					kneeF: 120,
					lean: 70,
					shN: 0,
					elN: 4,
					abN: 14,
					wrN: 30,
					shF: 0,
					elF: 4,
					abF: 14,
					wrF: 30,
					wide: 0.95,
				}),
			],
			[
				0.62,
				pose({
					hipN: 68,
					kneeN: 94,
					hipF: 72,
					kneeF: 98,
					lean: 56,
					shN: 40,
					elN: 20,
					abN: 18,
					shF: 40,
					elF: 20,
					abF: 18,
					wide: 0.95,
				}),
			],
			[1, P.stance],
		],
	},
	// Calling out his man - or the screen coming - pointing.
	stancePoint: {
		kind: "act",
		n: 5,
		keys: [
			[0, P.stance],
			[0.3, { ...P.stance, shN: 96, elN: 4, abN: 22 }],
			[0.8, { ...P.stance, shN: 92, elN: 6, abN: 26 }],
			[1, P.stance],
		],
	},
	// A finger at the man who found him: turned to him, the arm out at him
	// easy - the elbow bent, not stuck out straight - a little flick of it,
	// and down.
	thanks: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.ready],
			[
				0.28,
				pose({ shN: 76, elN: 36, abN: 8, wrN: 8, shF: 10, elF: 24, lean: 1 }),
			],
			[
				0.46,
				pose({ shN: 84, elN: 26, abN: 8, wrN: -6, shF: 10, elF: 24, lean: 1 }),
			],
			[
				0.74,
				pose({ shN: 78, elN: 34, abN: 8, wrN: 4, shF: 10, elF: 24, lean: 1 }),
			],
			[1, P.ready],
		],
	},
	// The same with both hands, his own way of it (see ownWay).
	thanksBoth: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.ready],
			[
				0.28,
				pose({
					shN: 76,
					elN: 34,
					abN: 10,
					wrN: 8,
					shF: 74,
					elF: 36,
					abF: 10,
					wrF: 8,
					lean: 1,
				}),
			],
			[
				0.46,
				pose({
					shN: 84,
					elN: 24,
					abN: 10,
					wrN: -6,
					shF: 82,
					elF: 26,
					abF: 10,
					wrF: -6,
					lean: 1,
				}),
			],
			[
				0.74,
				pose({
					shN: 78,
					elN: 32,
					abN: 10,
					wrN: 4,
					shF: 76,
					elF: 34,
					abF: 10,
					wrF: 4,
					lean: 1,
				}),
			],
			[1, P.ready],
		],
	},
	// Directing a teammate: an arm out at shoulder height at where he
	// wants him, a flick of it, and down.
	direct: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.ready],
			[
				0.3,
				pose({ shN: 82, elN: 8, abN: 34, wrN: 10, shF: 14, elF: 28, lean: 3 }),
			],
			[
				0.5,
				pose({ shN: 88, elN: 4, abN: 40, wrN: -4, shF: 14, elF: 28, lean: 3 }),
			],
			[
				0.75,
				pose({ shN: 84, elN: 6, abN: 36, wrN: 6, shF: 14, elF: 28, lean: 3 }),
			],
			[1, P.ready],
		],
	},
	// Waving for it: an arm up over his head, waved side to side.
	waveBall: {
		kind: "act",
		n: 8,
		keys: [
			[0, P.ready],
			[
				0.2,
				pose({
					shN: 160,
					elN: 16,
					abN: 10,
					wrN: 20,
					shF: 18,
					elF: 32,
					lean: 1,
				}),
			],
			[
				0.4,
				pose({
					shN: 160,
					elN: 14,
					abN: 42,
					wrN: 10,
					shF: 18,
					elF: 32,
					lean: 1,
					tilt: 3,
				}),
			],
			[
				0.6,
				pose({
					shN: 160,
					elN: 16,
					abN: 8,
					wrN: 20,
					shF: 18,
					elF: 32,
					lean: 1,
					tilt: -2,
				}),
			],
			[
				0.8,
				pose({
					shN: 158,
					elN: 16,
					abN: 38,
					wrN: 10,
					shF: 18,
					elF: 32,
					lean: 1,
					tilt: 3,
				}),
			],
			[1, P.ready],
		],
	},
	// One arm up, pointing at the crowd.
	point: {
		kind: "act",
		n: 5,
		keys: [
			[0, P.ready],
			[
				0.3,
				pose({
					shN: 176,
					elN: 0,
					abN: 12,
					shF: 20,
					elF: 30,
					lean: -2,
				}),
			],
			[0.8, pose({ shN: 172, elN: 4, abN: 14, shF: 22, elF: 34 })],
			[1, P.ready],
		],
	},
	rebound: {
		kind: "act",
		n: 7,
		keys: [
			[0, P.gather],
			[
				0.35,
				pose({
					hipN: -4,
					kneeN: 20,
					hipF: 10,
					kneeF: 40,
					shN: 172,
					elN: 4,
					shF: 168,
					elF: 8,
					lean: 0,
					toe: 1,
				}),
			],
			[
				0.7,
				pose({
					hipN: -6,
					kneeN: 24,
					hipF: 10,
					kneeF: 42,
					shN: 150,
					elN: 50,
					shF: 145,
					elF: 55,
					lean: 2,
					toe: 0.6,
				}),
			],
			[1, P.hold],
		],
	},
	// THE TIP, off three of them on film. Side on to the other man, the
	// shoulder of his tipping hand to the ball: a dip as it leaves the
	// official's hand, his arms back with it, and up off both feet - that arm
	// all the way up and across to it (see tap in evaluate.ts), that shoulder
	// up over the other; his other arm swung out at his side at the height of
	// his shoulder for his balance, his back leg trailing, eyes up on it. The
	// ball batted on back, his hand after it, and down in his legs. (Off the
	// floor .19 of the way in, at the top at .49, down at .8: see director.ts
	// TIP_LOADS.)
	tip: {
		kind: "act",
		n: 14,
		keys: [
			[0, TIP_READY],
			[
				0.1,
				pose({
					hipN: 50,
					kneeN: 78,
					hipF: 38,
					kneeF: 84,
					shN: -34,
					elN: 34,
					abN: 14,
					shF: -30,
					elF: 30,
					abF: 22,
					lean: 27,
					nod: -30,
					wide: 0.5,
				}),
			],
			[
				0.19,
				pose({
					hipN: 6,
					kneeN: 14,
					hipF: 0,
					kneeF: 18,
					shN: 62,
					elN: 58,
					abN: 16,
					shF: 40,
					elF: 40,
					abF: 40,
					lean: 6,
					nod: -30,
					wide: 0.4,
					toe: 1,
				}),
			],
			[
				0.3,
				pose({
					hipN: 6,
					kneeN: 14,
					hipF: -8,
					kneeF: 34,
					shN: 142,
					elN: 30,
					abN: 10,
					shF: 44,
					elF: 34,
					abF: 66,
					lean: 0,
					tilt: 6,
					nod: -30,
					wide: 0.35,
					toe: 1,
				}),
			],
			[
				0.44,
				pose({
					hipN: 4,
					kneeN: 12,
					hipF: -16,
					kneeF: 50,
					shN: 176,
					elN: 0,
					wrN: 26,
					shF: 30,
					elF: 26,
					abF: 78,
					lean: -4,
					tilt: 12,
					nod: -28,
					wide: 0.35,
					toe: 1,
				}),
			],
			[
				0.52,
				pose({
					hipN: 4,
					kneeN: 14,
					hipF: -16,
					kneeF: 52,
					shN: 170,
					elN: 6,
					wrN: -40,
					shF: 26,
					elF: 26,
					abF: 76,
					lean: -4,
					tilt: 11,
					nod: -24,
					wide: 0.35,
					toe: 1,
				}),
			],
			[
				0.66,
				pose({
					hipN: 10,
					kneeN: 22,
					hipF: -4,
					kneeF: 36,
					shN: 118,
					elN: 34,
					abN: 14,
					wrN: -20,
					shF: 22,
					elF: 34,
					abF: 58,
					lean: 2,
					tilt: 4,
					wide: 0.4,
					toe: 0.8,
				}),
			],
			[
				0.8,
				pose({
					hipN: 18,
					kneeN: 30,
					hipF: 14,
					kneeF: 34,
					shN: 58,
					elN: 50,
					abN: 18,
					shF: 20,
					elF: 44,
					abF: 38,
					lean: 9,
					wide: 0.5,
					toe: 0.4,
				}),
			],
			[
				0.9,
				pose({
					hipN: 34,
					kneeN: 56,
					hipF: 32,
					kneeF: 60,
					shN: 24,
					elN: 58,
					abN: 18,
					shF: 14,
					elF: 52,
					abF: 24,
					lean: 18,
					wide: 0.55,
				}),
			],
			[1, P.land],
		],
	},
	// Set for the tip, waiting on the toss: a little down in his legs, the foot
	// of his tipping side up by the line, that arm bent at his waist, the other
	// a hand out toward the man across from him, his eyes on the ball.
	tipSet: {
		kind: "loop",
		n: 4,
		fps: 1.1,
		pose: (i) => {
			const a = (i / 4) * Math.PI * 2;
			const down = Math.sin(a);
			return {
				...TIP_READY,
				hipN: TIP_READY.hipN + 3 * down,
				kneeN: TIP_READY.kneeN + 5 * down,
				hipF: TIP_READY.hipF + 3 * down,
				kneeF: TIP_READY.kneeF + 5 * down,
				elN: TIP_READY.elN + 5 * Math.cos(a),
				shF: TIP_READY.shF + 4 * Math.cos(a),
			};
		},
	},
	// A tip-in: up at it off both feet, the hand on it straight up, and a
	// flick of it on at the rim (a block's old keys - see block).
	tipShot: {
		kind: "act",
		n: 8,
		keys: [
			[0, P.gather],
			[
				0.4,
				pose({
					hipN: 0,
					kneeN: 18,
					hipF: 14,
					kneeF: 40,
					shN: 165,
					elN: 0,
					shF: 120,
					elF: 30,
					lean: 0,
					toe: 1,
				}),
			],
			[
				0.6,
				pose({
					hipN: 0,
					kneeN: 20,
					hipF: 14,
					kneeF: 40,
					shN: 130,
					elN: 0,
					shF: 110,
					elF: 30,
					lean: 8,
					toe: 1,
				}),
			],
			// Coming down, the arms with him.
			[
				0.82,
				pose({
					hipN: -2,
					kneeN: 18,
					hipF: 12,
					kneeF: 30,
					shN: 88,
					elN: 32,
					shF: 66,
					elF: 38,
					lean: 6,
					toe: 0.4,
				}),
			],
			[1, P.land],
		],
	},
	// RUNNING HIM DOWN FROM BEHIND for it (see chaseDown.ts): off his left
	// foot on the run, the other knee driven up, both hands up, the one going
	// on up at the ball over his shoulder; his legs hung under him as he gets
	// to it; then the knee up again and that leg out in front of him to come
	// down past the rim on the foot he went up off. (One man's, off game film
	// - the whole of it from there when it is in: see moves/finish.ts.)
	chaseDown: {
		kind: "act",
		n: 12,
		keys: [
			[
				0,
				pose({
					hipN: 30,
					kneeN: 98,
					hipF: 54,
					kneeF: 44,
					shN: -18,
					elN: 66,
					abN: 20,
					wrN: 0,
					shF: -57,
					elF: 46,
					abF: 12,
					wrF: 0,
					lean: 10,
					tilt: 0,
				}),
			],
			[
				0.05,
				pose({
					hipN: 30,
					kneeN: 96,
					hipF: 49,
					kneeF: 45,
					shN: -10,
					elN: 71,
					abN: 15,
					wrN: 0,
					shF: -28,
					elF: 70,
					abF: 12,
					wrF: 0,
					lean: 9,
					tilt: 0,
				}),
			],
			[
				0.13,
				pose({
					hipN: 77,
					kneeN: 87,
					hipF: 23,
					kneeF: 39,
					shN: 42,
					elN: 91,
					abN: 11,
					wrN: 0,
					shF: 44,
					elF: 88,
					abF: 1,
					wrF: 0,
					lean: 4,
					tilt: 0,
				}),
			],
			[
				0.23,
				pose({
					hipN: 69,
					kneeN: 89,
					hipF: 5,
					kneeF: 40,
					shN: 100,
					elN: 50,
					abN: 16,
					wrN: -12,
					shF: 84,
					elF: 74,
					abF: 5,
					wrF: -18,
					lean: 0,
					tilt: 3,
				}),
			],
			[
				0.317,
				pose({
					hipN: 33,
					kneeN: 62,
					hipF: 6,
					kneeF: 40,
					shN: 139,
					elN: 32,
					abN: 13,
					wrN: -12,
					shF: 75,
					elF: 79,
					abF: 16,
					wrF: -18,
					lean: 0,
					tilt: 4,
				}),
			],
			[
				0.423,
				pose({
					hipN: 12,
					kneeN: 37,
					hipF: 11,
					kneeF: 31,
					shN: 140,
					elN: 25,
					abN: 20,
					wrN: -10,
					shF: 91,
					elF: 74,
					abF: 11,
					wrF: -16,
					lean: 2,
					tilt: 5,
				}),
			],
			[
				0.55,
				pose({
					hipN: 18,
					kneeN: 40,
					hipF: 11,
					kneeF: 35,
					shN: 150,
					elN: 22,
					abN: 18,
					wrN: -8,
					shF: 89,
					elF: 90,
					abF: 16,
					wrF: -18,
					lean: 6,
					tilt: 5,
				}),
			],
			[
				0.664,
				pose({
					hipN: 44,
					kneeN: 50,
					hipF: 10,
					kneeF: 30,
					shN: 165,
					elN: 45,
					abN: 28,
					wrN: -30,
					shF: 140,
					elF: 63,
					abF: 30,
					wrF: -20,
					lean: 5,
					tilt: 4,
				}),
			],
			[
				0.77,
				pose({
					hipN: 80,
					kneeN: 76,
					hipF: 10,
					kneeF: 24,
					shN: 150,
					elN: 75,
					abN: 30,
					wrN: -50,
					shF: 140,
					elF: 65,
					abF: 36,
					wrF: -26,
					lean: 4,
					tilt: 3,
				}),
			],
			[
				0.885,
				pose({
					hipN: 92,
					kneeN: 56,
					hipF: 30,
					kneeF: 50,
					shN: 30,
					elN: 95,
					abN: 45,
					wrN: -40,
					shF: 20,
					elF: 88,
					abF: 30,
					wrF: -20,
					lean: 8,
					tilt: 2,
				}),
			],
			[
				0.96,
				pose({
					hipN: 66,
					kneeN: 30,
					hipF: 40,
					kneeF: 76,
					shN: 0,
					elN: 60,
					abN: 28,
					wrN: -20,
					shF: 0,
					elF: 56,
					abF: 25,
					wrF: -12,
					lean: 14,
					tilt: 0,
				}),
			],
			[
				1,
				pose({
					hipN: 58,
					kneeN: 26,
					hipF: 39,
					kneeF: 84,
					shN: 2,
					elN: 49,
					abN: 22,
					wrN: -15,
					shF: 1,
					elF: 58,
					abF: 23,
					wrF: -10,
					lean: 14,
					tilt: 0,
				}),
			],
		],
	},
	// A block (blocks on film, and 178 in NBA tracking): down into his legs
	// and up off both feet, the hand on the ball's side thrown straight up
	// at it - the other up too, for his balance, but not so high - the
	// fingers at it as he gets to the top (BLOCK_HIT in the director). Then
	// the hand goes on through it, down and away - a swat, not a hand held
	// up in the air - and both come down to his sides as he does, a little
	// out for his balance, his legs reaching for the floor: down on it
	// ready to go after it, never his arms held out straight in front of
	// him all the way down.
	block: {
		kind: "act",
		n: 8,
		keys: [
			...blockRise(false),
			[
				0.4,
				pose({
					hipN: 0,
					kneeN: 16,
					hipF: 12,
					kneeF: 34,
					shN: 170,
					elN: 0,
					wrN: 10,
					shF: 108,
					elF: 34,
					abF: 22,
					lean: 0,
					toe: 1,
				}),
			],
			// Through it: the hand on down past his face, the wrist snapped.
			[
				0.52,
				pose({
					hipN: 0,
					kneeN: 18,
					hipF: 12,
					kneeF: 36,
					shN: 118,
					elN: 10,
					wrN: -30,
					shF: 92,
					elF: 38,
					abF: 24,
					lean: 7,
					toe: 1,
				}),
			],
			// Coming down: arms down to his sides, out a little; legs reach.
			[
				0.7,
				pose({
					hipN: -4,
					kneeN: 14,
					hipF: 6,
					kneeF: 22,
					shN: 42,
					elN: 22,
					abN: 24,
					shF: 36,
					elF: 30,
					abF: 26,
					lean: 6,
					toe: 0.7,
				}),
			],
			[
				0.84,
				pose({
					hipN: -8,
					kneeN: 34,
					hipF: 12,
					kneeF: 38,
					shN: 24,
					elN: 24,
					abN: 20,
					shF: 20,
					elF: 28,
					abF: 22,
					lean: 9,
					toe: 0.3,
				}),
			],
			[1, P.land],
		],
	},
	// His own way of a block: up at it the same, and swatted - the arm
	// swept on across him, his shoulders turned with it - then down the
	// same, arms to his sides.
	blockSwat: {
		kind: "act",
		n: 8,
		keys: [
			...blockRise(false),
			[
				0.4,
				pose({
					hipN: 0,
					kneeN: 16,
					hipF: 12,
					kneeF: 34,
					shN: 170,
					elN: 0,
					wrN: 10,
					shF: 108,
					elF: 34,
					abF: 22,
					lean: 0,
					toe: 1,
				}),
			],
			// Through it the same as the one hand.
			[
				0.52,
				pose({
					hipN: 0,
					kneeN: 18,
					hipF: 12,
					kneeF: 36,
					shN: 118,
					elN: 10,
					wrN: -30,
					shF: 92,
					elF: 38,
					abF: 24,
					lean: 7,
					toe: 1,
				}),
			],
			[
				0.6,
				pose({
					hipN: 0,
					kneeN: 18,
					hipF: 12,
					kneeF: 36,
					shN: 100,
					elN: 8,
					wrN: -35,
					abN: -32,
					shF: 84,
					elF: 38,
					abF: 30,
					lean: 9,
					twist: 20,
					toe: 1,
				}),
			],
			[
				0.72,
				pose({
					hipN: -4,
					kneeN: 14,
					hipF: 6,
					kneeF: 22,
					shN: 42,
					elN: 22,
					abN: 4,
					shF: 36,
					elF: 30,
					abF: 26,
					lean: 7,
					twist: 10,
					toe: 0.7,
				}),
			],
			[
				0.84,
				pose({
					hipN: -8,
					kneeN: 34,
					hipF: 12,
					kneeF: 38,
					shN: 24,
					elN: 24,
					abN: 18,
					shF: 20,
					elF: 28,
					abF: 22,
					lean: 9,
					twist: 3,
					toe: 0.3,
				}),
			],
			[1, P.land],
		],
	},
	// Both hands up at it, the one that gets there the same - then both
	// down through it and to his sides.
	blockTwo: {
		kind: "act",
		n: 8,
		keys: [
			...blockRise(true),
			[
				0.4,
				pose({
					hipN: 0,
					kneeN: 16,
					hipF: 12,
					kneeF: 34,
					shN: 170,
					elN: 0,
					wrN: 10,
					shF: 162,
					elF: 4,
					wrF: 10,
					lean: 0,
					toe: 1,
				}),
			],
			[
				0.52,
				pose({
					hipN: 0,
					kneeN: 18,
					hipF: 12,
					kneeF: 36,
					shN: 118,
					elN: 10,
					wrN: -30,
					shF: 116,
					elF: 12,
					wrF: -20,
					lean: 7,
					toe: 1,
				}),
			],
			[
				0.7,
				pose({
					hipN: -4,
					kneeN: 14,
					hipF: 6,
					kneeF: 22,
					shN: 42,
					elN: 22,
					abN: 24,
					shF: 38,
					elF: 24,
					abF: 24,
					lean: 6,
					toe: 0.7,
				}),
			],
			[
				0.84,
				pose({
					hipN: -8,
					kneeN: 34,
					hipF: 12,
					kneeF: 38,
					shN: 24,
					elN: 24,
					abN: 20,
					shF: 22,
					elF: 26,
					abF: 20,
					lean: 9,
					toe: 0.3,
				}),
			],
			[1, P.land],
		],
	},
	// A hand straight up at the shot as he goes up with it - and kept up
	// while it goes over him - the other hand down and out of the way. Down
	// in his legs to go, the hand already on its way up: off a closeout it
	// stays up the whole way, never down past his face and back.
	contest: {
		kind: "act",
		n: 7,
		keys: [
			[
				0,
				pose({
					...P.ready,
					kneeN: 40,
					kneeF: 42,
					hipN: 10,
					hipF: 20,
					lean: 12,
					shN: 146,
					elN: 22,
					abN: 6,
					shF: 14,
					elF: 30,
					abF: 34,
					tuck: 0.3,
				}),
			],
			[
				0.18,
				pose({
					hipN: -2,
					kneeN: 14,
					hipF: 10,
					kneeF: 24,
					shN: 158,
					elN: 12,
					abN: 4,
					shF: 10,
					elF: 24,
					abF: 30,
					lean: -2,
					tuck: 0.7,
					toe: 0.6,
				}),
			],
			[
				0.62,
				pose({
					hipN: -2,
					kneeN: 12,
					hipF: 10,
					kneeF: 22,
					shN: 166,
					elN: 6,
					abN: 4,
					shF: 8,
					elF: 22,
					abF: 30,
					lean: -4,
					tuck: 0.7,
					toe: 1,
				}),
			],
			[
				0.84,
				pose({
					hipN: -4,
					kneeN: 18,
					hipF: 12,
					kneeF: 28,
					shN: 112,
					elN: 38,
					shF: 14,
					elF: 30,
					abF: 26,
					lean: 2,
					tuck: 0.4,
					toe: 0.4,
				}),
			],
			[1, P.land],
		],
	},
	// Both hands straight up - his verticality, nothing at the ball but
	// his height.
	contestTwo: {
		kind: "act",
		n: 7,
		keys: [
			[
				0,
				pose({
					...P.ready,
					kneeN: 40,
					kneeF: 42,
					hipN: 10,
					hipF: 20,
					lean: 12,
					shN: 146,
					elN: 22,
					abN: 6,
					shF: 146,
					elF: 22,
					abF: 6,
					tuck: 0.3,
				}),
			],
			[
				0.18,
				pose({
					hipN: -2,
					kneeN: 14,
					hipF: 10,
					kneeF: 24,
					shN: 158,
					elN: 12,
					abN: 4,
					shF: 158,
					elF: 12,
					abF: 4,
					lean: -2,
					tuck: 0.7,
					toe: 0.6,
				}),
			],
			[
				0.62,
				pose({
					hipN: -2,
					kneeN: 12,
					hipF: 10,
					kneeF: 22,
					shN: 166,
					elN: 6,
					abN: 4,
					shF: 166,
					elF: 6,
					abF: 4,
					lean: -4,
					tuck: 0.7,
					toe: 1,
				}),
			],
			[
				0.84,
				pose({
					hipN: -4,
					kneeN: 18,
					hipF: 12,
					kneeF: 28,
					shN: 112,
					elN: 38,
					shF: 112,
					elF: 38,
					lean: 2,
					tuck: 0.4,
					toe: 0.4,
				}),
			],
			[1, P.land],
		],
	},
	// Down off it, he stands over the man he dunked on (see poster.ts): up
	// tall, his chest out and his arms hung wide of him, his chin down at
	// him - leaning in at him a little, and off him again.
	stareDown: {
		kind: "act",
		n: 8,
		keys: [
			[0, P.easy],
			[0.22, STARE],
			[0.5, STARE_IN],
			[0.8, STARE],
			[1, { ...P.easy, nod: -6 }],
		],
	},
	// Dunked on (see poster.ts): up at the ball with his arms up as the man
	// comes through him, folded over him at the waist as they meet, his arms
	// thrown up and out and his legs left under the man - then his feet
	// feeling for the floor behind him, his arms out for it. (All of him
	// going over backwards is the act's own: see `knock`.)
	dunkedOn: {
		kind: "act",
		n: 8,
		keys: [
			[
				0,
				pose({
					hipN: 0,
					kneeN: 14,
					hipF: 12,
					kneeF: 28,
					shN: 160,
					elN: 14,
					abN: 8,
					shF: 156,
					elF: 18,
					abF: 10,
					lean: -2,
					tuck: 0.6,
					toe: 0.5,
				}),
			],
			[
				0.3,
				pose({
					hipN: 34,
					kneeN: 38,
					hipF: 46,
					kneeF: 62,
					shN: 138,
					elN: 42,
					abN: 34,
					shF: 128,
					elF: 50,
					abF: 40,
					lean: 6,
					wide: 0.34,
					tuck: 0.2,
				}),
			],
			[
				0.68,
				pose({
					hipN: 40,
					kneeN: 34,
					hipF: 30,
					kneeF: 44,
					shN: 104,
					elN: 34,
					abN: 56,
					shF: 96,
					elF: 40,
					abF: 62,
					lean: -4,
					wide: 0.44,
				}),
			],
			[
				1,
				pose({
					hipN: 28,
					kneeN: 34,
					hipF: 20,
					kneeF: 36,
					shN: 70,
					elN: 40,
					abN: 52,
					shF: 62,
					elF: 44,
					abF: 58,
					lean: -6,
					wide: 0.46,
				}),
			],
		],
	},
	// A hand right in his face: reached out at him more than up, leaning in.
	contestFace: {
		kind: "act",
		n: 7,
		keys: [
			[
				0,
				pose({
					...P.ready,
					kneeN: 40,
					kneeF: 42,
					hipN: 10,
					hipF: 20,
					lean: 12,
					shN: 122,
					elN: 22,
					abN: 6,
					shF: 14,
					elF: 30,
					abF: 34,
					tuck: 0.3,
				}),
			],
			[
				0.18,
				pose({
					hipN: -2,
					kneeN: 14,
					hipF: 10,
					kneeF: 24,
					shN: 128,
					elN: 8,
					abN: 4,
					shF: 10,
					elF: 24,
					abF: 30,
					lean: 6,
					tuck: 0.7,
					toe: 0.6,
				}),
			],
			[
				0.62,
				pose({
					hipN: -2,
					kneeN: 12,
					hipF: 10,
					kneeF: 22,
					shN: 132,
					elN: 4,
					abN: 4,
					shF: 8,
					elF: 22,
					abF: 30,
					lean: 5,
					tuck: 0.7,
					toe: 1,
				}),
			],
			[
				0.84,
				pose({
					hipN: -4,
					kneeN: 18,
					hipF: 12,
					kneeF: 28,
					shN: 112,
					elN: 38,
					shF: 14,
					elF: 30,
					abF: 26,
					lean: 2,
					tuck: 0.4,
					toe: 0.4,
				}),
			],
			[1, P.land],
		],
	},
	// A hand in: a swipe at the ball (a steal), or a hack on him - the one
	// arm, the other back out of it for his balance (not both shoved out in
	// front of him).
	reach: {
		kind: "act",
		n: 5,
		keys: [
			[0, P.stance],
			[0.45, REACH_OUT],
			[1, P.stance],
		],
	},
	reachSwipe: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.stance],
			[0.45, { ...REACH_OUT, ...REACH_WIDE }],
			[0.5, { ...REACH_ONTO, ...REACH_WIDE }],
			[
				0.68,
				{
					...REACH_ONTO,
					...REACH_WIDE,
					shN: 84,
					elN: 12,
					abN: -34,
					wrN: -34,
					twist: 6,
				},
			],
			[1, P.stance],
		],
	},
	// A hack on a man going up: up off his feet with him, the hand high at
	// the ball and chopped down across it - not a swipe at his knees from
	// the floor.
	hack: {
		kind: "act",
		n: 6,
		keys: [
			[
				0,
				pose({
					hipN: 20,
					kneeN: 46,
					hipF: 26,
					kneeF: 50,
					shN: 118,
					elN: 34,
					abN: 8,
					shF: 30,
					elF: 34,
					abF: 30,
					lean: 14,
					toe: 0.4,
				}),
			],
			[
				0.26,
				pose({
					hipN: -2,
					kneeN: 14,
					hipF: 10,
					kneeF: 24,
					shN: 162,
					elN: 8,
					abN: 4,
					shF: 40,
					elF: 30,
					abF: 40,
					lean: 4,
					tuck: 0.6,
					toe: 1,
				}),
			],
			[
				0.44,
				pose({
					hipN: 0,
					kneeN: 16,
					hipF: 12,
					kneeF: 26,
					shN: 134,
					elN: 4,
					abN: -10,
					wrN: -42,
					shF: 30,
					elF: 30,
					abF: 46,
					lean: 12,
					toe: 1,
				}),
			],
			[
				0.74,
				pose({
					hipN: -4,
					kneeN: 22,
					hipF: 12,
					kneeF: 30,
					shN: 78,
					elN: 30,
					shF: 20,
					elF: 32,
					abF: 30,
					lean: 8,
					toe: 0.5,
				}),
			],
			[1, P.land],
		],
	},
	// The same hack - and after it, both his hands thrown up, palms out:
	// never touched him.
	hackHandsUp: {
		kind: "act",
		n: 6,
		keys: [
			[
				0,
				pose({
					hipN: 20,
					kneeN: 46,
					hipF: 26,
					kneeF: 50,
					shN: 118,
					elN: 34,
					abN: 8,
					shF: 30,
					elF: 34,
					abF: 30,
					lean: 14,
					toe: 0.4,
				}),
			],
			[
				0.26,
				pose({
					hipN: -2,
					kneeN: 14,
					hipF: 10,
					kneeF: 24,
					shN: 162,
					elN: 8,
					abN: 4,
					shF: 40,
					elF: 30,
					abF: 40,
					lean: 4,
					tuck: 0.6,
					toe: 1,
				}),
			],
			[
				0.44,
				pose({
					hipN: 0,
					kneeN: 16,
					hipF: 12,
					kneeF: 26,
					shN: 134,
					elN: 4,
					abN: -10,
					wrN: -42,
					shF: 30,
					elF: 30,
					abF: 46,
					lean: 12,
					toe: 1,
				}),
			],
			[
				0.6,
				pose({
					hipN: -4,
					kneeN: 20,
					hipF: 12,
					kneeF: 28,
					shN: 112,
					elN: 70,
					abN: 30,
					wrN: 30,
					shF: 108,
					elF: 74,
					abF: 30,
					wrF: 30,
					lean: 2,
					toe: 0.7,
				}),
			],
			[
				0.84,
				pose({
					hipN: -2,
					kneeN: 22,
					hipF: 10,
					kneeF: 28,
					shN: 106,
					elN: 80,
					abN: 32,
					wrN: 34,
					shF: 102,
					elF: 84,
					abF: 32,
					wrF: 34,
					lean: -2,
					toe: 0.4,
				}),
			],
			[1, P.land],
		],
	},
	// Down on him with both arms.
	hackTwo: {
		kind: "act",
		n: 6,
		keys: [
			[
				0,
				pose({
					hipN: 20,
					kneeN: 46,
					hipF: 26,
					kneeF: 50,
					shN: 118,
					elN: 34,
					abN: 8,
					shF: 118,
					elF: 34,
					abF: 8,
					lean: 14,
					toe: 0.4,
				}),
			],
			[
				0.26,
				pose({
					hipN: -2,
					kneeN: 14,
					hipF: 10,
					kneeF: 24,
					shN: 162,
					elN: 8,
					abN: 4,
					shF: 162,
					elF: 8,
					abF: 4,
					lean: 4,
					tuck: 0.6,
					toe: 1,
				}),
			],
			[
				0.44,
				pose({
					hipN: 0,
					kneeN: 16,
					hipF: 12,
					kneeF: 26,
					shN: 134,
					elN: 4,
					abN: -10,
					wrN: -42,
					wrF: -42,
					shF: 134,
					elF: 4,
					abF: -10,
					lean: 12,
					toe: 1,
				}),
			],
			[
				0.74,
				pose({
					hipN: -4,
					kneeN: 22,
					hipF: 12,
					kneeF: 30,
					shN: 78,
					elN: 30,
					shF: 78,
					elF: 30,
					lean: 8,
					toe: 0.5,
				}),
			],
			[1, P.land],
		],
	},
	// Straight up at him, but into him: his arms up, his body into the
	// shooter's - the contact all chest.
	hackBody: {
		kind: "act",
		n: 6,
		keys: [
			[
				0,
				pose({
					hipN: 20,
					kneeN: 46,
					hipF: 26,
					kneeF: 50,
					shN: 118,
					elN: 34,
					abN: 8,
					shF: 30,
					elF: 34,
					abF: 30,
					lean: 14,
					toe: 0.4,
				}),
			],
			[
				0.26,
				pose({
					hipN: -2,
					kneeN: 14,
					hipF: 10,
					kneeF: 24,
					shN: 162,
					elN: 8,
					abN: 4,
					shF: 158,
					elF: 10,
					abF: 6,
					lean: 4,
					tuck: 0.6,
					toe: 1,
				}),
			],
			[
				0.44,
				pose({
					hipN: 0,
					kneeN: 16,
					hipF: 12,
					kneeF: 26,
					shN: 158,
					elN: 10,
					abN: 6,
					shF: 154,
					elF: 12,
					abF: 8,
					lean: 20,
					twist: 8,
					toe: 1,
				}),
			],
			[
				0.74,
				pose({
					hipN: -4,
					kneeN: 22,
					hipF: 12,
					kneeF: 30,
					shN: 78,
					elN: 30,
					shF: 20,
					elF: 32,
					abF: 30,
					lean: 8,
					toe: 0.5,
				}),
			],
			[1, P.land],
		],
	},
	// A poke at the ball on a man's dribble: down low, a quick jab of the
	// right hand at it - forward, down and across - from his stance, the
	// other hand up, and back. (Mirrored for the left.)
	poke: {
		kind: "act",
		n: 6,
		keys: [
			[
				0,
				pose({
					hipN: 30,
					kneeN: 64,
					hipF: 36,
					kneeF: 66,
					lean: 20,
					wide: 0.8,
					shN: 46,
					elN: 44,
					abN: 40,
					shF: 120,
					elF: 30,
					abF: 22,
				}),
			],
			[
				0.38,
				pose({
					hipN: 42,
					kneeN: 66,
					hipF: 30,
					kneeF: 62,
					lean: 30,
					wide: 0.75,
					tilt: -8,
					twist: -10,
					shN: 64,
					elN: 4,
					abN: -4,
					wrN: -26,
					shF: 116,
					elF: 34,
					abF: 24,
				}),
			],
			[
				0.6,
				pose({
					hipN: 40,
					kneeN: 66,
					hipF: 30,
					kneeF: 62,
					lean: 28,
					wide: 0.75,
					tilt: -5,
					twist: -14,
					shN: 56,
					elN: 10,
					abN: -18,
					wrN: -10,
					shF: 112,
					elF: 36,
					abF: 24,
				}),
			],
			[
				1,
				pose({
					hipN: 30,
					kneeN: 64,
					hipF: 36,
					kneeF: 66,
					lean: 20,
					wide: 0.8,
					shN: 46,
					elN: 44,
					abN: 40,
					shF: 120,
					elF: 30,
					abF: 22,
				}),
			],
		],
	},
	// A swipe up at it: his hand low under the ball, swept up through it
	// and on up past it.
	pokeSwipe: {
		kind: "act",
		n: 6,
		keys: [
			[0, pose({ ...POKE_SET, shN: 12, elN: 26, abN: 22, wrN: 24 })],
			[
				0.2,
				pose({
					...POKE_SET,
					hipN: 38,
					kneeN: 68,
					lean: 28,
					tilt: -6,
					twist: -6,
					shN: 30,
					elN: 8,
					abN: 6,
					wrN: 30,
				}),
			],
			[0.38, POKE_IN],
			[POKE_ON, POKE_THROUGH],
			[
				0.64,
				pose({
					...POKE_IN,
					lean: 24,
					tilt: -4,
					twist: -12,
					shN: 98,
					elN: 12,
					abN: -10,
					wrN: 6,
				}),
			],
			[1, POKE_SET],
		],
	},
	// A chop down at it: his hand up high, brought down hard on the ball
	// and on down through it.
	pokeChop: {
		kind: "act",
		n: 6,
		keys: [
			[0, pose({ ...POKE_SET, shN: 112, elN: 44, abN: 20, wrN: 10 })],
			[
				0.2,
				pose({
					...POKE_SET,
					hipN: 38,
					kneeN: 68,
					lean: 26,
					tilt: -6,
					twist: -8,
					shN: 94,
					elN: 14,
					abN: 4,
					wrN: -10,
				}),
			],
			[0.38, POKE_IN],
			[POKE_ON, POKE_THROUGH],
			[
				0.64,
				pose({
					...POKE_IN,
					lean: 32,
					tilt: -6,
					twist: -14,
					shN: 26,
					elN: 10,
					abN: -16,
					wrN: -40,
				}),
			],
			[1, POKE_SET],
		],
	},
	// Taking a charge: set, hit, knocked back on his heels, arms flung up.
	fall: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.stance],
			[
				0.3,
				pose({
					hipN: 14,
					kneeN: 30,
					hipF: 24,
					kneeF: 36,
					shN: 120,
					elN: 30,
					shF: 130,
					elF: 34,
					lean: -22,
					wide: 0.4,
				}),
			],
			[
				0.65,
				pose({
					hipN: 62,
					kneeN: 96,
					hipF: 48,
					kneeF: 84,
					shN: 70,
					elN: 20,
					shF: 84,
					elF: 26,
					lean: -34,
					wide: 0.5,
				}),
			],
			[1, P.stance],
		],
	},
	// Taking a charge: set, chest out and arms in, he takes it and goes down
	// on his backside - sat on the floor a moment, legs out, leaning back on
	// his hands - then up onto a knee, into a crouch and back up.
	takeCharge: {
		kind: "act",
		n: 10,
		keys: [
			[0, P.stance],
			[0.06, CHARGE_BRACE],
			[0.16, CHARGE_FALLING],
			[0.26, SAT_DOWN],
			[0.55, { ...SAT_DOWN, lean: -18, shN: 2, shF: -4 }],
			// (Up onto a knee by way of a leg tucked under him and a foot
			// planted - not, his legs swung straight from out in front of him
			// to under him, popped up to his full height and back down.)
			[
				0.615,
				pose({
					hipN: 110,
					kneeN: 150,
					hipF: 100,
					kneeF: 90,
					shN: 11,
					elN: 38,
					abN: 25,
					shF: 30,
					elF: 49,
					abF: 23,
					lean: -10,
					wide: 0.37,
					plant: 0,
				}),
			],
			[
				0.68,
				pose({
					hipN: -4,
					kneeN: 100,
					hipF: 84,
					kneeF: 90,
					shN: 20,
					elN: 30,
					abN: 20,
					shF: 64,
					elF: 50,
					abF: 16,
					lean: 18,
					wide: 0.24,
					plant: 0,
				}),
			],
			[
				0.84,
				pose({
					hipN: 36,
					kneeN: 70,
					hipF: 40,
					kneeF: 72,
					shN: 40,
					elN: 40,
					shF: 46,
					elF: 40,
					lean: 22,
					wide: 0.36,
				}),
			],
			[1, P.ready],
		],
	},
	// His own way of taking one: his arms crossed tight over his chest to
	// take it, and kept there going down - his hands only out behind him
	// to the floor as he lands.
	takeChargeFold: {
		kind: "act",
		n: 10,
		keys: [
			[0, P.stance],
			[0.06, CHARGE_BRACE_FOLD],
			[0.16, CHARGE_FALLING_FOLD],
			[0.21, CHARGE_HANDS_BACK],
			[0.26, SAT_DOWN],
			[0.55, { ...SAT_DOWN, lean: -18, shN: 2, shF: -4 }],
			// (Up onto a knee by way of a leg tucked under him and a foot
			// planted - not, his legs swung straight from out in front of him
			// to under him, popped up to his full height and back down.)
			[
				0.615,
				pose({
					hipN: 110,
					kneeN: 150,
					hipF: 100,
					kneeF: 90,
					shN: 11,
					elN: 38,
					abN: 25,
					shF: 30,
					elF: 49,
					abF: 23,
					lean: -10,
					wide: 0.37,
					plant: 0,
				}),
			],
			[
				0.68,
				pose({
					hipN: -4,
					kneeN: 100,
					hipF: 84,
					kneeF: 90,
					shN: 20,
					elN: 30,
					abN: 20,
					shF: 64,
					elF: 50,
					abF: 16,
					lean: 18,
					wide: 0.24,
					plant: 0,
				}),
			],
			[
				0.84,
				pose({
					hipN: 36,
					kneeN: 70,
					hipF: 40,
					kneeF: 72,
					shN: 40,
					elN: 40,
					shF: 46,
					elF: 40,
					lean: 22,
					wide: 0.36,
				}),
			],
			[1, P.ready],
		],
	},
	// Down taking a charge, with a teammate on his way over to help him up:
	// set, he takes it and goes down on his backside (chargeDown) - sat there,
	// leaning back on his hands, till the teammate gets to him (sitFloor) -
	// and his hands up for the teammate's, gripped, and pulled up by them
	// onto a knee, into a crouch and up (pulledUp, as long as the teammate's
	// helpUp, his hands the teammate's all the way: see HELP_UP_FRONT).
	chargeDown: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.stance],
			[0.23, CHARGE_BRACE],
			[0.62, CHARGE_FALLING],
			[1, SAT_DOWN],
		],
	},
	chargeDownFold: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.stance],
			[0.23, CHARGE_BRACE_FOLD],
			[0.62, CHARGE_FALLING_FOLD],
			[0.81, CHARGE_HANDS_BACK],
			[1, SAT_DOWN],
		],
	},
	sitFloor: {
		kind: "act",
		n: 2,
		keys: [
			[0, SAT_DOWN],
			[1, { ...SAT_DOWN, lean: -18, shN: 2, shF: -4 }],
		],
	},
	// Losing his feet: off balance, a hand down, or all the way down and up.
	// His poses through it are a filmed man's (see moves/falls.ts and Act's
	// fell); these stand in where there is no film to go by.
	offFeet: {
		kind: "act",
		n: 8,
		keys: [
			[0, P.stance],
			[0.2, CHARGE_FALLING],
			[0.4, SAT_DOWN],
			[0.6, SAT_DOWN],
			[1, P.stance],
		],
	},
	// Knocked back, his feet stepping back to get under him, till they have
	// (see balance.ts reeling): the filmed man's too, over his own steps.
	reel: {
		kind: "act",
		n: 8,
		keys: [
			[0, CHARGE_FALLING],
			[0.5, CHARGE_FALLING],
			[1, P.stance],
		],
	},
	pulledUp: {
		kind: "act",
		n: 10,
		keys: [
			[0, { ...PULLED_SAT, ...arms(60, 60) }],
			[0.23, { ...PULLED_SAT, ...arms(106, 27) }],
			[
				0.38,
				pose({
					hipN: 110,
					kneeN: 150,
					hipF: 100,
					kneeF: 90,
					...arms(88, 54),
					lean: -6,
					wide: 0.37,
					plant: 0,
				}),
			],
			[
				0.52,
				pose({
					hipN: -4,
					kneeN: 100,
					hipF: 84,
					kneeF: 90,
					...arms(76, 87),
					lean: 18,
					wide: 0.24,
					plant: 0,
				}),
			],
			[
				0.75,
				pose({
					hipN: 36,
					kneeN: 70,
					hipF: 40,
					kneeF: 72,
					...arms(67, 78),
					lean: 22,
					wide: 0.36,
				}),
			],
			[0.88, { ...P.ready, ...arms(30, 40), lean: 8 }],
			[1, P.ready],
		],
	},
	// A teammate down in front of him: he stands at his feet, leans in and
	// gives him both hands, and pulls him up by them, straightening as he
	// comes - his hands in the other man's all the way (see pulledUp).
	helpUp: {
		kind: "act",
		n: 10,
		keys: [
			[0, P.ready],
			[0.23, HELPING(44, 34, 52, 22, 44, 49, 27)],
			[0.38, HELPING(38, 32, 50, 20, 42, 43, 57)],
			[0.52, HELPING(30, 26, 40, 16, 34, 28, 87)],
			[0.75, HELPING(14, 12, 24, 8, 20, 43, 78)],
			[0.88, { ...P.ready, ...arms(24, 34), lean: 4 }],
			[1, P.ready],
		],
	},
	// Crossed up: his feet go out from under him the wrong way - knees
	// buckling, arms flung out for balance, a hand nearly to the floor - and
	// he catches himself and turns to chase.
	stumble: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.stance],
			[
				0.35,
				pose({
					hipN: 40,
					kneeN: 78,
					hipF: 6,
					kneeF: 30,
					shN: 70,
					elN: 20,
					abN: 60,
					shF: 30,
					elF: 10,
					abF: 70,
					lean: 18,
					tilt: 16,
					wide: 0.75,
				}),
			],
			[
				0.6,
				pose({
					hipN: 46,
					kneeN: 88,
					hipF: 10,
					kneeF: 40,
					shN: 50,
					elN: 14,
					abN: 40,
					shF: 20,
					elF: 8,
					abF: 30,
					lean: 30,
					tilt: 20,
					wide: 0.7,
				}),
			],
			[1, P.stance],
		],
	},
	// A chest pass: pulled in, stepped into, arms snapped straight, thumbs
	// down in the follow-through.
	pass: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.hold],
			[PASS_LOADED, P.passWind],
			[0.42, P.passOut],
			[0.7, P.passThrough],
			[1, P.ready],
		],
	},
	passBounce: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.hold],
			[PASS_LOADED, P.passWind],
			[0.42, P.passBounceOut],
			[0.72, P.passBounceOn],
			[1, P.ready],
		],
	},
	// His own way of a chest pass: the same pass, the ball let go (by six
	// tenths of the way through at the latest) with his wrists broken down
	// hard through it - thumbs down, palms out - and held so, his arms out
	// at the man where they let it go: snapped, not flung.
	passSnap: {
		kind: "act",
		n: 8,
		keys: [
			[0, P.hold],
			[PASS_LOADED, P.passWind],
			[0.42, pose({ ...P.passOut, wrN: -28, wrF: -28 })],
			[0.7, pose({ ...P.passThrough, wrN: -38, wrF: -38 })],
			[
				0.84,
				pose({
					...P.passThrough,
					shN: 74,
					shF: 72,
					wrN: -32,
					wrF: -32,
					lean: 16,
				}),
			],
			[1, P.ready],
		],
	},
	// And of a bounce pass: the same, the wrists snapped down through it.
	passBounceSnap: {
		kind: "act",
		n: 8,
		keys: [
			[0, P.hold],
			[PASS_LOADED, P.passWind],
			[0.42, pose({ ...P.passBounceOut, wrN: -30, wrF: -30 })],
			[0.72, pose({ ...P.passBounceOn, wrN: -40, wrF: -40 })],
			[1, P.ready],
		],
	},
	// Over the top: up over his head from his chest - taking the time a
	// man does to get it up there - then whipped out.
	// One-handed off the dribble (right hand; mirrored for the left): let go
	// as his arm comes out straight, about four tenths of the way through.
	passPush: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.pushLoad],
			[0.18, P.pushLoad],
			[0.4, P.pushOut],
			[0.55, P.pushFlick],
			[0.75, P.pushFlick],
			[1, P.ready],
		],
	},
	// THE PASSES THAT GET A CROWD UP (see flair.ts, which picks them; each
	// his right hand's, mirrored for his left, the ball let go 0.4 through).
	// No look: his chest and his eyes one way, the ball flicked on out to his
	// side off the end of his arm, his wrist snapped through it.
	passNoLook: {
		kind: "act",
		n: 8,
		keys: [
			[0, P.pushLoad],
			[0.2, P.noLookLoad],
			[0.4, P.noLookOut],
			[0.52, P.noLookFlick],
			[1, P.ready],
		],
	},
	// Behind his back: the ball out wide of him at the end of his arm, swung
	// round behind his hips and flicked on out past the other one - his chest
	// up, going on the way he goes, his other arm up out of its way. (Film of
	// one on a break, front on, 30 frames a second: out wide 0.2 s before it
	// goes, at his belt; behind him 0.07 s before; out past his far hip at
	// the height of his belt.)
	passBehind: {
		kind: "act",
		n: 10,
		keys: [
			[0, P.behindStart],
			[0.16, P.behindWide],
			[0.29, P.behindRound],
			[0.4, P.behindOut],
			[0.54, P.behindFlick],
			[0.7, P.behindRound],
			[0.84, P.behindDone],
			[1, P.ready],
		],
	},
	// Wrapped round the man in front of him: a long step out to the side,
	// the ball low at the end of his arm, reached round past the man's hip
	// and hooked back in behind him.
	passWrap: {
		kind: "act",
		n: 8,
		keys: [
			[0, P.pushLoad],
			[0.2, P.wrapLoad],
			[0.4, P.wrapOut],
			[0.54, P.wrapHook],
			[1, P.ready],
		],
	},
	// ... and put down on the floor to him from there.
	passBounceWrap: {
		kind: "act",
		n: 8,
		keys: [
			[0, P.pushLoad],
			[0.2, P.wrapLoad],
			[0.4, P.wrapOut],
			[0.54, P.wrapHook],
			[1, P.ready],
		],
	},
	// Slung across the floor in the one hand off a dribble: drawn back out
	// beside his ear, his shoulders turned with it, and whipped over and
	// across him, his chest round after it.
	passWhip: {
		kind: "act",
		n: 9,
		keys: [
			[0, P.pushLoad],
			[0.22, P.whipLoad],
			[0.32, P.whipOver],
			[0.4, P.whipOut],
			[0.54, P.whipThrough],
			[1, P.ready],
		],
	},
	// Touched on: never brought in to him - met out in front of his face and
	// turned on to the next man off his fingertips, his elbows giving a
	// little and no more.
	passTouch: {
		kind: "act",
		n: 7,
		keys: [
			[0, P.touchTake],
			[0.2, P.touchGive],
			[0.4, P.touchOn],
			[0.56, P.touchThrough],
			[1, P.ready],
		],
	},
	// Dumped off from up in the air: up off the one foot with it as if to lay
	// it in, the man there up with him - and slipped down past him instead.
	passDump: {
		kind: "act",
		n: 9,
		keys: [
			[0, P.pushLoad],
			[0.2, P.dumpUp],
			[0.3, P.dumpShow],
			[0.4, P.dumpOut],
			[0.54, P.dumpThrough],
			[0.72, P.dumpThrough],
			[0.88, P.dumpLand],
			[1, P.ready],
		],
	},
	// A reverse (off his right hand; mirrored for his left): gone on under
	// the rim along the baseline, up off his left foot with the rim behind
	// him on his right - his arm up over his shoulder and back toward it,
	// leaning away, the ball flipped up off his fingers.
	reverseLayup: {
		kind: "act",
		n: 10,
		keys: finishKeys(LEGS_REVERSE, [
			[0, LAYUP_START],
			[
				0.3,
				pose({
					...LAYUP_KNEE,
					shN: 128,
					elN: 64,
					abN: 18,
					shF: 52,
					elF: 72,
					abF: 30,
					lean: 4,
					wrN: 30,
				}),
			],
			[
				0.6,
				pose({
					...LAYUP_KNEE,
					hipN: 88,
					kneeN: 106,
					shN: 176,
					elN: 10,
					abN: 30,
					shF: 58,
					elF: 60,
					abF: 42,
					lean: -8,
					twist: 12,
					wrN: 24,
				}),
			],
			[
				0.72,
				pose({
					...LAYUP_KNEE,
					hipN: 84,
					kneeN: 104,
					shN: 176,
					elN: 8,
					abN: 30,
					shF: 56,
					elF: 60,
					abF: 42,
					lean: -8,
					twist: 12,
					wrN: -56,
				}),
			],
			...LAYUP_DOWN,
		]),
	},
	// A spin move (the ball in his right hand; mirrored for his left):
	// planted, then down in his legs and round, and out of it going - over his
	// feet as he comes round, as nine men spinning on NBA and cup film are (their
	// trunks 5 to 20 degrees over in the quick of it, 20 to 30 into it and out of
	// it: bent over further his head swings round them quicker than any man's).
	// (He turns right round with it - see spinYawAt in evaluate.ts.)
	spinMove: {
		kind: "act",
		n: 8,
		keys: [
			[
				0,
				pose({
					hipN: -14,
					kneeN: 46,
					hipF: 36,
					kneeF: 56,
					shN: 22,
					elN: 50,
					abN: 18,
					wrN: 20,
					shF: 40,
					elF: 70,
					abF: 40,
					lean: 24,
					wide: 0.4,
				}),
			],
			[0.25, SPIN_LOW],
			[0.7, SPIN_LOW],
			[
				1,
				pose({
					hipN: 24,
					kneeN: 40,
					hipF: -14,
					kneeF: 34,
					shN: 30,
					elN: 60,
					abN: 14,
					wrN: 10,
					shF: 30,
					elF: 60,
					abF: 30,
					lean: 24,
					wide: 0.3,
				}),
			],
		],
	},
	// His own spin: the same, down deeper in it, the bar arm up higher.
	spinMoveDeep: {
		kind: "act",
		n: 8,
		keys: [
			[
				0,
				pose({
					hipN: -14,
					kneeN: 46,
					hipF: 36,
					kneeF: 56,
					shN: 22,
					elN: 50,
					abN: 18,
					wrN: 20,
					shF: 40,
					elF: 70,
					abF: 40,
					lean: 24,
					wide: 0.4,
				}),
			],
			[0.25, SPIN_DEEP],
			[0.7, SPIN_DEEP],
			[
				1,
				pose({
					hipN: 24,
					kneeN: 40,
					hipF: -14,
					kneeF: 34,
					shN: 30,
					elN: 60,
					abN: 14,
					wrN: 10,
					shF: 30,
					elF: 60,
					abF: 30,
					lean: 24,
					wide: 0.3,
				}),
			],
		],
	},
	// And at the floor, a bounce pass.
	passBouncePush: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.pushLoad],
			[0.18, P.pushLoad],
			[0.4, P.pushBounceOut],
			[0.55, P.pushBounceFlick],
			[0.75, P.pushBounceFlick],
			[1, P.ready],
		],
	},
	// Round the man in front of him, one-handed out to his side (right hand;
	// mirrored for the left): straight to his man, and off the floor. Let go
	// when a push pass is.
	passSide: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.hold],
			[0.2, P.sideLoad],
			[0.4, P.sideOut],
			[0.55, P.sideFlick],
			[0.75, P.sideFlick],
			[1, P.ready],
		],
	},
	passBounceSide: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.hold],
			[0.2, P.sideLoad],
			[0.4, P.sideBounceOut],
			[0.55, P.sideBounceFlick],
			[0.75, P.sideBounceFlick],
			[1, P.ready],
		],
	},
	// Out the side of him, to a man out there, his arm straight out from his
	// shoulder - him going on the way he goes - and pushed at the floor.
	passWide: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.hold],
			[0.2, P.sideLoad],
			[0.4, P.wideOut],
			[0.55, P.wideFlick],
			[0.75, P.wideFlick],
			[1, P.ready],
		],
	},
	passBounceWide: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.hold],
			[0.2, P.sideLoad],
			[0.4, P.wideBounceOut],
			[0.55, P.wideBounceFlick],
			[0.75, P.wideBounceFlick],
			[1, P.ready],
		],
	},
	// Let go at OVERHEAD_LET: up, held a moment, and over.
	passOverhead: {
		kind: "act",
		n: 8,
		keys: [
			[0, P.hold],
			[OVERHEAD_UP, P.overheadUp],
			[0.46, P.overheadUp],
			[OVERHEAD_LET, P.overheadLet],
			[0.8, P.overheadOut],
			[1, P.ready],
		],
	},
	// The outlet off his own board: up over his head out of the chin and
	// flicked out with both hands - the ball up there already, so let go as
	// soon as a chest pass would be (see Act.outlet).
	passOutlet: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.hold],
			[0.24, P.overheadUp],
			[0.4, P.overheadLet],
			[0.7, P.overheadOut],
			[1, P.ready],
		],
	},
	// A HEAVE from way out - farther than any jumper - as time runs out: a
	// two-handed floater from deep. On the last stride the ball brought up
	// in both hands from down at his waist, his legs under him, and pushed
	// up and out at the rim off both hands together - lofted, not thrown -
	// the arms going on up after it and the wrists snapped over; a hop off
	// the front foot as it goes, and down a step on (see HEAVE in
	// director.ts).
	heave: {
		kind: "act",
		n: 10,
		keys: [
			[
				0,
				pose({
					hipN: -10,
					kneeN: 38,
					hipF: 18,
					kneeF: 40,
					shN: 40,
					elN: 95,
					shF: 40,
					elF: 95,
					lean: 12,
				}),
			],
			[
				0.22,
				pose({
					hipN: -6,
					kneeN: 52,
					hipF: 22,
					kneeF: 54,
					shN: 22,
					elN: 84,
					shF: 22,
					elF: 84,
					abN: 6,
					abF: 6,
					lean: 16,
				}),
			],
			[
				0.36,
				pose({
					hipN: -14,
					kneeN: 30,
					hipF: 26,
					kneeF: 30,
					shN: 96,
					elN: 80,
					shF: 96,
					elF: 80,
					abN: 8,
					abF: 8,
					lean: 6,
				}),
			],
			[
				0.48,
				pose({
					hipN: -22,
					kneeN: 14,
					hipF: 28,
					kneeF: 20,
					shN: 140,
					elN: 26,
					wrN: -14,
					shF: 140,
					elF: 26,
					wrF: -14,
					abN: 8,
					abF: 8,
					lean: 4,
					toe: 0.6,
				}),
			],
			[
				0.62,
				pose({
					hipN: -30,
					kneeN: 34,
					hipF: 22,
					kneeF: 16,
					shN: 150,
					elN: 12,
					wrN: -62,
					shF: 150,
					elF: 12,
					wrF: -62,
					abN: 10,
					abF: 10,
					lean: 8,
					toe: 1,
				}),
			],
			[
				0.82,
				pose({
					hipN: -16,
					kneeN: 34,
					hipF: 14,
					kneeF: 36,
					shN: 96,
					elN: 22,
					shF: 92,
					elF: 24,
					abN: 12,
					abF: 12,
					lean: 10,
				}),
			],
			[
				1,
				pose({
					hipN: -6,
					kneeN: 26,
					hipF: 8,
					kneeF: 28,
					shN: 36,
					elN: 40,
					shF: 26,
					elF: 44,
					lean: 6,
				}),
			],
		],
	},
	// (The ball comes into his hands about halfway through - see CATCH_HIT
	// in director.ts: still up out in front of his chest there, giving with
	// it, as NBA catches are, 5 ft up - not most of the way down to where he
	// holds it.)
	catch: {
		kind: "act",
		n: 4,
		keys: [
			[0, P.catch],
			[0.45, pose({ ...P.catch, shN: 86, elN: 38, shF: 80, elF: 42 })],
			[1, P.gathered],
		],
	},
	// Taken out to his side (his right; mirrored for his left), his shoulders
	// turned out to it and both hands: reached for on the side away from a man
	// near its way (see passHands.ts) - and brought in to him.
	catchSide: {
		kind: "act",
		n: 5,
		keys: [
			[0, P.catchSide],
			[0.45, pose({ ...P.catchSide, shN: 78, elN: 30, shF: 80, elF: 34 })],
			[1, P.gathered],
		],
	},
	// The same, taken up high or down low where the pass comes (see
	// Act.catchAt).
	// (Up high, still up there as the ball comes into them about halfway
	// through, as the catch's are out in front: not half way down already.)
	catchHigh: {
		kind: "act",
		n: 3,
		keys: [
			[0, P.catchHigh],
			[0.45, pose({ ...P.catchHigh, shN: 144, elN: 26, shF: 140, elF: 30 })],
			[1, P.gathered],
		],
	},
	catchLow: {
		kind: "act",
		n: 3,
		keys: [
			[0, P.catchLow],
			[1, P.gathered],
		],
	},
	// Going up and coming down with it: pulled in and chinned once he lands.
	board: {
		kind: "act",
		n: 9,
		keys: [
			[0, P.gather],
			[
				0.26,
				pose({
					hipN: -4,
					kneeN: 20,
					hipF: 10,
					kneeF: 40,
					shN: 172,
					elN: 4,
					shF: 168,
					elF: 8,
					lean: 0,
					toe: 1,
				}),
			],
			[
				0.5,
				pose({
					hipN: -6,
					kneeN: 24,
					hipF: 10,
					kneeF: 42,
					shN: 150,
					elN: 50,
					shF: 145,
					elF: 55,
					lean: 2,
					toe: 0.6,
				}),
			],
			[0.66, P.chin],
			[1, P.chin],
		],
	},
	// The same, his own way of coming down with it - the same up to the
	// ball (BOARD_TOP in: where the director has his hands), then his knees
	// tucked up under him...
	boardTuck: {
		kind: "act",
		n: 9,
		keys: [
			[0, P.gather],
			[0.26, BOARD_UP],
			[0.37, BOARD_AT_IT],
			[
				0.48,
				pose({
					hipN: 30,
					kneeN: 66,
					hipF: 36,
					kneeF: 72,
					shN: 150,
					elN: 50,
					shF: 145,
					elF: 55,
					lean: 6,
					toe: 0.8,
				}),
			],
			[0.66, P.chin],
			[1, P.chin],
		],
	},
	// ...or his legs split, one knee up.
	boardSplit: {
		kind: "act",
		n: 9,
		keys: [
			[0, P.gather],
			[0.26, BOARD_UP],
			[0.37, BOARD_AT_IT],
			[
				0.48,
				pose({
					hipN: 40,
					kneeN: 58,
					hipF: -14,
					kneeF: 32,
					shN: 150,
					elN: 50,
					shF: 145,
					elF: 55,
					lean: 4,
					toe: 0.8,
				}),
			],
			[0.66, P.chin],
			[1, P.chin],
		],
	},
	// ...or the ball kept high over his head as he comes down with it, out
	// of reach of the hands round him.
	boardHigh: {
		kind: "act",
		n: 9,
		keys: [
			[0, P.gather],
			[0.26, BOARD_UP],
			[0.37, BOARD_AT_IT],
			[
				0.5,
				pose({
					hipN: -4,
					kneeN: 24,
					hipF: 10,
					kneeF: 30,
					shN: 166,
					elN: 26,
					shF: 162,
					elF: 30,
					lean: 2,
					toe: 0.6,
				}),
			],
			[
				0.66,
				pose({
					hipN: -8,
					kneeN: 38,
					hipF: 12,
					kneeF: 40,
					shN: 164,
					elN: 34,
					shF: 160,
					elF: 38,
					lean: 6,
					wide: 0.5,
				}),
			],
			[
				1,
				pose({
					hipN: -8,
					kneeN: 40,
					hipF: 12,
					kneeF: 42,
					shN: 162,
					elN: 38,
					shF: 158,
					elF: 42,
					lean: 7,
					wide: 0.52,
				}),
			],
		],
	},
	// The same ripped down one-handed: the near arm all the way up for it as
	// for two, the other out at his chest - in to it on the way down (the
	// "rip" grip), and chinned. (See Act.oneHand.)
	boardOne: {
		kind: "act",
		n: 9,
		keys: [
			[0, P.gather],
			[
				0.26,
				pose({
					hipN: -4,
					kneeN: 20,
					hipF: 10,
					kneeF: 40,
					shN: 172,
					elN: 4,
					shF: 92,
					elF: 70,
					lean: 0,
					toe: 1,
				}),
			],
			[
				0.5,
				pose({
					hipN: -6,
					kneeN: 24,
					hipF: 10,
					kneeF: 42,
					shN: 150,
					elN: 50,
					shF: 145,
					elF: 55,
					lean: 2,
					toe: 0.6,
				}),
			],
			[0.66, P.chin],
			[1, P.chin],
		],
	},
	// A loose ball taken out of the air on the hop: down to it, reaching
	// out with both hands - and chinned.
	snatch: {
		kind: "act",
		n: 7,
		keys: [
			[
				0,
				pose({
					hipN: -6,
					kneeN: 30,
					hipF: 12,
					kneeF: 34,
					lean: 14,
					shN: 50,
					elN: 30,
					shF: 46,
					elF: 34,
				}),
			],
			[
				0.36,
				pose({
					hipN: 4,
					kneeN: 54,
					hipF: 22,
					kneeF: 58,
					lean: 26,
					shN: 44,
					elN: 14,
					shF: 40,
					elF: 16,
					wide: 0.4,
				}),
			],
			[1, P.chin],
		],
	},
	// Down to the floor for it - knees bent deep, reaching out, a hand on
	// either side of it where it lies - a moment there to take it, and up
	// with it in both hands. (Most of it the way down, begun as he comes in
	// on it: not a snap to the floor in a tenth of a second. His hands on it
	// - the director gives it him there, 0.58 of the way through - a moment,
	// and up as soon as he has it: not a moment more down there and then up
	// in a rush.)
	pickup: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.ready],
			[0.58, PICKUP_LOW],
			[0.7, PICKUP_LOW],
			[1, P.hold],
		],
	},
	// Wiping the floor (see mopState): down low over it as for a ball
	// there, a towel in both hands swept side to side.
	wipe: {
		kind: "loop",
		n: 2,
		fps: 1.5,
		pose: (i) => ({
			...PICKUP_LOW,
			abN: i ? 10 : -14,
			abF: i ? -14 : 10,
			twist: i ? 9 : -9,
		}),
	},
	// On the bench: down in a low chair, his thighs level out in front of
	// him, his knees as high as his seat.
	sit: {
		kind: "loop",
		n: 2,
		fps: 0.4,
		pose: (i) =>
			pose({
				hipN: 110,
				kneeN: 110,
				hipF: 106,
				kneeF: 106,
				shN: 30 + i * 4,
				elN: 52,
				shF: 26,
				elF: 56,
				lean: -6 + i,
				abN: 14,
				abF: 14,
				wide: 0.35,
			}),
	},
	// On his feet on the bench, cheering.
	cheer: {
		kind: "loop",
		n: 2,
		fps: 3,
		pose: (i) =>
			pose({
				shN: i ? 168 : 150,
				elN: i ? 10 : 40,
				abN: 20,
				shF: i ? 150 : 166,
				elF: i ? 40 : 12,
				abF: 20,
				kneeN: 10,
				kneeF: 12,
				lean: -2,
			}),
	},
	celebrate: {
		kind: "loop",
		n: 2,
		fps: 4,
		pose: (i) =>
			pose({
				shN: i ? 172 : 150,
				elN: i ? 18 : 64,
				shF: -12,
				elF: 30,
				kneeN: i ? 10 : 22,
				kneeF: i ? 12 : 24,
				lean: 2,
			}),
	},
	// His own ways of letting it out (see ownWay): a fist pumped down hard,
	// twice...
	fistPump: {
		kind: "act",
		n: 8,
		keys: [
			[0, P.land],
			[
				0.18,
				pose({
					hipN: -8,
					kneeN: 30,
					hipF: 14,
					kneeF: 34,
					shN: 120,
					elN: 120,
					abN: 20,
					shF: 20,
					elF: 40,
					abF: 24,
					lean: -4,
					wide: 0.45,
				}),
			],
			[
				0.34,
				pose({
					hipN: -4,
					kneeN: 40,
					hipF: 18,
					kneeF: 44,
					shN: 34,
					elN: 100,
					abN: 16,
					shF: 20,
					elF: 40,
					abF: 24,
					lean: 10,
					wide: 0.45,
				}),
			],
			[
				0.5,
				pose({
					hipN: -8,
					kneeN: 30,
					hipF: 14,
					kneeF: 34,
					shN: 120,
					elN: 120,
					abN: 20,
					shF: 20,
					elF: 40,
					abF: 24,
					lean: -4,
					wide: 0.45,
				}),
			],
			[
				0.66,
				pose({
					hipN: -4,
					kneeN: 40,
					hipF: 18,
					kneeF: 44,
					shN: 34,
					elN: 100,
					abN: 16,
					shF: 20,
					elF: 40,
					abF: 24,
					lean: 10,
					wide: 0.45,
				}),
			],
			[1, P.ready],
		],
	},
	// ...his arms out wide, his chest out...
	armsWide: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.land],
			[
				0.3,
				pose({
					hipN: -10,
					kneeN: 22,
					hipF: 14,
					kneeF: 26,
					shN: 40,
					elN: 8,
					abN: 82,
					shF: 40,
					elF: 8,
					abF: 82,
					lean: -10,
					wide: 0.5,
				}),
			],
			[
				0.75,
				pose({
					hipN: -10,
					kneeN: 20,
					hipF: 14,
					kneeF: 24,
					shN: 46,
					elN: 6,
					abN: 84,
					shF: 46,
					elF: 6,
					abF: 84,
					lean: -12,
					wide: 0.5,
				}),
			],
			[1, P.ready],
		],
	},
	// ...or both arms straight up at the sky.
	skyPoint: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.land],
			[
				0.3,
				pose({
					hipN: -6,
					kneeN: 16,
					hipF: 10,
					kneeF: 20,
					shN: 168,
					elN: 6,
					abN: 8,
					shF: 168,
					elF: 6,
					abF: 8,
					lean: -6,
					wide: 0.3,
				}),
			],
			[
				0.75,
				pose({
					hipN: -6,
					kneeN: 14,
					hipF: 10,
					kneeF: 18,
					shN: 172,
					elN: 4,
					abN: 6,
					shF: 172,
					elF: 4,
					abF: 6,
					lean: -8,
					wide: 0.3,
				}),
			],
			[1, P.ready],
		],
	},
	// The same with both fists, one up and then the other.
	celebrateBoth: {
		kind: "loop",
		n: 2,
		fps: 4,
		pose: (i) =>
			pose({
				shN: i ? 172 : 140,
				elN: i ? 18 : 70,
				shF: i ? 140 : 172,
				elF: i ? 70 : 18,
				abN: 12,
				abF: 12,
				kneeN: 16,
				kneeF: 18,
				lean: 1,
			}),
	},
	// THE TITLE WON (see titleStage.ts, director titleStorm). Up and down on
	// the spot with the rest of them, both arms thrown up as he goes: down in
	// his knees, off the floor from JOY_LEAP.off to JOY_LEAP.land, and down
	// into the next one.
	joyLeap: {
		kind: "act",
		n: 8,
		keys: [
			[0, pose({ ...JOY_DOWN })],
			[0.16, pose({ ...JOY_DOWN, kneeN: 44, kneeF: 46, lean: 12, yell: 0.6 })],
			[
				0.4,
				pose({
					shN: 150,
					elN: 42,
					abN: 20,
					shF: 146,
					elF: 48,
					abF: 22,
					kneeN: 14,
					kneeF: 18,
					lean: -2,
					toe: 0.8,
					wide: 0.3,
					yell: 1,
					grin: 1,
				}),
			],
			[
				0.58,
				pose({
					shN: 164,
					elN: 26,
					abN: 18,
					shF: 160,
					elF: 30,
					abF: 20,
					kneeN: 34,
					kneeF: 46,
					lean: -3,
					toe: 1,
					wide: 0.3,
					yell: 1,
					grin: 1,
				}),
			],
			[1, pose({ ...JOY_DOWN })],
		],
	},
	// The same arm in arm, all of them together: not so high off the floor, their
	// heads in.
	linkLeap: {
		kind: "act",
		n: 8,
		keys: [
			[
				0,
				pose({ ...LINKED, kneeN: 22, kneeF: 24, lean: 9, nod: 6, yell: 0.6 }),
			],
			[
				0.16,
				pose({ ...LINKED, kneeN: 38, kneeF: 40, lean: 13, nod: 10, yell: 0.7 }),
			],
			[
				0.42,
				pose({ ...LINKED, kneeN: 8, kneeF: 12, lean: 4, toe: 0.9, yell: 1 }),
			],
			[
				0.6,
				pose({ ...LINKED, kneeN: 20, kneeF: 28, lean: 5, toe: 1, yell: 1 }),
			],
			[
				1,
				pose({ ...LINKED, kneeN: 22, kneeF: 24, lean: 9, nod: 6, yell: 0.6 }),
			],
		],
	},
	// Stood arm in arm for it, swaying from one foot to the other.
	linkStand: {
		kind: "loop",
		n: 6,
		fps: 1.1,
		pose: (i) =>
			pose({
				...LINKED,
				shN: 8,
				elN: 18,
				abN: 8,
				shF: 8,
				elF: 18,
				abF: 8,
				kneeN: [3, 8, 14, 10, 4, 2][i]!,
				kneeF: [12, 7, 2, 4, 9, 14][i]!,
				tilt: [3, 1.5, -2, -3.5, -1, 2][i]!,
				twist: [2, 3, 0, -3, -2, 0][i]!,
				lean: [1, 2, 1, 0, 1, 2][i]!,
				nod: [-3, 2, -1, 4, -2, 1][i]!,
			}),
	},
	// Down in his haunches with it, his face in his hands: it is all too much.
	overcome: {
		kind: "loop",
		n: 4,
		fps: 0.7,
		pose: (i) =>
			pose({
				hipN: 88,
				kneeN: 118,
				hipF: 74,
				kneeF: 122,
				lean: [44, 46, 43, 47][i]!,
				nod: [24, 30, 22, 28][i]!,
				faceN: 1,
				faceF: 1,
				faceHi: 0.8,
				wide: 0.45,
			}),
	},
	// In round the man who has the trophy, an arm up to it - a hand laid on
	// it, or a finger up beside it - and up and down on his toes.
	reachIn: {
		kind: "loop",
		n: 8,
		fps: 3,
		pose: (i) =>
			pose({
				shN: [146, 156, 150, 160, 152, 144, 158, 150][i]!,
				elN: [26, 14, 22, 9, 16, 28, 12, 20][i]!,
				abN: 8,
				shF: [34, 60, 96, 60, 30, 28, 40, 30][i]!,
				elF: [64, 84, 96, 88, 60, 56, 70, 60][i]!,
				abF: 20,
				kneeN: [20, 8, 22, 6, 12, 18, 8, 14][i]!,
				kneeF: [22, 10, 24, 8, 14, 20, 10, 16][i]!,
				toe: [0, 0.6, 0, 0.8, 0.3, 0, 0.7, 0.2][i]!,
				lean: 5,
				nod: -12,
				grin: 1,
				yell: [0.7, 0.9, 0.6, 1, 0.8, 0.4, 0.9, 0.5][i]!,
			}),
	},
	// THE TROPHY in both his hands (see trophyHold.ts): stood with it in
	// front of his chest; lifted up over his head, all the way, and held
	// there, pumped at the sky; brought down again; held out to the next
	// man, and taken from him.
	trophyHold: {
		kind: "loop",
		n: 4,
		fps: 0.6,
		pose: (i) =>
			pose({
				...TROPHY_AT.chest,
				lean: [2, 3, 2, 1][i]!,
				tilt: [1, 0, -1, 0][i]!,
				nod: [6, 2, 5, -2][i]!,
				grin: 1,
			}),
	},
	trophyLift: {
		kind: "act",
		n: 10,
		keys: [
			[0, pose({ ...TROPHY_AT.chest, lean: 2, grin: 1 })],
			[
				0.34,
				pose({
					...TROPHY_AT.chest,
					claspUp: -0.75,
					claspOut: 1,
					lean: 9,
					kneeN: 32,
					kneeF: 34,
					grin: 1,
				}),
			],
			[
				0.62,
				pose({ ...TROPHY_AT.high, claspUp: 1.6, claspOut: 0.8, yell: 0.8 }),
			],
			[0.8, pose({ ...TROPHY_AT.high, toe: 0.5 })],
			[1, pose({ ...TROPHY_AT.high })],
		],
	},
	// (Not up and down like clockwork: two pumps of it, held, over to one side
	// to them and to the other, and up again.)
	trophyHigh: {
		kind: "loop",
		n: 12,
		fps: 2.6,
		pose: (i) =>
			pose({
				...TROPHY_AT.high,
				claspUp: [
					2.35, 1.95, 2.4, 1.85, 2.35, 2.05, 1.85, 1.8, 1.9, 1.8, 1.85, 1.9,
				][i]!,
				claspOut: [
					0.5, 0.7, 0.45, 0.75, 0.45, 0.5, 0.6, 0.6, 0.5, 0.6, 0.6, 0.65,
				][i]!,
				kneeN: [6, 22, 6, 26, 5, 6, 10, 14, 8, 12, 9, 18][i]!,
				kneeF: [8, 24, 8, 28, 7, 10, 16, 10, 9, 8, 12, 20][i]!,
				toe: [0.5, 0, 0.6, 0, 0.7, 0.3, 0, 0, 0.2, 0, 0, 0][i]!,
				tilt: [0, 1, 0, -1, 0, 4, 10, 11, 2, -8, -11, -4][i]!,
				twist: [0, 0, 0, 0, 0, 6, 12, 10, 0, -10, -12, -5][i]!,
				yell: [1, 0.7, 1, 0.7, 1, 0.9, 0.6, 0.4, 0.8, 0.6, 0.5, 0.8][i]!,
			}),
	},
	trophyDown: {
		kind: "act",
		n: 6,
		keys: [
			[0, pose({ ...TROPHY_AT.high })],
			[0.5, pose({ ...TROPHY_AT.high, claspUp: 0.8, claspOut: 1, yell: 0.3 })],
			[1, pose({ ...TROPHY_AT.chest, lean: 2, grin: 1 })],
		],
	},
	trophyGive: {
		kind: "act",
		n: 8,
		keys: [
			[0, pose({ ...TROPHY_AT.chest, lean: 2, grin: 1 })],
			[TROPHY_PASS.in, pose({ ...TROPHY_AT.out })],
			[TROPHY_PASS.out, pose({ ...TROPHY_AT.out })],
			[
				0.86,
				pose({ ...TROPHY_AT.out, claspApart: 1.1, claspOut: 1.1, lean: 3 }),
			],
			[1, pose({ ...P.easy, grin: 1 })],
		],
	},
	trophyTake: {
		kind: "act",
		n: 8,
		keys: [
			[0, pose({ ...P.easy, grin: 1 })],
			[
				0.24,
				pose({ ...TROPHY_AT.out, claspApart: 1.15, claspOut: 1.1, lean: 3 }),
			],
			[TROPHY_PASS.in, pose({ ...TROPHY_AT.out })],
			[TROPHY_PASS.out, pose({ ...TROPHY_AT.out })],
			[1, pose({ ...TROPHY_AT.chest, lean: 2, grin: 1 })],
		],
	},
	// (Off the stand it is on, down in front of him.)
	trophyPick: {
		kind: "act",
		n: 8,
		keys: [
			[0, pose({ ...P.easy, grin: 0.6 })],
			[0.3, pose({ ...TROPHY_AT.stand, claspApart: 1.2, lean: 10 })],
			[TROPHY_PASS.in, pose({ ...TROPHY_AT.stand })],
			[TROPHY_PASS.out, pose({ ...TROPHY_AT.stand })],
			[1, pose({ ...TROPHY_AT.chest, lean: 2, grin: 1 })],
		],
	},
	// The dance team's routine at a timeout, eight counts: down on the beat,
	// an arm up and the other on the hip, out wide, up in a V, crossed in
	// front, the other arm up, punched out in front, and both up high - the
	// hips swinging from side to side with it.
	dance: {
		kind: "loop",
		n: 8,
		fps: 4,
		pose: (i) => DANCE[i % DANCE.length]!,
	},

	...LINE_HELD,
	follow: LINE_HELD.follow0,
	// A slap of the hands with a teammate.
	highFive: {
		kind: "act",
		n: 5,
		keys: [
			[0, P.ready],
			[0.4, pose({ shN: 148, elN: 22, abN: 18, wrN: 20, lean: -4, shake: 1 })],
			[0.6, pose({ shN: 140, elN: 30, abN: 18, wrN: 10, lean: -3, shake: 1 })],
			[1, P.ready],
		],
	},
	// Up and out to a man a step away, palm to palm up over their heads -
	// the bench greeting a man coming off.
	reachFive: {
		kind: "act",
		n: 5,
		keys: [
			[0, P.easy],
			[
				0.4,
				{ ...P.easy, shN: 138, elN: 10, abN: 0, wrN: 30, lean: 0, shake: 1 },
			],
			[
				0.6,
				{ ...P.easy, shN: 134, elN: 14, abN: 0, wrN: 20, lean: 0, shake: 1 },
			],
			[1, P.easy],
		],
	},
	// A low five: the hand swung down and out in front of him to meet the
	// other man's, palm to palm at the hip, leaning into it a little - and
	// through.
	lowFive: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.ready],
			[
				0.3,
				pose({
					shN: 30,
					elN: 34,
					abN: -4,
					wrN: 10,
					kneeN: 14,
					kneeF: 12,
					lean: 6,
					shake: 0.4,
				}),
			],
			// Palm to palm, out in front of him at his hip, across his body to
			// meet the other man's.
			[
				0.5,
				pose({
					shN: 56,
					elN: 8,
					abN: -20,
					wrN: -14,
					kneeN: 16,
					kneeF: 14,
					lean: 9,
					shake: 1,
				}),
			],
			[
				0.68,
				pose({
					shN: 70,
					elN: 14,
					abN: -26,
					wrN: -4,
					kneeN: 12,
					kneeF: 10,
					lean: 6,
					shake: 0.7,
				}),
			],
			[1, P.ready],
		],
	},
	// ---- the officials ----
	// (Each only his arms and how he holds himself over them: his legs are
	// his own steps', and he is eased into it from however he was and out of
	// it to whatever comes next - see officials.ts.)
	//
	// A foul: a fist straight up, the clock stopped.
	signalUp: {
		kind: "act",
		n: 4,
		keys: [
			[0, pose({ shN: 172, elN: 10, abN: 9, shF: -4, elF: 20, lean: -1 })],
			[0.3, pose({ shN: 178, elN: 2, abN: 8, shF: -4, elF: 18, lean: -2 })],
			[1, pose({ shN: 176, elN: 4, abN: 8, shF: -5, elF: 20, lean: -2 })],
		],
	},
	// Anything else that stops it - out of bounds, a violation, a timeout -
	// his hand open, the palm to them.
	signalStop: {
		kind: "act",
		n: 4,
		keys: [
			[0, pose({ shN: 166, elN: 12, abN: 12, shF: -4, elF: 20, lean: -1 })],
			[0.3, pose({ shN: 172, elN: 4, abN: 11, shF: -4, elF: 18, lean: -1 })],
			[1, pose({ shN: 170, elN: 6, abN: 11, shF: -5, elF: 20, lean: -1 })],
		],
	},
	// The clock on: his arm up, and chopped down to his side.
	signalChop: {
		kind: "act",
		n: 8,
		keys: [
			[0, pose({ shN: 168, elN: 8, abN: 12, shF: -5, elF: 20 })],
			[0.52, pose({ shN: 170, elN: 6, abN: 11, shF: -5, elF: 20 })],
			[0.68, pose({ shN: 96, elN: 10, abN: 12, shF: -5, elF: 20, lean: 2 })],
			[0.8, pose({ shN: 22, elN: 8, abN: 14, shF: -5, elF: 20, lean: 3 })],
			[1, pose({ shN: -4, elN: 16, abN: 10, shF: -5, elF: 20, lean: 1 })],
		],
	},
	// A three in the air: one arm up, three fingers.
	signalTry: {
		kind: "act",
		n: 4,
		keys: [
			[0, pose({ shN: 164, elN: 14, abN: 14, shF: -5, elF: 20 })],
			[0.25, pose({ shN: 172, elN: 6, abN: 12, shF: -5, elF: 18 })],
			[1, pose({ shN: 170, elN: 8, abN: 12, shF: -5, elF: 20 })],
		],
	},
	// How many at the line: one, two or three fingers, up in front of his
	// shoulder.
	signalOne: SHOTS_UP,
	signalTwo: SHOTS_UP,
	signalThree: SHOTS_UP,
	// Good, and one: his arm up, and swung down from the shoulder - it
	// counts.
	signalCount: {
		kind: "act",
		n: 7,
		keys: [
			[0, pose({ shN: 150, elN: 50, abN: 14, shF: -4, elF: 24 })],
			[0.35, pose({ shN: 158, elN: 40, abN: 12, shF: -4, elF: 24, lean: -2 })],
			[0.62, pose({ shN: 62, elN: 18, abN: -8, shF: -6, elF: 24, lean: 7 })],
			[1, pose({ shN: 50, elN: 20, abN: -10, shF: -6, elF: 24, lean: 6 })],
		],
	},
	// The shot clock gone: his fingers tapping the top of his head.
	signalShot: {
		kind: "act",
		n: 9,
		keys: [
			[0, pose({ onHeadN: 1, shF: -4, elF: 20 })],
			[0.25, pose({ onHeadN: 1, shF: -4, elF: 20 })],
			[0.4, pose({ onHeadN: 0.72, shN: 128, elN: 100, abN: 40, elF: 20 })],
			[0.55, pose({ onHeadN: 1, shF: -4, elF: 20 })],
			[0.7, pose({ onHeadN: 0.72, shN: 128, elN: 100, abN: 40, elF: 20 })],
			[0.85, pose({ onHeadN: 1, shF: -4, elF: 20 })],
			[1, pose({ onHeadN: 1, shF: -4, elF: 20 })],
		],
	},
	// What the foul was, after the fist: a hand chopped down on his other
	// wrist, twice - a hit on the arm, a reach in on the ball;
	signalHit: {
		kind: "act",
		n: 8,
		keys: [
			[0, pose({ shN: 104, elN: 84, abN: -8, shF: 58, elF: 84, abF: -8 })],
			[0.24, pose({ shN: 64, elN: 56, abN: -22, shF: 58, elF: 84, abF: -8 })],
			[0.46, pose({ shN: 102, elN: 80, abN: -10, shF: 58, elF: 84, abF: -8 })],
			[0.68, pose({ shN: 64, elN: 56, abN: -22, shF: 58, elF: 84, abF: -8 })],
			[1, pose({ shN: 64, elN: 58, abN: -22, shF: 57, elF: 82, abF: -8 })],
		],
	},
	// a hand round his other wrist, held - holding;
	signalHold: {
		kind: "act",
		n: 4,
		keys: [
			[0, pose({ shN: 50, elN: 72, abN: -26, shF: 52, elF: 60, abF: -6 })],
			[0.5, pose({ shN: 56, elN: 74, abN: -26, shF: 58, elF: 58, abF: -6 })],
			[1, pose({ shN: 50, elN: 74, abN: -26, shF: 54, elF: 58, abF: -6 })],
		],
	},
	// both hands on his hips - blocking;
	signalBlock: {
		kind: "act",
		n: 4,
		keys: [
			[0, HANDS_ON_HIPS],
			[0.4, HANDS_ON_HIPS],
			[1, HANDS_ON_HIPS],
		],
	},
	// both hands pushed out from his chest - pushing;
	signalPush: {
		kind: "act",
		n: 6,
		keys: [
			[0, pose({ shN: 46, elN: 118, shF: 46, elF: 118 })],
			[0.35, pose({ shN: 84, elN: 8, shF: 84, elF: 8, lean: 4 })],
			[0.6, pose({ shN: 50, elN: 112, shF: 50, elF: 112, lean: 1 })],
			[0.85, pose({ shN: 82, elN: 10, shF: 82, elF: 10, lean: 4 })],
			[1, pose({ shN: 78, elN: 18, shF: 78, elF: 18, lean: 3 })],
		],
	},
	// a fist punched out - the charge, the offensive foul.
	signalCharge: {
		kind: "act",
		n: 6,
		keys: [
			[0, pose({ shN: 58, elN: 126, abN: 6, shF: -2, elF: 24 })],
			[0.2, pose({ shN: 62, elN: 128, abN: 6, shF: -2, elF: 24 })],
			[0.42, pose({ shN: 88, elN: 6, abN: 6, shF: -8, elF: 26, lean: 5 })],
			[1, pose({ shN: 86, elN: 8, abN: 6, shF: -6, elF: 26, lean: 3 })],
		],
	},
	// An arm straight out to his right: the way the ball goes, the way the
	// play is headed.
	signalSide: {
		kind: "act",
		n: 5,
		keys: [
			[0, pose({ shN: 88, elN: 16, abN: 78, shF: -4, elF: 22 })],
			[0.25, pose({ shN: 92, elN: 0, abN: 86, shF: -4, elF: 22 })],
			[1, pose({ shN: 91, elN: 3, abN: 84, shF: -5, elF: 22 })],
		],
	},
	// LOOKED AT AGAIN (see reviews.ts): a finger up over his head, going
	// round - the officials to their monitor, or a coach asking them to.
	signalReview: {
		kind: "loop",
		n: 8,
		fps: 11,
		pose: (i) => {
			const a = (i / 8) * Math.PI * 2;
			return pose({
				shN: 150 + 7 * Math.cos(a),
				elN: 44 - 9 * Math.cos(a),
				abN: 14 + 9 * Math.sin(a),
				wrN: 6 * Math.sin(a),
				shF: -4,
				elF: 22,
				lean: -1,
			});
		},
	},
	// Bent over the scorer's table at the monitor, both hands on it, watching.
	atMonitor: {
		kind: "loop",
		n: 4,
		fps: 0.6,
		pose: (i) =>
			pose({
				shN: 22,
				elN: 22,
				abN: 11,
				wrN: 42,
				shF: 20,
				elF: 25,
				abF: 13,
				wrF: 42,
				lean: 32 + [0, 1, 1.5, 0.5][i]!,
				nod: [2, 4, 0, 3][i]!,
				tilt: [-1.5, 0, 1.5, 0][i]!,
				hipN: 4,
				kneeN: 8,
				hipF: 6,
				kneeF: 12,
			}),
	},
	// The other, a hand down on the table, his right on his hip - and out at
	// the screen now and then: there, that's off him.
	showsMonitor: {
		kind: "loop",
		n: 8,
		fps: 1.5,
		pose: (i) => {
			const out = [0, 0, 0.15, 1, 1, 0.85, 0.1, 0][i]!;
			return pose({
				shN: 8 + 40 * out,
				elN: 50 - 30 * out,
				abN: 26 - 16 * out,
				wrN: 10 * out,
				onHipN: Math.max(0, 1 - out * 1.6),
				shF: 26,
				elF: 14,
				abF: 12,
				wrF: 40,
				lean: 27 + 3 * out,
				nod: [3, 5, 4, 1, 2, 1, 3, 5][i]!,
				tilt: 2,
				hipN: 4,
				kneeN: 10,
				hipF: 4,
				kneeF: 8,
			});
		},
	},
	// What they came to, told to the building: stood square, his arms down
	// at his sides, a hand going a little with the words.
	announce: {
		kind: "loop",
		n: 8,
		fps: 1.6,
		pose: (i) =>
			pose({
				shN: [2, 14, 22, 12, 4, 0, 8, 3][i]!,
				elN: [22, 52, 66, 46, 26, 20, 38, 24][i]!,
				abN: [7, 9, 10, 9, 7, 7, 8, 7][i]!,
				wrN: [0, 10, 16, 8, 2, 0, 6, 0][i]!,
				shF: -2,
				elF: 20,
				abF: 7,
				lean: 0,
				nod: [0, 3, 1, -1, 2, 0, 3, 1][i]!,
			}),
	},
	// A word with a man about it: his hands low and open; then what he saw,
	// the edge of one hand down on his other forearm, twice, looking down at
	// it; and open again.
	explain: {
		kind: "loop",
		n: 10,
		fps: 2.6,
		pose: (i) =>
			pose({
				shN: [20, 28, 34, 58, 46, 58, 46, 40, 26, 18][i]!,
				elN: [62, 70, 78, 92, 72, 92, 72, 74, 66, 56][i]!,
				abN: [10, 14, 8, -14, -20, -14, -20, -6, 12, 12][i]!,
				wrN: [20, 28, 14, 0, -4, 0, -4, 6, 24, 20][i]!,
				shF: [14, 18, 30, 42, 42, 42, 42, 34, 18, 12][i]!,
				elF: [48, 58, 74, 84, 84, 84, 84, 76, 56, 44][i]!,
				abF: [10, 13, 4, -8, -8, -8, -8, -2, 13, 11][i]!,
				wrF: [18, 24, 10, 0, 0, 0, 0, 6, 22, 16][i]!,
				lean: [2, 2, 4, 6, 6, 6, 6, 4, 2, 2][i]!,
				nod: [0, 2, 6, 12, 12, 12, 12, 5, 1, 0][i]!,
			}),
	},
	// Enough: his palms down in front of him, pressed toward the floor.
	calm: {
		kind: "loop",
		n: 4,
		fps: 3,
		pose: (i) =>
			pose({
				shN: [38, 30, 36, 31][i]!,
				elN: [62, 48, 60, 50][i]!,
				abN: 12,
				wrN: [34, 26, 32, 27][i]!,
				shF: [36, 29, 35, 30][i]!,
				elF: [60, 48, 58, 50][i]!,
				abF: 12,
				wrF: [34, 26, 32, 27][i]!,
				lean: 1,
				nod: [0, 3, 1, 2][i]!,
			}),
	},
	// A man's side of it: his hands out low, his palms up; a hand to his own
	// arm, where he says he never touched him; and out again.
	plead: {
		kind: "loop",
		n: 8,
		fps: 3,
		pose: (i) =>
			pose({
				shN: [22, 34, 40, 30, 44, 38, 26, 18][i]!,
				elN: [58, 62, 54, 72, 96, 92, 64, 50][i]!,
				abN: [18, 24, 28, 14, -14, -12, 16, 16][i]!,
				wrN: [30, 38, 42, 26, 4, 6, 30, 24][i]!,
				shF: [16, 28, 36, 26, 30, 28, 18, 10][i]!,
				elF: [46, 58, 52, 64, 78, 76, 48, 36][i]!,
				abF: [16, 22, 28, 14, 2, 2, 14, 14][i]!,
				wrF: [24, 34, 42, 24, 8, 8, 24, 18][i]!,
				lean: [2, 3, 0, 4, 6, 5, 3, 2][i]!,
				nod: [0, -3, -4, 2, 5, 4, 0, -1][i]!,
				tilt: [0, 2, 0, -2, 0, 1, 0, 0][i]!,
				hipN: 2,
				kneeN: 6,
				hipF: 5,
				kneeF: 10,
				wide: 0.2,
			}),
	},
	// Both hands up on top of his head, the elbows out: he can't believe
	// it.
	headHands: {
		kind: "act",
		n: 5,
		keys: [
			[0, P.ready],
			[0.25, pose({ onHeadN: 1, onHeadF: 1, lean: -6 })],
			[0.8, pose({ onHeadN: 1, onHeadF: 1, lean: -4 })],
			[1, P.ready],
		],
	},
	// His own ways of rueing one (see ownWay): a hand on his head, the
	// other on his hip...
	headHip: {
		kind: "act",
		n: 5,
		keys: [
			[0, P.ready],
			[0.25, pose({ onHeadN: 1, onHipF: 1, lean: -4, tilt: 3 })],
			[0.8, pose({ onHeadN: 1, onHipF: 1, lean: -3, tilt: 2 })],
			[1, P.ready],
		],
	},
	// ...or bent over, his hands on his knees.
	headDown: {
		kind: "act",
		n: 5,
		keys: [
			[0, P.ready],
			[
				0.3,
				pose({
					hipN: 30,
					kneeN: 40,
					hipF: 32,
					kneeF: 42,
					lean: 34,
					wide: 0.4,
					onKneeN: 1,
					onKneeF: 1,
				}),
			],
			[
				0.8,
				pose({
					hipN: 30,
					kneeN: 40,
					hipF: 32,
					kneeF: 42,
					lean: 32,
					wide: 0.4,
					onKneeN: 1,
					onKneeF: 1,
				}),
			],
			[1, P.ready],
		],
	},
	// TIME OUT: his hands in a T up in front of his face - the one flat
	// across the fingertips of the other, stood up (see shapedArm) - held
	// there at the official till he sees it.
	timeoutT: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.ready],
			[0.22, pose({ teeN: 1, teeF: 1, lean: -2 })],
			[0.82, pose({ teeN: 1, teeF: 1, lean: -3 })],
			[1, P.ready],
		],
	},
	// The goggles: a ring of finger and thumb up round each eye, elbows out -
	// he saw that one all the way in.
	goggles: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.ready],
			[
				0.2,
				pose({
					shN: 120,
					elN: 45,
					abN: -18,
					wrN: 24,
					shF: 120,
					elF: 45,
					abF: -18,
					wrF: 24,
					lean: -4,
				}),
			],
			[
				0.82,
				pose({
					shN: 118,
					elN: 48,
					abN: -16,
					wrN: 20,
					shF: 118,
					elF: 48,
					abF: -16,
					wrF: 20,
					lean: -6,
				}),
			],
			[1, P.ready],
		],
	},
	// Shushing them: a finger up to his lips.
	shush: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.ready],
			[
				0.22,
				pose({
					hipN: 0,
					kneeN: 8,
					hipF: 4,
					kneeF: 10,
					shN: 105,
					elN: 95,
					abN: -25,
					shF: 10,
					elF: 22,
					abF: 14,
					twist: 4,
					lean: -3,
				}),
			],
			[
				0.82,
				pose({
					hipN: 0,
					kneeN: 8,
					hipF: 4,
					kneeF: 10,
					shN: 105,
					elN: 95,
					abN: -25,
					shF: 10,
					elF: 22,
					abF: 14,
					twist: 4,
					lean: -5,
				}),
			],
			[1, P.ready],
		],
	},
	// Ice in his veins: his left forearm held out, and two fingers of his
	// right tapped on the inside of its wrist.
	iceVeins: {
		kind: "act",
		n: 9,
		keys: [
			[0, P.ready],
			[
				0.16,
				pose({
					hipN: 0,
					kneeN: 8,
					hipF: 4,
					kneeF: 10,
					shN: 66,
					elN: 82,
					abN: -40,
					shF: 55,
					elF: 85,
					abF: -10,
					wrF: 20,
					lean: -2,
				}),
			],
			[
				0.28,
				pose({
					hipN: 0,
					kneeN: 8,
					hipF: 4,
					kneeF: 10,
					shN: 60,
					elN: 65,
					abN: -40,
					shF: 55,
					elF: 85,
					abF: -10,
					wrF: 20,
					lean: -2,
				}),
			],
			[
				0.4,
				pose({
					hipN: 0,
					kneeN: 8,
					hipF: 4,
					kneeF: 10,
					shN: 66,
					elN: 82,
					abN: -40,
					shF: 55,
					elF: 85,
					abF: -10,
					wrF: 20,
					lean: -2,
				}),
			],
			[
				0.52,
				pose({
					hipN: 0,
					kneeN: 8,
					hipF: 4,
					kneeF: 10,
					shN: 60,
					elN: 65,
					abN: -40,
					shF: 55,
					elF: 85,
					abF: -10,
					wrF: 20,
					lean: -2,
				}),
			],
			[
				0.64,
				pose({
					hipN: 0,
					kneeN: 8,
					hipF: 4,
					kneeF: 10,
					shN: 66,
					elN: 82,
					abN: -40,
					shF: 55,
					elF: 85,
					abF: -10,
					wrF: 20,
					lean: -2,
				}),
			],
			[
				0.76,
				pose({
					hipN: 0,
					kneeN: 8,
					hipF: 4,
					kneeF: 10,
					shN: 60,
					elN: 65,
					abN: -40,
					shF: 55,
					elF: 85,
					abF: -10,
					wrF: 20,
					lean: -3,
				}),
			],
			[
				0.9,
				pose({
					hipN: 0,
					kneeN: 8,
					hipF: 4,
					kneeF: 10,
					shN: 60,
					elN: 65,
					abN: -40,
					shF: 55,
					elF: 85,
					abF: -10,
					wrF: 20,
					lean: -3,
				}),
			],
			[1, P.ready],
		],
	},
	// Too small: a hand out at his side, palm down at about a small man's
	// head, patted down - again, and again.
	tooSmall: {
		kind: "act",
		n: 9,
		keys: [
			[0, P.ready],
			[
				0.16,
				pose({
					hipN: 0,
					kneeN: 8,
					hipF: 4,
					kneeF: 10,
					shN: 38,
					elN: 24,
					abN: 36,
					wrN: -24,
					shF: 10,
					elF: 22,
					abF: 14,
					twist: 8,
					lean: 2,
				}),
			],
			[
				0.3,
				pose({
					hipN: 0,
					kneeN: 8,
					hipF: 4,
					kneeF: 10,
					shN: 24,
					elN: 26,
					abN: 34,
					wrN: -30,
					shF: 10,
					elF: 22,
					abF: 14,
					twist: 8,
					lean: 3,
				}),
			],
			[
				0.44,
				pose({
					hipN: 0,
					kneeN: 8,
					hipF: 4,
					kneeF: 10,
					shN: 38,
					elN: 24,
					abN: 36,
					wrN: -24,
					shF: 10,
					elF: 22,
					abF: 14,
					twist: 8,
					lean: 2,
				}),
			],
			[
				0.58,
				pose({
					hipN: 0,
					kneeN: 8,
					hipF: 4,
					kneeF: 10,
					shN: 24,
					elN: 26,
					abN: 34,
					wrN: -30,
					shF: 10,
					elF: 22,
					abF: 14,
					twist: 8,
					lean: 3,
				}),
			],
			[
				0.72,
				pose({
					hipN: 0,
					kneeN: 8,
					hipF: 4,
					kneeF: 10,
					shN: 38,
					elN: 24,
					abN: 36,
					wrN: -24,
					shF: 10,
					elF: 22,
					abF: 14,
					twist: 8,
					lean: 2,
				}),
			],
			[
				0.86,
				pose({
					hipN: 0,
					kneeN: 8,
					hipF: 4,
					kneeF: 10,
					shN: 24,
					elN: 26,
					abN: 34,
					wrN: -30,
					shF: 10,
					elF: 22,
					abF: 14,
					twist: 8,
					lean: 3,
				}),
			],
			[1, P.ready],
		],
	},
	// Raising the roof: both hands up over his head, palms to the sky,
	// pushed up - over and over.
	raiseRoof: {
		kind: "act",
		n: 9,
		keys: [
			[0, P.ready],
			[
				0.14,
				pose({
					hipN: 0,
					kneeN: 8,
					hipF: 4,
					kneeF: 10,
					shN: 128,
					elN: 92,
					abN: 34,
					wrN: 64,
					shF: 128,
					elF: 92,
					abF: 34,
					wrF: 64,
					lean: -3,
				}),
			],
			[
				0.28,
				pose({
					hipN: 0,
					kneeN: 8,
					hipF: 4,
					kneeF: 10,
					shN: 162,
					elN: 26,
					abN: 30,
					wrN: 56,
					shF: 162,
					elF: 26,
					abF: 30,
					wrF: 56,
					lean: -5,
				}),
			],
			[
				0.42,
				pose({
					hipN: 0,
					kneeN: 8,
					hipF: 4,
					kneeF: 10,
					shN: 128,
					elN: 92,
					abN: 34,
					wrN: 64,
					shF: 128,
					elF: 92,
					abF: 34,
					wrF: 64,
					lean: -3,
				}),
			],
			[
				0.56,
				pose({
					hipN: 0,
					kneeN: 8,
					hipF: 4,
					kneeF: 10,
					shN: 162,
					elN: 26,
					abN: 30,
					wrN: 56,
					shF: 162,
					elF: 26,
					abF: 30,
					wrF: 56,
					lean: -5,
				}),
			],
			[
				0.7,
				pose({
					hipN: 0,
					kneeN: 8,
					hipF: 4,
					kneeF: 10,
					shN: 128,
					elN: 92,
					abN: 34,
					wrN: 64,
					shF: 128,
					elF: 92,
					abF: 34,
					wrF: 64,
					lean: -3,
				}),
			],
			[
				0.84,
				pose({
					hipN: 0,
					kneeN: 8,
					hipF: 4,
					kneeF: 10,
					shN: 162,
					elN: 26,
					abN: 30,
					wrN: 56,
					shF: 162,
					elF: 26,
					abF: 30,
					wrF: 56,
					lean: -5,
				}),
			],
			[1, P.ready],
		],
	},
	// His jersey: two fistfuls of the front of it, pulled out for them to
	// see.
	jerseyTug: {
		kind: "act",
		n: 8,
		keys: [
			[0, P.ready],
			[
				0.2,
				pose({
					hipN: 0,
					kneeN: 8,
					hipF: 4,
					kneeF: 10,
					shN: 9,
					elN: 148,
					abN: -14,
					shF: 9,
					elF: 148,
					abF: -14,
					lean: -3,
				}),
			],
			[
				0.36,
				pose({
					hipN: 0,
					kneeN: 8,
					hipF: 4,
					kneeF: 10,
					shN: 18,
					elN: 133,
					abN: -14,
					shF: 18,
					elF: 133,
					abF: -14,
					lean: -6,
				}),
			],
			[
				0.52,
				pose({
					hipN: 0,
					kneeN: 8,
					hipF: 4,
					kneeF: 10,
					shN: 9,
					elN: 148,
					abN: -14,
					shF: 9,
					elF: 148,
					abF: -14,
					lean: -4,
				}),
			],
			[
				0.68,
				pose({
					hipN: 0,
					kneeN: 8,
					hipF: 4,
					kneeF: 10,
					shN: 18,
					elN: 133,
					abN: -14,
					shF: 18,
					elF: 133,
					abF: -14,
					lean: -7,
				}),
			],
			[
				0.84,
				pose({
					hipN: 0,
					kneeN: 8,
					hipF: 4,
					kneeF: 10,
					shN: 18,
					elN: 133,
					abN: -14,
					shF: 18,
					elF: 133,
					abF: -14,
					lean: -6,
				}),
			],
			[1, P.ready],
		],
	},
	// Night night: both palms together by his cheek, his head laid on them.
	nightNight: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.ready],
			[
				0.25,
				pose({
					hipN: 0,
					kneeN: 8,
					hipF: 4,
					kneeF: 10,
					shN: 116,
					elN: 93,
					abN: -6,
					shF: 128,
					elF: 71,
					abF: -74,
					twist: -21,
					tilt: -5,
					lean: -3,
				}),
			],
			[
				0.8,
				pose({
					hipN: 0,
					kneeN: 8,
					hipF: 4,
					kneeF: 10,
					shN: 116,
					elN: 93,
					abN: -6,
					shF: 128,
					elF: 71,
					abF: -74,
					twist: -21,
					tilt: -5,
					lean: -4,
				}),
			],
			[1, P.ready],
		],
	},
	// A shimmy: arms out low, his shoulders shaken side to side.
	shimmy: {
		kind: "act",
		n: 8,
		keys: [
			[0, P.ready],
			[
				0.14,
				pose({
					shN: 42,
					elN: 86,
					abN: 54,
					shF: 42,
					elF: 86,
					abF: 54,
					lean: -2,
					twist: 0,
				}),
			],
			[
				0.26,
				pose({
					shN: 44,
					elN: 88,
					abN: 56,
					shF: 40,
					elF: 84,
					abF: 52,
					lean: -3,
					twist: 24,
				}),
			],
			[
				0.38,
				pose({
					shN: 40,
					elN: 84,
					abN: 52,
					shF: 44,
					elF: 88,
					abF: 56,
					lean: -3,
					twist: -24,
				}),
			],
			[
				0.5,
				pose({
					shN: 44,
					elN: 88,
					abN: 56,
					shF: 40,
					elF: 84,
					abF: 52,
					lean: -3,
					twist: 24,
				}),
			],
			[
				0.62,
				pose({
					shN: 40,
					elN: 84,
					abN: 52,
					shF: 44,
					elF: 88,
					abF: 56,
					lean: -3,
					twist: -24,
				}),
			],
			[
				0.74,
				pose({
					shN: 44,
					elN: 88,
					abN: 56,
					shF: 40,
					elF: 84,
					abF: 52,
					lean: -2,
					twist: 16,
				}),
			],
			[
				0.86,
				pose({
					shN: 42,
					elN: 86,
					abN: 54,
					shF: 42,
					elF: 86,
					abF: 54,
					lean: -1,
					twist: 0,
				}),
			],
			[1, P.ready],
		],
	},
	// Three-point field goal: both arms up - thrown up, the elbows bent on
	// the way, not swung up stiff in a blink.
	threeUp: {
		kind: "act",
		n: 5,
		keys: [
			[0, P.ready],
			[
				0.12,
				pose({
					shN: 84,
					elN: 70,
					abN: 22,
					shF: 84,
					elF: 70,
					abF: 22,
					lean: -1,
				}),
			],
			[
				0.3,
				pose({
					shN: 176,
					elN: 0,
					abN: 12,
					shF: 176,
					elF: 0,
					abF: 12,
					lean: -3,
				}),
			],
			[
				0.85,
				pose({
					shN: 174,
					elN: 4,
					abN: 14,
					shF: 174,
					elF: 4,
					abF: 14,
					lean: -3,
				}),
			],
			[1, P.ready],
		],
	},
	// No basket - let go after the horn: both arms out straight in front of
	// him, swept out wide and back across each other, over and over.
	waveOff: {
		kind: "loop",
		n: 6,
		fps: 10,
		pose: (i) => {
			const w = (1 - Math.cos((i / 6) * Math.PI * 2)) / 2;
			return pose({
				shN: 84 - 8 * w,
				elN: 6 + 10 * w,
				abN: 74 - 104 * w,
				shF: 72 - 8 * w,
				elF: 6 + 10 * w,
				abF: 74 - 104 * w,
				kneeN: 12,
				kneeF: 12,
				lean: 4,
			});
		},
	},
	// Come on in: a man waiting at the table to come on waved on - an arm
	// out to him low, palm up, the hand brought in toward himself, twice.
	beckon: {
		kind: "act",
		n: 8,
		keys: [
			[0, pose({ shN: 60, elN: 24, abN: 34, wrN: -20, shF: -5, elF: 20 })],
			[0.2, pose({ shN: 66, elN: 18, abN: 34, wrN: -20, shF: -5, elF: 20 })],
			[0.42, pose({ shN: 74, elN: 92, abN: 28, wrN: 10, shF: -5, elF: 20 })],
			[0.62, pose({ shN: 66, elN: 22, abN: 34, wrN: -20, shF: -5, elF: 20 })],
			[0.84, pose({ shN: 74, elN: 92, abN: 28, wrN: 10, shF: -5, elF: 20 })],
			[1, pose({ shN: 68, elN: 80, abN: 26, wrN: 6, shF: -5, elF: 20 })],
		],
	},
	// Reporting a foul to the table: who - his hands up in front of his
	// chest, fingers out, one and then the other - and what, a hand chopped
	// at his other wrist.
	report: {
		kind: "act",
		n: 9,
		keys: [
			[0, pose({ shN: 108, elN: 78, abN: 8, shF: 6, elF: 30 })],
			[0.12, pose({ shN: 114, elN: 72, abN: 8, shF: 6, elF: 30 })],
			[0.32, pose({ shN: 113, elN: 73, abN: 8, shF: 8, elF: 32 })],
			[0.42, pose({ shN: 40, elN: 60, abN: 6, shF: 112, elF: 74, abF: 8 })],
			[0.6, pose({ shN: 24, elN: 40, abN: 6, shF: 113, elF: 73, abF: 8 })],
			[0.7, pose({ shN: 104, elN: 82, abN: -8, shF: 58, elF: 84, abF: -8 })],
			[0.79, pose({ shN: 64, elN: 56, abN: -22, shF: 58, elF: 84, abF: -8 })],
			[0.88, pose({ shN: 100, elN: 80, abN: -8, shF: 58, elF: 84, abF: -8 })],
			[1, pose({ shN: 64, elN: 58, abN: -22, shF: 57, elF: 82, abF: -8 })],
		],
	},
	// Traveling: the fists rolling over each other in front of him.
	travel: {
		kind: "loop",
		n: 4,
		fps: 5,
		pose: (i) => {
			const a = (i / 4) * Math.PI * 2;
			return pose({
				shN: 62 + 14 * Math.sin(a),
				elN: 84 - 18 * Math.cos(a),
				abN: 2,
				shF: 62 - 14 * Math.sin(a),
				elF: 84 + 18 * Math.cos(a),
				abF: 2,
				lean: 4,
			});
		},
	},
	// THE JUMP BALL, thrown up as NBA officials do (on film):
	// lifted from in front of him in both hands to just over his forehead,
	// between the two men, and held there dead still for more than half a
	// second, his eyes on it; a little give in his arms and his knees, and up
	// - one hand under it pushing it straight up to the end of his arm, the
	// other coming off the side of it. That arm up after it a moment, his hand
	// open, then both down in front of him as he sinks out of the way of
	// theirs. (In seconds, it leaving his hand 1.3 in: see officials.ts
	// TOSS_WIND.)
	toss: {
		kind: "act",
		n: 14,
		keys: (
			[
				[0, { shN: 26, elN: 92, abN: 6, shF: 26, elF: 92, abF: 6 }],
				[
					0.18,
					{
						...TOSS_UP,
						shN: 36,
						elN: 104,
						abN: -12,
						wrN: 30,
						shF: 36,
						elF: 104,
						abF: 2,
						nod: 0,
					},
				],
				[
					0.36,
					{
						...TOSS_UP,
						shN: 74,
						elN: 114,
						abN: -24,
						wrN: 56,
						shF: 72,
						elF: 108,
						nod: -6,
					},
				],
				[0.52, { ...TOSS_UP, shN: 106, elN: 90, shF: 103, elF: 88 }],
				[0.64, TOSS_UP],
				[1.04, { ...TOSS_UP, shN: 113 }],
				[
					1.16,
					{
						...TOSS_UP,
						shN: 106,
						elN: 91,
						shF: 102,
						elF: 90,
						kneeN: 24,
						kneeF: 24,
						hipN: 13,
						hipF: 13,
					},
				],
				[
					1.25,
					{
						...TOSS_UP,
						shN: 140,
						elN: 46,
						abN: -24,
						shF: 118,
						elF: 72,
						free: 0.5,
						kneeN: 8,
						kneeF: 8,
					},
				],
				[
					1.3,
					{
						...TOSS_UP,
						shN: 163,
						elN: 14,
						abN: -27,
						shF: 114,
						elF: 78,
						abF: 8,
						free: 1,
						nod: -20,
						kneeN: 2,
						kneeF: 2,
					},
				],
				[
					1.42,
					{
						...TOSS_UP,
						shN: 170,
						elN: 6,
						abN: -24,
						wrN: 54,
						shF: 88,
						elF: 96,
						abF: 14,
						free: 1,
						nod: -22,
						kneeN: 2,
						kneeF: 2,
					},
				],
				[
					1.62,
					{
						...TOSS_UP,
						shN: 146,
						elN: 46,
						abN: -12,
						wrN: 46,
						shF: 48,
						elF: 98,
						abF: 12,
						free: 1,
						nod: -18,
						lean: 4,
						kneeN: 16,
						kneeF: 16,
						hipN: 10,
						hipF: 10,
					},
				],
				[
					1.88,
					{
						shN: 66,
						elN: 94,
						abN: 4,
						wrN: 16,
						shF: 24,
						elF: 70,
						abF: 9,
						free: 1,
						nod: -12,
						lean: 9,
						kneeN: 28,
						kneeF: 28,
						hipN: 18,
						hipF: 18,
					},
				],
				[
					2.15,
					{
						shN: 14,
						elN: 40,
						abN: 6,
						shF: 10,
						elF: 34,
						abF: 6,
						free: 1,
						nod: -8,
						lean: 6,
						kneeN: 18,
						kneeF: 18,
						hipN: 11,
						hipF: 11,
					},
				],
			] as const
		).map(([at, q]): [number, Pose] => [at / 2.15, pose(q)]),
	},

	// Stood with his hands behind him, one holding the other's wrist.
	handsBack: {
		kind: "loop",
		n: 2,
		fps: 0.4,
		pose: (i) =>
			pose({
				shN: -34,
				elN: 48,
				abN: -13,
				shF: -36,
				elF: 50,
				abF: -13,
				lean: i,
			}),
	},

	// ---- the coaches ----
	// Arms folded, watching.
	crossed: {
		kind: "loop",
		n: 2,
		fps: 0.5,
		pose: (i) =>
			pose({
				shN: 26,
				elN: 116,
				abN: -14,
				shF: 30,
				elF: 112,
				abF: -14,
				foldN: 1,
				foldF: 1,
				lean: 1 + i,
				kneeN: 8,
				kneeF: 10,
			}),
	},
	clap: {
		kind: "loop",
		n: 2,
		fps: 4,
		pose: (i) =>
			pose({
				shN: 64,
				elN: 58,
				abN: i ? 16 : -12,
				shF: 64,
				elF: 58,
				abF: i ? 16 : -12,
				lean: 2,
			}),
	},
	// Hands on his hips, head down: scored on, a call gone against him, the
	// game lost - blowing, his chest heaving with it, and his weight over
	// onto the one leg and then the other.
	// Stretching it out while it is dead: both arms up over his head, over
	// to one side, the other, and down.
	stretch: {
		kind: "loop",
		n: 4,
		fps: 0.9,
		pose: (i) =>
			pose(
				[
					{ shN: 168, elN: 14, shF: 168, elF: 14, abN: 6, abF: 6, lean: -3 },
					{
						shN: 172,
						elN: 10,
						shF: 160,
						elF: 22,
						abN: 4,
						abF: 8,
						lean: -2,
						tilt: 12,
					},
					{ shN: 168, elN: 14, shF: 168, elF: 14, abN: 6, abF: 6, lean: -3 },
					{
						shN: 160,
						elN: 22,
						shF: 172,
						elF: 10,
						abN: 8,
						abF: 4,
						lean: -2,
						tilt: -12,
					},
				][i]!,
			),
	},
	// Shaking his arms loose, hanging at his sides.
	shakeOut: {
		kind: "loop",
		n: 4,
		fps: 3,
		pose: (i) =>
			pose({
				shN: [4, 12, 2, 10][i]!,
				elN: [12, 24, 8, 20][i]!,
				abN: [12, 20, 14, 22][i]!,
				shF: [12, 2, 10, 4][i]!,
				elF: [24, 8, 20, 12][i]!,
				abF: [20, 12, 22, 14][i]!,
				wrN: [-10, 20, -16, 14][i]!,
				wrF: [20, -10, 14, -16][i]!,
				kneeN: 10,
				kneeF: 12,
				lean: 4,
				wide: 0.3,
			}),
	},
	// Hitching his shorts up: a fistful at each hip, hiked up - twice -
	// and his hands let go to hang a while.
	shortsTug: {
		kind: "loop",
		n: 8,
		fps: 2.4,
		pose: (i) => {
			const up = i === 2 || i === 4 ? 1 : 0;
			const on = i >= 1 && i <= 5 ? 1 : 0;
			return pose({
				shN: on ? -6 - 6 * up : 4,
				elN: on ? 30 + 28 * up : 10,
				abN: on ? 20 + 10 * up : 10,
				onHipN: on ? 0.72 + 0.28 * up : 0,
				wrN: on ? 16 : -4,
				shF: on ? -6 - 6 * up : 4,
				elF: on ? 30 + 28 * up : 10,
				abF: on ? 20 + 10 * up : 10,
				onHipF: on ? 0.72 + 0.28 * up : 0,
				wrF: on ? 16 : -4,
				kneeN: 6 + 4 * up,
				kneeF: 8 + 4 * up,
				lean: 3 + 2 * on - 2 * up,
				wide: 0.25,
			});
		},
	},
	// Wiping the soles of his shoes: a foot lifted up behind him and his
	// hand run down it, heel to toe - then the other.
	soleWipe: {
		kind: "loop",
		n: 8,
		fps: 2,
		pose: (i) => {
			const side = i < 4 ? 1 : -1;
			const k = i % 4;
			const lift = k === 1 || k === 2 ? 1 : 0;
			const run = k === 2 ? 1 : 0;
			// (The heel kicked up behind him, and his shoulders dipped and
			// turned to it, so his hand is at its sole.)
			const leg = {
				hip: -30 * lift,
				knee: 8 + 142 * lift,
			};
			const stand = { hip: 4 + 4 * lift, knee: 10 + 6 * lift };
			const arm = {
				sh: -28 * lift + 6 * run,
				el: 8 + 16 * lift + 12 * run,
				ab: 10 - 4 * lift,
				wr: -16 * lift,
			};
			const rest = { sh: 4 + 6 * lift, el: 12, ab: 12 + 10 * lift, wr: 0 };
			const near = side > 0;
			return pose({
				hipN: near ? leg.hip : stand.hip,
				kneeN: near ? leg.knee : stand.knee,
				hipF: near ? stand.hip : leg.hip,
				kneeF: near ? stand.knee : leg.knee,
				shN: near ? arm.sh : rest.sh,
				elN: near ? arm.el : rest.el,
				abN: near ? arm.ab : rest.ab,
				wrN: near ? arm.wr : rest.wr,
				shF: near ? rest.sh : arm.sh,
				elF: near ? rest.el : arm.el,
				abF: near ? rest.ab : arm.ab,
				wrF: near ? rest.wr : arm.wr,
				lean: 4 + 11 * lift,
				tilt: -18 * lift * side,
				twist: -15 * lift * side,
				wide: 0.2,
			});
		},
	},
	hips: {
		kind: "loop",
		n: 8,
		fps: 1.6,
		pose: (i) => {
			const inn = i % 2 === 0;
			const side = i < 4 ? 1 : -1;
			return pose({
				shN: inn ? -6 : -12,
				elN: inn ? 56 : 62,
				abN: 30,
				shF: inn ? -6 : -12,
				elF: inn ? 56 : 62,
				abF: 30,
				onHipN: 1,
				onHipF: 1,
				// (Stood up straight: NBA men on their hips on the lane at a
				// free throw, on film, lean -2 to 3.)
				lean: inn ? 0 : 5,
				hipN: side > 0 ? -1 : 6,
				kneeN: side > 0 ? 3 : 16,
				hipF: side > 0 ? 6 : -1,
				kneeF: side > 0 ? 16 : 3,
				tilt: 2.5 * side,
				twist: -3 * side,
				wide: 0.3,
			});
		},
	},
	// Fouled with it in his hands: jerked back and round by the hit, the
	// ball pulled down and away with his arms - and he gathers himself.
	jolt: {
		kind: "act",
		n: 5,
		keys: [
			[0, P.hold],
			[
				0.22,
				pose({
					...P.hold,
					shN: 18,
					elN: 70,
					shF: 30,
					elF: 92,
					lean: -9,
					tilt: -8,
					twist: 14,
					kneeN: 26,
					kneeF: 20,
				}),
			],
			[0.55, pose({ ...P.hold, lean: -3, tilt: -2, twist: 4 })],
			[1, P.hold],
		],
	},
	// WITH HIS ARMS, ON THE MOVE (see outburst.ts, evaluate.ts actedOver: only
	// how each has his arms, his trunk and his head is shown).
	// Both arms out wide and low, palms at the official: what?
	armsSpread: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.ready],
			[0.2, spread(30, 34, 52, -3)],
			[0.36, spread(38, 22, 64, -5)],
			[0.7, spread(34, 28, 60, -4)],
			[1, P.ready],
		],
	},
	// Go on: a hand thrown down at him, and away from it.
	dismiss: {
		kind: "act",
		n: 7,
		keys: [
			[0, P.ready],
			[0.26, pose({ shN: 92, elN: 78, abN: 20, wrN: 30, twist: -4 })],
			[0.5, pose({ shN: 66, elN: 16, abN: 34, wrN: -32, twist: 8, lean: 8 })],
			[0.68, pose({ shN: 44, elN: 20, abN: 34, wrN: -20, twist: 8, lean: 8 })],
			[1, P.ready],
		],
	},
	// A hand up over his eyes and dragged down his face.
	faceWipe: {
		kind: "act",
		n: 10,
		keys: [
			[0, P.ready],
			[0.2, pose({ faceN: 1, faceHi: 0.95, nod: 15, lean: 9 })],
			[0.46, pose({ faceN: 1, faceHi: 0.85, nod: 16, lean: 10 })],
			[0.72, pose({ faceN: 1, faceHi: 0.1, nod: 8, lean: 8 })],
			[1, P.ready],
		],
	},
	// One clap, hard, down in front of him - and another.
	clapHard: {
		kind: "act",
		n: 14,
		keys: [
			[0, P.ready],
			[0.16, clapped(0.95, 0)],
			[0.26, clapped(0.02, 0.05)],
			[0.34, clapped(0.12, 0.02)],
			[0.5, clapped(0.8, 0)],
			[0.6, clapped(0.02, 0.05)],
			[0.76, clapped(0.1, 0)],
			[1, P.ready],
		],
	},
	// That one was on him: a hand to his chest, patted there, and up open to
	// the man it was for.
	myBad: {
		kind: "act",
		n: 12,
		keys: [
			[0, P.ready],
			[0.18, pose({ heartN: 1, nod: 7 })],
			[0.3, pose({ shN: 32, elN: 112, abN: -8, wrN: 6, heartN: 0.55, nod: 6 })],
			[0.4, pose({ heartN: 1, nod: 7 })],
			[0.52, pose({ heartN: 1, nod: 5 })],
			[0.7, pose({ shN: 92, elN: 66, abN: 20, wrN: 34 })],
			[0.84, pose({ shN: 90, elN: 70, abN: 20, wrN: 34 })],
			[1, P.ready],
		],
	},
	// Yes: a fist drawn in at his side, tight.
	fistLow: {
		kind: "act",
		n: 8,
		keys: [
			[0, P.ready],
			[0.24, pose({ shN: 62, elN: 84, abN: 16, lean: 5 })],
			[0.42, pose({ shN: 8, elN: 104, abN: 14, lean: 10, twist: -6 })],
			[0.58, pose({ shN: 16, elN: 98, abN: 14, lean: 9, twist: -5 })],
			[0.72, pose({ shN: 6, elN: 106, abN: 14, lean: 10, twist: -6 })],
			[1, P.ready],
		],
	},
	// Not in here: a finger up in front of him, from side to side.
	fingerWag: {
		kind: "act",
		n: 12,
		keys: [
			[0, P.ready],
			[0.2, pose({ shN: 74, elN: 96, abN: 14, lean: 2, nod: -4 })],
			[0.33, pose({ shN: 74, elN: 94, abN: 34, lean: 2, nod: -4 })],
			[0.46, pose({ shN: 74, elN: 96, abN: 10, lean: 2, nod: -4 })],
			[0.59, pose({ shN: 74, elN: 94, abN: 34, lean: 2, nod: -4 })],
			[0.72, pose({ shN: 74, elN: 96, abN: 12, lean: 2, nod: -4 })],
			[1, P.ready],
		],
	},
	// Up, all of you: his arms out to the house, palms to the roof, lifted -
	// again, and again.
	crowdUp: {
		kind: "act",
		n: 18,
		keys: [
			[0, P.ready],
			[0.14, lifted(38, 46, 46)],
			[0.27, lifted(112, 40, 62)],
			[0.4, lifted(48, 50, 50)],
			[0.53, lifted(122, 36, 60)],
			[0.66, lifted(50, 50, 50)],
			[0.8, lifted(126, 34, 58)],
			[1, P.ready],
		],
	},
	// What was that? Arms out, palms up.
	protest: {
		kind: "act",
		n: 5,
		keys: [
			[0, P.ready],
			[
				0.25,
				pose({
					shN: 44,
					elN: 62,
					abN: 42,
					wrN: 46,
					shF: 44,
					elF: 62,
					abF: 42,
					wrF: 46,
					lean: -6,
				}),
			],
			[
				0.8,
				pose({
					shN: 50,
					elN: 56,
					abN: 48,
					wrN: 50,
					shF: 50,
					elF: 56,
					abF: 48,
					wrF: 50,
					lean: -8,
				}),
			],
			[1, P.ready],
		],
	},
	// Come on! Both hands thrown up high, palms out - he never touched him.
	protestUp: {
		kind: "act",
		n: 5,
		keys: [
			[0, P.ready],
			[
				0.22,
				pose({
					shN: 158,
					elN: 26,
					abN: 22,
					wrN: 40,
					shF: 158,
					elF: 26,
					abF: 22,
					wrF: 40,
					lean: -7,
				}),
			],
			[
				0.75,
				pose({
					shN: 150,
					elN: 34,
					abN: 26,
					wrN: 44,
					shF: 150,
					elF: 34,
					abF: 26,
					wrF: 44,
					lean: -5,
				}),
			],
			[1, P.ready],
		],
	},
	// On my arm: his left forearm held up for the official to see, slapped
	// with his right hand where he was hit - twice, three times.
	protestArm: {
		kind: "act",
		n: 9,
		keys: [
			[0, P.ready],
			[
				0.16,
				pose({
					shN: 72,
					elN: 96,
					abN: -40,
					shF: 62,
					elF: 84,
					abF: -6,
					wrF: 20,
					twist: 6,
					lean: 4,
				}),
			],
			[
				0.28,
				pose({
					shN: 60,
					elN: 65,
					abN: -40,
					shF: 62,
					elF: 84,
					abF: -6,
					wrF: 20,
					twist: 6,
					lean: 5,
				}),
			],
			[
				0.42,
				pose({
					shN: 72,
					elN: 96,
					abN: -40,
					shF: 62,
					elF: 84,
					abF: -6,
					wrF: 20,
					twist: 6,
					lean: 4,
				}),
			],
			[
				0.54,
				pose({
					shN: 60,
					elN: 65,
					abN: -40,
					shF: 62,
					elF: 84,
					abF: -6,
					wrF: 20,
					twist: 6,
					lean: 5,
				}),
			],
			[
				0.68,
				pose({
					shN: 72,
					elN: 96,
					abN: -40,
					shF: 62,
					elF: 84,
					abF: -6,
					wrF: 20,
					twist: 6,
					lean: 4,
				}),
			],
			[
				0.8,
				pose({
					shN: 60,
					elN: 65,
					abN: -40,
					shF: 62,
					elF: 84,
					abF: -6,
					wrF: 20,
					twist: 6,
					lean: 5,
				}),
			],
			[1, P.ready],
		],
	},
	// A big shrug: his shoulders up, his hands out low at his sides, palms
	// up, his head over to one side - really?
	protestShrug: {
		kind: "act",
		n: 5,
		keys: [
			[0, P.ready],
			[
				0.25,
				pose({
					shN: 6,
					elN: 86,
					abN: 30,
					wrN: 56,
					shF: 6,
					elF: 86,
					abF: 30,
					wrF: 56,
					lean: -4,
					tilt: 7,
					twist: 6,
				}),
			],
			[
				0.75,
				pose({
					shN: 8,
					elN: 82,
					abN: 34,
					wrN: 58,
					shF: 8,
					elF: 82,
					abF: 34,
					wrF: 58,
					lean: -5,
					tilt: 9,
					twist: 8,
				}),
			],
			[1, P.ready],
		],
	},
	// THE EURO STEP: the dribble picked up, a long step one way with the
	// ball swung low and away to the hip, then a long step back across the
	// other way with it carried high, and gathered to go up.
	euroStep: {
		kind: "act",
		n: 8,
		keys: [
			[
				0,
				pose({
					shN: 40,
					elN: 92,
					shF: 40,
					elF: 92,
					hipN: 30,
					kneeN: 30,
					hipF: -12,
					kneeF: 40,
					lean: 12,
				}),
			],
			[
				0.4,
				pose({
					shN: 24,
					elN: 60,
					abN: 30,
					shF: 46,
					elF: 84,
					abF: -24,
					hipN: 58,
					kneeN: 42,
					hipF: -34,
					kneeF: 28,
					lean: 20,
					wide: 0.7,
				}),
			],
			[
				0.8,
				pose({
					shN: 70,
					elN: 70,
					abN: -18,
					shF: 58,
					elF: 66,
					abF: 30,
					hipN: -30,
					kneeN: 32,
					hipF: 60,
					kneeF: 46,
					lean: 18,
					wide: 0.7,
				}),
			],
			[
				1,
				pose({
					shN: 64,
					elN: 82,
					shF: 64,
					elF: 82,
					hipN: 34,
					kneeN: 54,
					hipF: 22,
					kneeF: 48,
					lean: 10,
				}),
			],
		],
	},
	// His own euro: the same steps, the ball carried up at his chin in both
	// hands the whole way, out of reach, and down to gather.
	euroStepHigh: {
		kind: "act",
		n: 8,
		keys: [
			[
				0,
				pose({
					shN: 40,
					elN: 92,
					shF: 40,
					elF: 92,
					hipN: 30,
					kneeN: 30,
					hipF: -12,
					kneeF: 40,
					lean: 12,
				}),
			],
			[
				0.4,
				pose({
					shN: 86,
					elN: 84,
					abN: -8,
					shF: 90,
					elF: 80,
					abF: -16,
					hipN: 58,
					kneeN: 42,
					hipF: -34,
					kneeF: 28,
					lean: 20,
					wide: 0.7,
				}),
			],
			[
				0.8,
				pose({
					shN: 92,
					elN: 76,
					abN: -6,
					shF: 90,
					elF: 78,
					abF: -12,
					hipN: -30,
					kneeN: 32,
					hipF: 60,
					kneeF: 46,
					lean: 18,
					wide: 0.7,
				}),
			],
			[
				1,
				pose({
					shN: 64,
					elN: 82,
					shF: 64,
					elF: 82,
					hipN: 34,
					kneeN: 54,
					hipF: 22,
					kneeF: 48,
					lean: 10,
				}),
			],
		],
	},
	// THE STEP-BACK: planted on the front foot, a hop back off it with the
	// ball pulled in to his chest, and down on both feet, balanced, to rise.
	stepBack: {
		kind: "act",
		n: 6,
		keys: [
			[
				0,
				pose({
					shN: 40,
					elN: 90,
					shF: 40,
					elF: 90,
					hipN: 46,
					kneeN: 52,
					hipF: -6,
					kneeF: 30,
					lean: 22,
				}),
			],
			[
				0.45,
				pose({
					shN: 46,
					elN: 96,
					shF: 46,
					elF: 96,
					hipN: 34,
					kneeN: 66,
					hipF: 22,
					kneeF: 62,
					lean: -4,
				}),
			],
			[
				1,
				pose({
					shN: 52,
					elN: 92,
					shF: 52,
					elF: 92,
					hipN: 30,
					kneeN: 46,
					hipF: 26,
					kneeF: 44,
					lean: 4,
					wide: 0.45,
				}),
			],
		],
	},
	// His own step-back: the ball swung down low by his hip as he hops
	// back, leaning away from his man - up again into his shot.
	stepBackLow: {
		kind: "act",
		n: 6,
		keys: [
			[
				0,
				pose({
					shN: 40,
					elN: 90,
					shF: 40,
					elF: 90,
					hipN: 46,
					kneeN: 52,
					hipF: -6,
					kneeF: 30,
					lean: 22,
				}),
			],
			[
				0.45,
				pose({
					shN: 20,
					elN: 70,
					abN: 12,
					shF: 20,
					elF: 70,
					abF: 12,
					hipN: 34,
					kneeN: 66,
					hipF: 22,
					kneeF: 62,
					lean: -9,
				}),
			],
			[
				1,
				pose({
					shN: 52,
					elN: 92,
					shF: 52,
					elF: 92,
					hipN: 30,
					kneeN: 46,
					hipF: 26,
					kneeF: 44,
					lean: 4,
					wide: 0.45,
				}),
			],
		],
	},
	// THE DAP-UPS AFTER THE GAME (see gameOver), always the right hand,
	// whichever he shoots with. A dap: the hand swung up and gripped with the
	// other man's, chest high between them, a squeeze - and snapped off.
	dap: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.ready],
			[0.3, pose({ shN: 40, elN: 110, abN: 0, lean: 8, shake: 1 })],
			[0.5, pose({ shN: 40, elN: 125, abN: -10, lean: 8, shake: 1 })],
			[0.65, pose({ shN: 45, elN: 130, abN: -10, lean: 6, shake: 1 })],
			[0.82, pose({ shN: 10, elN: 130, abN: 5, lean: 4, shake: 0.35 })],
			[1, P.easy],
		],
	},
	// The same with his other hand on the man's shoulder.
	dapPat: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.ready],
			[
				0.3,
				pose({
					shN: 40,
					elN: 110,
					abN: 0,
					shF: 34,
					elF: 54,
					lean: 8,
					shake: 1,
					hugF: 0.5,
				}),
			],
			[
				0.5,
				pose({
					shN: 40,
					elN: 125,
					abN: -10,
					shF: 56,
					elF: 38,
					abF: 0,
					lean: 8,
					shake: 1,
					hugF: 1,
				}),
			],
			[
				0.65,
				pose({
					shN: 45,
					elN: 130,
					abN: -10,
					shF: 56,
					elF: 38,
					abF: 0,
					lean: 6,
					shake: 1,
					hugF: 1,
				}),
			],
			[
				0.82,
				pose({
					shN: 10,
					elN: 130,
					abN: 5,
					shF: 28,
					elF: 58,
					abF: 8,
					lean: 4,
					shake: 0.35,
					hugF: 0.35,
				}),
			],
			[1, P.easy],
		],
	},
	// A bro hug: the hands gripped, and pulled in by them - right shoulder to
	// right shoulder, the gripped hands between their chests - his other arm
	// round the man's back, a pat or two on it; and apart.
	dapHug: {
		kind: "act",
		n: 10,
		keys: [
			[0, P.ready],
			[0.16, HUG_COMING],
			[0.32, HUG],
			[0.44, HUG_PAT],
			[0.54, HUG],
			[0.64, HUG_PAT],
			[0.74, HUG],
			[0.86, HUG_GOING],
			[1, HUG_GONE],
		],
	},
	// A long hug, held (see HOLD): round someone a good deal shorter; them
	// round him; and two men much of a height, either one.
	embrace: {
		kind: "act",
		n: 12,
		keys: embraceKeys(HOLD, HOLD_ROCK, HOLD_REACH, HOLD_BACK),
	},
	embraceUp: {
		kind: "act",
		n: 12,
		keys: embraceKeys(HELD, HELD_ROCK, HELD_REACH, HELD_BACK),
	},
	embraceMan: {
		kind: "act",
		n: 12,
		keys: embraceKeys(MAN_HOLD, MAN_ROCK, MAN_REACH, MAN_BACK, MAN_PAT),
	},
	embraceManUp: {
		kind: "act",
		n: 12,
		keys: embraceKeys(MAN_HOLD, MAN_ROCK, MAN_REACH, MAN_BACK, MAN_PAT),
	},
	// A handshake: his right hand out to the other man's, gripped and pumped
	// a couple of times (see embrace.ts), and let go; and one held, the two
	// of them turned to the cameras with it.
	shake: { kind: "act", n: 12, keys: SHAKE },
	shakeOff: {
		kind: "act",
		n: 8,
		keys: [
			[0, { ...P.easy, shake: 1, grin: 1 }],
			[1, { ...P.easy, grin: 1 }],
		],
	},
	shakeHeld: {
		kind: "loop",
		n: 4,
		fps: 0.5,
		pose: (i) => ({ ...EASY_SWAY[i]!, shake: 1, grin: 1 }),
	},
	// Something held at his middle in both hands (a cap: see benchHeld.ts
	// capBy), waiting to be handed over; and handed over: his right hand out
	// with it to the other man's, or for it, and back (see embrace.ts).
	holdLow: {
		kind: "loop",
		n: 4,
		fps: 0.5,
		pose: (i) => ({
			...EASY_SWAY[i]!,
			clasp: 1,
			claspOut: 0.72,
			claspUp: -0.72,
			claspApart: 0.62,
			claspGrip: 0.5,
			grin: 0.6,
		}),
	},
	handOver: {
		kind: "act",
		n: 12,
		keys: [
			[0, { ...P.easy, grin: 0.6 }],
			[0.42, pose({ shake: 1, lean: 5, kneeN: 8, kneeF: 9, grin: 1 })],
			[0.6, pose({ shake: 1, lean: 5, kneeN: 8, kneeF: 9, grin: 1 })],
			[1, { ...P.easy, grin: 1 }],
		],
	},
	// Handed his cap: up onto his head with both hands, pulled down onto it,
	// the brim set with the one.
	capOn: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.ready],
			[0.3, pose({ onHeadN: 1, onHeadF: 1, lean: 4 })],
			[0.55, pose({ onHeadN: 1, onHeadF: 0.85, lean: 6, tilt: 2 })],
			[0.78, pose({ onHeadN: 0.8, lean: 3 })],
			[1, P.ready],
		],
	},
	// ---- draft night (see draftStage.ts) ----
	// Sat at the table waiting, breathing.
	tableSit: {
		kind: "loop",
		n: 2,
		fps: 0.4,
		pose: (i) => (i ? sat({ lean: 7.5, nod: 3 }) : SAT),
	},
	// Sat clapping somebody else's name, as the room round a pick does:
	// his hands together in front of his chest, smiling.
	tableClap: {
		kind: "loop",
		n: 2,
		fps: 5,
		pose: (i) =>
			sat({
				lean: 4,
				grin: 0.7,
				clasp: 1,
				claspOut: 0.75,
				claspUp: -0.3,
				claspApart: i ? 0 : 0.45,
			}),
	},
	// Waiting on his name: his elbows on the table, his hands locked in front
	// of his mouth, his head down to them and up again.
	tableClasp: {
		kind: "loop",
		n: 4,
		fps: 0.5,
		pose: (i) =>
			sat({
				lean: [15, 16, 14, 17][i]!,
				nod: [5, 11, 1, 8][i]!,
				clasp: 1,
				claspOut: 0.86,
				claspUp: [0.06, 0.14, -0.02, 0.1][i]!,
				claspApart: 0.05,
			}),
	},
	// A hand out to the shoulder of the one beside him (see embrace.ts, which
	// lays it there: how much of the way it is, hugN), a pat or two, left
	// there a while, and back.
	sitComfort: {
		kind: "act",
		n: 16,
		keys: [
			[0, SAT],
			[0.09, sat({ lean: 5, hugN: 0.35, hugF: 0.35 })],
			[0.2, sat({ lean: 9, hugN: 1, hugF: 1 })],
			[0.5, sat({ lean: 11, nod: 4, hugN: 1, hugF: 1 })],
			[0.8, sat({ lean: 9, nod: -2, hugN: 1, hugF: 1, grin: 0.5 })],
			[0.91, sat({ lean: 6, hugN: 0.35, hugF: 0.35, grin: 0.5 })],
			[1, sat({ grin: 0.3 })],
		],
	},
	// His phone out of his jacket and up to his ear (see embrace.ts, his hand;
	// benchHeld.ts, his phone), listening, a nod, saying a word or two - and
	// put away again.
	sitCall: {
		kind: "act",
		n: 24,
		keys: [
			[0, SAT],
			[0.05, sat({ lean: 8, nod: 12, heartN: 1 })],
			[0.09, sat({ lean: 9, nod: 10, heartN: 0.5, hugN: 0.3 })],
			[0.15, sat({ lean: 10, nod: 4, hugN: 1 })],
			[0.32, sat({ lean: 13, nod: 9, hugN: 1 })],
			[0.4, sat({ lean: 12, nod: 2, hugN: 1 })],
			[0.46, sat({ lean: 12, nod: 11, hugN: 1 })],
			[0.62, sat({ lean: 9, nod: 1, hugN: 1, grin: 0.4 })],
			[0.82, sat({ lean: 12, nod: 7, hugN: 1, grin: 0.5 })],
			[0.9, sat({ lean: 9, nod: 10, heartN: 0.5, hugN: 0.3, grin: 0.4 })],
			[0.95, sat({ lean: 8, nod: 10, heartN: 1, grin: 0.4 })],
			[1, sat({ grin: 0.4 })],
		],
	},
	// Up out of his chair - and the same, grinning.
	tableUp: { kind: "act", n: 8, keys: TABLE_UP },
	tableUpGrin: { kind: "act", n: 8, keys: grinning(TABLE_UP) },
	// Stood waiting on them, and hugging them (see embrace), grinning.
	easyGrin: {
		kind: "loop",
		n: 4,
		fps: 0.5,
		pose: (i) => ({ ...EASY_SWAY[i]!, grin: 1 }),
	},
	embraceGrin: {
		kind: "act",
		n: 12,
		keys: grinning(embraceKeys(HOLD, HOLD_ROCK, HOLD_REACH, HOLD_BACK)),
	},
	embraceManGrin: {
		kind: "act",
		n: 12,
		keys: grinning(
			embraceKeys(MAN_HOLD, MAN_ROCK, MAN_REACH, MAN_BACK, MAN_PAT),
		),
	},
	// IN HIS CHAIR, AS HIS NAME IS READ. A smile, sat up, nodding.
	sitSmile: {
		kind: "act",
		n: 10,
		keys: [
			[0, SAT],
			[0.15, sat({ lean: 1, nod: -8, grin: 0.7 })],
			[0.35, sat({ lean: 3, nod: 9, grin: 1 })],
			[0.55, sat({ lean: 2, nod: -4, grin: 1 })],
			[0.75, sat({ lean: 4, nod: 8, grin: 1 })],
			[1, sat({ lean: 5, nod: 2, grin: 1 })],
		],
	},
	// Bent right over, his head down on his hands - and up out of it.
	sitBow: {
		kind: "act",
		n: 16,
		keys: [
			[0, SAT],
			[
				0.12,
				sat({ lean: 14, nod: 14, clasp: 0.7, claspOut: 0.65, claspUp: 0.3 }),
			],
			[0.28, sat({ lean: 22, nod: 26, clasp: 1, claspOut: 0.7, claspUp: 0.6 })],
			[0.5, sat({ lean: 25, nod: 30, clasp: 1, claspOut: 0.7, claspUp: 0.55 })],
			[0.68, sat({ lean: 23, nod: 28, clasp: 1, claspOut: 0.7, claspUp: 0.6 })],
			[
				0.85,
				sat({
					lean: 14,
					nod: 4,
					clasp: 0.4,
					claspOut: 0.6,
					claspUp: 0,
					grin: 0.6,
				}),
			],
			[1, sat({ grin: 0.8 })],
		],
	},
	// His face in his hands, bent over them.
	sitFaceHands: {
		kind: "act",
		n: 14,
		keys: [
			[0, SAT],
			[0.15, sat({ lean: 18, nod: 16, faceN: 0.8, faceF: 0.8, faceHi: 0.6 })],
			[0.3, sat({ lean: 24, nod: 22, faceN: 1, faceF: 1, faceHi: 0.7 })],
			[0.55, sat({ lean: 26, nod: 24, faceN: 1, faceF: 1, faceHi: 0.75 })],
			[0.72, sat({ lean: 22, nod: 19, faceN: 1, faceF: 1, faceHi: 0.9 })],
			[
				0.88,
				sat({
					lean: 12,
					nod: 4,
					faceN: 0.3,
					faceF: 0.3,
					faceHi: 1,
					grin: 0.3,
				}),
			],
			[1, sat({ grin: 0.4 })],
		],
	},
	// A hand over his mouth, sat back: he can't believe it.
	sitHandMouth: {
		kind: "act",
		n: 12,
		keys: [
			[0, SAT],
			[0.15, sat({ lean: -2, nod: -4, faceN: 1 })],
			[0.6, sat({ lean: -4, nod: -2, faceN: 1, faceHi: 0.05 })],
			[0.8, sat({ lean: 2, nod: 4, faceN: 0.4, faceHi: 0.1, grin: 0.4 })],
			[1, sat({ grin: 0.7 })],
		],
	},
	// A hand over his eyes, his head down, shaking it.
	sitHandEyes: {
		kind: "act",
		n: 14,
		keys: [
			[0, SAT],
			[0.15, sat({ lean: 12, nod: 10, faceF: 1, faceHi: 1 })],
			[0.35, sat({ lean: 14, nod: 13, faceF: 1, faceHi: 1, twist: 4 })],
			[0.55, sat({ lean: 14, nod: 12, faceF: 1, faceHi: 1, twist: -4 })],
			[0.75, sat({ lean: 13, nod: 12, faceF: 1, faceHi: 1, twist: 2 })],
			[0.9, sat({ lean: 6, nod: 2, faceF: 0.3, faceHi: 1, grin: 0.5 })],
			[1, sat({ grin: 0.7 })],
		],
	},
	// His hands together under his chin, his head bowed - then looking up.
	sitPray: {
		kind: "act",
		n: 14,
		keys: [
			[0, SAT],
			[
				0.15,
				sat({ lean: 8, nod: 10, clasp: 1, claspOut: 0.55, claspUp: 0.45 }),
			],
			[
				0.45,
				sat({ lean: 9, nod: 13, clasp: 1, claspOut: 0.55, claspUp: 0.45 }),
			],
			[0.62, sat({ lean: 0, nod: -24, clasp: 1, claspOut: 0.6, claspUp: 0.5 })],
			[0.82, sat({ lean: 0, nod: -26, clasp: 1, claspOut: 0.6, claspUp: 0.5 })],
			[1, sat({ lean: 4, grin: 0.6 })],
		],
	},
	// Back in his chair, his hands on his head, his head back: at last.
	sitLeanBack: {
		kind: "act",
		n: 12,
		keys: [
			[0, SAT],
			[0.2, sat({ lean: -12, nod: -18, onHeadN: 1, onHeadF: 1, yell: 0.25 })],
			[0.6, sat({ lean: -14, nod: -22, onHeadN: 1, onHeadF: 1, yell: 0.15 })],
			[0.85, sat({ lean: -2, onHeadN: 0.3, onHeadF: 0.3, grin: 0.8 })],
			[1, sat({ grin: 1 })],
		],
	},
	// Clapping, grinning.
	sitClap: {
		kind: "act",
		n: 12,
		keys: [
			[0, SAT],
			...claps(sat({ lean: 4, grin: 1 }), 4, 0.04, 0.88, 0.75, -0.3),
			[1, sat({ grin: 1 })],
		],
	},
	// A fist pumped, twice, shouting.
	sitFist: {
		kind: "act",
		n: 10,
		keys: [
			[0, SAT],
			[0.2, sat({ lean: 8, shN: 58, elN: 126, abN: 16, nod: -6, yell: 0.6 })],
			[0.38, sat({ lean: 16, shN: 22, elN: 100, abN: 12, nod: 6, yell: 1 })],
			[0.55, sat({ lean: 8, shN: 60, elN: 128, abN: 16, yell: 0.8 })],
			[0.72, sat({ lean: 18, shN: 20, elN: 96, abN: 12, nod: 8, yell: 1 })],
			[1, sat({ grin: 1 })],
		],
	},
	// Sat back, still, taking it in - and a slow nod.
	sitStunned: {
		kind: "act",
		n: 10,
		keys: [
			[0, SAT],
			[0.2, sat({ lean: -3, nod: -2, yell: 0.12 })],
			[0.6, sat({ lean: -3, yell: 0.12 })],
			[0.8, sat({ lean: 2, nod: 10 })],
			[1, sat({ lean: 4, nod: 2, grin: 0.4 })],
		],
	},
	// Laughing: his head back, and forward, a hand up at his face.
	sitLaugh: {
		kind: "act",
		n: 12,
		keys: [
			[0, SAT],
			[0.12, sat({ lean: -6, nod: -16, grin: 1 })],
			[0.25, sat({ lean: 8, nod: 10, grin: 1 })],
			[0.36, sat({ lean: 4, nod: 2, grin: 1 })],
			[0.47, sat({ lean: 10, nod: 12, grin: 1 })],
			[0.6, sat({ lean: 2, nod: -6, grin: 1 })],
			[0.8, sat({ lean: 12, nod: 10, grin: 1, faceN: 0.6, faceHi: 0.3 })],
			[1, sat({ grin: 1 })],
		],
	},
	// A hand over his heart, and looking up.
	sitHeart: {
		kind: "act",
		n: 10,
		keys: [
			[0, SAT],
			[0.2, sat({ heartN: 1, nod: 10, lean: 4, grin: 0.5 })],
			[0.5, sat({ heartN: 1, nod: -12, grin: 0.6 })],
			[0.75, sat({ heartN: 1, nod: 8, lean: 4, grin: 0.8 })],
			[1, sat({ grin: 0.8 })],
		],
	},
	// Up straight in his chair with both arms thrown up - and up out of it.
	sitJolt: {
		kind: "act",
		n: 8,
		keys: [
			[0, SAT],
			[
				0.25,
				sat({
					lean: -8,
					nod: -10,
					shN: 150,
					elN: 30,
					abN: 30,
					shF: 150,
					elF: 30,
					abF: 30,
					yell: 1,
				}),
			],
			[
				0.7,
				sat({
					lean: -6,
					nod: -8,
					shN: 160,
					elN: 20,
					abN: 28,
					shF: 160,
					elF: 20,
					abF: 28,
					yell: 1,
				}),
			],
			// Bringing them down bent, fists to his shoulders - not swept down
			// straight out in front of him.
			[
				0.84,
				sat({
					lean: 4,
					shN: 70,
					elN: 128,
					abN: 34,
					shF: 70,
					elF: 128,
					abF: 34,
					yell: 0.5,
				}),
			],
			[1, sat({ lean: 14, grin: 1 })],
		],
	},
	// UP ON HIS FEET. Doing up his jacket, his head down at it, and a tug at
	// it.
	upButton: {
		kind: "act",
		n: 12,
		keys: [
			[0, P.easy],
			[
				0.2,
				stood({
					clasp: 1,
					claspOut: 0.42,
					claspUp: -1.05,
					claspApart: 0.2,
					nod: 14,
					lean: 4,
				}),
			],
			[
				0.45,
				stood({
					clasp: 1,
					claspOut: 0.42,
					claspUp: -1,
					claspApart: 0.12,
					nod: 16,
					lean: 4,
				}),
			],
			[
				0.62,
				stood({
					clasp: 1,
					claspOut: 0.4,
					claspUp: -1.3,
					claspApart: 0.45,
					nod: 6,
					lean: 3,
				}),
			],
			[0.8, stood({ nod: -2, grin: 0.6 })],
			[1, stood({ grin: 0.6 })],
		],
	},
	// Both hands on his head.
	upHandsHead: {
		kind: "act",
		n: 12,
		keys: [
			[0, P.easy],
			[0.2, stood({ onHeadN: 1, onHeadF: 1, lean: -4, nod: -10, yell: 0.4 })],
			[
				0.7,
				stood({
					onHeadN: 1,
					onHeadF: 1,
					lean: -6,
					nod: -14,
					yell: 0.3,
					twist: 3,
				}),
			],
			[0.85, stood({ onHeadN: 0.4, onHeadF: 0.4, grin: 0.8 })],
			[1, stood({ grin: 1 })],
		],
	},
	// A hand over his mouth - and down his face.
	upHandMouth: {
		kind: "act",
		n: 12,
		keys: [
			[0, P.easy],
			[0.18, stood({ faceN: 1, faceHi: 0.05, lean: 8, nod: 8 })],
			[0.6, stood({ faceN: 1, faceHi: 0.1, lean: 6, nod: 6 })],
			[0.75, stood({ faceN: 0.9, faceHi: 0.9, lean: 6, nod: 10 })],
			[1, stood({ grin: 0.6 })],
		],
	},
	// Wiping his eyes, one and then the other.
	upWipeEyes: {
		kind: "act",
		n: 14,
		keys: [
			[0, P.easy],
			[0.15, stood({ faceN: 1, faceHi: 1.05, nod: 14, lean: 6 })],
			[0.3, stood({ faceN: 1, faceHi: 0.85, nod: 14, lean: 6 })],
			[0.42, stood({ faceN: 0.2, faceF: 0.6, faceHi: 1, nod: 12, lean: 6 })],
			[0.55, stood({ faceF: 1, faceHi: 1.05, nod: 14, lean: 6 })],
			[0.7, stood({ faceF: 1, faceHi: 0.85, nod: 12, lean: 6 })],
			[0.85, stood({ nod: 4, lean: 4, grin: 0.3 })],
			[1, P.easy],
		],
	},
	// Both arms up to the sky, looking up at it.
	upSky: {
		kind: "act",
		n: 10,
		keys: [
			[0, P.easy],
			[0.25, TO_SKY],
			[0.75, { ...TO_SKY, shN: 156, elN: 18, shF: 156, elF: 18, nod: -32 }],
			[1, stood({ grin: 1 })],
		],
	},
	// His fingers to his lips, and up at the sky.
	upPointUp: {
		kind: "act",
		n: 12,
		keys: [
			[0, P.easy],
			[0.18, stood({ faceN: 1, nod: 4 })],
			[0.3, stood({ faceN: 0.8, nod: -6 })],
			[0.45, stood({ shN: 168, elN: 6, abN: 12, nod: -30, lean: -4 })],
			[0.85, stood({ shN: 170, elN: 4, abN: 12, nod: -32, lean: -5 })],
			[1, stood({ grin: 0.6 })],
		],
	},
	// A fist pumped, twice, shouting.
	upFistPump: {
		kind: "act",
		n: 10,
		keys: [
			[0, P.easy],
			[
				0.18,
				stood({
					shN: 120,
					elN: 120,
					abN: 22,
					lean: -4,
					nod: -6,
					kneeN: 14,
					kneeF: 16,
					yell: 0.8,
				}),
			],
			[
				0.34,
				stood({
					shN: 30,
					elN: 100,
					abN: 14,
					lean: 8,
					nod: 6,
					kneeN: 22,
					kneeF: 24,
					yell: 1,
				}),
			],
			[0.5, stood({ shN: 120, elN: 120, abN: 22, lean: -4, yell: 0.9 })],
			[
				0.66,
				stood({
					shN: 30,
					elN: 100,
					abN: 14,
					lean: 10,
					nod: 8,
					kneeN: 22,
					kneeF: 24,
					yell: 1,
				}),
			],
			[1, stood({ grin: 1 })],
		],
	},
	// Both fists clenched up by his head, his elbows out, shouting.
	upRoar: {
		kind: "act",
		n: 10,
		keys: [
			[0, P.easy],
			[
				0.2,
				stood({
					flexN: 0.85,
					flexF: 0.85,
					lean: -5,
					nod: -12,
					kneeN: 16,
					kneeF: 18,
					wide: 0.36,
					yell: 1,
				}),
			],
			[
				0.45,
				stood({
					flexN: 1,
					flexF: 1,
					lean: 2,
					nod: 4,
					kneeN: 22,
					kneeF: 24,
					wide: 0.38,
					yell: 1,
				}),
			],
			[
				0.75,
				stood({
					flexN: 0.9,
					flexF: 0.9,
					lean: -6,
					nod: -14,
					kneeN: 16,
					kneeF: 18,
					wide: 0.36,
					yell: 1,
				}),
			],
			[1, stood({ grin: 1 })],
		],
	},
	// His fist on his chest, twice, nodding.
	upChestThump: {
		kind: "act",
		n: 12,
		keys: [
			[0, P.easy],
			[0.2, stood({ heartN: 1, nod: 8, grin: 0.4 })],
			[0.32, stood({ heartN: 0.55, nod: 4, grin: 0.4 })],
			[0.44, stood({ heartN: 1, nod: 10, grin: 0.5 })],
			[0.56, stood({ heartN: 0.55, nod: 4, grin: 0.5 })],
			[0.68, stood({ heartN: 1, nod: 10, grin: 0.6 })],
			[1, stood({ grin: 0.8 })],
		],
	},
	// His hand over his heart, nodding to the room.
	upHeart: {
		kind: "act",
		n: 12,
		keys: [
			[0, P.easy],
			[0.25, stood({ heartN: 1, nod: 10, lean: 4, grin: 0.5 })],
			[0.5, stood({ heartN: 1, nod: 2, lean: 2, grin: 0.6 })],
			[0.75, stood({ heartN: 1, nod: 12, lean: 6, grin: 0.7 })],
			[1, stood({ grin: 0.7 })],
		],
	},
	// His arms open wide.
	upArmsOut: {
		kind: "act",
		n: 10,
		keys: [
			[0, P.easy],
			[0.3, ARMS_OPEN],
			[
				0.75,
				{
					...ARMS_OPEN,
					shN: 54,
					elN: 20,
					abN: 66,
					shF: 54,
					elF: 20,
					abF: 66,
					lean: -6,
					nod: -8,
					yell: 0.4,
				},
			],
			[1, stood({ grin: 1 })],
		],
	},
	// Clapping, grinning.
	upClap: {
		kind: "act",
		n: 12,
		keys: [
			[0, P.easy],
			...claps(stood({ grin: 1 }), 4, 0.04, 0.88, 0.85, -0.4),
			[1, stood({ grin: 1 })],
		],
	},
	// His hands together under his chin, looking up - and a nod.
	upPray: {
		kind: "act",
		n: 12,
		keys: [
			[0, P.easy],
			[0.2, stood({ clasp: 1, claspOut: 0.55, claspUp: 0.3, nod: 14 })],
			[
				0.45,
				stood({ clasp: 1, claspOut: 0.6, claspUp: 0.25, nod: -26, lean: -3 }),
			],
			[
				0.75,
				stood({ clasp: 1, claspOut: 0.6, claspUp: 0.25, nod: -28, lean: -4 }),
			],
			[
				0.88,
				stood({ clasp: 0.5, claspOut: 0.6, claspUp: 0.3, nod: 8, grin: 0.5 }),
			],
			[1, stood({ grin: 0.6 })],
		],
	},
	// His hands on his hips, his head back, a long breath out.
	upExhale: {
		kind: "act",
		n: 10,
		keys: [
			[0, P.easy],
			[0.25, stood({ onHipN: 1, onHipF: 1, nod: -22, lean: -4, yell: 0.25 })],
			[0.6, stood({ onHipN: 1, onHipF: 1, nod: -18, lean: -3, yell: 0.15 })],
			[0.8, stood({ onHipN: 0.6, onHipF: 0.6, nod: 6, lean: 3, grin: 0.8 })],
			[1, stood({ grin: 1 })],
		],
	},
	// Waving to the room.
	upWave: {
		kind: "act",
		n: 12,
		keys: [[0, P.easy], ...waving(0.2, 0.85), [1, stood({ grin: 1 })]],
	},
	// His face in his hands, bent over.
	upFaceHands: {
		kind: "act",
		n: 12,
		keys: [
			[0, P.easy],
			[
				0.15,
				stood({
					faceN: 1,
					faceF: 1,
					faceHi: 0.7,
					nod: 22,
					lean: 16,
					kneeN: 12,
					kneeF: 14,
				}),
			],
			[
				0.6,
				stood({
					faceN: 1,
					faceF: 1,
					faceHi: 0.75,
					nod: 26,
					lean: 20,
					kneeN: 14,
					kneeF: 16,
				}),
			],
			[0.8, stood({ faceN: 0.6, faceF: 0.6, faceHi: 1, nod: 10, lean: 8 })],
			[1, stood({ grin: 0.3 })],
		],
	},
	// ON THE STAGE, FOR THE CAMERAS: pointing out at the room...
	stagePoint: {
		kind: "act",
		n: 8,
		keys: [
			[0, stood({ grin: 1 })],
			// (With the arm away from the commissioner beside him, out and up a
			// little - not across at him.)
			[0.25, stood({ shF: 112, elF: 6, abF: 34, nod: -2, grin: 1 })],
			[0.8, stood({ shF: 116, elF: 4, abF: 30, nod: -2, grin: 1 })],
			[1, stood({ grin: 1 })],
		],
	},
	// ...a fist up...
	stageFist: {
		kind: "act",
		n: 8,
		keys: [
			[0, stood({ grin: 1 })],
			[0.25, FIST_UP],
			[0.8, { ...FIST_UP, shN: 170, yell: 0.5 }],
			[1, stood({ grin: 1 })],
		],
	},
	// ...or his hands together, and a little bow to them.
	stageThanks: {
		kind: "act",
		n: 8,
		keys: [
			[0, stood({ grin: 1 })],
			[
				0.25,
				stood({
					clasp: 1,
					claspOut: 0.6,
					claspUp: 0.35,
					nod: 14,
					lean: 10,
					grin: 0.8,
				}),
			],
			[
				0.75,
				stood({
					clasp: 1,
					claspOut: 0.6,
					claspUp: 0.35,
					nod: 4,
					lean: 3,
					grin: 1,
				}),
			],
			[1, stood({ grin: 1 })],
		],
	},
	// ---- the press conference (see pressStage.ts) ----
	// His new jersey: brought up from hanging at his waist to held out in
	// front of him by its shoulders, its back to the cameras...
	jerseyUp: {
		kind: "act",
		n: 8,
		keys: [
			[0, JERSEY_LOW],
			[0.55, { ...JERSEY_HELD, claspUp: JERSEY_HELD.claspUp + 0.12 }],
			[1, JERSEY_HELD],
		],
	},
	// ...held there for the photographers, smiling, his weight shifting...
	holdJersey: {
		kind: "loop",
		n: 4,
		fps: 0.45,
		pose: (i) => ({
			...JERSEY_HELD,
			twist: [0, 3, 0, -3][i]!,
			lean: [1, 1.5, 1, 0.5][i]!,
			claspUp: JERSEY_HELD.claspUp + [0, 0.03, 0, -0.03][i]!,
		}),
	},
	// ...or higher, proud of it...
	holdJerseyHigh: {
		kind: "loop",
		n: 4,
		fps: 0.45,
		pose: (i) => ({
			...JERSEY_HELD,
			claspUp: -0.18 + [0, 0.04, 0, -0.04][i]!,
			claspOut: 1.02,
			lean: [-1, -0.5, -1, -1.5][i]!,
			twist: [0, 2, 0, -2][i]!,
		}),
	},
	// Before it: hanging from his hands in front of his waist.
	jerseyLow: {
		kind: "loop",
		n: 4,
		fps: 0.4,
		pose: (i) => ({
			...JERSEY_LOW,
			grin: 0.7,
			twist: [0, 2, 0, -2][i]!,
			lean: [0, 0.5, 0, -0.5][i]!,
		}),
	},
	// ...and lowered to his waist again, hanging from his hands.
	jerseyDown: {
		kind: "act",
		n: 8,
		keys: [
			[0, JERSEY_HELD],
			[1, JERSEY_LOW],
		],
	},
	// Stood beside him for the pictures: a ball in his hand, held out in front
	// of his hip.
	execBall: {
		kind: "loop",
		n: 4,
		fps: 0.5,
		pose: (i) => ({
			...EASY_SWAY[i]!,
			shN: 14,
			elN: 78,
			abN: 6,
			wrN: -6,
			grin: 1,
		}),
	},
	// Stood smiling beside him, his hands folded in front of him.
	execFolded: {
		kind: "loop",
		n: 4,
		fps: 0.5,
		pose: (i) => ({
			...EASY_SWAY[i]!,
			clasp: 1,
			claspOut: 0.42,
			claspUp: -1.6,
			claspApart: 0.05,
			grin: 1,
		}),
	},
	// Stood in a row for a picture, shoulder to shoulder with the next man:
	// his hands folded in front of him...
	photoFolded: {
		kind: "loop",
		n: 4,
		fps: 0.4,
		pose: (i) => ({
			...PHOTO_STAND[i]!,
			clasp: 1,
			claspOut: 0.4,
			claspUp: -1.6,
			claspApart: 0.05,
		}),
	},
	// ...an arm round behind him (see embrace.ts, his hand on his back), the
	// other at his side...
	photoArm: {
		kind: "loop",
		n: 4,
		fps: 0.4,
		pose: (i) => ({ ...PHOTO_STAND[i]!, hugN: 1, hugF: 1 }),
	},
	// ...clapping him as his jersey comes up, his hands in front of his
	// chest...
	photoClap: {
		kind: "loop",
		n: 2,
		fps: 5,
		pose: (i) =>
			stood({
				lean: 2,
				grin: 0.9,
				clasp: 1,
				claspOut: 0.75,
				claspUp: -0.36,
				claspApart: i ? 0 : 0.45,
			}),
	},
	// ...or both down at his sides.
	photoStand: {
		kind: "loop",
		n: 4,
		fps: 0.4,
		pose: (i) => PHOTO_STAND[i]!,
	},
	// Stood at the podium: his hands on its edges, leaning on it a little,
	// one coming off it now and then to make his point, nodding along.
	podiumTalk: {
		kind: "loop",
		n: 6,
		fps: 1.1,
		pose: (i) =>
			stood({
				...ON_PODIUM,
				clasp: [1, 1, 0, 1, 0.15, 1][i]!,
				shN: [18, 18, 46, 18, 38, 18][i]!,
				elN: [38, 38, 76, 38, 84, 38][i]!,
				abN: [6, 6, 12, 6, 10, 6][i]!,
				wrN: [0, 0, 12, 0, 8, 0][i]!,
				shF: [26, 26, 30, 26, 40, 26][i]!,
				elF: [40, 40, 46, 40, 72, 40][i]!,
				lean: [5, 6, 4, 6, 3, 5][i]!,
				nod: [2, -2, 3, 0, -3, 1][i]!,
				grin: [0.4, 0.6, 0.3, 0.7, 0.5, 0.5][i]!,
			}),
	},
	// At the table: answering a question into the microphone, his hands on
	// the table and talking with them...
	sitTalk: {
		kind: "loop",
		n: 6,
		fps: 1.4,
		pose: (i) =>
			sat({
				lean: [14, 16, 15, 13, 16, 14][i]!,
				nod: [2, -2, 3, 0, -3, 1][i]!,
				shN: [38, 50, 42, 56, 40, 46][i]!,
				elN: [62, 78, 58, 86, 66, 72][i]!,
				abN: [8, 14, 10, 18, 8, 12][i]!,
				shF: 36,
				elF: 60,
				abF: 10,
				wrN: [0, 16, 6, 20, 0, 10][i]!,
				grin: [0.4, 0.7, 0.3, 0.8, 0.5, 0.6][i]!,
			}),
	},
	// Up to the table at a press conference, a microphone in front of him,
	// his forearms on it (see seated.ts, which lays them there): answering,
	// leaning in to it, his hands together between one thing he says and the
	// next, opening off the table with it - one, both, one -, and back...
	sitMicTalk: {
		kind: "loop",
		n: 10,
		fps: 1.5,
		pose: (i) =>
			sat({
				...ON_TABLE,
				clasp: [1, 0.2, 0, 0.35, 1, 1, 0, 0, 0.3, 1][i]!,
				shN: [48, 48, 50, 48, 48, 48, 51, 49, 48, 48][i]!,
				elN: [54, 58, 64, 56, 54, 54, 62, 54, 54, 54][i]!,
				abN: [6, 9, 12, 9, 6, 6, 14, 10, 8, 6][i]!,
				shF: [48, 48, 49, 48, 48, 48, 47, 48, 48, 48][i]!,
				elF: [54, 56, 61, 55, 54, 54, 52, 53, 54, 54][i]!,
				abF: [6, 8, 11, 8, 6, 6, 7, 7, 6, 6][i]!,
				wrN: [0, 6, 14, 6, 0, 0, 16, 2, 0, 0][i]!,
				wrF: [0, 6, 12, 4, 0, 0, 0, 0, 0, 0][i]!,
				lean: [15, 16, 14, 15, 16, 15, 13, 16, 15, 14][i]!,
				nod: [1, -1, 2, 0, 3, 0, -2, 3, 0, 2][i]!,
				grin: [0.4, 0.5, 0.6, 0.4, 0.3, 0.4, 0.7, 0.5, 0.4, 0.5][i]!,
			}),
	},
	// ...hearing the question out, or the man beside him answer one: his
	// hands together on it, a nod...
	sitMicListen: {
		kind: "loop",
		n: 4,
		fps: 0.5,
		pose: (i) =>
			sat({
				...ON_TABLE,
				lean: [13, 14, 12, 13][i]!,
				nod: [0, 5, 1, 3][i]!,
				grin: 0.5,
			}),
	},
	// ...or sat back from it, his hands in his lap.
	sitMicBack: {
		kind: "loop",
		n: 4,
		fps: 0.4,
		pose: (i) =>
			sat({
				lean: [-3, -2, -4, -3][i]!,
				nod: [2, 4, 1, 3][i]!,
				clasp: 1,
				claspOut: 0.62,
				claspUp: -1.12,
				claspApart: 0.04,
				grin: 0.5,
			}),
	},
	// ...or listening to the man beside him, his hands folded on it, a nod
	// now and then.
	sitListen: {
		kind: "loop",
		n: 4,
		fps: 0.6,
		pose: (i) =>
			sat({
				lean: 12,
				nod: [0, 7, 1, 4][i]!,
				clasp: 1,
				claspOut: 0.95,
				claspUp: -0.68,
				claspApart: 0.04,
				grin: 0.6,
			}),
	},
	// Face to face down the handshake line, waiting on the man before to
	// finish with him - not stood stock still.
	waitFive: {
		kind: "loop",
		n: 4,
		fps: 1.25,
		pose: (i) => READY_SWAY[i]!,
	},
	// A CHEST BUMP: a step in, up off both feet, chests together in the air
	// with the arms flung back, and down.
	chestBump: {
		kind: "act",
		n: 8,
		keys: [
			[0, P.ready],
			[
				0.25,
				pose({
					shN: -20,
					elN: 30,
					abN: 20,
					shF: -20,
					elF: 30,
					abF: 20,
					hipN: 40,
					kneeN: 70,
					hipF: 40,
					kneeF: 70,
					lean: 18,
				}),
			],
			[
				0.5,
				pose({
					shN: -40,
					elN: 20,
					abN: 40,
					shF: -40,
					elF: 20,
					abF: 40,
					hipN: 10,
					kneeN: 30,
					hipF: 14,
					kneeF: 36,
					lean: -14,
				}),
			],
			[
				0.75,
				pose({
					shN: 20,
					elN: 40,
					abN: 30,
					shF: 20,
					elF: 40,
					abF: 30,
					hipN: 30,
					kneeN: 50,
					hipF: 30,
					kneeF: 50,
					lean: 6,
				}),
			],
			[1, P.ready],
		],
	},
	// Stood at the table, arms crossed to the hem and the warm-up top pulled
	// off over his head, then dropped.
	strip: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.easy],
			[
				0.25,
				pose({
					shN: 14,
					elN: 34,
					abN: -34,
					shF: 14,
					elF: 34,
					abF: -34,
					lean: 6,
					kneeN: 10,
					kneeF: 12,
				}),
			],
			[
				0.5,
				pose({
					shN: 150,
					elN: 70,
					abN: -18,
					shF: 150,
					elF: 70,
					abF: -18,
					lean: -2,
				}),
			],
			[
				0.7,
				pose({
					shN: 172,
					elN: 18,
					abN: 8,
					shF: 172,
					elF: 18,
					abF: 8,
					lean: -4,
				}),
			],
			[
				0.85,
				pose({ shN: 70, elN: 20, abN: 34, shF: 20, elF: 30, abF: 10, lean: 2 }),
			],
			[1, P.easy],
		],
	},
	// Bent over, hands on his knees, getting his breath: his back rising and
	// falling with it, and his weight over onto the one leg and then the
	// other.
	crouch: {
		kind: "loop",
		n: 8,
		fps: 2,
		pose: (i) => {
			const inn = i % 2 === 0;
			const side = i < 4 ? 1 : -1;
			return pose({
				hipN: side > 0 ? 49 : 53,
				kneeN: side > 0 ? 64 : 70,
				hipF: side > 0 ? 55 : 51,
				kneeF: side > 0 ? 72 : 66,
				lean: inn ? 55 : 59,
				shN: inn ? 10 : 4,
				elN: inn ? 2 : 12,
				abN: 10,
				shF: inn ? 12 : 6,
				elF: inn ? 2 : 12,
				abF: 10,
				onKneeN: 1,
				onKneeF: 1,
				wide: 0.35,
			});
		},
	},
	// Talking it over: one hand making the point.
	// A reporter's microphone held out to the man she is talking to, up
	// under his chin, the other hand easy at her side.
	micOut: {
		kind: "loop",
		n: 2,
		fps: 0.6,
		pose: (i) =>
			pose({
				shN: 104 + i * 3,
				elN: 46 - i * 4,
				abN: 8,
				wrN: 8,
				shF: 8,
				elF: 18,
				lean: 2,
			}),
	},
	// Talking to the sideline reporter after the game: stood easy, his
	// weight going slowly from leg to leg; his left hand loose at his side,
	// his right easing up in front of his belt as he makes a point and back
	// down - not both hands up in front of him the whole time.
	interview: {
		kind: "loop",
		n: 4,
		fps: 0.9,
		pose: (i) => ({
			...EASY_SWAY[i]!,
			shN: [10, 20, 14, 6][i]!,
			elN: [34, 62, 46, 24][i]!,
			abN: [10, 12, 11, 9][i]!,
			wrN: 8,
			shF: [7, 9, 6, 8][i]!,
			elF: [16, 20, 14, 18][i]!,
			abF: 9,
		}),
	},
	// Talking to somebody stood in front of him, as men do: his weight easy
	// from leg to leg, his right hand coming up in front of his belt to make
	// his point and going on with it, now and then his left with it for a
	// beat; his left hand loose at his side the rest of the time - not both
	// forearms held up in front of his chest the whole time, hands out like
	// claws.
	talk: {
		kind: "loop",
		n: 6,
		fps: 1.5,
		pose: (i) => ({
			...EASY_SWAY[[0, 1, 2, 3, 2, 1][i]!]!,
			shN: [12, 30, 20, 36, 16, 26][i]!,
			elN: [38, 70, 54, 78, 44, 62][i]!,
			abN: [10, 14, 12, 16, 10, 13][i]!,
			wrN: [6, 14, 8, 18, 6, 10][i]!,
			shF: [8, 8, 10, 20, 9, 8][i]!,
			elF: [16, 18, 20, 52, 22, 17][i]!,
			abF: [9, 9, 10, 12, 9, 9][i]!,
			lean: 3,
			nod: [0, 3, -2, 2, 0, -1][i]!,
		}),
	},

	// ---- the team plane (see teamDay/planeScene.ts) ----
	// Back in his recliner, his legs out in front of him, his hands in his
	// lap, breathing slow: awake, looking down the cabin.
	planeRest: {
		kind: "loop",
		n: 2,
		fps: 0.3,
		pose: (i) =>
			sat({
				hipN: 74,
				kneeN: 58,
				hipF: 70,
				kneeF: 50,
				lean: -14 + i,
				nod: 9 - i * 2,
				clasp: 1,
				claspOut: 0.97,
				claspUp: -1.27,
				claspApart: 0.72,
				wide: 0.55,
			}),
	},
	// Asleep in it: his arms folded, his head dropped onto his chest.
	planeSleep: {
		kind: "loop",
		n: 2,
		fps: 0.22,
		pose: (i) =>
			sat({
				hipN: 72,
				kneeN: 54,
				hipF: 76,
				kneeF: 62,
				lean: -15 + i * 0.8,
				nod: 24 + i * 2,
				tilt: 5,
				foldN: 1,
				foldF: 1,
				wide: 0.6,
			}),
	},
	// On his phone: sat forward of the back, his head down over it, held in
	// both hands out over his knees (see inHands.ts), his forearms clear of
	// a loose shirt, bobbing a little as his thumbs go.
	planePhone: {
		kind: "loop",
		n: 4,
		fps: 1.1,
		pose: (i) =>
			sat({
				hipN: 82,
				kneeN: 70,
				hipF: 78,
				kneeF: 64,
				lean: 5,
				nod: 28,
				inHands: 1,
				claspOut: 1.34,
				claspUp: [-0.92, -0.9, -0.93, -0.89][i]!,
				wide: 0.45,
			}),
	},

	// At cards round a club table: leant in over it, his hand of cards held
	// in both of his, low over its edge, looking down at them - or up at the
	// man across from him.
	planeCards: {
		kind: "loop",
		n: 4,
		fps: 0.45,
		pose: (i) =>
			sat({
				lean: [15, 16, 15, 14][i]!,
				nod: [16, 18, 4, 14][i]!,
				inHands: 1,
				claspOut: 1.36,
				claspUp: -0.72,
				wrN: [0, 6, 2, 4][i]!,
				grin: [0.2, 0.3, 0.5, 0.2][i]!,
			}),
	},

	// Stood on his phone, as a front office man is on a deadline day (see
	// teamDay/warRoomScene.ts): his head down over it in both hands in front
	// of his belly (see inHands.ts), his thumbs going, his weight on one leg.
	standPhone: {
		kind: "loop",
		n: 4,
		fps: 1.1,
		pose: (i) =>
			stood({
				nod: 26,
				inHands: 1,
				claspOut: 1.24,
				claspUp: [-0.78, -0.76, -0.79, -0.75][i]!,
			}),
	},

	// ---- the training room (see teamDay/trainingScene.ts) ----
	// Bent a little over a man on a table, his hands on him (where they go is
	// worked out from the two of them: see embrace.ts), his eyes on them...
	tend: {
		kind: "loop",
		n: 4,
		fps: 0.9,
		pose: (i) =>
			stood({
				lean: [11, 13, 12, 14][i]!,
				nod: [20, 22, 19, 22][i]!,
				...atWaist(i),
			}),
	},
	// ...and up at his face, a word to him, the hands still on him.
	tendTell: {
		kind: "loop",
		n: 4,
		fps: 1.1,
		pose: (i) =>
			stood({
				lean: [8, 9, 7, 9][i]!,
				nod: [-2, 3, -4, 1][i]!,
				...atWaist(i),
			}),
	},
	// Sat on the floor (or up on a table) with his legs out along it, back on
	// his hands...
	legsOut: {
		kind: "loop",
		n: 2,
		fps: 0.3,
		pose: (i) => ({
			...LEGS_FLAT,
			lean: -20 + i,
			nod: 8,
			shN: -10,
			shF: -13,
			abN: 13,
			abF: 13,
			wide: 0.28,
		}),
	},
	// ...and reaching down them for his toes, a little further each breath.
	reachToes: {
		kind: "loop",
		n: 4,
		fps: 0.7,
		pose: (i) => ({
			...LEGS_FLAT,
			lean: [36, 40, 43, 39][i]!,
			nod: 14,
			shN: [70, 73, 75, 72][i]!,
			shF: [68, 71, 73, 70][i]!,
			elN: 10,
			elF: 12,
			abN: -6,
			abF: -6,
			wide: 0.12,
		}),
	},

	// ---- the huddle at a break ----
	// Down onto his chair (his feet where they are, his hips going back onto
	// it); sat on it, listening, his breath going in and out; and up off it
	// again, his weight forward over his feet.
	chairDown: {
		kind: "act",
		n: 6,
		keys: [
			[0, P.ready],
			[0.45, CHAIR_LOWER],
			[1, CHAIR_SAT],
		],
	},
	chairSit: {
		kind: "loop",
		n: 2,
		fps: 0.5,
		pose: (i) => ({ ...CHAIR_SAT, lean: CHAIR_SAT.lean + 2 * i }),
	},
	chairUp: {
		kind: "act",
		n: 6,
		keys: [
			[0, CHAIR_SAT],
			[0.35, { ...CHAIR_LOWER, lean: 36 }],
			[1, P.ready],
		],
	},
	// The coach down on a knee in front of them, talking it through: one
	// hand on his knee, the other making the point.
	coachKneel: {
		kind: "loop",
		n: 4,
		fps: 2.2,
		pose: (i) =>
			pose({
				hipN: -4,
				kneeN: 100,
				hipF: 92,
				kneeF: 94,
				lean: 14,
				shN: [44, 58, 50, 62][i]!,
				elN: [70, 54, 80, 48][i]!,
				wrN: 20,
				shF: 30,
				elF: 40,
				onKneeF: 1,
				wide: 0.2,
			}),
	},

	// The same with his board on his knee (see benchHeld.ts): drawing the
	// play up on it, his left hand on its edge, his eyes down on it.
	coachBoard: {
		kind: "loop",
		n: 4,
		fps: 2.4,
		pose: (i) =>
			atBoard({
				lean: 20,
				nod: [14, 16, 14, 16][i]!,
				shN: [2, -4, -2, 8][i]!,
				elN: [88, 88, 80, 78][i]!,
				abN: [-25, -25, -30, -22][i]!,
				wrN: [-20, -25, -25, -25][i]!,
			}),
	},
	// And up from it to one of them, telling him: his pen hand making the
	// point, the board still on his knee (which of the two when: see
	// acting.ts).
	coachTell: {
		kind: "loop",
		n: 4,
		fps: 1.7,
		pose: (i) =>
			atBoard({
				lean: [15, 13, 16, 14][i]!,
				nod: [0, -4, 2, -2][i]!,
				shN: [40, 48, 26, 44][i]!,
				elN: [66, 52, 84, 60][i]!,
				abN: [-10, -6, -16, 2][i]!,
				wrN: [0, 10, -8, 4][i]!,
			}),
	},

	// ---- the photographers ----
	// Down onto one knee from stood up, his front foot where it is: the other
	// foot goes back and takes his weight, and he goes down between them till
	// that knee is on the floor - and, run back, up off it again over his
	// front foot. (His hips go back over it as he does: see checkInWalk.ts.)
	kneelDown: {
		kind: "act",
		n: 9,
		keys: KNEEL_DOWN_KEYS,
	},
	// Down on one knee on the baseline, the camera resting on the other.
	kneel: {
		kind: "loop",
		n: 2,
		fps: 0.3,
		pose: (i) => kneelRest(i),
	},
	// (A photographer's camera on that knee, his hands on it.)
	kneelLap: {
		kind: "loop",
		n: 2,
		fps: 0.3,
		pose: (i) => pose({ ...kneeling(i), cameraLap: 1 }),
	},
	// (Back off somebody coming at him, the camera hugged in and an arm up.)
	kneelShy: {
		kind: "loop",
		n: 2,
		fps: 0.6,
		pose: (i) =>
			pose({
				...kneeling(i),
				lean: -17 + 2 * i,
				nod: 14,
				shN: 34,
				elN: 96,
				shF: 78,
				elF: 74,
				abF: 24,
				cameraLap: 1,
			}),
	},
	// The camera up to his eye.
	kneelShoot: {
		kind: "loop",
		n: 2,
		fps: 0.3,
		pose: (i) =>
			pose({
				hipN: -4,
				kneeN: 100,
				hipF: 92,
				kneeF: 94,
				lean: 6 + i,
				shN: 74,
				elN: 112,
				abN: -6,
				shF: 80,
				elF: 104,
				abF: -6,
				wide: 0.2,
				camera: 1,
			}),
	},
	// ---- the pre-game show ----
	// On his feet, the camera up to his eye.
	shootStand: {
		kind: "loop",
		n: 2,
		fps: 0.3,
		pose: (i) =>
			pose({
				lean: 4 + i,
				shN: 74,
				elN: 112,
				abN: -6,
				shF: 80,
				elF: 104,
				abF: -6,
				wide: 0.3,
				camera: 1,
			}),
	},
	// Talking into a microphone held up at his chin, his weight easy from
	// leg to leg, the other hand coming up to make a point and back down.
	mic: {
		kind: "loop",
		n: 6,
		fps: 1.5,
		pose: (i) => ({
			...EASY_SWAY[[0, 1, 2, 3, 2, 1][i]!]!,
			shN: 34,
			elN: 104,
			abN: -14,
			wrN: 30,
			shF: [10, 26, 18, 32, 14, 9][i]!,
			elF: [24, 64, 46, 74, 34, 20][i]!,
			abF: [9, 11, 9, 13, 9, 9][i]!,
			lean: 3,
			nod: [0, 3, -2, 2, 0, -1][i]!,
		}),
	},
	// Listening to whoever he is on the air with, his microphone down in
	// front of his chest, nodding along.
	micLow: {
		kind: "loop",
		n: 4,
		fps: 0.9,
		pose: (i) => ({
			...EASY_SWAY[i]!,
			shN: [16, 18, 16, 14][i]!,
			elN: [92, 94, 92, 90][i]!,
			abN: -10,
			wrN: 18,
			shF: [7, 9, 6, 8][i]!,
			elF: [16, 20, 14, 18][i]!,
			abF: 9,
			lean: 2,
			nod: [0, 5, 1, 4][i]!,
		}),
	},
	// ---- ON THE BENCH (see benchLife.ts and the ways of sitting above) ----
	// Watching, each his own way.
	benchLean: { kind: "loop", n: 2, fps: 0.3, pose: breathing(BENCH_LEAN) },
	benchFold: { kind: "loop", n: 2, fps: 0.3, pose: breathing(BENCH_FOLD) },
	benchBack: { kind: "loop", n: 2, fps: 0.3, pose: breathing(BENCH_BACK) },
	benchChin: { kind: "loop", n: 2, fps: 0.3, pose: breathing(BENCH_CHIN) },
	benchKnees: { kind: "loop", n: 2, fps: 0.3, pose: breathing(BENCH_KNEES) },
	benchSlump: { kind: "loop", n: 2, fps: 0.3, pose: breathing(BENCH_SLUMP) },
	// Turned to the man next to him, talking - a hand making the point; and
	// the man listening, nodding.
	benchTalk: {
		kind: "loop",
		n: 4,
		fps: 1.4,
		pose: (i) =>
			benched({
				lean: 18,
				nod: -8,
				shN: [30, 50, 38, 56][i]!,
				elN: [70, 96, 80, 104][i]!,
				abN: 8,
				wrN: 10,
				shF: 24,
				elF: 60,
				grin: i % 2 ? 0.3 : 0,
			}),
	},
	benchNod: {
		kind: "loop",
		n: 2,
		fps: 1.2,
		pose: (i) => ({ ...BENCH_LEAN, nod: i ? -12 : -2 }),
	},
	// His team's basket: clapping in his chair; a fist pumped (a big one, a
	// big moment - see benchLife.ts).
	benchClap: {
		kind: "act",
		n: 10,
		keys: [
			[0, benched({ lean: 8 })],
			...claps(benched({ lean: 10, grin: 1 }), 3, 0.08, 0.8, 0.75, -0.45),
			[1, benched({ lean: 8, grin: 1 })],
		],
	},
	// "Yes!": his fist up in front of his chin, then pulled down hard to
	// his hip, his elbow driven back, his head with it, shouting - once,
	// and a smaller one after; his other hand on his knee.
	benchFist: {
		kind: "act",
		n: 12,
		keys: [
			[0, benched({ lean: 8, onKneeF: 1 })],
			[
				0.16,
				benched({
					lean: 12,
					nod: -8,
					shN: 64,
					elN: 124,
					abN: 16,
					onKneeF: 1,
					yell: 0.4,
				}),
			],
			[
				0.28,
				benched({
					lean: 24,
					nod: 10,
					shN: -6,
					elN: 104,
					abN: 12,
					onKneeF: 1,
					yell: 1,
				}),
			],
			[
				0.44,
				benched({
					lean: 18,
					nod: 0,
					shN: 22,
					elN: 112,
					abN: 14,
					onKneeF: 1,
					yell: 0.8,
				}),
			],
			[
				0.56,
				benched({
					lean: 22,
					nod: 8,
					shN: -2,
					elN: 100,
					abN: 12,
					onKneeF: 1,
					yell: 0.7,
				}),
			],
			[
				0.8,
				benched({
					lean: 14,
					nod: -2,
					shN: 24,
					elN: 70,
					abN: 14,
					onKneeF: 1,
					grin: 1,
				}),
			],
			[1, benched({ lean: 10, grin: 0.6 })],
		],
	},
	// Thrown back in his chair by one of theirs (a dunk, a three), his arms
	// up, shouting - then grinning.
	benchJolt: {
		kind: "act",
		n: 8,
		keys: [
			[0, ON_BENCH],
			[
				0.22,
				benched({
					lean: -10,
					nod: -12,
					shN: 140,
					elN: 40,
					abN: 30,
					shF: 140,
					elF: 40,
					abF: 30,
					yell: 1,
				}),
			],
			[0.6, benched({ lean: 4, grin: 1, shN: 40, elN: 60, shF: 40, elF: 60 })],
			[1, benched({ grin: 1 })],
		],
	},
	// The other team's: his hands up on his head, sat back; or his head
	// dropped, his hands on his knees.
	benchHead: {
		kind: "act",
		n: 12,
		keys: [
			[0, ON_BENCH],
			[
				0.16,
				benched({ lean: -10, nod: -14, onHeadN: 1, onHeadF: 1, yell: 0.3 }),
			],
			[0.7, benched({ lean: -12, nod: -10, onHeadN: 1, onHeadF: 1 })],
			[1, benched({ lean: -4, onHeadN: 0.15, onHeadF: 0.15 })],
		],
	},
	benchDrop: {
		kind: "act",
		n: 10,
		keys: [
			[0, ON_BENCH],
			[0.2, benched({ lean: 26, nod: 24, onKneeN: 1, onKneeF: 1 })],
			[0.75, benched({ lean: 28, nod: 26, onKneeN: 1, onKneeF: 1 })],
			[1, benched({ lean: 20, nod: 4, onKneeN: 0.6, onKneeF: 0.6 })],
		],
	},
	// A three: his arm up, three fingers up.
	benchThree: {
		kind: "act",
		n: 10,
		keys: [
			[0, benched({ lean: 8 })],
			[
				0.18,
				benched({
					lean: 0,
					nod: -10,
					shN: 150,
					elN: 30,
					abN: 22,
					onKneeF: 1,
					yell: 0.6,
				}),
			],
			[
				0.7,
				benched({
					lean: 2,
					nod: -6,
					shN: 156,
					elN: 24,
					abN: 18,
					onKneeF: 1,
					grin: 1,
				}),
			],
			[1, benched({ lean: 8, grin: 0.6 })],
		],
	},
	// Pointing out at the man who did it (a charge he took, a basket).
	benchPoint: {
		kind: "act",
		n: 10,
		keys: [
			[0, benched({ lean: 8 })],
			[
				0.18,
				benched({
					lean: 14,
					nod: -6,
					shN: 84,
					elN: 8,
					abN: 8,
					onKneeF: 1,
					yell: 0.7,
				}),
			],
			[
				0.62,
				benched({
					lean: 12,
					nod: -4,
					shN: 90,
					elN: 6,
					abN: 6,
					onKneeF: 1,
					grin: 1,
				}),
			],
			[1, benched({ lean: 8, grin: 0.6 })],
		],
	},
	// A block: his arm swung down through the air, swatting it away - get
	// that out of here - and again.
	benchSwat: {
		kind: "act",
		n: 12,
		keys: [
			[0, benched({ lean: 8 })],
			[
				0.14,
				benched({
					lean: 0,
					nod: -8,
					shN: 140,
					elN: 40,
					abN: 22,
					onKneeF: 1,
					yell: 0.8,
				}),
			],
			[
				0.3,
				benched({
					lean: 20,
					nod: 6,
					shN: 36,
					elN: 18,
					abN: 12,
					onKneeF: 1,
					yell: 1,
				}),
			],
			[
				0.46,
				benched({
					lean: 8,
					nod: -4,
					shN: 104,
					elN: 36,
					abN: 18,
					onKneeF: 1,
					yell: 0.6,
				}),
			],
			[
				0.6,
				benched({
					lean: 18,
					nod: 4,
					shN: 30,
					elN: 24,
					abN: 10,
					onKneeF: 1,
					grin: 1,
				}),
			],
			[1, benched({ lean: 10, grin: 0.6 })],
		],
	},
	// A foul called on his team: his hands out by his hips, palms up -
	// what? - and his head shaken, turned to the man next to him.
	benchProtest: {
		kind: "act",
		n: 12,
		keys: [
			[0, benched({ lean: 8 })],
			[
				0.18,
				benched({
					lean: 4,
					nod: -8,
					shN: 30,
					elN: 80,
					abN: 38,
					shF: 30,
					elF: 80,
					abF: 38,
					yell: 0.7,
				}),
			],
			[
				0.42,
				benched({
					lean: 2,
					nod: -6,
					twist: 8,
					shN: 34,
					elN: 74,
					abN: 44,
					shF: 34,
					elF: 74,
					abF: 44,
					yell: 0.5,
				}),
			],
			[
				0.62,
				benched({
					lean: 10,
					nod: 4,
					twist: -6,
					shN: 24,
					elN: 72,
					abN: 26,
					shF: 24,
					elF: 72,
					abF: 26,
				}),
			],
			[0.8, benched({ lean: 14, nod: 6, twist: 4 })],
			[1, benched({ lean: 10 })],
		],
	},
	// A travel called on the other team: his fists rolled over each other in
	// front of him, the official's signal - grinning.
	benchTravel: {
		kind: "act",
		n: 12,
		keys: [
			[0, benched({ lean: 8 })],
			...[0.16, 0.26, 0.36, 0.46, 0.56, 0.66].map((u, i): [number, Pose] => [
				u,
				benched({
					lean: 12,
					nod: -4,
					shN: i % 2 ? 46 : 62,
					elN: i % 2 ? 116 : 104,
					abN: 10,
					shF: i % 2 ? 62 : 46,
					elF: i % 2 ? 104 : 116,
					abF: 10,
					grin: 0.7,
				}),
			]),
			[0.84, benched({ lean: 10, grin: 1 })],
			[1, benched({ lean: 8, grin: 0.5 })],
		],
	},
	// A dead ball: his arms up over his head, stretching, and down; his
	// hands down over his face, wiping it.
	benchStretch: {
		kind: "act",
		n: 12,
		keys: [
			[0, ON_BENCH],
			[
				0.28,
				benched({
					lean: -10,
					nod: -10,
					shN: 172,
					elN: 8,
					abN: 6,
					shF: 172,
					elF: 8,
					abF: 6,
				}),
			],
			[
				0.55,
				benched({
					lean: -14,
					nod: -14,
					shN: 176,
					elN: 4,
					abN: 14,
					shF: 176,
					elF: 4,
					abF: 14,
				}),
			],
			[0.8, benched({ lean: -6, shN: 40, elN: 60, shF: 40, elF: 60 })],
			[1, ON_BENCH],
		],
	},
	benchWipe: {
		kind: "act",
		n: 10,
		keys: [
			[0, ON_BENCH],
			[0.22, benched({ lean: 16, nod: 14, faceN: 1, faceF: 1, faceHi: 1 })],
			[0.5, benched({ lean: 18, nod: 16, faceN: 1, faceF: 1, faceHi: 0.1 })],
			[0.7, benched({ lean: 14, nod: 8, faceN: 0.4, faceF: 0.4, faceHi: 0 })],
			[1, benched({ lean: 12 })],
		],
	},
	// A drink: down beside his chair for his bottle, up to his mouth, his
	// head back, and down again (the bottle in his hand from the bottom of
	// the reach to the bottom of it again - see benchHeld.ts).
	benchDrink: {
		kind: "act",
		n: 16,
		keys: [
			[0, ON_BENCH],
			[0.14, BENCH_REACH_DOWN],
			[0.24, { ...BENCH_REACH_DOWN, lean: 42, shN: 2, elN: 6 }],
			[0.42, benched({ lean: -2, nod: -18, drinkN: 1, onKneeF: 1 })],
			[0.64, benched({ lean: -6, nod: -26, drinkN: 1, onKneeF: 1 })],
			[
				0.76,
				benched({
					lean: 16,
					nod: 4,
					drinkN: 0.25,
					shN: 30,
					elN: 60,
					onKneeF: 1,
				}),
			],
			[0.86, { ...BENCH_REACH_DOWN, lean: 42, shN: 2, elN: 6 }],
			[0.94, BENCH_REACH_DOWN],
			[1, ON_BENCH],
		],
	},
	// His towel: back over his shoulder for it off his chair, wiping his
	// face with it in both hands, and back over his shoulder with it (in his
	// hand from the back of his chair to the back of it again - see
	// benchHeld.ts).
	benchTowel: {
		kind: "act",
		n: 18,
		keys: [
			[0, ON_BENCH],
			[0.13, BENCH_REACH_BACK],
			[0.21, { ...BENCH_REACH_BACK, twist: -34, shN: -48, elN: 58 }],
			[0.34, benched({ lean: 16, nod: 14, faceN: 1, faceF: 1, faceHi: 0.9 })],
			[0.46, benched({ lean: 22, nod: 20, faceN: 1, faceF: 1, faceHi: 0.15 })],
			[0.58, benched({ lean: 20, nod: 18, faceN: 1, faceF: 1, faceHi: 0.8 })],
			[0.68, benched({ lean: 18, nod: 12, faceN: 1, faceF: 1, faceHi: 0.2 })],
			[0.8, { ...BENCH_REACH_BACK, twist: -34, shN: -48, elN: 58 }],
			[0.9, BENCH_REACH_BACK],
			[1, ON_BENCH],
		],
	},
	// Up out of his chair for a big one of theirs (see benchLife.ts): his
	// arms up wide, shouting; pointing out at the man who did it; a fist
	// pumped; clapping; his hands on his head - can you believe it.
	benchUpArms: {
		kind: "act",
		n: 10,
		keys: [
			[0, stood({})],
			[
				0.16,
				stood({
					shN: 160,
					elN: 20,
					abN: 30,
					shF: 160,
					elF: 20,
					abF: 30,
					yell: 1,
					nod: -10,
					lean: -4,
				}),
			],
			[
				0.5,
				stood({
					shN: 168,
					elN: 10,
					abN: 24,
					shF: 150,
					elF: 30,
					abF: 30,
					yell: 0.8,
				}),
			],
			[
				0.8,
				stood({
					shN: 150,
					elN: 30,
					abN: 30,
					shF: 165,
					elF: 12,
					abF: 26,
					yell: 0.5,
					grin: 1,
				}),
			],
			[1, stood({ grin: 1 })],
		],
	},
	benchUpPoint: {
		kind: "act",
		n: 10,
		keys: [
			[0, stood({})],
			[
				0.16,
				stood({
					shN: 95,
					elN: 6,
					abN: 2,
					wrN: -6,
					shF: 30,
					elF: 40,
					yell: 1,
					lean: 4,
				}),
			],
			[
				0.65,
				stood({ shN: 100, elN: 4, shF: 36, elF: 50, yell: 0.7, grin: 0.5 }),
			],
			[1, stood({ grin: 1 })],
		],
	},
	// "Let's go!": down in a crouch, both fists pulled in to his hips,
	// shouting; then one punched up over his head and shaken.
	benchUpFist: {
		kind: "act",
		n: 14,
		keys: [
			[0, stood({})],
			[
				0.14,
				stood({
					kneeN: 18,
					kneeF: 18,
					lean: 14,
					nod: 6,
					shN: -10,
					elN: 96,
					abN: 18,
					shF: -10,
					elF: 96,
					abF: 18,
					yell: 1,
				}),
			],
			[
				0.32,
				stood({
					kneeN: 22,
					kneeF: 22,
					lean: 18,
					nod: 10,
					shN: -14,
					elN: 92,
					abN: 16,
					shF: -14,
					elF: 92,
					abF: 16,
					yell: 1,
				}),
			],
			[
				0.48,
				stood({
					kneeN: 6,
					kneeF: 6,
					lean: 0,
					nod: -10,
					shN: 164,
					elN: 24,
					abN: 16,
					shF: 20,
					elF: 84,
					abF: 14,
					yell: 0.9,
				}),
			],
			[
				0.6,
				stood({
					nod: -8,
					shN: 156,
					elN: 40,
					abN: 16,
					shF: 20,
					elF: 84,
					yell: 0.8,
				}),
			],
			[
				0.72,
				stood({
					nod: -8,
					shN: 166,
					elN: 20,
					abN: 16,
					shF: 20,
					elF: 84,
					yell: 0.7,
				}),
			],
			[0.88, stood({ shN: 40, elN: 70, abN: 14, shF: 20, elF: 60, grin: 1 })],
			[1, stood({ grin: 1 })],
		],
	},
	benchUpClap: {
		kind: "act",
		n: 10,
		keys: [
			[0, stood({})],
			...claps(stood({ grin: 1, lean: 2 }), 4, 0.06, 0.86, 0.85, -0.2),
			[1, stood({ grin: 1 })],
		],
	},
	benchUpHead: {
		kind: "act",
		n: 10,
		keys: [
			[0, stood({})],
			[0.16, stood({ onHeadN: 1, onHeadF: 1, nod: -14, yell: 0.8, lean: -4 })],
			[0.7, stood({ onHeadN: 1, onHeadF: 1, nod: -8, grin: 1 })],
			[1, stood({ grin: 1 })],
		],
	},
	// A three: both arms up, three fingers up on each hand.
	benchUpThree: {
		kind: "act",
		n: 10,
		keys: [
			[0, stood({})],
			[
				0.16,
				stood({
					shN: 158,
					elN: 26,
					abN: 30,
					shF: 158,
					elF: 26,
					abF: 30,
					yell: 1,
					nod: -10,
					lean: -4,
				}),
			],
			[
				0.5,
				stood({
					shN: 166,
					elN: 16,
					abN: 24,
					shF: 166,
					elF: 16,
					abF: 24,
					yell: 0.8,
					nod: -8,
				}),
			],
			[
				0.8,
				stood({
					shN: 150,
					elN: 30,
					abN: 28,
					shF: 150,
					elF: 30,
					abF: 28,
					grin: 1,
				}),
			],
			[1, stood({ grin: 1 })],
		],
	},
	// A block: up, his arm swung down through the air - get that out of here.
	benchUpSwat: {
		kind: "act",
		n: 12,
		keys: [
			[0, stood({})],
			[
				0.14,
				stood({
					lean: -2,
					nod: -10,
					shN: 160,
					elN: 30,
					abN: 20,
					shF: 40,
					elF: 60,
					yell: 0.9,
				}),
			],
			[
				0.3,
				stood({
					lean: 16,
					nod: 6,
					kneeN: 10,
					kneeF: 10,
					shN: 30,
					elN: 16,
					abN: 12,
					shF: 30,
					elF: 60,
					yell: 1,
				}),
			],
			[
				0.48,
				stood({
					lean: 2,
					nod: -6,
					shN: 120,
					elN: 34,
					abN: 18,
					shF: 34,
					elF: 60,
					yell: 0.6,
				}),
			],
			[
				0.62,
				stood({
					lean: 12,
					nod: 2,
					shN: 32,
					elN: 22,
					abN: 12,
					shF: 30,
					elF: 60,
					grin: 1,
				}),
			],
			[1, stood({ grin: 1 })],
		],
	},
	// A foul called on his team, a close one late: up, his hands out, palms
	// up - what was that? - and then on his head.
	benchUpProtest: {
		kind: "act",
		n: 12,
		keys: [
			[0, stood({})],
			[
				0.16,
				stood({
					lean: 2,
					nod: -10,
					shN: 34,
					elN: 74,
					abN: 44,
					shF: 34,
					elF: 74,
					abF: 44,
					yell: 1,
				}),
			],
			[
				0.4,
				stood({
					lean: 0,
					nod: -8,
					twist: 10,
					shN: 40,
					elN: 66,
					abN: 50,
					shF: 40,
					elF: 66,
					abF: 50,
					yell: 0.8,
				}),
			],
			[0.62, stood({ nod: -12, onHeadN: 1, onHeadF: 1, yell: 0.4 })],
			[0.84, stood({ nod: 4, lean: 4, onHeadN: 0.3, onHeadF: 0.3 })],
			[1, stood({})],
		],
	},
	// Up for a big one with the man next to him (to his right; his left, the
	// other way round): arms up, then turned to him, slapping hands up high
	// between them - and down.
	benchUpFive: {
		kind: "act",
		n: 12,
		keys: [
			[0, stood({})],
			[
				0.2,
				stood({
					shN: 155,
					elN: 25,
					abN: 28,
					shF: 150,
					elF: 30,
					abF: 30,
					yell: 1,
					nod: -10,
					lean: -3,
				}),
			],
			[
				0.4,
				stood({
					shN: FIVE_UP.sh - 8,
					elN: 26,
					abN: FIVE_UP.ab + 8,
					shF: 70,
					elF: 60,
					abF: 20,
					yell: 0.8,
					nod: -8,
					twist: FIVE_UP.twist * 0.7,
					tilt: FIVE_UP.tilt,
					tuck: FIVE_UP.tuck * 0.7,
				}),
			],
			[
				FIVE_AT,
				stood({
					shN: FIVE_UP.sh,
					elN: FIVE_UP.el,
					abN: FIVE_UP.ab,
					shF: 56,
					elF: 60,
					abF: 18,
					yell: 0.6,
					nod: -6,
					twist: FIVE_UP.twist,
					tilt: FIVE_UP.tilt,
					tuck: FIVE_UP.tuck,
				}),
			],
			[
				0.64,
				stood({
					shN: FIVE_UP.sh - 18,
					elN: 30,
					abN: FIVE_UP.ab + 10,
					shF: 44,
					elF: 60,
					abF: 16,
					grin: 1,
					twist: FIVE_UP.twist * 0.6,
				}),
			],
			[0.84, stood({ shN: 50, elN: 60, abN: 20, shF: 30, elF: 50, grin: 1 })],
			[1, stood({ grin: 1 })],
		],
	},
	// His towel waved over his head (in his hand all through it - see
	// benchHeld.ts): his arm up with it, swung side to side, his other hand
	// up too.
	benchUpTowel: {
		kind: "act",
		n: 14,
		keys: [
			[0, stood({})],
			[
				TOWEL_WAVE.from,
				stood({
					shN: 166,
					elN: 22,
					abN: 24,
					shF: 110,
					elF: 40,
					abF: 30,
					yell: 0.9,
					nod: -10,
					lean: -4,
				}),
			],
			...sameEverywhere(towelWave),
			[
				0.92,
				stood({
					shN: 120,
					elN: 40,
					abN: 26,
					shF: 70,
					elF: 50,
					abF: 24,
					grin: 1,
				}),
			],
			[1, stood({ grin: 1 })],
		],
	},
	// Dribble moves, one bounce each (see CROSS_FRONT): the ball leaving his
	// right hand, or his left.
	crossFrontR: { kind: "act", n: 8, keys: CROSS_FRONT },
	crossFrontL: { kind: "act", n: 8, keys: mirrorKeys(CROSS_FRONT) },
	crossFrontWideR: { kind: "act", n: 8, keys: CROSS_FRONT_WIDE },
	crossFrontWideL: { kind: "act", n: 8, keys: mirrorKeys(CROSS_FRONT_WIDE) },
	crossLegsR: { kind: "act", n: 8, keys: CROSS_LEGS },
	crossLegsL: { kind: "act", n: 8, keys: mirrorKeys(CROSS_LEGS) },
	crossBackR: { kind: "act", n: 8, keys: CROSS_BACK },
	crossBackL: { kind: "act", n: 8, keys: mirrorKeys(CROSS_BACK) },
	crossLegsLowR: { kind: "act", n: 8, keys: CROSS_LEGS_LOW },
	crossLegsLowL: { kind: "act", n: 8, keys: mirrorKeys(CROSS_LEGS_LOW) },
	crossBackWrapR: { kind: "act", n: 8, keys: CROSS_BACK_WRAP },
	crossBackWrapL: { kind: "act", n: 8, keys: mirrorKeys(CROSS_BACK_WRAP) },
	dribbleInOutR: { kind: "act", n: 8, keys: IN_OUT },
	dribbleInOutL: { kind: "act", n: 8, keys: mirrorKeys(IN_OUT) },
	dribbleInOutBigR: { kind: "act", n: 8, keys: IN_OUT_BIG },
	dribbleInOutBigL: { kind: "act", n: 8, keys: mirrorKeys(IN_OUT_BIG) },
}));

// The dribble moves, by move and the hand the ball leaves - each with his
// whole body in it, his hands included (no bounce of the dribbling arm laid
// over it).
export type DribbleMove = "front" | "legs" | "back";
export const moveAnim = (move: DribbleMove, from: Hand): AnimName =>
	move === "legs"
		? from === "R"
			? "crossLegsR"
			: "crossLegsL"
		: move === "back"
			? from === "R"
				? "crossBackR"
				: "crossBackL"
			: from === "R"
				? "crossFrontR"
				: "crossFrontL";
const MOVES = new Set<string>([
	"crossFrontR",
	"crossFrontL",
	"crossFrontWideR",
	"crossFrontWideL",
	"crossLegsR",
	"crossLegsL",
	"crossBackR",
	"crossBackL",
	"crossLegsLowR",
	"crossLegsLowL",
	"crossBackWrapR",
	"crossBackWrapL",
]);
export const isMove = (anim: string): boolean => MOVES.has(anim);
// And his own way of each move: some men sell the crossover harder, get
// lower through their legs, wrap it tighter behind their back.
const OWN_MOVE: Partial<Record<AnimName, [number, AnimName]>> = {
	crossFrontR: [38, "crossFrontWideR"],
	crossFrontL: [38, "crossFrontWideL"],
	crossLegsR: [39, "crossLegsLowR"],
	crossLegsL: [39, "crossLegsLowL"],
	crossBackR: [40, "crossBackWrapR"],
	crossBackL: [40, "crossBackWrapL"],
};
export const moveWith = (anim: AnimName, pid: number): AnimName => {
	const own = OWN_MOVE[anim];
	return own && styleUnit(pid, own[0]) < 0.35 ? own[1] : anim;
};

export type AnimName = keyof typeof ANIMS;

// Up off both feet, his legs hang loose under him - not held out straight
// down like a pencil: each heel drawn up this much at the most (degrees, his
// right and his left), and his thighs brought up with them (see hangs). Not
// in the moves' own keys, whose knees say how high his hips ride and so
// where his hands are (see skeleton).
const HANGS: Partial<Record<AnimName, [number, number, number?]>> = {
	dunk: [22, 30, 4],
	dunk1: [22, 30, 4],
	dunk1Wing: [22, 30, 4],
	dunkPump: [22, 30, 4],
	dunkPump1: [22, 30, 4],
	windmill: [22, 30, 4],
	dunk360: [22, 30, 4],
	tomahawk: [22, 30, 4],
	tomahawkTwo: [22, 30, 4],
	dunkKnee: [24, 0],
	powerLayup: [20, 26],
	rebound: [16, 14],
	board: [16, 14],
	boardOne: [16, 14],
	boardHigh: [16, 14],
	tip: [0, 12],
	block: [18, 16],
	tipShot: [18, 16],
	blockSwat: [18, 16],
	blockTwo: [18, 16],
	contest: [18, 20],
	contestTwo: [18, 20],
	contestFace: [18, 20],
};
for (const [name, [n, f, raise]] of Object.entries(HANGS) as [
	AnimName,
	[number, number, number?],
][]) {
	const a: Anim = ANIMS[name];
	if (a.kind === "act") {
		a.keys = hangs(a.keys, n, f, raise);
	}
}
export type ActKeys = [number, Pose][];
// A DUNK'S KEYS AS HE GOES UP FOR IT AND COMES DOWN: off the one foot or both
// (see Act.oneFoot), hung on the rim or not, his from a pass or a lob he meets
// up there (see Act.thrownUp). (Its own, in ANIMS, off both and
// hung on; the rest made the first time one is wanted.)
const dunkWays = new Map<string, ActKeys>();
export const dunkKeysOf = (
	anim: AnimName,
	oneFoot: boolean | undefined,
	hung: boolean,
	thrownUp = false,
): ActKeys => {
	const a: Anim = ANIMS[anim];
	const own = a.kind === "act" ? a.keys : [];
	if (!(anim in DUNK_MOVES) || (hung && !oneFoot && !thrownUp)) {
		return own;
	}
	const id = `${anim} ${oneFoot ? 1 : 2} ${hung ? "on" : "off"}${thrownUp ? " lob" : ""}`;
	let keys = dunkWays.get(id);
	if (!keys) {
		keys = hangs(
			dunkKeys(anim as DunkName, oneFoot === true, hung, thrownUp),
			...(HANGS[anim] ?? [0, 0]),
		);
		dunkWays.set(id, keys);
	}
	return keys;
};

export const animFrames = (anim: AnimName): number => ANIMS[anim].n;

export const poseFor = (anim: AnimName, frame: number): Pose => {
	const a: Anim = ANIMS[anim];
	if (a.kind === "act") {
		return keyedPose(a.keys, a.n > 1 ? frame / (a.n - 1) : 0);
	}
	return a.pose(frame);
};

// Running, he leaves the floor between strides - walking, he rolls up onto
// his toes: how high his lower ankle is (feet) at a point through the
// stride.
export const bounceAt = (anim: AnimName, phase: number): number =>
	isGait(anim) ? gaitLift(anim, phase) : 0;
// How high his hips ride (feet, a typical man's) at a point through a
// stride, its steps so much of their whole length (see shortSteps) - rising
// and falling as smoothly as a body's do each step - lowest over the foot
// down running, highest over it walking (see hipsAt) - whichever of his
// stride picture's legs is the lower just then.
// (Longer strides than a full one, on toward the next gait up's.)
// (Running on steps of his own, each foot down `duty` of his stride, not
// his stride picture's share of it: lowest halfway through his own time on
// each foot, highest halfway through his own time in the air between - as
// round over the one as under the other, however short he is up: not thrown
// up and dropped again inside two frames.)
export const strideHips = (
	anim: AnimName,
	phase: number,
	len?: readonly [number, number],
	duty?: number,
): number | undefined => {
	const mode = gaitModeOf(anim);
	if (!mode || !isGait(mode)) {
		return undefined;
	}
	const k = len ? (len[0] + len[1]) / 2 : 1;
	const g = GAITS[mode];
	const here = ridesAt(
		g,
		phase,
		bobFor(g, k) * (g.duty >= 0.5 ? WALK_RIDE_BOB : 1),
		duty,
	);
	const up = RUNS_UP[mode];
	return k > 1 && up
		? here + (ridesAt(GAITS[up], phase, 1, duty) - here) * towardUp(mode, up, k)
		: here;
};
// Running on steps of his own (each foot down where a runner's is, a little
// out in front as it lands and well back as it leaves - see
// possession/footsteps.ts UNDER_RUN), he runs taller than his stride's
// picture has him and springs higher off each step: as people run, up off
// an all but straight leg, his knee bent no more than about 45 degrees
// over the foot under him, his hips 2 inches or so higher between steps
// than over it - not sat down in his legs, gliding along at one height.
const RIDE_UP = 0.08;
const RIDE_BOB = 1.5;
// (A jog springs higher still for its stride: NBA men on film rise and fall
// more trotting and jogging than running hard - see bobFor.)
const RIDE_BOB_JOG = 1.9;
// How much of his stride's rise and fall his hips keep on steps so much of
// its whole length: walking, as much as his steps are long - running, most
// of it, however short: a man trotting springs up off each step as high as
// he does running, or higher (NBA men on film, fit a rise and fall a step:
// 0.25 ft trotting and jogging, 0.2 running hard).
const RUN_BOB_KEEP = 0.6;
// (Walking on his own steps, his legs reach for each foot themselves - his
// hips come down onto each step for that, see reachFeet - so only this much
// of his stride picture's own rise and fall on top: not both, his hips
// dropping 3 inches a step where a walking man's go 2.)
const WALK_RIDE_BOB = 0.4;
const bobFor = (g: Gait, k: number): number =>
	k >= 1 ? 1 : g.duty < 0.5 ? RUN_BOB_KEEP + (1 - RUN_BOB_KEEP) * k : k;
// (Nothing made for it: asked several times a man, a frame.)
const ridesAt = (
	g: Gait,
	phase: number,
	bob: number,
	duty: number | undefined,
): number => {
	const runs = g.duty < 0.5 && g.bob > 0;
	const most =
		g.bob * bob * (runs ? (g === GAITS.jog ? RIDE_BOB_JOG : RIDE_BOB) : 1);
	const down =
		g.duty >= 0.5 || duty === undefined ? g.duty : Math.min(0.5, duty);
	return hipsBy(g.hips + (runs ? RIDE_UP : 0), most, down, phase);
};

// The pose partway through an animation - an act from start (0) to finish
// (1), a cycle or loop through one turn - blended between its key frames, so
// a body moves smoothly instead of stepping frame to frame.
export const poseAt = (anim: AnimName, phase: number): Pose =>
	moveAt(ANIMS[anim], phase);

// A MOVE AS A BODY MAKES IT: the same keys, but each joint easing into
// one and on out of it - not turning at one speed to it and then, all at
// once, at another to the next (a machine's way of moving: see keyed). An
// act's keys on a smooth curve (see keyedSmooth), a loop's frames round and
// round on one (see loopSmooth); a cycle's strides were always written
// smooth.
export const poseNow = (anim: AnimName, phase: number): Pose => {
	const a = ANIMS[anim];
	if (a.kind === "loop") {
		return loopSmooth(a, phase);
	}
	return moveAt(a, phase, a.kind === "act");
};

// A loop's frames on a smooth curve round and round through them: each
// angle at each frame going the way the frames either side have it (or
// still, at the far end of a swing - never on past a frame), so a sway or
// a bounce flows rather than ticking from one frame to the next.
const loopCurves = new WeakMap<
	object,
	{
		slopes: Pose[];
		moves: (keyof Pose)[][];
		frames: Pose[];
	}
>();
const loopSmooth = (
	a: { n: number; pose: (i: number) => Pose },
	phase: number,
): Pose => {
	const n = a.n;
	let c = loopCurves.get(a);
	if (!c) {
		const frames = Array.from({ length: n }, (_, i) => a.pose(i));
		const slopes = frames.map((f, i) => {
			const prev = frames[(i - 1 + n) % n]!;
			const next = frames[(i + 1) % n]!;
			const m = { ...f };
			for (const k of Object.keys(f) as (keyof Pose)[]) {
				const d0 = f[k] - prev[k];
				const d1 = next[k] - f[k];
				m[k] =
					d0 * d1 <= 0
						? 0
						: Math.sign(d1) *
							Math.min(
								(Math.abs(d0) + Math.abs(d1)) / 2,
								3 * Math.min(Math.abs(d0), Math.abs(d1)),
							);
			}
			return m;
		});
		const moves = frames.map((f, i) =>
			movesOver(f, frames[(i + 1) % n]!, slopes[i]!, slopes[(i + 1) % n]!),
		);
		c = { frames, slopes, moves };
		loopCurves.set(a, c);
	}
	const p = (((phase % 1) + 1) % 1) * n;
	const i = Math.min(n - 1, Math.floor(p));
	const t = p - i;
	const p0 = c.frames[i]!;
	const p1 = c.frames[(i + 1) % n]!;
	const m0 = c.slopes[i]!;
	const m1 = c.slopes[(i + 1) % n]!;
	const h00 = (2 * t - 3) * t * t + 1;
	const h10 = ((t - 2) * t + 1) * t;
	const h01 = (3 - 2 * t) * t * t;
	const h11 = (t - 1) * t * t;
	const out = { ...p0 };
	for (const k of c.moves[i]!) {
		out[k] = h00 * p0[k] + h10 * m0[k] + h01 * p1[k] + h11 * m1[k];
	}
	return out;
};

// Any sport's move partway through: an act's keys run through straight from
// one to the next, or (`smooth`) on a smooth curve (see keyedSmooth); a
// cycle's frames written as continuous strides (the court's), or not
// (`frames`: blended one to the next, as a loop's are); a still one as it
// is.
export const moveAt = (
	a: MoveDef,
	phase: number,
	smooth = false,
	frames = false,
): Pose => {
	if (a.kind === "still") {
		return a.pose;
	}
	if (a.kind === "act") {
		const u = Math.min(1, Math.max(0, phase));
		return smooth ? keyedSmooth(a.keys, u) : keyedPose(a.keys, u);
	}
	const p = (((phase % 1) + 1) % 1) * a.n;
	if (a.kind === "cycle" && !frames) {
		// Cycles are written as continuous strides.
		return a.pose(p);
	}
	const i0 = Math.floor(p);
	return lerpPose(a.pose(i0), a.pose((i0 + 1) % a.n), p - i0);
};

// SHORT, QUICK STEPS.
//
// Getting going from a standstill, or pulling up to one, a man takes short
// quick steps - his legs never stuck partway through one long stride while
// he glides off, or slowly finishing it as he stops. Each gait has a beat
// its steps keep up even going slowly (strides a second); below the pace
// that makes a full stride at that beat, each stride is that much shorter:
// his legs swing that much less about how they stand with a foot down under
// him (his arms, swinging free, about how they hang on average), and he is
// up off the floor that much less - though a foot up still clears it.
//
// The beats are a player's: on the run never under about 2.7 steps a
// second, however easy the pace (2.8 driving with it, 2.9 flat out);
// backpedaling 2.6, sliding with his man 2.8; walking 1.8. Slower than
// that, his legs turning over at a jog as if wading, the game looks slowed
// down even at its real speed.
const STEP_BEAT: Partial<Record<AnimName, number>> = {
	sprint: 1.45,
	run: 1.4,
	jog: 1.35,
	walk: 0.9,
	dribble: 1.4,
	dribbleWalk: 0.95,
	carry: 0.9,
	drift: 0.85,
	back: 1.3,
	slide: 1.4,
};
// The beat (strides a second; nothing, for steps that keep none).
export const stepBeat = (anim: AnimName): number => STEP_BEAT[anim] ?? 0;
// How long his strides are going at pace v (feet a second), as a share of a
// full one.
export const stepLength = (anim: AnimName, v: number): number => {
	const beat = STEP_BEAT[anim];
	const a: Anim = ANIMS[anim];
	return beat === undefined || a.kind !== "cycle"
		? 1
		: Math.min(1, Math.max(0, v) / (beat * a.stride));
};
const gaitModeOf = (anim: AnimName): GaitMode | undefined =>
	STEP_BEAT[anim] === undefined
		? undefined
		: anim === "back" || anim === "slide"
			? "backpedal"
			: (anim as GaitMode);
// Where each leg is through its own stride (0 as its foot comes down, see
// legAt) `ph` through his - a backpedal's run backward - and how much of a
// stride a foot is down; nothing, for steps that are not a gait's.
export const legPhases = (
	anim: AnimName,
	ph: number,
): { r: number; l: number; duty: number; back: boolean } | undefined => {
	const mode = gaitModeOf(anim);
	if (!mode) {
		return undefined;
	}
	const back = anim === "back";
	const q = back ? -ph : ph;
	return { r: frac(q), l: frac(q + 0.5), duty: GAITS[mode].duty, back };
};
// EACH LEG ON ITS OWN STEPS. His stride's beat (`ph`) is his right foot's,
// from one time it comes down to the next - his arms swing to it, his hips
// rise and fall to it. But each leg's own picture goes through its stride
// as its own foot does on the floor: down for as long as that foot is down
// (0 to 1 of the way through its time down), then swung through for as
// long as it is up (1 to 2) - right, left. (A walk's legs drawn on a
// stride's beat as a walk has it, down three-fifths of it, put a leg's
// picture still down behind him while his foot is already up swinging
// through on steps down less long than that, then threw it through in a
// frame or two; and a left leg half a beat on from the right is not where
// a left foot stepping on its own time is.)
export type LegClock = readonly [number | undefined, number | undefined];
// (Only gaits drawn forward, each leg through its stride as he goes: not a
// backpedal or a walk backward, run back through theirs.)
const clockedGait = (anim: AnimName): GaitMode | undefined => {
	const mode = gaitModeOf(anim);
	return mode && isGait(mode) && mode !== "backpedal" && mode !== "backWalk"
		? mode
		: undefined;
};
// Where a leg is through its stride (see legAt), `x` along its own steps.
const onClock = (g: Gait, x: number): number =>
	x < 1 ? g.duty * Math.max(0, x) : g.duty + (1 - g.duty) * Math.min(1, x - 1);
// Each leg's stride picture moved on (or back) from where `ph` has it to
// where its own steps have it - on top of whatever else the pose does to
// his legs.
export const legsOnClock = (
	q: Pose,
	anim: AnimName,
	ph: number,
	clock: LegClock | undefined,
): Pose => {
	const mode = clock ? clockedGait(anim) : undefined;
	if (!mode) {
		return q;
	}
	const g = GAITS[mode];
	let out = q;
	const leg = (
		x: number | undefined,
		phi: number,
		hip: "hipN" | "hipF",
		knee: "kneeN" | "kneeF",
		toe: "toeN" | "toeF",
	) => {
		if (x === undefined) {
			return;
		}
		const to = onClock(g, x);
		if (Math.abs(to - phi) < 1e-9) {
			return;
		}
		const was = legAt(mode, phi);
		const now = legAt(mode, to);
		if (out === q) {
			out = { ...q };
		}
		out[hip] += now.hip - was.hip;
		out[knee] = Math.max(0, out[knee] + now.knee - was.knee);
		out[toe] = Math.min(1, Math.max(0, out[toe] + now.toe - was.toe));
	};
	leg(clock![0], frac(ph), "hipN", "kneeN", "toeN");
	leg(clock![1], frac(ph + 0.5), "hipF", "kneeF", "toeF");
	return out;
};
// (Each leg's phase as legPhases has it - on its own steps, if it has them.)
const clockedPhases = (
	anim: AnimName,
	ph: number,
	clock: LegClock | undefined,
): ReturnType<typeof legPhases> => {
	const legs = legPhases(anim, ph);
	const mode = legs && clock ? clockedGait(anim) : undefined;
	if (!legs || !mode) {
		return legs;
	}
	const g = GAITS[mode];
	return {
		...legs,
		r: clock![0] === undefined ? legs.r : onClock(g, clock![0]),
		l: clock![1] === undefined ? legs.l : onClock(g, clock![1]),
	};
};
// A gait's pose on average through a stride: what his free arms swing about.
const meanPoses = new Map<AnimName, Pose>();
const MEAN_SAMPLES = 24;
const meanPose = (anim: AnimName): Pose => {
	let m = meanPoses.get(anim);
	if (!m) {
		const qs = Array.from({ length: MEAN_SAMPLES }, (_, i) =>
			poseNow(anim, i / MEAN_SAMPLES),
		);
		const out = { ...qs[0]! };
		for (const k of Object.keys(out) as (keyof Pose)[]) {
			out[k] = qs.reduce((sum, q) => sum + q[k], 0) / MEAN_SAMPLES;
		}
		m = out;
		meanPoses.set(anim, m);
	}
	return m;
};
// A leg with its foot down right under his hips, as a gait has it.
const underHips = new Map<GaitMode, Leg>();
const underHip = (mode: GaitMode): Leg => {
	let leg = underHips.get(mode);
	if (!leg) {
		const g = GAITS[mode];
		leg = legAt(mode, g.ahead * g.duty);
		underHips.set(mode, leg);
	}
	return leg;
};
// THE RUNNING GAITS AS ONE: a jog, a run and a sprint are one way of going,
// fit to motion capture at three paces - and real runners go between them
// smoothly, each stride longer, each foot down a shorter share of it, the
// knee driven higher and the arms working harder the faster they go (Dorn,
// Schache & Pandy 2012: a foot down 0.32 of a stride at 11.5 ft/s, 0.28 at
// 17, 0.25 at 22.8). So a stride longer than a full one of a jog or a run
// is that gait's that far of the way to the next one up's: by the time it
// is as long as a sprint's, it is a sprint's. (Not the run's own swing
// stretched further about his hips - a lunge, his feet far apart and his
// hips dropped between them - nor its steps quickening to keep up.)
const RUNS_UP: Partial<Record<GaitMode, GaitMode>> = {
	jog: "run",
	run: "sprint",
};
// (Any other gait's strides stretch about his hips no further than this.)
const STRETCH_MOST = 1.1;
// The longest stride a gait's steps take (of a full one): on a jog or a
// run, the next one up's - and longer than that, he is on the next one up.
export const lenMost = (anim: AnimName): number => {
	const mode = gaitModeOf(anim);
	const up = mode && RUNS_UP[mode];
	return up ? GAITS[up].stride / GAITS[mode].stride : STRETCH_MOST;
};
// How far toward the next gait up a stride `len` long is (0 to 1).
const towardUp = (mode: GaitMode, up: GaitMode, len: number): number =>
	Math.min(
		1,
		Math.max(
			0,
			((len - 1) * GAITS[mode].stride) /
				(GAITS[up].stride - GAITS[mode].stride),
		),
	);
// A leg `phi` through a stride `w` of the way from one gait to the next one
// up: each gait's leg the same share of the way through its time down, or
// its swing, as this one's is through its own (each foot down as long as
// the two gaits' make it, between them) - mixed.
const legToward = (
	mode: GaitMode,
	up: GaitMode,
	phi: number,
	w: number,
): Leg => {
	const a = GAITS[mode].duty;
	const b = GAITS[up].duty;
	const d = a + (b - a) * w;
	const on = (duty: number) =>
		phi < d ? (phi / d) * duty : duty + ((phi - d) / (1 - d)) * (1 - duty);
	const p = legAt(mode, on(a));
	const q = legAt(up, on(b));
	return {
		hip: p.hip + (q.hip - p.hip) * w,
		knee: p.knee + (q.knee - p.knee) * w,
		z: p.z + (q.z - p.z) * w,
		toe: p.toe + (q.toe - p.toe) * w,
	};
};
// (And all of him above his legs, the same way: his lean, his arms.)
const UPPER: (keyof Pose)[] = [
	"lean",
	"shN",
	"elN",
	"abN",
	"shF",
	"elF",
	"abF",
	"twist",
];
const SWING_ARMS: (keyof Pose)[] = [
	"shN",
	"elN",
	"abN",
	"shF",
	"elF",
	"abF",
	"twist",
];
// (His arms swing with his stride only when they are free: not on the ball,
// nor held in his stance.)
const FREE_ARMS = new Set<AnimName>(["sprint", "run", "jog", "walk"]);
// (Dribbling on one of those strides, his hand on the ball is laid on once
// its arms are worked out - see dribbleOver - not worked on with them: the
// arm reaching down to the ball flung two and a half times as far from
// where a jog's swing hangs, his hand thrown a foot and a half and back in
// a frame.)
export const swingsFree = (anim: AnimName): boolean => FREE_ARMS.has(anim);
// On steps of his own, his arms work harder than his stride pictures have
// them (fit to men in motion capture running a track, arms held in): as NBA
// men's do on film - the upper arm through some 60 degrees a step jogging,
// 75 running, near 100 sprinting, the elbow a little more open - and on
// short steps, a trot, still swinging most of that (ARMS_KEEP; walking,
// only as much as his steps are long).
const ARMS_UP: Partial<Record<GaitMode, number>> = {
	walk: 1.35,
	jog: 2.5,
	run: 1.9,
	sprint: 1,
};
const ARMS_KEEP = 0.5;
const FULL: [number, number] = [1, 1];
const ELBOW_OPEN: Partial<Record<GaitMode, number>> = { jog: 12, run: 12 };
const ARM_KEYS: (keyof Pose)[] = ["shN", "elN", "abN", "shF", "elF", "abF"];
// (How much of his stride picture's arm swing he swings, on steps so much
// of its whole length.)
const armsFor = (mode: GaitMode, k: number): number =>
	(ARMS_UP[mode] ?? 1) *
	(GAITS[mode].duty < 0.5 ? ARMS_KEEP + (1 - ARMS_KEEP) * k : k);
// (A foot up still clears the floor, however short the step: through the
// middle of its swing his knee keeps this much more of its lift, and his
// hip a little of its drive.)
const KNEE_KEEP = 0.6;
const HIP_KEEP = 0.2;
// On steps of his own, running, his knee driven up further through its
// swing than his stride pictures have it (fit to men in motion capture on
// a track), his heel folded in under it as far again: as NBA men's on film,
// whose thighs part some 10 to 15 degrees further than the pictures' at the
// same steps a second and the same step. Most of it where his thigh is out
// furthest in front of him (DRIVE_AT through the swing), none as the foot
// comes up off the floor or down onto it.
const DRIVE: Partial<Record<GaitMode, number>> = {
	jog: 10,
	run: 10,
	sprint: 6,
};
const DRIVE_AT = 0.7;
const DRIVE_POW = sameLog(0.5) / sameLog(DRIVE_AT);
const driveAt = (s: number): number =>
	s <= 0 || s >= 1 ? 0 : Math.sin(Math.PI * pow(s, DRIVE_POW));
// And on steps of his own, running, his heel folded up behind him less than
// his stride pictures have it (fit to men in motion capture on a track):
// NBA men on film jogging and running the floor swing each leg through with
// the foot kept low, its knee bent - past the first HEEL_FROM degrees - this
// much less than the pictures' all through the swing (easing in and out
// over its first and last HEEL_EDGE): two-fifths less jogging, a third less
// running or pushing the ball up the floor, a little less flat out. (Their
// ankles off the floor as film has them, not kicked up to the knee behind
// them every step.)
const HEEL_LOW: Partial<Record<GaitMode, number>> = {
	jog: 0.4,
	run: 0.35,
	dribble: 0.35,
	sprint: 0.15,
};
const HEEL_FROM = 20;
const HEEL_EDGE = 0.05;
const heelAt = (s: number): number => {
	const a = Math.min(1, Math.max(0, s / HEEL_EDGE));
	const b = Math.min(1, Math.max(0, (1 - s) / HEEL_EDGE));
	return a * a * (3 - 2 * a) * b * b * (3 - 2 * b);
};
// Each leg through its swing, as a lift (0 with its foot down).
const swingLift = (phi: number, duty: number, back: boolean): number =>
	phi < duty
		? 0
		: Math.sin((Math.PI * (back ? 1 - phi : phi - duty)) / (1 - duty));
// (A foot up on its toes as he pushes off, on a shorter step: its ankle goes
// on over them by the step, and it takes more of the heel's way up than that
// to have it there - it goes further on the further up it is. See heelUp.)
const heelBy = (k: number): number => k * (1.5 - 0.5 * k);
// His pose with each leg's stride that share of a full one - right, left -
// `ph` through his strides.
// (Degrees more at his knees, a slide's push steps the most they lengthen
// by, with his feet together - and less, spread.)
const REACH_SIT = 30;
const REACH_STAND = 5;
// (`own`: how far he is on steps of his own, 0 to 1 - the new possession
// sim's men, as his legs go to his planned feet - his arms working as
// ARMS_UP has them.)
export const shortSteps = (
	q: Pose,
	anim: AnimName,
	len0: [number, number] | undefined,
	ph: number,
	own = 0,
	// (Each leg on its own steps - see LegClock.)
	clock?: LegClock,
): Pose => {
	const len = len0 ?? (own > 0 && FREE_ARMS.has(anim) ? FULL : undefined);
	// (A slide, quick: each push spreads his feet further - see reachOf - and
	// he sits down lower into it, his knees bent the more as his feet come
	// together and straightening as they spread, so his hips stay level.)
	if (len && anim === "shuffle") {
		const spread = (q.wide - SLIDE_NARROW) / (SLIDE_STRIDE / 2);
		const bend =
			(len[0] - 1) * (REACH_SIT - (REACH_SIT + REACH_STAND) * spread ** 2);
		return {
			...q,
			wide: SLIDE_NARROW + (q.wide - SLIDE_NARROW) * len[0],
			kneeN: q.kneeN + bend,
			kneeF: q.kneeF + bend,
		};
	}
	const mode = gaitModeOf(anim);
	// (Strides longer than a full one, too - a man whose own beat makes them
	// so: see possession/gait.ts - on toward the next gait up, or, on any
	// other, his legs swinging a little further about his hips.)
	if (!len || !mode) {
		return q;
	}
	const legs = clockedPhases(anim, ph, clock)!;
	const n = underHip(mode);
	const up = RUNS_UP[mode];
	const out = { ...q };
	const leg = (
		hip: "hipN" | "hipF",
		knee: "kneeN" | "kneeF",
		toe: "toeN" | "toeF",
		phi: number,
		k: number,
	) => {
		if (k > 1 && up) {
			// (As the gaits between have it - kept as much off them as this
			// pose was: a man's own carry, say.)
			const was = legAt(mode, phi);
			const now = legToward(mode, up, phi, towardUp(mode, up, k));
			out[hip] = q[hip] + now.hip - was.hip;
			out[knee] = Math.max(0, q[knee] + now.knee - was.knee);
			out[toe] = Math.min(1, Math.max(0, q[toe] + now.toe - was.toe));
		} else {
			const lift = swingLift(phi, legs.duty, legs.back);
			const kh = k + (1 - k) * HIP_KEEP * lift;
			const kk = k + (1 - k) * KNEE_KEEP * lift;
			out[hip] = n.hip + (q[hip] - n.hip) * kh;
			out[knee] = Math.max(0, n.knee + (q[knee] - n.knee) * kk);
			out[toe] = Math.min(1, q[toe] * heelBy(k));
		}
		// (Toward the next gait up as far as his stride is, the drive too -
		// and its foot up when that gait's would be.)
		const w = k > 1 && up ? towardUp(mode, up, k) : 0;
		const drive =
			own > 0 && !legs.back
				? (DRIVE[mode] ?? 0) +
					(up ? ((DRIVE[up] ?? 0) - (DRIVE[mode] ?? 0)) * w : 0)
				: 0;
		const duty = up
			? GAITS[mode].duty + (GAITS[up].duty - GAITS[mode].duty) * w
			: legs.duty;
		if (drive > 0 && phi > duty) {
			const d = drive * own * driveAt((phi - duty) / (1 - duty));
			out[hip] += d;
			out[knee] += d;
		}
		const low =
			own > 0 && !legs.back
				? (HEEL_LOW[mode] ?? 0) +
					(up ? ((HEEL_LOW[up] ?? 0) - (HEEL_LOW[mode] ?? 0)) * w : 0)
				: 0;
		if (low > 0 && phi > duty && out[knee] > HEEL_FROM) {
			const s = (phi - duty) / (1 - duty);
			const cut = (out[knee] - HEEL_FROM) * low * own * heelAt(s);
			out[knee] -= cut;
			// (Its foot hanging that much less toes down, as legAt has it -
			// square with his shin: his toes not dug down through the floor
			// swinging by.)
			out[toe] = Math.max(0, out[toe] - (cut / POINT) * Math.min(1, s / 0.2));
		}
	};
	leg("hipN", "kneeN", "toeN", legs.r, len[0]);
	leg("hipF", "kneeF", "toeF", legs.l, len[1]);
	const both = (len[0] + len[1]) / 2;
	out.toe = Math.min(1, q.toe * both);
	if (both > 1 && up) {
		const w = towardUp(mode, up, both);
		const was = gaitPose(mode, ph);
		const now = gaitPose(up, ph);
		for (const k of UPPER) {
			out[k] = q[k] + (now[k] - was[k]) * w;
		}
		if (FREE_ARMS.has(anim) && own > 0) {
			const a = meanPose(anim);
			const b = meanPose(up as AnimName);
			const gain =
				1 +
				(armsFor(mode, 1) + (armsFor(up, 1) - armsFor(mode, 1)) * w - 1) * own;
			for (const k of ARM_KEYS) {
				const m = a[k] + (b[k] - a[k]) * w;
				out[k] = m + (out[k] - m) * gain;
			}
			const open =
				((ELBOW_OPEN[mode] ?? 0) +
					((ELBOW_OPEN[up] ?? 0) - (ELBOW_OPEN[mode] ?? 0)) * w) *
				own;
			out.elN -= open;
			out.elF -= open;
		}
	} else if (FREE_ARMS.has(anim)) {
		const m = meanPose(anim);
		const gain = both + (armsFor(mode, both) - both) * own;
		for (const k of SWING_ARMS) {
			out[k] = m[k] + (q[k] - m[k]) * (k === "twist" ? both : gain);
		}
		out.elN -= (ELBOW_OPEN[mode] ?? 0) * own;
		out.elF -= (ELBOW_OPEN[mode] ?? 0) * own;
	}
	return out;
};
// How high off the floor short steps take him (see bounceAt): his lower
// foot's height - a foot down, up on its toes as it pushes off.
export const shortLift = (
	anim: AnimName,
	len: [number, number],
	ph: number,
): number => {
	const mode = gaitModeOf(anim);
	if (!mode) {
		return 0;
	}
	const legs = legPhases(anim, ph)!;
	const up = RUNS_UP[mode];
	const high = (phi: number, k: number) =>
		k > 1 && up
			? Math.max(0, legToward(mode, up, phi, towardUp(mode, up, k)).z)
			: Math.max(0, legAt(mode, phi).z) *
				(heelBy(k) +
					(1 - heelBy(k)) * KNEE_KEEP * swingLift(phi, legs.duty, legs.back));
	return Math.min(high(legs.r, len[0]), high(legs.l, len[1]));
};

// Which frame of an animation shows at a moment: an act by how far through it
// is, a cycle by how far the body has run, a loop by the clock.
export const actFrame = (anim: AnimName, u: number): number => {
	const n = ANIMS[anim].n;
	return Math.min(n - 1, Math.max(0, Math.floor(u * n)));
};
export const cycleFrame = (anim: AnimName, feet: number): number => {
	const a: Anim = ANIMS[anim];
	const stride = a.kind === "cycle" ? a.stride : 5;
	return Math.floor((feet / stride) * a.n) % a.n;
};
export const loopFrame = (anim: AnimName, ms: number, phase = 0): number => {
	const a: Anim = ANIMS[anim];
	const fps = a.kind === "loop" ? a.fps : 2;
	return Math.floor((ms / 1000) * fps + phase) % a.n;
};

// A player's build, in feet: an athlete's, in true proportion - long legs, a
// lean torso only a little wider at the chest than at the waist, lean limbs -
// but for his head, a little big, so his face still reads from up in the
// stands. Height drives
// everything, a little exaggerated so a seven-footer towers over a
// six-footer; girth comes from his weight for his height, so a 250-pound
// center is long and lean and a 250-pound forward is thick.
export type Body = {
	H: number;
	hipH: number;
	ankleH: number;
	thigh: number;
	shin: number;
	foot: number;
	torso: number;
	neck: number;
	headR: number;
	// A head drawn flat (faces.js's drawing laid over him - see figure.ts
	// drawHeadAt): its radius, if not headR (see Proportions `drawnHead`).
	drawnR?: number;
	upper: number;
	fore: number;
	shoulderW: number;
	hipW: number;
	depth: number;
	thighR: number;
	kneeR: number;
	calfR: number;
	ankleR: number;
	upperR: number;
	foreR: number;
	handR: number;
	// (Feet: see Proportions.)
	shoulderDrop: number;
	// HIS OWN BUILD, where it is known (see Physique): how much muscle is on
	// him (0 lean, 1 as strong as they come - his arms, legs, chest and
	// shoulders shaped by it, see sculpt.ts buildsOf), and how thick his
	// middle is for his chest (1 as his girth has it).
	muscle?: number;
	belly?: number;
	// How far what he wears stands off his thigh, over his knee (feet): an
	// official's or a coach's trousers made as cloth (see crew.ts
	// crewBody), or a player's street clothes (see Court3D.tsx) - a hand on
	// his knee rests on them, not in them, and sat down his arms folded or
	// his hands clasped low.
	over?: number;
};

export const DEFAULT_HGT = 78;
export const DEFAULT_WEIGHT = 215;
// The league's typical build, as a body mass index.
const DEFAULT_BMI = 24.6;

// How thick he is for his height: 1 for a typical build. (Out of the shared
// powers wherever it is asked - see sameMath.ts: a typical man's body is
// worked out as the scripts load, before any game is staged.)
export const girthOf = (hgt: number, weight: number): number => {
	const bmi = (703 * weight) / (hgt * hgt);
	return Math.min(1.28, Math.max(0.84, samePow(bmi / DEFAULT_BMI, 0.9)));
};

// HOW HE IS PROPORTIONED: each part as a share of `H`, his height near enough
// (see standsOf; the widths and thicknesses of them times his girth too).
export type Proportions = {
	ankle: number;
	thigh: number;
	shin: number;
	foot: number;
	torso: number;
	neck: number;
	head: number;
	upper: number;
	fore: number;
	shoulderW: number;
	hipW: number;
	depth: number;
	thighR: number;
	kneeR: number;
	calfR: number;
	ankleR: number;
	upperR: number;
	foreR: number;
	hand: number;
	// How far under the top of his torso his shoulders' joints are (a
	// cartoon's just under it).
	shoulderDrop?: number;
	// A head drawn flat (faces.js's drawing laid over him, not his head with
	// depth), how big, if not `head`: a flat drawing reads smaller than a
	// head with depth the same size, so it is drawn bigger - its chin where
	// his is (see figure.ts drawnMiddle).
	drawnHead?: number;
	// How much bigger the head is on a man bigger all over, of as much as he
	// is (all of it, if not said): a center a foot taller than a guard has a
	// head hardly bigger, on a longer neck.
	headGrows?: number;
	// How tall he stands, as a share of `H`, if that is not what his parts
	// add up to (see standsOf): a head drawn bigger than life is as much over
	// his own crown as it is under his own chin.
	stands?: number;
};
// A cartoon athlete: a big head - a fifth of him - on a short neck, over a
// lean body. (What every sport's men were to begin with; football's are
// built from it still - see field3d/body.ts.)
export const CARTOON: Proportions = {
	ankle: 0.0549,
	thigh: 0.215,
	shin: 0.1801,
	foot: 0.15,
	torso: 0.27,
	neck: 0.05,
	head: 0.1,
	upper: 0.14,
	fore: 0.115,
	shoulderW: 0.1,
	hipW: 0.054,
	depth: 0.104,
	thighR: 0.043,
	kneeR: 0.03,
	calfR: 0.033,
	ankleR: 0.025,
	upperR: 0.032,
	foreR: 0.027,
	hand: 0.036,
};
// A BASKETBALL PLAYER, AS A REAL ONE MEASURES. Every length is a pro's: how
// high his joints are and how long his bones, off the draft combine's own
// measures (how tall he is in his shoes, how far he reaches across and up)
// and a tall lean man's build between them - as shares of how tall he stands
// in his shoes, which is `H` itself (see `stands`). On a man of 6'6", 79 and
// a quarter inches in his shoes: his ankle's joint 4.1 inches up, his knee's
// 24, his hip's 43.2, his shoulder's 64; an upper arm of 12.8 and a forearm
// of 12.7. So where his hands get to - the rim, the ball, another man's, his
// own knees - is where a man's do, and nothing that goes by his bones needs
// to make up for them.
//
// ALL BUT HIS HEAD, a quarter bigger than life so that his face reads from
// up in the stands (Alex, 2027-01-02): 12.1 inches from crown to chin for a
// real one's 9.7, half the rest of it over his own crown and half under his
// own chin. His face is drawn a little bigger than headR: crown to chin is
// 2.45 headR. (His neck's thickness, his long hair's fall and his shade
// follow this head - see neck.ts neckPieces, tools/hair/groom_long.py.)
export const ATHLETE: Proportions = {
	ankle: 0.0518,
	shin: 0.25104,
	thigh: 0.24227,
	foot: 0.1416,
	torso: 0.2845,
	neck: 0.03753,
	head: 0.06232,
	headGrows: 0.48,
	stands: 1,
	// (Drawn flat, a sixth bigger than one with depth, so his face reads:
	// Alex 2026-12-17.)
	drawnHead: 0.07273,
	upper: 0.16088,
	fore: 0.1596,
	hand: 0.0392,
	shoulderW: 0.0978,
	hipW: 0.0442,
	// (Through and round him, where the mesh of him is not asked: as it is.)
	depth: 0.104,
	thighR: 0.047,
	kneeR: 0.029,
	calfR: 0.033,
	ankleR: 0.0203,
	upperR: 0.0295,
	foreR: 0.0245,
};
// A MAN DRAWN AS ONE (see meshBody.ts): the court's own player, his body's
// mesh built on the athlete's skeleton (see tools/court3d-body), so he is
// in proportion as the sculpted man is.
export const MESH_BUILD: Proportions = ATHLETE;
// WHAT ELSE IS KNOWN OF HIM, beyond how tall he is and what he weighs (see
// ratings.ts physiqueOf) - each 0 to 1, a half the league's ordinary man:
// how strong he is, and how quick and springy.
//
// His height sets how tall he stands and his weight how thick he is for it
// (see girthOf). These say what that weight is made of. Two men the same
// height and weight: the stronger carries it across his shoulders and
// chest and in his arms and legs, over a trimmer middle; the weaker, round
// his middle. An athlete's legs have more on them and his waist less.
// (Never how long any of him is: see ATHLETE.)
export type Physique = {
	strength?: number;
	athletic?: number;
};
const half = (x: number | undefined) =>
	Math.min(1, Math.max(0, x ?? 0.5)) - 0.5;
//
// HOW TALL HE STANDS. As tall as he is listed, in his shoes: stood up
// straight, the top of his head (his skull's - his hair is over that) is his
// listed height and his soles off the floor, however he is proportioned -
// the parts of him are shares of `H`, and added up from the floor to his
// crown they come to standsOf(p) of it. So a 6'6" man's head is 3 ft 5 under
// the rim, and a head or a leg made longer or shorter is taken up by the
// rest of him, never by how tall he is. (Where the head drawn is bigger than
// his own, all of him that is his own stands as high as it does, and `stands`
// says so: the drawn one's crown is that much over it.)
//
// (Inches a basketball shoe's sole has him up off the floor.)
const SOLES = 1.25;
// (His face is drawn bigger than headR: its crown this many headR over his
// head's middle.)
const CROWN_OVER = 1.375;
export const standsOf = (p: Proportions): number =>
	p.stands ??
	p.ankle + p.shin + p.thigh + p.torso + p.neck + p.head * (1 + CROWN_OVER);
// (Where things lie on a hand - the ball on his palm, his fingers round it -
// is measured in heights, on one this much of his: by how big his own is.)
export const HAND_MADE = 0.036;
export const handBy = (b: Pick<Body, "handR">): number => b.handR / HAND_MADE;
export const bodyOf = (
	hgt = DEFAULT_HGT,
	weight = DEFAULT_WEIGHT,
	p: Proportions = ATHLETE,
	ph?: Physique,
): Body => {
	const H = (hgt + SOLES) / 12 / standsOf(p);
	const g = girthOf(hgt, weight);
	const m = half(ph?.strength);
	const a = half(ph?.athletic);
	// (His head for his height: see headGrows. What it is smaller by, his
	// neck is longer, his crown as high.)
	const by = hgt / DEFAULT_HGT;
	const k = (1 + (p.headGrows ?? 1) * (by - 1)) / by;
	return {
		H,
		hipH: H * (p.ankle + p.thigh + p.shin),
		ankleH: H * p.ankle,
		thigh: H * p.thigh,
		shin: H * p.shin,
		foot: H * p.foot,
		torso: H * p.torso,
		neck: H * (p.neck + p.head * (1 - k) * (1 + CROWN_OVER)),
		headR: H * p.head * k,
		...(p.drawnHead !== undefined ? { drawnR: H * p.drawnHead * k } : {}),
		upper: H * p.upper,
		fore: H * p.fore,
		shoulderW: H * p.shoulderW * g * (1 + 0.06 * m),
		hipW: H * p.hipW * g * (1 - 0.06 * m),
		depth: H * p.depth * g * (1 + 0.08 * m),
		thighR: H * p.thighR * g * (1 + 0.14 * m + 0.05 * a),
		kneeR: H * p.kneeR * g,
		calfR: H * p.calfR * g * (1 + 0.12 * m + 0.07 * a),
		ankleR: H * p.ankleR,
		upperR: H * p.upperR * g * (1 + 0.18 * m),
		foreR: H * p.foreR * g * (1 + 0.12 * m),
		handR: H * p.hand,
		shoulderDrop: H * (p.shoulderDrop ?? 0.022),
		...(ph
			? {
					muscle: m + 0.5,
					// (A heavy man's middle most of all: his weight is there, or
					// it is not.)
					belly: 1 - 0.2 * m - 0.08 * a - 0.5 * Math.max(0, g - 1) * m,
				}
			: {}),
	};
};

// (A typical man's, made once: what a leg's reach is worked out on when no
// man's own is given - asked for many times a frame. Never changed.)
let typical: Body | undefined;
const typicalBody = (): Body => (typical ??= bodyOf());

// AN OVERHEAD PASS, HOW HIGH. How high the ball is in the hands of a man
// of his build (`b`) - between them - as he lets one go up over the top,
// and as he takes one up high (CATCH_HIT of the way through his catch),
// and how high the top of his head is stood up (see CROWN_OVER), feet.
const handsUp = (b: Body, q: Pose): number => {
	const sk = skeleton(b, q);
	return (sk.armR.end.u + sk.armL.end.u) / 2;
};
// Where his hands are (feet: ahead of his feet, to his side, up), a man of
// build `b` this far (0 to 1) through `anim` - as its keys have them, stood:
// what a ball in them is let go from or caught at (see solid.ts). (Worked out
// once a fiftieth of the way through.)
const handsSpots = new WeakMap<Body, Map<string, V3>>();
export const handsSpot = (b: Body, anim: AnimName, phase: number): V3 => {
	let m = handsSpots.get(b);
	if (!m) {
		m = new Map();
		handsSpots.set(b, m);
	}
	const k = Math.round(Math.min(1, Math.max(0, phase)) * 50);
	const key = `${anim}:${k}`;
	let h = m.get(key);
	if (h === undefined) {
		const sk = skeleton(b, poseNow(anim, k / 50));
		const R = sk.armR.end;
		const L = sk.armL.end;
		h = { f: (R.f + L.f) / 2, s: (R.s + L.s) / 2, u: (R.u + L.u) / 2 };
		m.set(key, h);
	}
	return h;
};
// How high things are on a man of build `b` stood up straight, feet: the top
// of his head, the middle of it, his shoulders.
export const stoodHeights = (
	b: Body = typicalBody(),
): { crown: number; head: number; shoulders: number } => {
	const up = b.hipH + b.torso;
	const head = up + b.neck + b.headR;
	return {
		crown: head + CROWN_OVER * b.headR,
		head,
		shoulders: up - b.shoulderDrop,
	};
};
const overheads = new WeakMap<
	Body,
	{ let: number; caught: number; crown: number }
>();
export const overheadHeights = (
	b: Body = typicalBody(),
): { let: number; caught: number; crown: number } => {
	let h = overheads.get(b);
	if (!h) {
		h = {
			let: handsUp(b, poseAt("passOverhead", OVERHEAD_LET)),
			caught: handsUp(b, poseAt("catchHigh", 0.45)),
			crown: skeleton(b, pose({})).head.u + CROWN_OVER * b.headR,
		};
		overheads.set(b, h);
	}
	return h;
};

// A raised arm's cartoon stretch, over its own length (see stretchOf).
export const STRETCH = 0.16;

// How high he reaches standing, arms straight up - shoulders, arms at a
// raised arm's stretch, hand (feet).
export const standingReach = (b: Body): number =>
	b.ankleH +
	b.thigh +
	b.shin +
	b.torso -
	b.shoulderDrop +
	(b.upper + b.fore) * (1 + STRETCH) +
	b.handR * 2.2;

// A point on the body: f forward, s to his left, u up - feet, with his feet
// on the floor at the origin.
export type V3 = { f: number; s: number; u: number };
// (Of a leg, how its foot lies - see footLies: his toes up off the way his
// foot goes, radians, bent on the ball of it - `tip` where they come to; and
// how much his sole is down on the floor, level on it, 0 to 1. None said:
// neither.)
export type Limb = {
	root: V3;
	mid: V3;
	end: V3;
	tip?: V3;
	toes?: number;
	sole?: number;
};
export type Skeleton = {
	pelvis: V3;
	chest: V3;
	head: V3;
	// Right (the shooting hand, the dribbling hand) and left.
	legR: Limb;
	legL: Limb;
	armR: Limb;
	armL: Limb;
	// (See Pose.lines.)
	lines?: number;
	// (How far up his shoulders are with his arms already, his right and his left, feet:
	// see Pose.girdle.)
	risen?: readonly [number, number];
};

export const v3 = (f: number, s: number, u: number): V3 => ({ f, s, u });

// Side to side the other way round: his left for his right.
const flipV = (v: V3): V3 => v3(v.f, -v.s, v.u);
const flipLimb = (l: Limb): Limb => ({
	root: flipV(l.root),
	mid: flipV(l.mid),
	end: flipV(l.end),
	...(l.tip ? { tip: flipV(l.tip) } : {}),
	...(l.toes ? { toes: l.toes } : {}),
	...(l.sole ? { sole: l.sole } : {}),
});
// His skeleton the other way round - the skeleton of his pose the other way
// round (see mirror).
export const mirrorSkeleton = (sk: Skeleton): Skeleton => ({
	pelvis: flipV(sk.pelvis),
	chest: flipV(sk.chest),
	head: flipV(sk.head),
	legR: flipLimb(sk.legL),
	legL: flipLimb(sk.legR),
	armR: flipLimb(sk.armL),
	armL: flipLimb(sk.armR),
	lines: sk.lines,
	risen: sk.risen && [sk.risen[1], sk.risen[0]],
});

// His upper body turned on his hips (see Pose): a point of it carried round
// his spine by the twist, then tipped to his side by the tilt - `w` of the
// way (his chest all of it, his hips none) - and there, `up` his back (feet),
// his ribs bent over on it (sideBend), where that is staying put. Or,
// `back`, undone.
export type UpperTurn = Pick<Pose, "lean" | "twist" | "tilt" | "sideBend">;
export const isTurned = (q: UpperTurn) =>
	q.twist !== 0 || q.tilt !== 0 || q.sideBend !== 0;
export const turnUpper = (
	q: UpperTurn,
	pelvis: V3,
	up: number,
	w = 1,
	back = false,
) => {
	const t = newTurn();
	const turns = turnSums(q, up, w, back, t);
	return (p: V3): V3 =>
		turns ? turnInto(pelvis, t, back, p.f, p.s, p.u, v3(0, 0, 0)) : p;
};
// (Its sines and cosines - his lean, the twist, the tilt so far with the bend
// on it - and how far the bend has him to the side and up, into `o`; and
// whether it turns him at all. Worked out once for every point it carries
// round: see turnInto.)
export const newTurn = () => new Float64Array(8);
export const turnSums = (
	q: UpperTurn,
	up: number,
	w: number,
	back: boolean,
	o: Float64Array,
): boolean => {
	const rad = Math.PI / 180;
	const L = q.lean * rad;
	const tw = q.twist * rad * w * (back ? -1 : 1);
	const tilts = q.tilt * rad * w;
	const over = (q.tilt + q.sideBend) * rad * w;
	o[0] = Math.sin(L);
	o[1] = Math.cos(L);
	o[2] = Math.cos(tw);
	o[3] = Math.sin(tw);
	o[4] = Math.cos(over);
	o[5] = back ? -Math.sin(over) : Math.sin(over);
	if (q.sideBend === 0) {
		o[6] = 0;
		o[7] = 0;
	} else {
		const high = up * o[1]!;
		o[6] = high * (Math.sin(tilts) - Math.sin(over));
		o[7] = high * (Math.cos(tilts) - Math.cos(over));
	}
	return !(tw === 0 && tilts === 0 && over === 0);
};
// (A point (pf, ps, pu) so turned, into `o` - nothing made on the way: on a
// phone the page's own time goes on clearing away what each frame made.)
export const turnInto = (
	pelvis: V3,
	t: Float64Array,
	back: boolean,
	pf: number,
	ps: number,
	pu: number,
	o: V3,
): V3 => {
	const df = t[0]!;
	const du = t[1]!;
	const ct = t[2]!;
	const st = t[3]!;
	const cl = t[4]!;
	const sl = t[5]!;
	let f = pf - pelvis.f;
	let s = ps - pelvis.s;
	let u = pu - pelvis.u;
	// (Undone: the tilt first.)
	if (back) {
		s -= t[6]!;
		u -= t[7]!;
		const ts = s * cl + u * sl;
		const tu = -s * sl + u * cl;
		s = ts;
		u = tu;
	}
	// Round the spine (Rodrigues), the spine leaning forward.
	const along = f * df + u * du;
	const rf = f * ct + -du * s * st + df * along * (1 - ct);
	const rs = s * ct + (du * f - df * u) * st;
	const ru = u * ct + df * s * st + du * along * (1 - ct);
	f = rf;
	s = rs;
	u = ru;
	if (!back) {
		const ts = s * cl + u * sl;
		const tu = -s * sl + u * cl;
		s = ts + t[6]!;
		u = tu + t[7]!;
	}
	o.f = pelvis.f + f;
	o.s = pelvis.s + s;
	o.u = pelvis.u + u;
	return o;
};

// Spread wide, his legs angle out from his hips - each bone its own length
// still, so a wide stance sits him lower instead of stretching him.
const inPlane = (len: number, wide: number) =>
	Math.sqrt(Math.max(len * len * 0.3, len * len - wide * wide * 0.25));
// Balanced: a bend at the knees is a bend at the hips too, the way a body
// crouches - so his feet stay under him instead of trailing behind. (How
// far, in degrees at both hips, as far as the pose plants him.)
// A leg's reach down from his hip (feet), bent so far at the hip and knee
// (degrees: the hip from straight down, the knee from straight) with his
// feet so far apart - as skeleton lays it.
export const legDown = (
	hip: number,
	knee: number,
	wide: number,
	b: Body = typicalBody(),
): number => {
	const rad = Math.PI / 180;
	return (
		inPlane(b.thigh, wide) * Math.cos(hip * rad) +
		inPlane(b.shin, wide) * Math.cos((hip - knee) * rad)
	);
};
// The same leg bent (or straightened) at the hip and knee to reach `down`
// below his hip instead, its foot kept as far out in front of him - as far
// as it reaches: [hip, knee].
export const legReachTo = (
	hip: number,
	knee: number,
	wide: number,
	down: number,
	b: Body = typicalBody(),
): [number, number] => {
	const rad = Math.PI / 180;
	const thigh = inPlane(b.thigh, wide);
	const shin = inPlane(b.shin, wide);
	const f = thigh * Math.sin(hip * rad) + shin * Math.sin((hip - knee) * rad);
	const d = Math.min(
		(thigh + shin) * 0.9999,
		Math.max(Math.abs(thigh - shin) + 1e-3, Math.hypot(f, down)),
	);
	const k = Math.acos(
		Math.max(
			-1,
			Math.min(1, (d * d - thigh * thigh - shin * shin) / (2 * thigh * shin)),
		),
	);
	const h =
		Math.atan2(f, Math.sqrt(Math.max(0, d * d - f * f))) +
		Math.atan2(shin * Math.sin(k), thigh + shin * Math.cos(k));
	return [h / rad, k / rad];
};
export const flexOf = (q: Pose, b: Body = typicalBody()): number => {
	if (q.plant === 0) {
		return 0;
	}
	const rad = Math.PI / 180;
	const thigh = inPlane(b.thigh, q.wide);
	const shin = inPlane(b.shin, q.wide);
	const ankleF = (h: number, k: number) =>
		thigh * Math.sin(h * rad) + shin * Math.sin((h - k) * rad);
	const avgF = (d: number) =>
		(ankleF(q.hipN + d, q.kneeN) + ankleF(q.hipF + d, q.kneeF)) / 2;
	let flex = 0;
	for (let i = 0; i < 4; i++) {
		const f0 = avgF(flex);
		const slope = avgF(flex + 1) - f0;
		if (Math.abs(slope) < 1e-6) {
			break;
		}
		flex -= f0 / slope;
	}
	return Math.max(-25, Math.min(25, flex)) * 0.8 * q.plant;
};
// UP OUT OF HIS STANCE, HIS FEET WHERE THEY ARE: his hips up `by` of the way (0
// to 1) to where the nearer of his legs to it is all but straight, each leg bent
// or straightened to its own foot - on the floor, or up off it.
const RISES_TO = 0.985;
export const risenOver = (
	q: Pose,
	by: number,
	b: Body = typicalBody(),
): Pose => {
	const flex = flexOf(q, b);
	const legs = [
		[q.hipN + flex, q.kneeN, q.wide + q.wideN],
		[q.hipF + flex, q.kneeF, q.wide + q.wideF],
	] as const;
	const downs = legs.map(([hip, knee, wide]) => legDown(hip, knee, wide, b));
	let room = Infinity;
	for (const [i, [hip, knee, wide]] of legs.entries()) {
		const thigh = inPlane(b.thigh, wide);
		const shin = inPlane(b.shin, wide);
		const f =
			thigh * Math.sin((hip * Math.PI) / 180) +
			shin * Math.sin(((hip - knee) * Math.PI) / 180);
		const most = (thigh + shin) * RISES_TO;
		room = Math.min(
			room,
			Math.sqrt(Math.max(0, most * most - f * f)) - downs[i]!,
		);
	}
	if (room <= 0) {
		return q;
	}
	const [n, l] = legs.map(([hip, knee, wide], i) =>
		legReachTo(hip, knee, wide, downs[i]! + room * by, b),
	) as [[number, number], [number, number]];
	const up = { ...q, hipN: n[0], kneeN: n[1], hipF: l[0], kneeF: l[1] };
	// (Less what his balance bends him at the hips so - see flexOf -, and that by
	// as much as this takes off them.)
	const bends = Math.max(
		-25,
		Math.min(25, flexOf(up, b) / (1 - 0.8 * q.plant)),
	);
	up.hipN -= bends;
	up.hipF -= bends;
	return up;
};

// Pulled up mid-stride - or stood a moment between one run and the next -
// the foot up off the floor comes down where it is, `w` of the way (0 to 1):
// not left hanging in the air. (The one already down stays as it is.)
export const footDown = (q: Pose, w: number, b: Body = typicalBody()): Pose => {
	if (w <= 0) {
		return q;
	}
	const flex = flexOf(q, b);
	const at = (hip: number, knee: number, wide: number) => {
		const T = inPlane(b.thigh, wide);
		const S = inPlane(b.shin, wide);
		const h = (hip + flex) * RAD;
		const k = (hip + flex - knee) * RAD;
		return {
			f: T * Math.sin(h) + S * Math.sin(k),
			u: -T * Math.cos(h) - S * Math.cos(k),
			T,
			S,
		};
	};
	const n = at(q.hipN, q.kneeN, q.wide + q.wideN);
	const l = at(q.hipF, q.kneeF, q.wide + q.wideF);
	const near = n.u > l.u;
	const up = near ? n : l;
	const down = near ? l : n;
	// (Where it can reach the floor from: reached too far out, it comes in
	// under him as it comes down.)
	const reach = (up.T + up.S) * 0.97;
	const f =
		Math.sign(up.f) *
		Math.min(
			Math.abs(up.f),
			Math.sqrt(Math.max(0, reach * reach - down.u * down.u)),
		);
	const to = legTo(b, f, down.u, up.T, up.S);
	const hip =
		(near ? q.hipN : q.hipF) + (to.hip - flex - (near ? q.hipN : q.hipF)) * w;
	const knee =
		(near ? q.kneeN : q.kneeF) + (to.knee - (near ? q.kneeN : q.kneeF)) * w;
	return near
		? { ...q, hipN: hip, kneeN: knee, toeN: q.toeN * (1 - w) }
		: { ...q, hipF: hip, kneeF: knee, toeF: q.toeF * (1 - w) };
};

// The pose's angles live in the plane he faces along; arms swing out from
// his sides a little (more in a stance), feet spread with the knees.
//
// Strides and footwork are fit to a typical body: a foot down stays put as
// he goes by being as far out in front of his hips as a typical man's would
// be - so a shorter or a taller man's foot is put there too, his knee
// bending to reach it (a leg he stands on; not one tucked up under him,
// sitting or kneeling).
const TYPICAL = bodyOf();
// (How far out in front of his hips a foot can be put, for how far it is
// from them.)
const REACH = 0.94;
// How much of his trunk's lean forward his neck takes back, up to how far
// (degrees): off a hundred NBA men in a game's film, at every pace - 4 of
// every 10, his neck going out in front of him with the rest. (The head on the
// end of it held up level is the top of his neck's: see neck.ts.)
const NECK_BACK = 0.35;
const NECK_BACK_MOST = 16;
// (Over this much lean - degrees, from one to the other - or sat down this
// far at the hips, less and less of it: none at all past them.)
const NECK_BENT = [34, 48] as const;
const NECK_SAT = [60, 80] as const;
// Bent right over - at the ball on the floor, slapping it - he looks down at
// it: his head dropped that much further (degrees) over this much lean, in
// toward his chest, not held out on the end of his neck. (Not with his
// hands on his knees: he looks up from there.)
const NECK_DOWN = 18;
const NECK_DOWN_LEAN = [45, 70] as const;
// WHERE HIS FEET ARE, PLANNED (the new possession sim's men - see
// possession/footsteps.ts): each foot's ankle in his own frame - forward,
// to his left, and how far up off where it stands on the floor - which way
// it points from the way he faces (radians, round to his left positive),
// how far up onto its toes it has rolled (0 to 1), how much his leg goes
// to it rather than where his pose has it (0 to 1), and whether it is down
// on the floor (or swinging through). His legs reach for them (see
// reachFeet).
// (Up in the air with him in a jump, `air`: as high as his pose has it -
// only where it is over the floor is the plan's.)
export type FootAt = {
	f: number;
	s: number;
	lift: number;
	yaw: number;
	roll: number;
	w: number;
	down: boolean;
	air?: boolean;
	// (Up off the floor, and still turned round on its ball, up over its toes and
	// his hips down for it as it had him there: gone only as his legs go over to
	// his jump's, or he is up off it.)
	round?: boolean;
	// (Off the floor already as he left it, going on with him: how far below him
	// the floor is, under 0.)
	along?: number;
	// (Swinging through from one step to the next: how far through, 0 to 1 -
	// and where it comes down and where it came up from, each from under
	// him as he is then, in his own frame, and how much his leg goes there,
	// as w for a foot down - and how much lower his hips ride then than now,
	// a typical man's feet.)
	swing?: number;
	// (`roll`: coming down on its heel, its toes up so far, under 0.)
	// (`deep`: how far down at the hips he has time to come for it, feet - see
	// evaluate.ts deepFor.)
	land?: {
		f: number;
		s: number;
		w: number;
		drop?: number;
		roll?: number;
		deep?: number;
	};
	lifted?: { f: number; s: number; w: number; drop?: number; roll?: number };
	// (Down between two steps: how far he is into leaving it, 0 to 1 - see
	// reachFeet's rolledUp.)
	leave?: number;
	deep?: number;
	// (Down, just: where it came down, from under him as he was then, and
	// how much his hips still give to that, 0 to 1 - see reachFeet.)
	landed?: { f: number; s: number; w: number; drop?: number; roll?: number };
	keep?: number;
	// (How much this step of his is a walking man's, on over it with the other
	// foot still down, 0 to 1 - see KNEE_LAND.)
	walks?: number;
	// (How much his legs go to his feet at all, as w is before a stride's
	// own picture takes a foot swinging through.)
	on?: number;
	// How much of his leg goes as filmed (0 to 1) - and then how far round from
	// straight ahead of his hips his knee is, about the line from his hip to his
	// ankle (radians), not out over the way his foot points.
	// His heel and his hips are where that leg needs them already: see
	// film/chain.ts fitStep.
	film?: number;
	knee?: number;
	// (And how straight that leg is then, of all it could be: 1 dead straight.
	// `hangs`: up off the floor in a jump, nothing for it to stand on, that is how
	// far down his foot is - so far, 0 to 1.)
	straight?: number;
	hangs?: number;
};
// (And how high his hips ride over them - a typical man's, see
// strideHips - and how much of that is so, rather than where his move's own
// legs put them, 0 to 1.)
export type Posed = Pose & {
	// His arms on another man (see HandOn).
	holdOn?: HoldOn;
	feetAt?: readonly [FootAt, FootAt];
	hips?: readonly [number, number];
	// (Gone over to it from something else he did: how much higher his hips
	// are than all that has them, a typical man's, feet - see hipsCarried.)
	carried?: number;
	// Real movement on him (see moves/): a captured man's, as much of him as
	// `w` says, and where he is on the floor - his feet held where they come
	// down (see plant.ts).
	// (And his own arms on it - dribbling, his hand on the beat of the ball -
	// or the one arm saying something, as far into it as it is.)
	moved?: Moved &
		OnFloor & {
			// (His pose the other way round, as a left-hander's hold of the ball is
			// worked out: what moves him is not - see mirrorPosed.)
			flip?: boolean;
			arms?: boolean;
			// (`as`: his arms as they are in another pose of his, that much.)
			arm?: {
				hand: Hand;
				w: number;
				both?: boolean;
				other?: number;
				as?: { posed: Posed; w: number };
				// (Up over him after his shot, and let down from there.)
				up?: boolean;
			};
			// (Leant off a man he would be in: see PlayerState.apart.)
			tip?: readonly [number, number];
			// (The game's own of him, the ball in his hands: they stay where they
			// are in it.)
			was?: Pose;
		};
	// (How far the floor is below him, up in the air, feet - or, less than
	// none, how much higher it is than his feet would be, sat down in a chair
	// lower than his legs are long.)
	up?: number;
	// (His hips this high off the floor, a typical man's, feet - off film, going down
	// and getting up: all of him up or down with them, whatever of him is lowest.)
	hipsAt?: number;
	// A pass taken where it came to him, out to a side of him or not (0 to 1):
	// not pulled in to the middle of him as he holds one of his own (see
	// moves/catch.ts).
	taken?: number;
};
// (Sunk at the hips no further than this, feet, to reach a foot planned
// further out than his legs go - and less again, back to none, as it goes
// SINK_FADE further out along the floor than that gets him to: not let all
// the way down for a foot all but out of reach, and then thrown back up
// the frame it is - a foot going away from under him at a run is a few
// inches further out every frame, his hips as far down for it as his leg
// is long. A foot behind him he is pushing off, up on its toes, and no
// further down than SINK_BEHIND for it: it leaves the floor, his hips not
// let right down to keep it there.)
const SINK_MOST = 0.7;
const SINK_FADE = 0.8;
const SINK_BEHIND = 0.35;
// (Nor further than this for one he is on his way off, whichever way he goes
// off it: out of reach of it with his heel up, he is gone off it - let down
// for it he is thrown back up the frame it comes up.)
const SINK_LEAVING = 0.12;
// (Nothing of that all at once: into what a leg needs of him, and into as far
// as he comes, rounded over this much either side, feet - his hips going
// smoothly from one leg's to the other's, not off the end of the one in a
// frame. Three times as many jolts of a man's hips as now came of that.)
const SINK_TOP = 0.14;
// (A runner comes down onto his step too, his knee giving under him: he keeps
// this much of what a walking man keeps of it - see evaluate.ts LOAD_MS.)
const KEPT_RUN = 0.7;
// (And up off the floor with him in a jump, eased out of what he was down
// for a foot as he goes up this far, feet - not thrown up out of it the
// frame he leaves the floor - and back down into it as he lands.)
const SINK_AIR = 0.4;
// (Up on its toes no further than this, degrees, to reach a foot down
// behind him.)
const ROLL_REACH = 65;
// (A foot just up off the floor still that far up over its toes, easing off
// it over this share of its swing.)
const LIFT_ROLL_OUT = 0.3;
// (A foot is behind him, all of it, this far back of his hip, feet - and his
// leg his feet's to reach with, not his move's, from this much of the way.)
const ROLL_BEHIND = 0.4;
// (Up over its toes just as far as gets his leg to it, to this near (feet):
// a look or two short of that, his foot was as far up as it goes instead, his
// ankle thrown up behind him in a frame and dropped again in the next.)
const REACHED = 0.002;
// (No further up than ROLL_PER degrees a foot it is short. A foot behind him,
// pointing his way, comes ROLL_HELPS nearer, feet, right up over its toes: its
// ankle up, and on toward him. Pointing off the other way, as he backs off it,
// or out to the side, it comes next to none, and an inch short was all the way
// up onto them in one frame: so it goes up only as much of the way as it gets
// him nearer, of that. What that leaves, the foot gives, drawn along after him
// - see softReach.)
const ROLL_PER = 200;
const ROLL_HELPS = 0.6;
const ROLL_FROM = 0.8;
const LAND_ROLL_IN = 0.3;
// (And let down toward a foot coming down before it lands, over the last
// of its swing - this share of it: his weight dropping onto it as it
// reaches for the floor, not all at once the moment it touches - and back
// up from one gone up off it over the first so much: not all at once the
// moment it leaves.)
const SINK_INTO = 0.5;
const SINK_OUT = 0.5;
// A FOOT COMES DOWN ON A BENT KNEE. Out in front of him, a foot he comes
// down on - or is down on - he gets to with his knee bent at least this far
// (degrees), his hips let down for it if they must be: as runners land, the
// knee some 15 to 25 degrees bent, giving under him - not reached for on a
// straight leg that then folds the moment he is on it, his knee thrown
// forward. (How far his hip is from his ankle so: the angle between thigh
// and shin 180 less that.)
// Walking, though, the heel comes down on an all but straight knee, bent
// KNEE_LAND_WALK at most, and gives only once he is on it: reached for on a
// runner's bent knee his hips are let down 3 to 4 inches onto every step and
// thrown back up off it, where a walking man's rise and fall is a smooth 2.
// Which it is goes by the step itself, his other foot still down as this one
// lands or not (`walks`) - not by what he is said to be doing.
const KNEE_LAND = 25;
const KNEE_LAND_WALK = 5;
const bentReach = (b: Body, knee = KNEE_LAND): number =>
	Math.sqrt(
		b.thigh * b.thigh +
			b.shin * b.shin +
			2 * b.thigh * b.shin * Math.cos((knee * Math.PI) / 180),
	);
// A FOOT TURNS ON ITS BALL. A foot points no further from the way his hips
// do than a hip turns: turned out up to FOOT_OUT_MOST degrees, in up to
// FOOT_IN_MOST (each eased into over the last FOOT_SOFT of it). Turning
// past that over a foot down, he turns on the ball of it - his heel coming
// round, his toes where they are on the floor - rather than his leg wrung
// round over a foot left pointing the old way; and a foot up comes round
// as it swings. (In as far as filmed men's do: his hips come round over the
// foot he stands on with every step, and it is not dragged round with them.)
export const FOOT_OUT_MOST = 32;
export const FOOT_IN_MOST = 20;
const FOOT_SOFT = 10;
// (Pointing on round past his side toward straight back behind him - left
// planted as he turned right round, or coming round through the air as it
// swings - the way it is drawn goes over from as far out (or in) as it turns
// to halfway between the two, so it is the same either side of straight
// back: not thrown from turned all the way in to all the way out, his knee
// with it, as it goes past straight back from the one side to the other.
// `out` how far round it points, `to` how far it is drawn so - degrees.)
export const pastBack = (out: number, to: number, mid: number): number => {
	const a = Math.abs(out);
	if (a <= 90) {
		return to;
	}
	const u = Math.min(1, (a - 90) / 90);
	return to + (mid - to) * u * u * (3 - 2 * u);
};
// (Over this much of its swing, at each end of it - see turnedOn.)
const PIVOT_ENDS = 0.5;
const pivotEnds = (u: number): number => {
	const e = Math.min(u, 1 - u) / PIVOT_ENDS;
	return e >= 1 ? 0 : e <= 0 ? 1 : 1 - e * e * (3 - 2 * e);
};
const softOut = (x: number, most: number): number =>
	x <= most - FOOT_SOFT
		? x
		: most -
			FOOT_SOFT +
			FOOT_SOFT * (1 - Math.exp(-(x - most + FOOT_SOFT) / FOOT_SOFT));
// The way his foot planted pointing `yaw` is drawn pointing, his hips facing
// `hips` (radians) - round on its ball, BALL_AT of a foot's length ahead of
// his ankle.
export const BALL_AT = 0.72;
export const footTurned = (yaw: number, hips: number, i: number): number => {
	const rad = Math.PI / 180;
	// (How far out it is turned from his hips, degrees - his right foot
	// round to his right, his left to his left.)
	const side = i === 0 ? -1 : 1;
	const rel = Math.atan2(Math.sin(yaw - hips), Math.cos(yaw - hips)) / rad;
	const out = rel * side;
	const to = pastBack(
		out,
		out >= 0 ? softOut(out, FOOT_OUT_MOST) : -softOut(-out, FOOT_IN_MOST),
		(FOOT_OUT_MOST - FOOT_IN_MOST) / 2,
	);
	return to === out ? yaw : hips + to * side * rad;
};
const turnedOn = (
	b: Body,
	feet: readonly [FootAt, FootAt],
	hips: number,
): readonly [FootAt, FootAt] => {
	const rad = Math.PI / 180;
	const toe = b.foot * BALL_AT;
	const turn = (p: FootAt, i: number): FootAt => {
		const yaw = footTurned(p.yaw, hips * rad, i);
		if (yaw === p.yaw) {
			return p;
		}
		// (Round on its ball: its toes stay put. And a foot just up off the
		// floor, or coming down onto it, as near where it is as it would be
		// down so: easing on from round its ball as it gets going, not jumped
		// back from there the moment it is up - nor onto it as it lands. Up in
		// the air with him in his jump, where it was as he left the floor and
		// will be as he lands on it.)
		const k =
			p.down || ((p.air || p.round) && p.swing === undefined)
				? 1
				: p.swing === undefined
					? 0
					: pivotEnds(p.swing);
		const dc = Math.cos(p.yaw) - Math.cos(yaw);
		const ds = Math.sin(p.yaw) - Math.sin(yaw);
		// (Where it came up and will come down, as they are once down so -
		// what his hips let down for, see reachFeet - not a foot's length
		// from where it is the moment it is down.)
		const kept = (x: FootAt["land"]) =>
			x && { ...x, f: x.f + toe * dc, s: x.s + toe * ds };
		const ends =
			p.land || p.lifted
				? { land: kept(p.land), lifted: kept(p.lifted) }
				: undefined;
		if (k <= 0) {
			return { ...p, yaw, ...ends };
		}
		return {
			...p,
			yaw,
			f: p.f + toe * dc * k,
			s: p.s + toe * ds * k,
			...ends,
		};
	};
	return [turn(feet[0], 0), turn(feet[1], 1)];
};
// A LEG NEVER LOCKS STRAIGHT. However far its foot is, a leg reaches it
// only so far: its knee eased out of the last of its bend as it nears its
// whole length (from REACH_SOFT of it), never quite to REACH_MOST - so his
// knee, nearly straight, doesn't flick a few inches in a frame as the foot
// goes a hair nearer or further, or stop dead straight and then snap bent.
// (Further than that, the foot is drawn in along the leg after him.)
const REACH_SOFT = 0.94;
const REACH_MOST = 0.993;
// (As filmed, his leg is as straight as that man's was.)
const REACH_SOFT_FILM = 0.98;
const ROLL_TO = 0.99;
// (And its foot up off the floor, never straighter than so much more than his
// was: a foot left behind him drawn in after him as his knee comes through, not
// his knee thrown there in a frame once his leg can reach it.)
const STRAIGHTER = 0.01;
const SOFTER = 0.05;
const SWINGS_IN = 0.3;
const softReach = (
	d: number,
	whole: number,
	soft = REACH_SOFT,
	to = REACH_MOST,
): number => {
	const from = whole * soft;
	if (d <= from) {
		return d;
	}
	const span = whole * (to - soft);
	return from + span * Math.tanh((d - from) / span);
};
// HIS KNEES GO ROUND EACH OTHER. Each leg reaches for its own foot, its knee
// out over the way that foot points - and going off at an angle to his hips,
// a jog over with his chest on the ball, one foot steps across the other's
// line and the two knees would be in one spot as they pass. His legs are
// solid: each knee turns out round the line from its hip to its ankle (his
// hip turning in its socket - his feet stay where they are, his legs as
// long) just as far as leaves the two of them side by side, his right to his
// right. The nearer level with each other fore and aft, the further apart:
// KNEES_ROOM of a knee's thickness, level; nothing, one clear in front of
// the other - so they come apart as they draw level and back in once past,
// a stride going by, never thrown apart in a frame.
const KNEES_ROOM = 1.2;
// (Eased into over this much either side, a share of that.)
const KNEES_SOFT = 0.3;
// (No further round than this, radians: as a hip turns, his knee bent.)
const KNEE_TURN_MOST = 0.9;
const kneeSwing = (l: Limb, ns: number, nf: number) => {
	// Its knee out from the line from his hip to his ankle: that way (p),
	// and square to it round the line (q) - how far each takes it to his
	// left.
	const k = v3(l.end.f - l.root.f, l.end.s - l.root.s, l.end.u - l.root.u);
	const kl = Math.hypot(k.f, k.s, k.u) || 1e-6;
	const m = v3(l.mid.f - l.root.f, l.mid.s - l.root.s, l.mid.u - l.root.u);
	const along = (m.f * k.f + m.s * k.s + m.u * k.u) / (kl * kl);
	const p = v3(m.f - k.f * along, m.s - k.s * along, m.u - k.u * along);
	const q = v3(
		(k.s * p.u - k.u * p.s) / kl,
		(k.u * p.f - k.f * p.u) / kl,
		(k.f * p.s - k.s * p.f) / kl,
	);
	return { p, q, a: p.f * nf + p.s * ns, b: q.f * nf + q.s * ns };
};
// (As filmed, his knees go by each other as that man's did: brushing, often as
// not, never through. Only as far as leaves them so - each round by as much as
// it comes away for it, so neither is thrown to the one side or the other as it
// goes from bent out that way to bent out this.)
const KNEES_ROOM_FILM = 0.6;
const KNEES_SOFT_FILM = 0.7;
const KNEE_LEAST = 0.3;
const kneesApart = (
	b: Body,
	legs: readonly [Limb, Limb],
	hips: number,
	w: number,
	film: number,
): void => {
	const [R, L] = legs;
	// (His left, as his hips are turned.)
	const nf = -Math.sin(hips * RAD);
	const ns = Math.cos(hips * RAD);
	const df = L.mid.f - R.mid.f;
	const ds = L.mid.s - R.mid.s;
	const du = L.mid.u - R.mid.u;
	const side = df * nf + ds * ns;
	const room =
		2 * b.kneeR * (KNEES_ROOM + (KNEES_ROOM_FILM - KNEES_ROOM) * film);
	const past2 = df * df + ds * ds + du * du - side * side;
	const soft = room * (KNEES_SOFT + (KNEES_SOFT_FILM - KNEES_SOFT) * film);
	const short = room - past2 / (room * (1 + 2 * film)) - side;
	if (short <= -soft || w <= 0) {
		return;
	}
	const by =
		Math.min(1, w) *
		(short >= soft ? short : ((short + soft) * (short + soft)) / (4 * soft));
	// (Each its share of it: the more bent of the two, whose knee has
	// further to go round, the more.)
	const r = kneeSwing(R, ns, nf);
	const l = kneeSwing(L, ns, nf);
	const both = Math.abs(r.b) + Math.abs(l.b);
	if (both < 1e-4) {
		return;
	}
	const each = by / (r.b * r.b + l.b * l.b + KNEE_LEAST * KNEE_LEAST);
	for (let i = 0; i < 2; i++) {
		const { p, q, a, b: c } = i === 0 ? r : l;
		const way = i === 0 ? -1 : 1;
		const reach = Math.hypot(a, c);
		const to = way * by * (Math.abs(c) / both);
		// (Round to where it is that much further to his side: `a` along p,
		// `c` along q, turned so far.)
		const at = Math.atan2(c, a);
		const want = Math.max(-1, Math.min(1, (a + to) / (reach || 1)));
		const turn1 = at - (at < 0 ? -1 : 1) * Math.acos(want);
		const turn0 = film > 0 ? turn1 + (way * c * each - turn1) * film : turn1;
		const over = turn0 / KNEE_TURN_MOST;
		const turn = turn0 / Math.sqrt(Math.sqrt(1 + over * over * over * over));
		const cs = Math.cos(turn) - 1;
		const sn = Math.sin(turn);
		const m = legs[i]!.mid;
		legs[i]!.mid = v3(
			m.f + p.f * cs + q.f * sn,
			m.s + p.s * cs + q.s * sn,
			m.u + p.u * cs + q.u * sn,
		);
	}
};
// Each leg from his hip to where its foot is planned: the knee bent as much
// as that takes, out over the way the foot points - and his hips let down,
// if they must be, to get to a foot down on the floor (one swinging through
// it only reaches toward). (His hips turned under him so far, degrees: each
// foot turned on as far as a hip turns - see turnedOn.)
// A MAN'S SHIN IS TWISTED: his foot points further out than his knee bends,
// at every pace - 227 filmed men's toes 15-20 degrees out from their hips and
// their knees 7-11: some 5 in from his toes with him on it, 9 or 10 with it
// swinging by (radians; the picture's own feet and knees are 2 the other way).
// So a knee thrown up running goes by under him, not out over his toes, half
// as far out again as his hip.
const SHIN_TWIST = (6 * Math.PI) / 180;
const SHIN_TWIST_UP = (11 * Math.PI) / 180;
const reachFeet = (
	b: Body,
	planned: readonly [FootAt, FootAt],
	legs: [Limb, Limb],
	hips: number,
	tipped: readonly [number, number] = [0, 0],
): number => {
	const rad = Math.PI / 180;
	const most = (b.thigh + b.shin) * 0.995;
	// (Rolled up over its toes till his leg reaches it this nearly straight -
	// see softReach.)
	const rollTo = (b.thigh + b.shin) * ROLL_TO;
	const ease = (u: number) => (u <= 0 ? 0 : u >= 1 ? 1 : u * u * (3 - 2 * u));
	// (Where a foot on the floor is from his hips as they will be once all of
	// him is tipped over his feet - see overFeet: the same as from his hips
	// untipped to the foot tipped back the other way.)
	const cp = Math.cos(tipped[0] * rad);
	const sp = Math.sin(tipped[0] * rad);
	const cr = Math.cos(tipped[1] * rad);
	const sr = Math.sin(tipped[1] * rad);
	const untip = (p: V3): V3 => {
		if (tipped[0] === 0 && tipped[1] === 0) {
			return p;
		}
		const du = p.u - b.ankleH;
		const s1 = p.s * cr - du * sr;
		const u1 = p.s * sr + du * cr;
		return v3(p.f * cp - u1 * sp, s1, b.ankleH + p.f * sp + u1 * cp);
	};
	const feet = turnedOn(b, planned, hips);
	// (How far each leg reaches, landing: see KNEE_LAND.)
	const bent = feet.map((p) =>
		bentReach(b, KNEE_LAND + (KNEE_LAND_WALK - KNEE_LAND) * (p.walks ?? 0)),
	);
	// (Part the way from where his pose has each, as he eases over to them.)
	// (A foot rolling up onto its toes rolls over them: they stay where they
	// are on the floor, his ankle coming up and forward over them - and on
	// from there as it comes up off the floor. Up as far as he has it
	// (degrees) - and a foot down behind him, further back than his leg
	// reaches, on up over its toes as far as that takes (to ROLL_REACH): his
	// heel comes up as he pushes off it, his hips not sunk to get to it.)
	const rolls = feet.map((p) => Math.min(1, p.roll) * POINT);
	// (Its ankle for a foot at f, s on the floor, so far up off it, pointing
	// yaw, rolled so far up onto its toes - w of the way from o, his pose's.)
	const place = (
		o: V3,
		w: number,
		f0: number,
		s0: number,
		lift: number,
		yaw: number,
		deg: number,
	): V3 => {
		// (Up in the air with him too, rolled as it was: off the floor from
		// up on its toes, its ankle up over them as it left - not dropped flat
		// in a frame.)
		// (Or, under 0, its toes up: over its heel, which stays where it is.)
		const a = deg * rad;
		const up =
			deg < 0
				? -HEEL_BACK * b.foot * Math.sin(a) + b.ankleH * (Math.cos(a) - 1)
				: heelRise(b, a);
		const over =
			deg < 0
				? HEEL_BACK * b.foot * (Math.cos(a) - 1) + b.ankleH * Math.sin(a)
				: heelUp(b, "over", up);
		const f = f0 + over * Math.cos(yaw);
		const s = s0 + over * Math.sin(yaw);
		// (Up in the air with him, as high over his own floor as it was going
		// up off the floor - eased up to as high as his move has it as his
		// legs go over to it, not thrown up there in a frame as he leaves the
		// floor, or dropped from there to the floor in a frame as he lands.)
		return v3(
			o.f + (f - o.f) * w,
			o.s + (s - o.s) * w,
			o.u + (b.ankleH + lift + up - o.u) * w,
		);
	};
	// (A foot he is leaving - one behind him, or one he is pushing off,
	// whichever way he goes off it (`leave`) - further off than his leg
	// reaches: on up over its toes as far as that takes, to ROLL_REACH - and
	// how far that is. His heel comes up as he goes off it; he is not let
	// down at the hips to keep it flat, and back up the moment it is gone.)
	const rolledUp = (
		R: V3,
		w: number,
		at: (deg: number) => V3,
		deg0: number,
		leave = 0,
	): [V3, number] => {
		// (How much further off than his leg reaches it is, rolled up so far.)
		const past = (E: V3): number => {
			const T = untip(E);
			return Math.hypot(T.f - R.f, T.s - R.s, T.u - R.u) - rollTo;
		};
		const E0 = at(deg0);
		let d0 = past(E0);
		if (d0 <= 0 || w <= ROLL_FROM || deg0 >= ROLL_REACH) {
			return [E0, deg0];
		}
		const k =
			Math.max(leave, ease((R.f - untip(E0).f) / ROLL_BEHIND)) *
			ease((w - ROLL_FROM) / (1 - ROLL_FROM));
		if (k <= 0) {
			return [E0, deg0];
		}
		// (As far up as it takes to reach it, but no more of the way than going up
		// gets him nearer it - see ROLL_HELPS: closed in on from either side, by
		// how far off it is at each.)
		const helps = Math.min(1, (d0 - past(at(ROLL_REACH))) / ROLL_HELPS);
		if (helps <= 0) {
			return [E0, deg0];
		}
		let hi = deg0 + Math.min(ROLL_REACH - deg0, d0 * ROLL_PER) * helps;
		let d1 = past(at(hi));
		if (d1 < 0) {
			let lo = deg0;
			let was = 0;
			for (let n = 0; n < 12; n++) {
				const mid = lo + ((hi - lo) * d0) / (d0 - d1);
				const d = past(at(mid));
				if (d > 0) {
					lo = mid;
					d0 = d;
					d1 = was > 0 ? d1 / 2 : d1;
				} else {
					hi = mid;
					d1 = d;
					d0 = was < 0 ? d0 / 2 : d0;
				}
				if (Math.abs(d) < REACHED) {
					hi = mid;
					break;
				}
				was = d;
			}
		}
		const deg = deg0 + (hi - deg0) * k;
		return [at(deg), deg];
	};
	// (How far gone from the floor he is, a foot up in the air with him.)
	const upOff = (p: FootAt) => ease(Math.max(0, -p.lift) / SINK_AIR);
	const at = feet.map((p, i) => {
		const o = legs[i]!.end;
		const w = Math.min(1, Math.max(0, p.w));
		const spot = (deg: number) => place(o, w, p.f, p.s, p.lift, p.yaw, deg);
		if (!p.down) {
			const deg0 = rolls[i]!;
			// (Up off it into his jump: still as far up over its toes as it was
			// on the floor to reach it, easing off that as he goes up - and up
			// onto them as he comes down to one he will be up on.)
			const up = p.air && p.along === undefined ? upOff(p) : 1;
			if (up < 1) {
				const [, reach] = rolledUp(
					legs[i]!.root,
					w,
					(deg) => place(o, w, p.f, p.s, 0, p.yaw, deg),
					deg0,
					p.leave,
				);
				const deg = deg0 + (reach - deg0) * (1 - up);
				rolls[i] = deg;
				return spot(deg);
			}
			if (
				(p.air && !p.round) ||
				p.swing === undefined ||
				(p.swing >= LIFT_ROLL_OUT && p.swing <= 1 - LAND_ROLL_IN)
			) {
				return spot(deg0);
			}
			// (Just up off the floor behind him, further back than his leg
			// reaches: still up over its toes as it was down, easing off that
			// as it swings on - not dropped flat off them in a frame, his
			// ankle jumped back down and in to the end of his leg. And coming
			// down so, back behind him - backpedalling: up onto its toes as it
			// reaches back for the floor, to land on them.)
			const [, reach] = rolledUp(
				legs[i]!.root,
				1,
				spot,
				deg0,
				p.swing < LIFT_ROLL_OUT ? 1 : 0,
			);
			const x =
				p.swing < LIFT_ROLL_OUT
					? p.swing / LIFT_ROLL_OUT
					: (1 - p.swing) / LAND_ROLL_IN;
			const deg =
				deg0 + (reach - deg0) * (1 - x * x * (3 - 2 * x)) * (1 - (p.film ?? 0));
			rolls[i] = deg;
			return spot(deg);
		}
		const [E, deg] = rolledUp(legs[i]!.root, w, spot, rolls[i]!, p.leave);
		if (p.film) {
			rolls[i] = rolls[i]! + (deg - rolls[i]!) * (1 - p.film);
			return spot(rolls[i]!);
		}
		rolls[i] = deg;
		return E;
	});
	// How far his hips come down for a leg to reach a foot at E (zero, if
	// they need not - or if no letting down would get it there) - riding
	// `drop` lower by then (a typical man's feet), for a foot still to come
	// down or just come up.
	const needOf = (
		i: number,
		E: V3,
		drop = 0,
		leave = 0,
		deep = SINK_MOST,
	): number => {
		const l = legs[i]!;
		const df = E.f - l.root.f;
		const h = Math.hypot(df, E.s - l.root.s);
		// (Out in front of him, his knee still bent - see KNEE_LAND - eased
		// in over the first few inches out in front: not one he is leaving, his
		// leg going out straight behind it.)
		const r = most - (most - bent[i]!) * ease(df / 0.6) * (1 - leave);
		// (How far down his hips would come for it right out at r.)
		const top = l.root.u - (drop * b.hipH) / TYPICAL.hipH - E.u;
		const cap = Math.min(
			deep,
			SINK_MOST -
				Math.max(
					(SINK_MOST - SINK_BEHIND) * ease(-df / Math.max(h, 1e-6) / 0.7),
					(SINK_MOST - SINK_LEAVING) * leave,
				),
		);
		// (Within his leg's reach let down that far, as far as it takes - and
		// out past that, eased back up off it over how much further out it is:
		// from the one to the other round SINK_TOP.)
		const need = top - Math.sqrt(Math.max(0, r * r - h * h));
		if (need <= cap - SINK_TOP) {
			return need;
		}
		const over = need - cap;
		const sunk =
			over >= SINK_TOP
				? cap
				: need - ((over + SINK_TOP) * (over + SINK_TOP)) / (4 * SINK_TOP);
		const short = Math.hypot(h, Math.max(0, top - cap)) - r;
		return short <= 0 ? sunk : sunk * (1 - ease(short / SINK_FADE));
	};
	// (All his legs need of him, each so much of it (`share`): the most of
	// them, near enough, but going over from one to another as they change
	// places rather than turning there - the fourth root of their fourth
	// powers. Rounded over SINK_TOP as each comes up off none: his hips round
	// over the top of a step as he comes up over his foot, not stopped dead the
	// moment his leg reaches it.)
	let sink4 = 0;
	const further = (need: number, all: number, film = 0) => {
		const share = all * (1 - film);
		if (need <= -SINK_TOP || share <= 0) {
			return;
		}
		const n =
			share *
			(need < SINK_TOP
				? ((need + SINK_TOP) * (need + SINK_TOP)) / (4 * SINK_TOP)
				: need);
		sink4 += n * n * n * n;
	};
	legs.forEach((l, i) => {
		const p = feet[i]!;
		if (p.down) {
			let need = needOf(i, at[i]!, 0, p.leave, p.deep);
			// (Just down on it: as far down as he came for it, kept as much as
			// `keep` says - see evaluate.ts LOAD_MS - and running, KEPT_RUN of
			// that.)
			const kept = p.keep
				? p.keep * (KEPT_RUN + (1 - KEPT_RUN) * (p.walks ?? 0))
				: 0;
			if (p.landed && kept > 0) {
				const w = Math.min(1, Math.max(0, p.landed.w));
				const { f, s } = p.landed;
				const [E0] = rolledUp(
					l.root,
					w,
					(deg) => place(l.end, w, f, s, 0, p.yaw, deg),
					(p.landed.roll ?? 0) * POINT,
				);
				const then = needOf(i, E0, p.landed.drop, 0, p.deep);
				need += Math.max(0, then - need) * kept;
			}
			further(need, 1, p.film);
			return;
		}
		if (p.along !== undefined && !p.round) {
			return;
		}
		if (p.air && p.along === undefined) {
			// (Down as he was for it on the floor - no more than he was, for a
			// foot he was leaving - eased out of as he goes up.)
			const k = 1 - upOff(p);
			if (k > 0) {
				const o = l.end;
				const w = Math.min(1, Math.max(0, p.w));
				const [E] = rolledUp(
					l.root,
					w,
					(deg) => place(o, w, p.f, p.s, 0, p.yaw, deg),
					rolls[i]!,
				);
				further(needOf(i, E, 0, p.leave, p.deep), k);
			}
			return;
		}
		if (p.swing === undefined) {
			return;
		}
		const o = l.end;
		// (Up in his jump: less of it the higher he is.)
		const off =
			p.along === undefined ? 1 : 1 - ease(Math.max(0, -p.along) / SINK_AIR);
		// (Coming down: where it will, flat on the floor - or, back behind
		// him further than his leg reaches, up on its toes, as it will be
		// once down: his hips not let down for it as it comes, only to come
		// back up the moment it lands.)
		// (Nor for one he goes up off as it does.)
		const k =
			ease((p.swing - (1 - SINK_INTO)) / SINK_INTO) *
			off *
			(1 - (p.leave ?? 0));
		if (p.land && k > 0) {
			const w = Math.min(1, Math.max(0, p.land.w));
			const { f, s } = p.land;
			const [E] = rolledUp(
				l.root,
				w,
				(deg) => place(o, w, f, s, 0, p.yaw, deg),
				(p.land.roll ?? 0) * POINT,
			);
			further(needOf(i, E, p.land.drop, 0, p.land.deep), k, p.film);
		}
		// (Just up: where it came up off the floor, up on its toes.)
		const j = (1 - ease(p.swing / SINK_OUT)) * off;
		if (p.lifted && j > 0) {
			const w = Math.min(1, Math.max(0, p.lifted.w));
			const { f, s } = p.lifted;
			const [E] = rolledUp(
				l.root,
				w,
				(deg) => place(o, w, f, s, 0, p.yaw, deg),
				(p.lifted.roll ?? 1) * POINT,
				1,
			);
			further(needOf(i, E, p.lifted.drop, 1), j, p.film);
		}
	});
	const sink = Math.min(SINK_MOST, Math.sqrt(Math.sqrt(sink4)));
	legs.forEach((l, i) => {
		const p = feet[i]!;
		const w = Math.min(1, Math.max(0, p.w));
		const was = { mid: l.mid, tip: l.tip ?? l.end };
		const R = v3(l.root.f, l.root.s, l.root.u - sink);
		let E = at[i]!;
		// (Easing from his move's own leg to a foot planned further off than
		// his leg reaches - the floor he just went up off, left behind him -
		// he eases to it as far as his leg gets him: not to a spot part the
		// way out to it, past his reach till his foot is all but his own
		// again, then his knee thrown out in a frame as it comes in reach.)
		if (w > 1e-3 && w < 1) {
			const o = l.end;
			const P = v3(
				o.f + (E.f - o.f) / w,
				o.s + (E.s - o.s) / w,
				o.u + (E.u - o.u) / w,
			);
			const pd = Math.hypot(P.f - R.f, P.s - R.s, P.u - R.u);
			const most = softReach(pd, b.thigh + b.shin);
			if (most < pd) {
				const k = most / pd;
				E = v3(
					o.f + (R.f + (P.f - R.f) * k - o.f) * w,
					o.s + (R.s + (P.s - R.s) * k - o.s) * w,
					o.u + (R.u + (P.u - R.u) * k - o.u) * w,
				);
			}
		}
		let dx = E.f - R.f;
		let ds = E.s - R.s;
		let du = E.u - R.u;
		let d = Math.hypot(dx, ds, du);
		const film = p.film ?? 0;
		let to = REACH_MOST;
		let soft = REACH_SOFT + (REACH_SOFT_FILM - REACH_SOFT) * film;
		if (film > 0 && p.straight !== undefined && !p.down) {
			const u = p.swing ?? 0;
			const w = film * ease(u / SWINGS_IN) * ease((1 - u) / SWINGS_IN);
			to += Math.min(0, p.straight + STRAIGHTER - to) * w;
			soft += Math.min(0, to - SOFTER - soft) * w;
		}
		const reach = softReach(d, b.thigh + b.shin, soft, to);
		if (reach < d) {
			E = v3(
				R.f + (dx * reach) / d,
				R.s + (ds * reach) / d,
				R.u + (du * reach) / d,
			);
			dx = E.f - R.f;
			ds = E.s - R.s;
			du = E.u - R.u;
			d = reach;
		}
		d = Math.max(d, 1e-6);
		// (Up in a jump, his legs hang down as straight as that man's: held to
		// where his feet were off the floor then, he went up with his knees half
		// bent under him.)
		if (film > 0 && p.hangs && p.straight !== undefined) {
			const long = Math.min(REACH_MOST, p.straight) * (b.thigh + b.shin);
			if (long > d) {
				const k = 1 + ((long - d) / d) * p.hangs * film;
				dx *= k;
				ds *= k;
				du *= k;
				d *= k;
				E = v3(R.f + dx, R.s + ds, R.u + du);
			}
		}
		const ux = dx / d;
		const us = ds / d;
		const uu = du / d;
		const df = Math.cos(p.yaw);
		const dsn = Math.sin(p.yaw);
		// (The knee goes out over the way the foot points, his shin's twist in
		// from it - a little up.)
		const up =
			p.down || p.swing === undefined ? 0 : 4 * p.swing * (1 - p.swing);
		const twist = SHIN_TWIST + (SHIN_TWIST_UP - SHIN_TWIST) * up;
		const bends = p.yaw + (i === 0 ? twist : -twist);
		let px = Math.cos(bends);
		let ps = Math.sin(bends);
		let pu = 0.3;
		// (Part the way there, w of it: his knee turned that much of the way
		// from where his move's own leg has it, round the line from his hip
		// to his ankle - his leg bent to reach, both bones their own length -
		// not the knee slid in a straight line between the two, which draws
		// his thigh and shin up to a third short or long as a foot eases onto
		// the floor or up off it.)
		if (w < 1) {
			const own = acrossLimb(l.root, l.end, l.mid);
			if (own) {
				const an = Math.hypot(px, ps, pu);
				px = own.f * (1 - w) + (px / an) * w;
				ps = own.s * (1 - w) + (ps / an) * w;
				pu = own.u * (1 - w) + (pu / an) * w;
			}
		}
		const k = px * ux + ps * us + pu * uu;
		px -= k * ux;
		ps -= k * us;
		pu -= k * uu;
		const pn = Math.hypot(px, ps, pu) || 1;
		px /= pn;
		ps /= pn;
		pu /= pn;
		if (film > 0 && p.knee !== undefined) {
			// (As filmed: a knee is a hinge across him, from the one hip to the
			// other - his knee goes out square to that and to the line from his
			// hip to his ankle, round it as far as film has it. However far
			// folded his leg is, and whichever way its foot points then.)
			const lf = -Math.sin(hips * rad);
			const ls = Math.cos(hips * rad);
			const along = lf * ux + ls * us;
			let af = lf - along * ux;
			let as = ls - along * us;
			let au = -along * uu;
			const an = Math.hypot(af, as, au) || 1;
			af /= an;
			as /= an;
			au /= an;
			const c = Math.cos(p.knee);
			const sn = Math.sin(p.knee);
			const qf = c * (us * au - uu * as) + sn * af;
			const qs = c * (uu * af - ux * au) + sn * as;
			const qu = c * (ux * as - us * af) + sn * au;
			// (Part of the way there: round the line from the one to the other.)
			const turn =
				film *
				w *
				Math.atan2(
					ux * (ps * qu - pu * qs) +
						us * (pu * qf - px * qu) +
						uu * (px * qs - ps * qf),
					px * qf + ps * qs + pu * qu,
				);
			const ct = Math.cos(turn);
			const st = Math.sin(turn);
			const nf = px * ct + (us * pu - uu * ps) * st;
			const ns = ps * ct + (uu * px - ux * pu) * st;
			pu = pu * ct + (ux * ps - us * px) * st;
			px = nf;
			ps = ns;
		}
		const cosA = Math.max(
			-1,
			Math.min(
				1,
				(b.thigh * b.thigh + d * d - b.shin * b.shin) / (2 * b.thigh * d),
			),
		);
		const sinA = Math.sqrt(1 - cosA * cosA);
		const mid = v3(
			R.f + b.thigh * (cosA * ux + sinA * px),
			R.s + b.thigh * (cosA * us + sinA * ps),
			R.u + b.thigh * (cosA * uu + sinA * pu),
		);
		// Flat on the floor - or up on its toes as it rolls off, and hanging
		// as it swings.
		const tip = toeOff(b, E, rolls[i]! * rad, df, dsn);
		const mix = (a: V3, c: V3) =>
			w >= 1
				? c
				: v3(
						a.f + (c.f - a.f) * w,
						a.s + (c.s - a.s) * w,
						a.u + (c.u - a.u) * w,
					);
		l.root = R;
		l.mid = mid;
		l.end = E;
		l.tip = mix(was.tip, tip);
		// (A foot swinging by low, its toes hanging no lower than they sit
		// with it flat on the floor - turned up about his ankle, not dug down
		// through the floor. Up in his jump, over the floor itself, that far
		// below him (its lift): his toes let hang as he goes up off it, not
		// held up level with his heels all the way up till his feet are all
		// his jump's, then dropped in a frame.)
		const floor = b.ankleR + (p.air ? Math.min(0, p.along ?? p.lift) : 0);
		const t = l.tip;
		if (!p.down && t.u < floor && E.u > floor) {
			const vf = t.f - E.f;
			const vs = t.s - E.s;
			const vu = t.u - E.u;
			const len = Math.hypot(vf, vs, vu);
			const h = Math.hypot(vf, vs);
			const nu = Math.max(-len, floor - E.u);
			const k = h > 1e-6 ? Math.sqrt(Math.max(0, len * len - nu * nu)) / h : 0;
			l.tip = v3(E.f + vf * k, E.s + vs * k, E.u + nu);
		}
	});
	kneesApart(
		b,
		legs,
		hips,
		Math.max(planned[0].w, planned[1].w),
		Math.max(planned[0].film ?? 0, planned[1].film ?? 0),
	);
	return sink;
};

// HIM AS THE CAPTURED MAN MOVED (see moves/): his bones the captured man's
// ways, his feet held where they came down - and, easing into it or out of
// it, that much of him so, the rest his own pose's.
const mixV = (a: V3, b: V3, w: number): V3 => ({
	f: a.f + (b.f - a.f) * w,
	s: a.s + (b.s - a.s) * w,
	u: a.u + (b.u - a.u) * w,
});
// Which way a limb is bent: its middle joint (knee, elbow) across the line
// from its root to its end - a unit way, or none for a limb near enough
// straight (or folded flat) to have no way of its own.
const acrossLimb = (root: V3, end: V3, mid: V3): V3 | undefined => {
	const af = end.f - root.f;
	const as = end.s - root.s;
	const au = end.u - root.u;
	const al = Math.hypot(af, as, au);
	if (al < 1e-6) {
		return undefined;
	}
	const mf = mid.f - root.f;
	const ms = mid.s - root.s;
	const mu = mid.u - root.u;
	const k = (mf * af + ms * as + mu * au) / (al * al);
	const pf = mf - k * af;
	const ps = ms - k * as;
	const pu = mu - k * au;
	const pl = Math.hypot(pf, ps, pu);
	return pl < 1e-4 ? undefined : v3(pf / pl, ps / pl, pu / pl);
};
// Two of a limb mixed, w of the way from a to b: as mixArm, each bone its
// own length all the way, the middle joint (knee, elbow) bent out the way
// the two have it between them - not slid in a straight line from one to
// the other, which draws a bent leg up to a third short partway (a man's
// own stride eased onto a captured one's). (A hand or a foot only one of
// them has: off the end where it was.)
const mixLimb = (
	a: Limb,
	b: Limb,
	w: number,
	side: 1 | -1,
	infront = false,
): Limb => {
	const one = a.tip ? a : b.tip ? b : undefined;
	const filled = (l: Limb): Limb =>
		l.tip || !one
			? l
			: {
					...l,
					tip: v3(
						l.end.f + one.tip!.f - one.end.f,
						l.end.s + one.tip!.s - one.end.s,
						l.end.u + one.tip!.u - one.end.u,
					),
				};
	const c = mixArm(filled(a), filled(b), w, side, infront);
	// (A fresh limb, as ever: what comes of it may be moved on.)
	return {
		root: { ...c.root },
		mid: { ...c.mid },
		end: { ...c.end },
		...(c.tip ? { tip: { ...c.tip } } : {}),
	};
};
// His trunk's frame: across his shoulders (to his left), up his spine, and
// forward of both.
const trunkFrame = (sk: Skeleton) => {
	const n = (v: V3) => {
		const l = Math.hypot(v.f, v.s, v.u) || 1;
		return v3(v.f / l, v.s / l, v.u / l);
	};
	const up = n(
		v3(
			sk.chest.f - sk.pelvis.f,
			sk.chest.s - sk.pelvis.s,
			sk.chest.u - sk.pelvis.u,
		),
	);
	const [r, l] = shouldersSet(sk);
	const a = v3(l.f - r.f, l.s - r.s, l.u - r.u);
	const d = a.f * up.f + a.s * up.s + a.u * up.u;
	const across = n(v3(a.f - up.f * d, a.s - up.s * d, a.u - up.u * d));
	const fwd = v3(
		across.s * up.u - across.u * up.s,
		across.u * up.f - across.f * up.u,
		across.f * up.s - across.s * up.f,
	);
	return { up, across, fwd };
};
// His own arms (`from`'s) hung off the captured man's shoulders (`to`'s),
// as they hang off his own trunk: the dribbling hand his own, on the beat
// of the ball.
const armsOnto = (from: Skeleton, to: Skeleton): Skeleton => {
	const F = trunkFrame(from);
	const T = trunkFrame(to);
	const arm = (a: Limb, set: V3, by = 0): Limb => {
		const root = v3(
			set.f + T.up.f * by,
			set.s + T.up.s * by,
			set.u + T.up.u * by,
		);
		const on = (p: V3): V3 => {
			const d = v3(p.f - a.root.f, p.s - a.root.s, p.u - a.root.u);
			const x = d.f * F.across.f + d.s * F.across.s + d.u * F.across.u;
			const y = d.f * F.up.f + d.s * F.up.s + d.u * F.up.u;
			const z = d.f * F.fwd.f + d.s * F.fwd.s + d.u * F.fwd.u;
			return v3(
				root.f + x * T.across.f + y * T.up.f + z * T.fwd.f,
				root.s + x * T.across.s + y * T.up.s + z * T.fwd.s,
				root.u + x * T.across.u + y * T.up.u + z * T.fwd.u,
			);
		};
		return {
			root,
			mid: on(a.mid),
			end: on(a.end),
			...(a.tip ? { tip: on(a.tip) } : {}),
		};
	};
	return {
		...to,
		armR: arm(from.armR, to.armR.root, from.risen?.[0]),
		armL: arm(from.armL, to.armL.root, from.risen?.[1]),
		risen: from.risen,
	};
};
const mixRisen = (
	a: Skeleton["risen"],
	b: Skeleton["risen"],
	w: number,
): Skeleton["risen"] =>
	a || b
		? [
				(a?.[0] ?? 0) * (1 - w) + (b?.[0] ?? 0) * w,
				(a?.[1] ?? 0) * (1 - w) + (b?.[1] ?? 0) * w,
			]
		: undefined;
const movedSkeleton = (
	b: Body,
	q: Posed,
	m: Moved &
		OnFloor & {
			arms?: boolean;
			arm?: {
				hand: Hand;
				w: number;
				both?: boolean;
				other?: number;
				as?: { posed: Posed; w: number };
				up?: boolean;
			};
			tip?: readonly [number, number];
			was?: Pose;
		},
): Skeleton => {
	const stood = heldFeet(
		m.lib,
		m.seg.keys,
		b,
		carriedOn(b, m.j).sk,
		m,
		m.seg.plants,
		m.k,
	);
	// (His weight is over his feet as a captured man's is; off a man he would
	// be in, he is leant like anybody: see PlayerState.apart.)
	const held = m.tip
		? overFeet(b, { ...q, pitch: m.tip[0], roll: m.tip[1] }, stood)
		: stood;
	// (His hands on a man come once, on all of him: see `skeleton`.)
	const own =
		m.w < 1 || m.arms || m.arm
			? skeleton(b, { ...q, moved: undefined, holdOn: undefined })
			: undefined;
	let sk = m.arms ? armsOnto(own!, held) : held;
	// (An arm saying something - on his man, pointing, calling for it - his
	// own, as far into it as it is.)
	if (m.arm && !m.arms) {
		const { hand, w, both, other, as, up } = m.arm;
		let on = armsOnto(own!, held);
		if (as && as.w > 0) {
			const { armR, armL } = armsOnto(skeleton(b, as.posed), held);
			on = {
				...on,
				armR: mixLimb(on.armR, armR, as.w, -1),
				armL: mixLimb(on.armL, armL, as.w, 1),
			};
		}
		// (A hand of it at his face: at the face he has here.)
		const put = (arm: Limb, side: 1 | -1, face: number): Limb => {
			if (face <= 0) {
				return arm;
			}
			const at = atFace(b, q, held.chest, held.head, side).wrist;
			return armMoved(
				arm,
				v3(
					(at.f - arm.end.f) * face,
					(at.s - arm.end.s) * face,
					(at.u - arm.end.u) * face,
				),
			);
		};
		sk = {
			...sk,
			armR:
				both || hand === "R"
					? mixLimb(
							sk.armR,
							put(on.armR, -1, q.faceN),
							hand === "R" ? w : (other ?? w),
							-1,
							up,
						)
					: sk.armR,
			armL:
				both || hand === "L"
					? mixLimb(
							sk.armL,
							put(on.armL, 1, q.faceF),
							hand === "L" ? w : (other ?? w),
							1,
							up,
						)
					: sk.armL,
		};
	}
	if (own && m.w < 1) {
		sk = {
			pelvis: mixV(own.pelvis, sk.pelvis, m.w),
			chest: mixV(own.chest, sk.chest, m.w),
			head: mixV(own.head, sk.head, m.w),
			legR: mixLimb(own.legR, sk.legR, m.w, -1),
			legL: mixLimb(own.legL, sk.legL, m.w, 1),
			armR: mixLimb(own.armR, sk.armR, m.w, -1),
			armL: mixLimb(own.armL, sk.armL, m.w, 1),
			lines: (own.lines ?? 0) * (1 - m.w),
			risen: mixRisen(own.risen, sk.risen, m.w),
		};
	}
	if (m.hands && m.was && (m.hands[0] > 0 || m.hands[1] > 0)) {
		const had = skeleton(b, m.was);
		sk = {
			...sk,
			armR: handWhere(sk.armR, had.armR, m.hands[0]),
			armL: handWhere(sk.armL, had.armL, m.hands[1]),
		};
	}
	return sk;
};
// (An arm with its hand where another's is, `w` of the way - as far as it is long -
// and lying as that one's does.)
const handWhere = (arm: Limb, at: Limb, w: number): Limb => {
	if (w <= 0) {
		return arm;
	}
	const { root, mid, end } = arm;
	const long =
		(Math.hypot(mid.f - root.f, mid.s - root.s, mid.u - root.u) +
			Math.hypot(end.f - mid.f, end.s - mid.s, end.u - mid.u)) *
		0.999;
	const f = end.f + (at.end.f - end.f) * w - root.f;
	const s = end.s + (at.end.s - end.s) * w - root.s;
	const u = end.u + (at.end.u - end.u) * w - root.u;
	const k = Math.min(1, long / Math.max(1e-6, Math.hypot(f, s, u)));
	const to = armMoved(
		arm,
		v3(root.f + f * k - end.f, root.s + s * k - end.s, root.u + u * k - end.u),
	);
	if (!to.tip || !at.tip) {
		return to;
	}
	const [tf, ts, tu] = [
		to.tip.f - to.end.f,
		to.tip.s - to.end.s,
		to.tip.u - to.end.u,
	];
	const size = Math.hypot(tf, ts, tu);
	const hf = tf + (at.tip.f - at.end.f - tf) * w;
	const hs = ts + (at.tip.s - at.end.s - ts) * w;
	const hu = tu + (at.tip.u - at.end.u - tu) * w;
	const n = size / Math.max(1e-6, Math.hypot(hf, hs, hu));
	return {
		...to,
		tip: v3(to.end.f + hf * n, to.end.s + hs * n, to.end.u + hu * n),
	};
};

// (A leg of `skeleton`'s, from his hip down: the hip `hipDeg` round from
// straight down, the knee bent `kneeDeg`, on his `side`; swung round at the
// hip, a man not a typical one's height, to put his foot out in front of
// his hips as far as a typical man's would be - see TYPICAL - at `at`.)
const skeletonLeg = (
	b: Body,
	q: Pose,
	hipDeg: number,
	kneeDeg: number,
	side: 1 | -1,
	at: number,
) => {
	const wide = q.wide + (side < 0 ? q.wideN : q.wideF);
	const thigh = inPlane(b.thigh, wide);
	const shin = inPlane(b.shin, wide);
	// (Each along the facing plane: 0 straight down, 90 straight ahead.)
	let aF = Math.sin(hipDeg * RAD);
	let aU = -Math.cos(hipDeg * RAD);
	let cF = Math.sin((hipDeg - kneeDeg) * RAD);
	let cU = -Math.cos((hipDeg - kneeDeg) * RAD);
	const u = aU * thigh + cU * shin;
	const w = Math.min(1, Math.max(0, (-u / (thigh + shin) - 0.55) / 0.25));
	if (b.H !== TYPICAL.H && w > 0) {
		// Where a typical man's foot would be: his own, out in front of his
		// hips that far.
		const f0 =
			Math.sin(at * RAD) * inPlane(TYPICAL.thigh, wide) +
			Math.sin((at - kneeDeg) * RAD) * inPlane(TYPICAL.shin, wide);
		// The leg swung round at the hip to put it there, its knee bent
		// as much - only straightened if it can't reach.
		const f1 = aF * thigh + cF * shin;
		const want = f1 + (f0 - f1) * w;
		const d = Math.min(
			(thigh + shin) * 0.9999,
			Math.max(Math.hypot(f1, u), Math.abs(want) / REACH),
		);
		const f = Math.sign(want) * Math.min(Math.abs(want), d * REACH);
		const knee = Math.acos(
			Math.max(
				-1,
				Math.min(1, (d * d - thigh * thigh - shin * shin) / (2 * thigh * shin)),
			),
		);
		const hip =
			Math.atan2(f, Math.sqrt(d * d - f * f)) +
			Math.atan2(shin * Math.sin(knee), thigh + shin * Math.cos(knee));
		aF = Math.sin(hip);
		aU = -Math.cos(hip);
		cF = Math.sin(hip - knee);
		cU = -Math.cos(hip - knee);
	}
	// (His hips' line tipped: this one up or down with it, his leg with it.)
	const hipS = b.hipW * Math.cos(q.hipTilt * RAD);
	const hipU = b.hipH - side * b.hipW * Math.sin(q.hipTilt * RAD);
	const root = v3(0, side * hipS, hipU);
	const mid = v3(aF * thigh, side * (hipS + wide * 0.5), hipU + aU * thigh);
	const end = v3(mid.f + cF * shin, side * (hipS + wide), mid.u + cU * shin);
	return { root, mid, end };
};
// (A point turned round his hips' upright line: `c` and `sn` the cosine and
// sine of the turn.)
const spinAround = (p: V3, c: number, sn: number) => {
	const f = p.f * c - p.s * sn;
	p.s = p.f * sn + p.s * c;
	p.f = f;
};
// (Eased in and out, 0 to 1 - and no further either way.)
const smoothIn = (x: number) => {
	const c = Math.min(1, Math.max(0, x));
	return c * c * (3 - 2 * c);
};
// (A MAN'S NECK ON FILM goes on the way his trunk leans, not back up off it: as far
// over as he is up to some 25 degrees, his face held level at the end of it. So much
// further on than ours is by its own lean, degrees: 36 whole jump shots, from the run
// into them till after.)
const FILM_NECK = 2;
const FILM_NECK_LEANS = 24;
export const filmNeck = (lean: number): number =>
	FILM_NECK + NECK_BACK * Math.max(0, Math.min(FILM_NECK_LEANS, lean));
// (skeleton's trunk, before any turn of his upper body or tip over his
// feet: his hips `hipsU` up, his chest up his lean, his head on his neck.)
const trunkOf = (
	b: Body,
	q: Pose,
	hipsU: number,
): { pelvis: V3; chest: V3; head: V3 } => {
	const rad = Math.PI / 180;
	const L = q.lean * rad;
	const pelvis = v3(0, 0, hipsU);
	const chest = v3(
		pelvis.f + Math.sin(L) * b.torso,
		0,
		pelvis.u + Math.cos(L) * b.torso,
	);
	// His head over his shoulders, not out in front of them: leaning into a
	// run - up on his feet, driving, in his stance - his neck comes back up
	// off his trunk's lean so he looks where he goes, as far as a neck does.
	// Bent right over, hands on his knees, or sat down, his head goes down
	// with him.
	const up = b.neck + b.headR;
	const upright =
		(1 - Math.max(q.onKneeN, q.onKneeF)) *
		(1 -
			smoothIn(
				((q.hipN + q.hipF) / 2 - NECK_SAT[0]) / (NECK_SAT[1] - NECK_SAT[0]),
			)) *
		(1 - smoothIn((q.lean - NECK_BENT[0]) / (NECK_BENT[1] - NECK_BENT[0])));
	const down =
		NECK_DOWN *
		rad *
		(1 - Math.max(q.onKneeN, q.onKneeF)) *
		smoothIn(
			(q.lean - NECK_DOWN_LEAN[0]) / (NECK_DOWN_LEAN[1] - NECK_DOWN_LEAN[0]),
		);
	const N =
		(L > 0
			? L - Math.min(L * NECK_BACK, NECK_BACK_MOST * rad) * upright + down
			: L) +
		(q.nod + q.neckOn + q.neckOut) * rad;
	const over = q.neckBy * rad;
	const tall = up * Math.cos(over);
	const head = v3(
		chest.f + Math.sin(N) * tall + b.headR * 0.12,
		up * Math.sin(over),
		chest.u + Math.cos(N) * tall,
	);
	return { pelvis, chest, head };
};
// HIS HEAD ALONE, as skeleton has it with no feet of his own set down
// (feetAt none) - skeleton(b, { ...q0, feetAt: undefined }).head - without
// the rest of him made and thrown away.
export const headOf = (b: Body, q: Posed): V3 => {
	if (q.moved || isLaid(q)) {
		return skeleton(b, { ...q, feetAt: undefined }).head;
	}
	const flex = flexOf(q, b);
	const flex0 = b.H === TYPICAL.H ? flex : flexOf(q, TYPICAL);
	const downR = skeletonLeg(b, q, q.hipN + flex, q.kneeN, -1, q.hipN + flex0);
	const downL = skeletonLeg(b, q, q.hipF + flex, q.kneeF, 1, q.hipF + flex0);
	const off0 = ontoFloor(b, q, downR, downL);
	const off = off0 - lowOnSeat(b, downR.root.u + off0) * q.seat;
	const { pelvis, head } = trunkOf(b, q, b.hipH + off);
	const turned = isTurned(q)
		? upperTurned(pelvis, turnSums(q, b.torso, 1, false, SKELETON_TURN), head)
		: head;
	const t = overFeetTip(b, q);
	return t ? tippedOver(t, turned) : turned;
};
// HIS SKELETON IN A POSE, worked out once for it: asked of the same pose
// again and again in a frame - his body built on it, where his head is on
// it, where his head is drawn (see gpu/men.ts readyMan, gpu/scene.ts
// headsPut) - all of him made and thrown away each time, on a phone
// clearing it all away again. (A pose, once made, and a body are never
// changed; nor is what is worked out from them - each change a copy.)
//
// Only the last so many made: a pose is kept for as long as its play is round
// (see keepRound.ts), and its skeleton with it was thirty objects more for
// each of some thousands of them - 5 MB of a phone's memory 40 s into a game,
// asked for again by nobody: 98 of 100 asked for again are of the last 512.
const skeletons = new WeakMap<Posed, { b: Body; sk: Skeleton }>();
const SKELETONS_KEPT = 512;
const madeLast: Posed[] = [];
let madeAt = 0;
const keepMade = (b: Body, q: Posed, sk: Skeleton): void => {
	const oldest = madeLast[madeAt];
	if (oldest) {
		skeletons.delete(oldest);
	}
	madeLast[madeAt] = q;
	madeAt = (madeAt + 1) % SKELETONS_KEPT;
	skeletons.set(q, { b, sk });
};
export const skeleton = (b: Body, q0: Posed): Skeleton => {
	const was = skeletons.get(q0);
	if (was && was.b === b) {
		return was.sk;
	}
	const q = waistWithin(q0);
	const sk0 = withinJoints(b, q, skeletonOf(b, q));
	const sk = q0.holdOn ? holding(b, sk0, q0.holdOn) : sk0;
	keepMade(b, q0, sk);
	return sk;
};
// How high his hips are in it, by itself: what of him is off the floor or on it, and
// none of his skeleton kept.
export const hipsOf = (b: Body, q: Posed): number =>
	skeletonOf(b, waistWithin(q)).pelvis.u;
// Him with his hands on a man as well, nothing else of him any other way: what is
// made of him already is not made over, only his arms.
export const holdingToo = (b: Body, q0: Posed, on: HoldOn): Posed => {
	const q = { ...q0, holdOn: on };
	if (!q0.holdOn) {
		keepMade(b, q, holding(b, skeleton(b, q0), on));
	}
	return q;
};
// How far his head is bowed (to 1) or tipped back (to -1) for his face: as
// far as his neck has it - and, bowing it, as far over as all of him is with
// it (bent forward in his chair, his head down too).
export const bowed = (
	q: Pick<Pose, "nod" | "neckOn">,
	sk: Skeleton,
): number => {
	const on = q.neckOn * NECK_BOWS;
	if (q.nod <= 0) {
		return Math.max(-1, Math.min(1, q.nod / BOW_MOST + on));
	}
	const over = Math.atan2(sk.head.f - sk.chest.f, sk.head.u - sk.chest.u) / RAD;
	return Math.max(
		-1,
		Math.min(
			1,
			Math.min(1, Math.max(0, over / BOW_MOST)) * Math.min(1, q.nod / 10) + on,
		),
	);
};
// (On film a man's face goes down and up with his neck, .85 as far: this much of
// a bow for each degree of it, past what his neck alone tips it - see neck.ts.)
const NECK_BOWS = 0.55 / 42;
// (His head bowed this far - degrees - shows the crown of it all it does,
// his face tipped down under it.)
const BOW_MOST = 50;
// NO JOINT PAST WHAT A MAN'S GOES: whatever a pose, a planned foot or a
// film's move asks of him, his skeleton as made goes over once more - the
// last thing done to it, so nothing that draws him or takes hold of him can
// have him any other way. "We can use genuine human biology" (Alex, 12-22).
//
// As measured on people: an ankle folds up toward its shin by 33 to 48
// degrees with his weight on it (the lunge test's norms); toes bend up by
// about 65 pushed, 45 running in shoes; a wrist bends by 75 to 80 either
// way. The rest - ankles pointed (see ankleGives), knees,
// hips, elbows, necks, waists - the poses keep inside of (joints.test.ts
// goes over every one of them).
export const JOINT_MOST = {
	ankleFolds: 45,
	ankleOpens: 60,
	toes: 65,
	wrist: 82,
	waist: 48,
} as const;
// HIS SHOULDERS ON HIS HIPS turn some 35 degrees of his ribs' and 10 to 15 of
// his lower back's: of 428 pros on film (2026-12-22), none past 45. Asked for
// more, his hips come round under them, his feet where they are planned - or,
// on no planned feet, his shoulders stop there.
const waistWithin = (q: Posed): Posed => {
	const on = q.twist - q.legs - (q.spinN + q.spinF) / 2;
	const from = JOINT_MOST.waist * 0.6;
	const a = Math.abs(on);
	if (a <= from) {
		return q;
	}
	const room = JOINT_MOST.waist - from;
	const past = Math.sign(on) * (a - from - room * Math.tanh((a - from) / room));
	const feet = Array.isArray(q.feetAt)
		? Math.min(1, Math.max(q.feetAt[0].w, q.feetAt[1].w))
		: 0;
	return {
		...q,
		legs: q.legs + past * feet,
		twist: q.twist - past * (1 - feet),
	};
};
// (Where the ball of his foot is off the line from his ankle to his toe joint,
// his foot flat: along it, and up square to it - under it - by how long that
// is. Every foot is the one foot, bigger or smaller.)
const [BALL_ALONG, BALL_OFF] = (() => {
	const b = ATHLETE;
	const toe = b.foot * TOE_JOINT;
	const drop = b.ankle - b.ankleR;
	const long2 = toe * toe + drop * drop;
	const f = BALL * toe;
	const u = b.foot * BALL_UP - b.ankle;
	return [(f * toe - u * drop) / long2, (f * drop + u * toe) / long2] as const;
})();
// (Where the end of his toes is then, bent up so far on the ball of it: along
// it, and up.)
const toesAlong = (toes: number) =>
	BALL_ALONG + (1 - BALL_ALONG) * Math.cos(toes) + BALL_OFF * Math.sin(toes);
const toesHigh = (toes: number) =>
	BALL_OFF * (1 - Math.cos(toes)) + (1 - BALL_ALONG) * Math.sin(toes);

// HOW HIS FOOT LIES. His leg, and any step of his, is planned on a foot of
// one piece: its ankle so high, its toe joint on the floor. Here it is a
// man's: his heel so far up, his foot is over on the ball of it as far as
// that takes (see heelUp), and his toes come up off the way it goes as much
// as the floor has them - straight again as it leaves the floor. The ankle
// just where it was: nothing above it moves. (`floor`: how high that is.)
// Into LIES: how much further over his foot goes than planned, how far his
// toes bend (radians) and how much his sole is down, level on the floor.
const LIES = { more: 0, toes: 0, sole: 0 };
// (In a pose, his toes off the floor by this share of what his heel is up:
// his foot is as his pose has it again.)
const TOES_LEAVE = 0.5;
// (Stepping on his own feet: his toes come straight over the first of his
// foot's swing to its next step, and his foot, still on over them as it comes
// off the floor, comes back up over longer; both as they land again near the
// end of it.)
const TOES_OFF = 0.3;
const HEEL_OFF = 0.5;
const TOES_ON = 0.12;
// (His sole hangs as his shin has it so far up, a share of his height.)
const SOLE_LEAVES = 0.08;
// (Upside down - down on his knees, the top of his foot on the floor - none
// of it.)
const FOOT_OVER = 0.35;
// (Nor over on its side, lying down: its toes don't bend that way. From this
// far over, further than any foot he stands on.)
const FOOT_SIDE = 0.5;
const footLies = (
	b: Body,
	e: V3,
	tip: V3,
	m: V3,
	floor: number,
	step: FootAt | undefined,
) => {
	LIES.more = 0;
	LIES.toes = 0;
	LIES.sole = 0;
	const dF = tip.f - e.f;
	const dS = tip.s - e.s;
	const dU = tip.u - e.u;
	const clear = tip.u - floor - b.ankleR;
	const heel = e.u - floor - b.ankleH;
	const leaves = SOLE_LEAVES * b.H;
	const low = Math.min(clear, heel);
	if (low >= leaves) {
		return;
	}
	const foot = Math.hypot(dF, dS, dU);
	if (foot < 1e-6) {
		return;
	}
	const wF = m.f - e.f;
	const wS = m.s - e.s;
	const wU = m.u - e.u;
	// (Which way the top of his foot faces: his shin's, square to his foot.)
	const wd = (wF * dF + wS * dS + wU * dU) / (foot * foot);
	const nF = wF - dF * wd;
	const nS = wS - dS * wd;
	const nU = wU - dU * wd;
	const n = Math.hypot(nF, nS, nU);
	const flat = Math.hypot(dF, dS);
	const side =
		n < 1e-6 || flat < 1e-6 ? 0 : Math.abs(nS * dF - nF * dS) / (n * flat);
	const right =
		n < 1e-6
			? 0
			: smoothIn((nU / n + FOOT_OVER) / FOOT_OVER) *
				(1 - smoothIn((side - FOOT_SIDE) / FOOT_SIDE));
	if (right <= 0) {
		return;
	}
	LIES.sole = right * (1 - smoothIn(low / leaves));
	let down =
		clear <= 0 ? 1 : heel > 0 ? 1 - smoothIn(clear / (TOES_LEAVE * heel)) : 0;
	let bent = down;
	if (step && !step.air) {
		const on = Math.min(1, step.on ?? step.w);
		const swing = step.down ? 0 : (step.swing ?? 0);
		const land = (1 - swing) / TOES_ON;
		down += (1 - smoothIn(Math.min(swing / HEEL_OFF, land)) - down) * on;
		bent += (1 - smoothIn(Math.min(swing / TOES_OFF, land)) - bent) * on;
	}
	down *= right;
	bent *= right;
	if (down <= 0) {
		return;
	}
	const L = b.foot * TOE_JOINT;
	const rest = footSlope(b);
	const pitch = Math.asin(Math.max(-1, Math.min(1, -dU / foot))) - rest;
	// (No further over than his ankle opens.)
	const shin = Math.acos(
		Math.max(-1, Math.min(1, -wd * (foot / Math.hypot(wF, wS, wU)))),
	);
	// (As far over as a foot planned so is, its toes on the floor.)
	const stood = heelUp(b, "pitch", heel - Math.max(0, clear));
	const more = Math.min(
		(stood * RAD - pitch) * down,
		Math.max(0, shin + rest - (90 - JOINT_MOST.ankleOpens) * RAD),
	);
	const a = pitch + more;
	LIES.more = more;
	if (a <= 0) {
		return;
	}
	// (Where that has the ball of his foot - and his toes as they lie from it
	// to the floor: or, just up off it, still coming straight.)
	const ball = ballH(b);
	const on = (1 - BALL) * L;
	const y =
		e.u - floor - BALL * L * Math.sin(a) - (b.ankleH - ball) * Math.cos(a);
	const lie =
		Math.asin(Math.max(-1, Math.min(1, y / Math.hypot(on, ball)))) -
		Math.atan2(ball, on);
	LIES.toes = Math.max(
		(stood - toesLift(stood)) * RAD * bent,
		right * Math.min(JOINT_MOST.toes * RAD, a - lie),
		0,
	);
};
// His leg with its foot as it lies (see footLies).
const footLaid = (
	b: Body,
	l: Limb,
	floor: number,
	step: FootAt | undefined,
): Limb => {
	const tip = l.tip!;
	const e = l.end;
	footLies(b, e, tip, l.mid, floor, step);
	const { more, toes, sole } = LIES;
	if (more === 0 && toes === 0) {
		return sole === 0
			? l
			: { root: l.root, mid: l.mid, end: e, tip, toes: l.toes, sole };
	}
	// (The way his foot goes, and up square to it: as the floor has up - or,
	// his foot straight up on end, his shin.)
	const dF = tip.f - e.f;
	const dS = tip.s - e.s;
	const dU = tip.u - e.u;
	const foot = Math.hypot(dF, dS, dU);
	const f = dF / foot;
	const s = dS / foot;
	const u = dU / foot;
	const wF = l.mid.f - e.f;
	const wS = l.mid.s - e.s;
	const wU = l.mid.u - e.u;
	const wd = wF * f + wS * s + wU * u;
	const w = (1 - Math.sqrt(Math.max(0, 1 - u * u))) / Math.hypot(wF, wS, wU);
	let nF = -f * u + (wF - f * wd) * w;
	let nS = -s * u + (wS - s * wd) * w;
	let nU = 1 - u * u + (wU - u * wd) * w;
	const n = Math.hypot(nF, nS, nU) || 1;
	nF /= n;
	nS /= n;
	nU /= n;
	// (Along it so far, up square to it so far: his toes from the ball of
	// it, his foot over by `more`.)
	const x = toesAlong(toes);
	const y = toesHigh(toes);
	const c = Math.cos(more);
	const sn = Math.sin(more);
	const along = foot * (x * c + y * sn);
	const high = foot * (y * c - x * sn);
	return {
		root: l.root,
		mid: l.mid,
		end: e,
		tip: v3(
			e.f + f * along + nF * high,
			e.s + s * along + nS * high,
			e.u + u * along + nU * high,
		),
		toes,
		sole,
	};
};
// (How far down off the line from his ankle to the end of his toes his foot
// itself goes, his toes bent up so far.)
export const footUnder = (toes: number): number =>
	Math.atan2(toesHigh(toes), toesAlong(toes));

// No foot goes in through the floor: its toes no lower than TOE_LOW of what
// their middle is off it with it flat (a foot planned up over them has them
// a little under that), turned up round his ankle to there - as much as it
// is the right way up.
const TOE_LOW = 0.6;
const offSole = (b: Body, l: Limb, floor: number): Limb => {
	const e = l.end;
	const tip = l.tip!;
	const low = floor + b.ankleR * TOE_LOW;
	if (tip.u >= low) {
		return l;
	}
	const dF = tip.f - e.f;
	const dS = tip.s - e.s;
	const dU = tip.u - e.u;
	const foot = Math.hypot(dF, dS, dU);
	const wF = l.mid.f - e.f;
	const wS = l.mid.s - e.s;
	const wU = l.mid.u - e.u;
	const shin = Math.hypot(wF, wS, wU);
	const wd = (wF * dF + wS * dS + wU * dU) / (foot * foot);
	const n = Math.hypot(wF - dF * wd, wS - dS * wd, wU - dU * wd);
	const right =
		n < 1e-6 ? 0 : smoothIn(((wU - dU * wd) / n + FOOT_OVER) / FOOT_OVER);
	if (right <= 0) {
		return l;
	}
	// (The way it goes along the floor - or, straight up on end, the way the
	// front of his shin does.)
	const up = 1 - Math.hypot(dF, dS) / foot;
	const gF = dF / foot + (wF / shin) * up;
	const gS = dS / foot + (wS / shin) * up;
	const g = Math.hypot(gF, gS);
	if (g < 1e-6) {
		return l;
	}
	const nU = Math.max(-foot, dU + (low - tip.u) * right);
	const k = Math.sqrt(Math.max(0, foot * foot - nU * nU)) / g;
	return {
		root: l.root,
		mid: l.mid,
		end: e,
		tip: v3(e.f + gF * k, e.s + gS * k, e.u + nU),
	};
};

// HIS HEEL COMES UP when his ankle can fold no further: down on one knee,
// driving off a foot well behind him, sat deep in a crouch - up onto the
// ball of that foot, which stays just where it was, his knee going with it
// between his hip and his ankle. A foot up in the air drops its toes instead
// till they'd be on the floor.
const HEEL_STEPS = 8;
// (Down on the floor, his toes, so much of the way they went being down.)
const HEEL_OVER = 0.6;
const HEEL_MORE = 10 * (Math.PI / 180);
// (His knee nearly straight, which way its front is comes off his foot, this
// much of it - and more the less his knee is bent, by the sine of that: a leg
// straight out behind him has its knee a hair to one side or the other, and
// his foot went round to that side and back in a frame.)
const SHIN_FRONT = 0.1;
const SHIN_STRAIGHT = 0.5;
const KNEE_BENT = 0.45;
const TOES_BY = 0.2;
const ankleWithin = (
	b: Body,
	l: Limb,
	level: number,
	step: FootAt | undefined,
): Limb => {
	const tip = l.tip!;
	const e = l.end;
	const m = l.mid;
	const hF = tip.f - e.f;
	const hS = tip.s - e.s;
	const hU = tip.u - e.u;
	const foot = Math.hypot(hF, hS, hU);
	const shin = Math.hypot(e.f - m.f, e.s - m.s, e.u - m.u);
	const dF = (e.f - m.f) / shin;
	const dS = (e.s - m.s) / shin;
	const dU = (e.u - m.u) / shin;
	const hd = hF * dF + hS * dS + hU * dU;
	// (As the line from his ankle to his toes has them: see footSlope.)
	const folds = Math.PI / 2 + JOINT_MOST.ankleFolds * RAD - footSlope(b);
	const opens = JOINT_MOST.ankleOpens * RAD + footSlope(b);
	footLies(b, e, tip, m, level, step);
	// The front of his shin: the way his thigh comes down to his knee, square
	// to it. An ankle folds and opens in that plane, and only its way - so a
	// foot folded clean back along his shin comes down round its front.
	const tF = m.f - l.root.f;
	const tS = m.s - l.root.s;
	const tU = m.u - l.root.u;
	const thigh = Math.hypot(tF, tS, tU);
	const td = (tF * dF + tS * dS + tU * dU) / thigh;
	const kF = tF / thigh - dF * td;
	const kS = tS / thigh - dS * td;
	const kU = tU / thigh - dU * td;
	const straight = 1 - smoothIn(Math.hypot(kF, kS, kU) / KNEE_BENT);
	const q = (SHIN_FRONT + SHIN_STRAIGHT * straight) / foot;
	let nF = kF + (hF - dF * hd) * q;
	let nS = kS + (hS - dS * hd) * q;
	let nU = kU + (hU - dU * hd) * q;
	if (
		hd >= Math.cos(folds + LIES.more) * foot &&
		hd <= Math.sin(opens) * foot &&
		hF * nF + hS * nS + hU * nU >= 0
	) {
		return l;
	}
	const nl = Math.hypot(nF, nS, nU);
	if (nl < 1e-6) {
		return l;
	}
	nF /= nl;
	nS /= nl;
	nU /= nl;
	if (hd > 0) {
		// Opened too far, his foot come down out in front of him: his toes up,
		// down on his heel. (Clean in line with his shin, or on past it, up by
		// its front.)
		const pF = hF / foot - (dF * hd) / foot;
		const pS = hS / foot - (dS * hd) / foot;
		const pU = hU / foot - (dU * hd) / foot;
		const w = Math.max(0, TOES_BY - (pF * nF + pS * nS + pU * nU));
		const pl = Math.hypot(pF + nF * w, pS + nS * w, pU + nU * w) || 1;
		const out = (Math.cos(opens) * foot) / pl;
		const along = Math.sin(opens) * foot;
		return {
			root: l.root,
			mid: m,
			end: e,
			tip: v3(
				e.f + dF * along + (pF + nF * w) * out,
				e.s + dS * along + (pS + nS * w) * out,
				e.u + dU * along + (pU + nU * w) * out,
			),
		};
	}
	const hn = hF * nF + hS * nS + hU * nU;
	const floor = Math.min(tip.u, level + b.ankleR);
	const down = (by: number): Limb => {
		const c = Math.cos(by);
		const sn = Math.sin(by);
		const n1 = hn * c + -hd * sn - hn;
		const d1 = hd * c + hn * sn - hd;
		const t = v3(
			tip.f + nF * n1 + dF * d1,
			tip.s + nS * n1 + dS * d1,
			tip.u + nU * n1 + dU * d1,
		);
		// (What the floor has them back up by, his heel comes up by - his foot
		// back over where its toes were, down on the floor.)
		const up = Math.max(0, floor - t.u);
		if (up === 0) {
			return { root: l.root, mid: m, end: e, tip: t };
		}
		const wF = tip.f - t.f;
		const wS = tip.s - t.s;
		const wU = tip.u - t.u;
		const back = Math.min(1, up / (Math.hypot(wF, wS, wU) * HEEL_OVER));
		const end = v3(e.f + wF * back, e.s + wS * back, e.u + up);
		return {
			root: l.root,
			mid: kneeFor(l, end, thigh, shin),
			end,
			tip: v3(t.f + wF * back, t.s + wS * back, t.u + up),
		};
	};
	// How far past what it folds he has it there.
	const over = (at: Limb) => {
		const aF = at.tip!.f - at.end.f;
		const aS = at.tip!.s - at.end.s;
		const aU = at.tip!.u - at.end.u;
		const c =
			(aF * (at.end.f - at.mid.f) +
				aS * (at.end.s - at.mid.s) +
				aU * (at.end.u - at.mid.u)) /
			(foot * shin);
		const round = Math.acos(Math.max(-1, Math.min(1, c)));
		footLies(b, at.end, at.tip!, at.mid, level, step);
		return (
			(aF * nF + aS * nS + aU * nU < 0 ? 2 * Math.PI - round : round) -
			LIES.more -
			folds
		);
	};
	// Down till it folds no further than that: about a degree for each - but
	// on the floor less at first, his shin coming round with it. So closed in
	// on from either side.
	let lo = 0;
	let loBy = over(l);
	let hi = loBy + HEEL_MORE;
	let at = down(hi);
	let hiBy = over(at);
	if (hiBy > 0) {
		lo = hi;
		loBy = hiBy;
		hi = 2 * hi;
		at = down(hi);
		hiBy = over(at);
	}
	for (let i = 0; i < HEEL_STEPS && hiBy < -1e-3; i++) {
		const by = lo + ((hi - lo) * loBy) / (loBy - hiBy);
		const tried = down(by);
		const left = over(tried);
		if (Math.abs(left) < 1e-3) {
			return tried;
		}
		if (left > 0) {
			lo = by;
			loBy = left;
			// (In from this side: the far one's pull on it halved.)
			hiBy /= 2;
		} else {
			hi = by;
			hiBy = left;
			loBy /= 2;
			at = tried;
		}
	}
	return at;
};
// His knee for his ankle there: both bones as long, out the way it was.
const kneeFor = (l: Limb, end: V3, thigh: number, shin: number): V3 => {
	const r = l.root;
	const kF = end.f - r.f;
	const kS = end.s - r.s;
	const kU = end.u - r.u;
	const d = Math.max(1e-6, Math.hypot(kF, kS, kU));
	const along = (thigh * thigh - shin * shin + d * d) / (2 * d);
	const out = Math.sqrt(Math.max(0, thigh * thigh - along * along));
	const mF = l.mid.f - r.f;
	const mS = l.mid.s - r.s;
	const mU = l.mid.u - r.u;
	const on = (mF * kF + mS * kS + mU * kU) / (d * d);
	const pF = mF - kF * on;
	const pS = mS - kS * on;
	const pU = mU - kU * on;
	const p = Math.max(1e-6, Math.hypot(pF, pS, pU));
	return v3(
		r.f + (kF * along) / d + (pF * out) / p,
		r.s + (kS * along) / d + (pS * out) / p,
		r.u + (kU * along) / d + (pU * out) / p,
	);
};
// His hand no further round from his forearm than a wrist bends.
const wristWithin = (l: Limb): Limb => {
	const tip = l.tip;
	if (!tip) {
		return l;
	}
	const aF = l.end.f - l.mid.f;
	const aS = l.end.s - l.mid.s;
	const aU = l.end.u - l.mid.u;
	const hF = tip.f - l.end.f;
	const hS = tip.s - l.end.s;
	const hU = tip.u - l.end.u;
	const a = Math.hypot(aF, aS, aU);
	const h = Math.hypot(hF, hS, hU);
	const c = (aF * hF + aS * hS + aU * hU) / (a * h || 1);
	const most = Math.cos(JOINT_MOST.wrist * RAD);
	if (c >= most) {
		return l;
	}
	// (Round toward it, the same way bent.)
	const pF = hF / h - (aF / a) * c;
	const pS = hS / h - (aS / a) * c;
	const pU = hU / h - (aU / a) * c;
	const p = Math.hypot(pF, pS, pU);
	if (p < 1e-6) {
		return l;
	}
	const along = (most * h) / a;
	const out = (Math.sqrt(1 - most * most) * h) / p;
	return {
		...l,
		tip: v3(
			l.end.f + aF * along + pF * out,
			l.end.s + aS * along + pS * out,
			l.end.u + aU * along + pU * out,
		),
	};
};
// HIS HAND ON THE END OF HIS FOREARM, WHEREVER THAT HAS GONE. Drawn, an arm is
// not where his pose has it: it is laid on a man, moved off another, out of
// his own ribs - its hand turned the way it was, or the way the man is, his
// forearm come round to anywhere: folded back flat on it, one frame in Alex's
// clip (12-24: "Looks like a broken wrist"). Near as far as a wrist bends it
// gives less and less, and past that, none: whatever has moved the arm, the
// last thing done to it. `way`: which way the hand goes (one long), written
// over; `fore`: his forearm.
const WRIST_GIVES = 58;
// (The cosine of that: a number, the same in every browser - see sameMath.ts.)
const WRIST_FROM = 0.529919264;
const WRIST_MOST = 78;
// (Turned right back on it, it might as well go the one way round as the
// other: from here on less and less, so it never goes over from the one to the
// other at once.)
const BACK_ON_IT = 115;
const bendGives = (deg: number, from: number, most: number): number =>
	deg <= from
		? deg
		: (from + (most - from) * Math.tanh((deg - from) / (most - from))) *
			(1 - smoothIn((deg - BACK_ON_IT) / (180 - BACK_ON_IT)));
export const wristTo = (way: V3, fore: V3): boolean => {
	const c = way.f * fore.f + way.s * fore.s + way.u * fore.u;
	if (c >= WRIST_FROM) {
		return false;
	}
	const to =
		bendGives(Math.acos(Math.max(-1, c)) / RAD, WRIST_GIVES, WRIST_MOST) * RAD;
	let pf = way.f - fore.f * c;
	let ps = way.s - fore.s * c;
	let pu = way.u - fore.u * c;
	const p = Math.hypot(pf, ps, pu);
	if (p < 1e-4) {
		way.f = fore.f;
		way.s = fore.s;
		way.u = fore.u;
		return true;
	}
	pf /= p;
	ps /= p;
	pu /= p;
	const co = Math.cos(to);
	const si = Math.sin(to);
	way.f = fore.f * co + pf * si;
	way.s = fore.s * co + ps * si;
	way.u = fore.u * co + pu * si;
	return true;
};
const WAY: V3 = { f: 0, s: 0, u: 0 };
const FORE: V3 = { f: 0, s: 0, u: 0 };
// That arm, its hand so.
export const wristGives = (l: Limb): Limb => {
	const { mid, end, tip } = l;
	if (!tip) {
		return l;
	}
	WAY.f = tip.f - end.f;
	WAY.s = tip.s - end.s;
	WAY.u = tip.u - end.u;
	const h = Math.hypot(WAY.f, WAY.s, WAY.u);
	FORE.f = end.f - mid.f;
	FORE.s = end.s - mid.s;
	FORE.u = end.u - mid.u;
	const a = Math.hypot(FORE.f, FORE.s, FORE.u);
	if (h < 1e-6 || a < 1e-6) {
		return l;
	}
	WAY.f /= h;
	WAY.s /= h;
	WAY.u /= h;
	FORE.f /= a;
	FORE.s /= a;
	FORE.u /= a;
	return wristTo(WAY, FORE)
		? {
				...l,
				tip: v3(end.f + WAY.f * h, end.s + WAY.s * h, end.u + WAY.u * h),
			}
		: l;
};
// SAT LOWER THAN HIS LEGS ARE LONG: a chair is as high as it is, and a tall
// man in it has his hips nearer the floor than his shins would have them.
// His feet stay on the floor all the same: his ankle no lower than it stands
// on it, his knee up and over that much more.
//
// How high a chair's seat is, feet; and how far over it his hips' own joints
// are, of how high they are stood.
export const CHAIR_SEAT = 1.45;
export const HIP_OVER = 0.09;
// (How far down onto it his hips go, of where his pose has them on his own
// legs - see Pose.seat.)
const lowOnSeat = (b: Body, hips: number) =>
	Math.max(0, hips - CHAIR_SEAT - HIP_OVER * b.hipH);
const onFloorSat = (b: Body, l: Limb, floor: number): Limb => {
	const rise = floor + b.ankleH - l.end.u;
	if (rise <= 0) {
		return l;
	}
	const { root, mid, tip } = l;
	const end = v3(l.end.f, l.end.s, l.end.u + rise);
	const dF = end.f - root.f;
	const dS = end.s - root.s;
	const dU = end.u - root.u;
	const d2 = dF * dF + dS * dS + dU * dU;
	if (d2 < 1e-6) {
		return l;
	}
	// (His knee out from the line of his hip to his ankle the way it was.)
	const kF = mid.f - root.f;
	const kS = mid.s - root.s;
	const kU = mid.u - root.u;
	const was = (kF * dF + kS * dS + kU * dU) / d2;
	const oF = kF - dF * was;
	const oS = kS - dS * was;
	const oU = kU - dU * was;
	const o = Math.hypot(oF, oS, oU);
	if (o < 1e-6) {
		return l;
	}
	const along = (d2 + b.thigh * b.thigh - b.shin * b.shin) / (2 * d2);
	const out =
		Math.sqrt(Math.max(0, b.thigh * b.thigh - along * along * d2)) / o;
	return {
		...l,
		mid: v3(
			root.f + dF * along + oF * out,
			root.s + dS * along + oS * out,
			root.u + dU * along + oU * out,
		),
		end,
		...(tip ? { tip: v3(tip.f, tip.s, tip.u + rise) } : {}),
	};
};
const legWithin = (
	b: Body,
	l0: Limb,
	floor: number,
	step: FootAt | undefined,
): Limb => {
	// (Or the floor is higher than his feet would be: see Posed.up.)
	const l = floor > 0 ? onFloorSat(b, l0, floor) : l0;
	return l.tip
		? footLaid(
				b,
				// (Bent only as far as an ankle goes, his toes may be in through
				// the floor again: the floor has the last of it.)
				offSole(b, ankleWithin(b, offSole(b, l, floor), floor, step), floor),
				floor,
				step,
			)
		: l;
};
const withinJoints = (b: Body, q: Posed, sk: Skeleton): Skeleton => {
	// (How high the floor is, in his own frame.)
	const floor = -(q.up ?? 0);
	const legR = legWithin(b, sk.legR, floor, q.feetAt?.[0]);
	const legL = legWithin(b, sk.legL, floor, q.feetAt?.[1]);
	const armR = wristWithin(sk.armR);
	const armL = wristWithin(sk.armL);
	return legR === sk.legR &&
		legL === sk.legL &&
		armR === sk.armR &&
		armL === sk.armL
		? sk
		: { ...sk, legR, legL, armR, armL };
};
// HOW FAR AN ANKLE GIVES. A foot is set level (or pointed so far down from
// level: see skeletonOf) whichever way the shin comes down to it - right
// stood on it, but an ankle opens only so far from square: ANKLE_OPENS, as
// far as a foot points. With his shin out in front of him past that, the
// foot comes up off its sole onto its heel; and lying along the floor, a
// table, a bench, nothing under his toes to push them down, it hangs near
// square with his shin (ANKLE_RESTS), his toes up and a little out. (Flat on
// the table in line with his shins, 12-22: "Ankles do not bend like that",
// Alex.)
const ANKLE_OPENS = POINT * (Math.PI / 180);
const ANKLE_RESTS = 16 * (Math.PI / 180);
// (His shin so far out from straight down as his foot starts to come to
// rest so, and as it is there; and how far out his toes fall then.)
const SHIN_OUT = [50 * (Math.PI / 180), 80 * (Math.PI / 180)] as const;
const TOES_OUT = 14 * (Math.PI / 180);
const shinOut = (l: Limb) => Math.atan2(l.end.f - l.mid.f, l.mid.u - l.end.u);
const restsBy = (out: number) =>
	smoothIn((out - SHIN_OUT[0]) / (SHIN_OUT[1] - SHIN_OUT[0]));
// (How far the foot, pointed `point` down from level, is brought up.)
const comesUp = (out: number, point: number) =>
	Math.max(
		0,
		out + point - (ANKLE_OPENS + (ANKLE_RESTS - ANKLE_OPENS) * restsBy(out)),
	);
const ankleGives = (l: Limb, point: number, side: 1 | -1) => {
	const out = shinOut(l);
	const up = comesUp(out, point);
	if (up === 0) {
		return;
	}
	const tip = l.tip!;
	const f = tip.f - l.end.f;
	const u = tip.u - l.end.u;
	const c = Math.cos(up);
	const sn = Math.sin(up);
	const along = f * c - u * sn;
	const high = f * sn + u * c;
	const fall = TOES_OUT * restsBy(out);
	tip.f = l.end.f + along;
	tip.s += side * high * Math.sin(fall);
	tip.u = l.end.u + high * Math.cos(fall);
};
// How high his ankle is with that foot down: on its sole, his ankle's
// height - or, up off it, on the round of its heel, so far behind his ankle
// (HEEL_BACK of his foot, his shoe's).
const HEEL_BACK = 0.3;
const ankleOver = (b: Body, l: Limb, toe: number) => {
	const point = Math.min(1, toe) * POINT * (Math.PI / 180);
	const up = comesUp(shinOut(l), point) - point;
	return up <= 0
		? b.ankleH
		: Math.max(
				b.ankleH,
				b.ankleH * Math.cos(up) + b.foot * HEEL_BACK * Math.sin(up),
			);
};
// Down onto the floor: so far up or down for the lower foot to be on it.
const ontoFloor = (b: Body, q: Posed, r: Limb, l: Limb) =>
	Math.max(
		ankleOver(b, r, q.toe + q.toeN) - r.end.u,
		ankleOver(b, l, q.toe + q.toeF) - l.end.u,
	);
// How high a typical man's hips are in q, over where they are stood up
// straight: as his legs put them, as much as they do not ride as his stride
// has them (see Posed.hips) - before they are let down for a foot of his (see
// reachFeet), or carried over from what he did before (see Posed.carried).
export const hipsRest = (q: Pose, ride?: readonly [number, number]): number => {
	const b = TYPICAL;
	const w = ride ? Math.min(1, Math.max(0, ride[1])) : 0;
	const rides = ride ? ride[0] - b.hipH : 0;
	if (w >= 1) {
		return rides;
	}
	const flex = flexOf(q, b);
	const lower = ontoFloor(
		b,
		q,
		skeletonLeg(b, q, q.hipN + flex, q.kneeN, -1, q.hipN + flex),
		skeletonLeg(b, q, q.hipF + flex, q.kneeF, 1, q.hipF + flex),
	);
	return lower + (rides - lower) * w;
};
const skeletonOf = (b: Body, q: Posed): Skeleton => {
	if (q.moved) {
		return q.moved.flip
			? mirrorSkeleton(skeletonOf(b, mirrorPosed(q)))
			: movedSkeleton(b, q, q.moved);
	}
	const rad = Math.PI / 180;
	const flex = flexOf(q, b);
	const flex0 = b.H === TYPICAL.H ? flex : flexOf(q, TYPICAL);
	const downR = skeletonLeg(b, q, q.hipN + flex, q.kneeN, -1, q.hipN + flex0);
	const downL = skeletonLeg(b, q, q.hipF + flex, q.kneeF, 1, q.hipF + flex0);
	// Down onto the floor: the lower ankle sits at ankle height. (Stepping
	// on his own feet, his hips ride as his stride has them, as much as it
	// does: see strideHips.)
	const lower = ontoFloor(b, q, downR, downL);
	const ride = q.feetAt ? q.hips : undefined;
	const rests = ride
		? lower +
			((ride[0] * b.hipH) / TYPICAL.hipH - b.hipH - lower) *
				Math.min(1, Math.max(0, ride[1]))
		: lower;
	const off0 = rests + ((q.carried ?? 0) * b.hipH) / TYPICAL.hipH;
	// (Sat on a chair, down onto it.)
	const off = off0 - lowOnSeat(b, downR.root.u + off0) * q.seat;
	// (His hips are where his legs put them before his heels come up - so a
	// man hanging in the air draws his feet up under him, and doesn't sink.)
	const legR =
		q.curlN || q.raiseN
			? skeletonLeg(
					b,
					q,
					q.hipN + flex + q.raiseN,
					q.kneeN + q.curlN,
					-1,
					q.hipN + flex0 + q.raiseN,
				)
			: downR;
	const legL =
		q.curlF || q.raiseF
			? skeletonLeg(
					b,
					q,
					q.hipF + flex + q.raiseF,
					q.kneeF + q.curlF,
					1,
					q.hipF + flex0 + q.raiseF,
				)
			: downL;
	// Pointed, a foot hangs from the ankle (only ever up in the air: his
	// ankles still sit where they would on the floor) - or, up on its toes,
	// rests on them.
	for (let side = 0; side < 2; side++) {
		const l = side === 0 ? legR : legL;
		const own = side === 0 ? q.toeN : q.toeF;
		const point = Math.min(1, q.toe + own) * POINT * rad;
		l.root.u += off;
		l.mid.u += off;
		l.end.u += off;
		if (off < off0) {
			const on = onFloorSat(b, l, 0);
			l.mid = on.mid;
			l.end = on.end;
		}
		(l as Limb).tip = toeOff(b, l.end, point, 1, 0);
		ankleGives(l as Limb, point, side === 0 ? -1 : 1);
	}
	// His legs turned under him, round his hips - each with its own turn on
	// top.
	for (let side = 0; side < 2; side++) {
		const l = side === 0 ? legR : legL;
		const turn = q.legs + (side === 0 ? q.spinN : q.spinF);
		if (turn === 0) {
			continue;
		}
		const c = Math.cos(turn * rad);
		const sn = Math.sin(turn * rad);
		spinAround(l.root, c, sn);
		spinAround(l.mid, c, sn);
		spinAround(l.end, c, sn);
		if ((l as Limb).tip) {
			spinAround((l as Limb).tip!, c, sn);
		}
	}
	// Each foot turned on its own: round on its heel, flat on the floor, and
	// his knee round with it about the line from his hip down to his ankle.
	for (let side = 0; side < 2; side++) {
		const l = side === 0 ? legR : legL;
		const own = side === 0 ? q.footN : q.footF;
		if (own === 0) {
			continue;
		}
		const c = Math.cos(own * rad);
		const sn = Math.sin(own * rad);
		const axF = l.root.f - l.end.f;
		const axS = l.root.s - l.end.s;
		const axU = l.root.u - l.end.u;
		const n = Math.hypot(axF, axS, axU);
		if (n > 1e-6) {
			const kF = axF / n;
			const kS = axS / n;
			const kU = axU / n;
			const vF = l.mid.f - l.end.f;
			const vS = l.mid.s - l.end.s;
			const vU = l.mid.u - l.end.u;
			const kv = kF * vF + kS * vS + kU * vU;
			const xF = kS * vU - kU * vS;
			const xS = kU * vF - kF * vU;
			const xU = kF * vS - kS * vF;
			l.mid.f = l.end.f + vF * c + xF * sn + kF * kv * (1 - c);
			l.mid.s = l.end.s + vS * c + xS * sn + kS * kv * (1 - c);
			l.mid.u = l.end.u + vU * c + xU * sn + kU * kv * (1 - c);
		}
		const tip = (l as Limb).tip;
		if (tip) {
			const df = tip.f - l.end.f;
			const ds = tip.s - l.end.s;
			tip.f = l.end.f + df * c - ds * sn;
			tip.s = l.end.s + df * sn + ds * c;
		}
	}
	const sink = Array.isArray(q.feetAt)
		? reachFeet(b, q.feetAt, [legR as Limb, legL as Limb], q.legs, [
				q.pitch,
				q.roll,
			])
		: 0;
	const { pelvis, chest, head } = trunkOf(b, q, b.hipH + off - sink);
	// (Sat down in trousers made as cloth - see Body.over - his arms folded,
	// or his hands clasped low, rest on them: so much higher.)
	const lap =
		(b.over ?? 0) *
		smoothIn(
			((q.hipN + q.hipF) / 2 - NECK_SAT[0]) / (NECK_SAT[1] - NECK_SAT[0]),
		);
	const upR = armRisen(
		b,
		chest,
		pelvis,
		flared(
			armLimb(b, chest, q.shN, q.elN, q.abN, q.wrN, -1, q.tuck, q.girdle),
			q.elbowN,
			-1,
		),
		q.girdle,
	);
	const upL = armRisen(
		b,
		chest,
		pelvis,
		flared(
			armLimb(b, chest, q.shF, q.elF, q.abF, q.wrF, 1, q.tuck, q.girdle),
			q.elbowF,
			1,
		),
		q.girdle,
	);
	const risen = q.girdle === 0 ? undefined : ([upR.by, upL.by] as const);
	let armR = shapedArm(
		b,
		chest,
		pelvis,
		upR.arm,
		-1,
		q.onHipN,
		q.foldN,
		q.onKneeN,
		legR,
		q.flexN,
		q.teeN,
		q.onHeadN,
		lap,
	);
	let armL = shapedArm(
		b,
		chest,
		pelvis,
		upL.arm,
		1,
		q.onHipF,
		q.foldF,
		q.onKneeF,
		legL,
		q.flexF,
		q.teeF,
		q.onHeadF,
		lap,
	);
	if (
		q.faceN ||
		q.faceF ||
		q.heartN ||
		q.heartF ||
		q.clasp ||
		q.nod ||
		q.camera ||
		q.cameraLap ||
		q.inHands ||
		q.hung
	) {
		armR = gestured(b, q, chest, head, armR, -1, legL, lap);
		armL = gestured(b, q, chest, head, armL, 1, legL, lap);
	}
	const { lines } = q;
	if (!isTurned(q)) {
		return hipsSet(b, q, {
			pelvis,
			chest,
			head,
			legR,
			legL,
			armR: offFloor(armR, -1),
			armL: offFloor(armL, 1),
			lines,
			risen,
		});
	}
	// His shoulders, arms and head turned on his hips.
	const turns = turnSums(q, b.torso, 1, false, SKELETON_TURN);
	return hipsSet(b, q, {
		pelvis,
		chest: upperTurned(pelvis, turns, chest),
		head: upperTurned(pelvis, turns, head),
		legR,
		legL,
		armR: offFloor(limbUpperTurned(pelvis, turns, armR), -1),
		armL: offFloor(limbUpperTurned(pelvis, turns, armL), 1),
		lines,
		risen,
	});
};
const hipsSet = (b: Body, q: Posed, sk0: Skeleton): Skeleton => {
	const sk = overFeet(b, q, sk0);
	if (q.hipsAt === undefined) {
		return sk;
	}
	const by = (q.hipsAt * b.hipH) / TYPICAL.hipH - sk.pelvis.u;
	const on = (p: V3): V3 => ({ f: p.f, s: p.s, u: p.u + by });
	const limb = (l: Limb): Limb => {
		const out: Limb = { root: on(l.root), mid: on(l.mid), end: on(l.end) };
		if (l.tip) {
			out.tip = on(l.tip);
		}
		return out;
	};
	return {
		...sk,
		pelvis: on(sk.pelvis),
		chest: on(sk.chest),
		head: on(sk.head),
		legR: limb(sk.legR),
		legL: limb(sk.legL),
		armR: limb(sk.armR),
		armL: limb(sk.armL),
	};
};
// (skeleton's turn of his upper body - see turnUpper - its sums worked out
// once into SKELETON_TURN, and a point carried round by it: or, `turns`
// false, left as it is.)
const SKELETON_TURN = newTurn();
const upperTurned = (pelvis: V3, turns: boolean, p: V3): V3 =>
	turns
		? turnInto(pelvis, SKELETON_TURN, false, p.f, p.s, p.u, v3(0, 0, 0))
		: p;
const limbUpperTurned = (pelvis: V3, turns: boolean, l: Limb): Limb => {
	const out: Limb = {
		root: upperTurned(pelvis, turns, l.root),
		mid: upperTurned(pelvis, turns, l.mid),
		end: upperTurned(pelvis, turns, l.end),
	};
	if (l.tip) {
		out.tip = upperTurned(pelvis, turns, l.tip);
	}
	return out;
};

// ALL OF HIM OVER HIS FEET. Getting going hard a man's weight is out ahead
// of his feet, pulling up hard his feet are out ahead of it, and running
// round a turn he leans in to it from the floor up - not just his shoulders
// over his hips. The whole of him tipped (Pose.pitch, Pose.roll) round the
// floor under his hips - not round one foot or the other, which would swap
// back and forth under him stride by stride, all of him hopping with it.
// His feet stay just where they were, his legs bent or straightened to
// reach them (see reachDown).
const overFeet = (b: Body, q: Pose, sk0: Skeleton): Skeleton => {
	const sk = isLaid(q) ? laidOver(b, q, sk0) : sk0;
	const t = overFeetTip(b, q);
	if (!t) {
		return sk;
	}
	// (His feet where they were - down on the floor, or up in a stride - his
	// legs reaching from his hips, leant over, down to them.)
	return {
		pelvis: tippedOver(t, sk.pelvis),
		chest: tippedOver(t, sk.chest),
		head: tippedOver(t, sk.head),
		legR: reachDown(
			sk.legR,
			tippedOver(t, sk.legR.root),
			tippedOver(t, sk.legR.mid),
		),
		legL: reachDown(
			sk.legL,
			tippedOver(t, sk.legL.root),
			tippedOver(t, sk.legL.mid),
		),
		armR: limbTippedOver(t, sk.armR),
		armL: limbTippedOver(t, sk.armL),
		lines: sk.lines,
		risen: sk.risen,
	};
};
// ALL OF HIM OVER ONTO THE FLOOR. A man lying down is the man stood up,
// turned over: his back, his arms and his legs go on bending as they do on
// his feet, whichever way up the rest of him is. The whole of him turned
// about his hips (Pose.layF, layS, layU), and down till what is lowest of
// him rests on the floor: his chest, a knee, a hip, his seat.
export const isLaid = (q: Pose) => q.layF !== 0 || q.layS !== 0 || q.layU !== 0;
// (A point of his turned over with him, about `o`: in place.)
export const laidInto = (q: Pose, o: V3, p: V3): V3 => {
	const by = Math.hypot(q.layF, q.layS, q.layU);
	const c = Math.cos(by * RAD);
	const sn = Math.sin(by * RAD);
	const kf = q.layF / by;
	const ks = q.layS / by;
	const ku = q.layU / by;
	const f = p.f - o.f;
	const s = p.s - o.s;
	const u = p.u - o.u;
	const along = (kf * f + ks * s + ku * u) * (1 - c);
	p.f = o.f + f * c + (ks * u - ku * s) * sn + kf * along;
	p.s = o.s + s * c + (ku * f - kf * u) * sn + ks * along;
	p.u = o.u + u * c + (kf * s - ks * f) * sn + ku * along;
	return p;
};
// (How far each part's middle is off the floor with him resting on it: feet,
// a man of the typical height's.)
const RESTS_ON = {
	hips: 0.42,
	hip: 0.36,
	chest: 0.42,
	shoulder: 0.3,
	head: 0.36,
	knee: 0.21,
	ankle: 0.2,
	toes: 0.1,
};
// (Barely over yet, he is still on his feet: resting so by this many
// degrees.)
const LAID_FROM = 20;
const laidOver = (b: Body, q: Pose, sk: Skeleton): Skeleton => {
	const o = sk.pelvis;
	const over = (p: V3) => laidInto(q, o, v3(p.f, p.s, p.u));
	const limb = (m: Limb): Limb => {
		const out: Limb = {
			root: over(m.root),
			mid: over(m.mid),
			end: over(m.end),
		};
		if (m.tip) {
			out.tip = over(m.tip);
		}
		return out;
	};
	const out: Skeleton = {
		...sk,
		pelvis: over(sk.pelvis),
		chest: over(sk.chest),
		head: over(sk.head),
		legR: limb(sk.legR),
		legL: limb(sk.legL),
		armR: limb(sk.armR),
		armL: limb(sk.armL),
	};
	const k = b.H / TYPICAL.H;
	let low = Infinity;
	const rests = (p: V3 | undefined, h: number) => {
		if (p) {
			low = Math.min(low, p.u - h * k);
		}
	};
	rests(out.pelvis, RESTS_ON.hips);
	rests(out.chest, RESTS_ON.chest);
	rests(out.head, RESTS_ON.head);
	for (const l of [out.legR, out.legL]) {
		rests(l.root, RESTS_ON.hip);
		rests(l.mid, RESTS_ON.knee);
		rests(l.end, RESTS_ON.ankle);
		rests(l.tip, RESTS_ON.toes);
	}
	for (const l of [out.armR, out.armL]) {
		rests(l.root, RESTS_ON.shoulder);
	}
	low *= smoothIn(Math.hypot(q.layF, q.layS, q.layU) / LAID_FROM);
	for (const p of [out.pelvis, out.chest, out.head]) {
		p.u -= low;
	}
	for (const l of [out.legR, out.legL, out.armR, out.armL]) {
		for (const p of [l.root, l.mid, l.end, l.tip]) {
			if (p) {
				p.u -= low;
			}
		}
	}
	return out;
};
// (overFeet's tip: round the floor under his hips, at the height of his
// ankle `t[0]`, by his pitch's cosine and sine `t[1]`, `t[2]` and his
// roll's `t[3]`, `t[4]`.)
const OVER_FEET = new Float64Array(5);
const overFeetTip = (b: Body, q: Pose): Float64Array | undefined => {
	const { pitch, roll } = q;
	if (pitch === 0 && roll === 0) {
		return undefined;
	}
	const t = OVER_FEET;
	t[0] = b.ankleH;
	t[1] = Math.cos(pitch * RAD);
	t[2] = Math.sin(pitch * RAD);
	t[3] = Math.cos(roll * RAD);
	t[4] = Math.sin(roll * RAD);
	return t;
};
const tippedOver = (t: Float64Array, p: V3): V3 => {
	const oF = 0;
	const oS = 0;
	const oU = t[0]!;
	const cp = t[1]!;
	const sp = t[2]!;
	const cr = t[3]!;
	const sr = t[4]!;
	const df = p.f - oF;
	const ds = p.s - oS;
	const du = p.u - oU;
	// Forward over his feet, then over to his left.
	const f = df * cp + du * sp;
	const u1 = -df * sp + du * cp;
	return v3(oF + f, oS + ds * cr + u1 * sr, oU - ds * sr + u1 * cr);
};
const limbTippedOver = (t: Float64Array, m: Limb): Limb => {
	const out: Limb = {
		root: tippedOver(t, m.root),
		mid: tippedOver(t, m.mid),
		end: tippedOver(t, m.end),
	};
	if (m.tip) {
		out.tip = tippedOver(t, m.tip);
	}
	return out;
};
// A leg from his hip, moved, down to its foot where it was on the floor:
// as long in the thigh and the shin as ever, the knee bent the way it was
// (toward where `knee` is) - and, too far to reach, straight out to it. (Or
// a limb with its end `up` so far from where it was: see offFloor.)
const reachDown = (m: Limb, root: V3, knee: V3, up = 0): Limb => {
	const a = Math.hypot(
		m.mid.f - m.root.f,
		m.mid.s - m.root.s,
		m.mid.u - m.root.u,
	);
	const c = Math.hypot(m.end.f - m.mid.f, m.end.s - m.mid.s, m.end.u - m.mid.u);
	const e = up === 0 ? m.end : v3(m.end.f, m.end.s, m.end.u + up);
	let dx = e.f - root.f;
	let dy = e.s - root.s;
	let dz = e.u - root.u;
	const d0 = Math.hypot(dx, dy, dz) || 1e-6;
	dx /= d0;
	dy /= d0;
	dz /= d0;
	const d = Math.max(Math.abs(a - c) + 1e-4, softReach(d0, a + c));
	// The way the knee bends: off the line from hip to foot, toward it.
	let kx = knee.f - root.f;
	let ky = knee.s - root.s;
	let kz = knee.u - root.u;
	const along = kx * dx + ky * dy + kz * dz;
	kx -= along * dx;
	ky -= along * dy;
	kz -= along * dz;
	const kn = Math.hypot(kx, ky, kz);
	if (kn > 1e-6) {
		kx /= kn;
		ky /= kn;
		kz /= kn;
	} else {
		kx = 1;
		ky = 0;
		kz = 0;
	}
	const cosA = Math.max(-1, Math.min(1, (a * a + d * d - c * c) / (2 * a * d)));
	const sinA = Math.sqrt(1 - cosA * cosA);
	const mid = v3(
		root.f + a * (cosA * dx + sinA * kx),
		root.s + a * (cosA * dy + sinA * ky),
		root.u + a * (cosA * dz + sinA * kz),
	);
	// (Out of reach - he has leant a long way off it - drawn along after
	// him, as far as his leg goes.)
	const end =
		d < d0 ? v3(root.f + d * dx, root.s + d * dy, root.u + d * dz) : { ...e };
	const sf = end.f - m.end.f;
	const ss = end.s - m.end.s;
	const su = end.u - m.end.u;
	const out: Limb = { root, mid, end };
	if (m.tip) {
		out.tip = v3(m.tip.f + sf, m.tip.s + ss, m.tip.u + su);
	}
	return out;
};

// A HAND DOWN AT THE FLOOR STOPS AT IT: down for a ball on it, slapping it,
// wiping it, his hands lie on it - his elbows bent out as much as they must
// be for that, however long his arms are - not in through it.
const HAND_ON_FLOOR = 0.05;
const offFloor = (arm: Limb, side: number): Limb => {
	const up =
		HAND_ON_FLOOR - Math.min(arm.end.u, arm.tip ? arm.tip.u : arm.end.u);
	if (up <= 0) {
		return arm;
	}
	const { f, s, u } = arm.mid;
	return reachDown(arm, arm.root, v3(f, s + side * up * 3, u), up);
};

const RAD = Math.PI / 180;

// AN ARM UP OVER HIS HEAD goes up off a shoulder gone up with it (STRETCH, what
// is left of that here - see armRisen), and this far out from him (degrees): his
// hand over the outside of his shoulder, past his ear, as a man's is. (22 till
// 2027-01-02, out round a cartoon's head: his hands a foot wider than his
// shoulders, and 2.5 inches lower than his arms get them.)
const RAISED_OUT = 10;
const reachOf = (shDeg: number): number => {
	const up0 = Math.min(1, Math.max(0, (shDeg - 105) / 60));
	return up0 * up0 * (3 - 2 * up0);
};

// How far the arm stretches (1 its own length): a little (STRETCH), thrown up
// over his head - and a jumper's tucked arm from as soon as it is up past his
// shoulder, so the ball goes up over that big head on a bent elbow - never so
// far it stops looking his own.
const stretchOf = (shDeg: number, tuck: number): number => {
	const lift = Math.min(1, Math.max(0, (shDeg - 75) / 55));
	return (
		1 + STRETCH * Math.max(reachOf(shDeg), tuck * lift * lift * (3 - 2 * lift))
	);
};

const shoulderOf = (b: Body, chest: V3, side: 1 | -1): V3 =>
	v3(chest.f, side * b.shoulderW, chest.u - b.shoulderDrop);
// HIS SHOULDER GONE UP WITH HIS ARM, his whole arm with it (see Pose.girdle, and
// trunk.ts, where every raised arm drawn has it): how far, feet, and it there.
const armRisen = (
	b: Body,
	chest: V3,
	pelvis: V3,
	arm: Limb,
	girdle: number,
): { arm: Limb; by: number } => {
	if (girdle === 0) {
		return { arm, by: 0 };
	}
	const { root, mid } = arm;
	const f = (chest.f - pelvis.f) / b.torso;
	const u = (chest.u - pelvis.u) / b.torso;
	const l = Math.hypot(mid.f - root.f, mid.s - root.s, mid.u - root.u) || 1;
	const down = -((mid.f - root.f) * f + (mid.u - root.u) * u) / l;
	const by = girdle * shoulderRise(down) * b.H;
	const on = (p: V3): V3 => v3(p.f + f * by, p.s, p.u + u * by);
	return {
		arm: {
			root: on(root),
			mid: on(mid),
			end: on(arm.end),
			...(arm.tip ? { tip: on(arm.tip) } : {}),
		},
		by,
	};
};

// An arm built from its angles - the upper arm swung `shDeg`, the elbow
// bent `elDeg` more, the whole arm `abRad` out from his side (already
// widened for a raised arm), each segment `reach` times its length - and
// its hand bent `wrDeg` at the wrist.
const buildArm = (
	b: Body,
	chest: V3,
	shDeg: number,
	elDeg: number,
	abRad: number,
	reach: number,
	wrDeg: number,
	side: 1 | -1,
): Limb => {
	// (Each bone's way: its angle in the plane he faces along - 0 straight down,
	// 90 straight ahead - and out from his side. The sums of that done the once,
	// and nothing made to hold them: every arm of every man there is.)
	const flat = Math.cos(abRad);
	const out = side * Math.sin(abRad);
	const root = shoulderOf(b, chest, side);
	const upper = b.upper * reach;
	const fore = b.fore * reach;
	const hand = b.handR * 2.2;
	const a = shDeg * RAD;
	const mid = v3(
		root.f + Math.sin(a) * flat * upper,
		root.s + out * upper,
		root.u + -Math.cos(a) * flat * upper,
	);
	const c = (shDeg + elDeg) * RAD;
	const end = v3(
		mid.f + Math.sin(c) * flat * fore,
		mid.s + out * fore,
		mid.u + -Math.cos(c) * flat * fore,
	);
	const h = (shDeg + elDeg + wrDeg) * RAD;
	const tip = v3(
		end.f + Math.sin(h) * flat * hand,
		end.s + out * hand,
		end.u + -Math.cos(h) * flat * hand,
	);
	return { root, mid, end, tip };
};

const armLimb = (
	b: Body,
	chest: V3,
	shDeg: number,
	elDeg: number,
	abDeg: number,
	wrDeg: number,
	side: 1 | -1,
	tuck = 0,
	girdle = 0,
): Limb => {
	const up = reachOf(shDeg);
	return buildArm(
		b,
		chest,
		shDeg,
		elDeg,
		(abDeg + Math.max(0, RAISED_OUT - abDeg) * up * (1 - tuck)) * RAD,
		1 + (stretchOf(shDeg, tuck) - 1) * (1 - girdle),
		wrDeg,
		side,
	);
};

// HIS ARM GOING OUT STRAIGHT GOES OUT AS AN ARM DOES: past this share of
// his reach (shoulder to wrist), eased on toward ARM_SOFT_MOST of it, never
// stopped at it. (Held straight up to his length and stopped dead there,
// his elbow went from bent to locked in a frame or two as his hands went out
// - a pass let go, a ball picked up off his dribble, a shot - and the elbow
// is quickest to move just short of straight: the body scorecard, 12-18,
// most of the elbows that snapped at a pass's release, a pick-up or a catch.
// As a man's does, it slows as it straightens - see softReach, his legs.)
const ARM_SOFT_FROM = 0.9;
const ARM_SOFT_MOST = 0.997;
const armReachSoft = (d: number, whole: number): number => {
	const from = whole * ARM_SOFT_FROM;
	if (d <= from) {
		return d;
	}
	const span = whole * (ARM_SOFT_MOST - ARM_SOFT_FROM);
	return from + span * Math.tanh((d - from) / span);
};
// The arm that puts his wrist at `target`, worked back from the arm's own
// geometry (the cartoon reach included): out from his side as far as the
// target is, then shoulder and elbow from the triangle the two bones make.
// (`film`: a filmed man's, his arm its own length and as straight as he had it.)
const armAim = (
	b: Body,
	chest: V3,
	target: V3,
	side: 1 | -1,
	tuck = 0,
	film = false,
) => {
	const root = shoulderOf(b, chest, side);
	let reach = 1;
	let sh = 0;
	let el = 0;
	let ab = 0;
	for (let it = 0; it < (film ? 1 : 3); it++) {
		const L1 = b.upper * reach;
		const L2 = b.fore * reach;
		const out = (side * (target.s - root.s)) / (L1 + L2);
		ab = Math.asin(Math.min(0.95, Math.max(-0.95, out)));
		const c = Math.cos(ab);
		const F = (target.f - root.f) / c;
		const U = (target.u - root.u) / c;
		const D = Math.max(
			Math.abs(L1 - L2) + 0.01,
			film ? Math.hypot(F, U) : armReachSoft(Math.hypot(F, U), L1 + L2),
		);
		el = Math.acos(
			Math.min(1, Math.max(-1, (D * D - L1 * L1 - L2 * L2) / (2 * L1 * L2))),
		);
		sh =
			Math.atan2(F, -U) - Math.atan2(L2 * Math.sin(el), L1 + L2 * Math.cos(el));
		reach = stretchOf(sh / RAD, tuck);
	}
	return { sh, el, ab, reach };
};
// (His pose with none of his upper body's own turn, nor over his feet: what
// his arms are built in.)
const unturned = (q: Pose): Pose => ({
	...q,
	twist: 0,
	tilt: 0,
	sideBend: 0,
	pitch: 0,
	roll: 0,
});
// The angles (degrees) that put his `hand` at `at` - in his own frame as
// his arms are built, before his shoulders turn: forward, out to that
// hand's side, and up over his hips (feet).
export const armReaching = (
	b: Body,
	q: Pose,
	hand: Hand,
	at: { f: number; s: number; u: number },
): { sh: number; el: number; ab: number } => {
	const side = hand === "L" ? 1 : -1;
	const sk = skeleton(b, unturned(q));
	const arm = armAim(
		b,
		sk.chest,
		v3(at.f, side * at.s, sk.pelvis.u + at.u),
		side,
	);
	return { sh: arm.sh / RAD, el: arm.el / RAD, ab: arm.ab / RAD };
};

const armTo = (
	b: Body,
	chest: V3,
	target: V3,
	wrDeg: number,
	side: 1 | -1,
	tuck = 0,
): Limb => {
	const { sh, el, ab, reach } = armAim(b, chest, target, side, tuck);
	return buildArm(b, chest, sh / RAD, el / RAD, ab, reach, wrDeg, side);
};

// WHICH WAY HIS ARMS GO, and back from that to the angles that have them so. The angles
// go round: half way in each of them, from an arm out in front of him to one up past
// his head, is not an arm half way there. The ways his upper arms and his forearms
// point do not, and can be added up and shared out like anything else (see shotForm.ts,
// where real men's are).
const WAYS_CHEST = v3(0, 0, 4);
export type ArmWay = { up: V3; fore: V3 };
export type FilmedArms = Pick<
	Pose,
	"shN" | "elN" | "abN" | "elbowN" | "shF" | "elF" | "abF" | "elbowF"
>;
type ArmSaid = { sh: number; el: number; ab: number; elbow: number };
const wayOf = (a: V3, b: V3): V3 => {
	const [f, s, u] = [b.f - a.f, b.s - a.s, b.u - a.u];
	const l = Math.hypot(f, s, u) || 1;
	return v3(f / l, s / l, u / l);
};
const armSaid = (q: FilmedArms, side: 1 | -1): ArmSaid =>
	side === -1
		? { sh: q.shN, el: q.elN, ab: q.abN, elbow: q.elbowN }
		: { sh: q.shF, el: q.elF, ab: q.abF, elbow: q.elbowF };
const armMade = (b: Body, q: ArmSaid, side: 1 | -1, tuck = 0): Limb =>
	flared(
		armLimb(b, WAYS_CHEST, q.sh, q.el, q.ab, 0, side, tuck),
		q.elbow,
		side,
	);
export const armWay = (q: FilmedArms, side: 1 | -1): ArmWay => {
	const { root, mid, end } = armMade(bodyOf(78), armSaid(q, side), side);
	return { up: wayOf(root, mid), fore: wayOf(mid, end) };
};
const armTold = (
	{ up, fore }: ArmWay,
	side: 1 | -1,
	was: ArmSaid | undefined,
	tuck = 0,
): ArmSaid => {
	const b = bodyOf(78);
	const root = shoulderOf(b, WAYS_CHEST, side);
	const on = (p: V3, w: V3, l: number): V3 => {
		const k = l / (Math.hypot(w.f, w.s, w.u) || 1);
		return v3(p.f + w.f * k, p.s + w.s * k, p.u + w.u * k);
	};
	// (Its bones at their own length: raised, all of it is a little longer - see
	// stretchOf - which turns nothing.)
	const mid = on(root, up, b.upper);
	const end = on(mid, fore, b.fore);
	const aim = armAim(b, WAYS_CHEST, end, side, 0, true);
	const sh =
		aim.sh / RAD + 360 * Math.round(((was?.sh ?? 90) - aim.sh / RAD) / 360);
	const el = aim.el / RAD;
	// (Raised, it is a little out from him already: see armLimb.)
	const out = aim.ab / RAD;
	const k = Math.min(0.9, reachOf(sh) * (1 - tuck));
	const ab = out >= RAISED_OUT ? out : (out - RAISED_OUT * k) / (1 - k);
	// (And his elbow round the line from his shoulder to his hand.)
	const plain = buildArm(b, WAYS_CHEST, sh, el, aim.ab, 1, 0, side);
	const far = (q: V3) => Math.hypot(q.f - mid.f, q.s - mid.s, q.u - mid.u);
	const l = wayOf(root, end);
	const x = v3(mid.f - root.f, mid.s - root.s, mid.u - root.u);
	const along = x.f * l.f + x.s * l.s + x.u * l.u;
	const round = Math.hypot(
		x.f - along * l.f,
		x.s - along * l.s,
		x.u - along * l.u,
	);
	let elbow = 0;
	if (round > 0.01) {
		const deg =
			(2 * Math.asin(Math.min(1, far(plain.mid) / (2 * round)))) / RAD;
		if (far(flared(plain, deg, side).mid) < far(plain.mid)) {
			elbow = deg;
		}
	}
	return { sh, el, ab, elbow };
};
export const armsTold = (
	n: ArmWay,
	f: ArmWay,
	was?: FilmedArms,
): FilmedArms => {
	const N = armTold(n, -1, was && armSaid(was, -1));
	const F = armTold(f, 1, was && armSaid(was, 1));
	return {
		shN: N.sh,
		elN: N.el,
		abN: N.ab,
		elbowN: N.elbow,
		shF: F.sh,
		elF: F.el,
		abF: F.ab,
		elbowF: F.elbow,
	};
};

// HIS ARM HELD WHERE IT POINTS while his chest goes over under it: `on` is his pose
// with his chest gone, `q` before it; that arm in `on` turned back by what his chest has
// turned since, `w` of it, and his hand still over the way it was.
export const armHeld = <T extends Pose>(
	q: T,
	on: T,
	side: 1 | -1,
	w: number,
): T => {
	const was = armSaid(q, side);
	const { root, mid, end } = armMade(bodyOf(78), was, side, q.tuck);
	const zero = v3(0, 0, 0);
	const out = turnUpper(q, zero, 1);
	const back = turnUpper(on, zero, 1, 1, true);
	const from = out(zero);
	const to = back(zero);
	const held = (a: V3, b: V3): V3 => {
		const p = out(v3(b.f - a.f, b.s - a.s, b.u - a.u));
		const c = back(v3(p.f - from.f, p.s - from.s, p.u - from.u));
		return v3(c.f - to.f, c.s - to.s, c.u - to.u);
	};
	const at = armTold(
		{ up: held(root, mid), fore: held(mid, end) },
		side,
		was,
		q.tuck,
	);
	const sh = was.sh + (at.sh - was.sh) * w;
	const el = was.el + (at.el - was.el) * w;
	const ab = was.ab + (at.ab - was.ab) * w;
	const elbow = was.elbow + (at.elbow - was.elbow) * w;
	const turns = was.sh + was.el - sh - el;
	return side === -1
		? { ...on, shN: sh, elN: el, abN: ab, elbowN: elbow, wrN: q.wrN + turns }
		: { ...on, shF: sh, elF: el, abF: ab, elbowF: elbow, wrF: q.wrF + turns };
};

// The arm with its elbow swung `deg` degrees out about the line from his
// shoulder to his hand - the hand where it was, the elbow out wide.
const flared = (arm: Limb, deg: number, side: 1 | -1): Limb => {
	if (deg === 0) {
		return arm;
	}
	const a = arm.root;
	const ax = v3(arm.end.f - a.f, arm.end.s - a.s, arm.end.u - a.u);
	const l = Math.hypot(ax.f, ax.s, ax.u) || 1;
	const k = v3(ax.f / l, ax.s / l, ax.u / l);
	const v = v3(arm.mid.f - a.f, arm.mid.s - a.s, arm.mid.u - a.u);
	const kv = k.f * v.f + k.s * v.s + k.u * v.u;
	const kxv = v3(
		k.s * v.u - k.u * v.s,
		k.u * v.f - k.f * v.u,
		k.f * v.s - k.s * v.f,
	);
	const turn = (phi: number): V3 => {
		const c = Math.cos(phi);
		const s = Math.sin(phi);
		return v3(
			a.f + v.f * c + kxv.f * s + k.f * kv * (1 - c),
			a.s + v.s * c + kxv.s * s + k.s * kv * (1 - c),
			a.u + v.u * c + kxv.u * s + k.u * kv * (1 - c),
		);
	};
	const one = turn(deg * RAD);
	const two = turn(-deg * RAD);
	return { ...arm, mid: side * one.s >= side * two.s ? one : two };
};

// THE SAME OFF THE SHOULDER HE HAS. His upper body turned on his hips, or
// leant over with him, his shoulders have gone round with it: an arm put on
// something then - a ball, the rim - goes out from where his shoulder is
// now, not from where it would be with him stood square. (It was from there:
// whatever turn his shoulders had was gone the moment both hands were on
// the ball, his chest squared up under a collar still turned.) His upper
// body's own way round is read off his shoulders and the top of his chest,
// which nothing done to him since has bent; the arm is worked out in it, its
// elbow out by `out` degrees (see flared), and turned out again with it.
export const armOff = (
	b: Body,
	sk: Skeleton,
	target: V3,
	wrDeg: number,
	side: 1 | -1,
	tuck = 0,
	out = 0,
): Limb => {
	const c = sk.chest;
	const [r, l] = shouldersSet(sk);
	const wide = 2 * b.shoulderW;
	const acF = (l.f - r.f) / wide;
	const acS = (l.s - r.s) / wide;
	const acU = (l.u - r.u) / wide;
	const upF = (c.f - (l.f + r.f) / 2) / b.shoulderDrop;
	const upS = (c.s - (l.s + r.s) / 2) / b.shoulderDrop;
	const upU = (c.u - (l.u + r.u) / 2) / b.shoulderDrop;
	const onF = acS * upU - acU * upS;
	const onS = acU * upF - acF * upU;
	const onU = acF * upS - acS * upF;
	const f = target.f - c.f;
	const s = target.s - c.s;
	const u = target.u - c.u;
	const arm = flared(
		armTo(
			b,
			v3(0, 0, 0),
			v3(
				f * onF + s * onS + u * onU,
				f * acF + s * acS + u * acU,
				f * upF + s * upS + u * upU,
			),
			wrDeg,
			side,
			tuck,
		),
		out,
		side,
	);
	const back = (p: V3): V3 =>
		v3(
			c.f + p.f * onF + p.s * acF + p.u * upF,
			c.s + p.f * onS + p.s * acS + p.u * upS,
			c.u + p.f * onU + p.s * acU + p.u * upU,
		);
	return {
		root: back(arm.root),
		mid: back(arm.mid),
		end: back(arm.end),
		tip: back(arm.tip!),
	};
};

// HANDS ON HIS HIPS, AND ARMS CROSSED - arms his angles cannot give him
// (they bend the elbow in the plane the arm swings out in, so a hand can't
// come back in to his side with the elbow out): worked out from where the
// hand goes, the elbow then swung out.
// (The wrist on his hip: back a touch from his side, out past his hip joint,
// up at his waist - from his hips' middle, feet.)
const ON_HIP = { f: -0.08, s: 0.26, u: 0.3 };
// HIS ARMS FOLDED, as a man folds them: both forearms across the bottom of
// his chest, all but level, one over the other - his right over his left -
// each wrist at the other arm, its elbow come in and forward to bring it
// there; his right hand round the outside of his left arm above its elbow,
// its fingers back round it, his left hand tucked in under his right arm
// against his side. Worked out in his chest's own frame (up his spine, and
// square to it forward), so leant back in a seat they lie on his chest as
// they do stood - not out in front of him. Each as a share of him: across,
// of the width of his shoulders; down from the top of his chest, of his
// upper arm (his shoulders' drop besides); out in front, his chest's
// half-depth and so many of his forearm's thicknesses (the left against
// him, the right on it); which way his elbow goes (forward, out to its own
// side, down - the bones' lengths put it on that side of the line from his
// shoulder to his wrist); and his hand off his wrist - back, out toward the
// other arm, up.
const FOLD = {
	across: 0.38,
	down: 0.56,
	underDown: 0.226,
	under: 1,
	over: 2,
	elbow: { fwd: 0.45, out: 0.55, down: 1 },
	hand: { back: 0.62, out: 0.7, up: -0.2 },
	tuck: { back: 0.3, out: 0.9, up: 0.3 },
} as const;
const foldedArm = (
	b: Body,
	chest: V3,
	pelvis: V3,
	side: 1 | -1,
	lap: number,
): Limb => {
	// (His spine, and forward square to it.)
	const sf = chest.f - pelvis.f;
	const su = chest.u - pelvis.u;
	const sl = Math.hypot(sf, su) || 1;
	const upF = sf / sl;
	const upU = su / sl;
	const over = side < 0;
	// (A way in his chest's frame, as his.)
	const way = (f: number, s: number, u: number) =>
		v3(upU * f + upF * u, s, -upF * f + upU * u);
	const down =
		b.shoulderDrop + b.upper * (FOLD.down + (over ? 0 : FOLD.underDown));
	const out = b.depth / 2 + b.foreR * (over ? FOLD.over : FOLD.under);
	const d0 = way(out, -side * b.shoulderW * FOLD.across, -down);
	const root = shoulderOf(b, chest, side);
	let end = v3(chest.f + d0.f, d0.s, chest.u + d0.u + lap);
	// The elbow from the bones' lengths, on the side of the line from his
	// shoulder to his wrist his elbow goes.
	const L1 = b.upper;
	const L2 = b.fore;
	let tf = end.f - root.f;
	let ts = end.s - root.s;
	let tu = end.u - root.u;
	let dl = Math.hypot(tf, ts, tu) || 1;
	const D = Math.min(L1 + L2 - 1e-3, Math.max(Math.abs(L1 - L2) + 1e-3, dl));
	if (D !== dl) {
		end = v3(
			root.f + (tf * D) / dl,
			root.s + (ts * D) / dl,
			root.u + (tu * D) / dl,
		);
		tf = (tf * D) / dl;
		ts = (ts * D) / dl;
		tu = (tu * D) / dl;
		dl = D;
	}
	const kf = tf / dl;
	const ks = ts / dl;
	const ku = tu / dl;
	const x = (dl * dl + L1 * L1 - L2 * L2) / (2 * dl);
	const h = Math.sqrt(Math.max(0, L1 * L1 - x * x));
	const pole = way(FOLD.elbow.fwd, side * FOLD.elbow.out, -FOLD.elbow.down);
	const pk = pole.f * kf + pole.s * ks + pole.u * ku;
	let of = pole.f - kf * pk;
	let os = pole.s - ks * pk;
	let ou = pole.u - ku * pk;
	const ol = Math.hypot(of, os, ou) || 1;
	of /= ol;
	os /= ol;
	ou /= ol;
	const mid = v3(
		root.f + kf * x + of * h,
		root.s + ks * x + os * h,
		root.u + ku * x + ou * h,
	);
	// His hand round the other arm (his right) or in under it (his left).
	const w = over ? FOLD.hand : FOLD.tuck;
	const hd = way(-w.back, -side * w.out, w.up);
	const hl = Math.hypot(hd.f, hd.s, hd.u) || 1;
	const reach = b.handR * 2.2;
	return {
		root,
		mid,
		end,
		tip: v3(
			end.f + (hd.f / hl) * reach,
			end.s + (hd.s / hl) * reach,
			end.u + (hd.u / hl) * reach,
		),
	};
};
// One arm going over into another, `w` of the way: the wrist moved along
// from where it was to where it goes, and the arm put back together to it -
// each bone its own length all the way, the elbow out the way the two have
// it between them. (Slid straight across from the one to the other, the
// joints cut the corner and the forearm shrank a third of its length on the
// way, going to a hand on his hip or his knee, arms crossed.)
const hump = (x: number) => x * (2 - x);
// Where his elbow is round the line `k` from his shoulder to his wrist,
// told from out, down and back of him: that way as it is with his arm out
// ahead of him to his own side, the middle of where it goes, carried over
// with the arm to `k` by the shortest turn there (so it is told alike all
// over but straight in behind his back, where no arm goes) - and the way a
// quarter turn on from it.
export const ARM_MID = { f: 0.8, s: 0.6 };
const ELBOW_WAY = { f: -0.42, s: 0.56, u: -0.714 };
export const elbowFrame = (k: V3, side: number) => {
	const ms = side * ARM_MID.s;
	const es = side * ELBOW_WAY.s;
	const over =
		(ELBOW_WAY.f * k.f + es * k.s + ELBOW_WAY.u * k.u) /
		Math.max(1e-3, 1 + ARM_MID.f * k.f + ms * k.s);
	const from = v3(
		ELBOW_WAY.f - over * (ARM_MID.f + k.f),
		es - over * (ms + k.s),
		ELBOW_WAY.u - over * k.u,
	);
	return {
		from,
		cross: v3(
			k.s * from.u - k.u * from.s,
			k.u * from.f - k.f * from.u,
			k.f * from.s - k.s * from.f,
		),
	};
};
const elbowRound = (l: Limb, side: number) => {
	const kf = l.end.f - l.root.f;
	const ks = l.end.s - l.root.s;
	const ku = l.end.u - l.root.u;
	const d = Math.hypot(kf, ks, ku) || 1;
	const { from, cross } = elbowFrame(v3(kf / d, ks / d, ku / d), side);
	const pf = l.mid.f - l.root.f;
	const ps = l.mid.s - l.root.s;
	const pu = l.mid.u - l.root.u;
	const y = cross.f * pf + cross.s * ps + cross.u * pu;
	const x = from.f * pf + from.s * ps + from.u * pu;
	return { at: Math.atan2(y, x), bend: Math.hypot(x, y) };
};
// (As near each other as this, his elbow goes over by the shortest way.)
const ELBOWS_NEAR = Math.PI / 2;
// (An arm let down from over him: his hand goes by way of so far out in front of him,
// a little out to its own side, of how long his arm is - twice as far as it gets.)
const ROUND_FRONT = { f: 1.35, s: 0.35, u: 0.1 };
// (`side`: which arm it is, 1 his left - told, wherever it can be: with his
// shoulders turned right round on his hips, his right one is over to his left,
// and an arm taken for the other had its elbow thrown to the other side.)
export const mixArm = (
	a: Limb,
	b: Limb,
	w: number,
	side = a.root.s < 0 ? -1 : 1,
	// (Let down from up over him, or put up there: out round in front of him.)
	infront = false,
): Limb => {
	if (w <= 0) {
		return a;
	}
	if (w >= 1) {
		return b;
	}
	const m = (p: V3, o: V3) =>
		v3(p.f + (o.f - p.f) * w, p.s + (o.s - p.s) * w, p.u + (o.u - p.u) * w);
	const sub = (p: V3, o: V3) => v3(p.f - o.f, p.s - o.s, p.u - o.u);
	const len = (v: V3) => Math.hypot(v.f, v.s, v.u);
	const root = m(a.root, b.root);
	const L1 =
		len(sub(a.mid, a.root)) +
		(len(sub(b.mid, b.root)) - len(sub(a.mid, a.root))) * w;
	const L2 =
		len(sub(a.end, a.mid)) +
		(len(sub(b.end, b.mid)) - len(sub(a.end, a.mid))) * w;
	let end = m(a.end, b.end);
	// (Straight from the one to the other can be in through his shoulder - a
	// hand up onto his head - his whole arm whipped round as it went by it.
	// So as near it as that, round in front of him instead.)
	// (No further round than either has it: from a hand that near him already it
	// starts there.)
	const pa = sub(a.end, a.root);
	const pb = sub(b.end, b.root);
	const near = Math.min((L1 + L2) * 0.42, len(pa), len(pb));
	const go = sub(pb, pa);
	const gg = go.f * go.f + go.s * go.s + go.u * go.u;
	const by =
		gg < 1e-6
			? 0
			: Math.max(
					0,
					Math.min(1, -(pa.f * go.f + pa.s * go.s + pa.u * go.u) / gg),
				);
	const past = Math.hypot(pa.f + go.f * by, pa.s + go.s * by, pa.u + go.u * by);
	if (infront) {
		const out = 2 * w * (1 - w);
		const to = (L1 + L2) * out;
		end = v3(
			root.f + pa.f * (1 - w) ** 2 + pb.f * w * w + ROUND_FRONT.f * to,
			root.s + pa.s * (1 - w) ** 2 + pb.s * w * w + ROUND_FRONT.s * to * side,
			root.u + pa.u * (1 - w) ** 2 + pb.u * w * w + ROUND_FRONT.u * to,
		);
	} else if (past < near && by > 0 && by < 1) {
		const bow =
			(near - past) * (w < by ? hump(w / by) : hump((1 - w) / (1 - by)));
		end = v3(end.f + bow * 0.85, end.s + bow * 0.53 * side, end.u);
	}
	let toEnd = sub(end, root);
	let d = len(toEnd);
	if (d < 1e-6 || L1 < 1e-6 || L2 < 1e-6) {
		return {
			root,
			mid: m(a.mid, b.mid),
			end,
			...(a.tip && b.tip ? { tip: m(a.tip, b.tip) } : {}),
		};
	}
	// (Out of reach: the wrist as far as the arm goes along the way to it;
	// too near: as near as it folds.)
	const most = (L1 + L2) * 0.9999;
	const least = Math.abs(L1 - L2) + 1e-4;
	const D = Math.min(most, Math.max(least, d));
	if (D !== d) {
		end = v3(
			root.f + (toEnd.f * D) / d,
			root.s + (toEnd.s * D) / d,
			root.u + (toEnd.u * D) / d,
		);
		toEnd = sub(end, root);
		d = D;
	}
	const k = v3(toEnd.f / d, toEnd.s / d, toEnd.u / d);
	const x = (d * d + L1 * L1 - L2 * L2) / (2 * d);
	const h = Math.sqrt(Math.max(0, L1 * L1 - x * x));
	// The elbow the way the two have it between them: turned round the line
	// from shoulder to wrist from the one's way to the other's, by way of
	// out, down and back of him, where elbows go. (Not at the middle of the
	// two: where they point nearly opposite ways - a hand coming down off
	// his head - that is at the line itself, and his elbow jumped across it
	// in one frame. Nor the shorter way round, which can be in through him.)
	const ra = elbowRound(a, side);
	const rb = elbowRound(b, side);
	// (The straighter one's say in it the less: an arm out straight bends no
	// way.)
	const wa = ra.bend * (1 - w);
	const wb = rb.bend * w;
	// (Either side of straight in and up in front of him, and next to each
	// other there, just over it from the one to the other: not all the way round
	// his arm and back.)
	let way = rb.at - ra.at;
	if (Math.abs(way) > 2 * Math.PI - ELBOWS_NEAR) {
		way -= Math.sign(way) * 2 * Math.PI;
	}
	const turn = wa + wb < 1e-9 ? ra.at : ra.at + (way * wb) / (wa + wb);
	const { from, cross } = elbowFrame(k, side);
	const c = Math.cos(turn);
	const s = Math.sin(turn);
	const out = v3(
		from.f * c + cross.f * s,
		from.s * c + cross.s * s,
		from.u * c + cross.u * s,
	);
	const ol = Math.hypot(out.f, out.s, out.u) || 1;
	const mid = v3(
		root.f + k.f * x + (out.f / ol) * h,
		root.s + k.s * x + (out.s / ol) * h,
		root.u + k.u * x + (out.u / ol) * h,
	);
	if (!a.tip || !b.tip) {
		return { root, mid, end };
	}
	// The hand off the wrist the way the two point it between them, its own
	// length.
	const ha = sub(a.tip, a.end);
	const hb = sub(b.tip, b.end);
	const hl = len(ha) + (len(hb) - len(ha)) * w;
	const hd = m(ha, hb);
	const hn = len(hd) || 1;
	return {
		root,
		mid,
		end,
		tip: v3(
			end.f + (hd.f / hn) * hl,
			end.s + (hd.s / hn) * hl,
			end.u + (hd.u / hn) * hl,
		),
	};
};
// (A hand on his knee: on top of his thigh just above it.)
const ON_KNEE = { f: 0.12, u: 0.34 };
// (A flexed arm's fist: out past his shoulder and up by his head.)
const FLEX = { f: 0.12, s: 0.5, u: 0.6 };
const shapedArm = (
	b: Body,
	chest: V3,
	pelvis: V3,
	arm: Limb,
	side: 1 | -1,
	hip: number,
	fold: number,
	knee: number,
	leg: Limb,
	flex: number,
	tee = 0,
	head = 0,
	lap = 0,
): Limb => {
	let out = arm;
	if (flex > 0) {
		const sh = shoulderOf(b, chest, side);
		const at = v3(sh.f + FLEX.f, sh.s + side * FLEX.s, sh.u + FLEX.u);
		out = mixArm(
			out,
			flared(armTo(b, chest, at, 20, side), 90, side),
			flex,
			side,
		);
	}
	if (knee > 0) {
		// (Out off the top of his thigh as far as his trousers are.)
		const tf = leg.mid.f - leg.root.f;
		const tu = leg.mid.u - leg.root.u;
		const tl = Math.hypot(tf, tu) || 1;
		const up = (b.over ?? 0) * (tf < 0 ? -1 : 1);
		const at = v3(
			leg.mid.f + ON_KNEE.f - (tu / tl) * up,
			leg.mid.s,
			leg.mid.u + ON_KNEE.u + (tf / tl) * up,
		);
		out = mixArm(
			out,
			flared(armTo(b, chest, at, 10, side), 20, side),
			knee,
			side,
		);
	}
	if (hip > 0) {
		const at = v3(
			pelvis.f + ON_HIP.f,
			side * (b.hipW + ON_HIP.s),
			pelvis.u + ON_HIP.u,
		);
		out = mixArm(
			out,
			flared(armTo(b, chest, at, -30, side), 80, side),
			hip,
			side,
		);
	}
	if (fold > 0) {
		out = mixArm(out, foldedArm(b, chest, pelvis, side, lap), fold, side);
	}
	if (tee > 0) {
		// The T: his right hand the bar of it, flat across in front of his
		// face, the elbow out; his left the stem, stood up under it, the
		// fingertips at the middle of his right palm.
		const sh = shoulderOf(b, chest, side);
		const bar = side < 0;
		const at = bar
			? v3(chest.f + TEE.f, side * TEE.barS, sh.u + TEE.barU)
			: v3(chest.f + TEE.f - 0.04, side * TEE.stemS, sh.u + TEE.stemU);
		out = mixArm(
			out,
			flared(armTo(b, chest, at, bar ? -70 : 0, side), bar ? 88 : 12, side),
			tee,
			side,
		);
	}
	if (head > 0) {
		// His hand up on top of his head, the fingers laid over it, the elbow
		// out wide.
		const top = chest.u + b.neck + b.headR * ON_HEAD.u;
		const at = v3(
			chest.f + b.headR * ON_HEAD.f,
			side * b.headR * ON_HEAD.s,
			top,
		);
		out = mixArm(
			out,
			flared(armTo(b, chest, at, 60, side), 105, side),
			head,
			side,
		);
	}
	return out;
};
// HIS HANDS AT HIMSELF: at his face, over his heart, together in front of
// him - each worked out from where the hand goes
// (see armTo), its elbow let out a little, and the hand itself laid the
// way it lies there (fingers up his face, across his chest).
const handAt = (
	b: Body,
	chest: V3,
	wrist: V3,
	fingers: V3,
	flare: number,
	side: 1 | -1,
): Limb => {
	const arm = flared(armTo(b, chest, wrist, 0, side), flare, side);
	const l = Math.hypot(fingers.f, fingers.s, fingers.u) || 1;
	const reach = b.handR * 2.2;
	return {
		...arm,
		tip: v3(
			arm.end.f + (fingers.f / l) * reach,
			arm.end.s + (fingers.s / l) * reach,
			arm.end.u + (fingers.u / l) * reach,
		),
	};
};
// (At his face: the wrist under his chin, out in front of it - the palm
// over his mouth - or up under his eyes, the fingers over them; head radii
// from its middle. Over his heart: the wrist in at the middle of his chest,
// the fingers across onto his left side - feet, below his shoulders and out
// in front of his chest's middle. Together: the wrists a hand's width
// apart, at least.)
const AT_FACE = { f: 1, s: 0.08, lo: 1.35, hi: 0.55, across: 0.3 };
// (Bowed, his face is further over than his chest is under it: the hand laid
// along it as far over, at most this: degrees.)
const FACE_BOWED = 40;
const atFace = (
	b: Body,
	q: Pose,
	chest: V3,
	head: V3,
	side: 1 | -1,
): { wrist: V3; fingers: V3 } => {
	const hi = q.faceHi;
	const r = b.headR;
	const over = Math.min(
		FACE_BOWED * RAD,
		Math.max(0, Math.atan2(head.f - r * 0.12 - chest.f, head.u - chest.u)),
	);
	const c = Math.cos(over);
	const s = Math.sin(over);
	const f = r * AT_FACE.f;
	const u = -r * (AT_FACE.lo + (AT_FACE.hi - AT_FACE.lo) * hi);
	return {
		wrist: v3(
			head.f + f * c + u * s,
			head.s + side * r * (AT_FACE.s + AT_FACE.across * hi),
			head.u - f * s + u * c,
		),
		fingers: v3(s, -side * (0.1 + 0.25 * hi), c),
	};
};
const AT_HEART = { f: 0.42, s: 0.04, u: 0.48, lower: 0.18 };
const CLASP_S = 0.07;
const CLASP_LOW = { apart: 0.08, over: 0.07 };
const gestured = (
	b: Body,
	q: Pose,
	chest: V3,
	head: V3,
	arm: Limb,
	side: 1 | -1,
	thigh: Limb,
	lap = 0,
): Limb => {
	let out = arm;
	const face = side < 0 ? q.faceN : q.faceF;
	const heart = side < 0 ? q.heartN : q.heartF;
	const top = side < 0 ? q.onHeadN : q.onHeadF;
	if (top > 0 && q.nod !== 0) {
		// A hand on his head (see shapedArm) where his head is, bowed or
		// tipped back.
		const r = b.headR;
		const tip = Math.atan2(head.f - chest.f, head.u - chest.u);
		const f0 = r * (ON_HEAD.f - 0.12);
		const u0 = r * (ON_HEAD.u - 1);
		const at = v3(
			head.f + f0 * Math.cos(tip) + u0 * Math.sin(tip),
			side * r * ON_HEAD.s,
			head.u - f0 * Math.sin(tip) + u0 * Math.cos(tip),
		);
		// (Coming in as his head goes, so nothing jumps as it comes up level.)
		const going = Math.min(1, Math.abs(q.nod) / 8);
		out = mixArm(
			out,
			flared(armTo(b, chest, at, 60, side), 105, side),
			top * going,
			side,
		);
	}
	if (q.clasp > 0) {
		// (Up at his chin, pressed together, the fingers up; down at his
		// middle, at the buttons of his jacket, across.)
		const low = Math.min(1, Math.max(0, (-q.claspUp - 0.4) / 0.5));
		// (Low, one hand in the other: his right over his left, in front of
		// it, round it - the wrists apart so the fingers end on the other
		// hand, not past it.)
		const over = side < 0 ? CLASP_LOW.over : 0;
		const at = v3(
			chest.f + q.claspOut + over * low,
			side * (CLASP_S + q.claspApart / 2 + CLASP_LOW.apart * low),
			chest.u - b.shoulderDrop + q.claspUp + lap * low,
		);
		// (Gripping something by its top: the fingers over it and down.)
		const g = q.claspGrip;
		out = mixArm(
			out,
			handAt(
				b,
				chest,
				at,
				v3(
					0.35 + 0.35 * g,
					-side * (0.15 + 0.45 * low) * (1 - g) - side * 0.12 * g,
					(1 - 1.6 * low) * (1 - g) - 0.85 * g,
				),
				15 + 15 * low,
				side,
			),
			q.clasp,
			side,
		);
	}
	if (q.inHands > 0) {
		// Held up in both hands, its face to his eyes: each wrist under a
		// side of its foot, the fingers up behind it.
		const low = Math.min(1, Math.max(0, (-q.claspUp - 0.4) / 0.5));
		const r = b.headR;
		// (As far out in front of him as he is deep: a big man's hands, as far
		// off his chest as another's, were in his shirt.)
		const deep = Math.max(0, b.depth - typicalBody().depth);
		const fr = inHandsAt(
			v3(
				chest.f + q.claspOut + deep,
				0,
				chest.u - b.shoulderDrop + q.claspUp + lap * low,
			),
			v3(head.f + r * EYE_OF_HEAD.f, 0, head.u + r * EYE_OF_HEAD.u),
		);
		const w = IN_HANDS_WRIST;
		const g = IN_HANDS_FINGERS;
		out = mixArm(
			out,
			handAt(
				b,
				chest,
				inHandsPoint(fr, v3(w.f, side * w.s, w.u)),
				inHandsWay(fr, v3(g.f, side * g.s, g.u)),
				IN_HANDS_FLARE,
				side,
			),
			q.inHands,
			side,
		);
	}
	if (q.hung > 0) {
		// Each hand at its corner of it, hanging in front of him.
		const { wrist, fingers } = hungWrist(
			v3(
				chest.f + q.claspOut,
				(side * HUNG_APART) / 2,
				chest.u - b.shoulderDrop + q.claspUp,
			),
			side,
			b.H,
		);
		out = mixArm(
			out,
			handAt(b, chest, wrist, fingers, HUNG_FLARE, side),
			q.hung,
			side,
		);
	}
	if (q.camera > 0) {
		// The camera up to his right eye (see cameraHold.ts): each wrist
		// where its hand holds it.
		const r = b.headR;
		const eye = v3(
			head.f + r * EYE_OF_HEAD.f,
			head.s + r * EYE_OF_HEAD.s,
			head.u + r * EYE_OF_HEAD.u,
		);
		const right = side < 0;
		out = mixArm(
			out,
			handAt(
				b,
				chest,
				atEye(eye, right ? CAM_WRIST_R : CAM_WRIST_L),
				right ? CAM_FINGERS_R : CAM_FINGERS_L,
				right ? CAM_FLARE_R : CAM_FLARE_L,
				side,
			),
			q.camera,
			side,
		);
	}
	if (q.cameraLap > 0) {
		// Rested on his left thigh.
		const at = lapAt(thigh.root, thigh.mid, b.thighR);
		const right = side < 0;
		out = mixArm(
			out,
			handAt(
				b,
				chest,
				camPoint(at, CAM_LAP_DOWN, right ? CAM_WRIST_R : CAM_REST_L),
				right ? CAM_FINGERS_R : CAM_REST_FINGERS_L,
				right ? CAM_FLARE_R : CAM_FLARE_L,
				side,
			),
			q.cameraLap,
			side,
		);
	}
	if (heart > 0) {
		// His right hand across onto his left side, his left on it - a
		// little under it.
		const own = side > 0;
		const at = v3(
			chest.f + AT_HEART.f,
			own ? 0.22 : AT_HEART.s,
			chest.u - AT_HEART.u - (own && q.heartN > 0 ? AT_HEART.lower : 0),
		);
		out = mixArm(
			out,
			handAt(b, chest, at, v3(0.1, own ? 0.15 : 1, 0.45), own ? 25 : 10, side),
			heart,
			side,
		);
	}
	if (face > 0) {
		const { wrist, fingers } = atFace(b, q, chest, head, side);
		out = mixArm(out, handAt(b, chest, wrist, fingers, 18, side), face, side);
	}
	const drink = side < 0 ? q.drinkN : q.drinkF;
	if (drink > 0) {
		// The wrist out from his mouth up the way the bottle goes, the
		// fingers round it, across.
		const m = mouthOf(b, head);
		const a = (DRINK.up * Math.PI) / 180;
		const at = v3(
			m.f + DRINK.out * Math.cos(a),
			m.s + side * DRINK.s,
			m.u + DRINK.out * Math.sin(a),
		);
		out = mixArm(
			out,
			handAt(b, chest, at, v3(-0.2, -side, 0.35), 25, side),
			drink,
			side,
		);
	}
	return out;
};
// His mouth (his frame): so many head radii out in front of his head's
// middle and down from it.
const MOUTH = { f: 0.92, u: -0.5 };
export const mouthOf = (b: Body, head: V3): V3 =>
	v3(head.f + b.headR * MOUTH.f, head.s, head.u + b.headR * MOUTH.u);
// A bottle up to his mouth: his wrist so far out from it (feet), the way up
// it is tipped (degrees over level), and over to his side (feet) - its
// spout in his mouth from where his hand has it (see benchHeld.ts).
export const DRINK = { out: 0.46, up: 32, s: 0.05 };
// AN ARM ON ANOTHER MAN (see embrace.ts): round his back, in his hand. The
// wrist where it lies on him - as near it as the arm goes -, the elbow the
// way the arm goes round him, and the hand laid along him.
export type HandOn = {
	at: V3;
	// Which way (unit) his fingers go, his palm faces, and his elbow points.
	fingers: V3;
	palm: V3;
	elbow: V3;
	// How much of the arm it is (0 to 1).
	w: number;
	// How much his fingers go that way already, his arm on its way there (as
	// much as his arm, if not said).
	lay?: number;
	// His fingers round something in it (as his own pose has them, if not
	// said).
	grip?: FingerGrip;
	// The man it is on, for his fingers to lie on (his own frame, f s u as x y
	// z - see bodyShape.ts skinOf).
	skin?: Torso;
};
export type HoldOn = {
	// And how much further he leans, bends his knees and bows his head to
	// them (degrees).
	lean: number;
	knee: number;
	nod: number;
	R?: HandOn;
	L?: HandOn;
};
const ON_REACH = 0.985;
const armOn = (b: Body, arm: Limb, on: HandOn): Limb => {
	const { root } = arm;
	const L1 = b.upper;
	const L2 = b.fore;
	const to = v3(on.at.f - root.f, on.at.s - root.s, on.at.u - root.u);
	const d0 = Math.hypot(to.f, to.s, to.u) || 1e-6;
	const d = Math.min(
		(L1 + L2) * ON_REACH,
		Math.max(d0, Math.abs(L1 - L2) + 0.05),
	);
	const k = v3(to.f / d0, to.s / d0, to.u / d0);
	const x = (d * d + L1 * L1 - L2 * L2) / (2 * d);
	const h = Math.sqrt(Math.max(0, L1 * L1 - x * x));
	const e = on.elbow;
	const along = e.f * k.f + e.s * k.s + e.u * k.u;
	const p = v3(e.f - k.f * along, e.s - k.s * along, e.u - k.u * along);
	const pl = Math.hypot(p.f, p.s, p.u) || 1;
	const end = v3(root.f + k.f * d, root.s + k.s * d, root.u + k.u * d);
	const hand = b.handR * 2.2;
	return {
		root,
		mid: v3(
			root.f + k.f * x + (p.f / pl) * h,
			root.s + k.s * x + (p.s / pl) * h,
			root.u + k.u * x + (p.u / pl) * h,
		),
		end,
		tip: v3(
			end.f + on.fingers.f * hand,
			end.s + on.fingers.s * hand,
			end.u + on.fingers.u * hand,
		),
	};
};
// HIS FINGERS LAID ON HIM THE WAY HIS ARM COMES TO HIM: turned round on the
// man's body, flat on it as they were, toward the way his forearm goes along
// it - from this far round from that (degrees) less and less, to that much at
// the most. Told a way with no thought of the arm it is on the end of, his hand
// lay on a man bent back on its own wrist.
const ROUND_GIVES = 30;
const ROUND_MOST = 62;
const FLAT_FROM = 0.3;
const FLAT_ENOUGH = 0.7;
const laidWith = (l: Limb, on: HandOn): V3 => {
	const { palm: n, fingers: f } = on;
	const aF = l.end.f - l.mid.f;
	const aS = l.end.s - l.mid.s;
	const aU = l.end.u - l.mid.u;
	const a = Math.hypot(aF, aS, aU) || 1;
	const k = (aF * n.f + aS * n.s + aU * n.u) / a;
	const tF = aF / a - n.f * k;
	const tS = aS / a - n.s * k;
	const tU = aU / a - n.u * k;
	const t = Math.hypot(tF, tS, tU);
	if (t < 1e-3) {
		return f;
	}
	// (Round from that way about the way his palm faces.)
	const x = (f.f * tF + f.s * tS + f.u * tU) / t;
	const oF = (n.s * tU - n.u * tS) / t;
	const oS = (n.u * tF - n.f * tU) / t;
	const oU = (n.f * tS - n.s * tF) / t;
	const y = f.f * oF + f.s * oS + f.u * oU;
	const at = Math.atan2(y, x) / RAD;
	const far = Math.abs(at);
	if (far <= ROUND_GIVES) {
		return f;
	}
	const most = bendGives(far, ROUND_GIVES, ROUND_MOST);
	// (Straight at him, his arm goes no way along him: his fingers their own.)
	const to =
		Math.sign(at) *
		(far +
			(most - far) * smoothIn((t - FLAT_FROM) / (FLAT_ENOUGH - FLAT_FROM))) *
		RAD;
	const c = (Math.cos(to) * Math.hypot(x, y)) / t;
	const s = Math.sin(to) * Math.hypot(x, y);
	return v3(tF * c + oF * s, tS * c + oS * s, tU * c + oU * s);
};
const armHeldOn = (b: Body, arm: Limb, on0: HandOn, side: 1 | -1): Limb => {
	const l0 = armOn(b, arm, on0);
	const fingers = laidWith(l0, on0);
	const on = fingers === on0.fingers ? on0 : { ...on0, fingers };
	const there = fingers === on0.fingers ? l0 : armOn(b, arm, on);
	const l = mixArm(arm, there, on.w, side);
	if (on.lay === undefined || !arm.tip || !l.tip) {
		return l;
	}
	const { lay } = on;
	const was = v3(
		arm.tip.f - arm.end.f,
		arm.tip.s - arm.end.s,
		arm.tip.u - arm.end.u,
	);
	const n = Math.hypot(was.f, was.s, was.u) || 1;
	const f = (was.f / n) * (1 - lay) + on.fingers.f * lay;
	const s = (was.s / n) * (1 - lay) + on.fingers.s * lay;
	const u = (was.u / n) * (1 - lay) + on.fingers.u * lay;
	const m = Math.hypot(f, s, u) || 1;
	const long = Math.hypot(
		l.tip.f - l.end.f,
		l.tip.s - l.end.s,
		l.tip.u - l.end.u,
	);
	return {
		...l,
		tip: v3(
			l.end.f + (f / m) * long,
			l.end.s + (s / m) * long,
			l.end.u + (u / m) * long,
		),
	};
};
const holding = (b: Body, sk: Skeleton, on: HoldOn): Skeleton => ({
	...sk,
	...(on.R ? { armR: armHeldOn(b, sk.armR, on.R, -1) } : {}),
	...(on.L ? { armL: armHeldOn(b, sk.armL, on.L, 1) } : {}),
});
// (The wrist of a hand on his head: so far over the back of his head and
// out to its side, and up - head radii, from his chest's middle and the top
// of his neck.)
const ON_HEAD = { f: -0.1, s: 0.62, u: 1.7 };
// (The wrists of a T: out in front of him; the bar's a hand's width to its
// own side, up at his eyes; the stem's under it, at his chin - feet, from
// his chest and his shoulders.)
const TEE = { f: 0.85, barS: 0.3, barU: 0.82, stemS: 0.02, stemU: 0.2 };

// How a move holds the ball: in both hands, one on each side of it; up on
// the shooting hand with the other guiding it; palmed in one hand; pushed
// out of one; pulled along low under one; or cupped in one the whole way
// round - or slung out of one, his hand round the outside of it.
export type Grip =
	| "two"
	| "shot"
	| "palm"
	| "push"
	| "pull"
	| "cup"
	| "sling"
	| "rip"
	| "hip";
// Which way his palm looks through one slung (his right hand's; mirrored for
// his left): forward, to his left, up. The ball sits off his palm that way,
// so it goes the way his palm goes.
const PALM_LOOKS: Partial<Record<AnimName, V3>> = {
	passNoLook: { f: 0.75, s: -0.45, u: 0.25 },
	passBehind: { f: 0.1, s: 1, u: 0.25 },
	passWrap: { f: 0.35, s: 0.8, u: 0.35 },
	passBounceWrap: { f: 0.5, s: 0.6, u: -0.3 },
	passWhip: { f: 0.8, s: 0.6, u: 0.1 },
	passDump: { f: 0.8, s: 0.2, u: 0.3 },
};
const GRIPS: Partial<Record<AnimName, Grip>> = {
	shoot: "shot",
	shootKick: "shot",
	shootSplit: "shot",
	setShot: "shot",
	fade: "shot",
	fadeOne: "shot",
	shotFake: "shot",
	shotFakeBig: "shot",
	layup: "palm",
	fingerRoll: "palm",
	layupClutch: "palm",
	layupHop: "palm",
	lobLayup: "palm",
	lobLayupTwo: "palm",
	floater: "palm",
	floaterKick: "palm",
	scoop: "palm",
	dunk: "two",
	dunkKnee: "two",
	dunk1: "palm",
	dunk1Wing: "palm",
	dunkPump: "two",
	dunkPump1: "palm",
	tomahawk: "palm",
	tomahawkTwo: "two",
	windmill: "cup",
	dunk360: "two",
	hook: "palm",
	hookSky: "palm",
	toss: "shot",
	reverseLayup: "palm",
	boardOne: "rip",
	passPush: "push",
	passBouncePush: "push",
	passSide: "push",
	passBounceSide: "push",
	passWide: "push",
	passBounceWide: "push",
	passNoLook: "sling",
	passBehind: "sling",
	passWrap: "sling",
	passBounceWrap: "sling",
	passWhip: "sling",
	passDump: "sling",
	spinMove: "pull",
	triple: "hip",
	tripleSweep: "hip",
	jab: "hip",
	jabRip: "hip",
};
// The picture of a catch taken where the pass comes (see Act.catchAt).
export const CATCH_SHOWN = {
	high: "catchHigh",
	low: "catchLow",
	side: "catchSide",
} as const satisfies Record<string, AnimName>;
// The picture of a layup off a lob (see Act.lobbed).
export const lobbedShown = (anim: AnimName): AnimName =>
	anim === "powerLayup" ? "lobLayupTwo" : "lobLayup";
// (Every finish at the rim goes up off the one hand - see LAYUPS - however
// it is gathered: none of them is pushed up in both.)
export const gripOf = (anim: AnimName): Grip =>
	GRIPS[anim] ??
	(isJumperAnim(anim) ? "shot" : LAYUPS.has(anim) ? "palm" : "two");

// HOW EACH MAN RUNS. Nobody runs quite like anybody else: one pumps his arms
// hard, another carries them low and loose; one runs tall, another leans on
// into it, his shoulders rolling more or less with his stride - and down in
// his stance, one sits right down in it, wide, another plays it taller -
// each his own way, the same every game (by who he is, as his jumper is).
export type RunStyle = {
	// His arms' swing, for a typical man's; how much more bent at the elbows
	// (degrees); how far further out from his sides (degrees); how much more
	// he leans (degrees); his shoulders' roll, for a typical man's; and how
	// low he sits in his stance (-1 to 1).
	swing: number;
	elbow: number;
	carry: number;
	lean: number;
	roll: number;
	low: number;
	// And how low he goes along whatever he does, next to other men (-1, up
	// tall, to 1).
	rides: number;
	// Up on the man with the ball, how he carries his hands (0 to 1): most
	// one high at the ball and one low, some both out at about their chest,
	// working (see GUARD_HANDS).
	hands: number;
	// Walking, his own way of that instead, where it differs from his run.
	walk?: Partial<Pick<RunStyle, "swing" | "elbow" | "carry" | "lean" | "roll">>;
	// How far down into his stance he goes, of the way from up on his feet
	// to the full of it (0 to 1; unsaid, all of it).
	depth?: number;
};
export const styleUnit = (pid: number, k: number) => {
	const x = Math.sin(pid * 12.9898 + k * 78.233) * 43758.5453;
	return x - Math.floor(x);
};
// (The middle of each range: what a man runStyleOf sets nowhere in
// particular has.)
export const RUN_STYLE_MID: RunStyle = {
	swing: 1,
	elbow: 0,
	carry: 3.5,
	lean: 0.5,
	roll: 1,
	low: 0,
	rides: 0,
	hands: 0.5,
};
export const runStyleOf = (pid: number): RunStyle => ({
	swing: 0.7 + 0.6 * styleUnit(pid, 1),
	elbow: -15 + 30 * styleUnit(pid, 2),
	carry: -3 + 13 * styleUnit(pid, 3),
	lean: -4 + 9 * styleUnit(pid, 4),
	roll: 0.5 + styleUnit(pid, 5),
	low: -1 + 2 * styleUnit(pid, 6),
	rides: -1 + 2 * styleUnit(pid, 8),
	hands: styleUnit(pid, 7),
});
// (Running free - not with the ball, nor in his stance.)
const STYLED = new Set<AnimName>(["run", "jog", "sprint", "walk"]);
// (Down in his stance: degrees more at the knees and hips, feet further
// apart, more lean - the most, sat right down in it.)
const STANCES = new Set<AnimName>([
	"stance",
	"guard",
	"stanceHands",
	"stancePoint",
	"shuffle",
]);
const LOW_KNEE = 7;
const LOW_HIP = 4;
const LOW_WIDE = 0.08;
const LOW_LEAN = 2.5;
// (Up on his feet, as his depth has it: knees and hips this far bent
// (degrees), feet this far apart, this much lean - see P.help.)
const UP_KNEE = 18;
const UP_HIP = 8;
const UP_WIDE = 0.32;
const UP_LEAN = 7;
const upTo = (q: Pose, depth: number): Pose => ({
	...q,
	kneeN: UP_KNEE + (q.kneeN - UP_KNEE) * depth,
	kneeF: UP_KNEE + (q.kneeF - UP_KNEE) * depth,
	hipN: UP_HIP + (q.hipN - UP_HIP) * depth,
	hipF: UP_HIP + (q.hipF - UP_HIP) * depth,
	wide: UP_WIDE + (q.wide - UP_WIDE) * depth,
	lean: UP_LEAN + (q.lean - UP_LEAN) * depth,
});
// (And closing out on a shooter, some come at him with both hands high,
// not the one up and the other down at the drive: this many - whoever has
// the highest of `low`'s draws, those who play it tallest.)
const HIGH_HANDS = 0.3;
// (Both arms: either may be the one up, the move mirrored.)
const CLOSE_TWO = {
	shN: 146,
	elN: 20,
	abN: 18,
	wrN: 0,
	shF: 146,
	elF: 20,
	abF: 18,
	wrF: 0,
};
// (The new possession sim's men - those with a depth of their own - sliding
// with their man, stepping up or giving ground in their stance: hands low
// and working, not both arms held out level like a plane's wings, as from
// in front ours were 4 frames in 5 of it. One down and out at the ball
// (his lead hand, at his hip), the other up in front of him at about his
// shoulder, in the way of a pass; those who carry both out at their chest
// on the ball (see GUARD_HANDS) slide with both down and out at their
// hips. A little of the slide's own working of them kept. Not a man with
// the ball, backing up or sliding with it: his hands are on it - on his
// dribble, holding it - not a defender's, the dribble hand thrown back and
// down by his hip, the ball left bouncing a foot under it.)
const SLIDES = new Set<AnimName>(["shuffle", "slide", "back"]);
const SLIDE_LOW = { sh: 25, el: 35, ab: 26, wr: 10 };
const SLIDE_UP = { sh: 76, el: 32, ab: 14, wr: 4 };
const SLIDE_BOTH = { sh: 32, el: 38, ab: 30, wr: 10 };
const slideHandsOwn = (
	q: Pose,
	anim: AnimName,
	s: RunStyle,
	onBall: boolean,
): Pose => {
	if (onBall || s.depth === undefined || !SLIDES.has(anim)) {
		return q;
	}
	const both = s.hands < GUARD_HANDS;
	const N = both ? SLIDE_BOTH : SLIDE_LOW;
	const F = both ? SLIDE_BOTH : SLIDE_UP;
	return {
		...q,
		shN: N.sh + (q.shN - 26),
		elN: N.el,
		abN: N.ab + (q.abN - 54) / 2,
		wrN: N.wr,
		shF: F.sh + (q.shF - 53),
		elF: F.el,
		abF: F.ab + (q.abF - 35) / 2,
		wrF: F.wr,
	};
};
export const styledStance = (
	q0: Pose,
	anim: AnimName,
	s: RunStyle,
	// (The ball his - on his dribble, in his hands.)
	onBall = false,
): Pose => {
	const q1 = readyOwn(
		guardHandsOwn(slideHandsOwn(q0, anim, s, onBall), anim, s),
		anim,
		s,
	);
	const q = s.depth !== undefined && STANCES.has(anim) ? upTo(q1, s.depth) : q1;
	return STANCES.has(anim)
		? {
				...q,
				kneeN: q.kneeN + LOW_KNEE * s.low,
				kneeF: q.kneeF + LOW_KNEE * s.low,
				hipN: q.hipN + LOW_HIP * s.low,
				hipF: q.hipF + LOW_HIP * s.low,
				wide: q.wide + LOW_WIDE * s.low,
				lean: q.lean + LOW_LEAN * s.low,
			}
		: anim === "closeout" && s.low < -1 + 2 * HIGH_HANDS
			? { ...q, ...CLOSE_TWO }
			: q;
};
// (Of those up on the man with the ball, this many carry both hands out
// at about their chest - the high one brought down that much of the way.)
const GUARD_HANDS = 0.35;
const GUARD_DOWN = 0.45;
// (Off the ball on offense, ready for it: each his own way - sat lower or
// stood taller, leant over it up to READY_OWN_LEAN degrees more or less.
// NBA men off the ball on broadcast film stand anywhere from bolt upright
// to bent 18 over at the waist, each his own way (the camera solved off
// the painted lines: 0, 0, 9, 11, 14, 16 - and 26 crouched to catch it,
// his man up on him); ours all stood within 3 of 10. His arms still hang
// straight down from his shoulders however far over he is - see P.ready -
// and his hands are the pass's, on its way to him - see posed.)
const READY_OWN_LEAN = 9;
const readyOwn = (q: Pose, anim: AnimName, s: RunStyle): Pose =>
	anim !== "ready"
		? q
		: {
				...q,
				kneeN: q.kneeN + 8 * s.low,
				kneeF: q.kneeF + 8 * s.low,
				hipN: q.hipN + 4 * s.low,
				hipF: q.hipF + 4 * s.low,
				lean: q.lean + READY_OWN_LEAN * s.low,
				shN: q.shN - READY_OWN_LEAN * s.low,
				shF: q.shF - READY_OWN_LEAN * s.low,
			};
const guardHandsOwn = (q: Pose, anim: AnimName, s: RunStyle): Pose =>
	anim === "guard" && s.hands < GUARD_HANDS
		? {
				...q,
				shN: q.shN - (q.shN - 60) * GUARD_DOWN * (q.shN > 60 ? 1 : 0),
				shF: q.shF - (q.shF - 60) * GUARD_DOWN * (q.shF > 60 ? 1 : 0),
				abN: q.abN + 10,
				abF: q.abF + 10,
			}
		: q;
export const styledRun = (q: Pose, anim: AnimName, s0: RunStyle): Pose => {
	if (!STYLED.has(anim)) {
		return q;
	}
	const s = anim === "walk" && s0.walk ? { ...s0, ...s0.walk } : s0;
	// (His arms' swing as it is - shortened stepping off, say - so much
	// more or less of it.)
	const k = s.swing - 1;
	const sw = ((q.shN - q.shF) / 2) * k;
	const pump = ((q.elN - q.elF) / 2) * k;
	return {
		...q,
		shN: q.shN + sw,
		shF: q.shF - sw,
		elN: q.elN + s.elbow + pump,
		elF: q.elF + s.elbow - pump,
		abN: q.abN + s.carry,
		abF: q.abF + s.carry,
		lean: q.lean + s.lean,
		twist: q.twist * s.roll,
	};
};

// Each man's own jumper, with nothing of his ratings known, the same every game.
export const shotWith = (pid: number): AnimName => {
	const r = styleUnit(pid, 36);
	return r < 0.4 ? "shoot" : r < 0.7 ? "shootKick" : "shootSplit";
};
// Each man's own way of going at the ball, the same every game: most poke
// at it, some swipe up through it, some chop down on it.
export const pokeWith = (pid: number): AnimName => {
	const x = Math.sin(pid * 57.3 + 4.9) * 43758.5453;
	const r = x - Math.floor(x);
	return r < 0.5 ? "poke" : r < 0.75 ? "pokeSwipe" : "pokeChop";
};
// Each man's own way of facing up with it, the same every game.
export const tripleWith = (pid: number): AnimName => {
	const r = styleUnit(pid, 18);
	return r < 0.55 ? "triple" : r < 0.8 ? "tripleHigh" : "tripleSweep";
};
// Each man's own way of boxing out, the same every game.
export const boxOutWith = (pid: number): AnimName => {
	const r = styleUnit(pid, 19);
	return r < 0.5 ? "boxOut" : r < 0.75 ? "boxOutHigh" : "boxOutWide";
};
// A foul on a shooter, one way or another each time: a chop down at his
// arm, both arms down on him, or into him with his body.
export const hackWith = (pid: number, t0: number): AnimName => {
	const x = Math.sin(pid * 17.9 + Math.round(t0) * 0.0071) * 43758.5453;
	const r = x - Math.floor(x);
	return r < 0.3
		? "hack"
		: r < 0.5
			? "hackHandsUp"
			: r < 0.75
				? "hackTwo"
				: "hackBody";
};
// And his own hesitation and jab on the dribble, the same every game.
export const hesiWith = (pid: number): AnimName =>
	styleUnit(pid, 20) < 0.3 ? "dribbleHesiBack" : "dribbleHesi";
export const dribbleJabWith = (pid: number): AnimName =>
	styleUnit(pid, 21) < 0.3 ? "dribbleJabDeep" : "dribbleJab";
// Now and then, laying it up, a double clutch (see layupClutch) or a hop
// into it on both feet (layupHop) - some men more than others.
export const clutchWith = (pid: number, t0: number): AnimName => {
	const x = Math.sin(pid * 23.3 + Math.round(t0) * 0.0093) * 43758.5453;
	const r = x - Math.floor(x);
	const clutch = 0.03 + 0.14 * styleUnit(pid, 22);
	return r < clutch
		? "layupClutch"
		: r < clutch + 0.04 + 0.16 * styleUnit(pid, 29)
			? "layupHop"
			: "layup";
};
// Each man's own way of going up to block it: the one hand, or both.
export const blockWith = (pid: number): AnimName => {
	const r = styleUnit(pid, 24);
	return r < 0.35 ? "blockTwo" : r < 0.6 ? "blockSwat" : "block";
};
// And his own way of letting it out after a big one - for a flex, the
// same man the same way.
export const flexWith = (pid: number): AnimName => {
	const r = styleUnit(pid, 25);
	return r < 0.36
		? "flex"
		: r < 0.52
			? "fistPump"
			: r < 0.65
				? "armsWide"
				: r < 0.77
					? "skyPoint"
					: r < 0.89
						? "tooSmall"
						: "raiseRoof";
};
// And his own two-handed dunk.
export const dunkWith = (pid: number): AnimName =>
	styleUnit(pid, 52) < 0.35 ? "dunkKnee" : "dunk";
// And his own euro step.
export const euroWith = (pid: number): AnimName =>
	styleUnit(pid, 53) < 0.4 ? "euroStepHigh" : "euroStep";
// And his own step-back.
export const stepBackWith = (pid: number): AnimName =>
	styleUnit(pid, 51) < 0.4 ? "stepBackLow" : "stepBack";
// And his own goggles after a three - or a finger to his lips for them,
// or ice in his veins; his own shimmy - or night night; and his own way of
// pounding his chest - or tugging the front of his jersey out at them.
export const gogglesWith = (pid: number): AnimName => {
	const r = styleUnit(pid, 48);
	return r < 0.3 ? "shush" : r < 0.55 ? "iceVeins" : "goggles";
};
export const shimmyWith = (pid: number): AnimName =>
	styleUnit(pid, 49) < 0.35 ? "nightNight" : "shimmy";
export const poundWith = (pid: number): AnimName =>
	styleUnit(pid, 50) < 0.35 ? "jerseyTug" : "chestPound";
// And his own way of rueing one he should have had.
export const rueWith = (pid: number): AnimName => {
	const r = styleUnit(pid, 26);
	return r < 0.5 ? "headHands" : r < 0.75 ? "headHip" : "headDown";
};
// And his own way of posting up, the same every game.
export const postUpWith = (pid: number): AnimName => {
	const r = styleUnit(pid, 27);
	return r < 0.5 ? "postUp" : r < 0.75 ? "postUpSeal" : "postUpTarget";
};
// And his own way of waiting on the lane, the same every game.
// (NBA men on the lane at the last free throw, on film: 8 in 10 bent over,
// hands on or by their knees; the rest stood over it, arms hanging - none
// with his hands up in front of him, and no more than a man in ten on his
// hips.)
export const laneWith = (pid: number): AnimName => {
	const r = styleUnit(pid, 28);
	return r < 0.78 ? "laneSet" : r < 0.93 ? "laneSetUp" : "laneSetHips";
};
// And his own stroke at the line, and how he holds it there after.
// (His jumper's, where the act says which that is: see Act.form.)
const lineOf = (pid: number) =>
	CLEAN[Math.floor(styleUnit(pid, 30) * CLEAN.length)]!;
export const setShotWith = (pid: number): LineAnim => lineAnim(lineOf(pid));
export const followWith = (pid: number): AnimName => heldAnim(lineOf(pid));
// And his own one-handed dunk: some fling the free arm up.
export const dunk1With = (pid: number): AnimName =>
	styleUnit(pid, 32) < 0.4 ? "dunk1Wing" : "dunk1";
// And his own way of pointing out the man who found him.
export const thanksWith = (pid: number): AnimName =>
	styleUnit(pid, 33) < 0.3 ? "thanksBoth" : "thanks";
// And his own tomahawk and his own way of spotting up.
export const tomahawkWith = (pid: number): AnimName =>
	styleUnit(pid, 34) < 0.35 ? "tomahawkTwo" : "tomahawk";
// An athlete's flier: some windmill it, some go round with it (a 360).
export const millWith = (pid: number): AnimName =>
	styleUnit(pid, 54) < 0.45 ? "dunk360" : "windmill";
export const spotUpWith = (pid: number): AnimName =>
	styleUnit(pid, 35) < 0.4 ? "spotUpLow" : "spotUp";
// And his own reach for it.
export const reachWith = (pid: number): AnimName =>
	styleUnit(pid, 47) < 0.4 ? "reachSwipe" : "reach";
// And his own spin.
export const spinWith = (pid: number): AnimName =>
	styleUnit(pid, 46) < 0.4 ? "spinMoveDeep" : "spinMove";
// And his own in-and-out.
export const inOutWith = (
	anim: "dribbleInOutR" | "dribbleInOutL",
	pid: number,
): AnimName =>
	styleUnit(pid, 45) >= 0.4
		? anim
		: anim === "dribbleInOutR"
			? "dribbleInOutBigR"
			: "dribbleInOutBigL";
// And his own way of taking a charge.
export const chargeWith = (
	anim: "takeCharge" | "chargeDown",
	pid: number,
): AnimName =>
	styleUnit(pid, 44) >= 0.4
		? anim
		: anim === "takeCharge"
			? "takeChargeFold"
			: "chargeDownFold";
// And his own hook.
export const hookWith = (pid: number): AnimName =>
	styleUnit(pid, 43) < 0.4 ? "hookSky" : "hook";
// And his own floater.
export const floaterWith = (pid: number): AnimName =>
	styleUnit(pid, 42) < 0.4 ? "floaterKick" : "floater";
// And his own way of finishing a pass.
export const passWith = (anim: "pass" | "passBounce", pid: number): AnimName =>
	styleUnit(pid, 41) >= 0.4
		? anim
		: anim === "pass"
			? "passSnap"
			: "passBounceSnap";
// And his own roar, and his own way of throwing his fists up.
export const roarWith = (pid: number): AnimName =>
	styleUnit(pid, 36) < 0.5 ? "roarUp" : "roar";
export const celebrateWith = (pid: number): AnimName =>
	styleUnit(pid, 37) < 0.4 ? "celebrateBoth" : "celebrate";
// HIS OWN WAY of a move the play has him make (at t0): which of the ways
// of it above is his.
// (And the other way round: the move the play had him make, for any of
// his own ways of it.)
const WAYS: Partial<Record<AnimName, AnimName[]>> = {
	board: ["boardTuck", "boardSplit", "boardHigh"],
	poke: ["pokeSwipe", "pokeChop"],
	protest: ["protestUp", "protestShrug", "protestArm"],
	contest: ["contestTwo", "contestFace"],
	screen: ["screenChest", "screenWide"],
	fade: ["fadeOne"],
	jab: ["jabRip"],
	shotFake: ["shotFakeBig"],
	triple: ["tripleHigh", "tripleSweep"],
	hack: ["hackTwo", "hackBody", "hackHandsUp"],
	layup: ["layupClutch", "layupHop"],
	boxOut: ["boxOutHigh", "boxOutWide"],
	dribbleHesi: ["dribbleHesiBack"],
	dribbleJab: ["dribbleJabDeep"],
	block: ["blockTwo", "blockSwat"],
	flex: ["fistPump", "armsWide", "skyPoint", "tooSmall", "raiseRoof"],
	dunk: ["dunkKnee"],
	euroStep: ["euroStepHigh"],
	stepBack: ["stepBackLow"],
	goggles: ["shush", "iceVeins"],
	shimmy: ["nightNight"],
	chestPound: ["jerseyTug"],
	headHands: ["headHip", "headDown"],
	postUp: ["postUpSeal", "postUpTarget"],
	laneSet: ["laneSetUp", "laneSetHips"],
	setShot: CLEAN.map(lineAnim),
	follow: CLEAN.map(heldAnim),
	dunk1: ["dunk1Wing"],
	thanks: ["thanksBoth"],
	tomahawk: ["tomahawkTwo"],
	windmill: ["dunk360"],
	spotUp: ["spotUpLow"],
	roar: ["roarUp"],
	celebrate: ["celebrateBoth"],
	reach: ["reachSwipe"],
	spinMove: ["spinMoveDeep"],
	dribbleInOutR: ["dribbleInOutBigR"],
	dribbleInOutL: ["dribbleInOutBigL"],
	takeCharge: ["takeChargeFold"],
	chargeDown: ["chargeDownFold"],
	hook: ["hookSky"],
	floater: ["floaterKick"],
	pass: ["passSnap"],
	passBounce: ["passBounceSnap"],
	crossFrontR: ["crossFrontWideR"],
	crossFrontL: ["crossFrontWideL"],
	crossLegsR: ["crossLegsLowR"],
	crossLegsL: ["crossLegsLowL"],
	crossBackR: ["crossBackWrapR"],
	crossBackL: ["crossBackWrapL"],
};
const BASES = new Map<AnimName, AnimName>(
	(Object.entries(WAYS) as [AnimName, AnimName[]][]).flatMap(([base, ways]) =>
		ways.map((w): [AnimName, AnimName] => [w, base]),
	),
);
export const baseOf = (anim: AnimName): AnimName => BASES.get(anim) ?? anim;
export const waysOf = (anim: AnimName): readonly AnimName[] => WAYS[anim] ?? [];
export const ownWay = (anim: AnimName, pid: number, t0: number): AnimName => {
	switch (anim) {
		case "floater":
			return floaterWith(pid);
		case "hook":
			return hookWith(pid);
		case "takeCharge":
		case "chargeDown":
			return chargeWith(anim, pid);
		case "dribbleInOutR":
		case "dribbleInOutL":
			return inOutWith(anim, pid);
		case "spinMove":
			return spinWith(pid);
		case "reach":
			return reachWith(pid);
		case "dunk":
			return dunkWith(pid);
		case "euroStep":
			return euroWith(pid);
		case "stepBack":
			return stepBackWith(pid);
		case "goggles":
			return gogglesWith(pid);
		case "shimmy":
			return shimmyWith(pid);
		case "chestPound":
			return poundWith(pid);
		case "pass":
		case "passBounce":
			return passWith(anim, pid);
		case "board":
			return boardWith(pid);
		case "poke":
			return pokeWith(pid);
		case "protest":
			return protestWith(pid, t0);
		case "contest":
			return contestWith(pid);
		case "screen":
			return screenWith(pid);
		case "fade":
			return fadeWith(pid);
		case "jab":
			return jabWith(pid);
		case "shotFake":
			return fakeWith(pid);
		case "triple":
			return tripleWith(pid);
		case "hack":
			return hackWith(pid, t0);
		case "layup":
			return clutchWith(pid, t0);
		case "block":
			return blockWith(pid);
		case "flex":
			return flexWith(pid);
		case "headHands":
			return rueWith(pid);
		case "postUp":
			return postUpWith(pid);
		case "laneSet":
			return laneWith(pid);
		case "setShot":
			return setShotWith(pid);
		case "follow":
			return followWith(pid);
		case "dunk1":
			return dunk1With(pid);
		case "thanks":
			return thanksWith(pid);
		case "tomahawk":
			return tomahawkWith(pid);
		case "windmill":
			return millWith(pid);
		case "spotUp":
			return spotUpWith(pid);
		case "roar":
			return roarWith(pid);
		case "celebrate":
			return celebrateWith(pid);
		case "boxOut":
			return boxOutWith(pid);
		case "dribbleHesi":
			return hesiWith(pid);
		case "dribbleJab":
			return dribbleJabWith(pid);
		default:
			return anim;
	}
};
// Each man's own way up for a board with both hands, the same every game.
export const boardWith = (pid: number): AnimName => {
	const r = styleUnit(pid, 17);
	return r < 0.4
		? "board"
		: r < 0.6
			? "boardTuck"
			: r < 0.8
				? "boardSplit"
				: "boardHigh";
};
// Each man's own jab and shot fake, the same every game: some rip the
// ball through on the jab, some sell the fake right up on their toes.
export const jabWith = (pid: number): AnimName =>
	styleUnit(pid, 15) < 0.35 ? "jabRip" : "jab";
export const fakeWith = (pid: number): AnimName =>
	styleUnit(pid, 16) < 0.35 ? "shotFakeBig" : "shotFake";
// Each man's own fadeaway, the same every game: most off both feet, some
// up off the one, the other knee up.
export const fadeWith = (pid: number): AnimName =>
	styleUnit(pid, 14) < 0.3 ? "fadeOne" : "fade";
// Each man's own way of setting a screen, the same every game.
export const screenWith = (pid: number): AnimName => {
	const r = styleUnit(pid, 13);
	return r < 0.5 ? "screen" : r < 0.75 ? "screenChest" : "screenWide";
};
// Each man's own way of getting a hand up at a shot, the same every game:
// mostly the one hand up, some both, some a hand in his face.
export const contestWith = (pid: number): AnimName => {
	const r = styleUnit(pid, 12);
	return r < 0.55 ? "contest" : r < 0.75 ? "contestTwo" : "contestFace";
};
// Each man's own way of wanting to know what that was for: his own one,
// mostly - palms up, hands thrown up, a shrug - now and then another.
const PROTESTS: AnimName[] = [
	"protest",
	"protestUp",
	"protestShrug",
	"protestArm",
];
export const protestWith = (pid: number, t: number): AnimName => {
	const own = PROTESTS[Math.floor(styleUnit(pid, 11) * PROTESTS.length)]!;
	const x = Math.sin(pid * 31.7 + Math.round(t) * 0.013) * 43758.5453;
	const r = x - Math.floor(x);
	return r < 0.6
		? own
		: PROTESTS[Math.floor(((r - 0.6) / 0.4) * PROTESTS.length)]!;
};
// A basketball's radius, feet.
const BALL_RADIUS = 0.39;
// (Where the top of a bounce has the ball under his wrist, of how long his
// hand is.)
const PALM_TOP = { f: 0.53, u: 0.152 };
// The ball under a dribbling hand, in his frame: on the middle of his palm,
// out from it the way his palm faces - down, square to his hand. (His hand
// hanging straight down, below it.)
// (How far out from the bones of his hand his palm is, of how long it is.)
const PALM_OFF = 0.1;
const PALM_ALONG = 0.505;
export const palmOf = (arm: Limb): V3 => {
	const tip = arm.tip ?? arm.end;
	return v3(
		arm.end.f + (tip.f - arm.end.f) * PALM_ALONG,
		arm.end.s + (tip.s - arm.end.s) * PALM_ALONG,
		arm.end.u + (tip.u - arm.end.u) * PALM_ALONG,
	);
};
// (`round` behind his back with it: down, back and in across behind him, the
// way he pushes it there.)
const ROUND_PALM = { f: -0.5, s: 0.6, u: -0.62 };
export const underPalm = (arm: Limb, round = 0): V3 => {
	const tip = arm.tip ?? arm.end;
	const df = tip.f - arm.end.f;
	const ds = tip.s - arm.end.s;
	const du = tip.u - arm.end.u;
	const l = Math.hypot(df, ds, du);
	let wf = 0;
	let ws = 0;
	let wu = -1;
	if (round > 0) {
		wf = ROUND_PALM.f * round;
		ws = ROUND_PALM.s * round * (arm.root.s < 0 ? 1 : -1);
		wu += (ROUND_PALM.u + 1) * round;
		const n = Math.hypot(wf, ws, wu);
		wf /= n;
		ws /= n;
		wu /= n;
	}
	const x = (wf * df + ws * ds + wu * du) / (l || 1);
	// (That way, less as much of it as is along his hand.)
	const across = Math.sqrt(Math.max(0, 1 - x * x));
	const out = (BALL_RADIUS + l * PALM_OFF) / Math.max(across, 0.3);
	const k = l > 0 ? (x * out) / l : 0;
	return v3(
		arm.end.f + df * (PALM_ALONG - k) + wf * out,
		arm.end.s + ds * (PALM_ALONG - k) + ws * out,
		arm.end.u + du * (PALM_ALONG - k) + wu * out,
	);
};
// (Where that ball is from his wrist, his hand pointing `lies` degrees round
// from straight down toward the way he faces.)
const ballFrom = (lies: number, hand: number): { f: number; u: number } => {
	const n = Math.sin(lies * RAD);
	const c = Math.cos(lies * RAD);
	const out = BALL_RADIUS + hand * PALM_OFF;
	return {
		f: n * hand * PALM_ALONG - c * out,
		u: -c * hand * PALM_ALONG - n * out,
	};
};
// On the palm of a hand: how far its middle is from the wrist, and how thick
// the hand is either side of it (of his height).
const PALM_AT = 0.044;
const PALM_THICK = 0.016;
// THE BALL OFF HIS FINGERS. Set to shoot it lies on the palm, his wrist
// cocked back under it. As his arm goes up straight and his wrist comes
// through, it goes up his fingers and off the end of them: on the pads of
// them by the time he lets it go (PADS_AT of his height out from the wrist),
// and up over the tips, not out in front of the palm (OFF_TIPS: how far it
// has gone round that way, the tangent of it) - his hand under it and behind
// it, driving it up. (Left on the palm till it was gone, it sank as his wrist
// came over, and left his hand half a foot lower than a man's does.)
const PADS_AT = 0.072;
const OFF_TIPS = 0.9;
// (That far over the tips makes up for a hand that is too low. With his shoulder up
// with his arm his hand is where a tracked man's is, and it goes off the pads: the ball
// .6 ft over his wrist, not .9, and as high as the NBA's is let go - see Pose.girdle.)
const OFF_PADS = 0.1;
// His elbow and his wrist where it starts up his fingers, and where it is
// off them (degrees bent - his elbow with that much of it to go: off film, he lets
// it go with his arm not quite straight).
const ROLLS_FROM = 60;
const ROLLS_TO = 28;
const ROLLS_OVER = 0.015;
const ELBOW_LEFT = 6;
const offFingers = (q: Pose): number => {
	const x = Math.min(
		1,
		Math.max(
			0,
			(ROLLS_FROM - Math.max(q.elN - ELBOW_LEFT, q.wrN)) /
				(ROLLS_FROM - ROLLS_TO),
		),
	);
	return x * x * (3 - 2 * x);
};
// Meet a blocked shot on the forward face of the raised palm. Project
// forward onto the plane perpendicular to the fingers, so a cocked wrist
// moves the contact with it. Both flights share this ball center.
export const blockContact = (body: Body, arm: Limb): V3 => {
	const { end, tip } = arm;
	if (!tip) {
		return v3(end.f + BALL_RADIUS, end.s, end.u);
	}
	const f = tip.f - end.f;
	const s = tip.s - end.s;
	const u = tip.u - end.u;
	const length = Math.hypot(f, s, u);
	const across = Math.hypot(s, u);
	const out = BALL_RADIUS + handBy(body) * PALM_THICK;
	if (length < 1e-6 || across < 1e-6) {
		return v3(end.f + out, end.s, end.u);
	}
	const along = Math.min(1, (handBy(body) * PALM_AT) / length);
	const bend = (out * f) / (length * across);
	return v3(
		end.f + f * along + (out * across) / length,
		end.s + s * (along - bend),
		end.u + u * (along - bend),
	);
};
// How far his hand comes up (feet, from below his shoulder) as a finish at
// the rim goes over into it (see holdBall).
const PALM_TAKE = 1.4;
// Both hands on it set to shoot: the ball this far out past them (feet - a
// move's two-handed hold puts it 0.3 out).
const SHOT_IN = 0.1;

// On the move with the ball in both hands - not dribbling it - he carries
// it at his chest, his arms still: on any steps at all. (Not only some of
// them: on a jog, a side step or walking backward with it, his stride's
// arm swing went on with his hands on the ball - the ball swung down by his
// hip and back out at arm's length every step.)
const carries = (anim: AnimName): boolean => ANIMS[anim].kind === "cycle";
// A finish caught on his way into it: his arms that much (0 to 1) out in
// front of his chest for the ball, as a catch has them (see P.catch) - his
// legs the finish's.
const CAUGHT_KEYS = [
	"shN",
	"elN",
	"shF",
	"elF",
	"abN",
	"abF",
	"wrN",
	"wrF",
	"flare",
	"elbowN",
	"elbowF",
	"tuck",
	"free",
] as const;
export const caughtArms = (q: Pose, w: number): Pose => {
	const out = { ...q };
	for (const k of CAUGHT_KEYS) {
		out[k] = q[k] + (P.catch[k] - q[k]) * w;
	}
	return out;
};

export const carried = (q: Pose, anim: AnimName): Pose =>
	carries(anim)
		? {
				...q,
				shN: P.hold.shN,
				elN: P.hold.elN,
				shF: P.hold.shF,
				elF: P.hold.elF,
				abN: P.hold.abN,
				abF: P.hold.abF,
				wrN: 0,
				wrF: 0,
			}
		: q;

// (The ball held by his hip: its middle no nearer his hips' middle, across
// the floor, than this (feet) - his hip and the ball's half - and out in
// front of it at least this.)
const HIP_CLEAR = 0.85;
const HIP_OUT = 0.3;
// The ball in his hands off where his move has it, over (w, 0 to 1) to where
// it goes as he stands with it (see moves/ballWay.ts: how high off the floor,
// how far to his left - a typical man's), and both his hands on it: out in
// front of him however high it is, in closer to a side of him than straight
// ahead - never through him.
export type BallAt = readonly [u: number, s: number, w: number];
const TYPICAL_H = bodyOf().H;
const WAY_OFF = 0.3;
const WAY_AHEAD = 0.62;
const WAY_SIDE = 1.05;
// (No higher over his shoulders than this, feet.)
const WAY_UP = 1.75;
export const carryAt = (
	b: Body,
	held: { sk: Skeleton; ball: V3 },
	q: Pose,
	[up, to, w]: BallAt,
): { sk: Skeleton; ball: V3 } => {
	const { sk, ball } = held;
	const k = b.H / TYPICAL_H;
	const [r, l] = shouldersSet(sk);
	const top = (r.u + l.u) / 2;
	const u = Math.min(up * k, top + WAY_UP * k);
	// (His middle at that height: up his trunk from his hips to his chest, and
	// on up over it.)
	const rise = Math.max(
		0,
		Math.min(1.3, (u - sk.pelvis.u) / (sk.chest.u - sk.pelvis.u)),
	);
	const mf = sk.pelvis.f + (sk.chest.f - sk.pelvis.f) * rise;
	const ms = sk.pelvis.s + (sk.chest.s - sk.pelvis.s) * rise;
	const side = WAY_SIDE * Math.tanh(to / WAY_SIDE);
	const out = side / WAY_SIDE;
	const at = v3(
		mf + (WAY_OFF + WAY_AHEAD * (1 - out * out)) * k,
		ms + side * k,
		u,
	);
	const goes = v3(
		ball.f + (at.f - ball.f) * w,
		ball.s + (at.s - ball.s) * w,
		ball.u + (at.u - ball.u) * w,
	);
	// (His hands on it at once but for a move that had one off it.)
	const over = Math.min(1, w * 4);
	const hand = (arm: Limb, sgn: 1 | -1, wr: number): Limb =>
		mixArm(
			arm,
			armOff(
				b,
				sk,
				v3(goes.f - 0.06, goes.s + sgn * BALL_RADIUS * 1.05, goes.u),
				wr,
				sgn,
				0,
				q.flare,
			),
			over,
			sgn,
		);
	return {
		sk: {
			...sk,
			armR: hand(sk.armR, -1, q.wrN),
			armL: hand(sk.armL, 1, q.wrF),
		},
		ball: goes,
	};
};
// AN ARM'S HAND PUT SOMEWHERE NEAR, the rest of it as it was: its elbow still out
// the way it was about the line from his shoulder to his hand, his hand on his
// forearm as it was. (How a man on film has his elbows is his own - armOff has
// them its own way whatever they were.)
const putHand = (arm: Limb, to: V3): Limb => {
	const { root, mid, end } = arm;
	const tip = arm.tip ?? end;
	const uf = mid.f - root.f;
	const us = mid.s - root.s;
	const uu = mid.u - root.u;
	const lf = end.f - mid.f;
	const ls = end.s - mid.s;
	const lu = end.u - mid.u;
	const upper = Math.sqrt(uf * uf + us * us + uu * uu);
	const fore = Math.sqrt(lf * lf + ls * ls + lu * lu);
	let kf = to.f - root.f;
	let ks = to.s - root.s;
	let ku = to.u - root.u;
	const long = Math.sqrt(kf * kf + ks * ks + ku * ku);
	if (long < 1e-6 || upper < 1e-6 || fore < 1e-6) {
		return arm;
	}
	kf /= long;
	ks /= long;
	ku /= long;
	// (As far as it goes, not quite straight - nor folded shut.)
	const d = Math.max(
		Math.abs(upper - fore) + 0.02,
		Math.min(long, (upper + fore) * 0.995),
	);
	const on = uf * kf + us * ks + uu * ku;
	let of = uf - kf * on;
	let os = us - ks * on;
	let ou = uu - ku * on;
	const out = Math.sqrt(of * of + os * os + ou * ou);
	if (out < 0.02) {
		return arm;
	}
	of /= out;
	os /= out;
	ou /= out;
	const far = (upper * upper + d * d - fore * fore) / (2 * d);
	const by = Math.sqrt(Math.max(0, upper * upper - far * far));
	const elbow = v3(
		root.f + kf * far + of * by,
		root.s + ks * far + os * by,
		root.u + ku * far + ou * by,
	);
	const hand = v3(root.f + kf * d, root.s + ks * d, root.u + ku * d);
	// (His hand round with his forearm: from the way that pointed to the way it
	// points now.)
	const nf = (hand.f - elbow.f) / fore;
	const ns = (hand.s - elbow.s) / fore;
	const nu = (hand.u - elbow.u) / fore;
	const wf = lf / fore;
	const ws = ls / fore;
	const wu = lu / fore;
	const cos = wf * nf + ws * ns + wu * nu;
	const xf = ws * nu - wu * ns;
	const xs = wu * nf - wf * nu;
	const xu = wf * ns - ws * nf;
	const tf = tip.f - end.f;
	const ts = tip.s - end.s;
	const tu = tip.u - end.u;
	const dot = (xf * tf + xs * ts + xu * tu) / Math.max(1e-6, 1 + cos);
	return {
		root,
		mid: elbow,
		end: hand,
		tip: v3(
			hand.f + tf * cos + (xs * tu - xu * ts) + xf * dot,
			hand.s + ts * cos + (xu * tf - xf * tu) + xs * dot,
			hand.u + tu * cos + (xf * ts - xs * tf) + xu * dot,
		),
	};
};
// THE BALL BETWEEN HIS HANDS, wherever his arms have them: as a man on film
// holding it had his (see film/). It lies on his palms, not on his wrists: out
// in front of them, the way his forearms and his hands point, as far as leaves
// each of them a palm's reach from its middle - so his wrists are where that man
// had them, a foot or so apart, and only ever brought in when they were too far
// off it to hold it. In the `one` of them that he passes it off, or takes it in,
// the further apart they are: the ball on that one, inside it - his arms as they
// come.
const ONE_HAND = [1.3, 0.6] as const;
// (In the one of them alone it lies on his palm whichever way that hand points: on the
// side of it the ball is, not out past his wrist with his fingers off it.)
const PALM_SIDE = 0.2;
const onPalm = (
	{ end, tip }: Limb,
	ball: V3,
	palm: number,
	skin: number,
	share: number,
): V3 => {
	if (!tip) {
		return ball;
	}
	const af = tip.f - end.f;
	const as = tip.s - end.s;
	const au = tip.u - end.u;
	const long = Math.max(1e-3, Math.sqrt(af * af + as * as + au * au));
	const f = ball.f - end.f;
	const s = ball.s - end.s;
	const u = ball.u - end.u;
	const on = (f * af + s * as + u * au) / long;
	const pf = f - (af / long) * on;
	const ps = s - (as / long) * on;
	const pu = u - (au / long) * on;
	const off = Math.max(1e-3, Math.sqrt(pf * pf + ps * ps + pu * pu));
	const w = share * Math.min(1, off / PALM_SIDE);
	const at = palm / long;
	const by = skin / off;
	return v3(
		ball.f + (af * at + pf * by - f) * w,
		ball.s + (as * at + ps * by - s) * w,
		ball.u + (au * at + pu * by - u) * w,
	);
};
// (As far to either side of it as they come round it, of that reach, eased in so
// near it; and no nearer each other than this, feet from the middle.)
const SIDE_MOST = 0.93;
const SIDE_EASE = 0.12;
const SIDE_LEAST = 0.33;
export const holdBetween = (
	b: Body,
	q: Pose,
	one?: "L" | "R",
	// (How much of it is the way that man had it.)
	share = 1,
): { sk: Skeleton; ball: V3 } => {
	const sk = skeleton(b, q);
	const r = sk.armR.end;
	const l = sk.armL.end;
	const df = l.f - r.f;
	const ds = l.s - r.s;
	const du = l.u - r.u;
	const apart = Math.max(1e-3, Math.sqrt(df * df + ds * ds + du * du));
	const xf = df / apart;
	const xs = ds / apart;
	const xu = du / apart;
	const u = one
		? Math.max(0, Math.min(1, (apart - ONE_HAND[0]) / ONE_HAND[1]))
		: 0;
	const on = u * u * (3 - 2 * u) * share;
	const skin = BALL_RADIUS + handBy(b) * PALM_THICK;
	const palm = handBy(b) * PALM_AT;
	const reach = Math.sqrt(skin * skin + palm * palm);
	// (Out the way his hands go, square to the line between them.)
	const rt = sk.armR.tip ?? r;
	const lt = sk.armL.tip ?? l;
	let nf = rt.f - sk.armR.mid.f + lt.f - sk.armL.mid.f + 0.3;
	let ns = rt.s - sk.armR.mid.s + lt.s - sk.armL.mid.s;
	let nu = rt.u - sk.armR.mid.u + lt.u - sk.armL.mid.u;
	const along = nf * xf + ns * xs + nu * xu;
	nf -= along * xf;
	ns -= along * xs;
	nu -= along * xu;
	const n = Math.max(0.05, Math.sqrt(nf * nf + ns * ns + nu * nu));
	const most = reach * SIDE_MOST;
	const ease = reach * SIDE_EASE;
	const over = apart / 2 - most;
	const h = Math.max(
		SIDE_LEAST,
		over <= -ease
			? apart / 2
			: over >= ease
				? most
				: most + over - (over + ease) ** 2 / (4 * ease),
	);
	const out = Math.sqrt(Math.max(0, reach * reach - h * h)) / n;
	// (From his right hand to his left: half the way, or that far in off the one.)
	const in1 = h / apart;
	const k = 0.5 + ((one === "L" ? 1 - in1 : in1) - 0.5) * on;
	let ball = v3(
		r.f + df * k + nf * out,
		r.s + ds * k + ns * out,
		r.u + du * k + nu * out,
	);
	if (on > 0) {
		ball = onPalm(one === "L" ? sk.armL : sk.armR, ball, palm, skin, on);
	}
	const hand = (arm: Limb, sgn: 1 | -1) => {
		const { end } = arm;
		const f = ball.f - nf * out + sgn * h * xf;
		const s = ball.s - ns * out + sgn * h * xs;
		const z = ball.u - nu * out + sgn * h * xu;
		return putHand(
			arm,
			v3(f + (end.f - f) * on, s + (end.s - s) * on, z + (end.u - z) * on),
		);
	};
	return {
		sk: { ...sk, armR: hand(sk.armR, -1), armL: hand(sk.armL, 1) },
		ball,
	};
};
// His other hand coming off the ball as he shoots it: past it, his fingers not
// through it.
const offBall = (arm: Limb, to: V3, ball: V3, far: number): Limb => {
	const put = putHand(arm, to);
	const tip = put.tip ?? put.end;
	const f = tip.f - ball.f;
	const s = tip.s - ball.s;
	const u = tip.u - ball.u;
	const d = Math.hypot(f, s, u);
	if (d >= far || d < 1e-3) {
		return put;
	}
	const k = (far - d) / d;
	return putHand(arm, v3(to.f + f * k, to.s + s * k, to.u + u * k));
};
// HIS GUIDE HAND, a filmed man's: his fingers on the side of the ball his arm has it on,
// his wrist back off it by as much as they are long - not his arm reaching
// round to a place on the ball no man's is. (Never in front of it, nor under it.
// GUIDES_AT: how far out on his hand it is, heights.)
const GUIDES_AT = 0.066;
// (And his arm out to it hardly further than he had it, feet.)
const GUIDE_REACHES = 0.1;
const guideHand = (b: Body, ball: V3, { root, end: at }: Limb): V3 => {
	const f = Math.min(-0.12, at.f - ball.f);
	const s = Math.max(0.3, at.s - ball.s);
	const u = Math.max(-0.45, Math.min(-0.05, at.u - ball.u));
	const far =
		Math.hypot(BALL_RADIUS + handBy(b) * PALM_THICK, handBy(b) * GUIDES_AT) /
		Math.hypot(f, s, u);
	const to = v3(ball.f + f * far, ball.s + s * far, ball.u + u * far);
	const most =
		Math.hypot(at.f - root.f, at.s - root.s, at.u - root.u) + GUIDE_REACHES;
	const [xf, xs, xu] = [to.f - root.f, to.s - root.s, to.u - root.u];
	const over = xf * xf + xs * xs + xu * xu - most * most;
	if (over <= 0) {
		return to;
	}
	const [df, ds, du] = [at.f - to.f, at.s - to.s, at.u - to.u];
	const a = df * df + ds * ds + du * du;
	const h = xf * df + xs * ds + xu * du;
	const back = (-h - Math.sqrt(Math.max(0, h * h - a * over))) / a;
	return v3(to.f + df * back, to.s + ds * back, to.u + du * back);
};
// (And his fingers along the side of it, up and out: past it, not into it.)
const guideFingers = (b: Body, ball: V3, arm: Limb, w: number): Limb => {
	const { end } = arm;
	const tip = arm.tip ?? end;
	const long = Math.hypot(tip.f - end.f, tip.s - end.s, tip.u - end.u);
	const x = v3(ball.f - end.f, ball.s - end.s, ball.u - end.u);
	const far = Math.hypot(x.f, x.s, x.u);
	if (w <= 0 || long < 1e-3 || far < 1e-3) {
		return arm;
	}
	const sin = Math.min(1, (BALL_RADIUS + handBy(b) * PALM_THICK) / far);
	const cos = Math.sqrt(1 - sin * sin);
	// (Square to the way to it: out to his side, and up.)
	const on = (0.8 * x.s + 0.6 * x.u) / (far * far);
	const n = v3(-x.f * on, 0.8 - x.s * on, 0.6 - x.u * on);
	const l = Math.hypot(n.f, n.s, n.u) || 1;
	const k = (long * cos) / far;
	const m = (long * sin) / l;
	return {
		...arm,
		tip: v3(
			tip.f + (end.f + x.f * k + n.f * m - tip.f) * w,
			tip.s + (end.s + x.s * k + n.s * m - tip.s) * w,
			tip.u + (end.u + x.u * k + n.u * m - tip.u) * w,
		),
	};
};
// Where the ball is while he holds it, and his skeleton with his hands put
// on it the way the move holds it - so the ball is in his hands, not
// floating somewhere between them.
const flipFoot = (p: FootAt): FootAt => ({
	...p,
	s: -p.s,
	yaw: -p.yaw,
	...(p.knee === undefined ? {} : { knee: -p.knee }),
	...(p.land ? { land: { ...p.land, s: -p.land.s } } : {}),
	...(p.lifted ? { lifted: { ...p.lifted, s: -p.lifted.s } } : {}),
	...(p.landed ? { landed: { ...p.landed, s: -p.landed.s } } : {}),
});
// ALL OF HIM THE OTHER WAY ROUND: his planned feet with him, his right foot's where
// his left's would be - and moved by himself, that too (it was left as it is, and a
// left-hander going into his shot out of a run was a man leant, turned and stepping
// the other way from one frame to the next).
const mirrorPosed = (q: Posed): Posed => {
	const out: Posed = mirror(q);
	if (q.feetAt) {
		out.feetAt = [flipFoot(q.feetAt[1]), flipFoot(q.feetAt[0])];
	}
	if (q.moved) {
		out.moved = { ...q.moved, flip: !q.moved.flip };
	}
	return out;
};
export const holdBall = (
	b: Body,
	q0: Pose,
	anim: AnimName,
	// (Not if his pose has him carrying it already - see poseOf.)
	carry = true,
	// Done with his left (his move the other way round - see mirror): a
	// right-hander's hold of it, turned back the other way.
	left = false,
	// (On his palm to the end: a man going by film has the ball off his hand
	// as that film had it - see evaluate.ts heldThrown - not his fingers.)
	palmed = false,
): { sk: Skeleton; ball: V3 } => {
	if (left) {
		const h = holdBall(b, mirrorPosed(q0), anim, carry, false, palmed);
		return { sk: mirrorSkeleton(h.sk), ball: flipV(h.ball) };
	}
	const q = carry ? carried(q0, anim) : q0;
	const sk = skeleton(b, q);
	const grip = gripOf(anim);
	const R = BALL_RADIUS;
	const r = sk.armR;
	const l = sk.armL;
	const mix = (p: V3, o: V3, w: number): V3 =>
		v3(p.f + (o.f - p.f) * w, p.s + (o.s - p.s) * w, p.u + (o.u - p.u) * w);
	const side = (ball: V3, sgn: 1 | -1): V3 =>
		v3(ball.f - 0.06, ball.s + sgn * R * 1.05, ball.u);
	// Both hands: between where the move puts them, out in front of him.
	// (Set to shoot, between his palms, in close to him - in his shot pocket
	// on his shooting side in the dip, not held out at arm's length.)
	const shot = grip === "shot";
	const two = v3(
		Math.max(
			(r.end.f + l.end.f) / 2 + (shot ? SHOT_IN : 0.3),
			sk.chest.f + R + 0.22,
		),
		((r.end.s + l.end.s) / 2) *
			(shot ? 0.8 : 0.5 + 0.5 * ((q as Posed).taken ?? 0)),
		(r.end.u + l.end.u) / 2,
	);
	// Up for a board with the one hand: the ball just where both hands would
	// have it (see boardOne - his near arm as it is for two), in the near
	// hand alone - the other off it, coming in to it as he rips it down.
	if (grip === "rip") {
		const ball = v3(Math.max(r.end.f + 0.3, sk.chest.f + R + 0.22), 0, r.end.u);
		const far = side(ball, 1);
		const off = Math.hypot(l.end.f - far.f, l.end.s - far.s, l.end.u - far.u);
		const x = Math.min(1, Math.max(0, (0.9 - off) / 0.6));
		const w = x * x * (3 - 2 * x);
		return {
			sk: {
				...sk,
				armR: armOff(b, sk, side(ball, -1), q.wrN, -1, 0, q.flare),
				armL:
					w > 0
						? armOff(b, sk, mix(l.end, far, w), q.wrF, 1, 0, q.flare * w)
						: l,
			},
			ball,
		};
	}
	// Sat in his triple threat: the ball where his hands meet it, by his hip
	// on his shooting side (out on the other at the far end of a sweep) -
	// not pulled in to the middle of him and held out in front of his chest,
	// as a ball held up in both hands is (see "two"), but only clear of his
	// hip, out in front of it and to the side.
	if (grip === "hip") {
		const mid = v3(
			(r.end.f + l.end.f) / 2,
			(r.end.s + l.end.s) / 2,
			(r.end.u + l.end.u) / 2,
		);
		const df = mid.f - sk.pelvis.f;
		const ds = mid.s - sk.pelvis.s;
		const d = Math.hypot(df, ds);
		const k = d < HIP_CLEAR ? HIP_CLEAR / Math.max(d, 1e-3) : 1;
		const ball = v3(
			sk.pelvis.f + Math.max(df * k, HIP_OUT),
			sk.pelvis.s + ds * k,
			mid.u,
		);
		return {
			sk: {
				...sk,
				armR: armOff(b, sk, side(ball, -1), q.wrN, -1, 0, q.flare),
				armL: armOff(b, sk, side(ball, 1), q.wrF, 1, 0, q.flare),
			},
			ball,
		};
	}
	if (grip === "two") {
		return {
			sk: {
				...sk,
				armR: armOff(b, sk, side(two, -1), q.wrN, -1, 0, q.flare),
				armL: armOff(b, sk, side(two, 1), q.wrF, 1, 0, q.flare),
			},
			ball: two,
		};
	}
	// One hand takes it as his arm comes up: two hands while the shooting
	// hand is down by his chest, all his once it is up past the shoulder.
	// (Going up to the rim with it, the other hand stays on it further up -
	// off it by the time it is up over his head - so it goes over into the
	// one hand as he rises, not swung across to it in a frame or two.)
	const up = Math.min(
		1,
		Math.max(
			0,
			(r.end.u - (r.root.u - 0.45)) / (grip === "palm" ? PALM_TAKE : 0.9),
		),
	);
	// (Pushed off the dribble, or pulled round low in a spin, it is his one
	// hand's the whole way.)
	// Underhand finishes leave the guide hand while the ball is low.
	// The authored hand separation can lead the normal height trigger.
	// (A hook's swings out to his side and up quicker than the other hand
	// could come off it: that is off it as it starts.)
	// (Caught up over his head in both, off a lob: his other hand's till he
	// takes it off, however high they are.)
	const take =
		anim === "scoop" ||
		anim === "fingerRoll" ||
		anim === "hook" ||
		anim === "hookSky"
			? Math.max(up, q.free)
			: anim === "lobLayup" || anim === "lobLayupTwo"
				? q.free
				: up;
	const w =
		grip === "push" || grip === "pull" || grip === "cup" || grip === "sling"
			? 1
			: take * take * (3 - 2 * take);
	const tip = r.tip ?? r.end;
	const len =
		Math.hypot(tip.f - r.end.f, tip.s - r.end.s, tip.u - r.end.u) || 1;
	const d = {
		f: (tip.f - r.end.f) / len,
		s: (tip.s - r.end.s) / len,
		u: (tip.u - r.end.u) / len,
	};
	// Up on the shooting hand: in front of his palm, his wrist cocked back
	// under it and his fingers spread up the back of it - so it rests on the
	// pads of his fingers and goes off his fingertips. (The palm faces the
	// way the hand is cocked away from.) A pass pushed off the dribble the
	// same, his palm behind it. Or, on a layup or a dunk, palmed out past the
	// fingers' roots.
	let one: V3;
	if (grip === "pull") {
		// Pulled round: under his palm, as at the top of a dribble.
		one = underPalm(r);
	} else if (grip === "sling") {
		// (The way his palm looks, square to his hand: the ball on it.)
		const e = PALM_LOOKS[anim]!;
		const on = e.f * d.f + e.s * d.s + e.u * d.u;
		const nf = e.f - on * d.f;
		const ns = e.s - on * d.s;
		const nu = e.u - on * d.u;
		const n = Math.hypot(nf, ns, nu) || 1;
		const along = handBy(b) * PALM_AT;
		const out = (R + handBy(b) * PALM_THICK) / n;
		one = v3(
			r.end.f + d.f * along + nf * out,
			r.end.s + d.s * along + ns * out,
			r.end.u + d.u * along + nu * out,
		);
	} else if (grip === "shot" || grip === "push") {
		const n = Math.hypot(d.u, d.f) || 1;
		const gone = grip === "shot" && !palmed ? offFingers(q) : 0;
		const along = handBy(b) * (PALM_AT + (PADS_AT - PALM_AT) * gone);
		const over = (OFF_TIPS + (OFF_PADS - OFF_TIPS) * q.girdle) * gone;
		// (Rolling up them, over the roots of his fingers: they stand a little proud.)
		const out =
			(R + handBy(b) * PALM_THICK + ROLLS_OVER * 4 * gone * (1 - gone)) /
			Math.sqrt(1 + over * over);
		one = v3(
			r.end.f + d.f * along + (d.u / n + d.f * over) * out,
			r.end.s + d.s * along + d.s * over * out,
			r.end.u + d.u * along + (-d.f / n + d.u * over) * out,
		);
	} else {
		one = v3(
			r.end.f + d.f * R * 1.15,
			r.end.s + d.s * R * 1.15,
			r.end.u + d.u * R * 1.15,
		);
	}
	const ball = mix(two, one, w);
	// (A shot off film has his elbows as he had them, only his hands put on the ball.)
	const his = isJumperAnim(anim);
	const armR =
		w >= 0.999
			? r
			: his
				? putHand(r, mix(side(two, -1), r.end, w))
				: armOff(b, sk, mix(side(two, -1), r.end, w), q.wrN, -1, q.tuck);
	// The other hand guides a jumper up - its palm flat on the side of the
	// ball, fingers up - and comes off it in the instant before the shooting
	// hand lets it go; on a layup or a dunk it lets go.
	const guide = v3(
		ball.f - R * 0.1,
		ball.s + R + handBy(b) * PALM_THICK,
		ball.u - handBy(b) * PALM_AT,
	);
	const guides = his
		? mix(mix(side(ball, 1), guideHand(b, ball, l), w), l.end, q.free)
		: grip === "shot"
			? mix(mix(side(ball, 1), guide, w), l.end, q.free)
			: mix(side(ball, 1), l.end, w);
	const armL =
		((grip === "palm" ||
			grip === "push" ||
			grip === "pull" ||
			grip === "sling" ||
			grip === "cup") &&
			w >= 0.999) ||
		(grip === "shot" && q.free >= 0.999)
			? l
			: his
				? guideFingers(
						b,
						ball,
						offBall(
							l,
							guides,
							ball,
							q.free > 0 ? R + handBy(b) * PALM_THICK : 0,
						),
						w * (1 - q.free),
					)
				: armOff(b, sk, guides, q.wrF, 1, q.tuck);
	return { sk: { ...sk, armR, armL }, ball };
};

// Where the ball is on his fingers that far through a shot (`at`, 0 to 1) -
// a typical player's: in front of him, to his left, up from his feet.
// (And round as far as he is turned for it - see shotTurn - as the hoop is ahead.)
export const releaseAt = (anim: AnimName, at: number, b = bodyOf()): V3 => {
	const { ball } = holdBall(b, poseAt(anim, at), anim);
	if (!isJumperAnim(anim)) {
		return ball;
	}
	const turn = (shotTurn(anim, at) * Math.PI) / 180;
	const c = Math.cos(turn);
	const s = Math.sin(turn);
	return v3(ball.f * c - ball.s * s, ball.f * s + ball.s * c, ball.u);
};

// The dribbling hand through one bounce: on the ball at the top (0),
// pushing it down until it leaves him, then back up to meet it (1). With the
// ball in his left hand the arms trade jobs: the right is the one held out
// to keep his man off.
export type Hand = "R" | "L";
// Where the hand works it (feet, from his hips: forward, out to that side,
// up) - at the top of a bounce and as it lets it go. Where he stands, at his
// hip, out to the side away from his man: his upper arm hanging, the
// forearm and wrist doing the work, the arm reaching all but straight as it
// pushes. On the move (`ahead`, 0 to 1), out in front of him, pushed on
// ahead as he goes - a 2K26 speed dribble: taken up out in front of his
// hip at his waist, then pushed on out ahead of him and down, his arm all
// but straight as it lets it go.
// (NBA tracking: the ball comes up to his hip with a man up on him, round
// his waist with nobody near - see DRIBBLE_OPEN_UP. Up 1.12 ft over his
// hips, as it was, his hand was level with our men's shoulders.)
const DRIBBLE_TOP = { f: 0.72, s: 1.12, u: 0.67 };
const DRIBBLE_TOP_AHEAD = { f: 1.3, s: 0.88, u: 0.87 };
// With room to dribble in (see open in posed), the top of the bounce that
// much higher (feet). (NBA tracking, 17 games: the ball's top 3.3 ft with a
// man within 3 ft, 3.4 at 3 to 6, 3.9 at 6 to 10, 4.2 further - most of it
// his beat, slower the more room he has, and a slower bounce a higher one:
// see longBy in dribbleClock.ts. Bounces as long as each other, 6 games at
// 25 Hz: 0.046 ft higher a foot further off him the nearest man is - 0.3
// ft from OPEN_NEAR to OPEN_FAR. With his room in his beat AND all of it here, the top was had
// up under his shoulder by any room at all, his beat no matter.)
const DRIBBLE_OPEN_UP = 0.3;
// The top of a fine handler's bounce, that much lower (feet) - and a poor
// one's that much higher (see dribbleArm).
const DRIBBLE_LOWER = 0.2;
const DRIBBLE_HIGHER = 0.14;
// WHERE HIS BOUNCE HITS THE FLOOR (feet, from his hips: out in front of
// him, and out to the side of the hand it is in), by how quick he is going
// (feet a second) and how near him the nearest of theirs is (feet) - NBA
// tracking's, the middle of each (17 games, 12,700 bounces): with his man up
// on him it is by his hip and out wide, not out in front into the man; the
// quicker he goes, the further out in front of him, and wider with a man on
// him. (Stood with a man right up on him the tracking has it 1.3 ft behind
// his hips toward the rim - backing his man down with it as much as facing
// him up, the ball then out in front of him: facing him, it is by his hip.
// Behind it, his hand went round to his back pocket for it.) Each man a
// little his own way about it (`own`, -0.5 to 0.5 each way). Near his feet,
// out past them: his legs are in the way.
// (Ours had it a foot out in front of him whoever was on him: 1.2 ft
// toward a man within 3 ft stood, where the tracking has it 1.2 away.)
export type BounceSpot = readonly [number, number];
const SPOT_MAN = [2.2, 4.5, 8, 13];
const SPOT_PACE = [1, 4.5, 8, 13];
const SPOT_AHEAD = [
	[-0.15, 0.04, 1.32, 1.67],
	[-0.09, 0.68, 1.44, 1.67],
	[0.31, 0.98, 1.5, 1.79],
	[0.71, 1.03, 1.48, 1.8],
];
const SPOT_SIDE = [
	[0.75, 1.27, 1.26, 1.29],
	[0.86, 0.72, 0.88, 1.04],
	[0.99, 0.75, 0.8, 0.91],
	[1.02, 0.89, 0.96, 1.02],
];
const SPOT_OWN_F = 0.4;
const SPOT_OWN_S = 0.3;
// Out past his feet (feet out to the side, at the least), anywhere this near
// in front of or behind his hips (feet) - on a handler's wide base (`wide`,
// feet: how much further out each foot is - see BASE_SPREAD in
// possession/footsteps.ts), that much further out and as much further
// along him.
const SPOT_CLEAR = 1.25;
const SPOT_FEET = 1.3;
const along = (xs: number[], x: number): [number, number] => {
	for (let i = 0; i < xs.length - 1; i++) {
		if (x < xs[i + 1]!) {
			return [i, Math.max(0, (x - xs[i]!) / (xs[i + 1]! - xs[i]!))];
		}
	}
	return [xs.length - 2, 1];
};
export const bounceSpot = (
	pace: number,
	near: number,
	ownF = 0,
	ownS = 0,
	wide = 0,
): BounceSpot => {
	const [i, u] = along(SPOT_MAN, near);
	const [j, v] = along(SPOT_PACE, pace);
	const at = (g: number[][]) => {
		const a = g[i]![j]! + (g[i]![j + 1]! - g[i]![j]!) * v;
		const c = g[i + 1]![j]! + (g[i + 1]![j + 1]! - g[i + 1]![j]!) * v;
		return a + (c - a) * u;
	};
	const f = at(SPOT_AHEAD) + ownF * SPOT_OWN_F;
	const s0 = at(SPOT_SIDE) + ownS * SPOT_OWN_S;
	const x = Math.max(0, 1 - Math.abs(f) / (SPOT_FEET + wide));
	return [f, s0 + Math.max(0, SPOT_CLEAR + wide - s0) * x * x * (3 - 2 * x)];
};
// Where it hits the floor going by the move alone (see dribbleAhead): as
// it did before the tracking had it by how quick he goes and who is near.
export const spotByMove = (ahead: number): BounceSpot => [
	0.95 + 0.65 * ahead,
	1.22 - 0.3 * ahead,
];
// His hand over it (feet, from where it hits the floor): at the top of the
// bounce a little behind it and in from it, pushing it out in front of him
// - straight over it, bounced by his hip - and down and on out ahead of him
// on the move (`ahead`, 0 to 1) - and, anywhere this near in
// front of his hips (feet), out past his hip and thigh (feet out to the
// side, at the least), the ball coming in under it only nearer the floor:
// his legs are in the way. (Up by his hip a foot in, the ball went through
// his thigh in one frame in five, walking it up.)
const TOP_BEHIND = 0.23;
const TOP_PUSHED = 0.6;
const TOP_CLEAR = 1.3;
const LOW_CLEAR = 1.2;
const TOP_FRONT = 1.4;
const clearOf = (f: number, s: number, clear: number): number => {
	const x = Math.max(0, Math.min(1, 1 - f / TOP_FRONT));
	return s + Math.max(0, clear - s) * x * x * (3 - 2 * x);
};
const handOver = (
	spot: BounceSpot,
	ahead: number,
): { top: { f: number; s: number }; low: { f: number; s: number } } => {
	const top = {
		f:
			spot[0] -
			TOP_BEHIND * Math.max(0, Math.min(1, spot[0] / TOP_PUSHED)) -
			0.07 * ahead,
		s: spot[1] - 0.1 + 0.06 * ahead,
	};
	const low = {
		f: spot[0] - 0.13 + 0.25 * ahead,
		s: spot[1] - 0.04 + 0.08 * ahead,
	};
	return {
		top: { f: top.f, s: clearOf(top.f, top.s, TOP_CLEAR) },
		low: { f: low.f, s: clearOf(low.f, low.s, LOW_CLEAR) },
	};
};
// Worked all the way in on an in-and-out: how much nearer the middle of him
// (of the way), and how much further out in front (feet) - out in front of
// his legs, IN_FRONT at the least, as a crossover's is: with a man up on him
// he bounces it by his hip, and in from there is his own leg.
export const IN_BY = 0.72;
const IN_AHEAD = 0.2;
const IN_FRONT = 1.15;
export const inAhead = (f: number, inward: number): number =>
	Math.max(IN_AHEAD, IN_FRONT - f) * inward;
// How far out in front of him he works it, going as he is (see dribbleArm).
export const dribbleAhead = (anim: AnimName): number =>
	anim === "dribble" || anim === "sprint" || anim === "run"
		? 1
		: anim === "dribbleWalk" ||
			  // (Backing up with it he is in his dribble walk, laid going
			  // backward - see posed: the ball where walking it has it, clear
			  // of those legs.)
			  anim === "back" ||
			  anim === "backWalk" ||
			  anim === "dribbleJab" ||
			  anim === "dribbleHesi" ||
			  anim === "dribbleRocker" ||
			  anim === "dribbleShake" ||
			  anim === "dribbleHesiBack" ||
			  anim === "dribbleJabDeep" ||
			  anim === "dribbleInOutR" ||
			  anim === "dribbleInOutL" ||
			  anim === "dribbleInOutBigR" ||
			  anim === "dribbleInOutBigL"
			? 0.5
			: 0;
// How far in toward the middle of him he has worked the ball (0 to 1), that
// far through an in-and-out: in, held there a beat, and back out.
// A defensive crossover can change hands during a planned in-and-out.
// Only the selling hand pulls inward, both at the palm and on the floor.
export const dribbleIn = (
	anim: AnimName,
	phase: number,
	hand?: Hand,
): number => {
	if (
		!(
			(anim === "dribbleInOutR" || anim === "dribbleInOutBigR") &&
			hand !== "L"
		) &&
		!((anim === "dribbleInOutL" || anim === "dribbleInOutBigL") && hand !== "R")
	) {
		return 0;
	}
	const smooth = (x: number) => {
		const u = Math.min(1, Math.max(0, x));
		return u * u * (3 - 2 * u);
	};
	return smooth((phase - 0.1) / 0.3) * (1 - smooth((phase - 0.56) / 0.32));
};
const DRIBBLER = (() => {
	let b: Body | undefined;
	return () => (b ??= bodyOf());
})();
// How high over his hips he brings the top of a bounce up (feet, his wrist),
// with dribbleArm's `ahead`, `deep` and `up`.
const dribbleTop = (ahead: number, deep: number, up: number): number =>
	DRIBBLE_TOP.u +
	(DRIBBLE_TOP_AHEAD.u - DRIBBLE_TOP.u) * ahead -
	deep * (deep > 0 ? DRIBBLE_LOWER : DRIBBLE_HIGHER) +
	up;
// (His `up`, as posed has it.)
const dribbleUp = (calm: number, open: number, flair: number): number =>
	calm * DRIBBLE_EASY_UP +
	open * DRIBBLE_OPEN_UP +
	(second(flair) - 0.5) * DRIBBLE_OWN_UP;
// HIS HAND UNDER HIS SHOULDER at the top of the bounce, however high it
// comes up (feet below it, at the highest, easing in to that from that much
// further down) - an arm's hang below it, as a real handler's is, not up by
// his shoulder in front of his chest. (NBA tracking has the ball's top 4.2
// ft with nobody near him: a real man's hand then hangs most of a foot
// under a shoulder 5.4 ft up - ours is 4.6, arms a foot shorter, and at 4.2
// his hand was up level with it, the arm folded double and flipping over
// as the ball came in by his hip.)
const HAND_UNDER = 0.3;
const HAND_EASE = 0.25;
const underShoulder = (p: V3, shoulder: V3, under = HAND_UNDER): V3 => {
	const from = shoulder.u - under - HAND_EASE;
	return p.u <= from
		? p
		: { ...p, u: from + HAND_EASE * Math.tanh((p.u - from) / HAND_EASE) };
};
// HIS FOREARM COMES IN OVER THE BALL, NOT UP UNDER IT. The ball up high out
// in front of him - pushed on ahead on the run, up by his chest - his elbow
// hung under his hand, in the plane his arm swings in, and the forearm
// pointed up at it: a waiter's arm. A real handler's elbow goes out to the
// side then, the forearm in level over the top of the ball: swung out about
// the line from his shoulder to his hand, that many degrees at the most -
// from none with the forearm ELBOW_LEVEL degrees round from straight down
// (a little below level) to all of it ELBOW_OVER further up. (His hand in
// by his hip, the elbow back behind him, is as a handler's is: left.)
const ELBOW_OUT = 60;
const ELBOW_LEVEL = 80;
const ELBOW_OVER = 40;
const smooth = (x: number) => {
	const u = Math.min(1, Math.max(0, x));
	return u * u * (3 - 2 * u);
};
// HE GOES DOWN WITH IT AS FAR AS HIS ARM GOES: the ball's way down is his
// hand's (HAND_STROKE of the way to the floor), his arm out by the end of it
// - so much of its length, no further, his elbow never locked. (Eased into
// it from that many feet short.)
const ARM_OUT = 0.95;
const ARM_EASE = 0.3;
// (After it, once it has gone: that much of the stroke again.)
const FOLLOWS = 0.22;
// TAKEN ACROSS, his hand sweeps it in in front of him as he pushes it down,
// and his other hand takes it as near the middle of him and carries it out:
// this far out from the middle (feet), and so much of the way out to where
// it comes down ahead of him. (Let go out by the one hip and taken by the
// other, it went five feet across on its own.)
const ACROSS_S = 0.5;
const ACROSS_F = 0.7;
// (Out in front of his thighs, at the least.)
const ACROSS_FRONT = 1.35;
// (Where it comes down, taken across - see bounceFloor in evaluate.ts.)
export const CROSS_AT = 0.7;
export const CROSS_AHEAD = 0.6;
export const dribbleArm = (
	q: Pose,
	ph: number,
	hand: Hand = "R",
	ahead = 0,
	// A bounce that takes it across to his other hand: the hand it leaves.
	leaves?: Hand,
	// Worked in toward the middle of him (see dribbleIn).
	inward = 0,
	// How low he keeps it, his own way: a fine handler's tight to his knee
	// (up to 1), a poor one's up round his waist (down to -1).
	deep = 0,
	// That much higher (feet), easy about it (see easy).
	up = 0,
	// Each arm its own way when it is the other arm (see OWN_SWING): his
	// right the move's N arm, his left its F - not both the F.
	own = false,
	// Where it hits the floor (see bounceSpot): his hand over it.
	spot: BounceSpot = spotByMove(ahead),
	// While his hand has it (see bounce.ts).
	inHand: InHand = IN_HAND,
): Pose => {
	const over = handOver(spot, ahead);
	const high = dribbleTop(ahead, deep, up);
	const b = DRIBBLER();
	// (Worked out in his frame before his shoulders turn - as the skeleton
	// builds his arms.)
	const sk = skeleton(b, unturned(q));
	// (His shoulders turned - away from his man, say - his hand still over
	// where the ball goes down: aimed where it will be once they are.)
	const unturn = turnUpper(q, sk.pelvis, b.torso, 1, true);
	const handLong = b.handR * 2.2;
	const lies = handLies(ph, inHand);
	const atLow = ballFrom(LIES_LOW, handLong);
	const now = ballFrom(lies, handLong);
	const reach = (b.upper + b.fore) * ARM_OUT;
	const e = handDepth(ph, inHand, FOLLOWS);
	const on = (h: Hand, across = false) => {
		const side = h === "L" ? 1 : -1;
		const shoulder = shoulderOf(b, sk.chest, side);
		const f = over.top.f + inAhead(over.top.f, inward);
		// The ball at the top of it, under his hand - his hand under his
		// shoulder, however high he brings it up.
		const wrist = underShoulder(
			unturn(
				v3(f, side * over.top.s * (1 - IN_BY * inward), sk.pelvis.u + high),
			),
			shoulder,
		);
		const top = v3(
			wrist.f + PALM_TOP.f * handLong,
			wrist.s,
			wrist.u - PALM_TOP.u * handLong - BALL_RADIUS * 0.95,
		);
		// And as he lets it go, down toward where it hits the floor.
		const lowF = over.low.f + inAhead(over.low.f, inward);
		const low = unturn(
			across
				? v3(
						lowF +
							(Math.max(ACROSS_FRONT, CROSS_AT + CROSS_AHEAD * ahead) - lowF) *
								ACROSS_F,
						side * ACROSS_S,
						top.u,
					)
				: v3(lowF, side * over.low.s * (1 - IN_BY * inward), top.u),
		);
		const df = low.f - shoulder.f;
		const ds = low.s - shoulder.s;
		const out =
			shoulder.u -
			Math.sqrt(Math.max(0, reach * reach - df * df - ds * ds)) +
			atLow.u;
		const down = top.u - (top.u - BALL_RADIUS) * STROKE;
		// (The higher of the two, eased over from the one to the other.)
		const k = Math.max(0, ARM_EASE - Math.abs(down - out)) / ARM_EASE;
		const u = Math.min(
			top.u - 0.1,
			Math.max(down, out) + (k * k * ARM_EASE) / 4,
		);
		const arm = armAim(
			b,
			sk.chest,
			v3(
				top.f + (low.f + atLow.f - top.f) * e - now.f,
				top.s + (low.s - top.s) * e,
				top.u + (u - top.u) * e - now.u,
			),
			side,
		);
		const sh = arm.sh / RAD;
		const el = arm.el / RAD;
		return {
			sh,
			el,
			ab: arm.ab / RAD,
			wr: lies - sh - el,
			out: ELBOW_OUT * smooth((sh + el - ELBOW_LEVEL) / ELBOW_OVER),
		};
	};
	// The other arm as the move has it.
	const free = {
		sh: q.shF,
		el: q.elF,
		ab: q.abF,
		wr: q.wrF,
		out: q.elbowF,
	};
	const freeOf = (h: Hand): typeof free =>
		own && h === "R"
			? { sh: q.shN, el: q.elN, ab: q.abN, wr: q.wrN, out: q.elbowN }
			: free;
	let right: typeof free;
	let left: typeof free;
	if (leaves) {
		// Across to the other hand: the one it leaves goes back to its own
		// way once it has let it go, and the one it goes to is down there
		// for it by the time it is up off the floor.
		const mix = (a: typeof free, c: typeof free, w: number) => ({
			sh: a.sh + (c.sh - a.sh) * w,
			el: a.el + (c.el - a.el) * w,
			ab: a.ab + (c.ab - a.ab) * w,
			wr: a.wr + (c.wr - a.wr) * w,
			out: a.out + (c.out - a.out) * w,
		});
		const goes = leaves === "R" ? "L" : "R";
		const [gone, has] = inHand;
		const off = mix(
			freeOf(leaves),
			on(leaves, true),
			1 - smooth((ph - gone) / 0.45),
		);
		const to = mix(freeOf(goes), on(goes, true), smooth(ph / has));
		[right, left] = leaves === "R" ? [off, to] : [to, off];
	} else {
		[right, left] = hand === "L" ? [freeOf("R"), on("L")] : [on("R"), free];
	}
	return {
		...q,
		shN: right.sh,
		elN: right.el,
		abN: right.ab,
		wrN: right.wr,
		shF: left.sh,
		elF: left.el,
		abF: left.ab,
		wrF: left.wr,
		elbowN: right.out,
		elbowF: left.out,
	};
};

// EASY ABOUT IT - nobody near him, way out, walking it up (0 to 1): not down
// in his stance sizing his man up, his arm out as a bar, but stood up tall,
// bouncing it up round his waist, the other arm loose at his side. Stood,
// that far over into it; walking, the crouch and the lean that much out of
// his stride, and the arm the same. Only his man right up on him in front
// of him (`tight`) has him all the way down in his stance: a step off him,
// he is that much up out of it (STANCE_UP) - his arm still up, though.
const DRIBBLE_EASY_UP = 0.1;
const STOOD_EASY: Partial<Pose> = {
	hipN: 4,
	kneeN: 22,
	hipF: 12,
	kneeF: 24,
	lean: 6,
	wide: 0.34,
	twist: 0,
	tilt: 0,
};
const STANCE_UP = 0.35;
// EACH HIS OWN WAY of it (`flair`, 0 to 1, the same every time): one sits
// down lower in his stance than the next, leans into it more; easy about
// it, one lets his other arm hang, one carries it bent at his side, one
// a little out in front of his hip (the hand no higher than his waist: up
// out in front of him it was a tray); and one bounces it a little higher than
// another (feet, all told).
const OWN_CROUCH = 14;
const OWN_LEAN = 6;
const ARMS_EASY = [
	{ shF: 8, elF: 20, abF: 10 },
	{ shF: 10, elF: 36, abF: 12 },
	{ shF: 16, elF: 22, abF: 16 },
];
const DRIBBLE_OWN_UP = 0.24;
// (Another draw off the same one, for how high.)
const second = (f: number) => (f * 7.31) % 1;
// WORKING HIS MAN (`ready`, 0 to 1: see frontAt in evaluate.ts): down in
// his stance, leaning in that much more (degrees), his other arm hanging
// bent in front of him, on the side away from the ball - each his own way
// of it, a little more bent or less. The forearm hangs from the elbow,
// down and out in front of him, the hand by his thigh or his knee: NBA
// handlers sizing their man up off broadcast replays (Fears, Pritchard,
// Paul) carry it there, the elbow bent 20 to 40 degrees - leant in over
// the ball, his shoulder is already out ahead of his hips. (Ours held the
// forearm level or up in front of the belly, the hand 1.7 to 2 ft out
// ahead of his hips at the top of the bounce - a tray carried out in front
// of him; then bent 44 with the upper arm 20 forward, still held out
// straight at his man from the side.) (Walking it, the arm still goes a
// little with his stride: that much of the way to it.)
const READY_LEAN = 9;
const ARMS_READY = [
	{ shF: 8, elF: 20, abF: 12 },
	{ shF: 12, elF: 30, abF: 14 },
	{ shF: 10, elF: 26, abF: 12 },
];
const READY_WALKING = 0.75;
// (Another draw off the same one, for that arm.)
const fourth = (f: number) => (f * 5.13 + 0.37) % 1;
// (Walking it, what of him comes up out of his crouch into the walk.)
const STROLL_KEYS = [
	"hipN",
	"kneeN",
	"hipF",
	"kneeF",
	"toeN",
	"toeF",
	"lean",
	"wide",
] as const;
const easy = (
	q: Pose,
	anim: AnimName,
	calm: number,
	tight: number,
	flair = 0.5,
	phase = 0,
	// Which of the move's arms is his other arm (see OWN_SWING).
	side: "N" | "F" = "F",
	// Working his man (see READY_LEAN).
	ready = 0,
): Pose => {
	if (anim !== "dribbleIdle" && anim !== "dribbleWalk") {
		return q;
	}
	const up = Math.max(calm, STANCE_UP * (1 - Math.max(tight, ready)));
	const own = flair - 0.5;
	if (up <= 0 && calm <= 0 && own === 0 && ready <= 0) {
		return q;
	}
	const out = { ...q };
	// (Down lower, or less so - all the way down only with his man up on
	// him, the same for everybody.)
	const deeper = own * (1 - tight);
	out.kneeN = q.kneeN + OWN_CROUCH * deeper;
	out.kneeF = q.kneeF + OWN_CROUCH * deeper;
	out.lean = q.lean + OWN_LEAN * deeper;
	const ARM_EASY = ARMS_EASY[Math.min(2, Math.floor(flair * 3))]!;
	const toward = (k: keyof Pose, v: number, w: number) => {
		out[k] = (out[k] as number) + (v - (out[k] as number)) * w;
	};
	if (anim === "dribbleIdle") {
		for (const [k, v] of Object.entries(STOOD_EASY)) {
			toward(k as keyof Pose, v as number, up);
		}
	} else {
		// Walking it, that much up out of his crouch into a walk - all the
		// way, easy about it: stood up tall, his legs all but straight.
		const stroll = gaitPose("dribbleStroll", phase);
		for (const k of STROLL_KEYS) {
			toward(k, stroll[k], up);
		}
	}
	for (const [k, v] of Object.entries(ARM_EASY)) {
		toward((side === "N" ? k.replace(/F$/, "N") : k) as keyof Pose, v, calm);
	}
	if (ready > 0) {
		out.lean += READY_LEAN * ready;
		// (His man right up on him, the arm bar has it - see protect.)
		const w =
			ready * (1 - tight) * (anim === "dribbleWalk" ? READY_WALKING : 1);
		const ARM_READY = ARMS_READY[Math.min(2, Math.floor(fourth(flair) * 3))]!;
		for (const [k, v] of Object.entries(ARM_READY)) {
			toward((side === "N" ? k.replace(/F$/, "N") : k) as keyof Pose, v, w);
		}
	}
	return out;
};

// HIS MAN RIGHT UP ON HIM (`tight`), stood with it: his shoulders turned
// away from him, the ball on the far side of him and his other shoulder
// into him, dipped a little (degrees, at the most) - some of it walking it.
// Taking it across to his other hand, he comes round with it.
const PROTECT_TWIST = 24;
const PROTECT_TILT = 5;
const PROTECT_WALKING = 0.4;
// And his other arm up between the ball and him: bent, the forearm out
// across toward him - an arm bar, held off him, not a push (degrees: up in
// front, at the elbow, and out from his side). Not taking it across. (The
// upper arm all but hanging, the forearm level at his waist, as on film -
// not pointing up at the man's chest.)
const ARM_BAR = { sh: 24, el: 62, ab: 30 };
const protect = (
	q: Pose,
	anim: AnimName,
	tight: number,
	ph: number,
	hand: Hand,
	leaves?: Hand,
	// Each arm its own (see OWN_SWING): his left hand's other arm the move's
	// N arm, not its F.
	own = false,
): Pose => {
	const k =
		anim === "dribbleIdle"
			? tight
			: anim === "dribbleWalk"
				? tight * PROTECT_WALKING
				: 0;
	if (k <= 0) {
		return q;
	}
	const side = (h: Hand) => (h === "L" ? 1 : -1);
	const way =
		leaves === undefined
			? side(hand)
			: side(leaves) +
				(side(leaves === "L" ? "R" : "L") - side(leaves)) *
					(ph * ph * (3 - 2 * ph));
	const out = {
		...q,
		twist: q.twist + way * PROTECT_TWIST * k,
		tilt: q.tilt - way * PROTECT_TILT * k,
	};
	if (leaves === undefined) {
		const ease = (a: number, b: number) => a + (b - a) * k;
		if (hand === "L" && own) {
			out.shN = ease(q.shN, ARM_BAR.sh);
			out.elN = ease(q.elN, ARM_BAR.el);
			out.abN = ease(q.abN, ARM_BAR.ab);
		} else {
			out.shF = ease(q.shF, ARM_BAR.sh);
			out.elF = ease(q.elF, ARM_BAR.el);
			out.abF = ease(q.abF, ARM_BAR.ab);
		}
	}
	return out;
};

// ON AT HIM WITH IT, his man in front of him (`ready`, 0 to 1): his other arm
// that much of the way up in front of him rather than pumping as a runner's
// does. Leant no further into it: on the move, NBA handlers on film are bent
// over it as much with nobody in front of him as driving at his man (33
// degrees both - see the dribble gait).
const READY_GOING = 0.5;
const attacking = (
	q: Pose,
	anim: AnimName,
	ready: number,
	flair: number,
	side: "N" | "F",
): Pose => {
	if (anim !== "dribble" || ready <= 0) {
		return q;
	}
	const out = { ...q };
	const ARM_READY = ARMS_READY[Math.min(2, Math.floor(fourth(flair) * 3))]!;
	for (const [k, v] of Object.entries(ARM_READY)) {
		const key = (side === "N" ? k.replace(/F$/, "N") : k) as keyof Pose;
		(out[key] as number) += (v - (out[key] as number)) * ready * READY_GOING;
	}
	return out;
};

// On the move, each arm swinging its own way through his stride (or held
// its own way, working it): the other arm, the ball in his left hand, is
// his right as the move has it - not his left's swing on his right arm,
// forward with the same leg. (Stood with it, the move's F arm is the other
// arm whichever hand has it.)
const OWN_SWING: ReadonlySet<AnimName> = new Set<AnimName>([
	"dribble",
	"dribbleWalk",
	"run",
	"sprint",
	"jog",
	"walk",
]);

// HIS OWN WAY OF STANDING THERE WITH IT, sizing his man up (another draw
// off his `flair`, the same every time): most as dribbleIdle has it, some
// rocking with the bounce, some sat right down low.
// (Nothing said of him - flair 0.5 - he stands there the usual way.)
const third = (f: number) => (f * 3.77 + 0.115) % 1;
const idleWith = (flair: number): AnimName => {
	const r = third(flair);
	return r < 0.45
		? "dribbleIdle"
		: r < 0.75
			? "dribbleIdleRock"
			: "dribbleIdleLow";
};

// THROUGH HIS LEGS OR BEHIND HIS BACK, GOING. His legs keep to their
// stride; his hands go round his hips where the move has them (its own keys,
// stood, as low over the floor - it goes through under his knees) and his
// shoulders turn with it - over the reach of his dribble,
// `ph` of the way through the bounce: laid in as he starts to take it there
// and out as the ball comes up into his other hand.
const OVER_IN = 0.27;
const OVER_OUT: [number, number] = [0.64, 1];
const moveOver = (q: Pose, move: DribbleMove, from: Hand, ph: number): Pose => {
	const w =
		smooth(ph / OVER_IN) *
		(1 - smooth((ph - OVER_OUT[0]) / (OVER_OUT[1] - OVER_OUT[0])));
	if (w <= 0) {
		return q;
	}
	const b = DRIBBLER();
	const as = poseNow(moveAnim(move, from), ph);
	const his = skeleton(b, as);
	const out = {
		...q,
		twist: q.twist + (as.twist - q.twist) * w,
		tilt: q.tilt + (as.tilt - q.tilt) * w,
	};
	const sk = skeleton(b, unturned(out));
	const unturn = turnUpper(out, sk.pelvis, b.torso, 1, true);
	const arm = (end: V3, side: 1 | -1) => {
		const at = armAim(
			b,
			sk.chest,
			unturn(
				v3(
					end.f - his.pelvis.f + sk.pelvis.f,
					end.s - his.pelvis.s + sk.pelvis.s,
					end.u,
				),
			),
			side,
		);
		return { sh: at.sh / RAD, el: at.el / RAD, ab: at.ab / RAD };
	};
	const r = arm(his.armR.end, -1);
	const l = arm(his.armL.end, 1);
	const to = (a: number, c: number) => a + (c - a) * w;
	out.shN = to(q.shN, r.sh);
	out.elN = to(q.elN, r.el);
	out.abN = to(q.abN, r.ab);
	out.wrN = to(q.wrN, as.shN + as.elN + as.wrN - r.sh - r.el);
	out.elbowN = to(q.elbowN, as.elbowN);
	out.shF = to(q.shF, l.sh);
	out.elF = to(q.elF, l.el);
	out.abF = to(q.abF, l.ab);
	out.wrF = to(q.wrF, as.shF + as.elF + as.wrF - l.sh - l.el);
	out.elbowF = to(q.elbowF, as.elbowF);
	return out;
};

// His pose at a moment: the move's, with the dribbling hand on the bounce
// when he is dribbling, or - `target` of the way (0 to 1) - his hands up for
// a pass on its way to him, whatever his feet are doing.
export const posed = (
	anim: AnimName,
	phase: number,
	dribble?: number,
	hand?: Hand,
	target = 0,
	leaves?: Hand,
	// Somebody up on him (0 to 1): his dribble kept in by his hip.
	tight = 0,
	// How low he keeps it, his own way (-1 to 1: see dribbleArm).
	low = 0,
	// How easy he is about it (0 to 1: see easy).
	calm = 0,
	// His own way of dribbling it (0 to 1: see easy).
	flair = 0.5,
	// How much he is working his man in front of him (0 to 1: see easy).
	ready = 0,
	// How much room he has to dribble in (0 to 1: see dribbleArm).
	open = 0,
	// Where his bounce hits the floor (see bounceSpot).
	spot?: BounceSpot,
	// That much higher at the top, by how long the bounce takes (feet).
	lift = 0,
	// His act's own keys this time, in place of its anim's - a filmed finish
	// (see moves/finish.ts).
	keys?: [number, Pose][],
	// Through his legs or behind his back, a bounce that takes it across on
	// the move (see moveOver).
	by?: DribbleMove,
	// While his hand has the ball, through this bounce (see bounce.ts).
	inHand?: InHand,
): Pose => {
	// BACKING UP WITH IT - a step back off his man, round out of a corner the
	// way he came - he is in his dribble still: the dribble walk laid going
	// backward, low over it, his other arm as he carries it walking it. (He
	// showed a defender's backpedal with the one hand on the ball - sat down
	// a quarter of a foot lower for the half second of it, the other arm
	// thrust out in front of him at nobody: 8% of the time men dribble on
	// the learned plays, a hundred times in twenty minutes.)
	const backing =
		dribble !== undefined && (anim === "back" || anim === "backWalk");
	const as: AnimName = backing ? "dribbleWalk" : anim;
	const at = backing ? 1 - phase : phase;
	const q = keys
		? keyedSmooth(keys, Math.min(1, Math.max(0, at)))
		: poseNow(as === "dribbleIdle" ? idleWith(flair) : as, at);
	if (dribble !== undefined && !MOVES.has(anim)) {
		const own = OWN_SWING.has(as);
		const side = own && (hand ?? "R") === "L" ? "N" : "F";
		return dribbleOver(
			protect(
				attacking(
					easy(q, as, calm, tight, flair, at, side, ready),
					as,
					ready * (1 - tight),
					flair,
					side,
				),
				as,
				tight,
				dribble,
				hand ?? "R",
				leaves,
				own,
			),
			{
				anim,
				phase,
				dribble,
				dribbleHand: hand,
				dribbleFrom: leaves,
				tight,
				low,
				calm,
				flair,
				open,
				bounceTo: spot,
				lift,
				inHand,
				dribbleBy: by,
			},
		);
	}
	return targetHands(q, as, target);
};

// His dribbling hand on the bounce, over whatever else `q` has his arms
// doing (see posed for what each says of it).
export const dribbleOver = (
	q: Pose,
	x: {
		anim: AnimName;
		phase: number;
		dribble?: number;
		dribbleHand?: Hand;
		dribbleFrom?: Hand;
		tight?: number;
		low?: number;
		calm?: number;
		flair?: number;
		open?: number;
		bounceTo?: BounceSpot;
		lift?: number;
		inHand?: InHand;
		dribbleBy?: DribbleMove;
	},
): Pose => {
	if (x.dribble === undefined || MOVES.has(x.anim)) {
		return q;
	}
	const on = dribbleArm(
		q,
		x.dribble,
		x.dribbleHand,
		dribbleAhead(x.anim) * (1 - (x.tight ?? 0)),
		x.dribbleFrom,
		dribbleIn(x.anim, x.phase, x.dribbleHand),
		x.low,
		dribbleUp(x.calm ?? 0, x.open ?? 0, x.flair ?? 0.5) + (x.lift ?? 0),
		// (Backing up with it, he is in his dribble walk - see posed.)
		OWN_SWING.has(x.anim) || x.anim === "back" || x.anim === "backWalk",
		x.bounceTo,
		x.inHand,
	);
	return x.dribbleFrom && x.dribbleBy && x.dribbleBy !== "front"
		? moveOver(on, x.dribbleBy, x.dribbleFrom, x.dribble)
		: on;
};

// HIS HAND WHERE THE BALL IS. A handler on film has his hand out from him and
// round him as his dribble goes, but how high it came is his bounce's, not
// this one's: joint by joint his arm on another man left the ball at 2.8 feet
// at the top of every bounce, somebody up on him or nobody near, a quick
// bounce or a slow one. So the hand comes up as high as this bounce does
// (`high`: see highNow in evaluate.ts), goes down with the ball and on after it
// as the bounce has it (see handThrough), out no further than his arm is long,
// and stays over the floor where that man had it - `w` of the way, his hips
// `hips` up. Raised, it is out in front of his shoulder at the least, not in at
// his chest with the arm folded double, and no further out to his side the
// nearer it is under his shoulder; and his elbow is swung out, his forearm in
// level over the ball, all of it by HANDLED_RAISED feet up from where the film
// had it. (174 tops of real men's dribbles off film: the wrist .8 ft under the
// shoulder, it was .55 in front of it and .3 further out; .4 under, 1.2 in front
// and .5 out; the elbow swung out 45 to 50 degrees all along.)
const HANDLED_UNDER = 0.1;
const HANDLED_RAISED = 0.5;
// (His arm no further out than this as he lets it go: it goes on after it.)
const HANDLED_REACH = 0.9;
const HANDLED_FRONT = 0.45;
const HANDLED_OUT = [0.5, 1.3] as const;
const HANDLED_DROP = [0.4, 0.8] as const;
const HANDLED_ELBOW = 48;
// (Behind his back with it as he lets it go: his wrist there, off the middle of
// his hips - feet, forward, out to its side and up - and his hand hanging on
// down and back from his forearm, not over it. Off men on film taking it
// there: .4 to 1.3 behind, .4 to 1.2 out, about half a foot over their hips.)
const ROUND_AT = { f: -0.8, s: 0.7, u: 0.65 };
const ROUND_LIES = -25;
const handHigh = (
	q: Pose,
	out: Pose,
	hand: Hand,
	x: { ph: number; inHand: InHand; high: number; hips: number },
	w: number,
	sk: Skeleton,
	round = 0,
): void => {
	const b = DRIBBLER();
	const side = hand === "L" ? 1 : -1;
	const turn = turnUpper(q, sk.pelvis, b.torso);
	const had = hand === "L" ? sk.armL : sk.armR;
	const end = turn(had.end);
	const shoulder = turn(had.root);
	const handLong = b.handR * 2.2;
	const now = ballFrom(handLies(x.ph, x.inHand), handLong);
	const atTop = ballFrom(LIES_TOP, handLong);
	const atLow = ballFrom(LIES_LOW, handLong);
	// (In his own frame, his hips where his legs here would have them.)
	const up = sk.pelvis.u - x.hips;
	const floor = BALL_RADIUS + up;
	const top =
		underShoulder(
			v3(end.f, end.s, x.high + up - atTop.u),
			shoulder,
			HANDLED_UNDER,
		).u + atTop.u;
	const reach = (b.upper + b.fore) * HANDLED_REACH;
	const df = end.f - shoulder.f;
	const ds = end.s - shoulder.s;
	const long =
		shoulder.u -
		Math.sqrt(Math.max(0, reach * reach - df * df - ds * ds)) +
		atLow.u;
	const down = top - (top - floor) * STROKE;
	const k = Math.max(0, ARM_EASE - Math.abs(down - long)) / ARM_EASE;
	const low = Math.min(
		top - 0.1,
		Math.max(down, long) + (k * k * ARM_EASE) / 4,
	);
	const e = handThrough(x.ph, x.inHand);
	const to = top + (low - top) * e - now.u;
	const u = end.u + (to - end.u) * w;
	const raised = w * smooth((to - end.u) / HANDLED_RAISED);
	const drop = Math.max(
		0,
		Math.min(
			1,
			(shoulder.u - u - HANDLED_DROP[0]) / (HANDLED_DROP[1] - HANDLED_DROP[0]),
		),
	);
	const by = ([high, low]: readonly [number, number]) =>
		high + (low - high) * drop;
	const f = df + Math.max(0, HANDLED_FRONT - df) * raised;
	const s0 = side * ds;
	const s1 = s0 - Math.max(0, s0 - by(HANDLED_OUT)) * raised;
	const at = v3(shoulder.f + f, shoulder.s + side * s1, u);
	if (round > 0) {
		// (Round his hips from where it is to behind them, not through him.)
		const g = at.f - sk.pelvis.f;
		const o = side * (at.s - sk.pelvis.s);
		const far = Math.hypot(g, o);
		const a = Math.atan2(o, g);
		const way = a + (Math.atan2(ROUND_AT.s, ROUND_AT.f) - a) * round * w;
		const out = far + (Math.hypot(ROUND_AT.f, ROUND_AT.s) - far) * round * w;
		at.f = sk.pelvis.f + Math.cos(way) * out;
		at.s = sk.pelvis.s + side * Math.sin(way) * out;
		at.u = u + (sk.pelvis.u + ROUND_AT.u - u) * round * w;
	}
	const back = turnUpper(q, sk.pelvis, b.torso, 1, true);
	const arm = armAim(b, sk.chest, back(at), side);
	const s = hand === "L" ? "F" : "N";
	out[`sh${s}`] = arm.sh / RAD;
	out[`el${s}`] = arm.el / RAD;
	out[`ab${s}`] = arm.ab / RAD;
	out[`elbow${s}`] += (HANDLED_ELBOW - out[`elbow${s}`]) * raised;
};
// HIS ARMS AS A HANDLER ON FILM HAD HIS (`q`: see moves/handler.ts), his hand on
// the ball: as high as his bounce has it (`on`: how much each is on it, his
// right and his left), laid over it as it lies through a bounce, whatever his
// arm does - and taking it across, the one off it and the other onto it.
export const handled = (
	q: Pose,
	x: Parameters<typeof dribbleOver>[1] & {
		high?: number;
		round?: readonly [number, number];
	},
	hips?: number,
	on?: readonly [number, number],
): Pose => {
	const ph = x.dribble ?? 0;
	const inHand = x.inHand ?? IN_HAND;
	const lies = handLies(ph, inHand);
	const out = { ...q };
	if (x.high !== undefined && hips !== undefined && on) {
		const sk = skeleton(DRIBBLER(), unturned(q));
		const at = { ph, inHand, high: x.high, hips };
		for (const [i, hand] of (["R", "L"] as const).entries()) {
			if (on[i]! > 0) {
				handHigh(q, out, hand, at, on[i]!, sk, x.round?.[i]);
			}
		}
	}
	const palm = (side: "N" | "F", w: number) => {
		const round = x.round?.[side === "N" ? 0 : 1] ?? 0;
		const on =
			lies + (ROUND_LIES - lies) * round - out[`sh${side}`] - out[`el${side}`];
		out[`wr${side}`] += (on - out[`wr${side}`]) * w;
	};
	const from = x.dribbleFrom;
	if (from) {
		palm(from === "R" ? "N" : "F", palmDown(ph, inHand, true));
		palm(from === "R" ? "F" : "N", palmDown(ph, inHand, false));
		return out;
	}
	palm(x.dribbleHand === "L" ? "F" : "N", 1);
	return out;
};

// His hands up for a pass on its way to him, `target` of the way (0 to 1),
// over whatever else `q` has his arms doing. (Laid on over his stride once
// its arms are worked out - see shortSteps: a stride's arm swing worked
// harder on steps of his own is the swing's, not hands held up for the
// ball. Worked on with it, hands up at his chest came out two and a half
// times as far from where a jog's swing hangs - straight up over his head
// for every pass thrown to a man on the move.)
export const targetHands = (q: Pose, anim: AnimName, target = 0): Pose => {
	if (target <= 0) {
		return q;
	}
	const out = { ...q };
	// A waiting receiver brings his elbows up before opening his wrists.
	// Keep the timing and final hand placement of the actual catch.
	const reach = Math.min(1, target);
	const lead = anim === "ready" ? 0.42 * reach * (1 - reach) : 0;
	for (const key of Object.keys(TARGET) as (keyof Pose)[]) {
		const w = key === "wrN" || key === "wrF" ? reach - lead : reach + lead;
		out[key] = q[key] + (TARGET[key]! - q[key]) * w;
	}
	return out;
};
