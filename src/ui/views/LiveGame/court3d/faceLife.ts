import type { Acting } from "./acting.ts";
import type { CourtTimeline, Fx } from "./director.ts";
import { type BallState, type PlayerState, tellsAt } from "./evaluate.ts";
import { yellOf } from "./figure.ts";
import { type Pt3, rimPt, switchedAt, withBaskets } from "./geometry.ts";
import {
	FACE_AT_REST,
	type FaceMoves,
	type FaceRig,
	rigAtRest,
	rigNow,
	RIG_VEC4,
} from "./faceRig.ts";
import type { AnimName } from "./poses.ts";
import { hash01 } from "./stepper.ts";

// HIS FACE THROUGH THE GAME (moved on his head by faceRig.ts): what he is
// doing says how his face goes, as a man's does out there - from what his
// act is (its anim, and the face its pose has: see poses.ts `yell`,
// `grin`), and from what has just happened to him (the timeline's moments:
// see director.ts Fx); his breath as he tires (see skin.ts heatAt); his
// blinks; and where his eyes are (see eyesOn), ahead of his head.
//
// As a man's face goes out there: finishing at the rim, boxing
// out, fighting through a screen, his teeth set and his eyes narrowed, his
// brows down; a dunk or a block let out in a shout, his brows up and
// together, his eyes screwed up; a shooter's face still, his eyes on the
// rim, not a blink between his gather and the ball leaving him; a man
// called for a foul, his brows up, his mouth going; a man tired out at the
// line, his mouth open with his breath; a man pleased with himself, his
// own smile (see faceRig.ts `grin`).

// HOW HIS FACE GOES FOR AN ACT (for so much of it - from, to - eased in and
// out; all of it if not said): his jaw open (as figure.ts yellOf has it, its
// own: for these acts on top), his smile, his brows up (down under 0) and
// drawn together, his eyes narrowed; his mouth going with words (`talk`:
// jaw open so much at the most, see talking); his eyes held on what he
// looks at, no blink (`still`).
type Express = {
	jaw?: number;
	smile?: number;
	brow?: number;
	frown?: number;
	squint?: number;
	talk?: number;
	still?: boolean;
	// His eyes shut, so far (see HUG_SHUT).
	shut?: number;
	span?: readonly [number, number];
};
// Hard at it (teeth set, eyes narrowed, brows down) - so much of it.
const effort = (k: number, span?: readonly [number, number]): Express => ({
	frown: 0.55 * k,
	squint: 0.7 * k,
	jaw: 0.12 * k,
	...(span && { span }),
});
// Letting it out in a shout (as his jaw is - see yellOf): brows drawn down
// and together, eyes screwed up.
const SHOUT: Express = { brow: 0.1, frown: 0.8, squint: 0.75 };
// On the ball's flight, still.
const FOCUS: Express = { squint: 0.15, frown: 0.12, still: true };
const SMILE = (k: number): Express => ({ smile: k, squint: 0.35 * k });
// Held tight in a long hug (see embrace.ts), his eyes shut, from as he is
// pulled in till he is let go of: smiling, his brows up in the middle of it.
const HUG_SHUT = [0.17, 0.77] as const;
const HUGGED: Express = { ...SMILE(0.5), brow: 0.3, shut: 0.94 };
// Shouting for joy, not at anybody.
const JOY: Express = { smile: 0.9, brow: 0.35, squint: 0.45 };
const EXPRESS: Partial<Record<AnimName, Express>> = {
	sprint: effort(0.35),
	boxOut: effort(0.65),
	boxOutHigh: effort(0.65),
	boxOutWide: effort(0.65),
	fight: effort(0.8),
	bump: effort(0.55),
	post: effort(0.45),
	postUp: effort(0.5),
	postUpSeal: effort(0.6),
	screen: effort(0.4),
	screenChest: effort(0.45),
	screenWide: effort(0.45),
	closeout: effort(0.4),
	contest: { ...effort(0.5), brow: 0.25 },
	contestTwo: { ...effort(0.5), brow: 0.25 },
	contestFace: { ...effort(0.6), brow: 0.2 },
	rebound: effort(0.7),
	board: { ...effort(0.6), ...SHOUT, squint: 0.7 },
	boardTuck: { ...effort(0.6), ...SHOUT, squint: 0.7 },
	boardSplit: { ...effort(0.6), ...SHOUT, squint: 0.7 },
	boardHigh: { ...effort(0.6), ...SHOUT, squint: 0.7 },
	snatch: effort(0.7),
	tip: effort(0.6),
	tipSet: effort(0.6),
	tipShot: effort(0.6),
	layup: effort(0.5, [0.2, 0.95]),
	layupHop: effort(0.55, [0.2, 0.95]),
	lobLayup: effort(0.55, [0.2, 0.95]),
	lobLayupTwo: effort(0.55, [0.2, 0.95]),
	layupClutch: effort(0.6, [0.2, 0.95]),
	reverseLayup: effort(0.55, [0.2, 0.95]),
	fingerRoll: effort(0.4, [0.2, 0.95]),
	scoop: effort(0.45, [0.2, 0.95]),
	powerLayup: effort(0.8, [0.15, 0.95]),
	euroStep: effort(0.5),
	euroStepHigh: effort(0.5),
	spinMove: effort(0.45),
	spinMoveDeep: effort(0.45),
	dunk: SHOUT,
	dunkKnee: SHOUT,
	dunk1: SHOUT,
	dunk1Wing: SHOUT,
	dunkPump: SHOUT,
	dunkPump1: SHOUT,
	tomahawk: SHOUT,
	tomahawkTwo: SHOUT,
	windmill: SHOUT,
	dunk360: SHOUT,
	block: SHOUT,
	blockTwo: SHOUT,
	blockSwat: SHOUT,
	flex: SHOUT,
	fistPump: SHOUT,
	armsWide: SHOUT,
	roar: SHOUT,
	roarUp: SHOUT,
	chestPound: SHOUT,
	jerseyTug: SHOUT,
	tooSmall: SHOUT,
	raiseRoof: SHOUT,
	chestBump: SHOUT,
	celebrate: { ...SHOUT, smile: 0.4 },
	celebrateBoth: { ...SHOUT, smile: 0.4 },
	joyLeap: JOY,
	reachIn: JOY,
	trophyHold: SMILE(0.8),
	trophyLift: JOY,
	trophyHigh: JOY,
	trophyDown: SMILE(0.8),
	trophyGive: SMILE(0.7),
	trophyTake: SMILE(0.7),
	trophyPick: SMILE(0.5),
	skyPoint: { brow: 0.4, squint: 0.3 },
	cheer: { ...SMILE(0.5), brow: 0.4 },
	takeCharge: { squint: 1, frown: 0.5 },
	takeChargeFold: { squint: 1, frown: 0.5 },
	offFeet: { squint: 0.6, frown: 0.6 },
	chargeDown: { squint: 0.9, frown: 0.6, jaw: 0.25 },
	chargeDownFold: { squint: 0.9, frown: 0.6, jaw: 0.25 },
	fall: { brow: 0.7, squint: 0.5, jaw: 0.3 },
	stumble: { brow: 0.6, jaw: 0.25 },
	jolt: { brow: 0.4, squint: 0.4 },
	sitFloor: { squint: 0.5, frown: 0.4 },
	reel: { squint: 0.7, frown: 0.6 },
	dunkedOn: { squint: 0.8, frown: 0.5, jaw: 0.3 },
	stareDown: { squint: 0.7, frown: 0.7 },
	hurt: { squint: 1, frown: 1, jaw: 0.3, smile: 0 },
	hurtKnee: { squint: 1, frown: 1, jaw: 0.3 },
	hurtAnkle: { squint: 1, frown: 1, jaw: 0.3 },
	hurtHead: { squint: 1, frown: 1, jaw: 0.25 },
	hurtHand: { squint: 0.9, frown: 0.9, jaw: 0.2 },
	hurtArm: { squint: 0.9, frown: 0.9, jaw: 0.2 },
	protest: { brow: 0.6, frown: 0.55, talk: 0.55 },
	protestUp: { brow: 0.8, frown: 0.4, talk: 0.6 },
	protestArm: { brow: 0.55, frown: 0.6, talk: 0.55 },
	protestShrug: { brow: 0.9, frown: 0.3, talk: 0.4 },
	benchProtest: { brow: 0.6, frown: 0.55, talk: 0.5 },
	benchUpProtest: { brow: 0.7, frown: 0.5, talk: 0.6 },
	talk: { talk: 0.45 },
	sitTalk: { talk: 0.4 },
	sitMicTalk: { talk: 0.4 },
	sitCall: { talk: 0.35 },
	sitComfort: { talk: 0.35 },
	benchTalk: { talk: 0.4 },
	podiumTalk: { talk: 0.4 },
	interview: { talk: 0.4, brow: 0.1 },
	callPlay: { talk: 0.6, brow: 0.2 },
	coachKneel: { talk: 0.6, brow: 0.2, frown: 0.15 },
	coachBoard: { talk: 0.45, frown: 0.2 },
	coachTell: { talk: 0.6, brow: 0.2, frown: 0.1 },
	tendTell: { talk: 0.6, brow: 0.15 },
	tend: { frown: 0.15 },
	legsOut: { talk: 0.4 },
	direct: { talk: 0.6, brow: 0.2, frown: 0.2 },
	callBall: { talk: 0.6, brow: 0.3 },
	clapCall: { talk: 0.6, brow: 0.2 },
	waveBall: { talk: 0.5, brow: 0.3 },
	beckon: { talk: 0.6, brow: 0.3 },
	report: { talk: 0.35 },
	highFive: SMILE(0.5),
	reachFive: SMILE(0.4),
	lowFive: SMILE(0.4),
	dap: SMILE(0.55),
	dapPat: SMILE(0.55),
	dapHug: SMILE(0.6),
	embrace: HUGGED,
	embraceUp: HUGGED,
	embraceMan: HUGGED,
	embraceManUp: HUGGED,
	embraceGrin: HUGGED,
	embraceManGrin: HUGGED,
	shake: SMILE(0.55),
	// (A loop, held: no easing round its ends.)
	shakeHeld: { ...SMILE(0.6), span: [-1, 2] },
	shakeOff: SMILE(0.6),
	handOver: SMILE(0.45),
	helpUp: SMILE(0.25),
	thanks: SMILE(0.35),
	thanksBoth: SMILE(0.35),
	dance: { ...SMILE(0.8), jaw: 0.2 },
	shimmy: { ...SMILE(0.75), brow: 0.2 },
	goggles: SMILE(0.6),
	threeUp: { ...SMILE(0.45), brow: 0.2 },
	nightNight: SMILE(0.4),
	iceVeins: { smile: 0.25, frown: 0.25, squint: 0.3 },
	shush: { frown: 0.2, squint: 0.3 },
	waveOff: { frown: 0.3, squint: 0.3 },
};
// Whether he talks, doing that.
export const talksIn = (anim: AnimName): boolean => !!EXPRESS[anim]?.talk;
// A shooter's (from his gather to the ball leaving his hand and after):
// on the rim, still.
const FOCUSED = new Set<AnimName>([
	"shoot",
	"shootKick",
	"shootSplit",
	"shootPush",
	"shootLeanL",
	"shootLeanR",
	"shootHigh",
	"shootHighKick",
	"shootHighSplit",
	"shootQuick",
	"shootQuickKick",
	"shootQuickSplit",
	"setShot",
	"setShotDeep",
	"hook",
	"hookSky",
	"fade",
	"fadeOne",
	"floater",
	"floaterKick",
	"kneelShoot",
	"shootStand",
]);
// (Eased in and out over so much of an act at its ends - of the act.)
const EASE = 0.08;
const ease = (u: number, span: readonly [number, number] = [0, 1]) => {
	const k = Math.min((u - span[0]) / EASE, (span[1] - u) / EASE, 1);
	return k <= 0 ? 0 : k * k * (3 - 2 * k);
};

// HIS MOUTH GOING WITH WORDS: a syllable every so long (ms), each open so
// much of the most (some hardly - the pauses between words); eased from one
// to the next.
const SYLLABLE = 170;
const talking = (pid: number, t: number, most: number): number => {
	const f = t / SYLLABLE;
	const k = Math.floor(f);
	const open = (n: number) => {
		const h = hash01(pid * 7 + 3, n);
		return h < 0.22 ? 0.05 : 0.35 + 0.65 * hash01(pid * 7 + 4, n);
	};
	const a = f - k;
	const s = (1 - Math.cos(Math.PI * a)) / 2;
	return most * (open(k) + (open(k + 1) - open(k)) * s);
};

// WHAT HAS JUST HAPPENED TO HIM (see director.ts Fx: his own): his roar, a
// dunk of his thrown down, his block - let out in a shout, so long (ms)
// from it, so open; his basket - a little pleased, from so long after it,
// for so long.
const MOMENTS = {
	roar: { from: 0, ms: 1300, jaw: 0.9 },
	dunk: { from: 0, ms: 900, jaw: 0.75 },
	block: { from: 0, ms: 800, jaw: 0.6 },
	swish: { from: 300, ms: 1600, smile: 0.3, brow: 0.15 },
} as const;
const LOOK_BACK = 1700;
// (The last of the timeline's moments at or before t.)
const lastFx = (fx: readonly Fx[], t: number) => {
	let lo = 0;
	let hi = fx.length - 1;
	let at = -1;
	while (lo <= hi) {
		const mid = (lo + hi) >> 1;
		if (fx[mid]!.t <= t) {
			at = mid;
			lo = mid + 1;
		} else {
			hi = mid - 1;
		}
	}
	return at;
};
const momentsOn = (
	tl: CourtTimeline,
	pid: number,
	t: number,
	into: FaceMoves,
) => {
	const fx = tl.fx;
	for (let i = lastFx(fx, t); i >= 0; i--) {
		const f = fx[i]!;
		const since = t - f.t;
		if (since > LOOK_BACK) {
			break;
		}
		if (f.pid !== pid) {
			continue;
		}
		if (f.kind === "roar" || f.kind === "dunk" || f.kind === "block") {
			const m = MOMENTS[f.kind];
			const k = ease((since - m.from) / m.ms);
			into.jaw = Math.max(into.jaw, m.jaw * k);
			into.brow = Math.max(into.brow, SHOUT.brow! * k);
			into.frown = Math.max(into.frown, SHOUT.frown! * k);
			into.lower = Math.max(into.lower, SHOUT.squint! * k);
		} else if (f.kind === "swish") {
			const m = MOMENTS.swish;
			const k = ease((since - m.from) / m.ms);
			into.smile = Math.max(into.smile, m.smile * k);
			into.brow = Math.max(into.brow, m.brow * k);
		}
	}
};

// HIS BREATH: worn out (see skin.ts heatAt), his mouth open with it - from
// so worked up, at the most so open, a breath every so long (ms: rested,
// worn out), his own time.
const BREATH = { from: 0.3, most: 0.16, ms: [3800, 1900] } as const;
const breath = (pid: number, t: number, heat: number) => {
	const k = Math.max(0, (heat - BREATH.from) / (1 - BREATH.from));
	if (k <= 0) {
		return 0;
	}
	const ms = BREATH.ms[0] + (BREATH.ms[1] - BREATH.ms[0]) * k;
	const ph = t / ms + hash01(pid, 11);
	return BREATH.most * k * (0.5 - 0.5 * Math.cos(2 * Math.PI * ph));
};

// HIS BLINKS (a man's 15-20 a minute): one in each stretch of so long (ms),
// most of them - now and then two together - his own times; each shutting
// over so long, shut so long, opening over so long (ms).
export const BLINK = {
	every: 3400,
	chance: 0.88,
	twice: 0.12,
	shut: 70,
	held: 40,
	open: 150,
	gap: 120,
} as const;
const BLINK_MS = BLINK.shut + BLINK.held + BLINK.open;
export const blinkShape = (dt: number) => {
	if (dt < 0 || dt >= BLINK_MS) {
		return 0;
	}
	if (dt < BLINK.shut) {
		const u = dt / BLINK.shut;
		return u * u;
	}
	if (dt < BLINK.shut + BLINK.held) {
		return 1;
	}
	const u = (dt - BLINK.shut - BLINK.held) / BLINK.open;
	return 1 - u * (2 - u);
};
export const blinkAt = (pid: number, t: number): number => {
	const off = hash01(pid, 5) * BLINK.every;
	const f = (t + off) / BLINK.every;
	const n = Math.floor(f);
	let most = 0;
	for (const k of [n - 1, n]) {
		if (hash01(pid, k * 3 + 1) > BLINK.chance) {
			continue;
		}
		const start =
			k * BLINK.every -
			off +
			hash01(pid, k * 3 + 2) * (BLINK.every - 2 * BLINK_MS - BLINK.gap);
		most = Math.max(most, blinkShape(t - start));
		if (hash01(pid, k * 3 + 3) < BLINK.twice) {
			most = Math.max(most, blinkShape(t - start - BLINK_MS - BLINK.gap));
		}
	}
	return most;
};

// HIS OWN GRIN, AT EASE: a man drawn smiling (see faceRig.ts `grin`) keeps
// so much of it about him, with nothing else on his face.
const OWN_SMILE = 0.12;

// HIS FACE AT t, by what he is doing (`st`, its pose's face - see poses.ts
// `yell`, `grin`), what has just happened to him (`tl`), how worked up he
// is (`heat`) and his own grin (0 - 1) - and, in a scene, how he is with
// those round him (see acting.ts): his smile coming and going, his words in
// phrases, while he has the floor. `into` filled, and handed back.
const TEETH = { from: 0.4, jaw: [0, 0.3] } as const;
const teethOf = (pid: number, smile: number): number => {
	const u = (smile - TEETH.from) / (1 - TEETH.from);
	if (u <= 0) {
		return 0;
	}
	const [least, most] = TEETH.jaw;
	return Math.min(1, u) * (least + (most - least) * hash01(pid, 71) ** 0.6);
};
export const faceNow = (
	tl: CourtTimeline | undefined,
	st: PlayerState,
	t: number,
	heat: number,
	pose: { yell: number; grin: number } | undefined,
	ownGrin: number,
	into: FaceMoves,
): FaceMoves => {
	const x = EXPRESS[st.anim];
	const u = st.phase > 1 ? st.phase % 1 : st.phase;
	const k = x ? ease(u, x.span) : 0;
	// His mouth: as his act has it open (see yellOf - a loop's each time
	// round), his pose's, his words.
	const yell = Math.max(yellOf(st), pose?.yell ?? 0);
	const act = st.act;
	const talk = x?.talk ? talking(st.pid, t, x.talk) * k * (act?.voice ?? 1) : 0;
	into.jaw = Math.max((x?.jaw ?? 0) * k, x?.talk ? talk : yell, act?.jaw ?? 0);
	into.smile = Math.max(
		(x?.smile ?? 0) * k * (act?.glad ?? 1),
		(pose?.grin ?? 0) * (act?.grin ?? 1),
		act?.smile ?? 0,
	);
	// (Down for how he feels, unless what he does has them somewhere.)
	const brow = (x?.brow ?? 0) * k;
	const own = act?.brow ?? 0;
	into.brow = brow === 0 ? own : Math.max(brow, own);
	into.frown = Math.max((x?.frown ?? 0) * k, act?.frown ?? 0);
	into.lower = Math.max(
		(x?.squint ?? 0) * k,
		0.35 * into.smile,
		act?.squint ?? 0,
	);
	// (Smiling wide, his lips come apart over his teeth - some men's, more
	// than others'.)
	into.jaw = Math.max(into.jaw, teethOf(st.pid, into.smile));
	// (A mouth doesn't go both ways at once; nor one wide open.)
	into.sorrow = act?.sorrow ?? 0;
	into.down =
		(act?.down ?? 0) *
		(1 - Math.min(1, 1.5 * into.smile)) *
		(1 - 0.6 * Math.min(1, into.jaw));
	// (A shout on his pose - the bench up for a play - his brows up with it.)
	if (yell > 0 && !x?.talk) {
		into.brow = Math.max(into.brow, SHOUT.brow! * yell);
		into.frown = Math.max(into.frown, 0.5 * SHOUT.frown! * yell);
		into.lower = Math.max(into.lower, 0.6 * SHOUT.squint! * yell);
	}
	if (tl) {
		momentsOn(tl, st.pid, t, into);
	}
	// (Getting going hard, he sets his face for it.)
	const drive = Math.max(0, st.drive ?? 0);
	if (drive > 0) {
		into.frown = Math.max(into.frown, 0.35 * drive);
		into.lower = Math.max(into.lower, 0.4 * drive);
	}
	// Nothing on his face: his own grin - or worn out, his breath.
	const busy =
		into.jaw +
		into.smile +
		into.frown +
		Math.abs(into.brow) +
		into.sorrow +
		into.down;
	if (busy < 0.05) {
		into.smile = OWN_SMILE * ownGrin;
	}
	into.jaw = Math.max(into.jaw, breath(st.pid, t, heat) * (1 - into.smile));
	// His blinks - none with his eyes held on the rim for his shot; his
	// lids down a little as he narrows his eyes.
	const still = FOCUSED.has(st.anim) || !!x?.still;
	if (still) {
		into.lower = Math.max(into.lower, FOCUS.squint!);
		into.frown = Math.max(into.frown, FOCUS.frown!);
	}
	into.lid = Math.max(
		still ? 0 : blinkAt(st.pid, t),
		0.3 * into.lower,
		act?.lid ?? 0,
		x?.shut ? x.shut * ease(u, HUG_SHUT) : 0,
	);
	return into;
};

// WHERE HIS EYES ARE (a point on the floor's frame, feet), as his act has
// them: on the rim he shoots at, from his gather on; on the man he is about
// to pass to (so long before it goes - before his head comes round to him:
// see evaluate.ts passLook), or whom he tells something with his hand (see
// tellsAt there); with the ball in another man's hands, on him
// (at so high up him: not bobbing with every bounce of his dribble); on
// the ball, wherever else it is. Or none (straight ahead): with the ball
// himself and nothing to look at yet, letting a shout out, hurt.
const EYES_PASS = 650;
const EYES_ON_MAN = 4.2;
const EYES_TELL = 0.3;
// (Not on the ball past so far off him - feet: out of the building, put
// away.)
const EYES_FAR = 100;
const OWN_EYES = new Set<AnimName>([
	"stareDown",
	"roar",
	"roarUp",
	"flex",
	"fistPump",
	"armsWide",
	"skyPoint",
	"chestPound",
	"jerseyTug",
	"tooSmall",
	"raiseRoof",
	"celebrate",
	"celebrateBoth",
	"joyLeap",
	"overcome",
	"trophyLift",
	"trophyHigh",
	"hurt",
	"hurtKnee",
	"hurtAnkle",
	"hurtHead",
	"hurtHand",
	"hurtArm",
	"interview",
	"podiumTalk",
]);
export const eyesOn = (
	tl: CourtTimeline | undefined,
	st: PlayerState,
	t: number,
	ball: BallState | undefined,
	men: readonly PlayerState[],
): Pt3 | undefined => {
	if (OWN_EYES.has(st.anim)) {
		return undefined;
	}
	const mine = ball?.holder === st.pid || st.holding === true;
	if (FOCUSED.has(st.anim) && tl) {
		return withBaskets(switchedAt(tl, t), () => rimPt(st.team));
	}
	if (tl) {
		const to = passTo(tl, st.pid, t);
		if (to !== undefined) {
			const m = men.find((p) => p.pid === to);
			if (m) {
				return { x: m.x, y: m.y, z: EYES_ON_MAN };
			}
		}
	}
	// (Telling a man something: on whom he tells, his head coming round
	// after: see evaluate.ts talkLook.)
	const tr = tl?.tracks.get(st.pid);
	const told = tr && tellsAt(tl!, tr, t);
	if (told && told.w > EYES_TELL) {
		return { x: told.at.x, y: told.at.y, z: EYES_ON_MAN };
	}
	if (mine || !ball) {
		return undefined;
	}
	if (ball.holder !== undefined) {
		const m = men.find((p) => p.pid === ball.holder);
		if (m) {
			return { x: m.x, y: m.y, z: EYES_ON_MAN * 0.85 };
		}
	}
	return Math.hypot(ball.x - st.x, ball.y - st.y) > EYES_FAR
		? undefined
		: { x: ball.x, y: ball.y, z: ball.z };
};
// (The man his next pass goes to, so soon before it goes.)
const passTo = (
	tl: CourtTimeline,
	pid: number,
	t: number,
): number | undefined => {
	const b = tl.ball;
	let lo = 0;
	let hi = b.length - 1;
	let i = -1;
	while (lo <= hi) {
		const mid = (lo + hi) >> 1;
		if (b[mid]!.t0 <= t) {
			i = mid;
			lo = mid + 1;
		} else {
			hi = mid - 1;
		}
	}
	const now = b[i];
	if (!now || now.kind !== "hold" || now.pid !== pid) {
		return undefined;
	}
	for (let k = i + 1; k < b.length && k <= i + 3; k++) {
		const s = b[k]!;
		if (s.t0 - t > EYES_PASS) {
			break;
		}
		if (s.kind === "fly") {
			return !s.dead &&
				"pid" in s.from &&
				s.from.pid === pid &&
				"pid" in s.to &&
				s.to.pid !== pid
				? s.to.pid
				: undefined;
		}
	}
	return undefined;
};

// HIS EYES WITH NOTHING TO LOOK AT: never quite still - every so long (ms:
// his own time, between these), somewhere new a little way off straight
// ahead (degrees at the most: across, up and down).
const WANDER = { ms: [700, 2100], yaw: 9, pitch: 4 } as const;
export const wanderAt = (pid: number, t: number): [number, number] => {
	const span = WANDER.ms[0] + (WANDER.ms[1] - WANDER.ms[0]) * hash01(pid, 41);
	const n = Math.floor(t / span + hash01(pid, 40));
	return [
		(hash01(pid, n * 2 + 42) * 2 - 1) * WANDER.yaw,
		(hash01(pid, n * 2 + 43) * 2 - 1) * WANDER.pitch,
	];
};

// HIS EYES IN HIS HEAD: turned so far at the most (degrees: across, up,
// down - past that, his eyes as far as they go); his upper lids down so
// much with them looking all the way down, up so much looking all the way
// up.
export const GAZE = { yaw: 35, up: 25, down: 30, lidDown: 0.35, lidUp: 0.15 };
// HIS HEAD WITH THEM: tipped up or down so much of the way his eyes are
// to what they are on (to so far at the most, degrees: up, down), catching
// up with them over so long (ms) - his eyes there first, his head after.
// His head rocks on his neck round where his skull sits on it (faces.js units
// in his head - see headGeo.ts HEAD_MID: down, back - as neck.ts has it).
export const HEAD_WITH_EYES = {
	share: 0.35,
	up: 15,
	down: 12,
	ms: 160,
	pivot: [0, 60, -14],
} as const;
// (With somebody, not at play: his head comes up off his knees to him.)
const HEAD_WITH_ACT = { share: 0.6, up: 26, down: 16 } as const;

// HIS HEAD TIPPED on his neck, `pose` (see gpu/heads3d.ts headPose: the
// middle of his face, then the way across, down and out of his face) into
// `out`: up (radians: down under 0), and over to his left.
export const headTilt = (
	pose: Float32Array,
	up: number,
	out: Float32Array,
	over = 0,
): Float32Array => {
	out.set(pose);
	// (Round his left, his face going up; round the way it looks.)
	tipped(out, 3, -up);
	tipped(out, 9, over);
	return out;
};
// (Turned so far round one of its own ways, about the top of his neck. All
// of this worked out in place, nothing thrown away: every face there, every
// frame.)
const tipped = (out: Float32Array, way: 3 | 9, a: number) => {
	if (a === 0) {
		return;
	}
	const L = Math.hypot(out[way]!, out[way + 1]!, out[way + 2]!) || 1;
	const kx = out[way]! / L;
	const ky = out[way + 1]! / L;
	const kz = out[way + 2]! / L;
	const c = Math.cos(a);
	const sn = Math.sin(a);
	const [, py, pz] = HEAD_WITH_EYES.pivot;
	const px = out[0]! + out[6]! * py + out[9]! * pz;
	const pv = out[1]! + out[7]! * py + out[10]! * pz;
	const pw = out[2]! + out[8]! * py + out[11]! * pz;
	out[0] = out[0]! - px;
	out[1] = out[1]! - pv;
	out[2] = out[2]! - pw;
	for (let o = 0; o < 12; o += 3) {
		const x = out[o]!;
		const y = out[o + 1]!;
		const z = out[o + 2]!;
		const kv = (kx * x + ky * y + kz * z) * (1 - c);
		out[o] = x * c + (ky * z - kz * y) * sn + kx * kv;
		out[o + 1] = y * c + (kz * x - kx * z) * sn + ky * kv;
		out[o + 2] = z * c + (kx * y - ky * x) * sn + kz * kv;
	}
	out[0] = out[0]! + px;
	out[1] = out[1]! + pv;
	out[2] = out[2]! + pw;
};

// Where a point of his head is, in his frame (forward, his left, up - see
// gpu/heads3d.ts headPose), his head as `pose` has it: that way of it (0 to
// 2).
const headAt = (
	pose: Float32Array,
	p: readonly [number, number, number],
	i: number,
) => pose[i]! + pose[3 + i]! * p[0] + pose[6 + i]! * p[1] + pose[9 + i]! * p[2];

// The way to a point (his frame) from his eyes, in his head as `pose` has
// it: across, up (degrees), into `out`.
const anglesTo = (
	pose: Float32Array,
	eye: readonly [number, number, number],
	d: readonly [number, number, number],
	out: [number, number],
) => {
	const v0 = d[0] - headAt(pose, eye, 0);
	const v1 = d[1] - headAt(pose, eye, 1);
	const v2 = d[2] - headAt(pose, eye, 2);
	const x = pose[3]! * v0 + pose[4]! * v1 + pose[5]! * v2;
	const y = pose[6]! * v0 + pose[7]! * v1 + pose[8]! * v2;
	const z = pose[9]! * v0 + pose[10]! * v1 + pose[11]! * v2;
	out[0] = (Math.atan2(x, z) * 180) / Math.PI;
	out[1] = (Math.atan2(-y, Math.hypot(x, z)) * 180) / Math.PI;
};

// Where his eyes are, on the floor - for those who look at him (see
// acting.ts).
const eyesAt = (
	act: Acting,
	pose: Float32Array,
	eye: readonly [number, number, number],
	at: readonly number[],
) => {
	const f = headAt(pose, eye, 0);
	const l = headAt(pose, eye, 1);
	const c = Math.cos(at[3]!);
	const s = Math.sin(at[3]!);
	act.eyes ??= { x: 0, y: 0, z: 0 };
	act.eyes.x = at[0]! + f * c + l * s;
	act.eyes.y = at[1]! + f * s - l * c;
	act.eyes.z = at[2]! + headAt(pose, eye, 2);
};

// The middle of a head's eyes, in it: worked out once for each.
type EyeSpots = readonly { x: number; y: number; z: number }[];
const EYE_NONE = [0, 0, 0] as const;
const middles = new WeakMap<EyeSpots, readonly [number, number, number]>();
const eyeMiddle = (
	es: EyeSpots | undefined,
): readonly [number, number, number] => {
	if (!es || es.length === 0) {
		return EYE_NONE;
	}
	let m = middles.get(es);
	if (!m) {
		m = [
			es.reduce((a, e) => a + e.x, 0) / es.length,
			es.reduce((a, e) => a + e.y, 0) / es.length,
			es.reduce((a, e) => a + e.z, 0) / es.length,
		];
		middles.set(es, m);
	}
	return m;
};

// HIS FACE THIS FRAME, kept with him (see gpu/men.ts ManReady): for the
// card, his face now (see faceRig.ts rigNow - the way his eyes look in it)
// and his head's place and turn as his eyes tip it (see HEAD_WITH_EYES);
// how far his head was tipped, when (`up`: all of it, and what he acts).
export type FaceKept = {
	face: Float32Array;
	pose: Float32Array;
	tilt: number;
	up: number;
	t: number;
};
const moves: FaceMoves = { ...FACE_AT_REST };
const onAt: [number, number, number] = [0, 0, 0];
const angles: [number, number] = [0, 0];
export const faceFrame = (
	kept: FaceKept | undefined,
	deep: {
		rig?: FaceRig;
		eyes?: EyeSpots;
	},
	tl: CourtTimeline | undefined,
	st: PlayerState,
	t: number,
	heat: number,
	pose: { yell: number; grin: number } | undefined,
	ball: BallState | undefined,
	men: readonly PlayerState[],
	at: readonly number[],
	head: Float32Array,
): FaceKept => {
	const k: FaceKept = kept ?? {
		face: new Float32Array(RIG_VEC4 * 4),
		pose: new Float32Array(12),
		tilt: Number.NaN,
		up: 0,
		t,
	};
	const f = faceNow(tl, st, t, heat, pose, deep.rig?.mouth.grin ?? 0, moves);
	const eye = eyeMiddle(deep.eyes);
	const act = st.act;
	const on = act?.on ?? eyesOn(tl, st, t, ball, men);
	// (What his eyes are on, in his frame.)
	const to = on ? onAt : undefined;
	if (on) {
		const c = Math.cos(at[3]!);
		const s = Math.sin(at[3]!);
		const dx = on.x - at[0]!;
		const dy = on.y - at[1]!;
		onAt[0] = dx * c + dy * s;
		onAt[1] = dx * s - dy * c;
		onAt[2] = on.z - at[2]!;
	}
	// His head after his eyes.
	let want = 0;
	if (to) {
		anglesTo(head, eye, to, angles);
		const w = act?.on ? HEAD_WITH_ACT : HEAD_WITH_EYES;
		want = Math.max(-w.down, Math.min(w.up, angles[1] * w.share));
	}
	want = (want * Math.PI) / 180;
	const dt = t - k.t;
	// (Just come into sight, or the game moved on: where it would be.)
	k.tilt =
		dt < 0 || dt > 500 || Number.isNaN(k.tilt)
			? want
			: k.tilt + (want - k.tilt) * (1 - Math.exp(-dt / HEAD_WITH_EYES.ms));
	k.t = t;
	k.up = k.tilt + ((act?.up ?? 0) * Math.PI) / 180;
	headTilt(head, k.up, k.pose, ((act?.roll ?? 0) * Math.PI) / 180);
	if (act) {
		eyesAt(act, k.pose, eye, at);
		act.face =
			(Math.atan2(head[11]!, Math.hypot(head[9]!, head[10]!)) * 180) / Math.PI;
	}
	// His eyes.
	if (to) {
		anglesTo(k.pose, eye, to, angles);
	}
	let [yaw, up] = to ? angles : wanderAt(st.pid, t);
	yaw = Math.max(-GAZE.yaw, Math.min(GAZE.yaw, yaw));
	up = Math.max(-GAZE.down, Math.min(GAZE.up, up));
	// (His lids with them.)
	if (up < 0) {
		f.lid = Math.max(f.lid, (-up / GAZE.down) * GAZE.lidDown);
	} else if (f.lid < 0.05) {
		f.lid = Math.min(f.lid, -(up / GAZE.up) * GAZE.lidUp);
	}
	const ya = (yaw * Math.PI) / 180;
	const pa = (up * Math.PI) / 180;
	rigNow(rigAtRest(deep.rig), deep.rig, f, k.face, [
		Math.sin(ya) * Math.cos(pa),
		-Math.sin(pa),
		Math.cos(ya) * Math.cos(pa),
	]);
	return k;
};
