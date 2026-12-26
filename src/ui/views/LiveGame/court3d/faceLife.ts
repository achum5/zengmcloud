import type { Acting } from "./acting.ts";
import type { CourtTimeline } from "./director.ts";
import { type BallState, type PlayerState, tellsAt } from "./evaluate.ts";
import { yellOf } from "./figure.ts";
import { type Pt3, rimPt, withEndsAt } from "./geometry.ts";
import {
	addBoth,
	addFace,
	addLook,
	faceTowards,
	fadeFace,
	littleInto,
	type LookName,
	LOOKS,
	settle,
	type Style,
	styleOf,
	talkInto,
} from "./faceLooks.ts";
import { type FaceRig, rigAtRest, rigNow, RIG_VEC4 } from "./faceRig.ts";
import { type Face, JAW, LID, newFace, UNIT_AT } from "./faceUnits.ts";
import type { AnimName } from "./poses.ts";
import { hash01 } from "./stepper.ts";

// HIS FACE THROUGH THE GAME (moved on his head by faceRig.ts): what he is
// doing says how his face goes, as a man's does out there - from what his
// act is (its anim, and the face its pose has: see poses.ts `yell`,
// `grin`), and from what has just happened to him (see outburst.ts,
// feltNow.ts); his breath as he tires (see skin.ts heatAt); his blinks; and where his eyes are (see eyesOn), ahead of his head.
//
// As a man's face goes out there: finishing at the rim, boxing out,
// fighting through a screen, his teeth set or his lips bitten shut, his eyes
// narrowed, his brows down; a dunk or a block let out in a shout, all of his
// face in it; a shooter's face still, his eyes on the rim, not a blink
// between his gather and the ball leaving him; a man called for a foul, his
// brows up, his mouth going; a man tired out at the line, his mouth open
// with his breath; a man pleased with himself, his own smile. What each of
// those is, muscle by muscle, and each man's own way of it: faceLooks.ts.

// HOW HIS FACE GOES FOR AN ACT (for so much of it - from, to - eased in and
// out; all of it if not said): which looks (see faceLooks.ts), so much of
// each - `effort`, his own way of setting himself to it (see Style); how
// much of what he feels they leave there (`over`: 1, none of it - see
// faceNow); his mouth going with words (`talk`: jaw open so much at the
// most); his eyes held on what he looks at, no blink (`still`). His jaw as
// figure.ts yellOf has it open.
type Express = {
	looks?: readonly (readonly [LookName | "effort", number])[];
	over?: number;
	talk?: number;
	still?: boolean;
	// His eyes shut on it, from as he is pulled in till he is let go of (see
	// HUG_SHUT).
	shut?: boolean;
	span?: readonly [number, number];
};
// Hard at it, so much of it.
const effort = (k: number, span?: readonly [number, number]): Express => ({
	looks: [["effort", k]],
	...(span && { span }),
});
const looking = (look: LookName, k = 1, more?: Omit<Express, "looks">) =>
	({ looks: [[look, k]], ...more }) satisfies Express;
// Letting it out in a shout (as his jaw is - see yellOf).
const SHOUT = looking("roar");
// Pleased with him, so much: his mouth shut, up to his teeth, up to all of
// it.
const SMILE = (k: number): Express => ({
	looks:
		k < 0.45
			? [["pleased", 0.6 + k]]
			: k < 0.7
				? [["grin", 0.45 + 0.75 * k]]
				: [["beam", 0.2 + 0.85 * k]],
});
// Held tight in a long hug (see embrace.ts), his eyes shut, from as he is
// pulled in till he is let go of.
const HUG_SHUT = [0.17, 0.77] as const;
const HUGGED: Express = { looks: [["pleased", 0.8]], shut: true };
// Shouting for joy, not at anybody.
const JOY = looking("joyShout");
const words = (talk: number, ...looks: [LookName, number][]): Express => ({
	talk,
	looks,
	over: 0.5,
});
const EXPRESS: Partial<Record<AnimName, Express>> = {
	sprint: effort(0.4),
	boxOut: effort(0.75),
	boxOutHigh: effort(0.75),
	boxOutWide: effort(0.75),
	fight: effort(0.95),
	bump: effort(0.7),
	post: effort(0.55),
	postUp: effort(0.65),
	postUpSeal: effort(0.75),
	screen: effort(0.5),
	screenChest: effort(0.55),
	screenWide: effort(0.55),
	closeout: effort(0.5),
	contest: effort(0.65),
	contestTwo: effort(0.65),
	contestFace: effort(0.75),
	rebound: effort(0.85),
	board: {
		looks: [
			["effort", 0.5],
			["roar", 0.5],
		],
	},
	boardTuck: {
		looks: [
			["effort", 0.5],
			["roar", 0.5],
		],
	},
	boardSplit: {
		looks: [
			["effort", 0.5],
			["roar", 0.5],
		],
	},
	boardHigh: {
		looks: [
			["effort", 0.5],
			["roar", 0.5],
		],
	},
	snatch: effort(0.85),
	tip: effort(0.75),
	tipSet: effort(0.75),
	tipShot: effort(0.75),
	layup: effort(0.65, [0.2, 0.95]),
	layupHop: effort(0.7, [0.2, 0.95]),
	lobLayup: effort(0.7, [0.2, 0.95]),
	lobLayupTwo: effort(0.7, [0.2, 0.95]),
	layupClutch: effort(0.75, [0.2, 0.95]),
	reverseLayup: effort(0.7, [0.2, 0.95]),
	fingerRoll: effort(0.5, [0.2, 0.95]),
	scoop: effort(0.55, [0.2, 0.95]),
	powerLayup: effort(1, [0.15, 0.95]),
	euroStep: effort(0.6),
	euroStepHigh: effort(0.6),
	spinMove: effort(0.55),
	spinMoveDeep: effort(0.55),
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
	chaseDown: SHOUT,
	blockSwat: SHOUT,
	flex: SHOUT,
	fistPump: SHOUT,
	armsWide: SHOUT,
	roar: SHOUT,
	roarUp: SHOUT,
	chestPound: SHOUT,
	jerseyTug: SHOUT,
	tooSmall: {
		looks: [
			["disgust", 0.4],
			["smirk", 0.6],
		],
	},
	raiseRoof: SHOUT,
	chestBump: SHOUT,
	celebrate: {
		looks: [
			["roar", 0.45],
			["joyShout", 0.6],
		],
	},
	celebrateBoth: {
		looks: [
			["roar", 0.45],
			["joyShout", 0.6],
		],
	},
	joyLeap: JOY,
	linkLeap: JOY,
	linkStand: SMILE(0.9),
	reachIn: JOY,
	trophyHold: SMILE(0.8),
	trophyLift: JOY,
	trophyHigh: JOY,
	trophyDown: SMILE(0.8),
	trophyGive: SMILE(0.7),
	trophyTake: SMILE(0.7),
	trophyPick: SMILE(0.5),
	skyPoint: looking("proud", 0.8),
	cheer: {
		looks: [
			["grin", 0.7],
			["awe", 0.3],
		],
	},
	takeCharge: looking("wince", 1),
	takeChargeFold: looking("wince", 1),
	offFeet: looking("grimace", 0.8),
	chargeDown: looking("wince", 0.9),
	chargeDownFold: looking("wince", 0.9),
	fall: looking("startled", 0.9),
	stumble: looking("startled", 0.75),
	jolt: looking("wince", 0.55),
	sitFloor: looking("tsk", 0.8),
	reel: looking("grimace", 0.8),
	dunkedOn: looking("wince", 0.8),
	stareDown: looking("stare", 1.1),
	hurt: looking("pain", 1),
	hurtKnee: looking("pain", 1),
	hurtAnkle: looking("pain", 1),
	hurtHead: looking("pain", 1),
	hurtHand: looking("pain", 0.9),
	hurtArm: looking("pain", 0.9),
	protest: words(0.5, ["disbelief", 0.6], ["argue", 0.4]),
	protestUp: words(0.55, ["plead", 0.8], ["argue", 0.2]),
	protestArm: words(0.5, ["argue", 0.7], ["disbelief", 0.3]),
	protestShrug: words(0.35, ["disbelief", 0.7], ["shrug", 0.4]),
	benchProtest: words(0.45, ["argue", 0.6], ["disbelief", 0.4]),
	benchUpProtest: words(0.55, ["disbelief", 0.6], ["argue", 0.4]),
	talk: words(0.4),
	sitTalk: words(0.35),
	sitMicTalk: words(0.35),
	sitCall: words(0.3),
	sitComfort: words(0.3, ["plead", 0.25]),
	benchTalk: words(0.35),
	podiumTalk: words(0.35),
	interview: words(0.35),
	mic: words(0.4),
	callPlay: words(0.55, ["focus", 0.4]),
	coachKneel: words(0.55, ["argue", 0.3]),
	coachBoard: words(0.4, ["focus", 0.5]),
	coachTell: words(0.55, ["argue", 0.25]),
	tendTell: words(0.5),
	tend: looking("focus", 0.7, { over: 0.4 }),
	legsOut: words(0.35),
	direct: words(0.55, ["argue", 0.35]),
	callBall: words(0.55, ["awe", 0.4]),
	clapCall: words(0.55, ["argue", 0.3]),
	waveBall: words(0.45, ["awe", 0.4]),
	beckon: words(0.55, ["awe", 0.4]),
	report: words(0.3),
	announce: words(0.5),
	explain: words(0.45, ["disbelief", 0.2]),
	calm: words(0.3),
	plead: words(0.55, ["plead", 0.9]),
	showsMonitor: words(0.25, ["focus", 0.5]),
	atMonitor: looking("focus", 0.9),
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
	dance: {
		looks: [
			["beam", 0.6],
			["laugh", 0.4],
		],
	},
	shimmy: {
		looks: [
			["smirk", 0.6],
			["grin", 0.5],
		],
	},
	goggles: SMILE(0.6),
	threeUp: {
		looks: [
			["smirk", 0.7],
			["pleased", 0.4],
		],
	},
	nightNight: looking("smirk", 0.8),
	iceVeins: {
		looks: [
			["stare", 0.7],
			["smirk", 0.35],
		],
	},
	shush: {
		looks: [
			["stare", 0.6],
			["smirk", 0.3],
		],
	},
	waveOff: {
		looks: [
			["disgust", 0.6],
			["tsk", 0.4],
		],
	},
	shootStand: looking("focus", 0.6),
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
const focused = (st: PlayerState): boolean =>
	FOCUSED.has(st.anim) || st.goes?.shot !== undefined;
// (Eased in and out over so much of an act at its ends - of the act.)
const EASE = 0.08;
const ease = (u: number, span: readonly [number, number] = [0, 1]) => {
	const k = Math.min((u - span[0]) / EASE, (span[1] - u) / EASE, 1);
	return k <= 0 ? 0 : k * k * (3 - 2 * k);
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
const OWN_SMILE = 0.16;

// HIS FACE AT t, by what he is doing (`st`, its pose's face - see poses.ts
// `yell`, `grin`), what has just happened to him and how he is with those
// round him (`st.act`: see acting.ts, feltNow.ts), how worked up he is
// (`heat`) and his own grin (0 - 1). `into` filled, and handed back (what is
// asked of his face: see faceFrame for how it gets there). His blinks are
// their own (see blinkNow).
const under: Face = newFace();
const GRUNT: { most: number; jaw: Partial<Record<LookName, number>> } = {
	most: 0.45,
	jaw: { strainTeeth: 0.3, strainShut: 0, strainLip: 0.12, strainOpen: 0.9 },
};
// (A shout: his teeth and his brows down, or for joy as he is glad - some
// men roar at that too.)
const shoutInto = (
	into: Face,
	k: number,
	good: number,
	pid: number,
	s: Style,
) => {
	const joy =
		Math.min(1, Math.max(0, 1.6 * good)) * (0.35 + 0.65 * hash01(pid, 77));
	addLook(into, "roar", k * (1 - joy), s);
	addLook(into, "joyShout", k * joy, s);
};
export const faceNow = (
	st: PlayerState,
	t: number,
	heat: number,
	pose: { yell: number; grin: number } | undefined,
	ownGrin: number,
	into: Face,
): Face => {
	const { pid, act } = st;
	const s = styleOf(pid);
	const x = EXPRESS[st.anim];
	const u = st.phase > 1 ? st.phase % 1 : st.phase;
	const k = x ? ease(u, x.span) : 0;
	const glad = act?.glad ?? 1;
	into.set(s.rest);
	// What he feels, wherever he is.
	if (act) {
		addFace(into, act.feels, 1);
		into[LID] = into[LID]! + act.lid;
	}
	// What he does with his face doing that - over what he feels, most of it.
	let on = 0;
	under.fill(0);
	if (x?.looks && k > 0) {
		for (const [name, w] of x.looks) {
			const look = name === "effort" ? s.effort : name;
			const good = LOOKS[look] as { smile?: unknown };
			const much = w * k * (good.smile === undefined ? 1 : glad);
			if (look === "roar") {
				shoutInto(under, much, act?.good ?? 0, pid, s);
			} else {
				addLook(under, look, much, s);
			}
			on = Math.max(on, much);
		}
	}
	const grin = (pose?.grin ?? 0) * (act?.grin ?? 1);
	if (grin > on) {
		addLook(under, grin > 0.6 ? "beam" : "grin", grin - on, s);
		on = grin;
	}
	// A shout on his pose - the bench up for a play - or his act's own (see
	// yellOf): with it, all of a shout's, not his mouth alone.
	const yell = Math.max(yellOf(st), pose?.yell ?? 0);
	if (yell > 0 && !x?.talk && on < yell) {
		shoutInto(
			under,
			0.85 * (yell - on),
			Math.max(act?.good ?? 0, 2 * grin),
			pid,
			s,
		);
		on = Math.max(on, yell);
	}
	// Getting going hard, he sets his face for it.
	const drive = Math.max(0, st.drive ?? 0);
	if (drive > 0 && on < 0.6 * drive) {
		addLook(under, s.effort, 0.6 * drive - on, s);
		on = Math.max(on, 0.6 * drive);
	}
	if (on > 0) {
		fadeFace(into, 1 - Math.min(1, 1.1 * on) * (x?.over ?? 0.9));
		addFace(into, under, 1);
	}
	// (A smile caught, or of his own: see acting.ts.)
	if (act && act.smile > on * (into[UNIT_AT.smile]! > 0 ? 1 : 0)) {
		const more = act.smile - Math.min(act.smile, into[UNIT_AT.smile]!);
		addLook(into, act.smile > 0.45 ? "grin" : "pleased", more, s);
	}
	if (yell > 0 && !x?.talk) {
		// (Only a grunt with it, at work: his jaw as he sets it.)
		const grunt =
			yell <= GRUNT.most && x?.looks?.[0]?.[0] === "effort"
				? (GRUNT.jaw[s.effort] ?? 1)
				: 1;
		into[JAW] = Math.max(
			grunt < 1 ? into[JAW]! : 0,
			yell * grunt * (0.85 + 0.15 * hash01(pid, 73)),
		);
	}
	// His words.
	const talk = Math.max(
		x?.talk ? x.talk * k * (act?.voice ?? 1) : 0,
		act?.talk ?? 0,
	);
	talkInto(pid, t, talk, into);
	// Nothing on his face: his own grin, a brow of his own, what goes over
	// anybody's (see faceLooks.ts littleInto) - and worn out, his breath.
	const busy = Math.min(1, on + (act ? act.much : 0));
	if (busy < 0.6) {
		addLook(into, "pleased", OWN_SMILE * ownGrin * (1 - busy / 0.6), s);
	}
	littleInto(pid, t, (0.9 - 0.55 * busy) * (talk > 0.05 ? 0.3 : 1), into);
	const smile = Math.min(1, into[UNIT_AT.smile]!);
	const puff = breath(pid, t, heat) * (1 - smile);
	if (puff > into[JAW]!) {
		into[JAW] = puff;
		addBoth(into, "funnel", 0.6 * puff);
	}
	if (focused(st) || x?.still) {
		fadeFace(into, 0.35);
		addLook(into, hash01(pid, 74) < 0.35 ? "focusOpen" : "focus", 1, s);
	}
	return settle(into);
};
// (HIS BLINKS - none with his eyes held on the rim for his shot; his eyes
// shut, held.)
const blinkNow = (st: PlayerState, t: number): number => {
	const x = EXPRESS[st.anim];
	const u = st.phase > 1 ? st.phase % 1 : st.phase;
	return Math.max(
		focused(st) || x?.still ? 0 : blinkAt(st.pid, t),
		st.act?.blink ?? 0,
		x?.shut ? 0.95 * ease(u, HUG_SHUT) : 0,
	);
};
// Whether he has words in his mouth.
const wordsIn = (st: PlayerState) =>
	talksIn(st.anim) || (st.act?.talk ?? 0) > 0.05;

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
	"linkLeap",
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
	if (focused(st) && tl) {
		return withEndsAt(tl, t, () => rimPt(st.team));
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
export const GAZE = { yaw: 35, up: 22, down: 30, lidDown: 0.35, lidUp: 0.15 };
// HIS HEAD WITH THEM: tipped up or down so much of the way his eyes are
// to what they are on - more of what is further than so far off (degrees), as
// nobody watches a ball on the rim out of the top of his eyes - to so far at
// the most (up, down), catching up with them over so long (ms): his eyes
// there first, his head after.
// His head rocks on his neck round where his skull sits on it (faces.js units
// in his head - see headGeo.ts HEAD_MID: down, back - as neck.ts has it).
export const HEAD_WITH_EYES = {
	share: 0.35,
	past: 14,
	more: 0.45,
	up: 28,
	down: 14,
	ms: 160,
	pivot: [0, 60, -14],
} as const;
// (With somebody, not at play: his head comes up off his knees to him.)
const HEAD_WITH_ACT = {
	share: 0.6,
	past: 14,
	more: 0.2,
	up: 28,
	down: 16,
} as const;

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
	// (What is on it now, each of his muscles: see faceTowards.)
	now: Face;
	pose: Float32Array;
	tilt: number;
	up: number;
	t: number;
	// (Where his eyes would have his head tipped, and when that and what is on
	// his face were last worked out.)
	want: number;
	at: number;
};
const wants: Face = newFace();
const shown: Face = newFace();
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
	// (Not his turn: his head on with the rest of him all the same, what is on
	// his face as it last was - see FACE_EVERY in gpu/scene.ts.)
	turn = true,
): FaceKept => {
	const k: FaceKept = kept ?? {
		face: new Float32Array(RIG_VEC4 * 4),
		now: newFace(),
		pose: new Float32Array(12),
		tilt: Number.NaN,
		up: 0,
		t,
		want: 0,
		at: t,
	};
	const dt = t - k.t;
	// (Just come into sight, or the game moved on: all of it as it would be.)
	const anew = dt < 0 || dt > 500 || Number.isNaN(k.tilt);
	const again = turn || anew;
	if (again) {
		faceNow(st, t, heat, pose, deep.rig?.mouth.grin ?? 0, wants);
		faceTowards(
			k.now,
			wants,
			Number.isNaN(k.tilt) ? -1 : t - k.at,
			wordsIn(st),
		);
		k.at = t;
	}
	const eye = eyeMiddle(deep.eyes);
	const act = st.act;
	const on = again ? (act?.on ?? eyesOn(tl, st, t, ball, men)) : undefined;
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
	if (!again) {
		want = k.want;
	} else if (to) {
		anglesTo(head, eye, to, angles);
		const w = act?.on ? HEAD_WITH_ACT : HEAD_WITH_EYES;
		const far = angles[1];
		want =
			far * w.share +
			Math.sign(far) * Math.max(0, Math.abs(far) - w.past) * w.more;
		want = (Math.max(-w.down, Math.min(w.up, want)) * Math.PI) / 180;
	}
	k.want = want;
	k.tilt = anew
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
	if (!again) {
		return k;
	}
	// His eyes.
	const f = shown;
	f.set(k.now);
	if (to) {
		anglesTo(k.pose, eye, to, angles);
	}
	let [yaw, up] = to ? angles : wanderAt(st.pid, t);
	yaw = Math.max(-GAZE.yaw, Math.min(GAZE.yaw, yaw));
	up = Math.max(-GAZE.down, Math.min(GAZE.up, up));
	// (His lids with them; and his blinks, over all of it.)
	const lid = f[LID]!;
	f[LID] = Math.max(
		up < 0
			? Math.max(lid, 0.5 * lid + (-up / GAZE.down) * GAZE.lidDown)
			: lid - (up / GAZE.up) * GAZE.lidUp,
		blinkNow(st, t),
	);
	const ya = (yaw * Math.PI) / 180;
	const pa = (up * Math.PI) / 180;
	rigNow(
		rigAtRest(deep.rig),
		deep.rig,
		f,
		k.face,
		[Math.sin(ya) * Math.cos(pa), -Math.sin(pa), Math.cos(ya) * Math.cos(pa)],
		styleOf(st.pid).creased,
	);
	return k;
};
