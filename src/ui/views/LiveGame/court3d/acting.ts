import type { Authored } from "./authored.ts";
import { type PlayerState, samePose } from "./evaluate.ts";
import { blinkShape, talksIn } from "./faceLife.ts";
import { holdOn } from "./embrace.ts";
import type { CourtTimeline } from "./director.ts";
import type { Pt3 } from "./geometry.ts";
import { isEasyLoop, loopPhase } from "./loopTime.ts";
import { ANIMS, type AnimName, type Body, poseAt } from "./poses.ts";
import type { Moment } from "./scene.ts";
import { isFinal } from "./scoreBug.ts";
import { hash01 } from "./stepper.ts";

// HOW PEOPLE ARE WITH EACH OTHER (every scene with no game played in it: a
// draft night, a press conference, the team's day - and the floor once the
// final horn has gone, or over a break: see easedAt).
//
// A scene stages who stands where, and what he does there (see draftStage.ts
// Beat). What a man does with that on his own, nobody stages: he looks at
// somebody for a while, then at somebody else, or off at nothing; at whoever
// is talking, and at whoever has just got up; back at whoever is looking at
// him. His eyes get there first, his head after them - some of the way,
// more of it the further round it is -, a blink on the way. Of those talking
// together one has the floor at a time: he talks in phrases, his brows and
// his head going with the words he leans on, looking off for the next one;
// the rest of them listen, and nod. And a smile comes and goes, and is
// caught.
//
// All of it laid over the scene as staged (his place, what he does, a look
// he is given - his own looks are round that one), for whoever is stood or
// sat at his ease; nobody else is touched.

// What his face and his head have of it (see faceLife.ts faceFrame):
export type Acting = {
	// What his eyes are on (none: his own business, back at play - see
	// faceLife.ts eyesOn).
	on?: Pt3;
	// His head, besides after his eyes: tipped up, and over to his left
	// (degrees).
	up: number;
	roll: number;
	// His own smile, how much of it there is now; and a smile caught.
	grin: number;
	smile: number;
	brow: number;
	frown: number;
	// His lids down (a blink with his eyes going somewhere; asleep).
	lid: number;
	// How much of a voice he has (0 while another of them talks, between two
	// phrases).
	voice: number;
	// Where his eyes were as he was last drawn, and how far up his face looks
	// as his pose has it (degrees: down under 0 - sat over his knees; see
	// faceLife.ts).
	eyes?: Pt3;
	face?: number;
};

// ---- who is at his ease ----------------------------------------------------

// Loops with a beat of their own (see loopTime.ts) he is at his ease in all
// the same.
const AT_EASE =
	/^(clap|tableClap|ready|cheer|celebrate|dance|sit|up|shakeOut|shortsTug|soleWipe|waitFive|mic|crouch|coach)/;
// Not, though he goes from one of its frames to the next in his own time:
// on the ball, at work, hurt, his eye at a camera.
const AT_WORK =
	/^(hold|tip|wipe|hurt|kneelShoot$|shootStand$|benchHurt|sitFloor)/;
// (Stood for a picture, what he holds up held still: looking at the lens.)
const POSED = /^(holdJersey|jersey|execBall|capOn|shakeHeld|shakeOff)/;
const ASLEEP = new Set<AnimName>(["planeSleep"]);

type Way = {
	kind: "ease" | "posed" | "asleep" | "walk" | "act" | "none";
	// Looking down at what is in his hands (his phone, his cards).
	hands: boolean;
	talks: boolean;
	// Something in front of him he shows those he talks to: so far out from
	// him, up off the floor (ft) - and what he does looking up from it.
	shows?: { out: number; up: number; tells: AnimName };
	// Sat down; the smile his pose has.
	sat: boolean;
	grin: number;
	// His hands free to go with his shoulders (see evaluate.ts lookTwist).
	free: boolean;
};
// (The coach's board on his knee: see poses.ts coachBoard.)
const SHOWS: Partial<Record<AnimName, NonNullable<Way["shows"]>>> = {
	coachBoard: { out: 1.7, up: 2, tells: "coachTell" },
};
// (On the bench, a way of sitting or standing; not something he does there,
// his drink or his towel up at his face.)
const ON_BENCH = /^bench/;
const ways = new Map<AnimName, Way>();
const wayOf = (anim: AnimName): Way => {
	let w = ways.get(anim);
	if (!w) {
		const p = poseAt(anim, 0.3);
		const loop = ANIMS[anim].kind === "loop";
		w = {
			kind: ASLEEP.has(anim)
				? "asleep"
				: POSED.test(anim)
					? "posed"
					: AT_WORK.test(anim)
						? "none"
						: anim === "walk"
							? "walk"
							: AT_EASE.test(anim) ||
								  isEasyLoop(anim) ||
								  (loop && ON_BENCH.test(anim))
								? "ease"
								: loop
									? "none"
									: "act",
			hands: !!p.inHands,
			talks: talksIn(anim),
			...(SHOWS[anim] && { shows: SHOWS[anim] }),
			sat: SAT.test(anim),
			grin: p.grin ?? 0,
			free: !POSED.test(anim) && !p.inHands && !HANDS_ON.test(anim),
		};
		ways.set(anim, w);
	}
	return w;
};
// (His hands on something: down on his knees, clasped.)
const HANDS_ON = /^(exec|crouch|coach)/;
const SAT = /^(sit|bench(?!Up)|plane|table|chair(?!Up))/;

// ---- what he looks at ------------------------------------------------------

// How drawn he is to each: a man so near (feet), one talking to the rest,
// one who has just started on something, straight ahead - where the scene
// has him look -, off at nothing.
const DRAW = {
	// (A man near him, while somebody is talking to them all: so much of it.)
	hearing: 0.5,
	near: [
		[7, 0.5],
		[14, 0.2],
		[30, 0.05],
	],
	voice: 3.2,
	// (A ball about: men shooting around.)
	ball: 2.4,
	news: 2.2,
	back: 1.8,
	again: 0.5,
	ahead: 1,
	given: 2.2,
	front: 0.7,
	// What is in his hands: his phone, his cards.
	hands: 2.2,
	posed: 9,
	away: 0.28,
	thinking: 0.65,
} as const;
// (So far round from the way he sits or stands, degrees, at the most: less
// and less from the first on - and the man right beside him, sat in a row
// with him, further.)
const ROUND = [40, 88] as const;
const BESIDE = [75, 112] as const;
const BESIDE_FT = 8;
const roundTo = (d: number) => (d < BESIDE_FT ? BESIDE : ROUND);
// How long he looks (ms: at the least, the most).
const LONG = {
	voice: [2200, 6000],
	// (Somebody he talks to.)
	told: [1700, 4600],
	man: [900, 2600],
	ball: [1200, 4200],
	ahead: [1500, 4500],
	front: [900, 2600],
	away: [500, 1400],
	hands: [2600, 7500],
	// (What he is showing them, before he looks up at one of them again.)
	shown: [900, 2300],
	posed: [2500, 7000],
} as const;
// Somebody showing them something: his eyes on that so much of the time -
// the man who shows it looking at it himself, or up at them -, so long at
// a time (ms).
const SHOWN = { down: 0.6, up: 0.15, ms: 1300 } as const;
// How soon he looks round at a new voice, at news (ms).
const SOON = [160, 750] as const;
const NEWS_MS = 1300;
// (Not at a ball out of the building, put away.)
const BALL_FT = 60;
// (Straight ahead: so far off, ft - and up or down most of the way his face
// looks: a man sat over his knees looks at the floor, not up from under his
// brows.)
const FAR = 14;
const BOWED = 0.8;

// HIS HEAD AFTER HIS EYES, across: this much of the way there, more of it
// the further it is (degrees); as far round as his shoulders stay where they
// are (with his hands free, a little further); there over so long (a spring
// just short of ringing, per second).
const HEAD = { near: 0.45, far: 0.85, from: 6, over: 24 } as const;
const HEAD_MOST = 34;
const HEAD_FREE = 66;
const HEAD_RATE = 7.5;
// (Its tilt gone, back at play, over so long: ms.)
const LET_GO_MS = 160;

// ---- voices ----------------------------------------------------------------

// Those talking within so far of each other (ft) - or across a room, facing
// each other: a question, an answer - take turns, each this long (ms),
// before another of them has it.
const TALK_FT = 11;
const ACROSS_FT = 45;
const FACING = 50;
const TURN_MS = 5200;
// A phrase, and the breath before the next one (ms).
const PHRASE_MS = 2700;
// Listening till it is his turn: his hands down as somebody listening has
// them, in and out of it over so long (ms).
const LISTENS: Partial<Record<AnimName, AnimName>> = {
	sitTalk: "sitListen",
	talk: "easy",
};
const HUSH_MS = 550;
const PAUSE = [0.12, 0.34] as const;
const smooth = (u: number) => {
	const v = u <= 0 ? 0 : u >= 1 ? 1 : u;
	return v * v * (3 - 2 * v);
};
// How far into a phrase he is, how loud (0 between two) - and the words he
// leans on (0 to 1, up and down).
const phraseAt = (pid: number, t: number) => {
	const f = t / PHRASE_MS + hash01(pid, 301) * 16;
	const k = Math.floor(f);
	const u = f - k;
	const rest = PAUSE[0] + (PAUSE[1] - PAUSE[0]) * hash01(pid, k * 3 + 302);
	const v = u / (1 - rest);
	const loud = v >= 1 ? 0 : smooth(v / 0.05) * smooth((1 - v) / 0.08);
	let lean = 0;
	const n = 2 + Math.floor(hash01(pid, k * 3 + 303) * 2);
	for (let i = 0; i < n; i++) {
		const at = (i + 0.25 + 0.5 * hash01(pid, k * 7 + i * 13 + 304)) / n;
		lean = Math.max(lean, 1 - Math.abs(v - at) / 0.085);
	}
	return { loud, lean: loud * smooth(lean) };
};

// ---- one of them -----------------------------------------------------------

type Kind = "man" | "voice" | "ball" | "ahead" | "front" | "away" | "hands";
type Actor = {
	pid: number;
	n: number;
	t: number;
	// Looking at what, since when, till when; who (a man), or which way from
	// straight ahead (degrees: across, up).
	kind: Kind;
	from: number;
	until: number;
	who: number | undefined;
	on: Pt3;
	across: number;
	above: number;
	// The voice he last took in.
	heard: number | undefined;
	// His head round from where the scene has it, how fast (degrees, a
	// second), his head tipped over.
	off: number;
	speed: number;
	roll: number;
	// Nodding from when, how much; a blink, his brows up a moment.
	nod: number;
	nods: number;
	blink: number;
	brow: number;
	smile: number;
	// What he is doing, since when; this frame's.
	anim: AnimName;
	since: number;
	way: Way;
	st: PlayerState;
	// Having the floor.
	voice: number;
	lean: number;
	hush: number;
	act: Acting;
	seen: number;
};

const wrap180 = (a: number) => {
	const d = (((a + 180) % 360) + 360) % 360;
	return d - 180;
};
const DEG = Math.PI / 180;
const between = (r: readonly [number, number], u: number) =>
	r[0] + (r[1] - r[0]) * u;
// Slowly this way and that, never the same twice (-1 to 1).
const drift = (pid: number, k: number, t: number) =>
	0.6 * Math.sin(t / (1300 + 700 * hash01(pid, k)) + pid * 1.7 + k) +
	0.4 * Math.sin(t / (3100 + 900 * hash01(pid, k + 1)) + pid * 0.9 + k * 2);

// (Not drawn yet: about how high they are, ft.)
const EYES_UP = 6.1;
const EYES_SAT = 4.1;
// (Into `out`: everybody's, every frame, nothing thrown away - a phone's
// frames wait while what is thrown away is swept up.)
const eyesOf = (a: Actor, out: Pt3): Pt3 => {
	const { st } = a;
	const e = a.act.eyes;
	const drawn = !!e && Math.hypot(e.x - st.x, e.y - st.y) < 3;
	out.x = drawn ? e.x : st.x;
	out.y = drawn ? e.y : st.y;
	out.z = drawn ? e.z : st.z + (a.way.sat ? EYES_SAT : EYES_UP);
	return out;
};
const mine: Pt3 = { x: 0, y: 0, z: 0 };
const theirs: Pt3 = { x: 0, y: 0, z: 0 };
// Which way another is from him, from the way his body faces (degrees), and
// how far (ft).
const toward = (a: Actor, x: number, y: number): number =>
	wrap180(Math.atan2(y - a.st.y, x - a.st.x) / DEG - a.st.yaw / DEG);
const away = (a: Actor, x: number, y: number): number =>
	Math.hypot(x - a.st.x, y - a.st.y);
const byPid = (
	here: readonly Actor[],
	pid: number | undefined,
): Actor | undefined => {
	if (pid !== undefined) {
		for (const o of here) {
			if (o.pid === pid) {
				return o;
			}
		}
	}
	return undefined;
};

// How much his head goes this way and that on its own: stood for a picture,
// hugging somebody, less.
const calmOf = (way: Way) => (way.kind === "ease" ? 1 : 0.35);
// Talking to each other.
const together = (a: Actor, b: Actor) => {
	const d = away(a, b.st.x, b.st.y);
	return (
		d < TALK_FT ||
		(d < ACROSS_FT &&
			Math.abs(toward(a, b.st.x, b.st.y) - (a.st.look ?? 0)) < FACING &&
			Math.abs(toward(b, a.st.x, a.st.y) - (b.st.look ?? 0)) < FACING)
	);
};
const NOD_MS = 460;
const NOD_DEG = 5.5;

export type Actors = {
	// Everybody there at t, as the scene has them - and as they are.
	// (`ball`: one they have out, if there is one. `eased`: false, back at
	// play: each as he is staged, his head back round to there first.)
	act: (
		t: number,
		all: readonly PlayerState[],
		ball?: Pt3,
		eased?: boolean,
	) => PlayerState[];
	// Whether anybody is in it still (see act).
	any: () => boolean;
	// A scene at t (see authored.ts): its men, and those of its cast.
	scene: (
		a: Pick<Authored, "moment" | "castAt">,
		t: number,
		bodyFor: (pid: number) => Body,
	) => { moment: Moment; cast: PlayerState[] };
};
export const makeActors = (): Actors => {
	const actors = new Map<number, Actor>();
	let frame = 0;
	// (This frame's: everybody there, how long since the last of each.)
	const here: Actor[] = [];
	const dts: number[] = [];
	const next = (a: Actor) => hash01(a.pid, 1000 + a.n++);

	// Whom he looks at next.
	const pick = (a: Actor, here: readonly Actor[], t: number, ball?: Pt3) => {
		const { st, way } = a;
		const given = st.look ?? 0;
		const talking = a.voice > 0;
		let best: Actor | undefined;
		let bestKind: Kind = "ahead";
		let sum = 0;
		const roll: [number, Kind, Actor | undefined][] = [];
		const add = (w: number, kind: Kind, who?: Actor) => {
			if (w > 0) {
				sum += w;
				roll.push([w, kind, who]);
			}
		};
		if (way.hands || way.shows) {
			add(
				DRAW.hands * (way.shows && a.kind === "hands" ? DRAW.again : 1),
				"hands",
			);
		}
		const few = way.kind === "posed" ? 0.05 : way.kind === "walk" ? 0.4 : 1;
		for (const o of here) {
			if (o === a) {
				continue;
			}
			const d = away(a, o.st.x, o.st.y);
			if (d > 60 || d < 0.6) {
				continue;
			}
			const rel = toward(a, o.st.x, o.st.y);
			const far = Math.min(Math.abs(rel), Math.abs(rel - given));
			const voice = o.voice > 0 && !talking;
			// (The man beside him only to talk to.)
			const round = voice || talking ? roundTo(d) : ROUND;
			if (far > round[1]) {
				continue;
			}
			let w: number = DRAW.near.find(([ft]) => d < ft)?.[1] ?? 0;
			if (voice) {
				// (Some hang on his every word, some hardly.)
				w =
					DRAW.voice *
					(0.45 + 0.75 * hash01(a.pid, 81)) *
					(d < TALK_FT ? 1 : d < 30 ? 0.6 : 0.3);
			} else if (talking && d < 14) {
				w *= 4;
			} else if (a.heard !== undefined) {
				w *= DRAW.hearing;
			}
			if (o.since > 0 && t - o.since < NEWS_MS && d < 40 && !o.way.hands) {
				w += DRAW.news;
			}
			if (o.kind === "man" && o.who === a.pid) {
				w *= DRAW.back;
			}
			if (o.pid === a.who && !voice) {
				w *= DRAW.again;
			}
			w *= few * (1 - 0.9 * smooth((far - round[0]) / (round[1] - round[0])));
			add(w, voice ? "voice" : "man", o);
		}
		if (ball) {
			if (
				Math.abs(toward(a, ball.x, ball.y)) < ROUND[1] &&
				away(a, ball.x, ball.y) < BALL_FT
			) {
				add(few * DRAW.ball, "ball");
			}
		}
		add(
			way.kind === "posed"
				? DRAW.posed
				: Math.abs(given) > 8 || way.kind === "walk"
					? DRAW.given
					: DRAW.ahead,
			"ahead",
		);
		// (Given a look off to one side: out in front of him now and then all
		// the same.)
		if (Math.abs(given) > 15 && way.kind === "ease") {
			add(DRAW.front, "front");
		}
		add(few * (talking ? DRAW.thinking : DRAW.away), "away");
		let u = next(a) * sum;
		for (const [w, kind, who] of roll) {
			u -= w;
			if (u <= 0) {
				best = who;
				bestKind = kind;
				break;
			}
		}
		const long =
			bestKind === "ahead" && way.kind === "posed"
				? LONG.posed
				: talking && bestKind === "man"
					? LONG.told
					: bestKind === "hands" && way.shows
						? LONG.shown
						: LONG[bestKind];
		a.kind = bestKind;
		a.who = best?.pid;
		a.from = t;
		a.until = t + between(long, next(a) ** 1.4);
		if (bestKind === "ahead") {
			const wide = way.kind === "posed" ? 5 : 11;
			a.across = (next(a) * 2 - 1) * wide;
			a.above = way.kind === "posed" ? 0 : -5 + 7 * next(a);
		} else if (bestKind === "front") {
			a.across = -given + (next(a) * 2 - 1) * 12;
			a.above = -9 + 10 * next(a);
		} else if (bestKind === "away") {
			const side = next(a) < 0.5 ? -1 : 1;
			a.across = side * (14 + 18 * next(a));
			// (Up for a word; down otherwise.)
			a.above = talking && next(a) < 0.45 ? 4 + 7 * next(a) : -4 - 15 * next(a);
		} else {
			// (Their eyes met: his brows up a moment.)
			if (best && best.kind === "man" && best.who === a.pid && next(a) < 0.45) {
				a.brow = t;
			}
			a.across = 0;
			a.above = 0;
		}
	};

	// His head on its way round to `want` from where the scene has it: as a
	// spring that never rings goes in dt, whatever the frames.
	const headTo = (a: Actor, want: number, dt: number) => {
		if (dt < 0) {
			a.off = want;
			a.speed = 0;
			a.roll = 0;
			return;
		}
		const s = dt / 1000;
		const x = a.off - want;
		const c = a.speed + HEAD_RATE * x;
		const e = Math.exp(-HEAD_RATE * s);
		a.off = want + (x + c * s) * e;
		a.speed = (a.speed - HEAD_RATE * c * s) * e;
		// (No further than a neck goes, the scene turning him itself.)
		const given = a.st.look ?? 0;
		const most = Math.max(HEAD_FREE, Math.abs(given));
		a.off = Math.max(-most, Math.min(most, given + a.off)) - given;
	};

	// Done looking about him, his eyes his own again: his head back round to
	// where the scene has it, and off its tilt, the smile off his face.
	// Whether there is any of it left.
	const letGo = (a: Actor, dt: number): boolean => {
		headTo(a, 0, dt);
		const { act } = a;
		const k = dt < 0 ? 0 : Math.exp(-dt / LET_GO_MS);
		act.on = undefined;
		act.up *= k;
		act.roll *= k;
		act.smile *= k;
		act.brow *= k;
		act.frown *= k;
		act.lid *= k;
		act.grin = 1;
		act.voice = 1;
		a.smile = act.smile;
		a.roll = act.roll;
		return (
			Math.max(Math.abs(a.off), Math.abs(act.up), Math.abs(act.roll)) > 0.5
		);
	};

	const step = (
		a: Actor,
		here: readonly Actor[],
		t: number,
		dt: number,
		ball?: Pt3,
	) => {
		const { st, way, act } = a;
		const given = st.look ?? 0;
		if (way.kind === "asleep") {
			headTo(a, 0, dt);
			act.lid = dt < 0 ? 1 : Math.min(1, act.lid + dt / 500);
			act.up = -2 + drift(a.pid, 501, t / 3);
			act.roll = 2.5 * drift(a.pid, 505, t / 3);
			act.grin = 0;
			act.smile = act.brow = act.frown = act.voice = 0;
			eyesOf(a, a.on);
			a.on.x += Math.cos(st.yaw) * FAR;
			a.on.y += Math.sin(st.yaw) * FAR;
			a.on.z -= 4;
			act.on = a.on;
			return;
		}
		// Somebody new talking, somebody up to something: round to him soon.
		let heard: number | undefined;
		if (a.voice <= 0) {
			let near = 30;
			for (const o of here) {
				if (o !== a && o.voice > 0) {
					const d = away(a, o.st.x, o.st.y);
					if (d < near && Math.abs(toward(a, o.st.x, o.st.y)) < roundTo(d)[1]) {
						near = d;
						heard = o.pid;
					}
				}
			}
		}
		if (heard !== a.heard) {
			a.heard = heard;
			if (heard !== undefined && !(a.kind === "voice" && a.who === heard)) {
				a.until = Math.min(a.until, t + between(SOON, next(a)));
			}
		}
		const { on } = a;
		act.on = on;
		const before = dt < 0 ? 0 : toward(a, on.x, on.y);
		let who = byPid(here, a.who);
		if (t >= a.until || (a.who !== undefined && !who)) {
			pick(a, here, t, ball);
			who = byPid(here, a.who);
		}

		// What his eyes are on.
		const me = eyesOf(a, mine);
		const shown =
			who?.way.shows &&
			hash01(a.pid, Math.floor((t - a.from) / SHOWN.ms) + 4000) <
				(who.kind === "hands" ? SHOWN.down : SHOWN.up)
				? who
				: a.kind === "hands" && way.shows
					? a
					: undefined;
		if (shown) {
			const { out, up } = shown.way.shows!;
			on.x = shown.st.x + Math.cos(shown.st.yaw) * out;
			on.y = shown.st.y + Math.sin(shown.st.yaw) * out;
			on.z = shown.st.z + up;
		} else if (who) {
			// (From one of his eyes to the other, his mouth.)
			const e = eyesOf(who, theirs);
			const k = Math.floor((t - a.from) / (450 + 500 * hash01(a.pid, 21)));
			const s = (hash01(a.pid, k + 2000) - 0.5) * 0.22;
			on.x = e.x - Math.sin(who.st.yaw) * s;
			on.y = e.y + Math.cos(who.st.yaw) * s;
			on.z = e.z - (hash01(a.pid, k + 3000) < 0.25 ? 0.2 : 0);
		} else if (a.kind === "ball" && ball) {
			on.x = ball.x;
			on.y = ball.y;
			on.z = ball.z;
		} else if (a.kind === "hands") {
			const k = Math.floor(t / 700);
			const s = (hash01(a.pid, k + 2000) - 0.5) * 0.12;
			on.x = me.x + Math.cos(st.yaw) * 1.1 - Math.sin(st.yaw) * s;
			on.y = me.y + Math.sin(st.yaw) * 1.1 + Math.cos(st.yaw) * s;
			on.z = me.z - 1.25;
		} else {
			const w = st.yaw + (given + a.across) * DEG;
			on.x = me.x + Math.cos(w) * FAR;
			on.y = me.y + Math.sin(w) * FAR;
			on.z = me.z + Math.tan((a.above + BOWED * (act.face ?? 0)) * DEG) * FAR;
		}

		// His head after them.
		const at = toward(a, on.x, on.y);
		const rel = wrap180(at - given);
		const far = Math.abs(rel);
		let want = 0;
		if ((a.kind !== "hands" || way.shows) && way.kind !== "act") {
			const share =
				HEAD.near +
				(HEAD.far - HEAD.near) * smooth((far - HEAD.from) / HEAD.over);
			want = rel * share * (a.kind === "away" ? 0.65 : 1);
			const most = Math.max(way.free ? HEAD_FREE : HEAD_MOST, Math.abs(given));
			want = Math.max(-most, Math.min(most, given + want)) - given;
		}
		headTo(a, want, dt);
		// (His eyes off somewhere else: most often a blink on the way.)
		if (dt >= 0 && a.from === t) {
			if (Math.abs(wrap180(at - before)) > 16 && next(a) < 0.65) {
				a.blink = t;
			}
		}

		// Listening: his head over a little, a nod now and then - as whoever
		// has the floor stops for breath, as like as not.
		const listening = a.kind === "voice";
		const posed = way.kind === "posed";
		if (listening && who && t > a.nod + 2200) {
			const cue = who.voice < 0.15 ? 0.0024 : 0.0005;
			if (next(a) < cue * Math.min(100, Math.max(0, dt))) {
				a.nod = t;
				a.nods = 1 + Math.floor(next(a) * 3);
			}
		}
		let nod = 0;
		const into = (t - a.nod) / NOD_MS;
		if (into >= 0 && into < a.nods) {
			nod =
				-NOD_DEG *
				Math.sin(Math.PI * (into % 1)) ** 2 *
				(1 - 0.28 * Math.floor(into));
		}
		const tip =
			(listening ? 3.4 * (hash01(a.pid, 77) < 0.5 ? -1 : 1) : 0) *
			(posed ? 0 : 1);
		a.roll +=
			(tip - a.roll) * (dt < 0 ? 1 : 1 - Math.exp(-Math.max(0, dt) / 700));
		const calm = calmOf(way);
		act.up = nod - 3 * a.lean + 0.7 * calm * drift(a.pid, 511, t);
		act.roll = a.roll + 1.3 * calm * drift(a.pid, 515, t);

		// His face.
		const flash = (t - a.brow) / 420;
		act.voice = a.voice;
		act.brow = Math.max(
			0.5 * a.lean,
			flash >= 0 && flash < 1 ? 0.45 * Math.sin(Math.PI * flash) : 0,
			listening ? 0.12 * (1 + drift(a.pid, 521, t)) : 0,
		);
		act.frown =
			a.kind === "hands" || listening
				? Math.max(0, 0.16 * drift(a.pid, 525, t / 2))
				: 0;
		act.grin = posed
			? 0.93 + 0.07 * drift(a.pid, 531, t)
			: Math.max(0.2, 0.68 + 0.32 * drift(a.pid, 531, t / 1.6));
		// (A smile caught: from somebody he looks at who has one.)
		const his = who ? Math.max(who.way.grin * who.act.grin, who.act.smile) : 0;
		const caught = his > 0.3 ? 0.4 * his : 0;
		a.smile +=
			(caught - a.smile) *
			(dt < 0
				? 1
				: 1 - Math.exp(-Math.max(0, dt) / (caught > a.smile ? 450 : 1400)));
		act.smile = a.smile;
		act.lid = blinkShape(t - a.blink);
	};

	const act = (
		t: number,
		all: readonly PlayerState[],
		ball?: Pt3,
		eased = true,
	): PlayerState[] => {
		if (!eased && actors.size === 0) {
			return [...all];
		}
		frame++;
		here.length = dts.length = 0;
		for (const st of all) {
			const way = wayOf(st.anim);
			let a = actors.get(st.pid);
			let dt = -1;
			if (a) {
				dt = t - a.t;
				// (Round to the start again - a scene that goes round -, or on a
				// long way: his looks from here.)
				const gone = Math.hypot(st.x - a.st.x, st.y - a.st.y) > 4;
				if (dt < 0 || dt > 1000 || gone) {
					const by = dt;
					a.from += by;
					a.until = Math.min(a.until + by, t + LONG.hands[1]);
					a.nod = a.blink = a.brow = t - 1e6;
					a.since = 0;
					dt = by < 0 && !gone ? 0 : -1;
				}
				if (a.anim !== st.anim) {
					// (Another way of standing there is no news: getting up,
					// clapping, a hug is.)
					const old = a.way;
					a.since =
						way.kind === "act" || (way.sat !== old.sat && !way.sat) ? t : 0;
					a.anim = st.anim;
					if (old.kind !== way.kind || old.hands !== way.hands) {
						a.until = Math.min(a.until, t + between(SOON, next(a)));
					}
				}
			} else {
				a = {
					pid: st.pid,
					n: 0,
					t,
					kind: "ahead",
					from: t,
					// (As the scene has him to begin with: each off it in his own
					// time, not all of them as one.)
					until: t + 2200 * hash01(st.pid, 91),
					who: undefined,
					on: { x: st.x, y: st.y, z: st.z },
					across: 0,
					above: 0,
					heard: undefined,
					off: 0,
					speed: 0,
					roll: 0,
					nod: t - 1e6,
					nods: 0,
					blink: t - 1e6,
					brow: t - 1e6,
					smile: 0,
					anim: st.anim,
					since: 0,
					way,
					st,
					voice: 0,
					lean: 0,
					hush: 0,
					act: {
						up: 0,
						roll: 0,
						grin: 1,
						smile: 0,
						brow: 0,
						frown: 0,
						lid: 0,
						voice: 0,
					},
					seen: frame,
				};
				actors.set(st.pid, a);
			}
			a.t = t;
			a.way = way;
			a.st = st;
			a.seen = frame;
			here.push(a);
			dts.push(dt);
		}
		if (actors.size > here.length) {
			for (const [pid, a] of actors) {
				if (a.seen !== frame) {
					actors.delete(pid);
				}
			}
		}
		// Who of those talking has the floor.
		const turn = Math.floor(t / TURN_MS);
		for (const a of here) {
			a.voice = a.lean = 0;
			if (!a.way.talks) {
				continue;
			}
			const his = hash01(a.pid, turn + 401);
			let has = true;
			for (const o of here) {
				if (
					o !== a &&
					o.way.talks &&
					hash01(o.pid, turn + 401) >= his &&
					together(a, o)
				) {
					has = false;
					break;
				}
			}
			if (has) {
				const { loud, lean } = phraseAt(a.pid, t);
				// (Never quite 0 with the floor his: he is only getting his
				// breath, and they look at him still.)
				a.voice = Math.max(0.02, loud);
				a.lean = lean;
			}
		}
		return here.map((a, i) => {
			// (At work on something: his eyes his own - see faceLife.ts
			// eyesOn -, his head back round from what he looked at.)
			if (!eased || a.way.kind === "none") {
				if (!letGo(a, dts[i]!)) {
					// (Back at play, that is him done with.)
					if (!eased) {
						actors.delete(a.pid);
					}
					return a.st;
				}
				const st: PlayerState = { ...a.st, act: a.act };
				st.look = (a.st.look ?? 0) + a.off;
				samePose(a.st, st);
				return st;
			}
			const dt = dts[i]!;
			step(a, here, t, dt, ball);
			// (Up from what he shows them, telling one of them; or listening.)
			const { shows } = a.way;
			const quiet = (shows ? a.kind !== "hands" : a.way.talks && a.voice === 0)
				? 1
				: 0;
			a.hush =
				dt < 0
					? quiet
					: quiet > a.hush
						? Math.min(1, a.hush + dt / HUSH_MS)
						: Math.max(0, a.hush - dt / HUSH_MS);
			const st: PlayerState = { ...a.st, act: a.act };
			// (Never quite still - only at his ease: on his way somewhere
			// nobody sees it, and his shoulders, turned with his head, would
			// have all of him worked out again.)
			st.look =
				(a.st.look ?? 0) +
				a.off +
				(a.way.kind === "ease" ? 0.6 * drift(a.pid, 541, t) : 0);
			const rest = shows?.tells ?? LISTENS[a.st.anim];
			if (rest && a.hush > 0 && !a.st.from) {
				const phase = loopPhase(rest, t, a.pid * 0.37);
				if (a.hush >= 1) {
					// (All of him listening: nothing left to ease from.)
					st.anim = rest;
					st.phase = phase;
				} else {
					st.from = { anim: rest, phase, w: smooth(a.hush) };
				}
				return st;
			}
			samePose(a.st, st);
			return st;
		});
	};
	return {
		act,
		any: () => actors.size > 0,
		scene: (a, t, bodyFor) => {
			const moment = a.moment(t, bodyFor);
			const cast = a.castAt?.(moment.t) ?? [];
			const n = moment.players.length;
			const all = holdOn(
				act(moment.t, [...moment.players, ...cast], moment.ball),
				bodyFor,
			);
			return {
				moment: { ...moment, players: all.slice(0, n) },
				cast: all.slice(n),
			};
		},
	};
};

// WHETHER THEY ARE AT THEIR EASE WITH EACH OTHER on the floor at t, nobody
// playing: the final horn gone, or a break on - from the whistle, off to
// the huddles, till they are up out of them.
const WHISTLE_MS = 250;
// (Up off their chairs so long before those are cleared away, ms.)
const UP_MS = 700;
export const easedAt = (
	tl: Pick<CourtTimeline, "beats" | "huddles">,
	t: number,
): boolean =>
	(tl.huddles ?? []).some(
		(h) => t >= h.called + WHISTLE_MS && t < h.t1 - UP_MS,
	) || isFinal(tl, t);
