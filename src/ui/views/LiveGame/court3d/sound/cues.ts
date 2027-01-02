import type { BallSeg, Beat, CourtTimeline, Fx } from "../director.ts";
import { BALL_R, COURT_H, COURT_W, RIM_Z, endX } from "../geometry.ts";
import { dribbleContacts, floorSpotOf, footsDown } from "../evaluate.ts";
import { lastT0 } from "../lastOf.ts";
import { floorTouches, OUT_CAP, wallHitAt } from "../floorRoll.ts";
import { spotAt } from "../possession/spotAt.ts";
import { contactCues, letGoCues } from "./contact.ts";
import { nearMic } from "./mics.ts";
import { hash01 } from "./mix.ts";
import { voiceCues } from "./voices.ts";

// WHAT IS HEARD ON THE FLOOR, AND WHEN: every sound the picture makes, read
// off the timeline the game was staged into (see director.ts) - nothing new
// worked out about the game, only when the ball hits the hardwood, the iron
// or the net, when a man's sneakers squeak, and when an official blows his
// whistle or the horn goes. The same for the device playing it (see
// engine.ts) and for a film made of it. Sorted by when.

export type CueKind =
	// The ball on the hardwood: a dribble, or loose.
	| "dribble"
	| "floor"
	// Sneakers on it: a man planting hard.
	| "squeak"
	// A foot put down on the run; both of them, out of the air.
	| "step"
	| "land"
	// Two men into each other; one of them onto the floor (see contact.ts).
	| "body"
	| "fall"
	// Two palms, or one on the wood; a chair of a bench picked up, put down
	// (see bench.ts), or run into.
	| "slap"
	| "chair"
	// The ball into a man's hands.
	| "catch"
	// Down through the net; off the iron, or the glass; slammed through.
	| "swish"
	| "rim"
	| "glass"
	| "dunk"
	// The iron let go of by a man who hung on it (see contact.ts).
	| "spring"
	// Swatted.
	| "block"
	| "whistle"
	// The end of a period; the shot clock run out - and the scorer's horn
	// for a sub going on, or a timeout.
	| "horn"
	| "buzzer"
	// Somebody's voice (see voices.ts): a word shouted, a few of them, a man
	// letting go after a big one, his bench up with it.
	| "shout"
	| "call"
	| "yell"
	| "bench";

export type Cue = {
	t: number;
	kind: CueKind;
	// How hard (0 to 1): how loud, and which take of it.
	hard: number;
	// Where it is (feet: along the floor from one baseline, across it from
	// the far sideline, up off it), for where it is heard from (see
	// engine.ts): no x, from the building's own speakers.
	x?: number;
	y?: number;
	z?: number;
	// A whistle's long blast (a foul) or short one; the scorer's short horn.
	long?: boolean;
	short?: true;
	// One of the little ones - a dribble, a hop of the ball: heard at every
	// speed a viewer picks, not through a stretch run through fast (see
	// score.ts).
	fine?: boolean;
	// Whose sneakers squeaked, or whose voice it is (each at its own pitch:
	// see score.ts soleOf and voiceOf), and for how long his sole slid (s):
	// no longer than that.
	pid?: number;
	lasts?: number;
	// Its top end gone from here up (Hz): off something soft.
	dull?: number;
};

// THE BALL'S OWN SOUNDS - its dribble, its hops, into a man's hands - are
// worked out as the game gets there, only what comes next (see ballIn): when
// each dribble hits the floor goes by the man's own feet, and all of a
// game's at once was every step of it planned from the tip in one frame -
// two seconds and more of a phone's thread at the opening tip, and again
// each time more of the game was staged (Alex's iPhone and Ben's,
// 2026-12-22).
const dribbleCues = (
	tl: CourtTimeline,
	from: number,
	to: number,
	out: Cue[],
) => {
	dribbleContacts(
		tl,
		(pid, t, style) => {
			const tr = tl.tracks.get(pid);
			const p = tr ? spotAt(tr, t) : undefined;
			out.push({
				t,
				kind: "dribble",
				hard: style === "cross" ? 0.45 : 0.55,
				x: p?.x,
				y: p?.y,
				z: 0,
				fine: true,
			});
		},
		from,
		to,
	);
};
// The piece of the ball's timeline to read on from for what is heard from
// `from`: the one before the one it is in then (one ending just then is
// heard then).
const pieceBefore = (tl: CourtTimeline, from: number) =>
	Math.max(0, lastT0(tl.ball, from) - 1);

// THE BALL INTO THE FRONT ROW: out past a line and stopped there - the
// padding under the basket, the boards along the table, the first seats -
// it goes in with a dull thump and the ball's own ring, none of the slap it
// has off hardwood. As hard as it was going (feet a second, at its most).
const PAD_HARD = 45;
const PAD_LEAST = 5;
const PAD_DULL = 900;
const PAD_Z = 2;
const intoFrontRow = (
	t: number,
	fast: number,
	at: { x: number; y: number },
	out: Cue[],
) => {
	if (fast < PAD_LEAST) {
		return;
	}
	const hard = Math.min(1, fast / PAD_HARD);
	const { x, y } = at;
	const it = { t, hard, x, y, z: PAD_Z, fine: true };
	out.push({ ...it, kind: "body" }, { ...it, kind: "floor", dull: PAD_DULL });
};
const pastLine = (p: { x: number; y: number }) =>
	Math.max(-p.x, p.x - COURT_W, -p.y, p.y - COURT_H);

// The loose ball's hops (see evaluate's bounce, and floorRoll for one with
// nobody after it): each time it comes down, as hard as it came down.
const G = 32.2;
const fall = (h: number) => Math.sqrt((2 * Math.max(0.01, h)) / G);
const hardOf = (up: number) => Math.min(1, Math.max(0.1, up / 22));
const bounceCues = (
	tl: CourtTimeline,
	from: number,
	to: number,
	out: Cue[],
) => {
	const ball = tl.ball;
	for (let k = pieceBefore(tl, from); k < ball.length; k++) {
		const s = ball[k]!;
		if (s.t0 >= to) {
			break;
		}
		if (s.kind !== "bounce" || !(s.t1 > s.t0)) {
			continue;
		}
		// (Off the floor by then in somebody's hands: not heard after that.)
		const last = Math.min(s.t1, ball[k + 1]?.t0 ?? s.t1);
		const xAt = (t: number) =>
			s.from.x + (s.to.x - s.from.x) * ((t - s.t0) / (s.t1 - s.t0));
		const yAt = (t: number) =>
			s.from.y + (s.to.y - s.from.y) * ((t - s.t0) / (s.t1 - s.t0));
		if (s.free) {
			for (const { s: sec, up } of floorTouches(s.free)) {
				const t = s.t0 + sec * 1000;
				if (t <= last && t >= from && t < to) {
					out.push({
						t,
						kind: "floor",
						hard: hardOf(up),
						x: xAt(t),
						y: yAt(t),
						z: 0,
						fine: true,
					});
				}
			}
			const wall = wallHitAt(s.free);
			if (wall) {
				const t = s.t0 + wall.s * 1000;
				if (t <= last && t >= from && t < to) {
					intoFrontRow(t, wall.fast, s.to, out);
				}
			}
			continue;
		}
		const drop = Math.max(0, s.from.z - BALL_R);
		const span = Math.max(0.001, ((s.t1 - s.t0) / 1000) * 0.85);
		const dropT = drop > 0.005 ? fall(drop) : 0;
		let hopsT = 0;
		for (let i = 0; i < s.hops; i++) {
			hopsT += 2 * fall(s.h0 * Math.pow(0.42, i));
		}
		const room = span - dropT;
		const low =
			dropT + hopsT <= span || hopsT <= 0
				? 1
				: room > 0.05
					? (room / hopsT) ** 2
					: 1;
		const h0 = s.h0 * low;
		const hops: { d: number; h: number }[] =
			drop > 0.005 ? [{ d: dropT, h: drop }] : [];
		for (let i = 0; i < s.hops; i++) {
			const h = h0 * Math.pow(0.42, i);
			hops.push({ d: 2 * fall(h), h });
		}
		const real = hops.reduce((a, h) => a + h.d, 0);
		const speed = Math.max(1, real / span);
		let at = 0;
		for (const hop of hops) {
			at += hop.d;
			const t = s.t0 + (at * 1000) / speed;
			if (t <= last && t >= from && t < to) {
				out.push({
					t,
					kind: "floor",
					hard: hardOf(Math.sqrt(2 * G * hop.h)),
					x: xAt(t),
					y: yAt(t),
					z: 0,
					fine: true,
				});
			}
		}
	}
};

// THE BALL INTO A MAN'S HANDS: a pass caught, as hard as it came (a lob
// soft, a two-hand chest pass in a smack) - and a bounce pass off the floor
// on its way.
const PASS_HARD = 45;
const catchCues = (tl: CourtTimeline, from: number, to: number, out: Cue[]) => {
	const ball = tl.ball;
	const spot = (end: BallSeg, t: number) => {
		if (end.kind !== "fly") {
			return undefined;
		}
		const e = t === end.t0 ? end.from : end.to;
		if (!("pid" in e)) {
			return e;
		}
		const tr = tl.tracks.get(e.pid);
		return tr ? floorSpotOf(tr, t) : undefined;
	};
	for (let i = pieceBefore(tl, from); i < ball.length; i++) {
		const s = ball[i]!;
		if (s.t0 >= to) {
			break;
		}
		if (s.kind !== "fly" || !(s.t1 > s.t0) || s.t1 < from || s.t1 >= to) {
			continue;
		}
		const next = ball[i + 1];
		if ("pid" in s.to) {
			const pid = s.to.pid;
			const kept =
				(next?.kind === "hold" && next.pid === pid) ||
				(next?.kind === "fly" && "pid" in next.from && next.from.pid === pid);
			if (!kept) {
				continue;
			}
			const a = spot(s, s.t0);
			const b = spot(s, s.t1);
			const v =
				a && b
					? Math.hypot(b.x - a.x, b.y - a.y) / ((s.t1 - s.t0) / 1000)
					: PASS_HARD / 2;
			out.push({
				t: s.t1,
				kind: "catch",
				hard: Math.min(1, Math.max(0.2, v / PASS_HARD)),
				x: b?.x,
				y: b?.y,
				z: 4.5,
				fine: true,
			});
		} else if (pastLine(s.to) >= OUT_CAP - 0.1) {
			const a = spot(s, s.t0);
			if (a) {
				intoFrontRow(
					s.t1,
					(Math.hypot(s.to.x - a.x, s.to.y - a.y) * 1000) / (s.t1 - s.t0),
					s.to,
					out,
				);
			}
		} else if (
			s.to.z <= BALL_R + 0.5 &&
			next?.kind === "fly" &&
			next.t0 === s.t1 &&
			!("pid" in next.from)
		) {
			out.push({
				t: s.t1,
				kind: "floor",
				hard: 0.5,
				x: s.to.x,
				y: s.to.y,
				z: 0,
				fine: true,
			});
		}
	}
};

// Breaks in play the horn ends (the clock run out on a period), not a
// whistle: the line of the play-by-play each comes with.
const HORN_BEATS = new Set(["endOfPeriod", "gameOver"]);

// Whose beat a moment is in.
const beatOf = (beats: Beat[], t: number): Beat | undefined => {
	let lo = 0;
	let hi = beats.length - 1;
	let k = -1;
	while (lo <= hi) {
		const mid = (lo + hi) >> 1;
		if (beats[mid]!.preStart <= t) {
			k = mid;
			lo = mid + 1;
		} else {
			hi = mid - 1;
		}
	}
	return k >= 0 ? beats[k] : undefined;
};

// A foul's whistle is a long hard blast; the rest, a short one.
const LONG_CALLS = new Set<Fx["call"]>([
	"foul",
	"shootingFoul",
	"andOne",
	"offensive",
]);

// AS LONG AS HE BLOWS IT (s): an official's blast for a foul, hard and
// held, about half a second and more; his short one for the rest as long
// as it was blown (its recording's own: see bank.ts). No two alike.
const BLAST_LONG: [number, number] = [0.45, 0.85];
const BLAST_SHORT: [number, number] = [0.6, 0.75];
const blastOf = (t: number, long: boolean): number => {
	const [a, b] = long ? BLAST_LONG : BLAST_SHORT;
	return a + (b - a) * hash01(t, 11);
};

// The last period's horn is the final one: none again this soon after it.
const FINAL_HORN_MS = 5000;

// A slam's net is in its own sound: no swish of its own so soon after.
const DUNK_NET_MS = 250;

// How hard a ball into the iron or the glass is at its loudest (feet a
// second): a shot's usual is about two thirds of it.
const CLANK_HARD = 24;
// A whistle is blown up at an official's mouth; the glass's middle, the
// rim's height.
const WHISTLE_Z = 6;
const GLASS_Z = 11.5;

const fxCues = (tl: CourtTimeline, out: Cue[]) => {
	const beats = tl.beats;
	let lastDunk = -Infinity;
	let hornedBeat: Beat | undefined;
	for (const f of tl.fx) {
		const rx = f.rim !== undefined ? endX(f.rim) : undefined;
		// (At the rim: the middle of the floor's width, up at the iron.)
		const atRim = { x: rx, y: COURT_H / 2, z: RIM_Z };
		switch (f.kind) {
			case "swish":
				if (f.t - lastDunk > DUNK_NET_MS) {
					out.push({
						t: f.t,
						kind: "swish",
						hard: f.big ? 0.8 : 0.6,
						...atRim,
					});
				}
				break;
			case "clank": {
				const hard =
					f.hard === undefined
						? 0.6
						: Math.min(1, Math.max(0.15, f.hard / CLANK_HARD));
				out.push(
					f.glass
						? { t: f.t, kind: "glass", hard, ...atRim, z: GLASS_Z }
						: { t: f.t, kind: "rim", hard, ...atRim },
				);
				break;
			}
			case "dunk":
				lastDunk = f.t;
				out.push({ t: f.t, kind: "dunk", hard: f.big ? 1 : 0.8, ...atRim });
				break;
			case "block":
				out.push({
					t: f.t,
					kind: "block",
					hard: 0.8,
					x: f.at?.x,
					y: f.at?.y,
					z: RIM_Z - 1,
				});
				break;
			case "whistle": {
				if (!f.call || f.call === "noBasket") {
					break;
				}
				// The clock run out on a period: the horn, once - not the
				// official's whistle.
				const beat = beatOf(beats, f.t);
				const prev = beat ? beats[beats.indexOf(beat) - 1] : undefined;
				const periodOver =
					f.call === "stop" &&
					beat &&
					(HORN_BEATS.has(beat.type) ||
						((beat.type === "period" || beat.type === "overtime") &&
							prev?.type !== "endOfPeriod"));
				if (periodOver) {
					if (hornedBeat !== beat) {
						hornedBeat = beat;
						out.push({ t: f.t, kind: "horn", hard: 1 });
					}
					break;
				}
				if (f.call === "clock") {
					out.push({ t: f.t - 250, kind: "buzzer", hard: 1 });
				}
				out.push({
					t: f.t,
					kind: "whistle",
					hard: LONG_CALLS.has(f.call) ? 1 : 0.7,
					x: f.at?.x,
					y: f.at?.y,
					z: WHISTLE_Z,
					long: LONG_CALLS.has(f.call),
					lasts: blastOf(f.t, LONG_CALLS.has(f.call)),
				});
				break;
			}
			default:
				break;
		}
	}
	// THE HORN AS THE CLOCK HITS ZERO: every period's end is its line of the
	// play-by-play (the score bug's END Q1 and FINAL go by the same - see
	// scoreBug.ts), whatever the officials do about it - and the final horn,
	// if the end of the last period's didn't just go.
	const horned = (t: number) =>
		out.some(
			(c) => c.kind === "horn" && !c.short && Math.abs(c.t - t) < FINAL_HORN_MS,
		);
	for (const b of beats) {
		if (HORN_BEATS.has(b.type) && !horned(b.actionStart)) {
			out.push({ t: b.actionStart, kind: "horn", hard: 1 });
		}
	}
	scorersHorn(tl, out);
};

// THE SCORER'S HORN: a short blast for a timeout once it is called, and for
// subs going on at a dead ball - once for all of them going on together.
const TIMEOUT_HORN_MS = 600;
const SUB_HORN_MS = 900;
// (Subs going on this close together are let on with the one horn.)
const SUBS_TOGETHER = 2500;
// None so soon after another horn, or the period's.
const HORN_APART = 3000;
const scorersHorn = (tl: CourtTimeline, out: Cue[]) => {
	const at: number[] = [];
	for (const h of tl.huddles ?? []) {
		at.push(h.called + TIMEOUT_HORN_MS);
	}
	const ons = (tl.checkIns ?? []).map((c) => c.t1).sort((a, b) => a - b);
	let last = -Infinity;
	for (const t of ons) {
		if (t - last > SUBS_TOGETHER) {
			at.push(Math.max(0, t - SUB_HORN_MS));
		}
		last = t;
	}
	at.sort((a, b) => a - b);
	const horns = out.filter((c) => c.kind === "horn").map((c) => c.t);
	let blown = -Infinity;
	for (const t of at) {
		if (
			t - blown < HORN_APART ||
			horns.some((h) => Math.abs(h - t) < HORN_APART) ||
			t >= tl.end
		) {
			continue;
		}
		blown = t;
		out.push({ t, kind: "horn", hard: 0.75, short: true });
	}
};

// SNEAKERS ON THE HARDWOOD: a squeak where a man plants hard - cutting,
// stopping short, changing direction down in his stance - at the moment he
// turns hardest, read off where the picture has him, and for as long as he
// turns that hard: his sole sliding on the wood, squeaking all the while
// (a quick cut a chirp, a hard stop a long squeal). Most plants don't: the
// sole grips. The harder he plants the likelier it slips - and the nearer a
// microphone, the likelier it is heard (see mics.ts): on real broadcasts'
// own floor microphones, 60 to 120 a minute, soft little chirps most of them
// (seven games without their announcers, 12-23), and a scramble only its
// hardest few. Worked out a stretch at a time, as the game gets there (every
// man, every moment, is too much at once).
const SQUEAK_STRETCH = 2000;
// (Where he is, read this often (ms); how fast he goes, over twice it; how
// hard that changes, over four times it.)
const STEP_MS = 25;
// Planted this hard (feet a second, a second) or harder, going at least so
// fast (feet a second) one side of it or the other. Men moving by themselves
// turn and pull up over a step or two: 82 a minute sound at this, over eight
// stretches of four games (at 22, as it was before they did, 37). Runs laid out
// for a man turn their corners sharper, so it takes a harder one to sound.
const PLANT = 15;
const PLANT_SHARP = 32;
const PLANT_PACE = 4;
// One a plant: the same man no sooner again than this (ms).
const PLANT_AGAIN = 300;
// His sole slides while he turns at least this much of a plant's hardest
// (its share of the plant's own peak): a squeak no shorter or longer than
// these (s).
const SQUEAK_SLIDE_FROM = 0.6;
const SQUEAK_SHORTEST = 0.07;
const SQUEAK_LONGEST = 0.35;
// No more than so many in a stretch, the hardest; none on top of another.
const SQUEAKS_MOST = 8;
const SQUEAK_APART = 60;
// How likely a plant's sole slips and is heard, by a microphone: at its
// hardest, and just hard enough.
const SLIP = 1;
const SLIP_LEAST = 0.6;
const squeakStretch = (tl: CourtTimeline, k: number): Cue[] => {
	const t0 = k * SQUEAK_STRETCH;
	const t1 = t0 + SQUEAK_STRETCH;
	const hard = tl.gaits ? PLANT : PLANT_SHARP;
	// (Read from a little before to a little after, for how fast and how
	// hard either side of its edges.)
	const pad = 6 * STEP_MS;
	const n = Math.round((t1 - t0 + 2 * pad) / STEP_MS) + 1;
	const at = (i: number) => t0 - pad + i * STEP_MS;
	const found: {
		t: number;
		a: number;
		x: number;
		y: number;
		pid: number;
		slide: number;
	}[] = [];
	for (const [pid, tr] of tl.tracks) {
		const P: ({ x: number; y: number } | undefined)[] = [];
		for (let i = 0; i < n; i++) {
			P.push(floorSpotOf(tr, at(i)));
		}
		const V: (readonly [number, number] | undefined)[] = P.map((_, i) => {
			const a = P[i - 1];
			const b = P[i + 1];
			return a && b
				? [
						((b.x - a.x) * 1000) / (2 * STEP_MS),
						((b.y - a.y) * 1000) / (2 * STEP_MS),
					]
				: undefined;
		});
		const A = V.map((_, i) => {
			const a = V[i - 2];
			const b = V[i + 2];
			return a && b
				? Math.hypot(b[0] - a[0], b[1] - a[1]) / ((4 * STEP_MS) / 1000)
				: 0;
		});
		const pace = (v: readonly [number, number] | undefined) =>
			v ? Math.hypot(v[0], v[1]) : 0;
		let last = -Infinity;
		for (let i = 3; i < n - 3; i++) {
			const a = A[i]!;
			const t = at(i);
			if (
				a < hard ||
				!(a > A[i - 1]! && a >= A[i + 1]!) ||
				Math.max(pace(V[i - 3]), pace(V[i + 3])) < PLANT_PACE ||
				t - last < PLANT_AGAIN
			) {
				continue;
			}
			last = t;
			if (t >= t0 && t < t1 && t < tl.end) {
				// (How long he turns this hard, either side of the hardest.)
				const from = a * SQUEAK_SLIDE_FROM;
				let j0 = i;
				while (j0 > 0 && A[j0 - 1]! >= from) {
					j0--;
				}
				let j1 = i;
				while (j1 < n - 1 && A[j1 + 1]! >= from) {
					j1++;
				}
				found.push({
					t,
					a,
					x: P[i]!.x,
					y: P[i]!.y,
					pid,
					slide: ((j1 - j0 + 1) * STEP_MS) / 1000,
				});
			}
		}
	}
	found.sort((p, q) => q.a - p.a);
	const slips = (f: (typeof found)[number]) => {
		const over = Math.min(1, (f.a - hard) / hard);
		return (
			hash01(f.t + f.pid, 63) <
			SLIP * (SLIP_LEAST + (1 - SLIP_LEAST) * over) * nearMic(f.x, f.y)
		);
	};
	const out: Cue[] = [];
	for (const f of found) {
		if (out.length >= SQUEAKS_MOST) {
			break;
		}
		if (!slips(f) || out.some((c) => Math.abs(c.t - f.t) < SQUEAK_APART)) {
			continue;
		}
		out.push({
			t: f.t,
			kind: "squeak",
			hard: Math.min(1, 0.1 + (0.9 * (f.a - hard)) / (2 * hard)),
			x: f.x,
			y: f.y,
			z: 0,
			fine: true,
			pid: f.pid,
			lasts: Math.min(SQUEAK_LONGEST, Math.max(SQUEAK_SHORTEST, f.slide)),
		});
	}
	return out.sort((p, q) => p.t - q.t);
};
const squeaksMade = new WeakMap<CourtTimeline, Map<number, Cue[]>>();
// The squeaks from `from` up to `to` (timeline ms), in order - into `out`
// (asked every frame: one list kept, not one made each time).
export const squeaksIn = (
	tl: CourtTimeline,
	from: number,
	to: number,
	out: Cue[] = [],
): Cue[] => {
	let kept = squeaksMade.get(tl);
	if (!kept) {
		kept = new Map();
		squeaksMade.set(tl, kept);
	}
	out.length = 0;
	const k1 = Math.floor((Math.min(to, tl.end) - 1) / SQUEAK_STRETCH);
	for (let k = Math.max(0, Math.floor(from / SQUEAK_STRETCH)); k <= k1; k++) {
		let list = kept.get(k);
		if (!list) {
			list = squeakStretch(tl, k);
			kept.set(k, list);
		}
		for (const c of list) {
			if (c.t >= from && c.t < to) {
				out.push(c);
			}
		}
	}
	return out;
};

// FEET ON THE FLOOR: every one the picture puts down on a run or a jog, as
// it puts it down - as a broadcast hears them, off the microphones along
// the baselines and at the table: the nearer a man goes by one and the
// faster, the likelier it stands out of the rest, and the louder. (Ten men
// put down some thirty a second; a few of them are told apart.)
const STEP_LEAST = 8;
const STEP_MOST = 22;
const STEP_HEARD = 0.6;
export const stepsIn = (
	tl: CourtTimeline,
	from: number,
	to: number,
	out: Cue[] = [],
): Cue[] => {
	out.length = 0;
	footsDown(tl, from, to, STEP_LEAST, (pid, t, at, pace) => {
		const fast = Math.min(1, (pace - STEP_LEAST) / (STEP_MOST - STEP_LEAST));
		const near = nearMic(at.x, at.y);
		const stands = STEP_HEARD * near * (0.25 + 0.75 * fast);
		if (hash01(t + pid, 61) < stands) {
			out.push({
				t,
				kind: "step",
				hard: Math.min(1, fast * (0.6 + 0.6 * hash01(t + pid, 62))),
				x: at.x,
				y: at.y,
				z: 0,
				fine: true,
				pid,
			});
		}
	});
	return out.sort((a, b) => a.t - b.t);
};

// OUT OF THE AIR: a man down from a jump, both feet and all of him - as hard
// as he was high (feet).
const LAND_LEAST = 0.8;
const LAND_MOST = 3.2;
const landings = (tl: CourtTimeline, out: Cue[]) => {
	for (const [pid, tr] of tl.tracks) {
		for (const a of tr.acts) {
			let down = a.jump?.[1];
			let high = a.jump?.[2] ?? 0;
			if (a.zKeys) {
				high = 0;
				for (const [k, [u, z]] of a.zKeys.entries()) {
					high = Math.max(high, z);
					if (z <= 0.05 && k > 0 && a.zKeys[k - 1]![1] > 0.05) {
						down = u;
					}
				}
			}
			if (down === undefined || high < LAND_LEAST) {
				continue;
			}
			const t = a.t0 + (a.t1 - a.t0) * down;
			const at = t < tl.end ? floorSpotOf(tr, t) : undefined;
			if (at) {
				out.push({
					t,
					kind: "land",
					hard: Math.min(1, 0.15 + (0.85 * high) / LAND_MOST),
					x: at.x,
					y: at.y,
					z: 0,
					fine: true,
					pid,
				});
			}
		}
	}
};

// The ball's own from `from` up to `to` (timeline ms), in order - into
// `out` (see squeaksIn).
export const ballIn = (
	tl: CourtTimeline,
	from: number,
	to: number,
	out: Cue[] = [],
): Cue[] => {
	out.length = 0;
	dribbleCues(tl, from, to, out);
	bounceCues(tl, from, to, out);
	catchCues(tl, from, to, out);
	return out.sort((a, b) => a.t - b.t);
};

// The rest - at the rim, the whistles, the horn, the voices: all of the
// game's, in order. (Worked out once a timeline.)
const made = new WeakMap<CourtTimeline, Cue[]>();
export const cuesOf = (tl: CourtTimeline): Cue[] => {
	let cues = made.get(tl);
	if (!cues) {
		cues = [];
		fxCues(tl, cues);
		landings(tl, cues);
		cues.push(...contactCues(tl), ...letGoCues(tl), ...voiceCues(tl));
		cues.sort((a, b) => a.t - b.t);
		made.set(tl, cues);
	}
	return cues;
};

// The first cue at or after t.
export const firstCueAt = (cues: Cue[], t: number): number => {
	let lo = 0;
	let hi = cues.length;
	while (lo < hi) {
		const mid = (lo + hi) >> 1;
		if (cues[mid]!.t < t) {
			lo = mid + 1;
		} else {
			hi = mid;
		}
	}
	return lo;
};
