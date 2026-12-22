import { coachesMeet } from "./crew.ts";
import type { Act, CourtTimeline, Track } from "./director.ts";
import { shownAt, whereIs } from "./evaluate.ts";
import { type Pt, type Pt3, type Side } from "./geometry.ts";
import { cameraFor, type Lens, middleOf } from "./lens.ts";

// AFTER THE HORN, THE WAY IT IS SHOWN ON TV. The game over, the picture goes
// from the high camera down onto the floor and cuts among what is going on
// there: the man who won it and those all over him, one of the beaten side,
// the two coaches, hugs between men of the two teams - and back up to the
// high camera between them. All of it off the game as it is staged (who does
// what after the horn, and where): nobody stands anywhere for a camera, and
// nothing is drawn that was not there already.
export type Cut = {
	t0: number;
	t1: number;
	what: "joy" | "beaten" | "coaches" | "hug";
	// Whom it is on.
	pids: readonly number[];
	cam: Pt3;
	aim: Pt3;
	width: number;
};

// How long the high camera has it first: the last shot down and all of them
// going off at once (ms).
const OPEN_MS = 1300;
// No look shorter or longer than this, and never the high camera for less
// than that between two of them (ms).
const LOOK_LEAST = 1600;
const LOOK_MOST = 3300;
const WIDE_LEAST = 1500;
// The winners have been seen at it by then, up close where the picture goes
// there: when a play that won it is shown again (see playback.ts).
export const JOY_OVER = OPEN_MS + LOOK_MOST;
// A hug: from a little before they meet - the two of them coming together -
// to a little after.
const HUG_LEAD = 800;
const HUG_TAIL = 300;
// How many hugs, at most.
const HUGS = 2;
// The man the picture is on stood no nearer another it is not on than this,
// to be the one looked at (feet).
const ALONE = 3;

// How wide a slice across where they stand is in the picture (feet), how
// high it looks, how far off its camera is and how high up: a long lens from
// the floor. (A man on his own from the waist up - or down in a crouch, all
// of him - two of them, a crowd.)
const FRAMES = {
	one: { width: 8.5, z: 4.55, back: 19, high: 8.6 },
	low: { width: 8.5, z: 2.5, back: 19, high: 6 },
	two: { width: 9.5, z: 4.5, back: 21, high: 9 },
	mob: { width: 17, z: 4.2, back: 30, high: 12 },
};
type Look = {
	t0: number;
	t1: number;
	what: Cut["what"];
	pids: number[];
	// Where they are at t.
	at: (t: number) => Pt;
	// Which way it is best seen from (unit vectors: any of them), if any.
	faces: Pt[];
	frame: Lens;
	// How much it is wanted.
	want: number;
};

const gap = (a: Pt, b: Pt) => Math.hypot(a.x - b.x, a.y - b.y);
const unit = (from: Pt, to: Pt): Pt | undefined => {
	const d = gap(from, to);
	return d > 0.05
		? { x: (to.x - from.x) / d, y: (to.y - from.y) / d }
		: undefined;
};

// Two men this far one from the other seen best: square across the line
// between them, their heads the furthest apart they get.
const acrossFrom = (apart: Pt): Pt[] => {
	const u = unit({ x: 0, y: 0 }, apart) ?? { x: 1, y: 0 };
	return [
		{ x: -u.y, y: u.x },
		{ x: u.y, y: -u.x },
	];
};

// Which way he faces: at what he is looking at, or the way he last went.
const facing = (
	tl: CourtTimeline,
	tr: Track,
	a: Act | undefined,
	t: number,
) => {
	const here = whereIs(tl, tr.pid, t);
	if (a?.look) {
		return unit(here, a.look);
	}
	for (let back = 200; back <= 4000; back += 200) {
		const was = whereIs(tl, tr.pid, t - back);
		if (gap(was, here) > 0.5) {
			return unit(was, here);
		}
	}
	return undefined;
};

// All there is to look at between the horn and the interview.
const looksOf = (
	tl: CourtTimeline,
	horn: number,
	winner: Side,
	end: number,
): Look[] => {
	const looks: Look[] = [];
	const on = [...tl.tracks.values()].filter((tr) => shownAt(tl, tr.pid, horn));
	const after = (tr: Track, anim: Act["anim"]) =>
		tr.acts.find((a) => a.anim === anim && a.t0 >= horn && a.t0 < end);
	const star = tl.interview?.pid;
	const won = on.filter((tr) => tr.team === winner);
	const lost = on.filter((tr) => tr.team !== winner);

	// The winners: all over the one of them, or the man of the game by himself.
	const joys = won
		.map((tr) => ({ tr, a: after(tr, "celebrate") ?? after(tr, "clap") }))
		.filter((j) => j.a !== undefined) as { tr: Track; a: Act }[];
	const lead =
		joys.find((j) => after(j.tr, "flex")) ??
		joys.find((j) => j.tr.pid === star) ??
		joys[0];
	if (lead) {
		const with_ = joys.filter(
			(j) =>
				j.a.anim === "celebrate" &&
				gap(
					whereIs(tl, j.tr.pid, j.a.t0 + 100),
					whereIs(tl, lead.tr.pid, lead.a.t1 - 100),
				) < 6,
		);
		if (with_.length >= 3) {
			const pids = with_.map((j) => j.tr.pid);
			const hero = after(lead.tr, "flex");
			looks.push({
				// (On the hero from the start of it, as they get to him.)
				t0: hero ? hero.t0 : with_.map((j) => j.a.t0).sort((a, b) => a - b)[1]!,
				t1: hero ? lead.a.t1 : Math.min(...with_.map((j) => j.a.t1)),
				what: "joy",
				pids,
				at: () => whereIs(tl, lead.tr.pid, lead.a.t1 - 100),
				faces: [{ x: 0, y: 1 }],
				frame: FRAMES.mob,
				want: 10,
			});
		} else {
			const f = facing(tl, lead.tr, lead.a, lead.a.t0);
			looks.push({
				t0: lead.a.t0,
				t1: Math.max(lead.a.t1, lead.a.t0 + 2400),
				what: "joy",
				pids: [lead.tr.pid],
				at: (t) => whereIs(tl, lead.tr.pid, t),
				faces: f ? [f] : [],
				frame: FRAMES.one,
				want: 9,
			});
		}
	}

	// One of the beaten side, as it sinks in: the one taking it hardest, off
	// on his own.
	const HARD: Act["anim"][] = ["headHands", "crouch", "hips"];
	for (const tr of lost) {
		const a = HARD.map((h) => after(tr, h)).find((x) => x !== undefined);
		if (!a) {
			continue;
		}
		const here = whereIs(tl, tr.pid, a.t0 + 200);
		const alone = !on.some(
			(o) => o !== tr && gap(whereIs(tl, o.pid, a.t0 + 200), here) < ALONE,
		);
		const f = facing(tl, tr, a, a.t0);
		looks.push({
			// (Once the winners have been seen: the play that won it shown again
			// goes in between.)
			t0: Math.max(a.t0 + 300, horn + JOY_OVER),
			t1: a.t1,
			what: "beaten",
			pids: [tr.pid],
			at: (t) => whereIs(tl, tr.pid, t),
			faces: f ? [f] : [],
			frame: a.anim === "crouch" ? FRAMES.low : FRAMES.one,
			want: 5 + (alone ? 1 : 0) + (HARD.length - HARD.indexOf(a.anim)) * 0.3,
		});
	}

	// The hugs, his among them first.
	for (const tr of won) {
		for (const a of tr.acts) {
			if (a.anim !== "dapHug" || a.t0 < horn || a.t1 > end) {
				continue;
			}
			const here = whereIs(tl, tr.pid, a.t0 + 100);
			const mate = lost
				.filter((o) =>
					o.acts.some((b) => b.anim === "dapHug" && Math.abs(b.t0 - a.t0) < 1),
				)
				.map((o) => ({ o, at: whereIs(tl, o.pid, a.t0 + 100) }))
				.sort((x, y) => gap(x.at, here) - gap(y.at, here))[0];
			if (!mate || gap(mate.at, here) > 4) {
				continue;
			}
			looks.push({
				t0: a.t0 - HUG_LEAD,
				t1: a.t1 + HUG_TAIL,
				what: "hug",
				pids: [tr.pid, mate.o.pid],
				at: () => middleOf([here, mate.at]),
				faces: acrossFrom({ x: mate.at.x - here.x, y: mate.at.y - here.y }),
				frame: FRAMES.two,
				want: tr.pid === star ? 7 : 4,
			});
		}
	}
	const coaches = coachesMeet(tl);
	if (coaches) {
		looks.push({
			t0: coaches.met - HUG_LEAD,
			t1: coaches.done + HUG_TAIL,
			what: "coaches",
			pids: [],
			at: () => coaches.at,
			faces: acrossFrom(coaches.apart),
			frame: FRAMES.two,
			want: 6.5,
		});
	}
	return looks;
};

// The cuts of a game over at `horn`, won by `winner`: the most wanted looks
// of them, none on top of another.
export const cutsAfter = (
	tl: CourtTimeline,
	horn: number,
	winner: Side,
): Cut[] => {
	// (Up to the handshake line, a college game; the interview; or, neither,
	// the last look round the building.)
	const end = tl.line?.t0 ?? tl.interview?.t0 ?? tl.shots?.at(-1)?.t0;
	if (end === undefined) {
		return [];
	}
	const on = [...tl.tracks.values()].filter((tr) => shownAt(tl, tr.pid, horn));
	const cuts: Cut[] = [];
	let hugs = 0;
	for (const look of looksOf(tl, horn, winner, end).sort(
		(a, b) => b.want - a.want,
	)) {
		if (look.what === "hug" && hugs >= HUGS) {
			continue;
		}
		if (look.what === "beaten" && cuts.some((c) => c.what === "beaten")) {
			continue;
		}
		// What of it no cut already has: the longest stretch of it.
		let left: [number, number][] = [
			[Math.max(look.t0, horn + OPEN_MS), Math.min(look.t1, end - WIDE_LEAST)],
		];
		for (const c of cuts) {
			left = left.flatMap(([a, b]): [number, number][] =>
				a < c.t1 && b > c.t0
					? [
							[a, c.t0],
							[c.t1, b],
						]
					: [[a, b]],
			);
		}
		const [t0, until] = left.reduce((x, y) =>
			y[1] - y[0] > x[1] - x[0] ? y : x,
		);
		const t1 = Math.min(until, t0 + LOOK_MOST);
		if (t1 - t0 < LOOK_LEAST) {
			continue;
		}
		const at = { ...look, t0, t1 };
		// (All over a man, the near side of them open: from there, or a man
		// of theirs has his back to it - see mob.ts.)
		const best = cameraFor(
			tl,
			{ ...at, care: look.what === "joy" ? 7 : 2.4 },
			on.map((tr) => tr.pid).filter((pid) => !look.pids.includes(pid)),
		);
		if (!best) {
			continue;
		}
		if (look.what === "hug") {
			hugs += 1;
		}
		const aim = look.at((t0 + t1) / 2);
		cuts.push({
			t0,
			t1,
			what: look.what,
			pids: look.pids,
			cam: best.cam,
			aim: { ...aim, z: look.frame.z },
			width: look.frame.width,
		});
	}
	cuts.sort((a, b) => a.t0 - b.t0);
	// (No blink of the high camera between two of them: the first held on.)
	for (const [i, c] of cuts.entries()) {
		const next = cuts[i + 1];
		if (next && next.t0 - c.t1 < WIDE_LEAST) {
			c.t1 = next.t0;
		}
	}
	return cuts;
};
