import { coachesMeet } from "./crew.ts";
import type { Act, CourtTimeline, Track } from "./director.ts";
import { BLOWS, JOYS } from "./gameEnd.ts";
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
const LOOK_LATER = 600;
// (But the whole of a side all over the man who won it, the bench coming in
// on it as well: that long.)
const MOB_MOST = 5600;
const WIDE_LEAST = 1500;
// The winners have been seen at it by then, up close where the picture goes
// there: when a play that won it is shown again (see playback.ts).
export const joyOver = (tl: CourtTimeline): number =>
	OPEN_MS +
	(tl.fx.some(
		(f) =>
			f.kind === "cheer" &&
			f.at !== undefined &&
			f.t >= (tl.beats.at(-1)?.actionStart ?? Infinity) - 1,
	)
		? MOB_MOST
		: LOOK_MOST);
// A hug: from a little before they meet - the two of them coming together -
// to a little after.
const HUG_LEAD = 800;
const HUG_TAIL = 300;
// How many hugs, at most.
const HUGS = 2;
// The man the picture is on stood no nearer another it is not on than this,
// to be the one looked at (feet).
const ALONE = 3;
// Somebody in the way of it from everywhere there is to look from - the floor
// full of both teams - it is let go (see lens.ts: what a camera costs).
const BLOCKED = 1.6;

// How near the man they are all over they are, to be of it (feet).
const MOB_WIDE = 10;
// How many times through a look who is in the way of it is asked.
const LOOK_STEPS = 5;

// How wide a slice across where they stand is in the picture (feet), how
// high it looks, how far off its camera is and how high up: a long lens from
// the floor. (A man on his own from the waist up - or down in a crouch, all
// of him - two of them, a crowd.)
const FRAMES = {
	one: { width: 8.5, z: 4.55, back: 19, high: 8.6 },
	low: { width: 8.5, z: 2.5, back: 19, high: 6 },
	two: { width: 9.5, z: 4.5, back: 21, high: 9 },
	mob: { width: 17, z: 4.2, back: 30, high: 12 },
	// (The bench and all.)
	all: { width: 22, z: 3.9, back: 34, high: 14 },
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
	most?: number;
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

// Everybody on the floor at some time from a to b.
const outThere = (tl: CourtTimeline, a: number, b: number): Track[] =>
	[...tl.tracks.values()].filter(
		(tr) =>
			shownAt(tl, tr.pid, a) ||
			tr.shown.some(([t, on]) => on && t > a && t < b),
	);

// All there is to look at between the horn and the interview.
const looksOf = (
	tl: CourtTimeline,
	horn: number,
	winner: Side,
	end: number,
): Look[] => {
	const looks: Look[] = [];
	// (Out there at the horn, and everybody who comes out after it.)
	const on = outThere(tl, horn, end);
	const after = (tr: Track, anim: Act["anim"]) =>
		tr.acts.find((a) => a.anim === anim && a.t0 >= horn && a.t0 < end);
	const first = (tr: Track, of: readonly Act["anim"][]) =>
		tr.acts.find((a) => a.t0 >= horn && a.t0 < end && of.includes(a.anim));
	const star = tl.interview?.pid;
	const won = on.filter((tr) => tr.team === winner);
	// (A title: leaping up and down for it, one leap after another - all the
	// time he is at it.)
	const joyOf = (tr: Track): Act | undefined => {
		const one = after(tr, "joyLeap");
		if (!one) {
			return after(tr, "celebrate") ?? first(tr, JOYS);
		}
		const last = tr.acts.findLast((a) => a.anim === "joyLeap" && a.t0 < end)!;
		return { ...one, t1: Math.max(one.t1, Math.min(last.t1, one.t0 + 6000)) };
	};
	const lost = on.filter((tr) => tr.team !== winner);

	// The winners: all over the one of them, or the man of the game by himself.
	const joys = won
		.map((tr) => ({ tr, a: joyOf(tr) }))
		.filter((j) => j.a !== undefined) as { tr: Track; a: Act }[];
	const title = joys.some((j) => j.a.anim === "joyLeap");
	const lead =
		// (A title: the man in the middle of them. His flex is one of many
		// then.)
		joys.find((j) => title && j.tr.pid === tl.title?.star) ??
		joys.find((j) => !title && after(j.tr, "flex")) ??
		joys.find((j) => j.tr.pid === star) ??
		joys.find((j) => j.a.anim !== "clap") ??
		joys[0];
	if (lead) {
		const with_ = joys.filter(
			(j) =>
				j.a.anim !== "clap" &&
				gap(
					whereIs(tl, j.tr.pid, j.a.t0 + 100),
					whereIs(tl, lead.tr.pid, lead.a.t1 - 100),
				) < MOB_WIDE,
		);
		if (with_.length >= 3) {
			const pids = with_.map((j) => j.tr.pid);
			const hero = title ? undefined : after(lead.tr, "flex");
			looks.push({
				// (On the hero from the start of it, as they get to him.)
				t0: hero
					? hero.t0
					: with_.map((j) => j.a.t0).sort((a, b) => a - b)[
							// (A title: the bench of them there too.)
							title ? Math.min(4, with_.length - 1) : 1
						]!,
				t1: Math.max(lead.a.t1, after(lead.tr, "celebrate")?.t1 ?? lead.a.t1),
				what: "joy",
				pids,
				at: () => whereIs(tl, lead.tr.pid, lead.a.t1 - 100),
				faces: [{ x: 0, y: 1 }],
				frame: with_.length > 6 ? FRAMES.all : FRAMES.mob,
				most: MOB_MOST,
				want: 10,
			});
		} else {
			const f = facing(tl, lead.tr, lead.a, lead.a.t0);
			looks.push({
				t0: lead.a.t0,
				// (Till he is off to somebody.)
				t1: Math.max(
					lead.a.t1,
					Math.min(
						lead.a.t0 + 2400,
						lead.tr.moves.find((m) => m.t0 >= lead.a.t1 - 1)?.t0 ?? Infinity,
					),
				),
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
	for (const tr of lost) {
		// (Whatever he is at as the picture may come to him.)
		const a = BLOWS.map((h) =>
			tr.acts.find(
				(x) =>
					x.anim === h &&
					x.t0 >= horn &&
					x.t0 < end &&
					x.t1 >= horn + joyOver(tl) + LOOK_LEAST,
			),
		).find((x) => x !== undefined);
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
			t0: Math.max(a.t0 + 300, horn + joyOver(tl)),
			t1: a.t1,
			what: "beaten",
			pids: [tr.pid],
			at: (t) => whereIs(tl, tr.pid, t),
			faces: f ? [f] : [],
			frame:
				a.anim === "crouch" || a.anim === "overcome" ? FRAMES.low : FRAMES.one,
			want: 5 + (alone ? 1 : 0) + (BLOWS.length - BLOWS.indexOf(a.anim)) * 0.2,
		});
	}

	// The hugs, his among them first.
	for (const tr of won) {
		for (const a of tr.acts) {
			if (a.anim !== "dapHug" || a.t0 < horn || a.t1 > end) {
				continue;
			}
			const here = whereIs(tl, tr.pid, a.t0 + 100);
			const mate = on
				.filter(
					(o) =>
						o !== tr &&
						o.acts.some(
							(b) => b.anim === "dapHug" && Math.abs(b.t0 - a.t0) < 1,
						),
				)
				.map((o) => ({ o, at: whereIs(tl, o.pid, a.t0 + 100) }))
				.sort((x, y) => gap(x.at, here) - gap(y.at, here))[0];
			// (Two of the winners: the once.)
			const own = mate?.o.team === winner;
			if (
				!mate ||
				gap(mate.at, here) > 4 ||
				(own && mate.o.pid !== star && mate.o.pid < tr.pid) ||
				(own && mate.o.pid === star)
			) {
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
	// The champions' own: two of them in each other's arms; one of them down
	// with it, on his own.
	if (title) {
		for (const tr of won) {
			for (const a of tr.acts) {
				if (a.t0 < horn || a.t0 >= end) {
					continue;
				}
				const here = whereIs(tl, tr.pid, a.t0 + 100);
				if (a.anim === "overcome") {
					looks.push({
						t0: a.t0 + 200,
						t1: a.t1,
						what: "beaten",
						pids: [tr.pid],
						at: () => here,
						faces: [{ x: 0, y: 1 }],
						frame: FRAMES.low,
						want: 7.5,
					});
				}
				if (a.anim !== "embraceMan") {
					continue;
				}
				const mate = won
					.filter(
						(o) =>
							o.pid > tr.pid &&
							o.acts.some(
								(b) => b.anim === "embraceMan" && Math.abs(b.t0 - a.t0) < 1,
							),
					)
					.map((o) => ({ o, at: whereIs(tl, o.pid, a.t0 + 100) }))
					.sort((x, y) => gap(x.at, here) - gap(y.at, here))[0];
				if (mate && gap(mate.at, here) < 3) {
					looks.push({
						t0: a.t0 - HUG_LEAD,
						t1: a.t1 + HUG_TAIL,
						what: "hug",
						pids: [tr.pid, mate.o.pid],
						at: () => middleOf([here, mate.at]),
						faces: acrossFrom({ x: mate.at.x - here.x, y: mate.at.y - here.y }),
						frame: FRAMES.two,
						want: 7,
					});
				}
			}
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
	// (A title, up to where the picture cuts to the trophy.)
	const end =
		tl.line?.t0 ?? tl.title?.t0 ?? tl.interview?.t0 ?? tl.shots?.at(-1)?.t0;
	if (end === undefined) {
		return [];
	}
	const on = outThere(tl, horn, end);
	// (`until`: how long what it is of goes on.)
	const cuts: (Cut & { until: number })[] = [];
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
		const [free, until] = left.reduce((x, y) =>
			y[1] - y[0] > x[1] - x[0] ? y : x,
		);
		let t0 = free;
		let t1 = t0;
		let best: ReturnType<typeof cameraFor>;
		// (Somebody walks across in front of them: a moment later, once he is
		// by.)
		for (; until - t0 >= LOOK_LEAST; t0 += LOOK_LATER) {
			t1 = Math.min(until, t0 + (look.most ?? LOOK_MOST));
			// (All over a man, the near side of them open: from there, or a man
			// of theirs has his back to it - see mob.ts.)
			best = cameraFor(
				tl,
				{
					...look,
					t0,
					t1,
					care: look.what === "joy" ? 7 : 2.4,
					steps: LOOK_STEPS,
				},
				on
					.map((tr) => tr.pid)
					.filter(
						(pid) =>
							!look.pids.includes(pid) &&
							(shownAt(tl, pid, t0) || shownAt(tl, pid, t1)),
					),
			);
			if (best && look.what !== "joy" && best.blocked >= BLOCKED) {
				best = undefined;
			}
			if (best) {
				break;
			}
		}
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
			until: look.t1,
		});
	}
	cuts.sort((a, b) => a.t0 - b.t0);
	// (No blink of the high camera between two of them: the first held on, as
	// long as what it is of goes on - or, he is up and away by then, let go
	// sooner.)
	for (const [i, c] of cuts.entries()) {
		const next = cuts[i + 1];
		if (!next || next.t0 - c.t1 >= WIDE_LEAST) {
			continue;
		}
		const sooner = next.t0 - WIDE_LEAST;
		c.t1 =
			c.until < next.t0 && c.t1 < next.t0 && sooner - c.t0 >= LOOK_LEAST
				? sooner
				: next.t0;
	}
	return cuts.map(({ until: _, ...c }) => c);
};
