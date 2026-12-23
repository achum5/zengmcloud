import { chairsFor } from "../benchChairs.ts";
import {
	type Ring,
	type RingHeard,
	ringHeard,
	ringHuddle,
	ringPlan,
} from "../benchRing.ts";
import type { BenchFrame } from "../benchStand.ts";
import type { CourtTimeline } from "../director.ts";
import { floorSpotOf } from "../evaluate.ts";
import type { Pt } from "../geometry.ts";
import { benchSlaps } from "../slaps.ts";
import { clapsOf } from "./contact.ts";
import { type Cue, firstCueAt } from "./cues.ts";
import { hash01 } from "./mix.ts";

// THE BENCHES, HEARD: over a break their chairs picked up, carried out and
// set down on the floor, and all of it again on the way back; hands slapped
// with the five coming in and with a man coming off as he goes by; claps as
// it breaks up. Read off what the picture has them doing (benchRing.ts,
// slaps.ts), which is worked out as the game gets there - so, like the ball's
// own sounds, asked for a stretch at a time and never before its time.

const HARD = { up: 0.15, down: 0.8, slap: 0.65, clap: 0.45 } as const;
const HAND_Z = 3.5;
// (No two chairs go down as hard.)
const SPREAD = 0.4;

const cueOf = (
	kind: "slap" | "chair",
	t: number,
	hard: number,
	p: Pt,
	who: number,
): Cue => ({
	t,
	kind,
	hard: hard * (1 - SPREAD * hash01(t + who, 91)),
	x: p.x,
	y: p.y,
	z: kind === "chair" ? 0.5 : HAND_Z,
	fine: true,
});

const made = new WeakMap<Ring, Cue[]>();
const ringCues = (ring: Ring): Cue[] => {
	let out = made.get(ring);
	if (!out) {
		out = [];
		for (const h of ringHeard(ring)) {
			out.push(...heardAs(h));
		}
		out.sort((a, b) => a.t - b.t);
		made.set(ring, out);
	}
	return out;
};
const heardAs = (h: RingHeard): Cue[] => {
	switch (h.kind) {
		case "up":
		case "down":
			return [cueOf("chair", h.t, HARD[h.kind], h.at, h.at.x)];
		case "slap":
			return [cueOf("slap", h.t, HARD.slap, h.at, h.a)];
		case "claps": {
			const out: Cue[] = [];
			for (let from = h.t; from < h.till; from += h.round) {
				for (const u of clapsOf("clap")) {
					const t = from + u * h.round;
					if (t < h.till) {
						out.push(cueOf("slap", t, HARD.clap, h.at, h.at.x));
					}
				}
			}
			return out;
		}
	}
};

const NOBODY: ReadonlySet<number> = new Set();
// Every one of them from `from` up to `to` (timeline ms), in order - into
// `out` (see cues.ts squeaksIn).
export const benchIn = (
	tl: CourtTimeline,
	roster: BenchFrame["roster"],
	from: number,
	to: number,
	out: Cue[] = [],
): Cue[] => {
	out.length = 0;
	const f: BenchFrame = { tl, roster, now: from, moment: { t: from } };
	for (const team of [0, 1] as const) {
		const h = ringHuddle(tl, team, from);
		if (h) {
			const cues = ringCues(ringPlan(f, h, chairsFor(tl, roster, NOBODY)));
			for (let k = firstCueAt(cues, from); k < cues.length; k++) {
				const c = cues[k]!;
				if (c.t >= to) {
					break;
				}
				// (Not a chair still on its way as the next break is called: that
				// one is no longer in the picture.)
				if (ringHuddle(tl, team, c.t) === h) {
					out.push(c);
				}
			}
		}
	}
	benchSlaps(f, from, to, ({ a, t }) => {
		const tr = tl.tracks.get(a);
		const at = tr && floorSpotOf(tr, t);
		if (at) {
			out.push(cueOf("slap", t, HARD.slap, at, a));
		}
	});
	return out.sort((a, b) => a.t - b.t);
};
