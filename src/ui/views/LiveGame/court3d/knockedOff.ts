import type { CourtTimeline } from "./director.ts";
import { facingAt, floorSpotOf, runSpotOf } from "./evaluate.ts";
import type { Pt } from "./geometry.ts";

// THE BALL GOES OFF WHOEVER TOUCHES IT. Knocked loose - off a hand in at it,
// a knee, a foot, fingertips that can't hold it - it turns where the director
// has the man it goes off. Where he is drawn is worked out after that (his
// feet a stride behind the plan, the learned floor's seconds, bodies kept off
// each other), and can be a few feet from there: the ball then turned in the
// air, off nobody, or off the man next to him - and went over to the wrong
// side. So whoever knocks it loose says so (see OffHim), and once everybody is
// where he ends up it turns at that man's hand, or on him. Only the ball is
// changed, and only from there to its next bounce: where it goes out, and
// when, stay as they were.

// Whom a loose ball goes off as it gets to where it is sent: off a hand of his
// (forward of his middle, and to his right: feet), or off his body, no
// further from his middle than `on`.
export type OffHim = { pid: number } & (
	| { hand: { f: number; s: number } }
	| { on: number }
);

export const knockedOff = (tl: CourtTimeline, from = -Infinity): void => {
	const { ball } = tl;
	for (let i = 0; i < ball.length; i++) {
		const s = ball[i]!;
		if (s.t0 < from || s.kind !== "fly" || !s.off || "pid" in s.to) {
			continue;
		}
		const { off, ...seg } = s;
		const tr = tl.tracks.get(off.pid);
		const P = tr && (floorSpotOf(tr, s.t1) ?? runSpotOf(tr, s.t1));
		if (!P) {
			continue;
		}
		const at = whereOff(tl, off, P, s.to, s.t1);
		const to = { ...s.to, x: at.x, y: at.y };
		ball[i] = { ...seg, to };
		const next = ball[i + 1];
		if (
			next &&
			(next.kind === "bounce" || next.kind === "fly") &&
			!("pid" in next.from) &&
			Math.abs(next.t0 - s.t1) < 1
		) {
			ball[i + 1] = { ...next, from: { ...next.from, x: at.x, y: at.y } };
		}
	}
};

const whereOff = (
	tl: CourtTimeline,
	off: OffHim,
	P: Pt,
	at: Pt,
	t: number,
): Pt => {
	if ("hand" in off) {
		const { f, s } = off.hand;
		const th = facingAt(tl, off.pid, t);
		return {
			x: P.x + f * Math.cos(th) + s * Math.sin(th),
			y: P.y + f * Math.sin(th) - s * Math.cos(th),
		};
	}
	const d = Math.hypot(at.x - P.x, at.y - P.y);
	const k = d > off.on ? off.on / d : 1;
	return { x: P.x + (at.x - P.x) * k, y: P.y + (at.y - P.y) * k };
};
