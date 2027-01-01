import type { CourtTimeline } from "./director.ts";
import { facingAt, floorSpotOf, runSpotOf } from "./evaluate.ts";
import type { Pt, Pt3 } from "./geometry.ts";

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
//
// AS LONG AS IT TAKES TO GET TO HIM. A hand knocks it loose so hard and no harder
// (LOOSE_FAST, feet a second): off a man farther away than the director had him, it is
// there as much later. (Nine feet in the tenth of a second he had it go two, it was
// 91 ft/s.) Of the time till it is next somebody's, or out, this much left at the
// least (ms).
const LOOSE_FAST = 28;
const LOOSE_LEFT = 250;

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
		if (!tr) {
			continue;
		}
		const spot: Pt3 = s.to;
		const atBy = (t: number): Pt =>
			whereOff(tl, off, floorSpotOf(tr, t) ?? runSpotOf(tr, t), spot, t);
		const next = ball[i + 1];
		const goesOn =
			next &&
			(next.kind === "bounce" || next.kind === "fly") &&
			!("pid" in next.from) &&
			Math.abs(next.t0 - s.t1) < 1
				? next
				: undefined;
		let t1 = s.t1;
		let at = atBy(t1);
		if (goesOn && !("pid" in goesOn.from)) {
			const by = "pid" in s.from ? tl.tracks.get(s.from.pid) : undefined;
			const from =
				"pid" in s.from
					? by && (floorSpotOf(by, s.t0) ?? runSpotOf(by, s.t0))
					: s.from;
			// (Off his own hand it is with him already. And he is somewhere else by
			// then: looked at again.)
			for (let k = 0; k < 3 && from && by !== tr; k++) {
				const far = Math.hypot(at.x - from.x, at.y - from.y);
				t1 = Math.max(
					s.t1,
					Math.min(s.t0 + (far / LOOSE_FAST) * 1000, goesOn.t1 - LOOSE_LEFT),
				);
				at = atBy(t1);
			}
			ball[i + 1] = {
				...goesOn,
				t0: t1,
				from: { ...goesOn.from, x: at.x, y: at.y },
			};
		}
		ball[i] = { ...seg, t1, to: { ...spot, x: at.x, y: at.y } };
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
