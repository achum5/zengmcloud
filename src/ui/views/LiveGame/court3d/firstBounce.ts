import { DOWN } from "./bounce.ts";
import type { BallSeg, CourtTimeline } from "./director.ts";
import { rateOf } from "./dribbleClock.ts";
import { intoAt } from "./noCarry.ts";

// HIS FIRST BOUNCE, WHEN HE CAN HAVE IT DOWN. Just caught, the ball is up in front of
// his chest or over his head: he has to stop it, bring it down and push it to the floor,
// and the soonest that is done is about a third of a second (SOONEST, ms). Whoever
// staged it - the learned floor has him on his dribble so many tenths after a catch,
// each bounce as long as his beat then makes it - it is laid here the last thing, on
// the ball as it will be drawn: down no sooner than that, the bounces after it a touch
// quicker to be on time again, or one fewer. (Down 130 to 250 ms after it came to him,
// one catch in twelve: the ball went from his face to the floor at 50 to 130 ft/s.)
const SOONEST = 330;
// (No quicker a bounce than this, ms: see noCarry.ts BOUNCE_LEAST; and one laid anew no
// slower.)
const QUICKEST = 290;
const SLOWEST = 600;
// (In his hands this long at the least first, ms.)
const HAS = 50;

type Hold = Extract<BallSeg, { kind: "hold" }>;
const his = (s: BallSeg | undefined, pid: number): s is Hold =>
	s?.kind === "hold" && s.pid === pid;

export const firstBounce = (tl: CourtTimeline, from = -Infinity): void => {
	const { ball } = tl;
	const out: BallSeg[] = [];
	let changed = false;
	for (let i = 0; i < ball.length; i++) {
		const n = ball[i]!;
		out.push(n);
		const held = out.at(-2);
		const before = out.at(-3);
		if (
			n.kind !== "hold" ||
			n.style !== "dribble" ||
			n.dead ||
			!his(held, n.pid) ||
			held.style !== "hold" ||
			held.t0 < from ||
			his(before, n.pid)
		) {
			continue;
		}
		const beat = 1000 / rateOf(n);
		const wanted = held.t0 + SOONEST;
		if (n.t0 + DOWN * beat >= wanted) {
			continue;
		}
		const q = ball[i + 1];
		if (!q) {
			continue;
		}
		// (To when his beat stays as it is: on the floor again, or up in his hand.)
		const down = his(q, n.pid) && q.floor ? DOWN : 0;
		const lay = (end: number, most: number): Hold | undefined => {
			for (let m = most; m >= 1; m--) {
				const long = (end - wanted) / (m - (down > 0 ? 0 : DOWN));
				if (long >= QUICKEST) {
					const t0 = Math.max(held.t0 + HAS, wanted - DOWN * long);
					return { ...n, t0, rate: ((m + down) * 1000) / (end - t0) };
				}
			}
			return undefined;
		};
		const bounces = Math.max(1, Math.round((q.t0 - n.t0) / beat - down));
		const laid = lay(q.t0, bounces);
		changed = true;
		if (laid) {
			out[out.length - 1] = laid;
			continue;
		}
		if (his(q, n.pid) && down > 0) {
			// (The next one is soon enough: that is his first.)
			out[out.length - 1] = {
				...n,
				t0: Math.max(held.t0 + HAS, q.t0 - (DOWN * 1000) / rateOf(q)),
				rate: rateOf(q),
			};
			i++;
			continue;
		}
		if (his(q, n.pid) && q.style === "hold") {
			// The one bounce, on his way into what he does with it: up into his hands
			// again as much later, if there is time for that.
			const tr = tl.tracks.get(n.pid);
			const t1 = ball[i + 2]?.t0;
			const long = Math.min(SLOWEST, Math.max(QUICKEST, beat));
			const up = wanted + (1 - DOWN) * long;
			const late =
				tr && t1 !== undefined ? Math.min(up, intoAt(tr, q.t0, t1)) : -Infinity;
			const one = late > q.t0 ? lay(late, 1) : undefined;
			if (one) {
				out[out.length - 1] = one;
				out.push({
					...q,
					t0: late,
					...(q.set === undefined ? {} : { set: Math.max(q.set, late) }),
				});
			} else {
				// (Or none: it was never out of them.)
				out.pop();
				if (q.set !== undefined) {
					out[out.length - 1] = { ...held, set: q.set };
				}
			}
			i++;
			continue;
		}
		// (Into a move with it, or gone, before it can be down: in his hands till then.)
		out.pop();
	}
	if (changed) {
		tl.ball = out;
	}
};
