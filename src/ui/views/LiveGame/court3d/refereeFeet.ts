import { rateOf } from "./dribbleClock.ts";
import type { BallSeg, CourtTimeline } from "./director.ts";
import { bodyPoint, evalPlayer, poseOf } from "./evaluate.ts";
import type { Pt } from "./geometry.ts";
import { type Body, skeleton } from "./poses.ts";

// THE STEPS A MAN TAKES WITH THE BALL IN HIS HANDS, as his feet are drawn,
// against Rule 10 XIII (referee.ts): on the move as he gathers it, two steps to
// stop, pass or shoot, the ball down before the second if he dribbles; stood,
// or come to a stop, a pivot foot that stays where it is - lifted only to pass
// or shoot.

type Hold = Extract<BallSeg, { kind: "hold" }>;
// (Looked at this often, ms: a landing is one look long.)
const LOOK = 1000 / 60;
// (Down as he has it, or a hair after: not a step of his with it.)
const GRACE = 2;
// (Both feet within this many looks: at once, one step.)
const AT_ONCE = 3;
// (A foot put down this far from where the pivot was, feet, is moved; slid
// this far, dragged.)
const MOVED = 0.3;
const DRAGGED = 0.5;
// (Going this fast as he gathers it, ft/s: on the move. One foot up then, less
// will do.)
const ON_THE_MOVE = 3;
const FOOT_UP = 1.5;
// (Two steps in, he has stopped on them if he still has it this long after,
// ms.)
const STOPPED = 250;

const isHeld = (s: BallSeg | undefined): s is Hold =>
	s?.kind === "hold" && (s.style === "hold" || s.style === undefined);

type Foot = Pt & { down: boolean; planted: boolean };

// What he does wrong with his feet from t0, when he has it, to t1, when he lets
// go of it: when, and how.
const wrongStep = (
	tl: CourtTimeline,
	body: Body,
	pid: number,
	t0: number,
	t1: number,
	gathered: boolean,
	dribbles: boolean,
): { t: number; say: string } | undefined => {
	const times: number[] = [];
	const hips: Pt[] = [];
	const feet: [Foot, Foot][] = [];
	const before = 12;
	for (let k = -before; t0 + k * LOOK < t1; k++) {
		const t = t0 + k * LOOK;
		const st = evalPlayer(tl, pid, t);
		if (!st.shown) {
			return undefined;
		}
		const sk = skeleton(body, poseOf(st));
		times.push(t);
		hips.push({ x: st.x, y: st.y });
		feet.push(
			([sk.legR, sk.legL] as const).map((leg, s): Foot => {
				const f = st.feet?.[s as 0 | 1];
				if (f?.down && (f.w ?? 1) >= 0.5) {
					return { x: f.x, y: f.y, down: true, planted: true };
				}
				const a = bodyPoint(st, leg.end);
				return {
					x: a.x,
					y: a.y,
					down: !(f && !f.down) && a.z < 0.42 && st.z < 0.05,
					planted: false,
				};
			}) as [Foot, Foot],
		);
	}
	const a = before;
	const b = times.length - 1;
	if (b <= a) {
		return undefined;
	}
	const down = (i: number, s: 0 | 1) => feet[i]![s].down;
	const c = Math.min(a + 6, b);
	const v =
		Math.hypot(hips[c]!.x - hips[a - 6]!.x, hips[c]!.y - hips[a - 6]!.y) /
		((times[c]! - times[a - 6]!) / 1000);
	// Each time a foot comes down with it in his hands, and each time one
	// leaves the floor.
	const steps: { i: number; feet: (0 | 1)[] }[] = [];
	const lifts: { i: number; s: 0 | 1 }[] = [];
	for (let i = a + 1; i <= b; i++) {
		for (const s of [0, 1] as const) {
			if (!down(i, s) && down(i - 1, s)) {
				lifts.push({ i, s });
			}
			if (i < a + GRACE || !down(i, s) || down(i - 1, s)) {
				continue;
			}
			const last = steps.at(-1);
			if (
				last?.feet.length === 1 &&
				last.feet[0] !== s &&
				i - last.i <= AT_ONCE &&
				down(i, last.feet[0]!)
			) {
				last.feet.push(s);
			} else {
				steps.push({ i, feet: [s] });
			}
		}
	}
	const up = Number(!down(a, 0)) + Number(!down(a, 1));
	const moving =
		gathered || v >= ON_THE_MOVE || (up > 0 && v >= FOOT_UP) || up === 2;
	// Which foot is his pivot, from when, and the steps he takes after.
	let pivot: (0 | 1)[] = [0, 1];
	let since = a;
	let rest = steps;
	if (moving) {
		const [one, two] = steps;
		if (one && two) {
			if (one.feet.length === 2) {
				pivot = two.feet.length === 1 ? [two.feet[0] === 0 ? 1 : 0] : [0, 1];
			} else {
				const s = one.feet[0]!;
				const o = s === 0 ? 1 : 0;
				let stood = two.feet.length === 1 && two.feet[0] === s;
				for (let i = one.i; stood && i <= two.i; i++) {
					stood = down(i, o);
				}
				pivot = [stood ? o : s];
			}
			since = two.i;
			rest = steps.slice(2);
		} else if (one) {
			since = one.i;
			rest = [];
		}
	} else {
		since = up > 0 && steps.length >= up ? steps[up - 1]!.i : a;
		rest = steps.slice(up);
	}
	if (pivot.length === 2) {
		const first = lifts.find(({ i }) => i > since);
		if (first) {
			pivot = [first.s === 0 ? 1 : 0];
		}
	}
	const lifted = (s: 0 | 1) => {
		for (let i = Math.max(b - 2, a); i <= b; i++) {
			if (down(i, s)) {
				return false;
			}
		}
		return true;
	};
	if (moving && dribbles && steps.length >= 2) {
		const two = steps[1]!;
		let q = b;
		while (q > a && down(q, pivot[0]!)) {
			q--;
		}
		// (Going on as he does: not come to a stop on them.)
		const on =
			Math.hypot(hips[b]!.x - hips[two.i]!.x, hips[b]!.y - hips[two.i]!.y) /
			(Math.max(1, b - two.i) * (LOOK / 1000));
		if (
			q >= two.i &&
			times[b]! - times[two.i]! <= STOPPED &&
			on >= ON_THE_MOVE
		) {
			return { t: times[two.i]!, say: "second step, then his dribble" };
		}
		if (lifted(pivot[0]!)) {
			return { t: times[b]!, say: "pivot up, then his dribble" };
		}
	}
	if (pivot.length === 1) {
		const p = pivot[0]!;
		const spot = feet[since]![p];
		for (const { i, feet: on } of rest) {
			if (
				on.includes(p) &&
				Math.hypot(feet[i]![p].x - spot.x, feet[i]![p].y - spot.y) > MOVED
			) {
				return {
					t: times[i]!,
					say: moving && i - since < 40 ? "a step too many" : "pivot moved",
				};
			}
		}
		if (
			dribbles &&
			!moving &&
			lifted(p) &&
			lifts.some(({ i, s }) => s === p && i > since)
		) {
			return { t: times[b]!, say: "pivot up, then his dribble" };
		}
	}
	for (const s of [0, 1] as const) {
		for (let i = a; i <= b; i++) {
			if (!feet[i]![s].planted) {
				continue;
			}
			const from = feet[i]![s];
			for (; i + 1 <= b && feet[i + 1]![s].planted; i++) {
				const to = feet[i + 1]![s];
				if (Math.hypot(to.x - from.x, to.y - from.y) > DRAGGED) {
					return { t: times[i]!, say: "dragged it" };
				}
			}
		}
	}
	return undefined;
};

export const travels = (
	tl: CourtTimeline,
	from: number,
	body: (pid: number) => Body,
	// (In play from the one to the other.)
	live: (t0: number, t1: number) => boolean,
	call: (t: number, pid: number, say: string) => void,
) => {
	const { ball } = tl;
	for (let j = 1; j + 1 < ball.length; j++) {
		const s = ball[j]!;
		const was = ball[j - 1]!;
		if (
			!isHeld(s) ||
			s.t0 < Math.max(0, from) ||
			(isHeld(was) && was.pid === s.pid)
		) {
			continue;
		}
		let k = j + 1;
		for (; isHeld(ball[k]) && (ball[k] as Hold).pid === s.pid; k++) {
			// (All the one hold of his.)
		}
		const n = ball[k];
		if (!n || (n.kind === "fly" && n.dead)) {
			continue;
		}
		const dribbles = n.kind === "hold" && n.pid === s.pid;
		// (In his hands till it goes down.)
		const t1 = dribbles ? n.t0 + 120 / rateOf(n) : n.t0;
		if (!live(s.t0, t1)) {
			continue;
		}
		const wrong = wrongStep(
			tl,
			body(s.pid),
			s.pid,
			s.t0,
			t1,
			was.kind === "hold" && was.pid === s.pid,
			dribbles,
		);
		if (wrong) {
			call(wrong.t, s.pid, wrong.say);
		}
	}
};
