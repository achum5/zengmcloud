import type { BallEnd, CourtTimeline, Fx } from "./director.ts";
import { type Blend, whereIs } from "./evaluate.ts";
import { COURT_H, COURT_W, RIM_Z, type Pt } from "./geometry.ts";
import { playAt } from "./physics.ts";

// READING THE GAME AS IT WAS STAGED, for everybody on the floor who does not
// play in it - the officials, the coaches, the photographers (see crew.ts,
// officials.ts): where the ball is, what the play is, what comes next.

export const clamp = (v: number, lo: number, hi: number) =>
	Math.min(hi, Math.max(lo, v));
export const lerp = (a: Pt, b: Pt, u: number): Pt => ({
	x: a.x + (b.x - a.x) * u,
	y: a.y + (b.y - a.y) * u,
});
export const dist = (a: Pt, b: Pt) => Math.hypot(a.x - b.x, a.y - b.y);

export const lastIndex = <T>(
	list: T[],
	t: number,
	key: (x: T) => number,
): number => {
	let lo = 0;
	let hi = list.length - 1;
	let ans = -1;
	while (lo <= hi) {
		const mid = (lo + hi) >> 1;
		if (key(list[mid]!) <= t) {
			ans = mid;
			lo = mid + 1;
		} else {
			hi = mid - 1;
		}
	}
	return ans;
};

// A cheap hash to [0, 1), so a choice made at a moment is made the same
// every time.
export const unit = (a: number, b: number): number => {
	let h =
		Math.imul((a | 0) ^ 0x9e3779b9, 0x85ebca6b) ^ Math.imul(b + 1, 0xc2b2ae35);
	h ^= h >>> 15;
	h = Math.imul(h, 0x2c1b3c6d);
	h ^= h >>> 12;
	return (h >>> 0) / 2 ** 32;
};

// Where the ball is on the floor at t, near enough for watching it: in
// someone's hands, in the air between two places, bouncing, lying still.
export const ballSpot = (tl: CourtTimeline, t: number): Pt => {
	const i = lastIndex(tl.ball, t, (s) => s.t0);
	const seg = tl.ball[Math.max(0, i)];
	if (!seg) {
		return { x: COURT_W / 2, y: COURT_H / 2 };
	}
	const end = (e: BallEnd, at: number): Pt => {
		if ("pid" in e) {
			return whereIs(tl, e.pid, at);
		}
		return { x: e.x, y: e.y };
	};
	switch (seg.kind) {
		case "hold":
			return whereIs(tl, seg.pid, t);
		case "rest":
			return { x: seg.at.x, y: seg.at.y };
		case "fly":
			return lerp(
				end(seg.from, seg.t0),
				end(seg.to, seg.t1),
				clamp((t - seg.t0) / Math.max(1, seg.t1 - seg.t0), 0, 1),
			);
		case "bounce":
			return lerp(
				seg.from,
				seg.to,
				clamp((t - seg.t0) / Math.max(1, seg.t1 - seg.t0), 0, 1),
			);
		case "path":
			return playAt(seg.pts, t - seg.t0, seg.impacts);
	}
};

// Where the last shot went up from, before t: the start of the ball's last
// flight at a rim.
export const shotFrom = (tl: CourtTimeline, t: number): Pt | undefined => {
	for (let i = lastIndex(tl.ball, t, (s) => s.t0); i >= 0; i--) {
		const seg = tl.ball[i]!;
		if (t - seg.t0 > 4000) {
			break;
		}
		if (
			seg.kind === "fly" &&
			!("pid" in seg.to) &&
			(tl.ball[i + 1]?.kind === "path" || Math.abs(seg.to.z - RIM_Z) < 1.6)
		) {
			return "pid" in seg.from
				? whereIs(tl, seg.from.pid, seg.t0)
				: { x: seg.from.x, y: seg.from.y };
		}
	}
	return undefined;
};

// When a shot taken from t comes down at the rim - the arm up for a three
// held till then, as an official does, not dropped with it in the air; and
// going in, held on till both arms go up for it.
export const comesDown = (tl: CourtTimeline, t: number): number => {
	const i = Math.max(
		0,
		lastIndex(tl.ball, t, (s) => s.t0),
	);
	for (let j = i; j < tl.ball.length && j < i + 12; j++) {
		const seg = tl.ball[j]!;
		if (seg.t0 > t + 3000) {
			break;
		}
		if (
			seg.kind === "fly" &&
			!("pid" in seg.to) &&
			(tl.ball[j + 1]?.kind === "path" || Math.abs(seg.to.z - RIM_Z) < 1.6)
		) {
			const roar = nextFx(tl, seg.t1, "roar");
			return roar?.kind === "roar" &&
				roar.what === "three" &&
				roar.t < seg.t1 + 1500
				? roar.t
				: seg.t1 + 150;
		}
	}
	return -Infinity;
};

export const beatAt = (tl: CourtTimeline, t: number) => {
	const i = lastIndex(tl.beats, t, (b) => b.preStart);
	return i >= 0 ? tl.beats[i] : undefined;
};

// The first fx of a kind at or after t (within a few seconds).
export const nextFx = (
	tl: CourtTimeline,
	t: number,
	kind: Fx["kind"],
): Fx | undefined => {
	for (
		let i = Math.max(
			0,
			lastIndex(tl.fx, t, (f) => f.t),
		);
		i < tl.fx.length;
		i++
	) {
		const f = tl.fx[i]!;
		if (f.t >= t && f.kind === kind) {
			return f;
		}
		if (f.t > t + 8000) {
			break;
		}
	}
	return undefined;
};

// Facing a point on the floor.
export const yawTo = (from: Pt, to: Pt) =>
	Math.atan2(to.y - from.y, to.x - from.x);

// As far round as a head turns off his shoulders (degrees) - and from so far
// round, back again: what is right behind him he does not look at.
export const LOOK_MOST = 70;
export const LOOK_BACK = 115;

// Up toward the TV camera.
export const FACING_US = Math.PI / 2;

export const smooth01 = (u: number) => {
	const x = clamp(u, 0, 1);
	return x * x * (3 - 2 * x);
};
// The short way round (radians, half a turn either way at the most).
export const wrap = (a: number) =>
	a - Math.round(a / (Math.PI * 2)) * Math.PI * 2;
// From one way of facing round to another, `w` of the way: the short way.
export const turnToward = (from: number, to: number, w: number) =>
	from + wrap(to - from) * w;

// Easing out of one thing (was, so much of it still showing) while what he
// goes on to eases between two of its own: the three of them in the shares
// the two easings give - as one blend, the other inside it with that.
export const over = (next: Blend | undefined, was: Blend): Blend => {
	if (!next || next.w <= 0) {
		return was;
	}
	const w = 1 - (1 - next.w) * (1 - was.w);
	return { ...next, w, from: { ...was, w: was.w / w } };
};
