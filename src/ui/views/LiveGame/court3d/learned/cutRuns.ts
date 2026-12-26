// IN AT THE RIM OFF THE BALL, ALL OF IT. A mate who goes in as the ball is
// driven, or as his man goes to help, does not choose again every 0.4 s how
// far in to be. An NBA one sets off once and goes: 7.2 ft/s 8-12 ft out as the
// ball leaves the driver's hands, 5.2 still 12-16 ft out. Told a step at a
// time (behindHelp.ts: as much nearer as his own draw among them had it), ours
// set off as often, were down to 4.9 and 3.4 there, and twice as many stood
// 12-20 ft out as the shot went up. Over 32 whole games 36 of 100 drives had a
// mate in behind, NBA 49; with this 41, and those who set no screen go in as
// often as NBA ones (.11 a man a drive, .086 before).
//
// So WHEN one sets off is a chance each time he looks, by where he is, how he
// is going, where the ball is and what his man does (setsOff); and from there
// he is on the way one of them went (cutTo), till he is through with it. The
// rest are where behindHelp.ts has the NBA mates who did not go.
//
// ONE DECISION, not three. Whether a man set off was one draw, where he was laid
// for the shot (engine lay) another, and nobody asked who was in there already.
// So a man laid in the corner ran in from it, two went in at once, and one laid
// by the rim was as likely as not to stand: with the ball within 8 ft of the rim
// two mates were within 12 ft of it 16.8% of the time, NBA 12.5, and as the ball
// went up there 25 to 16. Now it goes by all of it (81 SportVU games, each fifth
// one held out):
//
// - where he stands, as one: NBA men 22 ft out in the corner set off a third as
//   often as those as far out at the top (OFF_WHERE);
// - how far in the nearest of the others will be OTHER_ON s on (oth);
// - and, once the man who shoots it has it, where he is laid for the shot (end).
//   Of what is left to know that says the most by far: a fifth off how wrong it
//   was about men who were not in the fit.
//
// The NBA's own 2,102 trips played again, two by the ball near the rim 12.6% and
// 17.5 as it goes up; a mate in behind 30 of 100 drives, before 34, NBA 27. The
// corner is left by 7 of 100 men in the last 1.5 s, before 13, NBA 3.
//
// THE RIM'S FRAME: the rim is 0, x out on the floor, y toward the side he is on.

import { DIGITS } from "./closeRunWays.ts";
import { type Pt, onKnots } from "./closeRuns.ts";
import {
	CUTS,
	END_AT,
	OFF_BY,
	OFF_END,
	OFF_LEAST,
	OFF_WHERE,
	ON_BY,
	ON_END,
	ON_LEAST,
	ON_WHERE,
	WHERE_R,
	WHERE_WA,
} from "./cutRunWays.ts";
import { OFF_SCREEN } from "./offScreenWays.ts";
import { POST_CLEARS_WAYS } from "./postClearWays.ts";
import { between } from "./screenUse.ts";

// (Only from this far out, ft: nearer, he is in already.)
export const CUT_FROM = 10;
// (Tenths the chance is for.)
export const CUT_EACH = 4;

// WITH THE DRIVE, not beside it. Asked only by how the ball was going, ours cut
// as often as NBA men and at other times: a man off his screen went in on 20 of
// 100 drives off it and on 18 when there was none, NBA 47 and 26, and a mate
// was in behind 19 of 100 drives, NBA 38. Theirs see it coming. So where the
// man with it is on his way to (this many tenths on) counts for as much as it
// did with them, and one asks from when a drive is coming: from COMING.from ft
// out or more to COMING.to or less.
export const GOES_IN = 3;
export const OUT_ON = 15;
export const COMING = { from: 15, to: 12 };
export const isComing = (rh: number, rt: number): boolean =>
	rh >= COMING.from && rt <= COMING.to;

// (How far ahead he sees the others, s.)
export const OTHER_ON = 0.8;

export type CutPlace = {
	// How far out he is, ft, and how far round from straight out to the
	// baseline, degrees.
	r: number;
	wa: number;
	// His pace in at the rim, and round it away from the ball, ft/s.
	vin: number;
	vt: number;
	// How far out the man with it is, and his pace in.
	rh: number;
	hv: number;
	// And how far out he will be OUT_ON tenths on, or as he lets it go.
	rt: number;
	// Tenths till the play is over.
	left: number;
	// How far round the rim from him, degrees; and how far off him, ft.
	ang: number;
	dh: number;
	// His own man: how far off him, and off the man with it.
	do: number;
	db: number;
	// Tenths since he set a screen for him.
	scr: number;
	// How far out the nearest in of the other mates off the ball will be, going
	// in as he is, OTHER_ON s on.
	oth: number;
	// How far from the rim he is laid for the shot, ft, once the man who takes it
	// has it.
	end?: number;
};

const terms = (by: typeof OFF_BY) =>
	Object.entries(by) as [keyof CutPlace, [number[], number[]]][];
const OFF_TERMS = terms(OFF_BY);
const ON_TERMS = terms(ON_BY);

// (By how far out he stands and how far round, as one: an NBA man in the
// corner holds it.)
const standing = (by: number[][], r: number, wa: number): number => {
	const [i, w] = between(WHERE_R, r);
	const [j, v] = between(WHERE_WA, wa);
	const row = (k: number): number => {
		const a = by[Math.min(k, WHERE_R.length - 1)]!;
		const b = a[Math.min(j + 1, WHERE_WA.length - 1)]!;
		return a[j]! + (b - a[j]!) * v;
	};
	return row(i) * (1 - w) + row(i + 1) * w;
};

// (And with a drive coming to MORE_FT[0] ft or nearer so much likelier, in the
// log of the odds, none of it past MORE_FT[1]. An NBA man counted as setting off
// only if he got there. Asked as often, half of ours did: one in four had a
// screen to set or to run off just then and was not asked, and one in four of
// those who went was thrown the ball or run into on his way.)
//
// (So much for one laid by the rim for the shot, LAID_IN[0] ft from it or nearer,
// so much less for one laid LAID_IN[1] or farther. The same for all, men in the
// corner left it 4 times as often as NBA ones.)
// (And ALONE of it only as far as nobody else of theirs is in there or on his
// way: all of it with the nearest of them ALONE_FT[1] ft out or more
// OTHER_ON s on, none at ALONE_FT[0]. Given to all alike, either two of them
// came down on the ball or too few went at all. On 1,663 trips of our own
// games, one mate within 10 ft of the ball by the rim 43 times in 100 with it,
// two within 12 ft 12.6; without it 37 and 11.3; NBA 43 and 12.5.)
const MORE_IN = 2.5;
const MORE_OUT = -0.5;
const LAID_IN = [8, 14] as const;
const ALONE = 4;
const ALONE_FT = [14, 20] as const;
const MORE_FT = [12, 20] as const;

// How likely he is to be on his way within CUT_EACH tenths; `first`, as the
// ball starts in or his man leaves him: or to be on it already.
export const setsOff = (p: CutPlace, first: boolean): number => {
	let l =
		(first ? ON_LEAST : OFF_LEAST) +
		standing(first ? ON_WHERE : OFF_WHERE, p.r, p.wa);
	if (p.end !== undefined) {
		const by = first ? ON_END : OFF_END;
		const [i, w] = between(END_AT, p.end);
		l += by[i]! + (by[Math.min(i + 1, by.length - 1)]! - by[i]!) * w;
	}
	for (const [k, [at, by]] of first ? ON_TERMS : OFF_TERMS) {
		const [i, w] = between(at, p[k]!);
		l += by[i]! + (by[Math.min(i + 1, by.length - 1)]! - by[i]!) * w;
	}
	const share = (x: number, [from, to]: readonly [number, number]) =>
		Math.min(1, Math.max(0, (x - from) / (to - from)));
	const more =
		ALONE * share(p.oth, ALONE_FT) +
		(p.end === undefined
			? 0
			: MORE_IN + (MORE_OUT - MORE_IN) * share(p.end, LAID_IN));
	l += more * (1 - share(p.rt, MORE_FT));
	return 1 / (1 + Math.exp(-l));
};

// (Knots of a way, tenths apart, from this many before he set off.)
const EVERY = 4;
const KNOTS = 8;
const BEFORE = 4;
const LAST = (KNOTS - 1) * EVERY - BEFORE;
const N = DIGITS.length;
const MID = (N - 1) / 2;
const MID2 = (N * N - 1) / 2;
type Ways = {
	n: number;
	// (The digits before each way's knots.)
	head: number;
	way: Float32Array;
	of: Uint8Array;
	// (Its knots, tenths apart, from this many before.)
	every: number;
	before: number;
};
const readWays = (
	all: string,
	head: number,
	every = EVERY,
	before = BEFORE,
): Ways => {
	const long = head + KNOTS * 4;
	const n = all.length / long;
	const way = new Float32Array(n * KNOTS * 2);
	const of = new Uint8Array(n * head);
	const d = (i: number) => DIGITS.indexOf(all[i]!);
	for (let i = 0; i < n; i++) {
		const o = i * long;
		for (let k = 0; k < head; k++) {
			of[i * head + k] = d(o + k);
		}
		for (let k = 0; k < KNOTS * 2; k++) {
			const c = o + head + k * 2;
			way[i * KNOTS * 2 + k] =
				(d(c) * N + d(c + 1) - MID2) * 0.01 + (k % 2 === 0 ? 15 : 0);
		}
	}
	return { n, head, way, of, every, before };
};
// (Each read once, as one is first asked for.)
let cuts: Ways | undefined;
let offs: Ways | undefined;
const ways = (): Ways => (cuts ??= readWays(CUTS, 3));
const offWays = (): Ways => (offs ??= readWays(OFF_SCREEN, 5));
// (He is on a way off a screen, not in at the rim by his own choice.)
export const isOffScreen = (c: CutRun): boolean => c.of === offs;
const wayAt = (W: Ways, i: number, t: number, out: Pt): Pt =>
	onKnots(W.way, i * KNOTS * 2, KNOTS, (t + W.before) / W.every, out);
export const cutWays = (): number => ways().n;
// Where the man on way i is, t tenths after he set off.
export const cutAt = (i: number, t: number, out: Pt): Pt =>
	wayAt(ways(), i, t, out);

// (How far apart two men going in are: this many ft where they are, and where
// the ball is, and ft/s, count the same.)
const LIKE_FT = 1.5;
const LIKE_V = 2;
const LIKE_BALL = 6;
const NOT_HIM = 25;
// (One of this many nearest is his, the nearer the likelier.)
const NEAREST = 24;

export type CutRun = {
	// (Of which: those in at the rim, or off a screen.)
	of: Ways;
	run: number;
	// (Taken up at tenth t, so many tenths into it, so far off it.)
	t: number;
	into: number;
	off: Pt;
	// (And going so much faster or slower than it, ft/s each way.)
	go: Pt;
	side: 1 | -1;
	onto: number;
	// (It goes on for so many tenths, if not LAST.)
	last?: number;
};
// Off his way as he takes it up, he is on it over this many tenths, and at its
// pace over PACE of them, from the pace he was going (put straight on it, one
// in three jolted as he took up a way off a screen, NBA men 1 in 200); this far
// off it later (ft), kept off it or run into, he takes up another; and as near
// where it has him as this is on it.
const ONTO = 22;
const PACE = 16;
// (Off a screen, set where he set it, over this many.)
const ONTO_OFF = 24;
const LOST = 3;
export const CUT_BAND = 0.15;
// (And his move put right to it by so much, ft, as a run out at a shooter is:
// the starts and stops in it are an NBA man's own. Held to starts as easy as
// anybody's, who set off from standing was a foot and a half behind his way a
// second later, and there in 1.6 s 17 times in 100 from 13 to 17 ft out, NBA
// men 76.)
export const CUT_PUT = 0.6;

// (And round the man with it, not into him: a way that has him nearer than
// CLEAR ft to where that man will be, any of CLEAR_AT tenths on, is so much
// less like one for him, CLEAR_FT ft to one. The men on these ways had their
// own driver to go round; picked by where the ball was alone, ours were within
// 4 ft of him as he let it go on 7 of 100 drives, NBA 4.)
const CLEAR = 8;
const CLEAR_FT = 1.5;
const CLEAR_AT = [2, 4, 6, 8, 10, 12, 14];
// (No nearer him than this, ft, on it: he holds up.)
const CLOSE = 6.5;

// THE WAY of a man at P going V, the ball at B and then where `ball` has it so
// many tenths on (the rim's frame), by his draw u.
export const pickCut = (
	P: Pt,
	V: Pt,
	B: Pt,
	ball: (ahead: number) => Pt,
	u: number,
): { run: number; into: number } | undefined => {
	const W = ways();
	const q = { x: 0, y: 0 };
	const near: { run: number; into: number; off: number }[] = [];
	for (let i = 0; i < W.n; i++) {
		const like =
			(((W.of[3 * i]! - MID) * 0.7 - B.x) ** 2 +
				((W.of[3 * i + 1]! - MID) * 0.7 - B.y) ** 2) /
			(LIKE_BALL * LIKE_BALL);
		let best = NOT_HIM;
		let into = 0;
		for (let k = -1; k <= W.of[3 * i + 2]! - 2; k += 2) {
			cutAt(i, k, q);
			let off =
				like + ((q.x - P.x) ** 2 + (q.y - P.y) ** 2) / (LIKE_FT * LIKE_FT);
			if (off >= best) {
				continue;
			}
			const { x, y } = cutAt(i, k + 1, q);
			cutAt(i, k - 1, q);
			off +=
				(((x - q.x) * 5 - V.x) ** 2 + ((y - q.y) * 5 - V.y) ** 2) /
				(LIKE_V * LIKE_V);
			if (off < best) {
				best = off;
				into = k;
			}
		}
		if (best < NOT_HIM && (near.length < NEAREST || best < near.at(-1)!.off)) {
			let j = near.length;
			while (j > 0 && near[j - 1]!.off > best) {
				j -= 1;
			}
			near.splice(j, 0, { run: i, into, off: best });
			near.length = Math.min(near.length, NEAREST);
		}
	}
	if (near.length === 0) {
		return;
	}
	const his = CLEAR_AT.map(ball);
	for (const one of near) {
		cutAt(one.run, one.into, q);
		const dx = P.x - q.x;
		const dy = P.y - q.y;
		let clear = CLEAR;
		for (const [j, ahead] of CLEAR_AT.entries()) {
			const still = 1 - ahead / ONTO;
			const { x, y } = cutAt(one.run, one.into + ahead, q);
			clear = Math.min(
				clear,
				Math.hypot(
					x + dx * Math.max(0, still) - his[j]!.x,
					y + dy * Math.max(0, still) - his[j]!.y,
				),
			);
		}
		one.off += ((CLEAR - clear) / CLEAR_FT) ** 2;
	}
	const least = Math.min(...near.map(({ off }) => off));
	if (least > NOT_HIM) {
		return;
	}
	const w = near.map(({ off }) => Math.exp((least - off) / 2));
	let left = u * w.reduce((a, b) => a + b, 0);
	for (const [j, one] of near.entries()) {
		left -= w[j]!;
		if (left <= 0) {
			return one;
		}
	}
	return near.at(-1);
};

// Where he is on it at tenth t.
export const cutPlace = (c: CutRun, rim: Pt, t: number): Pt => {
	const q = wayAt(c.of, c.run, c.into + t - c.t, { x: 0, y: 0 });
	const k = 1 - Math.min(1, (t - c.t) / c.onto);
	const w = k * k * (3 - 2 * k);
	const s = Math.min(PACE, Math.max(0, t - c.t));
	const g = (s / 10) * (1 - s / PACE) ** 2;
	return {
		x: rim.x + q.x + c.off.x * w + c.go.x * g,
		y: rim.y + c.side * q.y + c.off.y * w + c.go.y * g,
	};
};
// (Taken up at tenth t by a man at P going V.)
const takenUp = (
	c: Pick<CutRun, "of" | "run" | "into" | "side" | "onto">,
	t: number,
	P: Pt,
	V: Pt,
	rim: Pt,
): CutRun => {
	const q = { x: 0, y: 0 };
	const { x, y } = wayAt(c.of, c.run, c.into + 1, q);
	wayAt(c.of, c.run, c.into - 1, q);
	const go = { x: V.x - (x - q.x) * 5, y: V.y - c.side * (y - q.y) * 5 };
	wayAt(c.of, c.run, c.into, q);
	const off = { x: P.x - rim.x - q.x, y: P.y - rim.y - c.side * q.y };
	return { ...c, t, off, go };
};
// A man at P going V at tenth t sets off, the ball at B, on a floor with this
// rim: on whose way, by his draw u. None: nobody went in from there like that.
export const cutFrom = (
	t: number,
	P: Pt,
	V: Pt,
	ball: (ahead: number) => Pt,
	rim: Pt,
	u: number,
): CutRun | undefined => {
	const side = P.y >= rim.y ? 1 : -1;
	const his = (ahead: number): Pt => {
		const { x, y } = ball(ahead);
		return { x: x - rim.x, y: side * (y - rim.y) };
	};
	const got = pickCut(
		{ x: P.x - rim.x, y: side * (P.y - rim.y) },
		{ x: V.x, y: side * V.y },
		his(0),
		his,
		u,
	);
	if (!got) {
		return;
	}
	return takenUp(
		{ of: ways(), run: got.run, into: got.into, side, onto: ONTO },
		t,
		P,
		V,
		rim,
	);
};
// OFF THE SCREEN HE SET, all of that way too: in at the rim, out to his place,
// or stood there while the ball goes away. Ours were a step behind from the
// start: a second after it was set NBA screeners were going in at 5.0 ft/s and
// were 5.1 ft from where they set it, ours 2.7 and 4.0, whatever the man with
// it did; so as he drove they were still next to him, and 41 in 100 of them got
// in behind it, NBA 56.
// (How like his own screen one was, ft and ft/s to one: where he set it, where
// the man it was for was from him, and how that man was going.)
const SET_AT = 3;
const SET_BY = 2;
const SET_V = 4;
// (And how far out that man was OUT_ON tenths on, ft: a screener goes in with a
// drive twice as often as without. Turned out this much nearer or farther than
// he looked to be, the screener chooses again.)
const SET_OUT = 3;
const OUT_EACH = 0.5;
export const OUT_SEEN = 6;
// (Till so many tenths after it was set.)
export const OUT_LATE = 18;
// (And how he is going himself.)
const SET_GO = 4;
const SET_NEAREST = 30;
// (Off it: this far from where he set it, ft.)
const SET_OFF = 2;
// (Somewhere to be: a way that has him so far, ft, from where he could be in
// time for it is a spread less like his. After its end he makes so much a tenth.)
const SET_TO = 2.5;
const SET_ON = 0.8;
// The way of a man at P going G who set a screen `since` tenths ago at S, the
// man it was for at B then and going V, to be `out` ft from the rim soon, that man
// on from now at `ball`; and how many tenths after it was set he is off it.
export const offFrom = (
	t: number,
	since: number,
	P: Pt,
	G: Pt,
	S: Pt,
	B: Pt,
	V: Pt,
	out: number,
	ball: (ahead: number) => Pt,
	rim: Pt,
	u: number,
	// (Where he is to be, due so many tenths from now.)
	to?: Pt & { due: number },
): (CutRun & { stay: number }) | undefined => {
	const W = offWays();
	const q = { x: 0, y: 0 };
	const end = { x: 0, y: 0 };
	const then = to && Math.min(LAST, since + to.due);
	const more = to ? Math.max(0, since + to.due - LAST) * SET_ON : 0;
	const near: { run: number; side: 1 | -1; off: number }[] = [];
	for (let i = 0; i < W.n; i++) {
		const { x: ax, y: ay } = wayAt(W, i, since + 1, q);
		wayAt(W, i, since - 1, q);
		const gx = (ax - q.x) * 5;
		const gy = (ay - q.y) * 5;
		wayAt(W, i, 0, q);
		const o = i * W.head;
		const bx = (W.of[o]! - MID) * 0.3;
		const by = (W.of[o + 1]! - MID) * 0.3;
		const vx = (W.of[o + 2]! - MID) * 0.5;
		const vy = (W.of[o + 3]! - MID) * 0.5;
		const far = ((W.of[o + 4]! * OUT_EACH - out) / SET_OUT) ** 2;
		const e = then === undefined ? q : wayAt(W, i, then, end);
		// (Either side: the floor turned over is the same floor.)
		for (const side of [1, -1] as const) {
			const off =
				far +
				((gx - G.x) ** 2 + (side * gy - G.y) ** 2) / SET_GO ** 2 +
				((rim.x + q.x - S.x) ** 2 + (rim.y + side * q.y - S.y) ** 2) /
					SET_AT ** 2 +
				((bx - B.x + S.x) ** 2 + (side * by - B.y + S.y) ** 2) / SET_BY ** 2 +
				((vx - V.x) ** 2 + (side * vy - V.y) ** 2) / SET_V ** 2 +
				(to
					? (Math.max(
							0,
							Math.hypot(rim.x + e.x - to.x, rim.y + side * e.y - to.y) - more,
						) /
							SET_TO) **
						2
					: 0);
			if (near.length < SET_NEAREST || off < near.at(-1)!.off) {
				let j = near.length;
				while (j > 0 && near[j - 1]!.off > off) {
					j -= 1;
				}
				near.splice(j, 0, { run: i, side, off });
				near.length = Math.min(near.length, SET_NEAREST);
			}
		}
	}
	const his = CLEAR_AT.map(ball);
	const on = near.map(({ run, side }) =>
		takenUp({ of: W, run, side, into: since, onto: ONTO_OFF }, t, P, G, rim),
	);
	const w = near.map(({ off }, j) => {
		// (He is by the man it was for as he sets it: only into him, not near.)
		let clear = CLOSE;
		for (const [k, ahead] of CLEAR_AT.entries()) {
			const at = cutPlace(on[j]!, rim, t + ahead);
			clear = Math.min(clear, Math.hypot(at.x - his[k]!.x, at.y - his[k]!.y));
		}
		return Math.exp(
			(near[0]!.off - off - ((CLOSE - clear) / CLEAR_FT) ** 2) / 2,
		);
	});
	let left = u * w.reduce((a, b) => a + b, 0);
	let j = 0;
	while (j < w.length - 1 && (left -= w[j]!) > 0) {
		j++;
	}
	const c = on[j];
	if (!c) {
		return;
	}
	const { x, y } = wayAt(W, c.run, 0, q);
	let stay = 0;
	while (stay < LAST) {
		const at = wayAt(W, c.run, stay, q);
		if (Math.hypot(at.x - x, at.y - y) > SET_OFF) {
			break;
		}
		stay++;
	}
	return { ...c, stay };
};
// HIS SIDE CLEARED (postUp.ts): as a man gets it to post up, a mate on his side
// of the floor goes the way one of 482 NBA ones did, from there like that with
// a man posting up there - through the lane and out the other side, most often:
// of those out past 17 ft 62 in 100 were off that side 2 s later and 77 in 100
// after 3, the man who had thrown it to him first of all. Ours stood and watched
// him from there, two of them within 15 ft of him three times as often.
// (How like his own one was, ft and ft/s to one: where the man posting up has
// it, where he is himself, and going; and tenths short of as long.)
const POST_LIKE = { him: 8, at: 3, go: 7, less: 4 };
// (And round him: a way that comes nearer him than so many ft, where he is to
// be then, so much less like one for him, ft to one - NBA mates were within 10
// ft of him 9 times in 100.)
const POST_ROUND = 11;
const POST_ROUND_FT = 2;
const POST_NEAREST = 24;
const POST_EVERY = 5;
let posts: Ways | undefined;
const postWays = (): Ways =>
	(posts ??= readWays(POST_CLEARS_WAYS, 3, POST_EVERY, POST_EVERY));
// The way of a man at P going V at tenth t, the man posting up at `him` so many
// tenths on, who has it for `left` yet.
export const clearFrom = (
	t: number,
	P: Pt,
	V: Pt,
	him: (ahead: number) => Pt,
	left: number,
	rim: Pt,
	u: number,
): CutRun => {
	const B = him(0);
	const W = postWays();
	const side = B.y >= rim.y ? 1 : -1;
	const q = { x: 0, y: 0 };
	const near: { run: number; off: number }[] = [];
	const { him: like, at, go, less } = POST_LIKE;
	for (let i = 0; i < W.n; i++) {
		const { x: ax, y: ay } = wayAt(W, i, 1, q);
		wayAt(W, i, -1, q);
		const vx = (ax - q.x) * 5;
		const vy = (ay - q.y) * 5;
		wayAt(W, i, 0, q);
		const off =
			(((W.of[3 * i]! - MID) * 0.7 - B.x + rim.x) ** 2 +
				((W.of[3 * i + 1]! - MID) * 0.7 - side * (B.y - rim.y)) ** 2) /
				(like * like) +
			((q.x - P.x + rim.x) ** 2 + (q.y - side * (P.y - rim.y)) ** 2) /
				(at * at) +
			((vx - V.x) ** 2 + (vy - side * V.y) ** 2) / (go * go) +
			(Math.max(0, Math.min(30, left) - W.of[3 * i + 2]!) / less) ** 2;
		if (near.length < POST_NEAREST || off < near.at(-1)!.off) {
			let j = near.length;
			while (j > 0 && near[j - 1]!.off > off) {
				j -= 1;
			}
			near.splice(j, 0, { run: i, off });
			near.length = Math.min(near.length, POST_NEAREST);
		}
	}
	for (const one of near) {
		wayAt(W, one.run, 0, q);
		const dx = P.x - rim.x - q.x;
		const dy = side * (P.y - rim.y) - q.y;
		const far = Math.hypot(P.x - B.x, P.y - B.y);
		let least = POST_ROUND;
		for (let ahead = 4; ahead <= Math.min(left, 24); ahead += 4) {
			const to = him(ahead);
			const still = Math.max(0, 1 - ahead / ONTO);
			wayAt(W, one.run, ahead, q);
			least = Math.min(
				least,
				Math.hypot(
					q.x + dx * still - to.x + rim.x,
					q.y + dy * still - side * (to.y - rim.y),
				),
			);
		}
		one.off +=
			(Math.max(0, Math.min(POST_ROUND, far) - least) / POST_ROUND_FT) ** 2;
	}
	const best = Math.min(...near.map(({ off }) => off));
	const w = near.map(({ off }) => Math.exp((best - off) / 2));
	let of = u * w.reduce((a, b) => a + b, 0);
	let run = near.at(-1)!.run;
	for (const [j, one] of near.entries()) {
		of -= w[j]!;
		if (of <= 0) {
			run = one.run;
			break;
		}
	}
	return {
		...takenUp({ of: W, run, into: 0, side, onto: ONTO }, t, P, V, rim),
		last: W.of[3 * run + 2]!,
	};
};

// Where he is to be `ahead` tenths on from tenth t, at P now, the man with it
// at `his` by then: held up behind him if he would be nearer than CLOSE ft, and
// so much later on the rest of it. None: through with it, or kept too far off
// it.
export const cutTo = (
	c: CutRun,
	t: number,
	ahead: number,
	P: Pt,
	rim: Pt,
	his?: Pt,
): Pt | "over" | "lost" => {
	if (c.into + t - c.t + ahead > (c.last ?? LAST)) {
		return "over";
	}
	const at = cutPlace(c, rim, t);
	if (Math.hypot(at.x - P.x, at.y - P.y) > LOST) {
		return "lost";
	}
	const off = (p: Pt) => (his ? Math.hypot(p.x - his.x, p.y - his.y) : CLOSE);
	let to = cutPlace(c, rim, t + ahead);
	if (off(to) < CLOSE) {
		let wait = 0;
		for (let w = 1; w <= ahead / 2; w++) {
			const q = cutPlace(c, rim, t + ahead - w);
			if (off(q) > off(to)) {
				to = q;
				wait = w;
			}
			if (off(to) >= CLOSE) {
				break;
			}
		}
		c.t += wait;
	}
	return to;
};
