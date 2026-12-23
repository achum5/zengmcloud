// BEATEN OFF THE DRIBBLE, HE LOSES HIS FEET. A man guarding the ball goes
// with it; the man with it cuts back the other way; and to go with him he
// has to stop himself and be going the other way as soon - all of it
// through his shoes. A floor and a shoe hold a man to a little over his own
// weight sideways. Asked for more than that, he does not get it: he is back
// on his heels, his hand goes down, or he does.
//
// So nobody is told to fall. It comes out of how the two of them were
// moving in the play as it was staged - how fast he was going the wrong
// way, how hard the other cut, how near he was - and how quick and strong
// on his feet he is. Seen through once everybody is where he really is, on
// the plays the man who cut him up went on to score on, or set up. Only
// the picture: who guarded whom, the shot and its result are the game's.

import { type Falling, fallsOn, howHeFalls, roomFor } from "./balance.ts";
import type { BallSeg, CourtTimeline, Track } from "./director.ts";
import { evalPlayer, floorSpotOf } from "./evaluate.ts";
import type { RatingKey } from "./ratings.ts";
import { hash01 } from "./stepper.ts";

type Pt = { x: number; y: number };
const G = 32.2;

// How often looked at (ms); the pace of each read over this long either
// side; and where the man with it is off to, this long on (ms).
const LOOK = 50;
const PACE = 75;
const ON = 200;
// To be going with him this soon (s): sooner than that no man reads it and
// is on his way.
const SOON = 0.4;
// On him: no nearer nor further than this (ft). Going the wrong way: at
// least this fast (ft/s), and this much against where he has to go (the
// cosine between).
const NEAR = [1.8, 5.8] as const;
const WRONG_PACE = 4;
const WRONG_WAY = -0.2;
// A cut: the man with it has changed his way by this much (ft/s) from as
// long before.
const CUT = 9;
// Faster than this (ft/s) is no man running: the picture cut.
const NO_RUN = 32;
// Left behind by it: this long on (ms), this much further off him than he
// was (ft).
const LEFT_MS = 800;
const LEFT_BY = 2;

export type Beaten = {
	t: number;
	by: number;
	man: number;
	// What going with him asks of his feet (g), how near he is (ft).
	asks: number;
	gap: number;
	// How they go: him, and what he has to be going.
	was: Pt;
	need: Pt;
	// How far off him he is this long after (ft).
	after: number;
};

const paceAt = (tr: Track, t: number): Pt | undefined => {
	const a = floorSpotOf(tr, t - PACE);
	const b = floorSpotOf(tr, t + PACE);
	return (
		a &&
		b && {
			x: ((b.x - a.x) * 500) / PACE,
			y: ((b.y - a.y) * 500) / PACE,
		}
	);
};
const len = (p: Pt) => Math.hypot(p.x, p.y);

// EVERY TIME A MAN IS CAUGHT GOING THE WRONG WAY while `by` has the ball on
// his dribble from t0 to t1: the most asked of him each time.
export const caught = (
	tl: CourtTimeline,
	by: Track,
	t0: number,
	t1: number,
): Beaten[] => {
	const out: Beaten[] = [];
	const men = [...tl.tracks.values()].filter(
		(tr) => tr.pid >= 0 && tr.team !== by.team,
	);
	for (let t = t0 + ON; t < t1; t += LOOK) {
		const B = floorSpotOf(by, t);
		const next = paceAt(by, t + ON);
		const last = paceAt(by, t - ON);
		if (
			!B ||
			!next ||
			!last ||
			len(next) > NO_RUN ||
			len(last) > NO_RUN ||
			Math.hypot(next.x - last.x, next.y - last.y) < CUT
		) {
			continue;
		}
		for (const tr of men) {
			const P = floorSpotOf(tr, t);
			if (!P) {
				continue;
			}
			const gap = Math.hypot(P.x - B.x, P.y - B.y);
			if (gap < NEAR[0] || gap > NEAR[1]) {
				continue;
			}
			const was = paceAt(tr, t);
			if (!was || len(was) < WRONG_PACE || len(was) > NO_RUN) {
				continue;
			}
			const need = { x: next.x - was.x, y: next.y - was.y };
			if (was.x * next.x + was.y * next.y > WRONG_WAY * len(was) * len(next)) {
				continue;
			}
			const asks = len(need) / SOON / G;
			const B2 = floorSpotOf(by, t + LEFT_MS);
			const P2 = floorSpotOf(tr, t + LEFT_MS);
			const b: Beaten = {
				t,
				by: by.pid,
				man: tr.pid,
				asks,
				gap,
				was,
				need,
				after: B2 && P2 ? Math.hypot(B2.x - P2.x, B2.y - P2.y) : 0,
			};
			const same = out.findIndex((q) => q.man === b.man && t - q.t < 600);
			if (same < 0) {
				out.push(b);
			} else if (out[same]!.asks < asks) {
				out[same] = b;
			}
		}
	}
	return out;
};

// HOW MUCH OF IT HE CAN DO. What a man's feet hold of what is asked (g): a
// slow one's, and how much more a quick, strong one's who reads it - one
// time and another, this much either way. The better the man with it
// handles it, the later it is read: this much more asked, from a poor
// handler's to the best's.
const HOLDS = 0.88;
const HOLDS_MORE = 0.24;
const HOLDS_LUCK = 0.12;
const HANDLE = 0.25;
// Asked for this many times what they hold: off balance, his hand down to
// the floor, or him.
const OFF_BALANCE = 1;
const BADLY = [
	["down", 1.55],
	["hand", 1.3],
	["step", OFF_BALANCE],
] as const;
// It takes him this long (ms) after what he is asked for shows.
const GOES_AFTER = 50;
// Sat there looking on as it goes in: up to this much longer (ms).
const REST_MOST = 500;
// The shot, or the pass to it, no sooner after it than this, and no later
// (ms): it is what the play turned on.
const TURNS_ON = [450, 3500] as const;
// Off the pass he makes, up with it within this long (ms).
const SET_UP = 2500;
// What he can be up to around it and still lose his feet: a hand up at the
// shot he never gets to (it went in: nobody blocked it), stood about after
// it. Anything else - a foul,
// a board, his hands on the ball - the game has him do, and he is on
// his feet for it.
const NO_MATTER = new Set<string>([
	"contest",
	"contestTwo",
	"contestFace",
	"block",
	"blockTwo",
	"chaseDown",
	"blockSwat",
	"closeout",
	"hips",
	"boxOut",
	"boxOutHigh",
	"boxOutWide",
	"bump",
	"headHands",
	"headHip",
	"headDown",
]);

// Clear of everybody by this much (ft), that far round for it at the most
// (radians), the nearest first.
const ROOM = 1.15;
const ASIDE = [0, 0.35, -0.35, 0.7, -0.7];

type Dribbled = {
	by: Track;
	t0: number;
	t1: number;
	// When it paid off: the shot that went in, or his pass to it.
	pays: number;
};
// Each time a man put it on the floor and scored off it, or set up the man
// who did.
const paidOff = (tl: CourtTimeline, from: number): Dribbled[] => {
	const out: Dribbled[] = [];
	const { ball } = tl;
	const onIt = (s: BallSeg | undefined, pid: number) =>
		s?.kind === "hold" && s.pid === pid && s.style !== "hold" && !s.dead;
	const flies = ball.filter((s) => s.kind === "fly" && !s.dead);
	const goesIn = (s: BallSeg) =>
		s.kind === "fly" &&
		!("pid" in s.to) &&
		tl.fx.some(
			(f) =>
				(f.kind === "swish" || f.kind === "dunk") &&
				f.t >= s.t0 &&
				f.t < s.t1 + 400,
		);
	for (let i = 0; i < ball.length; i++) {
		const s = ball[i]!;
		if (s.t0 < from || s.kind !== "hold" || !onIt(s, s.pid)) {
			continue;
		}
		let j = i;
		while (onIt(ball[j + 1], s.pid)) {
			j += 1;
		}
		i = j;
		const t1 = ball[j + 1]?.t0;
		const by = tl.tracks.get(s.pid);
		const k = flies.findIndex((f) => t1 !== undefined && f.t0 >= t1 - 1);
		const off = flies[k];
		if (
			t1 === undefined ||
			!by ||
			off?.kind !== "fly" ||
			!("pid" in off.from) ||
			off.from.pid !== s.pid
		) {
			continue;
		}
		const next = flies[k + 1];
		if (
			goesIn(off) ||
			("pid" in off.to &&
				next?.kind === "fly" &&
				"pid" in next.from &&
				next.from.pid === off.to.pid &&
				next.t0 - off.t1 < SET_UP &&
				goesIn(next))
		) {
			out.push({ by, t0: s.t0, t1, pays: off.t0 });
		}
	}
	return out;
};

// Nothing else for him to do till he is back in it (ms): no hand on the
// ball, none of the game's.
const nothingElse = (
	tl: CourtTimeline,
	tr: Track,
	t0: number,
	t1: number,
): boolean =>
	!tr.acts.some(
		(a) => a.t1 > t0 - 200 && a.t0 < t1 && !NO_MATTER.has(a.anim),
	) &&
	!tl.ball.some((s, i) => {
		const until = "t1" in s ? s.t1 : (tl.ball[i + 1]?.t0 ?? tl.end);
		return (
			until > t0 &&
			s.t0 < t1 &&
			(s.kind === "hold"
				? s.pid === tr.pid
				: s.kind === "fly" &&
					(("pid" in s.to && s.to.pid === tr.pid) ||
						("pid" in s.from && s.from.pid === tr.pid)))
		);
	}) &&
	!tr.shown.some(([t]) => t > t0 && t < t1) &&
	!tl.cuts.some((t) => t > t0 && t < t1) &&
	!tl.clips?.some((t) => t > t0 && t < t1);

// WHICH WAY IT TAKES HIM. Going back, he goes over backward, and pitched
// on, forward: the way he was going. Going across, his feet slide on the
// way he was going from under him, and he goes down on the other hand, the
// side he meant to go.
const ACROSS = [0.64, -0.42] as const;
const goingDown = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	b: Beaten,
	bad: Falling["bad"],
	luck: number,
): Falling => {
	const { yaw } = evalPlayer(tl, tr.pid, t);
	const ahead =
		(b.was.x * Math.cos(yaw) + b.was.y * Math.sin(yaw)) / len(b.was);
	return {
		toward:
			bad === "hand" && ahead < ACROSS[0] && ahead > ACROSS[1] ? b.need : b.was,
		bad,
		rest: REST_MOST * luck,
	};
};

// Every play from `from` on. (`level`: how much of a rating a man has, 0 to
// 1, if he is rated.)
export const losesHisFeet = (
	tl: CourtTimeline,
	level: (pid: number, keys: RatingKey[]) => number | undefined,
	from = -Infinity,
): void => {
	for (const { by, t0, t1, pays } of paidOff(tl, from)) {
		const handle = level(by.pid, ["drb"]) ?? 0.5;
		const beaten: { b: Beaten; over: number; luck: number }[] = [];
		for (const b of caught(tl, by, t0, t1)) {
			const till = pays - b.t;
			if (
				till < TURNS_ON[0] ||
				till > TURNS_ON[1] ||
				b.after < b.gap + LEFT_BY
			) {
				continue;
			}
			const luck = hash01(b.man * 31 + b.by, Math.round(till / LOOK));
			const holds =
				HOLDS +
				HOLDS_MORE * (level(b.man, ["spd", "stre", "diq"]) ?? 0.5) +
				HOLDS_LUCK * (2 * luck - 1);
			const over = (b.asks * (1 + HANDLE * (handle - 0.5))) / holds;
			if (over >= OFF_BALANCE) {
				beaten.push({ b, over, luck });
			}
		}
		// The one who has it worst, once a play, as badly as he has it - or
		// less, if he is wanted for something before he could be up from that
		// and back. (Clear of everybody: a little one way or the other of the
		// way it takes him, if he has to. No room at all, and he stays up.)
		beaten.sort((p, q) => q.over - p.over);
		goes: for (const { b, over, luck } of beaten) {
			const tr = tl.tracks.get(b.man)!;
			const at = b.t + GOES_AFTER;
			for (const [bad, least] of BADLY) {
				if (over < least) {
					continue;
				}
				const way = goingDown(tl, tr, at, b, bad, luck);
				for (const aside of ASIDE) {
					const how = { ...way, aside };
					const lost = howHeFalls(tl, tr, at, how);
					if (
						lost &&
						lost.back < tl.end &&
						nothingElse(tl, tr, at, lost.back) &&
						roomFor(tl, tr, lost) >= ROOM
					) {
						fallsOn(tl, tr, at, how, lost);
						break goes;
					}
				}
			}
		}
	}
};
