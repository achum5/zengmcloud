import {
	type Falling,
	fallsOn,
	goesOff,
	howHeFalls,
	roomFor,
} from "./balance.ts";
import { runsUpTo, startsFor } from "./blocks.ts";
import { carriesOn } from "./chaseDown.ts";
import type { Act, CourtTimeline, Fx, Track } from "./director.ts";
import { forgetTurns, runSpotOf } from "./evaluate.ts";
import { COURT_W, type Pt } from "./geometry.ts";
import { clearOfAll, helperOf } from "./hustle.ts";
import {
	along,
	asHeIs,
	ballTo,
	gait,
	goingAt,
	isAt,
	layRuns,
	type Level,
} from "./poster.ts";
import { hash01 } from "./hash01.ts";
import { weighs } from "./heavy.ts";
import { TIED_FOR } from "./howLost.ts";
import { laysIn } from "./mover/plays.ts";
import { STEP_MS } from "./stepper.ts";

// FOULED GOING UP. A man fouled on his shot is really hit: the two of them
// meet in the air, body to body, where they are and going as they are - and
// each goes on from it as that leaves him. The shooter gets it off through
// it, and is knocked off the line he was on, down on his feet a step over, on
// a hand, or on the floor. The man who fouled him is moved by as much the
// other way: stood there in front of him, he takes it in the chest and goes
// over onto his back, his feet up after him, and has to be helped up.
// (NBA Video Rulebook, blocks, charges and fouls on shooters: hit to seat .6
// s, to flat on his back .95 s, 3 to 5 ft along the floor.)
//
// The call is the game's, always the one it made: a foul on the man guarding
// him, for a block if he took it in the chest. Which of them ends up where
// nobody is told: how fast the two come together, how heavy each is, how
// strong. Most shooting fouls are a hand on the arm, and stay one.

// How far apart their middles are, touching (feet).
const TOUCH = 1.3;
// WHEN. A man going in to the rim is met as he goes up: on film the bodies come
// together within a tenth of a second of his leaving the floor, a quarter to nearly
// half a second before the ball goes, and he finishes through it. A jump shooter is
// run into as he lets it go: no sooner than BEFORE that, nor later than AFTER (ms).
// And either no later than so long before he is down.
const GOING_UP = 120;
const BEFORE = 170;
const AFTER = 200;
const DOWN_LEAST = 90;
// A step into it, at the most (feet), taken over this long (ms, and so much
// more for each foot of it).
const STEP_MOST = 2.3;
const STEP_TIME: [number, number] = [340, 220];
// Worth so many feet of step: a tenth of a second off when they ought to meet (going
// in, by far the surer: nobody on film is met as he comes down), to be stood in front
// of him for it, and each ft/s they come together at.
const LATE_COST = 0.35;
const LATE_GOING = 0.8;
const FRONT_WORTH = 0.5;
const HARD_WORTH = 0.06;
// Going at least this fast, he has a front to be stood in (ft/s); in front of
// him within this much either way (feet).
const GOING = 6;
const ASIDE = 0.55;
// Coming together no faster than this (ft/s), it was only a hand.
const CLOSE_LEAST = 3.5;
// How much of what they come together at goes through each, the two as heavy
// as each other: off the floor and stood on it.
const GIVES = 0.8;
const TAKES_IT = 1.2;
// Tipped over by it in the air (degrees a second for each ft/s), no faster
// than; and up over his feet again once they are down (ms).
const TIPPED = 9;
const TIPPED_MOST = 80;
const STEADIES = 260;
// Knocked by less than this (ft/s), he lands as he would have.
const SHRUGS_OFF = 1.2;
// Set for it in front of him this long before (ms).
const SET_MS = 380;
// THERE FIRST, to be hit in the chest: run to it and pulled up, giving with it
// a little (ft/s), begun so long before (ms) that he runs no faster and pulls
// up no harder than a man can (ft/s, ft/s2).
const GIVING = 1.2;
const LEADS = [450, 550, 650, 750, 850, 950, 1100, 1300, 1500, 1700];
const RUNS_MOST = 17;
const PULLS_UP = 30;
// Down to one side of a man who stood in front of him, at this (ft/s).
const STEPS_OFF = 5;
// The whistle on one that counts, this long after he lets it go (ms).
const BLOWN = 180;
// (And no sooner than so long after they have met.)
const SEEN_MS = 80;

const len = (p: Pt): number => Math.sqrt(p.x * p.x + p.y * p.y);
const smooth = (u: number): number =>
	u <= 0 ? 0 : u >= 1 ? 1 : u * u * u * (u * (u * 6 - 15) + 10);

type Foul = {
	fx: Fx;
	by: Track;
	on: Track;
	act: Act;
	up: number;
	let: number;
	down: number;
};
const foulsIn = (tl: CourtTimeline, from: number): Foul[] => {
	const out: Foul[] = [];
	for (const fx of tl.fx) {
		if (
			fx.kind !== "whistle" ||
			(fx.call !== "shootingFoul" && fx.call !== "andOne") ||
			fx.pid === undefined ||
			fx.on === undefined ||
			fx.t < from
		) {
			continue;
		}
		const by = tl.tracks.get(fx.pid);
		const on = tl.tracks.get(fx.on);
		const go = tl.ball.findLast(
			(s) =>
				s.kind === "fly" &&
				"pid" in s.from &&
				s.from.pid === fx.on &&
				s.t0 <= fx.t,
		)?.t0;
		const act = on?.acts.find(
			(a) => (a.jump ?? a.zKeys) && !a.quiet && a.t0 < go! && a.t1 > go!,
		);
		// (Up at the rim on a dunk, he has hold of it: see poster.ts.)
		if (!by || !on || go === undefined || !act || act.rim) {
			continue;
		}
		const at = (u: number) => act.t0 + u * (act.t1 - act.t0);
		let up: number;
		let down: number;
		if (act.jump) {
			up = at(act.jump[0]);
			down = at(act.jump[1]);
		} else {
			const z = act.zKeys!;
			const i = z.findIndex(([, h]) => h > 0);
			if (i < 1) {
				continue;
			}
			up = at(z[i - 1]![0]);
			down = at(z[z.findLastIndex(([, h]) => h > 0) + 1]?.[0] ?? 1);
		}
		if (go > up && go < down) {
			out.push({ fx, by, on, act, up, let: go, down });
		}
	}
	return out;
};

// WHERE AND WHEN THE TWO OF THEM MEET, if they do: `n`, the way from the
// shooter to him; how fast they come together; and whether he is there in
// front of him for it.
type Way = (t: number) => Pt;
type Meet = {
	t: number;
	step: Pt;
	far: number;
	n: Pt;
	V: Pt;
	W: Pt;
	close: number;
	front: boolean;
	// (In front of him: from when, and how he gets there.)
	lead?: number;
	way?: Way;
};
// (From where he is and as he is going at `t0` to Q at `t1`, going E there.)
const getsTo = (
	tr: Track,
	t0: number,
	t1: number,
	Q: Pt,
	E: Pt,
): { way: Way; fast: number; hard: number } => {
	const T = (t1 - t0) / 1000;
	const P = runSpotOf(tr, t0);
	const V = goingAt(tr, t0);
	const axis = (p: number, v: number, q: number, e: number) => {
		const d = q - p - v * T;
		const w = e - v;
		return [
			p,
			v,
			(10 * d - 4 * w * T) / (T * T * T),
			(-15 * d + 7 * w * T) / (T * T * T * T),
			(6 * d - 3 * w * T) / (T * T * T * T * T),
		] as const;
	};
	const X = axis(P.x, V.x, Q.x, E.x);
	const Y = axis(P.y, V.y, Q.y, E.y);
	const at = ([p, v, a, b, c]: typeof X, u: number) =>
		p + u * (v + u * u * (a + u * (b + u * c)));
	const going = ([, v, a, b, c]: typeof X, u: number) =>
		v + u * u * (3 * a + u * (4 * b + u * 5 * c));
	const pushed = ([, , a, b, c]: typeof X, u: number) =>
		u * (6 * a + u * (12 * b + u * 20 * c));
	let fast = 0;
	let hard = 0;
	for (let i = 0; i <= 10; i++) {
		const u = (T * i) / 10;
		fast = Math.max(fast, len({ x: going(X, u), y: going(Y, u) }));
		hard = Math.max(hard, len({ x: pushed(X, u), y: pushed(Y, u) }));
	}
	return {
		way: (t) => {
			const u = (t - t0) / 1000;
			return { x: at(X, u), y: at(Y, u) };
		},
		fast,
		hard,
	};
};
const stepMs = (m: Meet): number => STEP_TIME[0] + STEP_TIME[1] * m.far;
const meetOf = (f: Foul, from: number): Meet | undefined => {
	let best: Meet | undefined;
	let least = Infinity;
	const going = laysIn(f.act);
	const due = going ? f.up : f.let;
	for (
		let t = going ? f.up - GOING_UP : Math.max(f.up + 40, f.let - BEFORE);
		t <= Math.min(f.let + AFTER, f.down - DOWN_LEAST);
		t += 40
	) {
		const S = isAt(f.on, t);
		const P = runSpotOf(f.by, t);
		const V = goingAt(f.on, t);
		const W = goingAt(f.by, t);
		const pace = len(V);
		const r = { x: P.x - S.x, y: P.y - S.y };
		const d = len(r);
		if (d > TOUCH + STEP_MOST || d < 0.05) {
			continue;
		}
		const to = pace > 0.1 ? { x: V.x / pace, y: V.y / pace } : { x: 0, y: 0 };
		const ahead = r.x * to.x + r.y * to.y;
		const off = r.y * to.x - r.x * to.y;

		const meets = (n: Pt, W: Pt, front: boolean): Meet => {
			const step = {
				x: S.x + n.x * TOUCH - P.x,
				y: S.y + n.y * TOUCH - P.y,
			};
			const close = (V.x - W.x) * n.x + (V.y - W.y) * n.y;
			return { t, step, far: len(step), n, V, W, close, front };
		};
		const weigh = (m: Meet, more: number) => {
			const cost =
				m.far +
				(Math.abs(due - t) / 100) * (going ? LATE_GOING : LATE_COST) -
				m.close * HARD_WORTH +
				more;
			if (m.far <= STEP_MOST && m.close >= CLOSE_LEAST && cost < least) {
				least = cost;
				best = m;
			}
		};
		if (pace >= GOING && ahead > Math.abs(off) * 0.8) {
			const a = Math.max(-ASIDE, Math.min(ASIDE, off));
			const k = Math.sqrt(TOUCH * TOUCH - a * a);
			const n = {
				x: (to.x * k - to.y * a) / TOUCH,
				y: (to.y * k + to.x * a) / TOUCH,
			};
			const m = meets(n, { x: n.x * GIVING, y: n.y * GIVING }, true);
			const Q = { x: P.x + m.step.x, y: P.y + m.step.y };
			for (const ms of LEADS) {
				if (t - ms < from) {
					break;
				}
				const { way, fast, hard } = getsTo(f.by, t - ms, t, Q, m.W);
				if (fast <= RUNS_MOST && hard <= PULLS_UP) {
					weigh({ ...m, lead: ms, way }, -FRONT_WORTH);
					break;
				}
			}
		}
		const m = meets({ x: r.x / d, y: r.y / d }, W, false);
		if (t - stepMs(m) >= from) {
			weigh(m, 0);
		}
	}
	return best;
};

// WHAT IT DOES TO EACH: on his feet for it, a hand down, or down. (ft/s of
// it, a weak man and a strong one, and so much either way.)
type Hold = readonly [number, number, number];
const HE_STAYS_UP: Hold = [3.4, 2.4, 2.4];
const LANDS_ON_HIS_FEET: Hold = [2.2, 2, 2.6];
// (Down on his back, not caught on a hand: this much harder.)
const RIGHT_DOWN = 1.35;
const beatOf = (f: Foul): number => Math.round(f.let / 11);
const holds = ([least, strong, luck]: Hold, str: number, u: number) =>
	least + strong * str + luck * u;
// Room to go down in (feet, to the middle of anybody else: they step off out
// of his way, but not from right where he is going to be - see solid.ts).
const ROOM = 0.35;
// (And of the man he went down under or over, this long after he has landed,
// ms.)
const CLEAR = 250;
// Straight back first, then so far round to one side or the other (radians);
// and rocked back on his heels, so little way at the least (feet).
const OVER = [0, 0.4, -0.4, 0.75, -0.75];
const REELS_LEAST = 2;
// Back where he has to be this long before the ball next goes in (ms).
const READY = 250;
// (The rest of them still on the lane, or wherever they stand for it, from
// the bounce pass in to him on.)
const LANE_BY = 50;
// The one thing the picture has to have done by then: his next free throw.
const nextIn = (tl: CourtTimeline, f: Foul): number =>
	ballTo(tl, f.on.pid, f.let + 400);

// (On his feet from Q, going V: see chaseDown.ts.)
const onFrom = (tr: Track, t: number, Q: Pt, V: Pt) =>
	Q.x > COURT_W / 2
		? carriesOn(tr, t, Q, V, COURT_W, 1)
		: carriesOn(tr, t, Q, V, 0, -1);
// (Wanted for something with somebody else, or the ball: he is on his feet for
// it.)
const WITH_OTHERS =
	/^(pickup|pass|catch|chestBump|dap|highFive|reachFive|lowFive|waitFive|helpUp)/;
const wanted = (tl: CourtTimeline, tr: Track, t0: number, t1: number) => {
	const within = (t: number) => t > t0 && t < t1;
	return (
		tr.acts.some((a) => within(a.t0) && WITH_OTHERS.test(a.anim)) ||
		tl.ball.some(
			(s) =>
				within(s.t0) &&
				((s.kind === "hold" && s.pid === tr.pid) ||
					(s.kind === "fly" && "pid" in s.to && s.to.pid === tr.pid)),
		) ||
		tr.shown.some(([t]) => within(t)) ||
		tl.cuts.some(within) ||
		(tl.clips?.some(within) ?? false)
	);
};
// ALL OF IT SEEN: the dead ball run through fast only once he is up, and no
// look round the building over it.
const FAST_LEAST = 900;
const seenThrough = (tl: CourtTimeline, t0: number, t1: number) => {
	const cut = (list: [number, number][]) =>
		list.flatMap(([a, b]): [number, number][] =>
			b <= t0 || a >= t1
				? [[a, b]]
				: ([
						[a, t0],
						[t1, b],
					].filter(([x, y]) => y! - x! >= FAST_LEAST) as [number, number][]),
		);
	tl.fast = cut(tl.fast);
	if (tl.calm) {
		tl.calm = cut(tl.calm);
	}
	// (Nor a look at anybody else, nor any of it cut past - see coverage.ts.)
	if (tl.skips) {
		tl.skips = cut(tl.skips);
	}
	tl.tights = tl.tights?.filter((x) => x.t1 <= t0 || x.t0 >= t1);
	tl.shots = tl.shots.filter((x) => x.t1 <= t0 || x.t0 >= t1);
};
// (Off his feet from `at`, the first of these there is the room and the time
// for - and up by a teammate's hands, if one can get there.)
type Down = { how: Falling["bad"]; back: number; helped?: number };
const goesDown = (
	tl: CourtTimeline,
	tr: Track,
	at: number,
	hows: Falling[],
	other: Track,
	clear: number,
	upTo: number,
): Down | undefined => {
	for (const how of hows) {
		const lost = howHeFalls(tl, tr, at, how);
		if (
			!lost ||
			lost.back > upTo ||
			!lost.way.every((q) => q.t > lost.up || clearOfAll(q)) ||
			wanted(tl, tr, at, lost.back) ||
			(how.bad !== "reel" && roomFor(tl, tr, lost, other, clear) < ROOM)
		) {
			continue;
		}
		const helps =
			how.bad === "flat" ? helperOf(tl, tr, lost, at + 200, upTo) : undefined;
		if (how.bad !== "reel") {
			seenThrough(tl, at, (helps?.him ?? lost).up);
		}
		if (helps) {
			goesOff(tl, tr, at, helps.him);
			goesOff(tl, helps.mate, helps.from, helps.his);
			return { how: how.bad, back: helps.him.back, helped: helps.mate.pid };
		}
		return { how: how.bad, back: fallsOn(tl, tr, at, how, lost)! };
	}
	return undefined;
};

// (Who hit whom, when, how fast they came together, whether he took it in the
// chest, and how each of them ended up.)
export type Hit = {
	by: number;
	on: number;
	t: number;
	close: number;
	chest: boolean;
	push: number;
	knock: number;
	fouler?: string;
	shooter?: string;
	helped?: number;
};
export const takesTheHit = (
	tl: CourtTimeline,
	level: Level,
	from = -Infinity,
	upTo = Infinity,
): Hit[] => {
	const out: Hit[] = [];
	for (const f of foulsIn(tl, from)) {
		// (Blown as it happens, not once it has dropped.)
		if (f.fx.call === "andOne") {
			f.fx.t = Math.min(f.fx.t, f.let + BLOWN);
		}
		const m = meetOf(f, from);
		if (m) {
			// (Nor before it has happened.)
			f.fx.t = Math.max(f.fx.t, m.t + SEEN_MS);
			out.push(meets(tl, f, m, level, upTo));
		}
	}
	tl.fx.sort((a, b) => a.t - b.t);
	return out;
};

// AND EVERY OTHER FOUL IS A HAND ON HIM. Most of them are no more than that: a slap on
// his arm as he goes up, a hand on his hip going by, hold of him as he cuts. The man who
// did it was where the floor had left him, 3 and 4 feet off and once 13, his hand at
// the air. So he is there by then, an arm from him - on his own run as far as he can be,
// no faster than men run - and his hand goes to the man himself, wherever he is drawn
// (see Act.onto).
const AN_ARM: [number, number] = [2.2, 2];
// (Or right into him, a charge: no farther than this, and so near then.)
const INTO_HIM: [number, number] = [1.6, TOUCH];
// (Round him from where he comes, radians; the others, as far off as two bodies are.)
const ROUND_HIM = [0, 0.45, -0.45, 0.9, -0.9];
const ROUND_COST = 0.8;
const OTHERS = 1.7;
const PACES = [1, 0.6, 0.2];
const SPRINTS = 24;
// (Tied up, still at it this long after the whistle, ms.)
const TIED_ON = 200;
const A_LONG_WAY = 15;
const LONG_RUNS = [2200, 2800, 3500, 4300];
// (All the way there, or as much of it as he can make.)
const AS_FAR = [1, 0.8, 0.6, 0.4, 0.2];
const SWIPES = /^(hack|reach|poke)$/;
const SWIPE_MS: [number, number] = [150, 320];
const getsToHim = (
	tl: CourtTimeline,
	by: Track,
	on: Track,
	at: number,
	from: number,
	upTo: number,
	[least, there]: [number, number],
	// (His hands on the same ball: as close to him as that, whatever he does with
	// it, till then.)
	stays = at,
): void => {
	const S = isAt(on, at);
	const P = isAt(by, at);
	const off = { x: P.x - S.x, y: P.y - S.y };
	const d = len(off);
	if (d <= least && stays === at) {
		return;
	}
	const others = [...tl.tracks.values()].flatMap((o) => {
		const q = o === by || o === on || o.pid < 0 ? undefined : isAt(o, at);
		return q && len({ x: q.x - S.x, y: q.y - S.y }) < 8 ? [q] : [];
	});
	// (A long way off - back down the floor already, and his man has it thrown in
	// to him behind him: he turns round for him in time.)
	const starts = [
		...startsFor(by, at, from),
		...(d > A_LONG_WAY ? startsFor(by, at, from, LONG_RUNS) : []),
	];
	const his = goingAt(by, at);
	const theirs = goingAt(on, at);
	for (const k of AS_FAR) {
		let best: { cost: number; lay: () => void } | undefined;
		for (const round of ROUND_HIM) {
			const a = Math.atan2(off.y, off.x) + round;
			const Q = {
				x: P.x + (S.x + Math.cos(a) * there - P.x) * k,
				y: P.y + (S.y + Math.sin(a) * there - P.y) * k,
			};
			const near =
				Math.abs(round) * ROUND_COST +
				others.reduce(
					(c, q) =>
						c + Math.max(0, OTHERS - len({ x: q.x - Q.x, y: q.y - Q.y })),
					0,
				);
			for (const going of [his, theirs]) {
				for (const pace of stays > at ? [1] : PACES) {
					const V = { x: going.x * pace, y: going.y * pace };
					const run = runsUpTo(starts, Q, V, at);
					const cost =
						near +
						(run?.cost ?? 0) +
						len({ x: V.x - his.x, y: V.y - his.y }) * 0.03;
					if (!run || run.way.fast > SPRINTS || (best && cost >= best.cost)) {
						continue;
					}
					const withHim = (t: number): Pt => {
						const q = isAt(on, t);
						return { x: q.x + Q.x - S.x, y: q.y + Q.y - S.y };
					};
					const after =
						stays > at
							? onFrom(by, stays, withHim(stays), goingAt(on, stays))
							: onFrom(by, at, Q, V);
					if (!after || after.till > upTo) {
						continue;
					}
					best = {
						cost,
						lay: () =>
							layRuns(
								by,
								run.t0,
								after.till,
								asHeIs(by, run.t0, after.till, (t) =>
									t <= at
										? run.way.at((t - run.t0) / 1000)
										: t <= stays
											? withHim(t)
											: along(after.at, stays, t),
								),
								gait,
								tl.cuts,
							),
					};
				}
			}
		}
		if (best) {
			best.lay();
			return;
		}
	}
};
export const handsOnFouled = (
	tl: CourtTimeline,
	from = -Infinity,
	upTo = Infinity,
): void => {
	for (const fx of tl.fx) {
		const by = fx.pid === undefined ? undefined : tl.tracks.get(fx.pid);
		const on = fx.on === undefined ? undefined : tl.tracks.get(fx.on);
		const shot = fx.call === "shootingFoul" || fx.call === "andOne";
		const held = fx.call === "held";
		// (Met already, body to body.)
		if (
			fx.kind !== "whistle" ||
			fx.t < from ||
			!by ||
			!on ||
			!(shot
				? fx.how === undefined
				: fx.call === "foul" ||
					fx.call === "offensive" ||
					// (A hand on the ball he has, tied up.)
					held)
		) {
			continue;
		}
		const does = by.acts.findLast(
			(a) => SWIPES.test(a.anim) && !a.jump && a.t0 < fx.t && a.t1 > fx.t - 500,
		);
		// (Run over, a charge: it takes no hand.)
		const charge = fx.call === "offensive" && !does?.onto;
		const at = shot
			? tl.ball.findLast(
					(s) =>
						s.kind === "fly" &&
						"pid" in s.from &&
						s.from.pid === on.pid &&
						s.t0 <= fx.t,
				)?.t0
			: held
				? fx.t - TIED_FOR
				: (does?.onto?.t ?? fx.t);
		if (at === undefined || at <= from) {
			continue;
		}
		const till = Math.min(upTo, tl.end - 1);
		getsToHim(
			tl,
			by,
			on,
			at,
			from,
			till,
			charge || held ? INTO_HIM : AN_ARM,
			held ? fx.t + TIED_ON : at,
		);
		if (charge) {
			continue;
		}
		const S = isAt(on, at);
		const P = isAt(by, at);
		// (His hand on that side of him, as he goes.)
		const V = goingAt(by, at);
		const left = V.y * (S.x - P.x) - V.x * (S.y - P.y) > 0;
		const how = {
			onto: { pid: on.pid, t: held ? fx.t - TIED_FOR / 2 : at },
			look: S,
			...(left ? { mirror: true as const } : {}),
		};
		const [t0, t1] = [at - SWIPE_MS[0], at + SWIPE_MS[1]];
		if (does) {
			const { mirror: _, ...plain } = does;
			by.acts = by.acts.map((a) => (a === does ? { ...plain, ...how } : a));
		} else if (!by.acts.some((a) => a.t1 > t0 && a.t0 < t1)) {
			by.acts.push({ t0, t1, anim: "reach", ...how });
			by.acts.sort((a, b) => a.t0 - b.t0);
		}
	}
};

// THE SHOOTER, off the line he was on by what he has been hit by, from when they meet
// (on the floor still, from as he leaves it: his shoes hold him till then) till he is
// down - and what he comes down on, if not his feet.
const knockedOff = (
	tl: CourtTimeline,
	f: Foul,
	{ t: hit, n, V, front }: Meet,
	knock: number,
	str: number,
	upTo: number,
): Falling["bad"] | undefined => {
	const { by, on } = f;
	const beat = beatOf(f);
	const t1 = Math.max(hit, f.up);
	const K = { x: -n.x * knock, y: -n.y * knock };
	const wasOn: Track = { ...on, moves: on.moves };
	const offLine = (t: number): Pt => {
		const P = runSpotOf(wasOn, t);
		const s = Math.max(0, t - t1) / 1000;
		return { x: P.x + K.x * s, y: P.y + K.y * s };
	};
	const Vd = goingAt(on, f.down - 60);
	// (Coming down off a man in front of him, to the side of him he was on: not
	// on top of him.)
	const off = front ? (V.x * n.y - V.y * n.x < 0 ? -STEPS_OFF : STEPS_OFF) : 0;
	const v = { x: Vd.x + K.x + n.y * off, y: Vd.y + K.y - n.x * off };
	const L = offLine(f.down);
	const on1 = onFrom(on, f.down, L, v);
	if (!on1 || on1.till > upTo) {
		return undefined;
	}
	f.act.knock = {
		x: K.x / knock,
		y: K.y / knock,
		w: Math.min(TIPPED_MOST, TIPPED * knock),
		ms: STEADIES,
		from: t1,
	};
	layRuns(
		on,
		t1,
		on1.till,
		(t) => (t <= f.down ? offLine(t) : along(on1.at, f.down, t)),
		gait,
		tl.cuts,
	);
	const lands = holds(LANDS_ON_HIS_FEET, str, hash01(on.pid * 7 + 5, beat));
	// (One they look at again puts him down, whoever he is.)
	const { looked } = f.fx;
	if (knock > lands || looked) {
		// (Over the way he is going and the way he was hit, the two together.)
		const toward = { x: v.x + K.x, y: v.y + K.y };
		const hard = looked || knock > lands * RIGHT_DOWN;
		return goesDown(
			tl,
			on,
			f.down,
			hard
				? [
						{ toward, bad: "down" },
						{ toward, bad: "hand" },
					]
				: [{ toward, bad: "hand" }],
			by,
			Infinity,
			upTo,
		)?.how;
	}
	return undefined;
};

// THE MAN WHO FOULED HIM comes into it: the step, or the run, to where they
// meet, and what is his from there on.
const comesInto = (
	tl: CourtTimeline,
	f: Foul,
	m: Meet,
	push: number,
	str: number,
	lane: number,
): Down | undefined => {
	const { by, on } = f;
	const { t: hit, n, W } = m;
	const s0 = hit - (m.lead ?? stepMs(m));
	const was: Track = { ...by, moves: by.moves };
	const H = runSpotOf(by, hit);
	const at0 = { x: H.x + m.step.x, y: H.y + m.step.y };
	const wn = W.x * n.x + W.y * n.y;
	const w = {
		x: W.x - n.x * wn + n.x * (wn + push),
		y: W.y - n.y * wn + n.y * (wn + push),
	};
	const toIt = (t: number): Pt => {
		if (m.way) {
			return m.way(t);
		}
		const P = runSpotOf(was, t);
		const k = smooth((t - s0) / (hit - s0));
		return { x: P.x + m.step.x * k, y: P.y + m.step.y * k };
	};
	const offIt = (t: number): Pt => ({
		x: at0.x + (w.x * (t - hit)) / 1000,
		y: at0.y + (w.y * (t - hit)) / 1000,
	});
	const stays = hit + 2 * STEP_MS;
	const goes = onFrom(by, hit, at0, w);
	// (No way back onto his own run, and not to go down either: he stays on it -
	// not put back on it, feet away, a moment after.)
	if (!goes && !m.front) {
		return undefined;
	}
	const { acts } = by;
	const face = (n.x > 0 ? -1 : 1) as 1 | -1;
	const look = runSpotOf(on, hit);
	const till = goes?.till ?? stays;
	layRuns(
		by,
		s0,
		till,
		asHeIs(by, s0, till, (t) =>
			t <= hit ? toIt(t) : goes ? along(goes.at, hit, t) : offIt(t),
		),
		gait,
		tl.cuts,
		!goes,
	);
	by.moves = by.moves.map((mv) =>
		mv.t0 >= hit - 400 && mv.t1 <= hit + 400 ? { ...mv, face } : mv,
	);
	if (!m.front) {
		return undefined;
	}
	// (Set for it, straight up, on the floor: no swing at the ball.)
	by.acts = by.acts.flatMap((x) =>
		x.t1 <= hit - SET_MS || x.t0 >= hit + 700
			? [x]
			: x.t0 < hit - SET_MS - 200
				? [{ ...x, t1: hit - SET_MS }]
				: [],
	);
	by.acts.push({
		t0: hit - SET_MS,
		t1: hit + 2 * STEP_MS,
		anim: "contestTwo",
		look,
		clock: [
			[0, 0],
			[0.6, 0.45],
			[1, 0.5],
		],
	});
	by.acts.sort((x, y) => x.t0 - y.t0);
	const hard =
		push > holds(HE_STAYS_UP, str, hash01(by.pid * 7 + 9, beatOf(f)));
	const hows: Falling[] = [
		...(hard ? OVER : []).map((aside): Falling => ({
			toward: w,
			bad: "flat",
			aside,
		})),
		{ toward: w, bad: "reel" },
		{ toward: w, bad: "reel", room: REELS_LEAST },
	];
	const down = goesDown(tl, by, stays, hows, on, f.down + CLEAR, lane);
	if (!down && !goes) {
		by.moves = was.moves;
		by.acts = acts;
		forgetTurns([by]);
	}
	return down;
};

const meets = (
	tl: CourtTimeline,
	f: Foul,
	m: Meet,
	level: Level,
	most: number,
): Hit => {
	const { by, on } = f;
	const { t: hit, close } = m;
	const a = weighs(tl, on.pid);
	const b = weighs(tl, by.pid);
	const push = (close * TAKES_IT * a) / (a + b);
	const knock = (close * GIVES * b) / (a + b);
	const upTo = Math.min(most, nextIn(tl, f) - READY, tl.end - 1);
	const lane = Math.min(most, nextIn(tl, f) - LANE_BY, tl.end - 1);
	const strength = (pid: number) => level(pid, ["stre"]) ?? 0.45;
	const res: Hit = {
		by: by.pid,
		on: on.pid,
		t: hit,
		close,
		chest: m.front,
		push,
		knock,
	};
	f.fx.how = m.front ? "block" : "push";

	if (knock >= SHRUGS_OFF || f.fx.looked) {
		res.shooter = knockedOff(tl, f, m, knock, strength(on.pid), upTo);
	}
	const down = comesInto(tl, f, m, push, strength(by.pid), lane);
	res.fouler = down?.how;
	res.helped = down?.helped;
	return res;
};
