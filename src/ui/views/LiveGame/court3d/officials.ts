import {
	ballSpot,
	beatAt,
	clamp,
	dist,
	lastIndex,
	lerp,
	LOOK_BACK,
	LOOK_MOST,
	nextFx,
	smooth01,
	turnToward,
	unit,
	wrap,
	yawTo,
} from "./crewSense.ts";
import type { CrewMember } from "./crewWho.ts";
import type { BallEnd, BallSeg, CourtTimeline, Track } from "./director.ts";
import {
	arenaShotAt,
	atClock,
	type Blend,
	cameraCuts,
	floorSpotOf,
	floorSpotTo,
	GRIP_MS,
	heldBall,
	lastCut,
	letGo,
	offenseAt,
	type PlayerState,
	type Stride,
	whereIs,
} from "./evaluate.ts";
import {
	atBreakOfficial,
	atLastOfficial,
	attackDir,
	benchX,
	BREAK_OFFICIALS,
	COURT_H,
	COURT_W,
	FT_OFFICIAL,
	FT_SHOOTER_DEPTH,
	ftOfficialBall,
	huddleFace,
	lastOfficials,
	type Pt,
	type Pt3,
	type Side,
	spot,
	TOSS_BESIDE,
	benchEnd,
} from "./geometry.ts";
import { loopPhase } from "./loopTime.ts";
import {
	depthOf,
	givenAt,
	type Heed,
	LINE_AHEAD,
	lineFor,
	linePlace,
	type Move,
	type Plan,
	planFor,
	type Post,
	type Ref,
	REFS,
	setFor,
	type Shift,
	shiftAt,
	shooterSpot,
	strongOf,
	tosserAt,
} from "./officialsPlan.ts";
import { quickPass } from "./passHands.ts";
import { ANIMS, type AnimName, bodyOf } from "./poses.ts";
import {
	AT_MONITOR,
	inBreak,
	LISTENS,
	MONITOR,
	type Review,
	reviewAt,
	TELLS,
	TELLS_TO,
} from "./reviews.ts";
import { stepsFrom, type Walker, walkerOf, walkingAt } from "./walker.ts";

// THE THREE OFFICIALS. What each is doing is worked out ahead (see
// officialsPlan.ts): here is where he stands for it, how he gets there, and
// all of him at a moment - on the players' own legs (see walker.ts), his
// arms his signal's while he makes one, and his own while he does not.

// ---- where they stand -------------------------------------------------------------------

// Measured off two NBA games on broadcast film, some 4,000 sightings of the
// crew in the half court (12-23): feet off the end line, feet over from the
// middle of the floor or in from the sideline.
//
// The lead: two feet behind the end line, over on his side of the lane - 13
// to 17 feet from the middle, in the lane's width one time in fifty - out a
// little as the ball is.
const LEAD_BACK = 2.1;
const LEAD_OVER = 13.6;
const LEAD_WITH = 0.3;
const LEAD_OVER_BAND = [10.8, 18] as const;
// The slot: the free throw line out, near enough whatever the ball does, a
// foot inside the sideline.
const SLOT_DEEP = 19.4;
const SLOT_WITH = 0.17;
const SLOT_BAND = [16.8, 23] as const;
const SLOT_IN = 1.2;
// The trail: behind the play, a couple of feet inside his.
const TRAIL_BEHIND = 9;
const TRAIL_BAND = [27.5, 39] as const;
const TRAIL_IN = 1.9;
// Coming up the floor: the lead out ahead of the ball this far, down his
// sideline, the slot this far; the trail behind it.
const LEAD_AHEAD = 42;
const SLOT_AHEAD = 27;
// A shot up, the two out front step down toward it (feet).
const STEP_DOWN = 2.6;
// THEY STAND. Each takes a spot and holds it till the play has moved off it:
// where the play would have him is looked at afresh this often (ms) - each on
// his own beat - and between, he goes only for a play gone this far (feet)
// from where he is stood for it. (On film, half the time under a foot a
// second; ours never stopped sliding after the ball.)
const LOOK_EVERY = 2000;
const HOLDS = [2.6, 5.5] as const;
const NEAREST = 1.6;

const roleOf = (s: Shift, r: Ref) =>
	r === s.lead ? "lead" : r === s.trail ? "trail" : "slot";
type Role = ReturnType<typeof roleOf>;
const placeOf = (
	role: Role,
	side: 1 | -1,
	team: Side,
	b: Pt,
	up: boolean,
): Pt => {
	const bd = depthOf(team, b);
	const strong = strongOf(side, b);
	let depth: number;
	let y: number;
	if (role === "lead") {
		depth = Math.max(-LEAD_BACK, bd - LEAD_AHEAD);
		const by = clamp(LEAD_OVER + LEAD_WITH * strong, ...LEAD_OVER_BAND);
		// (Down his sideline till he is nearly there, and in along the end
		// line.)
		y = by + (COURT_H / 2 - 3 - by) * smooth01((depth - 1) / 18);
	} else if (role === "slot") {
		depth = Math.max(
			clamp(SLOT_DEEP + SLOT_WITH * (bd - 20), ...SLOT_BAND),
			bd - SLOT_AHEAD,
		);
		y = -(COURT_H / 2 - SLOT_IN);
	} else {
		depth =
			bd < COURT_W / 2 - 6
				? clamp(bd + TRAIL_BEHIND, ...TRAIL_BAND)
				: Math.min(COURT_W - 2, bd + TRAIL_BEHIND);
		y = COURT_H / 2 - TRAIL_IN;
	}
	if (up && role !== "lead") {
		depth -= STEP_DOWN;
	}
	return {
		x: attackDir(team) > 0 ? COURT_W - depth : depth,
		y: COURT_H / 2 - side * y,
	};
};
const NEAR = (v: number, o: number) =>
	Math.round((v - o) / NEAREST) * NEAREST + o;
const shotIsUp = (tl: CourtTimeline, t: number): boolean => {
	const s = tl.ball[lastIndex(tl.ball, t, (b) => b.t0)];
	return s?.kind === "fly" && !("pid" in s.to) && s.to.z > 8;
};
const inPlay = (
	tl: CourtTimeline,
	plan: Plan,
	s: Shift,
	r: Ref,
	t: number,
): Pt => {
	const team = setFor(tl, plan, t);
	const role = roleOf(s, r);
	const now = placeOf(role, s.side, team, ballSpot(tl, t), shotIsUp(tl, t));
	const beat = Math.max(
		plan.from,
		(Math.floor(t / LOOK_EVERY - r * 0.37) + r * 0.37) * LOOK_EVERY,
	);
	const looked = placeOf(role, s.side, team, ballSpot(tl, beat), false);
	const o = unit(r, 21) * NEAREST;
	const stood =
		role === "lead"
			? { x: looked.x, y: NEAR(looked.y, o) }
			: { x: NEAR(looked.x, o), y: looked.y };
	return lerp(
		stood,
		now,
		smooth01((dist(stood, now) - HOLDS[0]) / (HOLDS[1] - HOLDS[0])),
	);
};
// OUT OF THE WAY: a man working along the line where an official means to
// stand, he gives him room - the lead along the end line, the other two back
// off the floor.
const ROOM = 4;
const clearOf = (tl: CourtTimeline, t: number, g: Pt): Pt => {
	const end = g.x < 0 || g.x > COURT_W;
	let q = g;
	for (const [, tr] of tl.tracks) {
		const p = floorSpotOf(tr, t);
		if (!p) {
			continue;
		}
		const d = dist(p, q);
		if (d >= ROOM) {
			continue;
		}
		q = end
			? { x: q.x, y: p.y + (q.y >= p.y ? 1 : -1) * ROOM }
			: {
					x: q.x,
					y:
						q.y < COURT_H / 2
							? Math.min(q.y, Math.max(-0.7, q.y - (ROOM - d)))
							: Math.max(q.y, Math.min(COURT_H + 1.2, q.y + ROOM - d)),
				};
	}
	return q;
};

// THE BALL WHERE HE HOLDS IT, out in front of him at `at` - and as high as he has it
// there: lying on the floor or coming off it below that, it is nobody's yet.
const HELD_OFF = 0.6;
const HELD_HIGH = 1.5;
const inHands = (at: Pt3) => (p: BallEnd) =>
	!("pid" in p) &&
	Math.hypot(p.x - at.x, p.y - at.y) < HELD_OFF &&
	Math.abs(p.z - at.z) < HELD_HIGH;

// ---- at the line, at the circle, over a break, at the end ------------------------------------

// Where the official who hands the shooter the ball stands: under the
// basket, in the lane, the ball held out in front of him.
const lineAdmin = (team: Side): Pt => spot(team, ...FT_OFFICIAL);
const nearBall = (team: Side) => inHands(ftOfficialBall(team));
// The ball still his at the line: resting in his hands, on its way to him,
// or only just bounced in.
const withOfficial = (tl: CourtTimeline, t: number, team: Side): boolean => {
	const near = nearBall(team);
	const seg = tl.ball[lastIndex(tl.ball, t, (b) => b.t0)];
	return (
		(seg?.kind === "rest" && near(seg.at)) ||
		(seg?.kind === "fly" &&
			(near(seg.to) || (near(seg.from) && t < seg.t0 + 250)))
	);
};
// Whether, since `from`, he has bounced the shooter the ball - and it is
// gone from him.
const handedOver = (
	tl: CourtTimeline,
	t: number,
	team: Side,
	from: number,
): boolean => {
	if (withOfficial(tl, t, team)) {
		return false;
	}
	const near = nearBall(team);
	for (let i = lastIndex(tl.ball, t, (b) => b.t0); i >= 0; i--) {
		const seg = tl.ball[i]!;
		if (seg.t0 < from) {
			break;
		}
		if (seg.kind === "fly" && near(seg.from)) {
			return true;
		}
	}
	return false;
};
// When the ball is next in his hands at the line: sent out to him there, or
// back to him off the shot before.
const toHimAt = (
	tl: CourtTimeline,
	t: number,
	team: Side,
): number | undefined => {
	const near = nearBall(team);
	for (let i = lastIndex(tl.ball, t, (b) => b.t0); i < tl.ball.length; i++) {
		const seg = tl.ball[i];
		if (seg?.kind === "fly" && seg.t1 > t && near(seg.to)) {
			return seg.t1;
		}
		if (seg && seg.t0 > t + LINE_AHEAD) {
			break;
		}
	}
	return undefined;
};
// (There a moment before it is, and off back in for it this long before: as
// the shot comes down, ms.)
const LINE_READY = 150;
const LINE_BACK = 1900;
const lastFreeThrow = (tl: CourtTimeline, t: number): boolean => {
	const next = tl.beats[lastIndex(tl.beats, t, (b) => b.preStart) + 1];
	return !next || (next.type !== "ft" && next.type !== "missFt");
};
// (Off to where they go for it so long after the whistle, ms.)
const LINE_SEES = 500;
// Everybody back in place this long before he gives the shooter the ball
// (ms) - and the shooter with it, the other two stand: whoever is as near
// where he is to be as this (feet), where he is.
const LINE_SET = 700;
const LINE_NEAR = 8;

const TOSS_WATCH = 13;
// (Stood out there with it so long, at the least, before he throws it up: ms.)
const TOSS_READY = 700;
const CENTER: Pt = { x: COURT_W / 2, y: COURT_H / 2 };
// Backed out after the toss, his eyes on it, for so long (ms), before he
// goes where he is to be.
const TOSS_OUT = 5;
const TOSS_ASIDE = 4.5;
// (Stood where he is till the ball is away from there, as they come down round
// him - NBA officials on film: 1.3 to 2 seconds - and then back.)
const TOSS_STAYS_MS = 1300;
const TOSS_BACK_MS = 2500;
// (His throw, start to end, and how far into it the ball leaves his hand: up
// over his forehead in both of them first, and held there more than half a
// second. See poses.ts `toss`.)
const TOSS_ARM = 2150;
const TOSS_WIND = 1300;
// (Stood still for it, his legs in it too: no quicker than this, ft/s.)
const STOOD_FTPS = 0.4;
// (Off to the side the ball isn't tipped to.)
export const tossedOut = (
	tl: CourtTimeline,
	toss: { t: number; at?: Pt },
): Pt => {
	const c = toss.at ?? CENTER;
	const away = ballSpot(tl, toss.t + 1000).x < c.x ? 1 : -1;
	return { x: c.x + away * TOSS_ASIDE, y: c.y + TOSS_OUT };
};
// (In his hands out there: not up over them at the top of his toss.)
const atCircle =
	(c: Pt = CENTER) =>
	(p: BallEnd) =>
		!("pid" in p) && p.z < TOSS_HELD && Math.hypot(p.x - c.x, p.y - c.y) < 0.6;
const TOSS_HELD = 8;
// When the ball is given to him out there, if it is (from `t0` on).
const tossBallSent = (
	tl: CourtTimeline,
	t0: number,
	c: Pt | undefined,
): number | undefined => {
	const there = atCircle(c);
	for (let i = lastIndex(tl.ball, t0, (b) => b.t0); i < tl.ball.length; i++) {
		const seg = tl.ball[i];
		if (seg?.kind === "fly" && seg.t0 >= t0 && there(seg.to)) {
			return seg.t0;
		}
	}
	return undefined;
};
// OVER A BREAK the one with the ball stands with it where it goes back in
// from, by the table; the other two out in front of him, talking it over -
// and, the time nearly up, each over to one of the huddles to call them out.
const BREAK_TALK = 3.3;
const BREAK_OUT = 4;
const CALL_OUT = 6500;
const CALL_OFF = 5.5;
// (There by the time it is tossed to him, turned to where he holds it.)
const atBreak = (p: BallEnd): boolean => !("pid" in p) && atBreakOfficial(p);
const withBreakBall = (tl: CourtTimeline, t: number): Goal => {
	const at = BREAK_OFFICIALS[2];
	for (
		let i = Math.max(
			0,
			lastIndex(tl.ball, t, (b) => b.t0),
		);
		i < tl.ball.length && tl.ball[i]!.t0 < t + BREAK_BALL;
		i++
	) {
		const seg = tl.ball[i]!;
		if (seg.kind !== "fly") {
			continue;
		}
		const ball = [seg.to, seg.from].find(
			(p): p is Pt3 => !("pid" in p) && atBreakOfficial(p),
		);
		if (ball) {
			return {
				at,
				face: {
					x: at.x + (ball.x - at.x) * 20,
					y: at.y + (ball.y - at.y) * 20,
				},
				...(ball === seg.to ? { by: seg.t1 - 250 } : {}),
			};
		}
	}
	return { at };
};
const BREAK_BALL = 9000;
const overBreak = (tl: CourtTimeline, s: Shift, r: Ref, t: number): Goal => {
	if (r === s.trail) {
		return withBreakBall(tl, t);
	}
	const k = r === s.lead ? 0 : 1;
	const h = tl.huddles?.find((x) => t < x.t1 && t > x.t0 - 4000);
	if (h && h.t1 - t < CALL_OUT) {
		const f = huddleFace(benchEnd(k));
		return {
			at: { x: f.x, y: f.y + CALL_OFF },
			face: { x: benchX(benchEnd(k)), y: 2 },
			pace: 6,
		};
	}
	const o = BREAK_OFFICIALS[2];
	return {
		at: { x: o.x + (k === 0 ? -1 : 1) * BREAK_TALK, y: o.y + BREAK_OUT },
		face: o,
		pace: 5.5,
	};
};
// SOMETHING LOOKED AT AGAIN (see reviews.ts): the one with the ball stands
// with it as over a break; the other two at the monitor, side by side - then
// one of them out in front of the table to say what they have, the other
// behind him.
const lookingAgain = (
	tl: CourtTimeline,
	again: Review,
	s: Shift,
	r: Ref,
	t: number,
): Goal => {
	if (r === s.trail) {
		return withBreakBall(tl, t);
	}
	const k = r === s.lead ? 0 : 1;
	if (t < again.t1) {
		return {
			at: AT_MONITOR[k],
			face: MONITOR,
			eyes: MONITOR,
			by: again.t0 - 250,
			set: true,
		};
	}
	return k === 0
		? { at: TELLS, face: TELLS_TO, eyes: TELLS_TO, set: true }
		: { at: LISTENS, face: TELLS_TO, eyes: TELLS, set: true };
};
// (From the final horn, ms.)
const REFS_OFF = 1200;
// Which end of the floor the ball is given to the officials at, the horn
// gone at `from`.
const ballInRight = (tl: CourtTimeline, from: number): boolean => {
	for (let i = tl.ball.length - 1; i >= 0 && tl.ball[i]!.t0 >= from; i--) {
		const seg = tl.ball[i]!;
		if (seg.kind === "fly" && !("pid" in seg.to) && atLastOfficial(seg.to)) {
			return seg.to.x > COURT_W / 2;
		}
	}
	return true;
};

// Who it is given to: whichever of them has the least way to go to where he
// is to have it, from where he meant to be as the horn went at `from`.
const lastTaker = (
	tl: CourtTimeline,
	plan: Plan,
	from: number,
	right: boolean,
): Ref => {
	const there = lastOfficials(right)[2];
	const way = ([0, 1, 2] as const).map((r) => {
		const { at } = goalOf(tl, plan, r, from);
		return Math.hypot(at.x - there.x, at.y - there.y);
	});
	const by = handInTaker(tl, plan, from);
	if (by !== undefined) {
		// (Not the one who has it from the man who had it: he gives it on.)
		way[by] = Infinity;
	}
	return way.indexOf(Math.min(...way)) as Ref;
};
// Who comes over to the man with it at the horn for it, if one does (see the
// director's lastOfIt): whichever of them is nearest there as it goes.
const handInTaker = (
	tl: CourtTimeline,
	plan: Plan,
	from: number,
): Ref | undefined => {
	const { handIn } = tl;
	if (!handIn) {
		return undefined;
	}
	const way = ([0, 1, 2] as const).map((r) => {
		const { at } = goalOf(tl, plan, r, from);
		return Math.hypot(at.x - handIn.at.x, at.y - handIn.at.y);
	});
	return way.indexOf(Math.min(...way)) as Ref;
};
// (Stood so far back from where he has his hands for it.)
const HANDS_OUT = 0.85;

// ---- where each means to be --------------------------------------------------------------

// Where he means to be, what he is turned to (the play, if it does not say)
// and how fast he goes there at the most.
type Goal = {
	at: Pt;
	face?: Pt;
	pace?: number;
	set?: boolean;
	// There by then, however fast it takes.
	by?: number;
	loose?: number;
	// What he looks at there, if it is one thing.
	eyes?: Pt;
	// Walked to, play dead or not: in no more of a hurry than `by` takes.
	walk?: boolean;
	// Well clear of a man stood here, on the way: round behind him.
	round?: Pt;
};
// HE SEES PLAY COMING: an official looks this far on (steps) at where everybody
// is going, and goes the way that leaves them room - a little slower to let a man
// by in front of him, a step round behind him, out of it while he is stood - chosen
// early, while it is still an easy step. Of all the ways he could go, the one
// nearest the way he means to that keeps clear of them (left in GIVE, ft/s).
const SEES = 7;
// (The room he likes to leave a man, feet; the room he always does - nobody's
// middle nearer his than this, whoever goes by; and what a foot less of the one,
// and of the other, costs him, to a ft/s off the way he means to go.)
const GIVE_ROOM = 3;
const SOLID = 1.6;
const KEPT = 2.1;
const ROOM_COST = 2;
const KEPT_COST = 16;
// (So much less of either for what is a whole look off: it may yet go otherwise.)
const FAR_OFF = 0.65;
// (Nor does he throw himself about: what a ft/s off the way he is going already
// costs, and the most of it in a step.)
const TURN_COST = 0.35;
const BY_TURN = 7;
// (As fast as a man comes at him, about.)
const GIVE_PACE = 20;
// (One going down flat takes up all his own length of the floor: so much
// more of it, from when he can see it coming, this long ahead, ms.)
const DOWN_ROOM = 2.2;
const DOWN_AHEAD = 900;
const goingDown = (tr: Track, t: number): boolean => {
	const a = tr.acts[lastIndex(tr.acts, t + DOWN_AHEAD, (x) => x.t0)];
	return a?.fell !== undefined && t < a.t1;
};
// (Round from the way he means to go, and how much of the pace - at the least
// so fast, ft/s - and how far he would go that way before he thought again.)
const BY_WAYS = Array.from({ length: 16 }, (_, k) => {
	const a = (k * Math.PI) / 8;
	return [Math.cos(a), Math.sin(a)] as const;
});
const BY_PACES = [1, 0.75, 0.5, 0.25, 1.2] as const;
const BY_LEAST = 7;
const BY_FAR = 4;
const GIVE: Pt = { x: 0, y: 0 };
const MET: Pt = { x: 0, y: 0 };
// (The nearest somebody comes to him, going straight from (x0, y0) off him to
// (x1, y1): where from him.)
let nearX = 0;
let nearY = 0;
let nearest = Infinity;
const nears = (x0: number, y0: number, x1: number, y1: number) => {
	const wx = x1 - x0;
	const wy = y1 - y0;
	const ww = wx * wx + wy * wy;
	const u = ww > 1e-4 ? clamp(-(x0 * wx + y0 * wy) / ww, 0, 1) : 0;
	const x = x0 + wx * u;
	const y = y0 + wy * u;
	const d = Math.sqrt(x * x + y * y);
	if (d < nearest) {
		nearest = d;
		nearX = x;
		nearY = y;
	}
};
// WHERE EVERYBODY IS at a step, one after another as they are in tl.tracks: x
// and y, NaN off the floor. The three of them ask the same steps, the next few
// again and again: the last few kept. (`k`: which step.)
const MEN_KEPT = 12;
type Men = { k: Float64Array; at: Float64Array[]; tracks: Track[] };
const menOf = new WeakMap<CourtTimeline, Men>();
const menAt = (tl: CourtTimeline, k: number): Float64Array => {
	const n = tl.tracks.size;
	let men = menOf.get(tl);
	if (!men || men.tracks.length !== n) {
		men = {
			k: new Float64Array(MEN_KEPT).fill(Number.NaN),
			at: Array.from({ length: MEN_KEPT }, () => new Float64Array(n * 2)),
			tracks: [...tl.tracks.values()],
		};
		menOf.set(tl, men);
	}
	const i = ((k % MEN_KEPT) + MEN_KEPT) % MEN_KEPT;
	const at = men.at[i]!;
	if (men.k[i] !== k) {
		men.k[i] = k;
		let o = 0;
		for (const tr of men.tracks) {
			const on = floorSpotTo(tr, k * STEP, MET);
			at[o++] = on ? MET.x : Number.NaN;
			at[o++] = on ? MET.y : Number.NaN;
		}
	}
	return at;
};
const trackOf = (tl: CourtTimeline, i: number): Track =>
	menOf.get(tl)!.tracks[i]!;
// Never out past where an official stands, off the floor - but to the scorer's
// table, and back.
const offX = (x: number) => clamp(x, -2.8, COURT_W + 2.8);
const offY = (y: number, least = -0.9) => clamp(y, least, COURT_H + 1.8);
// Everybody he could meet: where each is at each step he looks at (x, y), and the
// room each is to be left.
const BY_MOST = 13;
const BY = new Float64Array(BY_MOST * 2 * (SEES + 1));
const BY_MORE = new Float64Array(BY_MOST);
// (`left`: how far he has to go, he stops there. `likes`: the room he likes left
// as well as the room he must. `least`: as far off the near side as he may be.
// `set`: where he is to stand whoever is by it - no more room than that leaves.)
const seesComing = (
	tl: CourtTimeline,
	k: number,
	r: Ref,
	p: Pt,
	vx: number,
	vy: number,
	was: Float64Array,
	vel: Float64Array,
	left: number,
	likes: boolean,
	least: number,
	round?: Pt,
	set?: Pt,
) => {
	GIVE.x = vx;
	GIVE.y = vy;
	const secs = (SEES * STEP) / 1000;
	const ux = vel[r * 2]!;
	const uy = vel[r * 2 + 1]!;
	const pace = Math.hypot(vx, vy);
	// (Going to a spot of his own, he pulls up at it: nobody past it matters.)
	const far = set ? left : Math.max(left, BY_FAR);
	const each = 2 * (SEES + 1);
	const reach = GIVE_ROOM + Math.min(far, pace * secs) + GIVE_PACE * secs;
	const now = menAt(tl, k);
	let men = 0;
	for (let i = 0; i < now.length && men < BY_MOST - 3; i += 2) {
		const dx = now[i]! - p.x;
		const dy = now[i + 1]! - p.y;
		// (Nor one off the floor: NaN.)
		if (!(dx * dx + dy * dy <= reach * reach)) {
			continue;
		}
		const o = men * each;
		for (let j = 0; j <= SEES; j++) {
			const then = menAt(tl, k + j);
			// (Off the floor by then: as he was.)
			const from = Number.isNaN(then[i]!) ? undefined : then;
			BY[o + 2 * j] = from ? from[i]! : BY[o + 2 * j - 2]!;
			BY[o + 2 * j + 1] = from ? from[i + 1]! : BY[o + 2 * j - 1]!;
		}
		const by = set
			? Math.hypot(BY[o + 2 * SEES]! - set.x, BY[o + 2 * SEES + 1]! - set.y)
			: KEPT;
		BY_MORE[men++] = goingDown(trackOf(tl, i / 2), k * STEP)
			? DOWN_ROOM
			: Math.min(0, by - KEPT);
	}
	// (The other two, as they were going.)
	for (const q of REFS) {
		if (q === r) {
			continue;
		}
		const o = men * each;
		for (let j = 0; j <= SEES; j++) {
			const at = (Math.min(j, SEES / 2) * STEP) / 1000;
			BY[o + 2 * j] = was[q * EACH]! + vel[q * 2]! * at;
			BY[o + 2 * j + 1] = was[q * EACH + 1]! + vel[q * 2 + 1]! * at;
		}
		BY_MORE[men++] = 0;
	}
	// (And whoever he is to go well round, while he is clear of him.)
	if (round && dist(p, round) > ROUND_MORE + KEPT) {
		const o = men * each;
		for (let j = 0; j <= SEES; j++) {
			BY[o + 2 * j] = round.x;
			BY[o + 2 * j + 1] = round.y;
		}
		BY_MORE[men++] = ROUND_MORE;
	}
	// (What it costs him to go (x, y) a second: the room he leaves each of them,
	// the sooner the more - given up on past `most`.)
	const into = (x: number, y: number, most: number): number => {
		const v = Math.hypot(x, y);
		const until = v > 0.01 ? far / v : Infinity;
		let all = 0;
		for (let m = 0; m < men && all < most; m++) {
			const o = m * each;
			let x0 = p.x - BY[o]!;
			let y0 = p.y - BY[o + 1]!;
			let worst = 0;
			for (let j = 1; j <= SEES; j++) {
				const at = (j * STEP) / 1000;
				const go = Math.min(at, until);
				const x1 = offX(p.x + x * go) - BY[o + 2 * j]!;
				const y1 = offY(p.y + y * go, least) - BY[o + 2 * j + 1]!;
				nearest = Infinity;
				nears(x0, y0, x1, y1);
				const d = nearest - BY_MORE[m]!;
				if (d < GIVE_ROOM) {
					worst = Math.max(
						worst,
						((likes ? (GIVE_ROOM - d) * ROOM_COST : 0) +
							Math.max(0, KEPT - d) * KEPT_COST) *
							(1 - (FAR_OFF * (j - 1)) / SEES),
					);
				}
				x0 = x1;
				y0 = y1;
			}
			all += worst;
		}
		return all;
	};
	const turned = (x: number, y: number) =>
		Math.hypot(x - ux, y - uy) * TURN_COST;
	let best = into(vx, vy, Infinity);
	if (best === 0) {
		return;
	}
	best += turned(vx, vy);
	const go = Math.max(pace, BY_LEAST);
	const dx = pace > 0.1 ? vx / pace : 1;
	const dy = pace > 0.1 ? vy / pace : 0;
	const tries = (x: number, y: number) => {
		if (Math.hypot(x - ux, y - uy) > BY_TURN) {
			return;
		}
		const off = Math.hypot(x - vx, y - vy) + turned(x, y);
		if (off >= best) {
			return;
		}
		const cost = off + into(x, y, best - off);
		if (cost < best) {
			best = cost;
			GIVE.x = x;
			GIVE.y = y;
		}
	};
	tries(0, 0);
	for (const [c, s] of BY_WAYS) {
		for (const q of BY_PACES) {
			tries((dx * c - dy * s) * go * q, (dy * c + dx * s) * go * q);
		}
	}
};
// ROUND WHOEVER IS STOOD ON HIS WAY, not up to him and no further: seesComing
// gives way a step at a time, and every step round a man stood square in front
// of him is further off his way than none. So his next place to make for is the
// first corner of the shortest way there clear of all of them: each has so many
// corners, all round him, as far off as an official keeps from anybody.
const IN_WAY = 1.9;
const STOOD_STILL = 0.5;
const CORNERS = Array.from({ length: 8 }, (_, k) => {
	const a = (k * Math.PI) / 4;
	return [Math.cos(a) * KEPT, Math.sin(a) * KEPT] as const;
});
// (Of those this near the straight way there, no more than so many.)
const IN_WAY_NEAR = 7;
const IN_WAY_MOST = 6;
const STOOD = new Float64Array(IN_WAY_MOST * 2);
// (The room each of them is to be left: less for one he is up against already,
// or is to end up by.)
const LEAVES = new Float64Array(IN_WAY_MOST);
// (Clear of the first `n` of STOOD, going straight from a to b.)
const clearWay = (n: number, a: Pt, b: Pt): boolean => {
	for (let i = 0; i < n; i += 2) {
		nearest = Infinity;
		nears(
			a.x - STOOD[i]!,
			a.y - STOOD[i + 1]!,
			b.x - STOOD[i]!,
			b.y - STOOD[i + 1]!,
		);
		if (nearest < LEAVES[i / 2]!) {
			return false;
		}
	}
	return true;
};
// (And how far it is that way, the whole of it.)
let allWay = 0;
const pastMen = (tl: CourtTimeline, k: number, p: Pt, to: Pt): Pt => {
	const long = dist(p, to);
	allWay = long;
	if (long < THERE) {
		return to;
	}
	const now = menAt(tl, k);
	const then = menAt(tl, k + SEES);
	let n = 0;
	for (let i = 0; i < now.length && n < STOOD.length; i += 2) {
		const x = now[i]!;
		const y = now[i + 1]!;
		if (
			Math.abs(x - then[i]!) < STOOD_STILL &&
			Math.abs(y - then[i + 1]!) < STOOD_STILL
		) {
			nearest = Infinity;
			nears(p.x - x, p.y - y, to.x - x, to.y - y);
			if (nearest < IN_WAY_NEAR) {
				LEAVES[n / 2] = Math.min(
					IN_WAY,
					Math.hypot(p.x - x, p.y - y) - 0.01,
					Math.hypot(to.x - x, to.y - y) - 0.01,
				);
				STOOD[n++] = x;
				STOOD[n++] = y;
			}
		}
	}
	if (clearWay(n, p, to)) {
		return to;
	}
	// (`way`: how far to there, by the nearest found yet; `first`: the corner
	// that goes by.)
	const spots: { at: Pt; way: number; first: Pt; done: boolean }[] = [];
	for (let i = 0; i < n; i += 2) {
		for (const [x, y] of CORNERS) {
			const at = { x: STOOD[i]! + x, y: STOOD[i + 1]! + y };
			if (clearWay(n, at, at)) {
				spots.push({
					at,
					way: clearWay(n, p, at) ? dist(p, at) : Infinity,
					first: at,
					done: false,
				});
			}
		}
	}
	for (;;) {
		let from: (typeof spots)[number] | undefined;
		let least = Infinity;
		for (const q of spots) {
			const way = q.way + dist(q.at, to);
			if (!q.done && way < least) {
				least = way;
				from = q;
			}
		}
		if (!from) {
			return to;
		}
		if (clearWay(n, from.at, to)) {
			allWay = least;
			return from.first;
		}
		from.done = true;
		for (const q of spots) {
			const way = from.way + dist(from.at, q.at);
			if (!q.done && way < q.way && clearWay(n, from.at, q.at)) {
				q.way = way;
				q.first = from.first;
			}
		}
	}
};
// (Where he is at t moved clear of anybody going by then, whatever he is
// doing: as they go from half a step before to half a step after.)
const offMen = (tl: CourtTimeline, k: number, q: Pt) => {
	const men = menAt(tl, k);
	const reach = SOLID + GIVE_PACE / 8;
	for (let o = 0; o < men.length; o += 2) {
		let x = q.x - men[o]!;
		let y = q.y - men[o + 1]!;
		if (!(x * x + y * y <= reach * reach)) {
			continue;
		}
		const tr = trackOf(tl, o / 2);
		nearest = Infinity;
		for (const at of [-STEP / 2, STEP / 2]) {
			if (floorSpotTo(tr, k * STEP + at, MET)) {
				nears(x, y, q.x - MET.x, q.y - MET.y);
			}
		}
		if (nearest >= SOLID) {
			continue;
		}
		if (nearest < 0.05) {
			// (Right through him: off to the side of his way.)
			const d = Math.hypot(q.x - MET.x - x, q.y - MET.y - y) || 1;
			[x, y] = [-(q.y - MET.y - y) / d, (q.x - MET.x - x) / d];
		} else {
			x = nearX / nearest;
			y = nearY / nearest;
		}
		q.x += x * (SOLID - nearest);
		q.y += y * (SOLID - nearest);
	}
};
const postAt = (posts: Post[], t: number): Post | undefined => {
	const p = posts[lastIndex(posts, t, (x) => x.t0)];
	return p && t < p.t1 ? p : undefined;
};
// (Whether it is on its way out to where it is held over a break, or there, or only
// just gone from there.)
const breakBallAt = (tl: CourtTimeline, t: number): boolean => {
	const of = hasIn(tl);
	const h = of[lastIndex(of, t - OFF_HIM, (x) => x.to) + 1];
	return h !== undefined && atBreak(h.at) && t >= (h.in?.t0 ?? h.from);
};
const goalOf = (tl: CourtTimeline, plan: Plan, r: Ref, t: number): Goal => {
	const s = shiftAt(plan, t);
	const beat = beatAt(tl, t);
	const type = beat?.type;
	const { handIn } = tl;
	if (
		type === "gameOver" &&
		handIn &&
		t > beat!.actionStart &&
		t < handIn.t1 &&
		r === handInTaker(tl, plan, beat!.actionStart)
	) {
		const { at, face } = handIn;
		const d = Math.hypot(face.x - at.x, face.y - at.y) || 1;
		return {
			at: {
				x: at.x - ((face.x - at.x) / d) * HANDS_OUT,
				y: at.y - ((face.y - at.y) / d) * HANDS_OUT,
			},
			face,
			pace: RUN,
		};
	}
	if (type === "gameOver" && t >= beat!.actionStart + REFS_OFF) {
		// The game over, the three of them off the floor together, straight
		// away - over by the near corner, out of the way of the handshakes, at
		// the end the ball is given to them.
		const right = ballInRight(tl, beat!.actionStart);
		const taker = lastTaker(tl, plan, beat!.actionStart, right);
		const k = r === taker ? 2 : r === (taker === 0 ? 1 : 0) ? 0 : 1;
		return { at: lastOfficials(right)[k], pace: k === 2 ? RUN : 9 };
	}
	const again = reviewAt(tl, t);
	if (again && (!inBreak(again) || t < again.over)) {
		return lookingAgain(tl, again, s, r, t);
	}
	const team = setFor(tl, plan, t);
	const shot = arenaShotAt(tl, t);
	if (
		(shot &&
			shot !== tl.shots[0] &&
			(shot.kind === "wide" || shot.kind === "crowd") &&
			type !== "gameOver") ||
		(type === "timeout" && t >= beat!.actionStart)
	) {
		// (The one at the line with the ball for a free throw stays there
		// with it.)
		return r === s.lead && withOfficial(tl, t, team)
			? { at: lineAdmin(team) }
			: overBreak(tl, s, r, t);
	}
	// (The one with the ball from a break stays there with it till he gives
	// it up.)
	if (r === s.trail && breakBallAt(tl, t)) {
		return withBreakBall(tl, t);
	}
	const post = postAt(plan.posts[r], t);
	if (post) {
		return post;
	}
	const X = (depth: number) => (attackDir(team) > 0 ? COURT_W - depth : depth);
	const strong = (y: number) => COURT_H / 2 - s.side * y;
	const line = lineFor(plan, t);
	if (
		type === "ft" ||
		type === "missFt" ||
		(line && t >= line.t0 + LINE_SEES + r * 150)
	) {
		// AT THE LINE the lead bounces the shooter the ball from the lane - and
		// once it is in his hands steps out of it to the end line: for good
		// after the last of them, otherwise back in for the ball as the shot
		// comes down.
		if (r === s.lead) {
			const ball = toHimAt(tl, t, team);
			return beat &&
				handedOver(tl, t, team, line ? line.t0 : beat.preStart) &&
				(lastFreeThrow(tl, t) || (ball ?? beat.end) - t > LINE_BACK)
				? { at: { x: X(-1.6), y: strong(11.5) } }
				: {
						at: lineAdmin(team),
						face: spot(team, FT_SHOOTER_DEPTH, COURT_H / 2),
						set: true,
						...(ball === undefined ? {} : { by: ball - LINE_READY }),
					};
		}
		// The other two there before the shooter has it, and stood there while
		// he does.
		const has = !line && !withOfficial(tl, t, team);
		const gives = has ? undefined : givenAt(tl, t, team);
		return {
			at: linePlace(r === s.trail ? "trail" : "slot", s.side, team),
			walk: true,
			round: shooterSpot(team),
			...(has ? { loose: LINE_NEAR } : {}),
			...(gives === undefined ? {} : { by: gives - LINE_SET }),
		};
	}
	if (type === "jumpBall") {
		const toss = nextFx(tl, beat!.preStart, "toss");
		const tosser = r === tosserAt(tl, t);
		const c = toss?.at ?? CENTER;
		if (toss && t < toss.t + (tosser ? TOSS_STAYS_MS : 150)) {
			// Straight out to the middle of it, there before they have closed
			// in round him, in good time to throw it up - or to be given the
			// ball, if one of them brings it out. (The game's opening tip: out
			// there with it from the first.) The other two by a sideline each,
			// one up toward either end.
			if (tosser) {
				const sent =
					beat === tl.beats[0]
						? undefined
						: tossBallSent(tl, beat!.preStart, toss.at);
				return {
					at: { x: c.x, y: c.y + TOSS_BESIDE },
					face: { x: c.x, y: 0 },
					set: true,
					walk: true,
					by: sent ?? toss.t - TOSS_WIND - TOSS_READY,
				};
			}
			const ahead = r === s.lead ? 1 : -1;
			return {
				at: {
					x: c.x + ahead * attackDir(team) * TOSS_WATCH,
					y: ahead * s.side > 0 ? 0.9 : COURT_H + 1.2,
				},
			};
		}
		// The ball up, the man who threw it straight back out from between
		// them - out of the way of their arms going up - before he goes on to
		// his place.
		if (toss && tosser && t < toss.t + TOSS_BACK_MS) {
			return {
				at: tossedOut(tl, toss),
				face: c,
			};
		}
	}
	return { at: clearOf(tl, t, inPlay(tl, plan, s, r, t)) };
};

// ROUND A MAN, not by him: how near an official on his way somewhere passes
// the shooter's spot (feet). His next place to make for: where he is going,
// if the straight way there is clear of it, or else out along the edge of it,
// behind him - away from the basket.
const ROUND = 14;
// (So much of it on top of the room he keeps from anybody: see seesComing.)
const ROUND_MORE = 10;
const wayRound = (p: Pt, to: Pt, c: Pt): Pt => {
	const x = c.x - p.x;
	const y = c.y - p.y;
	const d = Math.hypot(x, y);
	const long = dist(p, to);
	if (long < 0.5 || d < 0.1) {
		return to;
	}
	const ux = (to.x - p.x) / long;
	const uy = (to.y - p.y) / long;
	const along = x * ux + y * uy;
	const off = Math.abs(x * uy - y * ux);
	if (along <= 0 || along >= long || off >= ROUND) {
		return to;
	}
	const back = c.x < COURT_W / 2 ? 1 : -1;
	// (Inside it: straight out behind.)
	if (d <= ROUND + 0.1) {
		return { x: p.x + back * 6 + ux * 3, y: p.y + uy * 3 };
	}
	const edge = Math.sqrt(d * d - ROUND * ROUND);
	const cos = edge / d;
	const sin = ROUND / d;
	const [ax, ay] = [(x * cos - y * sin) / d, (x * sin + y * cos) / d];
	const [bx, by] = [(x * cos + y * sin) / d, (-x * sin + y * cos) / d];
	return ax * back > bx * back
		? { x: p.x + ax * edge, y: p.y + ay * edge }
		: { x: p.x + bx * edge, y: p.y + by * edge };
};

// ---- on their way there ------------------------------------------------------------------

// Where each is, which way he faces and what he looks at, a step at a time -
// and run through on a curve between, so all of it changes as he goes, at
// any frame rate.
const STEP = 250;
// How hard he goes after his place (a second); how fast at the most in play
// (feet a second: officials on film run 18 up the floor); and how quickly he
// gets going and pulls up (feet a second, a second) for a few steps over,
// and flat out.
const GAIN = 1.8;
const RUN = 19;
const ACCEL = [7, 16] as const;
// (As hard as he pulls up, turning off a way this fast across his own: ft/s.)
const SWINGS = 5;
// With play stopped he walks - no slower than this, nor quicker than it
// takes to be there by the time play is on again (as long as he has less so
// much, s), up to DEAD_RUN.
const WALK = 4.7;
const DEAD_SPARE = 0.7;
const DEAD_RUN = 15;
// (Near enough where he means to be, he stands.)
const THERE = 0.3;
// (One who is not to be moved off his place gives way till he is this near
// it, feet - and goes round whoever is on his way till he is there.)
const SET_NEAR = 6;
const SET_THERE = 1.5;
// HOW FAST HE TURNS (of the way he has to go a step; radians a step at the
// most) - and past so far round, on the way he was turning already.
const TURNS = 0.55;
const TURN_MOST = 1;
const TURN_ON = 2.5;
// He faces the play: between the ball and the middle of what is in front of
// the rim, so much of the way to the one. On his way somewhere he turns to
// go there: from the first of these paces to the second (feet a second) - in
// play, watching it; and with it dead.
const FACE_BALL = 0.7;
const FACE_GO = [7, 11] as const;
const FACE_GO_DEAD = [2, 4] as const;
// His eyes: on the ball most of the time, else on the men in front of him -
// looked round to, so long at a time (ms).
const EYES_EVERY = 1700;
const EYES_OFF = 0.3;

// (x, y, yaw, eyes) for each of the three.
const EACH = 4;
type RefRun = {
	// The step it works out next, and where they are as of the one before.
	k: number;
	at: Float64Array;
	vel: Float64Array;
	turning: Float64Array;
	// The next camera cut to pass.
	ci: number;
	// Starting afresh: everyone where the play has them.
	fresh: boolean;
};
type RefPath = {
	out: (Float64Array | undefined)[];
	runs: RefRun[];
	cuts: number[];
	n: number;
};
// How far ahead (steps) a run goes on to rather than a fresh start, and how
// far short of where it is wanted one starts: a jump ahead - on to the next
// key play, joining late - is worked out from ten seconds short of where it
// lands, not every step of what it jumped. (This near steps already worked
// out, a run still behind them goes on into them: whoever plans ahead over
// where they join is told the one way through it.)
const JUMP = 40;
const WARM = 40;
const JOINS = 12;
const MEETS = 0.3;
const MEETS_TURN = 0.2;
const refPaths = new WeakMap<CourtTimeline, RefPath>();
const refRunFrom = (track: RefPath, k: number): RefRun => {
	let ci = 0;
	while (ci < track.cuts.length && track.cuts[ci]! <= k * STEP) {
		ci++;
	}
	return {
		k,
		at: new Float64Array(EACH * 3),
		vel: new Float64Array(2 * 3),
		turning: new Float64Array(3),
		ci,
		fresh: true,
	};
};
const refStep = (tl: CourtTimeline, track: RefPath, run: RefRun) => {
	const { cuts } = track;
	const t = run.k * STEP;
	const dt = STEP / 1000;
	const plan = planFor(tl, t, t + STEP * 2);
	let cut = run.fresh;
	while (run.ci < cuts.length && cuts[run.ci]! <= t) {
		cut ||= cuts[run.ci]! > t - STEP;
		run.ci++;
	}
	run.fresh = false;
	run.k++;
	const was = run.at;
	const at = new Float64Array(EACH * 3);
	const { vel, turning } = run;
	const ball = ballSpot(tl, t);
	const team = setFor(tl, plan, t);
	const d = plan.dead[lastIndex(plan.dead, t, (x) => x.t0)];
	const dead = d && t < d.t1 ? d : undefined;
	const hoop = spot(team, 12, COURT_H / 2);
	for (const r of REFS) {
		const i = r * EACH;
		const v = r * 2;
		const goal = goalOf(tl, plan, r, t);
		const move = moveAt(plan.moves[r], t + STEP);
		const p = cut ? goal.at : { x: was[i]!, y: was[i + 1]! };
		const over = goal.round ? wayRound(p, goal.at, goal.round) : goal.at;
		const next = cut ? over : pastMen(tl, t / STEP - 1, p, over);
		const way = cut ? dist(p, over) : allWay;
		const dx = next.x - p.x;
		const dy = next.y - p.y;
		const gap = Math.hypot(dx, dy);
		const left =
			dist(p, goal.at) < (goal.loose ?? 0) ? 0 : way + dist(over, goal.at);
		let vx = 0;
		let vy = 0;
		if (!cut) {
			const most = Math.min(
				goal.pace ?? RUN,
				dead || goal.walk
					? clamp(
							(left * 1.3) /
								Math.max(
									0.3,
									((goal.by ?? dead?.t1 ?? t + 60_000) - t) / 1000 - DEAD_SPARE,
								),
							goal.pace ?? WALK,
							DEAD_RUN,
						)
					: RUN,
			);
			// (A few steps over, taken easily; the length of the floor, not. No
			// faster than he can pull up from by the time he gets there.)
			const accel =
				ACCEL[0] + (ACCEL[1] - ACCEL[0]) * smooth01((left - 5) / 14);
			const go =
				left < THERE
					? 0
					: Math.min(left * GAIN, most, Math.sqrt(2 * accel * left));
			let ax = (left > 0 ? (dx / gap) * go : 0) - vel[v]!;
			let ay = (left > 0 ? (dy / gap) * go : 0) - vel[v + 1]!;
			const a = Math.hypot(ax, ay);
			// (Pulling up as hard as it takes - and out of the way he was going
			// across where he means to go: turned to it, not swung round it.)
			const across =
				left > 0 ? Math.abs(vel[v]! * dy - vel[v + 1]! * dx) / gap : 0;
			const cap =
				(go < Math.hypot(vel[v]!, vel[v + 1]!)
					? ACCEL[1]
					: accel + (ACCEL[1] - accel) * smooth01(across / SWINGS)) * dt;
			if (a > cap) {
				ax *= cap / a;
				ay *= cap / a;
			}
			vx = vel[v]! + ax;
			vy = vel[v + 1]! + ay;
			// (Not the one with the ball among the two going up for it, nor at
			// the line handing it over: on his way in, only the room he must.)
			if (!goal.set || left > SET_THERE) {
				seesComing(
					tl,
					t / STEP - 1,
					r,
					p,
					vx,
					vy,
					was,
					vel,
					left,
					!goal.set || left > SET_NEAR,
					Math.min(-0.9, goal.at.y, p.y),
					goal.round,
					goal.set ? goal.at : undefined,
				);
				vx = GIVE.x;
				vy = GIVE.y;
			}
		}
		vel[v] = vx;
		vel[v + 1] = vy;
		// (Nor through anybody.)
		const to0 = { x: p.x + vx * dt, y: p.y + vy * dt };
		if (!cut) {
			offMen(tl, t / STEP, to0);
		}
		const x = offX(to0.x);
		const y = offY(to0.y, Math.min(-0.9, goal.at.y, p.y));
		at[i] = x;
		at[i + 1] = y;
		// (Held there, he is not still going that way.)
		if (x !== to0.x) {
			vel[v] = 0;
		}
		if (y !== to0.y) {
			vel[v + 1] = 0;
		}
		const here = { x, y };
		const heed = heedAt(plan.heeds[r], t + STEP);
		const to = heed && heedSpot(tl, heed, t);
		const thrown = thrownFrom(tl, r, t);
		const eyes =
			thrown ??
			goal.eyes ??
			to ??
			eyesOn(tl, plan, r, t, here, ball, hoop, dead !== undefined);
		const pace = Math.hypot(vx, vy);
		const [lo, hi] = dead ? FACE_GO_DEAD : FACE_GO;
		const face =
			move?.yaw ??
			turnToward(
				yawTo(
					here,
					thrown ??
						goal.face ??
						(to && dead ? to : undefined) ??
						lerp(hoop, ball, FACE_BALL),
				),
				Math.atan2(vy, vx),
				move || thrown ? 0 : smooth01((pace - lo) / (hi - lo)),
			);
		const look = yawTo(here, eyes);
		if (cut) {
			at[i + 2] = face;
			at[i + 3] = look;
			turning[r] = 0;
			continue;
		}
		let turn = wrap(face - was[i + 2]!);
		if (Math.abs(turn) > TURN_ON && turning[r]! * turn < 0) {
			turn += Math.sign(turning[r]!) * Math.PI * 2;
		}
		const by = clamp(turn * TURNS, -TURN_MOST, TURN_MOST);
		turning[r] = Math.abs(by) > 0.05 ? by : 0;
		at[i + 2] = was[i + 2]! + by;
		at[i + 3] = was[i + 3]! + wrap(look - was[i + 3]!) * 0.8;
	}
	run.at = at;
	return at;
};
// (Who is talking to him.)
const heedAt = (heeds: Heed[], t: number): Heed | undefined =>
	heeds.findLast((h) => t >= h.t0 && t < h.t1);
const heedSpot = (tl: CourtTimeline, h: Heed, t: number): Pt =>
	typeof h.of === "number" ? whereIs(tl, h.of, t) : h.of;
const eyesOn = (
	tl: CourtTimeline,
	plan: Plan,
	r: Ref,
	t: number,
	here: Pt,
	ball: Pt,
	hoop: Pt,
	dead: boolean,
): Pt => {
	const k = Math.floor(t / EYES_EVERY + r * 0.41);
	if (unit(k, 31 + r) > (dead ? EYES_OFF * 2 : EYES_OFF)) {
		return ball;
	}
	// (The men off the ball in front of him: the one nearest, or the paint.)
	let best = hoop;
	let near = 26;
	for (const [pid, tr] of tl.tracks) {
		const p = floorSpotOf(tr, t);
		if (!p || dist(p, ball) < 5) {
			continue;
		}
		const d = dist(p, here) + 9 * unit(k, pid);
		if (d < near) {
			near = d;
			best = p;
		}
	}
	return best;
};
const meets = (a: Float64Array, b: Float64Array): boolean =>
	REFS.every((r) => {
		const i = r * EACH;
		return (
			Math.hypot(a[i]! - b[i]!, a[i + 1]! - b[i + 1]!) < MEETS &&
			Math.abs(wrap(a[i + 2]! - b[i + 2]!)) < MEETS_TURN
		);
	});
// Step `want` worked out: by the run that has got nearest it, if one is
// near enough, or one started afresh a little short of it. A run that
// catches up with steps a fresh start already worked out goes on over them
// till it has the officials where they had them - no jump where they meet.
const refFill = (tl: CourtTimeline, track: RefPath, want: number) => {
	const { out, runs } = track;
	for (let guard = 0; guard < 8; guard++) {
		const have = out[want] !== undefined;
		let run: RefRun | undefined;
		for (const q of runs) {
			if (
				q.k <= want &&
				want - q.k <= JUMP &&
				(!have || out[q.k] !== undefined || want - q.k <= JOINS) &&
				(!run || q.k > run.k)
			) {
				run = q;
			}
		}
		if (!run) {
			if (have) {
				return;
			}
			run = refRunFrom(track, Math.max(0, want - WARM));
			runs.push(run);
		}
		while (run.k <= want) {
			const was = out[run.k];
			const at = refStep(tl, track, run);
			if (was && meets(was, at)) {
				runs.splice(runs.indexOf(run), 1);
				break;
			}
			out[run.k - 1] = at;
			if (run.k >= track.n) {
				runs.splice(runs.indexOf(run), 1);
				break;
			}
			if (out[run.k] === undefined) {
				// (Where the run it went on over had got to: this one goes on
				// from here for it.)
				for (let j = runs.length - 1; j >= 0; j--) {
					if (runs[j] !== run && runs[j]!.k === run.k) {
						runs.splice(j, 1);
					}
				}
			}
		}
	}
};
const refAt = (tl: CourtTimeline, track: RefPath, k: number): Float64Array => {
	if (track.out[k] === undefined || track.runs.length > 1) {
		refFill(tl, track, k);
	}
	return track.out[k]!;
};
// Where one of them is at t: x and y, the way he faces, the way he looks -
// left in HERE. (Read many times a frame, his steps planned off it.)
const HERE = new Float64Array(EACH);
const mix = (
	r: Ref,
	a: Float64Array,
	b: Float64Array,
	c: Float64Array,
	wa: number,
	wc: number,
	first: number,
	last: number,
) => {
	const i = r * EACH;
	for (let j = first; j < last; j++) {
		const m = b[i + j]!;
		let da = a[i + j]! - m;
		let dc = c[i + j]! - m;
		if (j >= 2) {
			da = wrap(da);
			dc = wrap(dc);
		}
		HERE[j] = m + da * wa + dc * wc;
	}
};
const refPathOf = (tl: CourtTimeline): RefPath => {
	let track = refPaths.get(tl);
	if (!track) {
		track = {
			out: [],
			runs: [],
			cuts: cameraCuts(tl),
			n: Math.ceil(tl.end / STEP) + 2,
		};
		refPaths.set(tl, track);
	}
	return track;
};
// (Only where he is, or only the way he faces, if that is all that is asked:
// `first` and `last` of those.)
const refHere = (
	tl: CourtTimeline,
	r: Ref,
	t: number,
	first = 0,
	last = EACH,
): void => {
	const track = refPathOf(tl);
	// Through his steps on a curve: half way between each two of them at the
	// half steps, and round the step between, so his speed and the way he
	// goes change as he goes rather than all at once at each step.
	const s0 = t / STEP - 0.5;
	const g = clamp(Math.floor(s0), 0, track.n - 3);
	const u = clamp(s0 - g, 0, 1);
	// (The picture cutting anywhere in it: from one step to the next, and
	// settled at once where it cuts, not slid there.)
	const cut = lastCut(tl, (g + 2) * STEP);
	if (cut > g * STEP || s0 < 0) {
		const h = clamp(Math.floor(t / STEP), 0, track.n - 2);
		const a = refAt(tl, track, h);
		const b = refAt(tl, track, h + 1);
		const at = lastCut(tl, (h + 1) * STEP);
		const v =
			at > h * STEP ? (t < at ? 0 : 1) : clamp((t - h * STEP) / STEP, 0, 1);
		mix(r, a, a, b, 0, v, first, last);
		return;
	}
	const a = refAt(tl, track, g);
	const b = refAt(tl, track, g + 1);
	const c = refAt(tl, track, g + 2);
	mix(r, a, b, c, 0.5 * (1 - u) * (1 - u), 0.5 * u * u, first, last);
};
// Where the three of them are at t (see officials.test.ts, the camera).
export const officialsAt = (tl: CourtTimeline, t: number): Pt[] =>
	REFS.map((r) => {
		refHere(tl, r, t, 0, 2);
		return { x: HERE[0]!, y: HERE[1]! };
	});
export const officialsPlanAt = (tl: CourtTimeline, t: number): Shift =>
	shiftAt(planFor(tl, t, t + STEP), t);

// ---- the ball in their hands ----------------------------------------------------------------

// THE BALL AN OFFICIAL HAS IS IN HIS HANDS, as a player's is in his. The game
// sends it to where he is to have it (a spot `near` picks out) and on from
// there: `in`, on its way to him; `held`; `out`, just gone from him. Where he
// really is by then, and how his hands have it, is his own - and that is
// where it goes, stays and leaves from (see inHisHands), wherever the game
// was told.
type Stay = {
	is: "in" | "held" | "out";
	// The spot; and when it gets to him, or left him.
	at: Pt3;
	t: number;
	// What it comes in by, or goes out by.
	seg?: FlySeg;
};
type FlySeg = Extract<BallSeg, { kind: "fly" }>;
// (How long after it is gone from him his hands are still coming off it, ms.)
const OFF_HIM = 700;

// WHOSE IT IS: where the ball is an official's to have as of t - at the line
// the lead's; over a break the trail's; the game over, his at that end; the
// one's who has it to hand in.
const hisToHave = (
	tl: CourtTimeline,
	plan: Plan,
	r: Ref,
	t: number,
): ((p: BallEnd) => boolean)[] => {
	const out: ((p: BallEnd) => boolean)[] = [];
	const s = shiftAt(plan, t);
	const beat = beatAt(tl, t);
	const type = beat?.type;
	if (type === "gameOver") {
		const t0 = beat!.actionStart;
		if (r === lastTaker(tl, plan, t0, ballInRight(tl, t0))) {
			out.push((q) => !("pid" in q) && atLastOfficial(q));
		}
		if (tl.handIn && r === handInTaker(tl, plan, t0)) {
			out.push(inHands(tl.handIn.at));
		}
	} else if ((type === "ft" || type === "missFt") && r === s.lead) {
		out.push(nearBall(offenseAt(tl, t)));
	} else if (r === s.trail) {
		out.push(atBreak);
	}
	const ball = postAt(plan.posts[r], t)?.ball;
	if (ball) {
		out.push(inHands(ball));
	}
	return out;
};
// EVERY TIME ONE OF THEM HAS IT, from when it gets to his hands till it is gone
// from them: the one time all through, whatever the game is at meanwhile. (Looked
// at afresh each frame, it was his only as long as the moment was one that gives it
// to him - a free throw missed with a sub before the next, the ball just back to
// him: his hands were at his sides in the frame after he caught it.)
type Has = {
	at: Pt3;
	// It gets to him, by `in`; it goes from him, by `out`. (Neither: it is there
	// from the first, or taken from there.)
	from: number;
	to: number;
	in?: FlySeg;
	out?: FlySeg;
	// Whose it is, once it is asked: nobody's.
	r?: Ref | -1;
};
type AllHas = { n: number; of: Has[] };
const allHas = new WeakMap<CourtTimeline, AllHas>();
// (As high off the floor as anybody has it in his hands.)
const IN_HAND = [2, 8] as const;
const couldHave = (p: BallEnd): p is Pt3 =>
	!("pid" in p) && p.z > IN_HAND[0] && p.z < IN_HAND[1];
const hasIn = (tl: CourtTimeline): Has[] => {
	const kept = allHas.get(tl);
	if (kept?.n === tl.ball.length) {
		return kept.of;
	}
	const of: Has[] = [];
	let on: Has | undefined;
	const ends = (t: number, out?: FlySeg) => {
		if (on) {
			on.to = t;
			on.out = out;
			of.push(on);
			on = undefined;
		}
	};
	for (const seg of tl.ball) {
		const still = on && inHands(on.at);
		if (seg.kind === "rest") {
			if (!still?.(seg.at)) {
				ends(seg.t0);
				if (couldHave(seg.at)) {
					on = { at: seg.at, from: seg.t0, to: Infinity };
				}
			}
		} else if (seg.kind === "fly") {
			if (still?.(seg.from)) {
				// (From there to there: it has not gone.)
				if (still(seg.to)) {
					continue;
				}
				ends(seg.t0, seg);
			} else {
				ends(seg.t0);
				if (couldHave(seg.from)) {
					of.push({ at: seg.from, from: seg.t0, to: seg.t0, out: seg });
				}
			}
			if (couldHave(seg.to)) {
				on = { at: seg.to, from: seg.t1, to: Infinity, in: seg };
			}
		} else {
			ends(seg.t0);
		}
	}
	ends(Infinity);
	allHas.set(tl, { n: tl.ball.length, of });
	return of;
};
// (By when he got it - or, nobody's then, when it goes. Not thrown to him, it is there
// in his hands as the next of the game begins: by that one, not by what was before it.)
const whose = (tl: CourtTimeline, h: Has): Ref | -1 => {
	if (h.r === undefined) {
		h.r = -1;
		for (const t of h.in
			? [h.from - 1, h.from + 1, h.to - 1]
			: h.out
				? [h.to - 1, h.to + 1]
				: [h.from + 1, h.to - 1, h.from - 1]) {
			if (!Number.isFinite(t)) {
				continue;
			}
			const plan = planFor(tl, t, t + STEP * 2);
			const beat = beatAt(tl, t);
			const r =
				beat?.type === "jumpBall" &&
				atCircle(nextFx(tl, beat.preStart, "toss")?.at)(h.at)
					? tosserAt(tl, t)
					: REFS.find((q) =>
							hisToHave(tl, plan, q, t).some((near) => near(h.at)),
						);
			if (r !== undefined) {
				h.r = r;
				break;
			}
		}
	}
	return h.r;
};
// What of it is his as of about t: from so long before he gets it to so long after
// it is gone.
const HAS_BEFORE = 1000;
const HAS_AFTER = 1000;
const hasAbout = (tl: CourtTimeline, r: Ref, t: number): Has[] => {
	const of = hasIn(tl);
	const out: Has[] = [];
	// (In the order they end: each ends before the next begins.)
	for (
		let i = lastIndex(of, t - HAS_AFTER, (h) => h.to) + 1;
		i < of.length;
		i++
	) {
		const h = of[i]!;
		if (Math.min(h.from, h.in?.t0 ?? Infinity) > t + HAS_BEFORE) {
			break;
		}
		if (whose(tl, h) === r) {
			out.push(h);
		}
	}
	return out;
};
const stayAt = (has: Has[], t: number): Stay | undefined => {
	const on = has.find((h) => t >= h.from && t < h.to);
	if (on) {
		return { is: "held", at: on.at, t: on.from };
	}
	const next = has.find((h) => h.in && t >= h.in.t0 && t < h.in.t1);
	if (next) {
		return { is: "in", at: next.at, t: next.from, seg: next.in };
	}
	const gone = has.findLast((h) => h.out && t >= h.to && t < h.to + OFF_HIM);
	return gone && { is: "out", at: gone.at, t: gone.to, seg: gone.out };
};
// THROWN TO HIM, he is turned to whoever throws it - from a moment before it
// goes till he has it: where from.
const TURNS_FOR = 700;
const thrownFrom = (tl: CourtTimeline, r: Ref, t: number): Pt | undefined => {
	const seg = hasAbout(tl, r, t).find(
		(h) => h.in && t <= h.in.t1 && h.in.t0 < t + TURNS_FOR,
	)?.in;
	return (
		seg && ("pid" in seg.from ? whereIs(tl, seg.from.pid, seg.t0) : seg.from)
	);
};
// How far his hands have it from the spot the game has it at, as it gets to
// him by a throw, and as it leaves him by one: worked out once each. (By the game:
// how he has it as it leaves him goes by how long he has had it.)
type Hands = { in?: Pt3; out?: Pt3 };
const handsAt = new WeakMap<CourtTimeline, WeakMap<BallSeg, Hands>>();
const NOT_OFF: Pt3 = { x: 0, y: 0, z: 0 };
// How far the ball is from where the game has it at t: all the way in his
// hands (`st`, him then) while he has it; thrown to him, over to them as it
// comes, and out of them, over to where it is going - at a steady pace, so it
// falls as any thrown ball does.
const inHisHands = (
	tl: CourtTimeline,
	t: number,
	refs: CrewMember[],
	stay: Stay,
	st: PlayerState,
	m: CrewMember,
	r: Ref,
): Pt3 | undefined => {
	const { is, at, seg } = stay;
	if (is === "held") {
		// (Read off him as he is posed, with it in his hands.)
		const h = heldBall({ ...st, holding: true }, bodyOf(m.hgt, m.weight));
		return { x: h.x - at.x, y: h.y - at.y, z: h.z - at.z };
	}
	// (A bounce pass out of them: over as it gets to the man it is for, on up off the
	// floor. Tipped on from up in the air: over by there.)
	let till = seg;
	if (is === "out" && seg && seg.by === undefined) {
		const k = lastIndex(tl.ball, t, (b) => b.t0);
		const next = tl.ball[k] === seg ? tl.ball[k + 1] : tl.ball[k];
		till = next?.kind === "fly" && next.t0 <= seg.t1 + 1 ? next : seg;
	}
	if (!seg || !till || t >= till.t1) {
		return undefined;
	}
	let game = handsAt.get(tl);
	if (!game) {
		game = new WeakMap();
		handsAt.set(tl, game);
	}
	let kept = game.get(seg);
	if (!kept) {
		kept = {};
		game.set(seg, kept);
	}
	let off = kept[is];
	if (!off) {
		// (As he has it at that moment, whatever else becomes of it then: got
		// and given straight on, where it came to him by and where it goes
		// from are the one place, neither worked out from the other.)
		const ball: RefsBall = { had: at, r };
		refStates(tl, (is === "in" ? seg.t1 : seg.t0) - 0.01, refs, ball);
		off = ball.off ?? NOT_OFF;
		kept[is] = off;
	}
	const u = (t - seg.t0) / (till.t1 - seg.t0);
	const w = is === "in" ? u : 1 - u;
	return { x: off.x * w, y: off.y * w, z: off.z * w };
};
// How far his hands are closed on it, coming or going (all the way, held).
const closedAt = (stay: Stay, t: number): number =>
	stay.is === "in"
		? smooth01((t - stay.t + GRIP_MS) / GRIP_MS)
		: letGo("hold", t - stay.t);
// The bounce pass in to the shooter: how long before it leaves his hands it
// starts, and how long after his arms are out after it (ms) - and from there down to
// his sides, as his walk has them, over as long as an arm takes to come down.
const PASS_WIND = 120;
const PASS_OUT = 100;
const PASS_DOWN = 360;
// (Into it out of how he held it, and into how he holds it once caught: ms.)
const PASS_EASE = 200;
const CATCH_EASE = 220;
// (Straight out of his hands, no load to it: see quickPass in passHands.ts.)
const flicked = (u: number) => atClock(quickPass(), u);
// An official with the ball: his hands out to it as it comes, holding it, and giving
// it up, off a bounce or thrown - each over the one before, the last of them the most
// of him. All of it by how long it is to go or since, so nothing of it begins or ends
// half way through, however quick it is given and had again.
const CATCH_OUT = 200;
const handing = (
	has: Has[],
	t: number,
): { anim: AnimName; phase: number; w: number }[] => {
	const out: ReturnType<typeof handing> = [];
	for (const h of has) {
		// (Gone from him so long, ms: before that, less than nothing.)
		const gone = t - h.to;
		// (His hands on it all the time he has it, whatever the rest are at; and
		// his throw all the way in by when it goes.)
		if (t >= h.from && gone < 0) {
			out.push({ anim: "hold", phase: loopPhase("hold", t, 0), w: 1 });
		}
		if (h.in) {
			const had = t - h.from;
			const w =
				smooth01((had + CATCH_OUT + EASE) / EASE) *
				(1 - smooth01(had / CATCH_EASE));
			if (w > 0 && gone < 0) {
				out.push({
					anim: "catch",
					phase: clamp((had + CATCH_OUT) / 350, 0, 1),
					w,
				});
			}
		}
		if (h.out && gone < PASS_OUT + PASS_DOWN) {
			const begun = Math.max(
				h.in ? h.from : -Infinity,
				h.to - PASS_WIND - PASS_EASE,
			);
			const into = Math.max(1, Math.min(PASS_EASE, h.to - begun));
			const w =
				smooth01((t - begun) / into) *
				(1 - smooth01((gone - PASS_OUT) / PASS_DOWN));
			if (w > 0) {
				out.push({
					anim: "pid" in h.out.to ? "pass" : "passBounce",
					phase: flicked(
						clamp(gone + PASS_WIND, 0, PASS_OUT + PASS_WIND) / 300,
					),
					w,
				});
			}
		}
	}
	return out;
};

// ---- all of him ------------------------------------------------------------------------------

// Into a signal, out of it and from one to the next, over so long (ms).
const EASE = 260;
const moveAt = (moves: Move[], t: number): Move | undefined => {
	const m = moves[lastIndex(moves, t, (x) => x.t0)];
	return m && t < m.t1 ? m : undefined;
};
const phaseOf = (m: Move, t: number) =>
	ANIMS[m.anim].kind === "act"
		? clamp((t - m.t0) / (m.t1 - m.t0), 0, 1)
		: loopPhase(m.anim, t - m.t0, 0);

// STOOD ABOUT, his arms hang - and now and then he has his hands on his
// hips, or folded, or behind him: one thing or another for a while, each of
// them on his own clock. Seldom with the ball in play; the ball dead, half
// the time. Never on the move: let go of as he goes (feet a second).
const HABIT_EVERY = 7000;
const HABIT_IN = 0.12;
const HABIT_EASE = 500;
const HABIT_PACE = [1.2, 2.6] as const;
const HABITS: AnimName[] = [
	"handsBack",
	"hips",
	"handsBack",
	"crossed",
	"hips",
];
// (`dead`: how dead the ball is, 0 to 1 - out of what he has his hands at in play
// into what he has them at then, and back, as it is.)
const habitsAt = (
	r: Ref,
	t: number,
	dead: number,
): { anim: AnimName; w: number }[] => {
	const x = t / HABIT_EVERY + r * 0.43;
	const k = Math.floor(x);
	const on = unit(k, 41 + r);
	if (on > 0.6) {
		return [];
	}
	const u = x - k;
	const w = smooth01(
		(Math.min(u - HABIT_IN, 1 - u) * HABIT_EVERY) / HABIT_EASE,
	);
	const which = unit(k, 51 + r);
	const inPlay = on > 0.2 ? undefined : HABITS[Math.floor(which * 3)]!;
	const stopped = HABITS[Math.floor(which * HABITS.length)]!;
	return [
		...(inPlay === stopped
			? [{ anim: stopped, w }]
			: [
					...(inPlay ? [{ anim: inPlay, w: w * (1 - dead) }] : []),
					{ anim: stopped, w: w * dead },
				]),
	].filter((x) => x.w > 0);
};
// How dead the ball is at t (see Dead), over as long as a habit takes.
const deadness = (plan: Plan, t: number): number => {
	let most = 0;
	for (
		let i = lastIndex(plan.dead, t, (x) => x.t0);
		i >= 0 && t < plan.dead[i]!.t1 + HABIT_EASE;
		i--
	) {
		const { t0, t1 } = plan.dead[i]!;
		most = Math.max(
			most,
			smooth01((t - t0) / HABIT_EASE) * (1 - smooth01((t - t1) / HABIT_EASE)),
		);
	}
	return most;
};

// (From this pace his hands are a runner's.)
const RUNS = 9;
type Walks = { of: Walker[]; at?: number };
const walkers = new WeakMap<CourtTimeline, Walks>();
// (And as they are at a moment about to be cut to - see officialsAhead -, on
// steps of their own till it is.)
const walkersNext = new WeakMap<CourtTimeline, Walks & { at: number }>();
const walksOf = (tl: CourtTimeline, refs: CrewMember[]): Walker[] =>
	refs.map((m, i) => {
		const r = i as Ref;
		return walkerOf({
			pid: m.pid,
			inches: inchesTall(m),
			spot: (t, out) => {
				refHere(tl, r, t, 0, 2);
				out.x = HERE[0]!;
				out.y = HERE[1]!;
			},
			yaw: (t) => {
				refHere(tl, r, t, 2, 3);
				return HERE[2]!;
			},
		});
	});
// (Cut to, not gone on to: past the moment, and not from just before it.)
const NEXT_MS = 1000;
const walkersOf = (
	tl: CourtTimeline,
	refs: CrewMember[],
	t: number,
): Walker[] => {
	const same = (x: Walks) =>
		x.of.length === refs.length && x.of.every((w, i) => w.pid === refs[i]!.pid);
	let list = walkers.get(tl);
	const next = walkersNext.get(tl);
	if (next && t >= next.at && t - next.at < NEXT_MS) {
		walkersNext.delete(tl);
		const was = list?.at;
		if (
			same(next) &&
			(was === undefined || next.at - was > NEXT_MS || was > t)
		) {
			list = next;
			walkers.set(tl, list);
		}
	}
	if (!list || !same(list)) {
		list = { of: walksOf(tl, refs) };
		walkers.set(tl, list);
	}
	list.at = t;
	return list.of;
};
// THE OFFICIALS AT A MOMENT ABOUT TO BE CUT TO (see scene.ts cutAhead), a little
// at a time: where they have been the last ten seconds or so to be there, a share of it
// each, then each one's steps. (All of it in the frame cut to was a third as
// much again as the ten men in it, and none of it worked out ahead: 30 to 60 ms
// on Alex's iPhone, 12-24.)
const WARM_SHARES = 6;
export const officialsAhead = (
	tl: CourtTimeline,
	t: number,
	crew: CrewMember[],
): (() => void)[] => {
	const refs = crew.filter((m) => m.role === "ref");
	if (refs.length === 0) {
		return [];
	}
	const next: Walks & { at: number } = { of: walksOf(tl, refs), at: t };
	return [
		() => {
			planFor(tl, t, t + STEP * 2);
		},
		...Array.from({ length: WARM_SHARES }, (_, i) => () => {
			const track = refPathOf(tl);
			const to = Math.min(track.n - 1, Math.floor(t / STEP) + 2);
			// (From as far back as his first step there would have it from.)
			const first = Math.floor(stepsFrom(tl, t) / STEP - 0.5);
			const from = clamp(first - WARM, 0, to);
			if (
				track.out[to] === undefined &&
				!track.runs.some((q) => q.k >= from && q.k <= to)
			) {
				track.runs.push(refRunFrom(track, from));
			}
			refAt(
				tl,
				track,
				Math.round(from + ((to - from) * (i + 1)) / WARM_SHARES),
			);
		}),
		...next.of.map((w, i) => () => {
			walkingAt(tl, w, t);
			if (i === next.of.length - 1) {
				walkersNext.set(tl, next);
			}
		}),
	];
};
const inchesTall = (m: CrewMember): number => bodyOf(m.hgt, m.weight).H * 12;

// What he has his arms at, over his walking, the last of these the most of
// him: how far into each (0 to 1).
type Doing = {
	anim: AnimName;
	phase: number;
	w: number;
	mirror?: true;
	// The ball in his hands in it.
	held?: true;
	// His legs in it too, stood for it: not only his arms.
	legs?: true;
};
// The ball, told by one of them having it, or having it coming - see
// inHisHands: `off`, set to how far it is from where the play has it. `had`:
// the spot one of them has it at as of then, held.
export type RefsBall = { off?: Pt3; had?: Pt3; r?: Ref };
export const refStates = (
	tl: CourtTimeline,
	t: number,
	refs: CrewMember[],
	ball?: RefsBall,
): PlayerState[] => {
	const plan = planFor(tl, t, t + STEP * 2);
	const beat = beatAt(tl, t);
	const type = beat?.type;
	const toss =
		type === "jumpBall" ? nextFx(tl, beat!.preStart, "toss") : undefined;
	const tosser = toss && tosserAt(tl, t);
	const dead = deadness(plan, t);
	const who = walkersOf(tl, refs, t);
	return refs.map((m, i) => {
		const r = i as Ref;
		const walk = walkingAt(tl, who[i]!, t);
		refHere(tl, r, t);
		// (Him where his weight on his steps has him: see evaluate.ts weighsOn.)
		const p = {
			x: HERE[0]! + (walk.goes?.onX ?? 0),
			y: HERE[1]! + (walk.goes?.onY ?? 0),
		};
		const yaw = HERE[2]!;
		const eyes = HERE[3]!;
		const doing: Doing[] = [];
		// (How much of him is free to look round at the play.)
		let watches = 1;

		for (const habit of habitsAt(r, t, dead)) {
			const w =
				habit.w *
				(1 -
					smooth01(
						(walk.pace - HABIT_PACE[0]) / (HABIT_PACE[1] - HABIT_PACE[0]),
					));
			if (w > 0) {
				doing.push({
					anim: habit.anim,
					phase: loopPhase(habit.anim, t, r * 0.37),
					w,
				});
			}
		}
		// (The one he is making, out of the one before it - or that one going
		// down.)
		const moves = plan.moves[r];
		const j = lastIndex(moves, t, (x) => x.t0);
		for (const x of [moves[j - 1], moves[j]]) {
			if (!x || t > x.t1 + EASE) {
				continue;
			}
			const next = x === moves[j] ? undefined : moves[j];
			const chained = next !== undefined && next.t0 - x.t1 < 1;
			const w =
				smooth01((t - x.t0) / EASE) *
				(chained ? 1 : 1 - smooth01((t - x.t1) / EASE));
			doing.push({
				anim: x.anim,
				phase: phaseOf(x, Math.min(t, x.t1 - 1)),
				w,
				...(x.mirror ? { mirror: true } : {}),
			});
			if (x.yaw !== undefined) {
				watches *= 1 - w;
			}
		}
		// The ball his: at the line, over a break, the game over, his to hand
		// in - or, a jump ball, held out between the two of them, then thrown
		// up.
		const has = hasAbout(tl, r, t);
		const had = ball?.had;
		const stay: Stay | undefined = had
			? r === ball.r
				? { is: "held", at: had, t }
				: undefined
			: stayAt(has, t);
		// (Thrown up by him, that is no pass.)
		const tosses =
			toss !== undefined &&
			r === tosser &&
			t < toss.t - TOSS_WIND + TOSS_ARM + EASE
				? t - toss.t + TOSS_WIND
				: -1;
		if (tosses < 0) {
			for (const x of handing(has, t)) {
				doing.push({ ...x, held: true });
				watches *= 1 - x.w;
			}
		}
		if (toss && tosses >= 0) {
			doing.length = 0;
			// (His till it leaves his hand: out of both, up onto the one.)
			const his = t < toss.t ? ({ held: true } as const) : {};
			if (t < toss.t) {
				doing.push({
					anim: "hold",
					phase: loopPhase("hold", t, 0),
					w: 1,
					...his,
				});
			}
			doing.push({
				anim: "toss",
				phase: clamp(tosses / TOSS_ARM, 0, 1),
				w: smooth01(tosses / EASE) * (1 - smooth01((tosses - TOSS_ARM) / EASE)),
				...(walk.pace < STOOD_FTPS ? { legs: true as const } : {}),
				...his,
			});
			watches = 0;
		}

		// Each over the one before, his walking under them all: his legs that,
		// whatever his arms are at.
		const base: AnimName = walk.pace > RUNS ? "run" : "walk";
		const phase = (t / 1000) * (base === "run" ? 1.5 : 0.95);
		const legs: Stride = { anim: base, phase, w: 1 };
		let from: Blend | undefined;
		let anim: AnimName = base;
		let now = phase;
		let mirror: true | undefined;
		let held: true | undefined;
		let legged = false;
		for (const x of doing) {
			if (x.w <= 0) {
				continue;
			}
			const under: Blend = {
				anim,
				phase: now,
				w: 1 - x.w,
				paced: true,
				...(anim === base || legged ? {} : { stride: legs }),
				...(mirror ? { mirror } : {}),
				...(held ? { held } : {}),
				...(from ? { from } : {}),
			};
			held = x.held;
			from = x.w < 1 ? under : undefined;
			anim = x.anim;
			now = x.phase;
			mirror = x.mirror;
			legged = x.legs === true;
		}
		// His head round to what he looks at, as far as a neck goes.
		const rel = wrap(eyes - yaw);
		const a = (Math.abs(rel) * 180) / Math.PI;
		const look =
			Math.sign(rel) *
			Math.min(a, LOOK_MOST) *
			(a <= LOOK_BACK ? 1 : Math.max(0, (180 - a) / (180 - LOOK_BACK))) *
			watches;
		const st: PlayerState = {
			pid: m.pid,
			team: 0,
			shown: true,
			x: p.x,
			y: p.y,
			z: 0,
			yaw,
			anim,
			phase: now,
			moving: walk.pace > 1.5,
			...(walk.feet
				? { feet: walk.feet, ride: walk.ride, goes: walk.goes }
				: {}),
			...(walk.clock ? { clock: walk.clock } : {}),
			...(anim === base || legged ? {} : { stride: legs }),
			...(mirror ? { mirror } : {}),
			...(Math.abs(look) > 0.5 ? { look } : {}),
			...(from ? { from } : {}),
		};
		if (stay) {
			if (stay.is === "held") {
				st.holding = true;
			} else {
				const grip = closedAt(stay, t);
				if (grip > 0) {
					st.grip = grip;
				}
			}
			if (ball) {
				// (Given by one of them to another: from the one's hands, over
				// to the other's.)
				const off = inHisHands(tl, t, refs, stay, st, m, r);
				const was = ball.off;
				ball.off =
					off && was
						? { x: was.x + off.x, y: was.y + off.y, z: was.z + off.z }
						: (off ?? was);
			}
		}
		return st;
	});
};
