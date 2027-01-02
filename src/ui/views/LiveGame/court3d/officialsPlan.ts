import {
	beatAt,
	ballSpot,
	clamp,
	comesDown,
	dist,
	lastIndex,
	lerp,
	nextFx,
	shotFrom,
	unit,
} from "./crewSense.ts";
import type { BallEnd, CourtTimeline, Fx } from "./director.ts";
import { offenseAt, whereIs } from "./evaluate.ts";
import {
	attackDir,
	COURT_H,
	COURT_W,
	atBreakOfficial,
	atThrowIn,
	endX,
	FT_LINE_DEPTH,
	FT_OFFICIAL,
	FT_SHOOTER_DEPTH,
	ftOfficialBall,
	type Pt,
	type Pt3,
	RIM_Z,
	type Side,
	spot,
	throwInOfficial,
} from "./geometry.ts";
import type { AnimName } from "./poses.ts";
import {
	ASIDE_COACH,
	type Aside,
	asidesOf,
	asksUntil,
	WORD_HIS,
	inBreak,
	OFF_TO,
	type Review,
	TELLS,
	TELLS_TO,
	type Word,
	WORD_LEAD,
	wordAt,
} from "./reviews.ts";

// WHAT EACH OF THE THREE OFFICIALS IS DOING, all game: who is the lead, the
// trail and the slot, and which side of the floor the two of them are on;
// who has each whistle, what he signals and where he goes to report it; who
// has the throw-in, the free throws, the ball over a timeout.
//
// None of it is in the play-by-play. It is worked out off the game as it was
// staged, going on from moment to moment as a crew does (the mechanics, as
// NBA crews work them; where they stand and how much of the time, measured
// off broadcast film - see officials.ts): each thing the game does - a
// possession, a shot, a whistle - is somebody's, by where they are then.
// The same every time it is read: begun at the last long stop before it is
// wanted, where a crew starts afresh.

export type Ref = 0 | 1 | 2;
// Who is where, from t on. The lead on the end line and the trail behind the
// play work one side of the floor (`side`: 1 the table's, y 0; -1 the near
// one), the slot the other.
export type Shift = {
	t: number;
	lead: Ref;
	trail: Ref;
	slot: Ref;
	side: 1 | -1;
};
// Somewhere he goes and stands, whatever his place in the play is: turned to
// `face`, if it says; no faster than `pace` on the way.
export type Post = {
	t0: number;
	t1: number;
	at: Pt;
	face?: Pt;
	pace?: number;
	// There by then, however fast it takes; and the ball he has there.
	by?: number;
	// Near enough there, within so far of it: he stays where he is.
	loose?: number;
	ball?: Pt3;
	// Well clear of the shooter's spot on the way (see ROUND in officials.ts).
	round?: Pt;
};
// Something he signals. (`yaw`: turned so to make it. `mirror`: with his
// left.)
export type Move = {
	anim: AnimName;
	t0: number;
	t1: number;
	yaw?: number;
	mirror?: true;
};
// (A man; or a team's coach, at a spot.)
export type Heed = { t0: number; t1: number; of: number | Pt };
// Play stopped, from the whistle till the ball is live again (as far as the
// officials go: thrown in and caught, or theirs to hand the shooter).
// (`line`: free throws to come of it, for them.)
export type Dead = { t0: number; t1: number; line?: Side };

export type Plan = {
	from: number;
	// Worked out through this moment.
	upTo: number;
	shifts: Shift[];
	posts: [Post[], Post[], Post[]];
	moves: [Move[], Move[], Move[]];
	// Who he looks to while they talk to him.
	heeds: [Heed[], Heed[], Heed[]];
	dead: Dead[];
	// Yet to come of what has begun: when, and what then.
	later: { t: number; run: () => void }[];
	// No possession changes who is where till then: they are set for it.
	setTill: number;
	// How long the ball has been over on the slot's side (ms).
	weak: number;
};

const TICK = 250;
const TABLE = -Math.PI / 2;
export const REFS = [0, 1, 2] as const;

// ---- when play is on again ---------------------------------------------------------

const offFloor = (p: Pt) =>
	p.x < 0 || p.x > COURT_W || p.y < 0 || p.y > COURT_H;
export const atLine = (p: BallEnd, team: Side): boolean => {
	const ball = ftOfficialBall(team);
	return !("pid" in p) && Math.hypot(p.x - ball.x, p.y - ball.y) < 0.6;
};
// When the one with the ball at the line next gives it to the shooter.
export const givenAt = (
	tl: CourtTimeline,
	t: number,
	team: Side,
): number | undefined => {
	for (
		let i = Math.max(
			0,
			lastIndex(tl.ball, t, (s) => s.t0),
		);
		i < tl.ball.length && tl.ball[i]!.t0 < t + LINE_AHEAD;
		i++
	) {
		const s = tl.ball[i]!;
		if (s.kind === "fly" && s.t0 >= t && atLine(s.from, team)) {
			return s.t0;
		}
	}
	return undefined;
};
export const LINE_AHEAD = 15_000;
type Resume = {
	kind: "in" | "line" | "on";
	t: number;
	off: number;
	at: Pt;
	// Handed in by an official: the ball in his hands there, and when it
	// gets to him.
	ball?: Pt3;
	has?: number;
	// Given to him by the one who had it over a break (see hasThrowIn).
	fromBreak?: boolean;
	// Whose free throws they are, and when he gives the shooter the ball.
	line?: { team: Side; gives: number };
};
const RESUME_MOST = 45_000;
// (Thrown in from as near the line as this, feet, he is as good as off it.
// And no pass in play so soon after the whistle, ms.)
const IN_FROM = 5.5;
const ON_LEAST = 1500;
const byLine = (p: Pt) =>
	Math.min(p.x, COURT_W - p.x, p.y, COURT_H - p.y) < IN_FROM;
// Whether he only bounces it on his way to give it to an official, or to the
// man taking it out: the ball still dead.
const givesItUp = (tl: CourtTimeline, i: number): boolean => {
	const next = tl.ball.slice(i + 1, i + 12).find((s) => s.kind !== "hold");
	return (
		next?.kind === "fly" &&
		(next.dead === true ||
			(!("pid" in next.to) &&
				(atThrowIn(next.to) ||
					atBreakOfficial(next.to) ||
					atLine(next.to, 0) ||
					atLine(next.to, 1))))
	);
};
// The ball live again after t: thrown in from off the floor (`off`, as it
// leaves his hands; `t`, as it is caught), in the official's hands at the
// line - or, neither, on again where it stopped.
const resumeAfter = (tl: CourtTimeline, t: number): Resume | undefined => {
	let given: Pick<Resume, "ball" | "has" | "fromBreak"> = {};
	for (
		let j = Math.max(
			0,
			lastIndex(tl.ball, t, (s) => s.t0),
		);
		j < tl.ball.length;
		j++
	) {
		const s = tl.ball[j]!;
		if (s.t0 > t + RESUME_MOST) {
			break;
		}
		if (s.t0 < t) {
			continue;
		}
		if (
			s.kind === "hold" &&
			s.style !== "hold" &&
			s.t0 > t + ON_LEAST &&
			!givesItUp(tl, j)
		) {
			return { kind: "on", t: s.t0, off: s.t0, at: whereIs(tl, s.pid, s.t0) };
		}
		if (s.kind !== "fly") {
			continue;
		}
		if (atLine(s.to, 0) || atLine(s.to, 1)) {
			const team = atLine(s.to, 0) ? 0 : 1;
			const gives = givenAt(tl, s.t1, team) ?? s.t1;
			return {
				kind: "line",
				t: s.t1,
				off: s.t0,
				at: s.to as Pt,
				line: { team, gives },
			};
		}
		if (!("pid" in s.to) && atThrowIn(s.to)) {
			given = {
				ball: s.to,
				has: s.t1,
				fromBreak: !("pid" in s.from) && atBreakOfficial(s.from),
			};
		}
		// (Straight to him, or off a bounce.)
		const n = tl.ball[j + 1];
		if (
			"pid" in s.from &&
			("pid" in s.to ||
				(s.to.z < 1 && n?.kind === "fly" && "pid" in n.to && n.t0 - s.t1 < 1))
		) {
			const t1 = "pid" in s.to ? s.t1 : n!.kind === "fly" ? n!.t1 : s.t1;
			const at = whereIs(tl, s.from.pid, s.t0);
			if (offFloor(at)) {
				return { kind: "in", t: t1, off: s.t0, at, ...given };
			}
			if (!s.dead && s.t0 > t + ON_LEAST) {
				return { kind: byLine(at) ? "in" : "on", t: t1, off: s.t0, at };
			}
		}
	}
	return undefined;
};

// ---- where a crew starts afresh -------------------------------------------------------

// (`over`: the break over, for a timeout. `toss`: who throws it up, a jump
// ball.)
type Start = { t: number; jump: boolean; over: number; toss?: Ref };
const startsOf = new WeakMap<CourtTimeline, Start[]>();
const starts = (tl: CourtTimeline): Start[] => {
	let list = startsOf.get(tl);
	if (!list) {
		list = [{ t: 0, jump: tl.beats[0]?.type === "jumpBall", over: 0 }];
		for (const b of tl.beats) {
			const jump = b.type === "jumpBall";
			const t = b.type === "timeout" ? b.actionStart : b.preStart;
			if (
				t > 0 &&
				(jump ||
					b.type === "period" ||
					b.type === "overtime" ||
					// (Free throws still to come after it: the one with the ball
					// at the line stays there with it.)
					(b.type === "timeout" && resumeAfter(tl, t)?.kind !== "line"))
			) {
				list.push({ t, jump, over: b.type === "timeout" ? b.end : t });
			}
		}
		for (const [i, s] of list.entries()) {
			if (s.jump) {
				const before = list[i - 1];
				s.toss = before ? (before.toss ?? trailFrom(before)) : TOSSER;
			}
		}
		startsOf.set(tl, list);
	}
	return list;
};
// WHO THROWS UP A JUMP BALL: the one who has the ball. Out of a break, that is
// the one who had it by the table through it (the trail: see withBreakBall in
// officials.ts) - he walks out to the circle with it. The game's first tip:
// this one.
const TOSSER: Ref = 2;
export const tosserAt = (tl: CourtTimeline, t: number): Ref => {
	const all = starts(tl);
	return (
		all[
			Math.max(
				0,
				lastIndex(all, t, (s) => s.t),
			)
		]!.toss ?? TOSSER
	);
};
const drawn = (s: Start) => unit(Math.round(s.t / 100), 7);
const trailFrom = (s: Start) => Math.floor(drawn(s) * 3) as Ref;
// (At a jump ball the other two are out by a sideline each, one up toward
// either end: whoever's end it is tipped to has the lead, on his own side.
// The one who threw it up is on the far side from the table: behind the ball
// if that is the lead's side, the slot if it isn't.)
const startShift = (tl: CourtTimeline, s: Start): Shift => {
	if (s.toss !== undefined) {
		const toss = s.toss;
		const others = REFS.filter((r) => r !== toss) as [Ref, Ref];
		const [near, far] = drawn(s) < 0.5 ? others : [others[1], others[0]];
		const nearsEnd = unit(Math.round(s.t / 100), 9) < 0.5 ? 1 : -1;
		return attackDir(offenseAt(tl, setTillOf(tl, s))) === nearsEnd
			? { t: s.t, lead: near, trail: toss, slot: far, side: -1 }
			: { t: s.t, lead: far, trail: near, slot: toss, side: 1 };
	}
	const trail = trailFrom(s);
	const [a, b] = REFS.filter((r) => r !== trail) as [Ref, Ref];
	return unit(Math.round(s.t / 100), 8) < 0.5
		? { t: s.t, lead: a, trail, slot: b, side: 1 }
		: { t: s.t, lead: b, trail, slot: a, side: 1 };
};
const setTillOf = (tl: CourtTimeline, s: Start): number => {
	if (s.jump) {
		const toss = nextFx(tl, s.t, "toss");
		return toss ? toss.t + 600 : s.t;
	}
	return s.t === 0 ? 0 : (resumeAfter(tl, s.over)?.off ?? s.over);
};
// Whose free throws the ball is dead for at t, if it is for some.
export const lineFor = (plan: Plan, t: number): Dead | undefined => {
	const d = plan.dead[lastIndex(plan.dead, t, (x) => x.t0)];
	return d?.line !== undefined && t < d.t1 ? d : undefined;
};
// (Whose end the lead is set for till then - and with free throws to come,
// from the whistle on, the end they are at.)
export const setFor = (tl: CourtTimeline, plan: Plan, t: number): Side =>
	lineFor(plan, t)?.line ?? offenseAt(tl, Math.max(t, plan.setTill));

// ---- whose it is ---------------------------------------------------------------------

export const shiftAt = (plan: Plan, t: number): Shift =>
	plan.shifts[
		Math.max(
			0,
			lastIndex(plan.shifts, t, (s) => s.t),
		)
	]!;
// How far P is from the end line `team` goes at, and how far over from the
// middle of the floor it is toward the side the lead and the trail are on.
export const depthOf = (team: Side, p: Pt) =>
	attackDir(team) > 0 ? COURT_W - p.x : p.x;
export const strongOf = (side: 1 | -1, p: Pt) =>
	side > 0 ? COURT_H / 2 - p.y : p.y - COURT_H / 2;

// Whose whistle it is, `team` with the ball: the lead has the paint and the
// end line, the other two the floor in front of them each side of it - and
// the trail all that is behind the play.
const LEAD_DEEP = 12;
const LEAD_OVER = -7;
const whoseCall = (s: Shift, p: Pt, team: Side, out: boolean): Ref => {
	const depth = depthOf(team, p);
	const strong = strongOf(s.side, p);
	if (depth > COURT_W / 2) {
		return s.trail;
	}
	if (out && depth <= 0) {
		return s.lead;
	}
	if (!out && (depth < 5 || (depth < LEAD_DEEP && strong > LEAD_OVER))) {
		return s.lead;
	}
	return strong >= 0 ? s.trail : s.slot;
};
// About where each would be in the play (see officials.ts for where he is).
const spotOf = (tl: CourtTimeline, s: Shift, r: Ref, team: Side, p: Pt): Pt => {
	const x = (depth: number) => (attackDir(team) > 0 ? COURT_W - depth : depth);
	const y = (strong: number) => COURT_H / 2 - s.side * strong;
	return r === s.lead
		? { x: x(-2), y: y(14) }
		: r === s.trail
			? { x: x(clamp(depthOf(team, p) + 9, 27, 80)), y: y(23) }
			: { x: x(19), y: y(-23) };
};

// THE THREE OF THEM AT FREE THROWS: the lead under the basket, the ball in
// his hands; the trail well back, on his side of the floor; the slot by the
// line, a few steps in off the other sideline.
const LINE_TRAIL = 28.5;
const LINE_TRAIL_IN = 2.6;
const LINE_IN = 4.5;
export const linePlace = (
	role: "lead" | "trail" | "slot",
	side: 1 | -1,
	team: Side,
): Pt =>
	role === "lead"
		? spot(team, ...FT_OFFICIAL)
		: role === "trail"
			? spot(
					team,
					LINE_TRAIL,
					COURT_H / 2 - side * (COURT_H / 2 - LINE_TRAIL_IN),
				)
			: spot(team, FT_LINE_DEPTH, COURT_H / 2 + side * (COURT_H / 2 - LINE_IN));

export const shooterSpot = (team: Side): Pt =>
	spot(team, FT_SHOOTER_DEPTH, COURT_H / 2);

const busyAt = (plan: Plan, r: Ref, t: number): boolean =>
	plan.moves[r].some((m) => m.t1 > t) ||
	plan.posts[r].some((p) => p.t0 <= t && p.t1 > t);

// Whatever he was at over as of t, what was to come of it with it.
const endAt = (list: { t0: number; t1: number }[], t: number) => {
	while (list.length > 0 && list.at(-1)!.t0 >= t) {
		list.pop();
	}
	const last = list.at(-1);
	if (last && last.t1 > t) {
		last.t1 = t;
	}
};
// He signals these from t0 on, one after another - whatever he was at cut
// short there. Till when.
type Say = [AnimName, number, Pick<Move, "yaw" | "mirror">?];
const say = (plan: Plan, r: Ref, t0: number, what: Say[]): number => {
	const moves = plan.moves[r];
	endAt(moves, t0);
	let t = t0;
	for (const [anim, ms, how] of what) {
		moves.push({ anim, t0: t, t1: t + ms, ...how });
		t += ms;
	}
	return t;
};
const post = (plan: Plan, r: Ref, p: Post) => {
	const posts = plan.posts[r];
	endAt(posts, p.t0);
	posts.push(p);
};
// An arm straight out the way the play goes, turned as he stands: the table
// side's out to the floor, the near side's to the table.
const wayOf = (at: Pt, team: Side): Pick<Move, "yaw" | "mirror"> => {
	const yaw = at.y < COURT_H / 2 ? Math.PI / 2 : TABLE;
	return attackDir(team) > 0 === yaw > 0 ? { yaw, mirror: true } : { yaw };
};

// ---- the whistle -----------------------------------------------------------------------

// THE STOP - a fist for a foul, an open hand for anything else - then what it
// was, then whose ball. How long each (ms).
const STOP_MS = 750;
const WHAT_MS = 950;
const WAY_MS = 900;
// The official with a foul comes this near it (feet), no more than so far,
// as he makes it his: then over toward the table to report it, clear of
// everybody - as far as he has the time to, before play is on again - turned
// to it, who and what and how many.
const CLOSE_TO = 6.5;
const CLOSE_MOST = 7;
const REPORT_Y = 7.5;
const REPORT_ALONG = 15;
const REPORT_PACE = 11;
const REPORT_MS = 1900;
const SHOTS_MS = 850;
// (With so long to spare to get back to the play, ms, or before the shooter
// is given the ball; and before a word with the man he called it on.)
const WORD_SPARE = 500;
const REPORT_SPARE = 500;

const shiftTo = (plan: Plan, s: Shift) => {
	plan.shifts.push({ ...s, t: Math.max(s.t, plan.shifts.at(-1)!.t) });
	plan.weak = 0;
};
// THE ONE WHO CALLED A FOUL GOES TABLE SIDE after it, the trail there: the
// one who was takes his place.
const callerToTable = (plan: Plan, r: Ref, t: number) => {
	const s = plan.shifts.at(-1)!;
	const was = s.trail;
	const to = { ...s, t, trail: r, side: 1 as const };
	if (s.lead === r) {
		to.lead = was;
		// (The free throws are his now, or the end line: whatever he had on as
		// the trail - a word with a coach - is over.)
		endAt(plan.posts[was], t);
		endAt(plan.moves[was], t);
		endAt(plan.heeds[was], t);
	} else if (s.slot === r) {
		to.slot = was;
	}
	// (Whoever has his place now has what goes with it - the ball at the line,
	// say: done with what he was at, a word with a coach.)
	if (was !== r) {
		endAt(plan.posts[was], t);
		endAt(plan.heeds[was], t);
	}
	shiftTo(plan, to);
};
// FREE THROWS TO COME, they are where they belong for them BEFORE THE SHOOTER
// HAS THE BALL, all three - the one with it waits on the other two. So who
// goes where is settled as the call is made, not once it is reported: the
// one who called it table side, behind the play, as ever, if that leaves
// everybody the time to get where he is to be; if not, whichever way it does -
// the least walking of those. (Their paces at it, feet a second; there with
// so long to spare, ms; how much a second late, and his not going table side,
// count for, in feet of walking.)
const LINE_PACE = 9;
const LINE_SPARE = 500;
const LINE_OFF = 500;
const LINE_LATE = 200;
const LINE_NOT_TABLE = 60;
const forTheLine = (
	plan: Plan,
	who: Ref,
	from: (r: Ref) => Pt,
	t: number,
	// The one with the call on his way from there, all but the walk of it
	// taking him so long (ms).
	caller: { from: Pt; takes: number },
	line: { team: Side; gives: number },
): Shift => {
	const was = shiftAt(plan, t);
	const [a, b] = REFS.filter((r) => r !== who) as [Ref, Ref];
	let best: Shift | undefined;
	let least = Infinity;
	for (const side of [1, -1] as const) {
		for (const his of ["trail", "slot"] as const) {
			for (const [lead, other] of [
				[a, b],
				[b, a],
			] as const) {
				const s: Shift = {
					t,
					lead,
					trail: his === "trail" ? who : other,
					slot: his === "slot" ? who : other,
					side,
				};
				let cost = his === "trail" && side > 0 ? 0 : LINE_NOT_TABLE;
				for (const r of REFS) {
					const role = r === lead ? "lead" : r === s.trail ? "trail" : "slot";
					const far = dist(
						r === who ? caller.from : from(r),
						linePlace(role, side, line.team),
					);
					const takes =
						r === who
							? caller.takes + (far / REPORT_PACE) * 1000
							: LINE_OFF + (far / LINE_PACE) * 1000;
					const late = takes - (line.gives - LINE_SPARE - t);
					cost += far + (Math.max(0, late) / 1000) * LINE_LATE;
				}
				if (cost < least) {
					least = cost;
					best = s;
				}
			}
		}
	}
	return best ?? was;
};
// Each to his new place, whatever he had on as he was done with - but for
// the one still making the call.
const takePlaces = (plan: Plan, to: Shift, who: Ref) => {
	const was = plan.shifts.at(-1)!;
	const roles = ["lead", "trail", "slot"] as const;
	for (const role of roles) {
		const r = to[role];
		if (r !== who && was[role] !== r) {
			endAt(plan.posts[r], to.t);
			endAt(plan.moves[r], to.t);
			endAt(plan.heeds[r], to.t);
		}
	}
	shiftTo(plan, to);
};
// Somebody has the throw-in: whoever's place is nearest it, stood by the man
// taking it out - and a hand chopped down as it is touched: the clock on.
// (Nearer than the one with the call by more than this, it is his, feet.)
const BUSY_FAR = 6;
const ITS_HIS = 26;
const CHOP_BEFORE = 600;
const CHOP_MS = 1100;
// (Not yet gone to his place for what comes next so soon after a whistle, ms.)
const STILL_THERE = 8000;
// (The other team's ball by the whistle, some of the time: lost this long
// before it, ms.)
const LOST_BEFORE = 600;
// Off to where he hands it in from so long before he has it (ms).
const HAND_IN_MS = 3200;
const hasThrowIn = (
	tl: CourtTimeline,
	plan: Plan,
	t: number,
	r: Resume,
	not?: Ref,
	// The one with the call still to finish making it, till then.
	busy?: { who: Ref; till: number },
) => {
	// (Where each is: at his place in what comes next, or, given it soon after
	// the whistle, still by the one he had in the play before.)
	const blown = (plan.dead.at(-1)?.t0 ?? -Infinity) - LOST_BEFORE;
	const places = [{ s: shiftAt(plan, t), team: offenseAt(tl, r.t), P: r.at }];
	if (r.has !== undefined && r.has - blown < STILL_THERE) {
		places.push({
			s: shiftAt(plan, blown),
			team: offenseAt(tl, blown),
			P: ballSpot(tl, blown),
		});
	}
	let who: Ref | undefined;
	let near = Infinity;
	for (const i of REFS) {
		// (Nor the one who gives it him.)
		if (i === not || (r.fromBreak && i === places[0]!.s.trail)) {
			continue;
		}
		const d =
			Math.min(
				...places.map((p) => dist(spotOf(tl, p.s, i, p.team, p.P), r.at)),
			) + (i === busy?.who ? BUSY_FAR : 0);
		if (d < near) {
			near = d;
			who = i;
		}
	}
	if (who === undefined) {
		return;
	}
	const from = who === busy?.who ? Math.max(t, busy.till) : t;
	const { x, y } = r.at;
	// (On the side the ball is given to him, if it is.)
	const end = x < 0 || x > COURT_W;
	const side = r.ball
		? Math.sign(end ? r.ball.y - y : r.ball.x - x) || 1
		: (end ? y >= COURT_H / 2 : x < COURT_W / 2)
			? 1
			: -1;
	post(plan, who, {
		t0: from,
		t1: r.t + 350,
		at: throwInOfficial(r.at, side),
		face: { ...r.at },
		...(r.ball ? { ball: r.ball, by: r.has! - 250 } : {}),
	});
	say(plan, who, Math.max(from, r.t - CHOP_BEFORE), [["signalChop", CHOP_MS]]);
};

// LOOKED AT AGAIN (see reviews.ts): the one with the call, a finger round in
// the air to the table for it - or, a coach asking, his after the coach's.
// Then, the lead and the slot at the monitor - one of them with the headset
// on -, the trail with the ball; and the lead comes out in front of the table
// and says what they have: that, and the signal for it.
const REPEATS_MS = 800;
const lookedAt = (plan: Plan, r: Review, who: Ref, shots: number) => {
	const asks = r.call + OFF_TO;
	const from = r.kind === "challenge" ? asks + REPEATS_MS : asks;
	if (!inBreak(r)) {
		say(plan, who, from, [
			["signalReview", asksUntil(r) - from + 250, { yaw: TABLE }],
		]);
	}
	const at = Math.max(r.t0 - 900, r.call + 10);
	plan.later.push({
		t: at,
		run: () => {
			const s = shiftAt(plan, at);
			say(plan, s.lead, at, [["showsMonitor", r.t1 - at]]);
			say(plan, s.slot, at, [["atMonitor", r.t1 - at]]);
			const yaw = Math.atan2(TELLS_TO.y - TELLS.y, TELLS_TO.x - TELLS.x);
			say(plan, s.lead, r.t1 + 150, [
				["announce", r.told - r.t1 - 150, { yaw }],
				...signalFor(r, shots),
			]);
			say(plan, s.slot, r.t1 + 150, [["handsBack", r.over - r.t1 - 150]]);
		},
	});
};
const signalFor = (r: Review, shots: number): Say[] => {
	const left = r.over - r.told + 200;
	const yaw = Math.PI / 2;
	return r.kind === "flagrant"
		? [
				["signalHit", left * 0.55, { yaw }],
				...(shots > 0
					? ([
							[SHOTS[Math.min(shots, 3) - 1]!, left * 0.45, { yaw }],
						] satisfies Say[])
					: []),
			]
		: r.kind === "three"
			? [["threeUp", left, { yaw: TABLE }]]
			: r.kind === "horn"
				? [["signalCount", 900, { yaw: TABLE }]]
				: r.team === undefined
					? []
					: [["signalSide", left, wayOf(TELLS, r.team)]];
};
// A WORD with the man he called it on: listening to him, then what he saw
// (see poses.ts explain), and that is that.
const hasWordWith = (plan: Plan, who: Ref, w: Word, from: number) => {
	const end = Math.sign(w.at.x - COURT_W / 2) || 1;
	post(plan, who, {
		t0: from,
		t1: w.t1 + 250,
		at: w.at,
		face: { x: w.at.x + end * 3, y: w.at.y + 0.4 },
		by: w.t0 - 300,
	});
	say(plan, who, w.t0 + WORD_HIS, [
		["explain", w.t1 - w.t0 - WORD_HIS - 700],
		["calm", 800],
	]);
};

const shotsAfter = (tl: CourtTimeline, t: number): number => {
	let n = 0;
	for (
		let i = lastIndex(tl.beats, t, (b) => b.actionStart) + 1;
		i < tl.beats.length;
		i++
	) {
		const type = tl.beats[i]!.type;
		if (type === "ft" || type === "missFt") {
			n += 1;
		} else if (n > 0 || type !== "sub") {
			break;
		}
	}
	return n;
};
const SHOTS: AnimName[] = ["signalOne", "signalTwo", "signalThree"];

const whistled = (tl: CourtTimeline, plan: Plan, f: Fx) => {
	const s = shiftAt(plan, f.t);
	const team = offenseAt(tl, f.t - 50);
	const P = f.at ?? ballSpot(tl, f.t);
	const next = resumeAfter(tl, f.t);
	if (f.call !== "noBasket") {
		plan.dead.push({
			t0: f.t,
			t1: next?.t ?? f.t + 5000,
			...(next?.line ? { line: next.line.team } : {}),
		});
	}
	if (f.call === "noBasket") {
		// (Off after the horn: the one whose shot it was runs in waving it
		// off, and another at the basket.)
		const his = whoseCall(s, P, team, false);
		const other = his === s.lead ? s.trail : s.lead;
		for (const [r, at] of [
			[his, P],
			[other, f.rim === undefined ? P : { x: endX(f.rim), y: COURT_H / 2 }],
		] as const) {
			const from = spotOf(tl, s, r, team, P);
			const d = dist(from, at);
			post(plan, r, {
				t0: f.t,
				t1: f.t + 1900,
				at: lerp(
					from,
					at,
					clamp((d - 5) / Math.max(1, d), 0, 7 / Math.max(1, d)),
				),
				face: at,
			});
			say(plan, r, f.t + 120, [["waveOff", 1700]]);
		}
		return;
	}
	if (f.call === "stop") {
		const timeout = beatAt(tl, f.t)?.type === "timeout";
		say(plan, s.trail, f.t, [
			["signalStop", timeout ? 900 : 1500],
			...(timeout ? ([["timeoutT", 1100]] satisfies Say[]) : []),
		]);
		return;
	}
	const violation =
		f.call === "out" ||
		f.call === "travel" ||
		f.call === "clock" ||
		f.call === "violation" ||
		f.call === "goaltend" ||
		f.call === "held";
	const who = whoseCall(s, P, team, f.call === "out");
	const from = spotOf(tl, s, who, team, P);
	const way: Say[] =
		f.team === undefined ? [] : [["signalSide", WAY_MS, wayOf(from, f.team)]];
	const again = tl.reviews?.find((r) => r.call === f.t && !inBreak(r));
	if (violation) {
		const end = say(plan, who, f.t, [
			["signalStop", STOP_MS],
			...(f.call === "travel"
				? ([["travel", WHAT_MS]] satisfies Say[])
				: f.call === "clock" && !offFloor(P)
					? ([["signalShot", WHAT_MS + 200]] satisfies Say[])
					: f.call === "goaltend"
						? ([["signalCount", 800]] satisfies Say[])
						: []),
			...way,
		]);
		if (again) {
			post(plan, who, { t0: f.t, t1: end, at: from, face: P, loose: 10 });
			lookedAt(plan, again, who, 0);
			if (next?.kind === "in") {
				const t = again.over;
				plan.later.push({ t, run: () => hasThrowIn(tl, plan, t, next) });
			}
			return;
		}
		// (Out where he is: over to where it goes in as he makes the call.)
		if (next?.has && f.call === "out" && dist(from, next.at) < ITS_HIS) {
			hasThrowIn(tl, plan, f.t, next);
			return;
		}
		post(plan, who, {
			t0: f.t,
			t1: end,
			at: from,
			face: P,
			pace: 5,
			loose: 10,
		});
		if (next?.kind === "in") {
			const t = next.has
				? clamp(next.has - HAND_IN_MS, f.t + 400, end)
				: Math.min(end, next.off - 1200);
			plan.later.push({
				t,
				run: () => hasThrowIn(tl, plan, t, next, undefined, { who, till: end }),
			});
		}
		return;
	}
	// A foul.
	const shooting = f.call === "shootingFoul" || f.call === "andOne";
	const what: AnimName =
		f.call === "offensive"
			? "signalCharge"
			: f.how === "hold"
				? "signalHold"
				: f.how === "block"
					? "signalBlock"
					: f.how === "push"
						? "signalPush"
						: "signalHit";
	const room = next ? next.t - f.t : 9000;
	const d = dist(from, P);
	const stand =
		d > CLOSE_TO ? lerp(from, P, Math.min(CLOSE_MOST, d - CLOSE_TO) / d) : from;
	const told = say(plan, who, f.t, [
		["signalUp", STOP_MS],
		...(f.call === "andOne" ? ([["signalCount", 800]] satisfies Say[]) : []),
		[what, WHAT_MS],
		...(shooting || room < 5500 ? [] : way),
	]);
	post(plan, who, { t0: f.t, t1: told, at: stand, face: P, pace: 9 });
	const line = next?.line;
	// (Free throws: who goes where - and he reports it from there.)
	const toTheLine = (caller: { from: Pt; takes: number }): Pt => {
		const t = f.t + LINE_OFF;
		const to = forTheLine(
			plan,
			who,
			(r) => spotOf(tl, s, r, team, P),
			t,
			caller,
			line!,
		);
		plan.later.push({ t, run: () => takePlaces(plan, to, who) });
		return linePlace(to.trail === who ? "trail" : "slot", to.side, line!.team);
	};
	if (again) {
		lookedAt(plan, again, who, shotsAfter(tl, f.t));
		if (line) {
			const at = again.over;
			toTheLine({ from: TELLS, takes: at - f.t - LINE_OFF });
		} else {
			plan.later.push({ t: told, run: () => callerToTable(plan, who, told) });
		}
		return;
	}
	const word = tl.words?.find((w) => w.call === f.t);
	const shots = shooting ? shotsAfter(tl, f.t) : 0;
	const says: Say[] = [
		["report", REPORT_MS, { yaw: TABLE }],
		...(shots > 0
			? ([
					[SHOTS[Math.min(shots, 3) - 1]!, SHOTS_MS, { yaw: TABLE }],
				] satisfies Say[])
			: []),
	];
	const saying = says.reduce((sum, x) => sum + x[1], 0);
	// (And over to report it.)
	const to = line
		? toTheLine(
				word
					? { from: word.at, takes: word.t1 - f.t - LINE_OFF }
					: { from: stand, takes: told + saying - f.t - LINE_OFF },
			)
		: {
				x: clamp(
					stand.x,
					COURT_W / 2 - REPORT_ALONG,
					COURT_W / 2 + REPORT_ALONG,
				),
				y: REPORT_Y,
			};
	const far = dist(stand, to);
	const walk = clamp(
		word
			? word.t0 - told - saying - WORD_SPARE
			: (line?.gives ?? next?.t ?? told + 9000) - told - saying - REPORT_SPARE,
		0,
		(far / REPORT_PACE) * 1000,
	);
	const there = lerp(
		stand,
		to,
		(walk * REPORT_PACE) / 1000 / Math.max(0.1, far),
	);
	const done = say(plan, who, told + Math.max(250, walk), says);
	post(plan, who, {
		t0: told,
		t1: done,
		at: there,
		face: { x: COURT_W / 2, y: -4 },
		pace: REPORT_PACE + 3,
		...(line ? { round: shooterSpot(line.team) } : {}),
	});
	if (word) {
		hasWordWith(plan, who, word, done);
	}
	if (f.call !== "offensive" && !line) {
		plan.later.push({
			t: told,
			run: () => callerToTable(plan, who, told),
		});
	}
	if (next?.kind === "in") {
		// (Handed in, it is one of the other two's, on his way to it as the
		// call is made.)
		const t = next.has
			? Math.min(told + 50, next.has - HAND_IN_MS, f.t + 900)
			: Math.min(told + 50, next.off - 600);
		plan.later.push({
			t,
			run: () =>
				hasThrowIn(
					tl,
					plan,
					t,
					next,
					next.has || done > next.t - 1500 ? who : undefined,
				),
		});
	}
};

// ---- the shot ---------------------------------------------------------------------------

// A THREE IS THE TRAIL'S OR THE SLOT'S, by the side it goes up from: an arm
// up, three fingers, while it is in the air; both up as it goes in.
const threeFrom = (plan: Plan, p: Pt, t: number): Ref => {
	const s = shiftAt(plan, t);
	return strongOf(s.side, p) >= 0 ? s.trail : s.slot;
};
const shotUp = (tl: CourtTimeline, plan: Plan, t: number) => {
	const r = threeFrom(plan, ballSpot(tl, t), t);
	if (!busyAt(plan, r, t)) {
		say(plan, r, t, [["signalTry", Math.max(1000, comesDown(tl, t) - t)]]);
	}
};
const madeThree = (tl: CourtTimeline, plan: Plan, t: number) => {
	const from = shotFrom(tl, t);
	if (from) {
		say(plan, threeFrom(plan, from, t), t, [["threeUp", 1500]]);
	}
};
// AT THE LINE: the lead, out in the lane, says how many before he has the
// ball. The last of them missed, the slot's hand up from the shot till it is
// touched - and chopped down: the clock on.
const atTheLine = (tl: CourtTimeline, plan: Plan, i: number) => {
	const b = tl.beats[i]!;
	const s = shiftAt(plan, b.actionStart);
	const more = tl.beats[i + 1]?.type;
	const last = more !== "ft" && more !== "missFt";
	const was = tl.beats[i - 1]?.type;
	let told = was === "ft" || was === "missFt";
	for (
		let j = Math.max(
			0,
			lastIndex(tl.ball, b.preStart, (x) => x.t0),
		);
		j < tl.ball.length && tl.ball[j]!.t0 < b.end + 1500;
		j++
	) {
		const x = tl.ball[j]!;
		if (x.kind !== "fly" || x.t0 < b.preStart) {
			continue;
		}
		if (!told && (atLine(x.to, 0) || atLine(x.to, 1))) {
			told = true;
			const n = 1 + shotsAfter(tl, b.actionStart);
			say(plan, s.lead, Math.max(b.preStart, x.t1 - 1500), [
				[SHOTS[Math.min(n, 3) - 1]!, 1000],
			]);
		}
		if (
			last &&
			b.type === "missFt" &&
			"pid" in x.from &&
			!("pid" in x.to) &&
			Math.abs(x.to.z - RIM_Z) < 2
		) {
			const got = tl.ball.slice(j + 1, j + 8).find((y) => y.kind === "hold");
			if (got && got.t0 - x.t0 < 4000) {
				say(plan, s.slot, x.t0 - 200, [
					["signalStop", got.t0 - x.t0 - 100],
					["signalChop", CHOP_MS],
				]);
			}
			break;
		}
	}
};
// A man waiting at the table to come on: the one of them on that side with
// nothing else on waves him on - once for all of them going on at once.
const BECKON_LEAD = 350;
const BECKON_MS = 1150;
const beckonsOf = new WeakMap<CourtTimeline, number[]>();
const beckons = (tl: CourtTimeline): number[] => {
	let list = beckonsOf.get(tl);
	if (!list) {
		list = [];
		for (const c of [...(tl.checkIns ?? [])].sort((a, b) => a.t1 - b.t1)) {
			const last = list.at(-1);
			if (last === undefined || c.t1 - BECKON_LEAD - last >= 400) {
				list.push(c.t1 - BECKON_LEAD);
			}
		}
		beckonsOf.set(tl, list);
	}
	return list;
};
const waveOn = (plan: Plan, t: number) => {
	const s = shiftAt(plan, t);
	const table =
		s.side > 0 ? [s.trail, s.lead, s.slot] : [s.slot, s.lead, s.trail];
	const r = table.find((x) => !plan.moves[x].some((m) => m.t1 > t));
	if (r !== undefined) {
		say(plan, r, t, [["beckon", BECKON_MS, { yaw: TABLE }]]);
	}
};

// A MAN WITH SOMETHING TO SAY about it (see outburst.ts: his eyes on the
// official nearest him): with the ball dead, and nothing else on, that one
// turns and hears him - then tells him what he saw, or holds a hand down to
// him: that is enough. Or has no more than a look for him.
type Plea = { t0: number; t1: number; pid: number };
const pleasOf = new WeakMap<CourtTimeline, Plea[]>();
const pleas = (tl: CourtTimeline): Plea[] => {
	let list = pleasOf.get(tl);
	if (!list) {
		list = [];
		for (const [pid, tr] of tl.tracks) {
			for (const f of tr.felt ?? []) {
				if (f.at === "ref" && !wordAt(tl, f.t0, WORD_LEAD)) {
					list.push({ t0: f.t0, t1: f.t1, pid });
				}
			}
		}
		list.sort((a, b) => a.t0 - b.t0);
		pleasOf.set(tl, list);
	}
	return list;
};
const HEARD_FAR = 32;
// (Told what he saw only from where they can talk: from farther off, a hand
// held down to him, or a look.)
const TOLD_FAR = 18;
const HEARD_MS = 350;
const heard = (tl: CourtTimeline, plan: Plan, p: Plea) => {
	const dead = plan.dead.at(-1);
	if (!dead || p.t0 + HEARD_MS + 600 > dead.t1) {
		return;
	}
	const s = shiftAt(plan, p.t0);
	const him = whereIs(tl, p.pid, p.t0);
	const team = offenseAt(tl, p.t0);
	const ball = ballSpot(tl, p.t0);
	let who: Ref | undefined;
	let near = HEARD_FAR;
	for (const r of REFS) {
		const on = plan.posts[r].findLast((x) => x.t0 <= p.t0 && x.t1 > p.t0);
		const d = dist(on?.at ?? spotOf(tl, s, r, team, ball), him);
		if (d < near) {
			near = d;
			who = r;
		}
	}
	if (who === undefined) {
		return;
	}
	// (Not in the middle of a signal: after it.)
	const busy = plan.moves[who].findLast((m) => m.t0 <= p.t1)?.t1 ?? 0;
	const t0 = Math.max(p.t0 + HEARD_MS, busy + 100);
	const t1 = Math.min(Math.max(p.t1, t0 + 1300), dead.t1 - 300);
	if (t0 > p.t1 || t1 - t0 < 500) {
		return;
	}
	plan.heeds[who].push({ t0, t1, of: p.pid });
	const u = unit(Math.round(p.t0 / 100), 61);
	const tells = u < 0.4;
	if (t1 - t0 > 1100 && (tells ? near < TOLD_FAR : u < 0.75)) {
		say(plan, who, t0 + 250, [[tells ? "explain" : "calm", t1 - t0 - 250]]);
	}
};
// AND A COACH, at the free throws (see reviews.ts Aside): beside him at the
// line, his hands behind him, his eyes on the floor and round to him.
const besideCoach = (plan: Plan, a: Aside) => {
	const s = shiftAt(plan, a.t0);
	// (Done making the call first.)
	const t0 = Math.max(a.t0, ...plan.moves[s.trail].map((m) => m.t1 + 200));
	if (s.side < 0 || a.t1 - t0 < 1500) {
		return;
	}
	post(plan, s.trail, {
		t0,
		t1: a.t1,
		at: a.at,
		face: { x: a.at.x, y: a.at.y + 10 },
		pace: 5,
	});
	const long = a.t1 - t0;
	say(plan, s.trail, t0 + long * 0.3, [
		["handsBack", long * 0.35],
		["crossed", long * 0.3],
	]);
	const end = Math.sign(a.at.x - COURT_W / 2) || 1;
	const coach = {
		x: a.at.x + end * ASIDE_COACH.x,
		y: a.at.y + ASIDE_COACH.y,
	};
	for (const [from, to] of [
		[0.3, 0.52],
		[0.66, 0.9],
	] as const) {
		plan.heeds[s.trail].push({
			t0: t0 + long * from,
			t1: t0 + long * to,
			of: coach,
		});
	}
};

// ---- the ball over to the other side ------------------------------------------------------

// THEY ROTATE. The ball over on the slot's side and staying there - over so
// far past the middle, for so long - the lead crosses under the basket to
// that side: the slot, on it already, is the trail now, and the one who was
// is the slot. (Back to the table's side quicker than off it: on film the
// lead is on that side four fifths of the time.)
const OVER_AT = { 1: 8, [-1]: 2.5 } as const;
const OVER_MS = { 1: 1900, [-1]: 700 } as const;
const ROTATE_DEEP = 36;
const ROTATE_LEAST = 3200;
const inTheAir = (tl: CourtTimeline, t: number): boolean => {
	const i = lastIndex(tl.ball, t, (b) => b.t0);
	const s = tl.ball[i];
	return (
		s?.kind === "path" ||
		(s?.kind === "fly" && !("pid" in s.to) && s.to.z > RIM_Z - 2)
	);
};
const mayRotate = (tl: CourtTimeline, plan: Plan, t: number) => {
	const s = plan.shifts.at(-1)!;
	const dead = plan.dead.at(-1);
	if (t < plan.setTill || (dead && t < dead.t1)) {
		plan.weak = 0;
		return;
	}
	const b = ballSpot(tl, t);
	if (depthOf(offenseAt(tl, t), b) > ROTATE_DEEP) {
		plan.weak = 0;
		return;
	}
	plan.weak =
		-strongOf(s.side, b) > OVER_AT[s.side]
			? plan.weak + TICK
			: Math.max(0, plan.weak - TICK * 2);
	const long = OVER_MS[s.side] * (0.8 + 0.5 * unit(Math.round(s.t / 100), 9));
	if (plan.weak >= long && t - s.t >= ROTATE_LEAST && !inTheAir(tl, t)) {
		shiftTo(plan, {
			t,
			lead: s.lead,
			trail: s.slot,
			slot: s.trail,
			side: s.side > 0 ? -1 : 1,
		});
	}
};

// ---- the whole of it, a tick at a time ------------------------------------------------------

const begin = (tl: CourtTimeline, s: Start): Plan => ({
	from: s.t,
	upTo: s.t,
	shifts: [startShift(tl, s)],
	posts: [[], [], []],
	moves: [[], [], []],
	heeds: [[], [], []],
	dead: [],
	later: [],
	setTill: setTillOf(tl, s),
	weak: 0,
});
// The officials out of a break and into play again: the one by the table has
// the throw-in there, the other two their places in good time.
const CALLED_OUT = 4200;
const setOut = (tl: CourtTimeline, plan: Plan, s: Start) => {
	if (s.jump || s.t === 0) {
		return;
	}
	// (Something to be looked at while they are at it.)
	const again = tl.reviews?.find(
		(r) => inBreak(r) && r.over > s.t && r.call <= s.over,
	);
	if (again) {
		lookedAt(plan, again, plan.shifts.at(-1)!.lead, 0);
	}
	const next = resumeAfter(tl, s.over);
	plan.dead.push({
		t0: s.t,
		t1: next?.t ?? s.over + 5000,
		...(next?.line ? { line: next.line.team } : {}),
	});
	if (next?.kind === "in") {
		const { trail, lead, slot } = plan.shifts.at(-1)!;
		if (next.has === undefined) {
			const t = Math.max(s.t, next.t - CHOP_BEFORE);
			say(plan, trail, t, [["signalChop", CHOP_MS]]);
		} else {
			// (Handed in somewhere else than by the table: by one of the other
			// two, the ball on its way there from him.)
			const t = Math.max(s.t, next.has - HAND_IN_MS);
			plan.later.push({ t, run: () => hasThrowIn(tl, plan, t, next, trail) });
		}
		const h = tl.huddles?.find((x) => x.t1 > s.t && x.t0 < next.t);
		if (h && h.t1 - h.t0 > CALLED_OUT * 2) {
			for (const r of [lead, slot]) {
				say(plan, r, h.t1 - CALLED_OUT + r * 240, [["clap", 2400]]);
			}
		}
	}
};
const tick = (tl: CourtTimeline, plan: Plan) => {
	const a = plan.upTo;
	// (On the same beat wherever the plan was begun: the game come into later
	// on is the same crew's, each where he would have been.)
	const b = (Math.floor(a / TICK) + 1) * TICK;
	let afresh = false;
	// (All that happens in it, in order.)
	const now: { t: number; run: () => void }[] = [];
	const within = <T>(
		list: readonly T[],
		key: (x: T) => number,
		run: (x: T, i: number) => void,
	) => {
		for (
			let i = lastIndex(list as T[], b, key);
			i >= 0 && key(list[i]!) > a - (a === plan.from ? 1 : 0);
			i--
		) {
			const x = list[i]!;
			now.push({ t: key(x), run: () => run(x, i) });
		}
	};
	within(
		starts(tl),
		(s) => s.t,
		(s) => {
			if (s.t > plan.from) {
				const fresh = begin(tl, s);
				shiftTo(plan, fresh.shifts[0]!);
				plan.setTill = fresh.setTill;
				plan.later = [];
				plan.weak = 0;
				afresh = true;
				for (const r of REFS) {
					endAt(plan.posts[r], s.t);
					endAt(plan.moves[r], s.t);
					endAt(plan.heeds[r], s.t);
				}
			}
			setOut(tl, plan, s);
		},
	);
	within(
		tl.poss,
		(p) => p[0],
		(p) => {
			const s = plan.shifts.at(-1)!;
			// (Nor are the places they took for free throws at the other end.)
			if (p[0] >= plan.setTill && p[0] > 0 && !lineFor(plan, p[0])) {
				shiftTo(plan, { ...s, t: p[0], lead: s.trail, trail: s.lead });
			}
		},
	);
	within(
		tl.fx,
		(f) => f.t,
		(f) => {
			if (f.kind === "whistle" && f.call) {
				whistled(tl, plan, f);
			} else if (f.kind === "roar" && f.what === "three") {
				madeThree(tl, plan, f.t);
			}
		},
	);
	within(
		tl.beats,
		(x) => x.actionStart,
		(x) => {
			if (x.type === "fgaTp" || x.type === "fgaTpFake") {
				shotUp(tl, plan, x.actionStart);
			}
		},
	);
	within(
		tl.beats,
		(x) => x.preStart,
		(x, i) => {
			if (x.type === "ft" || x.type === "missFt") {
				atTheLine(tl, plan, i);
			}
		},
	);
	within(
		pleas(tl),
		(p) => p.t0,
		(p) => heard(tl, plan, p),
	);
	within(
		asidesOf(tl),
		(x) => x.t0,
		(x) => besideCoach(plan, x),
	);
	within(
		beckons(tl),
		(t) => t,
		(t) => waveOn(plan, t),
	);
	for (const x of plan.later) {
		if (x.t <= b) {
			// (Not what was to come of something from before a fresh start.)
			now.push({ t: x.t, run: () => (afresh ? undefined : x.run()) });
		}
	}
	plan.later = plan.later.filter((x) => x.t > b);
	now.sort((x, y) => x.t - y.t);
	for (const x of now) {
		x.run();
	}
	mayRotate(tl, plan, b);
	plan.upTo = b;
};
// (Anything begun this long before a moment might still be to be seen then.)
const BEFORE = 20_000;
const plans = new WeakMap<CourtTimeline, Plan[]>();
const PLANS_KEPT = 3;
// What they are doing, worked out from at least BEFORE short of `from` (if
// there is so much) through `to`.
export const planFor = (tl: CourtTimeline, from: number, to: number): Plan => {
	let list = plans.get(tl);
	if (!list) {
		list = [];
		plans.set(tl, list);
	}
	const all = starts(tl);
	const s =
		all[
			Math.max(
				0,
				lastIndex(all, from - BEFORE, (x) => x.t),
			)
		]!;
	// (One begun there already, or before it and not far short.)
	let plan = list.find(
		(p) => p.from <= s.t && (p.upTo >= s.t || p.from === s.t),
	);
	if (!plan) {
		plan = begin(tl, s);
		list.push(plan);
		if (list.length > PLANS_KEPT) {
			list.shift();
		}
	}
	while (plan.upTo < to) {
		tick(tl, plan);
	}
	return plan;
};
