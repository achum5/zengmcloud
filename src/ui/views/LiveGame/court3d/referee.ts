import {
	type CourtMarks,
	courtMarksFor,
	PRO_MARKS,
} from "../../../../common/courtMarks.ts";
import { buildClocks, gameClockAt, shotClockAt } from "./clock.ts";
import type { BallSeg, CourtTimeline, RawEvent, Track } from "./director.ts";
import {
	bodyPoint,
	evalBall,
	evalPlayer,
	floorSpotOf,
	poseOf,
} from "./evaluate.ts";
import {
	attackDir,
	COURT_H,
	COURT_W,
	depthOf,
	dist,
	FT_LINE_DEPTH,
	FT_LINE_WIDTH,
	type Pt,
	rimX,
	type Side,
	withEndsAt,
} from "./geometry.ts";
import { liveBall } from "./liveBall.ts";
import { type Body, bodyOf, MESH_BUILD, skeleton } from "./poses.ts";
import { travels } from "./refereeFeet.ts";
import { STAYS_MOST } from "./rules.ts";

// THE REFEREE. A game staged, read back the way an official watches it: every
// time somebody does what the rulebook has him call - and the play-by-play has
// no such call. Nothing in the game goes by it; it is for the tests, so what
// the engine leaves a man to do stays inside the rules (see
// referee.test.ts).
//
// By the NBA's own rulebook (2026-27, official.nba.com), feet and ball as they
// are drawn, not where a man's middle is.

export type Rule =
	// Rule 10 IX: over half court with it (the ball and both feet, on the
	// dribble or in his hands - or thrown over it), and then the first to touch
	// it back there. The line itself is the backcourt (Rule 4 VI).
	| "backcourt"
	// Rule 10 VIII: more than 8 seconds getting it over.
	| "eightSeconds"
	// Rule 7: still in his hands with the shot clock out.
	| "shotClock"
	// Rule 5: let go of after the horn.
	| "horn"
	// Rule 8 I, II: a foot on the line with it, or it bounced there.
	| "outOfBounds"
	// Rule 10 XV: an attacker off the floor who does not come straight back.
	| "offTheFloor"
	// Rule 10 II: on his dribble, in his hands, on his dribble again.
	| "doubleDribble"
	// Rule 10 XIII: a step too many with it in his hands, his pivot foot moved,
	// up before his dribble is down (see refereeFeet.ts).
	| "travel"
	// Rule 10 XIII j, k: the first to touch his own pass or thrown-in ball, or
	// his own shot that hit nothing.
	| "ownPass"
	// Rule 8 III, Rule 10 III: thrown in within 5 seconds, from off the floor,
	// from where it was given to him (along the baseline after a basket: that
	// one) - and from the frontcourt, never into the backcourt till the last
	// two minutes.
	| "throwInTime"
	| "throwInLine"
	| "throwInSpot"
	| "throwInEnd"
	| "throwInBack"
	// Rule 10 VI: an attacker three seconds in the lane.
	| "threeSeconds"
	// Rule 10 VII: a defender three seconds in it, nobody within his reach.
	| "defensiveThree"
	// Rule 10 XVI: five seconds backing his man down on the dribble.
	| "backToBasket"
	// Rule 11: the ball touched on its way down to the rim, off the glass, or
	// over the rim.
	| "goaltending"
	// Rule 9 I: over the lane line (or in off the arc) as a free throw goes up;
	// the shooter over his line before it gets there; ten seconds with it.
	| "laneEarly"
	| "laneBehind"
	| "shooterLine"
	| "tenSeconds"
	// Rule 6 V, VII: into the circle before the ball is tipped; tipped before it
	// is as high as it goes.
	| "jumpCircle"
	| "jumpEarly"
	// Rule 12 B I: run over, his feet set inside the arc round the basket.
	| "restrictedArea"
	// Rule 5, 6: a foul called with the clock out, or the ball dead already.
	| "lateFoul"
	// Rule 3: not five of a side.
	| "fiveMen";

export type Broken = {
	rule: Rule;
	t: number;
	pid?: number;
	// How far past what the rule allows (seconds, feet, men).
	by: number;
	say?: string;
};

const MID = COURT_W / 2;
// (Every line two inches wide: the midcourt line's near edge this far over.)
const LINE = 1 / 12;
const SHOE_HALF = 0.16;
// (A shoe this far up off the floor is not on it.)
const OFF_FLOOR = 0.1;
// (Nobody calls an inch: a shoe this far over a line, feet.)
const INCH = 0.1;
const STEP = 50;
// (Read from this long before what is asked for, for the trip it is part of.)
const LOOK_BACK = 30_000;
// (The floor's lines: a college game's are its own.)
let lines: CourtMarks = PRO_MARKS;
// (Within this of an attacker, a defender is actively guarding him: arm's
// length, Rule 10 VII - from middle to middle, his chest and reach.)
const ARMS_LENGTH = 5.5;
// (Three seconds up, he is on his way out, or up with his shot: gone within
// this, ms, it is not called - Rule 10 VI, VII.)
const IMMINENT = 500;
const UP_WITH_IT = 1000;

type Shoe = {
	heel: Pt;
	toe: Pt;
	heelDown: boolean;
	toeDown: boolean;
	down: boolean;
};
type Hold = Extract<BallSeg, { kind: "hold" }>;
type Fly = Extract<BallSeg, { kind: "fly" }>;

const isPass = (s: BallSeg | undefined): s is Fly =>
	s?.kind === "fly" && "pid" in s.from;

// WHAT HE HAS TO SEE EVERYTHING BY.
class Eyes {
	readonly bodies = new Map<number, Body>();
	readonly tl: CourtTimeline;
	readonly live: ReturnType<typeof liveBall>;
	// (Looked at from here on.)
	readonly from: number;
	constructor(tl: CourtTimeline, from: number) {
		this.tl = tl;
		this.from = from;
		this.live = liveBall(tl);
	}
	body = (pid: number): Body => {
		let b = this.bodies.get(pid);
		if (!b) {
			b = bodyOf(this.tl.gaits?.get(pid)?.inches ?? 79, 215, MESH_BUILD);
			this.bodies.set(pid, b);
		}
		return b;
	};
	at(pid: number, t: number): Pt | undefined {
		const tr = this.tl.tracks.get(pid);
		return tr && floorSpotOf(tr, t);
	}
	ball(t: number) {
		return evalBall(this.tl, t, this.body);
	}
	shoes(pid: number, t: number): [Shoe, Shoe] {
		const st = evalPlayer(this.tl, pid, t);
		const body = this.body(pid);
		const sk = skeleton(body, poseOf(st));
		return ([sk.legR, sk.legL] as const).map(({ end, tip }) => {
			const toe = tip ?? end;
			const back = {
				f: end.f - (toe.f - end.f) * 0.35,
				s: end.s - (toe.s - end.s) * 0.35,
				u: 0,
			};
			return {
				heel: bodyPoint(st, back),
				toe: bodyPoint(st, toe),
				heelDown: end.u - body.ankleH + st.z < OFF_FLOOR,
				toeDown: toe.u + st.z < OFF_FLOOR,
				down: Math.min(end.u - body.ankleH, toe.u) + st.z < OFF_FLOOR,
			};
		}) as unknown as [Shoe, Shoe];
	}
	team(pid: number): Side {
		return this.tl.tracks.get(pid)!.team;
	}
	withEnds<T>(t: number, f: () => T): T {
		return withEndsAt(this.tl, t, f);
	}
}

// How far over the midcourt line, into the frontcourt, a spot is (under 0:
// in the backcourt, the line with it).
const overHalf = (team: Side, p: Pt): number =>
	attackDir(team) * (p.x - MID) - LINE;
const outBy = (p: Pt): number =>
	Math.max(-p.x, p.x - COURT_W, -p.y, p.y - COURT_H);
// (How far inside the lane's outer edges, the end line on out 4 ft.)
const inLane = (team: Side, p: Pt): number => {
	const d = depthOf(team, p);
	return Math.min(
		lines.laneHalf - Math.abs(p.y - COURT_H / 2),
		FT_LINE_DEPTH + FT_LINE_WIDTH - d,
		d + 4,
	);
};

export const refereed = (
	tl: CourtTimeline,
	events: RawEvent[],
	from = -Infinity,
	only?: (rule: Rule) => boolean,
	college = false,
): Broken[] => {
	lines = courtMarksFor(college);
	const eyes = new Eyes(tl, from - LOOK_BACK);
	const clocks = buildClocks(tl, events, college);
	const out: Broken[] = [];
	const wants = (rule: Rule) => only === undefined || only(rule);
	const call = (
		rule: Rule,
		t: number,
		pid: number | undefined,
		by: number,
		say?: string,
	) => {
		if (t >= from && wants(rule)) {
			out.push({ rule, t: Math.round(t), pid, by, say });
		}
	};
	const anyOf = (...rules: Rule[]) => rules.some(wants);
	touches(eyes, clocks, call, wants);
	if (anyOf("threeSeconds", "defensiveThree", "offTheFloor", "fiveMen")) {
		inTheLane(eyes, call);
	}
	if (anyOf("laneEarly", "laneBehind", "shooterLine", "tenSeconds")) {
		atTheLine(eyes, events, call);
	}
	if (wants("goaltending")) {
		upThere(eyes, call);
	}
	if (anyOf("restrictedArea", "lateFoul")) {
		whistled(eyes, clocks, call);
	}
	if (anyOf("jumpCircle", "jumpEarly")) {
		tippedOff(eyes, call);
	}
	if (wants("travel")) {
		travels(
			tl,
			from,
			eyes.body,
			(t0, t1) => {
				const a = gameClockAt(clocks, t0 - 50);
				const b = gameClockAt(clocks, t1 + 50);
				return (
					!eyes.live.deadAt(t0) &&
					!eyes.live.whistledIn(t0, t1 + 900) &&
					a !== undefined &&
					b !== undefined &&
					b < a - (0.3 * (t1 - t0)) / 1000
				);
			},
			(t, pid, say) => call("travel", t, pid, 1, say),
		);
	}
	return out.sort((a, b) => a.t - b.t);
};
type Call = (
	rule: Rule,
	t: number,
	pid: number | undefined,
	by: number,
	say?: string,
) => void;
type Wants = (rule: Rule) => boolean;

// WHO HAS IT, FROM ONE MAN TO THE NEXT: the ball followed through the game.
const touches = (
	eyes: Eyes,
	clocks: ReturnType<typeof buildClocks>,
	call: Call,
	wants: Wants,
) => {
	const { tl } = eyes;
	const { ball } = tl;
	// The team with it in play: since when (the game clock then), and whether
	// it is over half court.
	let has:
		| { team: Side; t0: number; front: boolean; over: boolean }
		| undefined;
	// The last man to have it, how he had it, and whether he has dribbled.
	let man:
		| { pid: number; bounced: boolean; picked: boolean; t: number }
		| undefined;
	let threw: { pid: number; t: number; kind: "pass" | "shot" } | undefined;
	const clock = (t: number) => gameClockAt(clocks, t);
	const eight = (t: number, pid: number | undefined) => {
		if (!has || has.over) {
			return;
		}
		has.over = true;
		const a = clock(has.t0);
		const b = clock(t);
		if (a !== undefined && b !== undefined && a - b > 8) {
			call("eightSeconds", t, pid, a - b - 8);
		}
	};
	for (let j = 0; j < ball.length; j++) {
		const s = ball[j]!;
		const n = ball[j + 1];
		const t1 = n?.t0 ?? tl.end;
		if (s.t0 < Math.max(0, eyes.from)) {
			continue;
		}
		if (s.kind === "hold") {
			const P = eyes.at(s.pid, s.t0);
			if (!P || s.dead) {
				continue;
			}
			// (Dead: his to walk with, till it is thrown in.)
			if (eyes.live.deadAt(s.t0)) {
				has = undefined;
				man = undefined;
				threw = undefined;
				throwsIn(eyes, clocks, j, call, wants);
				continue;
			}
			const team = eyes.team(s.pid);
			if (!has || has.team !== team) {
				has = { team, t0: s.t0, front: false, over: false };
			}
			if (threw?.pid === s.pid) {
				call("ownPass", s.t0, s.pid, 1, threw.kind);
			}
			threw = undefined;
			if (man?.pid !== s.pid || ball[j - 1]?.kind !== "hold") {
				man = { pid: s.pid, bounced: false, picked: false, t: s.t0 };
			}
			if (s.style === "hold") {
				// (Pulled round with him in the one hand through a spin, and down
				// again as he is round: his dribble still.)
				const spun = tl.tracks
					.get(s.pid)
					?.acts.some(
						(x) => x.anim === "spinMove" && x.t0 <= s.t0 + 1 && t1 <= x.t1 + 1,
					);
				man.picked = man.bounced && !spun;
			} else {
				if (man.picked && !eyes.live.whistledIn(man.t, s.t0 + 100)) {
					call("doubleDribble", s.t0, s.pid, 1);
				}
				man.bounced = true;
				man.picked = false;
			}
			withIt(
				eyes,
				clocks,
				s,
				Math.min(t1, eyes.live.deadFrom(s.t0)),
				has,
				eight,
				call,
			);
			continue;
		}
		if (s.kind === "fly") {
			if ("pid" in s.from && !eyes.live.deadAt(s.t0 - 1)) {
				const a = s.from.pid;
				if ("pid" in s.to) {
					// Over half court in the air: over it (Rule 4 VI e).
					const Q = eyes.at(s.to.pid, s.t1);
					if (has && Q && eyes.team(s.to.pid) === has.team) {
						threw = { pid: a, t: s.t0, kind: "pass" };
						const h = has;
						if (
							!h.front &&
							eyes.withEnds(s.t1, () => overHalf(h.team, Q)) > 0
						) {
							h.front = true;
							eight(s.t1, s.to.pid);
						}
					} else {
						has = undefined;
						threw = undefined;
					}
				} else {
					// Bounced to a mate - or shot, lost, knocked away.
					const up = n?.kind === "fly" && !("pid" in n.from) ? n : undefined;
					const bounced =
						s.to.z < 1 &&
						up &&
						"pid" in up.to &&
						up.t0 - s.t1 < 5 &&
						up.t1 - up.t0 < 600;
					if (!bounced) {
						const game = clock(s.t0 - 1);
						const shot = shotClockAt(clocks, s.t0 - 1);
						if (s.to.z > 6) {
							if (game !== undefined && game <= 0) {
								call("horn", s.t0, a, 0.1);
							} else if (shot !== undefined && shot <= 0) {
								call("shotClock", s.t0, a, 0.1, "shot");
							}
						}
						has = undefined;
						threw = undefined;
					}
				}
			}
			continue;
		}
		// (Loose.)
		has = undefined;
		threw = undefined;
	}
};

// WITH IT IN HIS HANDS, or on his dribble: where his shoes come down, where it
// does.
const withIt = (
	eyes: Eyes,
	clocks: ReturnType<typeof buildClocks>,
	s: Hold,
	t1: number,
	has: { team: Side; t0: number; front: boolean; over: boolean },
	eight: (t: number, pid: number | undefined) => void,
	call: Call,
) => {
	const { pid } = s;
	let out: number | undefined;
	let back: number | undefined;
	let late: number | undefined;
	let turned: number | undefined;
	for (let t = s.t0; t < t1; t += STEP) {
		const P = eyes.at(pid, t);
		if (!P) {
			break;
		}
		const over = eyes.withEnds(t, () => overHalf(has.team, P));
		if (Math.abs(over) > 7) {
			if (over > 0 && !has.front) {
				has.front = true;
				eight(t, pid);
			} else if (over < 0 && has.front) {
				back ??= t;
			}
		} else {
			const shoes = eyes.shoes(pid, t);
			const B = eyes.ball(t);
			const reach = (p: Pt) =>
				eyes.withEnds(t, () => overHalf(has.team, p)) - SHOE_HALF;
			const least = Math.min(
				...shoes.map((q) => Math.min(reach(q.heel), reach(q.toe))),
			);
			const onFloor = shoes.filter((q) => q.down);
			const down = onFloor.length
				? Math.min(...onFloor.map((q) => Math.min(reach(q.heel), reach(q.toe))))
				: Infinity;
			const bOver = eyes.withEnds(t, () => overHalf(has.team, B));
			if (!has.front) {
				if (
					s.style === "hold" ? down > 0 && down < 9 : least > 0 && bOver > 0
				) {
					has.front = true;
					eight(t, pid);
				}
			} else if (
				down < -INCH ||
				(s.style !== "hold" && B.z < 0.6 && bOver < -INCH)
			) {
				back ??= t;
			}
		}
		if (outBy(P) > -2.2) {
			const shoes = eyes.shoes(pid, t);
			let by = -Infinity;
			for (const q of shoes) {
				// (Up on his toes, his heel over the line is on nothing.)
				if (q.heelDown) {
					by = Math.max(by, outBy(q.heel) + SHOE_HALF);
				}
				if (q.toeDown) {
					by = Math.max(by, outBy(q.toe) + SHOE_HALF);
				}
			}
			if (s.style !== "hold") {
				const B = eyes.ball(t);
				if (B.z < 0.6) {
					by = Math.max(by, outBy(B));
				}
			}
			if (
				by > INCH &&
				out === undefined &&
				!eyes.live.whistledIn(t - 200, t + 900)
			) {
				out = t;
				call("outOfBounds", t, pid, by);
			}
		}
		const game = gameClockAt(clocks, t);
		const shot = shotClockAt(clocks, t);
		if (shot !== undefined && shot <= 0 && (game ?? 0) > 0.05) {
			late ??= t;
			if (t - late === 300 && !eyes.live.whistledIn(t - 1500, t + 1000)) {
				call("shotClock", t, pid, 0.3, "held");
			}
		}
		// (Backing him down: below the free throw line, on his dribble, his back
		// or his side to the basket. Looked at every so often: he has 5 seconds.)
		const looked = Math.round((t - s.t0) / STEP) % 4 === 0;
		if (s.style !== "hold" && looked) {
			const [d, to] = eyes.withEnds(t, () => [
				depthOf(has.team, P),
				Math.atan2(COURT_H / 2 - P.y, rimX(has.team) - P.x),
			]);
			if (
				d < FT_LINE_DEPTH &&
				Math.cos(evalPlayer(eyes.tl, pid, t).yaw - to) < 0.35
			) {
				turned ??= t;
				if (t - turned >= 5000) {
					call("backToBasket", t, pid, 0);
					turned = Infinity;
				}
			} else {
				turned = undefined;
			}
		}
	}
	if (back !== undefined && !eyes.live.whistledIn(back - 100, back + 900)) {
		const P = eyes.at(pid, back)!;
		call(
			"backcourt",
			back,
			pid,
			-eyes.withEnds(back, () => overHalf(has.team, P)),
			s.style,
		);
		// (Called the once.)
		has.front = false;
	}
};

// PUT BACK IN PLAY: the ball in the hands of the man who throws it in, the
// clock stopped or a basket just made.
const throwsIn = (
	eyes: Eyes,
	clocks: ReturnType<typeof buildClocks>,
	j: number,
	call: Call,
	wants: Wants,
) => {
	const { tl } = eyes;
	const s = tl.ball[j] as Hold;
	let k = j + 1;
	while (
		tl.ball[k]?.kind === "hold" &&
		(tl.ball[k] as Hold).pid === s.pid &&
		k < tl.ball.length
	) {
		k += 1;
	}
	const n = tl.ball[k];
	if (tl.ball[j - 1]?.kind === "hold" || !isPass(n) || n.from === undefined) {
		return;
	}
	if (!("pid" in n.from) || n.from.pid !== s.pid || n.dead) {
		return;
	}
	// (To a man of theirs, or off the floor to him - not to an official.)
	const on = tl.ball[k + 1];
	if (!("pid" in n.to) && !(n.to.z < 1 && on?.t0 === n.t1)) {
		return;
	}
	const P = eyes.at(s.pid, n.t0);
	const line = eyes.live.lineAt(n.t0);
	if (!P || !line || outBy(P) < -1.5) {
		return;
	}
	const team = eyes.team(s.pid);
	// Out there with it: from when he is over the line, both feet.
	let since = s.t0;
	for (let t = n.t0; t >= s.t0; t -= STEP) {
		const Q = eyes.at(s.pid, t);
		if (!Q || outBy(Q) < 0) {
			break;
		}
		since = t;
	}
	if (n.t0 - since > 5000) {
		call("throwInTime", n.t0, s.pid, (n.t0 - since) / 1000 - 5, line.type);
	}
	if (wants("throwInLine")) {
		// (As he throws it: over it by the time he starts to.)
		for (let t = n.t0 - 150; t < n.t0; t += STEP) {
			let by = -Infinity;
			for (const q of eyes.shoes(s.pid, t)) {
				if (q.down) {
					// (On the floor inside the line: over it altogether.)
					by = Math.max(
						by,
						-outBy(q.heel) - LINE * 2,
						-outBy(q.toe) - LINE * 2,
					);
				}
			}
			if (by > INCH && t >= since) {
				call("throwInLine", t, s.pid, by, line.type);
				break;
			}
		}
	}
	const made = /^(fg[A-Z]|tp$|ft$)/.test(line.type);
	const periods = /^(period|overtime|endOfPeriod)/.test(line.type);
	if (made && Math.max(-P.x, P.x - COURT_W) < -0.5) {
		call("throwInEnd", n.t0, s.pid, 1, line.type);
	} else if (
		made &&
		eyes.withEnds(n.t0, () => attackDir(team) * (P.x - MID)) > 0
	) {
		call("throwInEnd", n.t0, s.pid, 2, line.type);
	}
	if (!made && !periods) {
		// (From where he has pulled up out there with it.)
		let A = P;
		for (let t = n.t0; t >= since; t -= STEP) {
			const Q = eyes.at(s.pid, t)!;
			const was = eyes.at(s.pid, t - 200) ?? Q;
			if (dist(Q, was) < 0.6) {
				A = Q;
			}
		}
		if (dist(A, P) > 3.5) {
			call("throwInSpot", n.t0, s.pid, dist(A, P) - 3.5, line.type);
		}
	}
	// Into the backcourt from the frontcourt.
	const game = gameClockAt(clocks, n.t0);
	const period = clocks.marks.findLast((m) => m.t <= n.t0)?.period ?? 1;
	if (
		"pid" in n.to &&
		!(period >= 4 && game !== undefined && game <= 120) &&
		eyes.withEnds(n.t0, () => overHalf(team, P)) >= 0
	) {
		const q = eyes.shoes(n.to.pid, n.t1);
		const over = Math.min(
			...q
				.filter((x) => x.down)
				.map((x) =>
					Math.min(
						...eyes.withEnds(n.t0, () => [
							overHalf(team, x.heel),
							overHalf(team, x.toe),
						]),
					),
				),
		);
		if (over < -INCH) {
			call("throwInBack", n.t1, n.to.pid, -over, line.type);
		}
	}
};

// (How long he lets a man stay in the lane without the ball, ms, as the NBA's
// do: see rules.ts staysFor.)
const LET_STAY = STAYS_MOST * 100;
// THE BIG COUNTS: everybody on the floor, a tenth at a time.
const inTheLane = (eyes: Eyes, call: Call) => {
	const { tl } = eyes;
	const EVERY = 100;
	const men = [...tl.tracks.values()].filter((tr) => tr.pid >= 0);
	const since = new Map<number, number>();
	const alone = new Map<number, number>();
	const away = new Map<number, number>();
	let j = 0;
	let has: { team: Side; front: boolean } | undefined;
	let odd: number | undefined;
	let had: number | undefined;
	const clear = (m: Map<number, number>) => {
		m.clear();
	};
	// (On his way out as the third second ends - or up with his shot: neither is
	// called, so long as he is gone soon.)
	const leaving = (pid: number, t0: number, t1: number, team: Side) => {
		let was = Infinity;
		for (let t = t0; t <= t1; t += EVERY) {
			const P = eyes.at(pid, t);
			const deep = P ? eyes.withEnds(t, () => inLane(team, P)) : -Infinity;
			if (deep > was + 0.05) {
				return false;
			}
			was = deep;
		}
		return true;
	};
	const done = (
		rule: "threeSeconds" | "defensiveThree" | "offTheFloor",
		m: Map<number, number>,
		pid: number,
		t: number,
		most: number,
		shot = false,
	) => {
		const a = m.get(pid);
		if (a !== undefined) {
			m.delete(pid);
			const by = t - a - most;
			if (
				by > 0 &&
				!(shot && by <= UP_WITH_IT) &&
				!(
					rule !== "offTheFloor" &&
					has &&
					by <= IMMINENT &&
					leaving(pid, a + most, t, has.team)
				)
			) {
				call(rule, t, pid, by / 1000);
			}
		}
	};
	const start = Math.max(eyes.from, 0);
	for (let t = Math.ceil(start / EVERY) * EVERY; t < tl.end; t += EVERY) {
		while (j + 1 < tl.ball.length && tl.ball[j + 1]!.t0 <= t) {
			j += 1;
		}
		const s = tl.ball[j];
		if (!s) {
			break;
		}
		const holder = s.kind === "hold" ? s.pid : undefined;
		const pass = s.kind === "fly" && "pid" in s.from && "pid" in s.to;
		const dead = eyes.live.deadAt(t);
		if (dead || (!pass && holder === undefined)) {
			for (const m of [since, alone]) {
				for (const pid of m.keys()) {
					done(
						m === since ? "threeSeconds" : "defensiveThree",
						m,
						pid,
						t,
						m === since ? LET_STAY : 3000,
						m === alone || pid === had,
					);
				}
			}
			clear(away);
			has = undefined;
			odd = undefined;
			continue;
		}
		const on: { tr: Track; P: Pt }[] = [];
		for (const tr of men) {
			const P = floorSpotOf(tr, t);
			if (P && outBy(P) < 12) {
				on.push({ tr, P });
			}
		}
		if (holder !== undefined) {
			had = holder;
			const team = eyes.team(holder);
			const P = eyes.at(holder, t);
			if (!has || has.team !== team) {
				clear(since);
				clear(alone);
				has = { team, front: false };
			}
			if (P && eyes.withEnds(t, () => overHalf(team, P)) > 1) {
				has.front = true;
			}
		}
		if (!has?.front) {
			continue;
		}
		const { team } = has;
		// (The man on the ball may stand off him, wherever he is.)
		let onBall: number | undefined;
		if (holder !== undefined) {
			const H = eyes.at(holder, t)!;
			let near = Infinity;
			for (const { tr, P } of on) {
				const d = tr.team === team ? Infinity : dist(P, H);
				if (d < near) {
					near = d;
					onBall = tr.pid;
				}
			}
		}
		const counts = [0, 0];
		for (const { tr, P } of on) {
			// (Behind the line after a drive, he is out there still: not over a
			// sideline, where the benches are.)
			if (P.y > -3 && P.y < COURT_H + 3) {
				counts[tr.team] = counts[tr.team]! + 1;
			}
		}
		if (counts[0] !== 5 || counts[1] !== 5) {
			odd ??= t;
			if (t - odd === 1000) {
				call("fiveMen", t, undefined, 1, counts.join("-"));
			}
		} else {
			odd = undefined;
		}
		eyes.withEnds(t, () => {
			for (const { tr, P } of on) {
				const { pid } = tr;
				const deep = inLane(team, P);
				if (tr.team === team) {
					if (outBy(P) > 0.3 && pid !== holder) {
						if (!away.has(pid)) {
							away.set(pid, t);
						}
					} else {
						done("offTheFloor", away, pid, t, 1000);
					}
				}
				let inside = deep > 1;
				if (!inside && deep > -1.6) {
					inside = eyes
						.shoes(pid, t)
						.some(
							(q) =>
								q.down &&
								Math.max(inLane(team, q.heel), inLane(team, q.toe)) +
									SHOE_HALF >
									0,
						);
				}
				if (tr.team === team) {
					if (inside) {
						if (!since.has(pid)) {
							since.set(pid, t);
						}
					} else {
						done("threeSeconds", since, pid, t, LET_STAY);
					}
				} else {
					const guards =
						!inside ||
						pid === onBall ||
						on.some((o) => o.tr.team === team && dist(o.P, P) < ARMS_LENGTH);
					if (!guards) {
						if (!alone.has(pid)) {
							alone.set(pid, t);
						}
					} else {
						done("defensiveThree", alone, pid, t, 3000);
					}
				}
			}
		});
	}
};

// AT THE FREE THROW LINE.
const atTheLine = (eyes: Eyes, events: RawEvent[], call: Call) => {
	const { tl } = eyes;
	for (const [i, b] of tl.beats.entries()) {
		if ((b.type !== "ft" && b.type !== "missFt") || b.actionStart < eyes.from) {
			continue;
		}
		const e = events[b.i];
		const pid = e?.pid as number;
		// (The ball off his hands for it: the last to leave them by its line.)
		const j = tl.ball.findLastIndex(
			(s) =>
				isPass(s) &&
				"pid" in s.from &&
				s.from.pid === pid &&
				!("pid" in s.to) &&
				s.to.z > 6 &&
				s.t0 <= b.actionStart + 50 &&
				s.t0 > b.actionStart - 3000,
		);
		const f = tl.ball[j] as Fly | undefined;
		if (!f) {
			continue;
		}
		let k = j - 1;
		while (
			tl.ball[k]?.kind === "hold" &&
			(tl.ball[k] as Hold).pid === pid &&
			k > 0
		) {
			k -= 1;
		}
		const had = tl.ball[k + 1]!.t0;
		if (f.t0 - had > 10_000) {
			call("tenSeconds", f.t0, pid, (f.t0 - had) / 1000 - 10);
		}
		const team = eyes.team(pid);
		eyes.withEnds(f.t0, () => {
			for (let t = f.t0; t <= f.t1; t += STEP) {
				const by = Math.max(
					...eyes
						.shoes(pid, t)
						.filter((q) => q.down || t > f.t0)
						.map(
							(q) =>
								FT_LINE_DEPTH +
								FT_LINE_WIDTH -
								Math.min(depthOf(team, q.heel), depthOf(team, q.toe)),
						),
				);
				if (by > INCH) {
					call("shooterLine", t, pid, by);
					break;
				}
			}
			for (const tr of tl.tracks.values()) {
				if (tr.pid < 0 || tr.pid === pid) {
					continue;
				}
				const P = floorSpotOf(tr, f.t0);
				if (!P || outBy(P) > 0.5) {
					continue;
				}
				const across = Math.abs(P.y - COURT_H / 2);
				const d = depthOf(team, P);
				if (d < FT_LINE_DEPTH && across < lines.laneHalf + 4) {
					const by = Math.max(
						...eyes
							.shoes(tr.pid, f.t0)
							.filter((q) => q.down)
							.map((q) => Math.max(inLane(team, q.heel), inLane(team, q.toe))),
					);
					if (by > INCH) {
						call("laneEarly", f.t0, tr.pid, by);
					}
				} else {
					const far = Math.hypot(d - 5.25, across);
					const arc = d < 14 ? lines.corner - across : lines.arc - far;
					const by = Math.max(arc, FT_LINE_DEPTH - d);
					if (by > INCH) {
						call("laneBehind", f.t0, tr.pid, by, i.toString());
					}
				}
			}
		});
	}
};

// WHERE NOBODY MAY TOUCH IT (Rule 11): on its way down to the ring from a shot,
// all of it over the ring - or off the glass, up there - and over the ring
// itself, whoever shot it, however it got there.
const BALL_R = 0.39;
const RING_R = 0.75;
const RING_Z = 10;
const upThere = (eyes: Eyes, call: Call) => {
	const { tl } = eyes;
	const { ball } = tl;
	// The shot in the air, if it hasn't been on the ring yet.
	let shot: { pid: number; glass: boolean } | undefined;
	for (let j = 1; j < ball.length; j++) {
		const s = ball[j]!;
		const was = ball[j - 1]!;
		if (s.t0 < Math.max(0, eyes.from) || eyes.live.deadAt(s.t0)) {
			shot = undefined;
			continue;
		}
		const off = s.kind === "fly" && "pid" in s.from ? s.from.pid : undefined;
		const touched =
			s.kind === "hold"
				? s.pid
				: (off ??
					// (Knocked away: off a hand, not the ring.)
					(shot && was.kind === "fly" && s.kind === "fly" ? -1 : undefined));
		if (touched !== undefined && was.kind !== "hold") {
			const B = eyes.ball(s.t0);
			const [dx, dy] = eyes.withEnds(s.t0, () => [
				Math.min(...([0, 1] as const).map((k) => Math.abs(B.x - rimX(k)))),
				B.y - COURT_H / 2,
			]);
			const over = B.z - BALL_R - RING_Z;
			const pid = touched === -1 ? undefined : touched;
			if (over > 0 && Math.hypot(dx, dy) < RING_R) {
				call("goaltending", s.t0, pid, over, "over the ring");
			} else if (
				shot &&
				over > INCH &&
				(shot.glass || eyes.ball(s.t0 - 30).z > B.z)
			) {
				call("goaltending", s.t0, pid, over, shot.glass ? "glass" : "down");
			}
		}
		if (off !== undefined && s.kind === "fly" && !("pid" in s.to)) {
			shot = s.to.z > 6 ? { pid: off, glass: false } : undefined;
		} else if (s.kind === "path" && shot) {
			const { pts } = s;
			for (let k = 0; k + 2 < pts.length; k += 3) {
				const [d, deep] = eyes.withEnds(s.t0, () => {
					const x = Math.min(
						...([0, 1] as const).map((e) => Math.abs(pts[k]! - rimX(e))),
					);
					return [
						Math.hypot(x, pts[k + 1]! - COURT_H / 2),
						Math.min(pts[k]!, COURT_W - pts[k]!),
					];
				});
				if (
					Math.abs(d! - RING_R) < 0.45 &&
					Math.abs(pts[k + 2]! - RING_Z) < 0.5
				) {
					shot = undefined;
					break;
				}
				shot.glass ||= deep! < 4.5;
			}
		} else {
			shot = undefined;
		}
	}
};

// WHAT THE WHISTLE IS FOR: a foul on a live ball, and a charge taken outside
// the arc round the basket.
const FOULS = new Set(["foul", "shootingFoul", "andOne", "offensive"]);
const ARC = 4;
const whistled = (
	eyes: Eyes,
	clocks: ReturnType<typeof buildClocks>,
	call: Call,
) => {
	const { tl } = eyes;
	for (const f of tl.fx) {
		if (
			f.kind !== "whistle" ||
			f.call === undefined ||
			!FOULS.has(f.call) ||
			f.t < Math.max(0, eyes.from)
		) {
			continue;
		}
		// (The contact itself, a beat before it is blown.)
		const hit = f.t - 200;
		if (f.call !== "andOne" && f.call !== "shootingFoul") {
			if (eyes.live.deadAt(hit) || (gameClockAt(clocks, hit - 200) ?? 1) <= 0) {
				call("lateFoul", f.t, f.pid, 1, f.call);
			}
		}
		if (f.call !== "offensive") {
			continue;
		}
		for (const tr of tl.tracks.values()) {
			const a = tr.acts.find(
				(x) =>
					(x.anim === "chargeDown" || x.anim === "takeCharge") &&
					Math.abs(x.t0 - hit) < 400,
			);
			if (!a) {
				continue;
			}
			const least = eyes.withEnds(f.t, () =>
				Math.min(
					...eyes
						.shoes(tr.pid, a.t0)
						.flatMap((q) =>
							[q.heel, q.toe].map((p) =>
								Math.min(
									...([0, 1] as const).map((side) =>
										dist(p, { x: rimX(side), y: COURT_H / 2 }),
									),
								),
							),
						),
				),
			);
			if (least < ARC - INCH) {
				call("restrictedArea", a.t0, tr.pid, ARC - least);
			}
		}
	}
};

// THE TIP.
const TOP = 4;
const tippedOff = (eyes: Eyes, call: Call) => {
	const { tl } = eyes;
	for (const b of tl.beats) {
		if (b.type !== "jumpBall" || b.actionStart < eyes.from) {
			continue;
		}
		const t = b.actionStart - 20;
		// (Slower than this on its way up, ft/s, it is as high as it goes.)
		const up = (eyes.ball(t).z - eyes.ball(t - 40).z) / 0.04;
		if (up > TOP) {
			call("jumpEarly", t, undefined, up - TOP);
		}
		const c = tl.fx.findLast((f) => f.kind === "toss" && f.t < t)?.at ?? {
			x: MID,
			y: COURT_H / 2,
		};
		const inside: number[] = [];
		for (const tr of tl.tracks.values()) {
			const P = tr.pid >= 0 ? floorSpotOf(tr, t) : undefined;
			if (!P || dist(P, c) > 9) {
				continue;
			}
			const least = Math.min(
				...eyes
					.shoes(tr.pid, t)
					.flatMap((q) => [q.heel, q.toe].map((p) => dist(p, c))),
			);
			if (least < 6 - INCH) {
				inside.push(tr.pid);
			}
		}
		if (inside.length > 2) {
			call("jumpCircle", t, inside.at(-1), inside.length - 2);
		}
	}
};
