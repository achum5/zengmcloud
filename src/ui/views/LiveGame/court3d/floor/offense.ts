// THE TEST FLOOR: the five with the ball, each deciding from what he sees.
// The play (a ball screen at the top) gives each his part; how and when he
// does it is his own read of the floor.

import {
	ARC,
	add,
	cross,
	dist,
	dot,
	left,
	type Man,
	man,
	mul,
	onFloor,
	outsideArc,
	sees,
	seesBall,
	sub,
	toward,
	unit,
	fits,
	type Kind,
	type Plan,
	type V,
	type World,
} from "./world.ts";

// Who guards him, as the floor stands.
export const guardOf = (w: World, pid: number): Man | undefined => {
	for (const [d, o] of w.guards) {
		if (o === pid) {
			return man(w, d);
		}
	}
	return undefined;
};

const r01 = (w: World) => w.rand();

// The handler brings his man into the screen at about this pace (ft/s);
// comes off it at USE (real ball screens: about 11 the first second, 14 at
// most), a little less on downhill at a big sat back; at an open lane, DRIVE.
const APPROACH = 8;
const USE = 12;
const DRIVE = 16;

// THE MAN WITH THE BALL. Bouncing it where he is, working his man a little,
// till the screener is nearly there; then he times it - on into the screen
// at a jog, coming from the other side to set his man up, so he gets there
// as it is set; off the screener's shoulder at speed; then reads it - an
// open lane he takes, a big sat back gives him the pull-up, help coming
// over gives him the man it left.
export const handler = (w: World, m: Man) => {
	const rim = w.rim;
	const S = man(w, Number(m.mind.screener));
	const s = sees(w, m, S);
	const side = Number(m.mind.side);
	const u = toward(m.pos, rim);
	const D = guardOf(w, m.pid);
	const d = D ? sees(w, m, D) : undefined;
	const phase = m.mind.phase ?? "wait";
	// (It is gone from his hands, or going: he lets it.)
	if (phase === "shot" || phase === "passed" || onTheClock(w, m)) {
		return;
	}
	// Where the screen will be (behind his man, toward the side he is
	// going), and how soon the screener is there: how far, how fast he comes.
	const at = d ? screenSpot(d.pos, u, side) : s.pos;
	const closing = Math.max(4, dot(s.vel, toward(s.pos, at)));
	const eta = Math.max(0, dist(s.pos, at) - 0.9) / closing;
	const settled = Math.hypot(s.vel.x, s.vel.y) < 2 && dist(s.pos, at) < 2;
	// How long he takes to bring his man into it at a jog.
	const mine = Math.max(0, dist(m.pos, at) - 4.5) / APPROACH;
	if (phase === "wait") {
		if (eta < mine + 0.3 || settled) {
			m.mind.phase = "approach";
		} else {
			// (In to where he waits for it, unhurried; there, working his
			// man a step either way.)
			const spot = m.mind.spot as V;
			if (dist(m.pos, spot) > 2.5) {
				m.intent = {
					to: spot,
					pace: 3,
					arrive: true,
					face: rim,
					anim: "dribble",
				};
				return;
			}
			if (!m.mind.probe || w.t > Number(m.mind.probeTill)) {
				m.mind.probe = onFloor(
					add(
						add(spot, mul(left(u), (r01(w) - 0.5) * 3)),
						mul(u, (r01(w) - 0.5) * 2),
					),
				);
				m.mind.probeTill = w.t + 0.8 + r01(w) * 0.9;
			}
			m.intent = {
				to: m.mind.probe as V,
				pace: 4,
				arrive: true,
				face: rim,
				anim: "dribble",
			};
			return;
		}
	}
	if (m.mind.phase === "approach") {
		// Once it is set and he is on it: off it.
		if (dist(m.pos, s.pos) < 6 && (settled || eta < 0.15)) {
			m.mind.phase = "use";
		} else {
			// (A step the other way of it, so his man is set up for it.)
			const aim = onFloor(add(at, mul(left(u), -side)));
			m.intent = {
				to: aim,
				pace: eta > mine + 0.6 ? APPROACH * 0.6 : APPROACH,
				arrive: false,
				face: rim,
				anim: "dribble",
			};
			return;
		}
	}
	if (m.mind.phase === "use") {
		// Off his shoulder, tight to him, toward the rim.
		const past = dot(sub(m.pos, s.pos), toward(s.pos, rim));
		if (past > 0.8) {
			m.mind.phase = "read";
			// Downhill the way he came off: the elbow on that side, where a
			// big sat back gives him room; and how far out he likes to rise
			// from (his own range).
			m.mind.attack = onFloor(
				add(add(rim, mul(toward(rim, m.pos), 14)), mul(left(u), side * 8)),
			);
			m.mind.rise =
				w.plan?.read === "pull" ? 13 + r01(w) * 5.5 : 16.5 + r01(w) * 4;
		} else {
			// (Real ones go by a step off him, three feet or so, the line
			// running on past him toward the rim.)
			const t = toward(s.pos, rim);
			const by = add(add(s.pos, mul(left(t), side * 3)), mul(t, 3));
			m.intent = { to: onFloor(by), pace: USE, arrive: false, anim: "dribble" };
			return;
		}
	}
	// Coming off it: what does he see?
	const toRim = dist(m.pos, rim);
	const lane = onFloor(add(rim, mul(toward(rim, m.pos), 2.5)));
	const ahead = unit(sub(lane, m.pos));
	let inLane = Infinity;
	let nearest = Infinity;
	for (const o of w.men) {
		if (o.off) {
			continue;
		}
		const p = sees(w, m, o).pos;
		const r = sub(p, m.pos);
		const along = dot(r, ahead);
		nearest = Math.min(nearest, dist(p, m.pos));
		if (along > 0 && along < toRim && Math.abs(cross(ahead, r)) < 3.5) {
			inLane = Math.min(inLane, along);
		}
	}
	const beaten = d ? dot(sub(d.pos, m.pos), u) < 0.5 : true;
	const laneOpen = inLane > toRim - 3 || (beaten && inLane > 8);
	if (m.mind.phase === "read" && w.plan) {
		planned(w, m, w.plan, { toRim, lane, laneOpen, ahead });
		return;
	}
	if (m.mind.phase === "read") {
		if (toRim < 7) {
			shoot(w, m, "layup");
			return;
		}
		if (inLane > toRim - 3 || (beaten && inLane > 8)) {
			m.intent = { to: lane, pace: DRIVE, arrive: false, anim: "dribble" };
			return;
		}
		// Room to rise up in his range (a big sat back): the pull-up.
		if (toRim < Number(m.mind.rise) && toRim > 11 && nearest > 4.5) {
			m.mind.phase = "pullup";
		} else {
			// A man left open by the help: the ball to him.
			const open = openMan(w, m);
			if (open && toRim < 20) {
				pass(w, m, open);
				return;
			}
			const attack = m.mind.attack as V;
			m.intent = {
				to: dist(m.pos, attack) > 3 ? attack : add(m.pos, mul(ahead, 6)),
				pace: USE - 1,
				arrive: false,
				anim: "dribble",
			};
			return;
		}
	}
	if (m.mind.phase === "pullup") {
		// (A three that drifted in on the stop: a step back out first.)
		if (w.plan?.read === "pull3" && outsideArc(rim, m.pos) < 0.5) {
			m.intent = {
				to: onFloor(add(rim, mul(toward(rim, m.pos), ARC + 2))),
				pace: 8,
				arrive: true,
				face: rim,
				anim: "dribble",
			};
			return;
		}
		m.intent = {
			to: add(m.pos, mul(unit(m.vel), 1)),
			pace: 4,
			arrive: true,
			face: rim,
			anim: "dribble",
		};
		if (Math.hypot(m.vel.x, m.vel.y) < 5) {
			rise(w, m, "pullup");
		}
	}
};

// Coming off the screen with the play's end in mind: still his own read of
// when, but what he is looking for is the coach's.
const planned = (
	w: World,
	m: Man,
	plan: Plan,
	at: { toRim: number; lane: V; laneOpen: boolean; ahead: V },
) => {
	const rim = w.rim;
	const { toRim, lane, laneOpen } = at;
	const attack = m.mind.attack as V;
	const goAttack = (pace: number) => {
		m.intent = {
			to: dist(m.pos, attack) > 3 ? attack : add(m.pos, mul(at.ahead, 6)),
			pace,
			arrive: false,
			anim: "dribble",
		};
	};
	const goLane = (pace: number) => {
		m.intent = { to: lane, pace, arrive: false, anim: "dribble" };
	};
	switch (plan.read) {
		case "pull":
			if (toRim < Number(m.mind.rise) || toRim < 11.5) {
				m.mind.phase = "pullup";
			} else {
				goAttack(USE - 1);
			}
			return;
		case "pull3":
			if (outsideArc(rim, m.pos) >= 0.8) {
				m.mind.phase = "pullup";
			} else {
				m.intent = {
					to: onFloor(add(rim, mul(toward(rim, m.pos), ARC + 2.5))),
					pace: USE,
					arrive: true,
					face: rim,
					anim: "dribble",
				};
			}
			return;
		case "drive":
			if (toRim < 5) {
				rise(w, m, "layup");
			} else {
				goLane(laneOpen ? DRIVE : USE + 1);
			}
			return;
		case "float":
			if (toRim < 8.5 && toRim > 4.5) {
				rise(w, m, "floater");
			} else {
				goLane(laneOpen ? DRIVE : USE + 1);
			}
			return;
		case "pass": {
			const R = man(w, plan.chain[1]!);
			if (ready(w, m, R, plan) || toRim < 6) {
				pass(w, m, R);
			} else if (R.role === "screener") {
				goAttack(USE - 1);
			} else {
				goLane(USE);
			}
		}
	}
};

// Is the man he means to give it to there for it, as he sees him: in his
// spot for it (rolled in, popped out, cut in, or - kicking out - once the
// drive has gone at the rim), nobody of theirs right on him, nothing of
// theirs on the line?
const ready = (w: World, m: Man, R: Man, plan: Plan): boolean => {
	const rim = w.rim;
	const r = sees(w, m, R).pos;
	if (R.role === "screener") {
		const there =
			plan.screen === "roll"
				? R.mind.phase === "roll" && dist(r, rim) < 15
				: R.mind.phase === "pop" && dist(r, R.mind.popTo as V) < 2.5;
		if (!there) {
			return false;
		}
	} else if (R.pid === plan.cutter) {
		if (dist(r, rim) > 10) {
			return false;
		}
	} else if (dist(m.pos, rim) > 19) {
		return false;
	}
	const line = sub(r, m.pos);
	const L = Math.hypot(line.x, line.y);
	for (const o of w.men) {
		if (o.off) {
			continue;
		}
		const q = sees(w, m, o).pos;
		if (dist(q, r) < 3.5) {
			return false;
		}
		const along = dot(sub(q, m.pos), unit(line));
		if (
			along > 2 &&
			along < L - 2 &&
			Math.abs(cross(unit(line), sub(q, m.pos))) < 2.2
		) {
			return false;
		}
	}
	return true;
};

// From the catch to the shot (s), by the shot he is getting it for: a
// three or a jumper from where he stands, a dribble or two in to a pull-up,
// a step in to the rim, or a move down low.
const CATCH: Record<Kind, number> = {
	three: 0.45,
	mid: 0.9,
	rim: 0.55,
	post: 0.7,
};
// Each pass on the way: in the air, and handled.
const LINK = 0.7;
// From the gather to the ball let go (s).
const GATHER = 0.35;

// THE CLOCK, for the man with the ball when the engine's shot is near: the
// shooter goes up when it is time, wherever he is; a man who has to give it
// on gives it now, if waiting would make the shot late. True when he did.
export const onTheClock = (w: World, m: Man): boolean => {
	const plan = w.plan;
	if (!plan || plan.dry || w.holder !== m.pid) {
		return false;
	}
	const r = plan.result;
	if (m.pid === r.shooter) {
		if (w.t >= r.t - GATHER) {
			shoot(w, m, "on the clock", r.t);
			return true;
		}
		return false;
	}
	const i = plan.chain.indexOf(m.pid);
	if (i < 0 || i === plan.chain.length - 1) {
		return false;
	}
	const passes = plan.chain.length - 1 - i;
	if (w.t >= r.t - GATHER - CATCH[r.kind] - passes * LINK) {
		pass(w, m, man(w, plan.chain[i + 1]!));
		return true;
	}
	return false;
};

// He goes up - when the clock says. Early, he holds it a beat, ball up,
// eyes on the rim, and lets it go on the engine's tick.
export const rise = (w: World, m: Man, why: string) => {
	const p = w.plan;
	const T = p && !p.dry && p.result.shooter === m.pid ? p.result.t : undefined;
	if (T !== undefined && T - w.t > GATHER + 0.02) {
		m.intent = { to: m.pos, pace: 0, arrive: true, face: w.rim, anim: "hold" };
		return;
	}
	shoot(w, m, why, T);
};

// THE MAN WHO HAS CAUGHT IT (not the man who brought it up): his shot, if
// it is his - from where he caught it if it is that shot, or a dribble or
// two to where it is (in to a jumper, out behind the line, in at the rim);
// or, a beat after the catch, on to the next man.
export const carrier = (w: World, m: Man) => {
	const plan = w.plan;
	const done = m.mind.phase === "shot" || m.mind.phase === "passed";
	if (!plan || done || onTheClock(w, m)) {
		return;
	}
	const rim = w.rim;
	const r = plan.result;
	const toRim = dist(m.pos, rim);
	if (m.pid !== r.shooter) {
		const i = plan.chain.indexOf(m.pid);
		const next = plan.chain[i + 1];
		if (next !== undefined && w.t - Number(m.mind.caughtAt ?? w.t) > 0.35) {
			pass(w, m, man(w, next));
		} else {
			m.intent = {
				to: m.pos,
				pace: 0,
				arrive: true,
				face: next !== undefined ? man(w, next).pos : rim,
				anim: "hold",
			};
		}
		return;
	}
	const there = fits(r.kind, rim, m.pos);
	// (A spot where that shot is, toward or away from the rim.)
	const want =
		r.kind === "three"
			? ARC + 2
			: r.kind === "mid"
				? toRim < 11
					? 13
					: 16
				: r.kind === "post"
					? 7
					: 3;
	if (there && (r.kind !== "rim" || toRim < 4.5)) {
		rise(w, m, r.kind === "rim" ? "finish" : "catch and shoot");
		return;
	}
	m.intent = {
		to: onFloor(add(rim, mul(toward(rim, m.pos), want))),
		pace: r.kind === "rim" || r.kind === "post" ? 14 : 10,
		arrive: r.kind !== "rim",
		face: rim,
		anim: "dribble",
	};
	if (there) {
		rise(w, m, "finish");
	}
};

// A teammate left by the help, as he sees it: the man guarding him has come
// off him toward the ball (nearer the man with it than to him, or in the
// way to the rim), nobody else of theirs is near him, and nothing of
// theirs is on the line to him.
const openMan = (w: World, m: Man): Man | undefined => {
	let best: { o: Man; room: number } | undefined;
	for (const o of w.men) {
		if (!o.off || o === m) {
			continue;
		}
		const p = sees(w, m, o).pos;
		const G = guardOf(w, o.pid);
		if (!G) {
			continue;
		}
		const g = sees(w, m, G).pos;
		if (dist(g, p) < 8 || dist(g, m.pos) > dist(g, p)) {
			continue;
		}
		let room = Infinity;
		const line = sub(p, m.pos);
		const L = Math.hypot(line.x, line.y);
		for (const d of w.men) {
			if (d.off) {
				continue;
			}
			const q = sees(w, m, d).pos;
			room = Math.min(room, dist(q, p));
			const along = dot(sub(q, m.pos), unit(line));
			if (
				along > 2 &&
				along < L - 2 &&
				Math.abs(cross(unit(line), sub(q, m.pos))) < 2.5
			) {
				room = 0;
			}
		}
		if (room > 6 && (!best || room > best.room)) {
			best = { o, room };
		}
	}
	return best?.o;
};

// It goes up: let go at `at` (the engine's tick) or a gather from now; in
// the air longer the farther out (a layup half a second, a three over a
// second); in or out as the engine has it - a miss off the iron back out
// over the floor, one way or the other.
export const shoot = (w: World, m: Man, why: string, at?: number) => {
	const t0 = at !== undefined ? Math.max(at, w.t + 0.12) : w.t + GATHER;
	const r = w.plan?.result;
	const d = dist(m.pos, w.rim);
	const back = toward(w.rim, m.pos);
	const turn = (w.rand() - 0.5) * 2.2;
	w.flight = w.shotUp = {
		from: { ...m.pos },
		to: { ...w.rim },
		t0,
		t1: t0 + 0.45 + d / 30,
		shot: true,
		made: r && r.shooter === m.pid ? r.made : undefined,
		off: {
			x: back.x * Math.cos(turn) - back.y * Math.sin(turn),
			y: back.x * Math.sin(turn) + back.y * Math.cos(turn),
		},
		peak: 2 + d * 0.18,
		by: m.pid,
	};
	w.over ??= { t: w.t, why: `${m.name}: ${why}` };
	m.mind.phase = "shot";
	m.intent = { to: m.pos, pace: 0, arrive: true, face: w.rim, anim: "shoot" };
};

export const pass = (w: World, m: Man, to: Man) => {
	// (Thrown to where he will be, the way he is going.)
	const r = sees(w, m, to);
	const T = dist(m.pos, r.pos) / 40;
	w.flight = {
		from: { ...m.pos },
		to: onFloor(add(r.pos, mul(r.vel, T + 0.15))),
		t0: w.t + 0.15,
		t1: w.t + 0.15 + T,
		toPid: to.pid,
		peak: 7,
		by: m.pid,
	};
	w.notes.push(`${w.t.toFixed(1)} ${m.name} passes to ${to.name}`);
	m.mind.phase = "passed";
	m.intent = { to: m.pos, pace: 0, arrive: true, face: to.pos, anim: "pass" };
};

// Where a ball screen is set on the man guarding it (u: the handler's way
// to the rim): real ones behind him, a couple of feet, and a foot over
// toward the side the ball is going - so going on that way, the man guarding
// it has to go round the screener.
const screenSpot = (d: V, u: V, side: number): V =>
	add(add(d, mul(u, 1.6)), mul(left(u), side * 1.4));

// THE SCREENER. Up to the man guarding the ball and set behind him, toward
// the side the ball is going - where the man will be as he gets there, not
// where he was; held till the ball is by his shoulder; then rolls to the
// rim, looking for it.
export const screener = (w: World, m: Man) => {
	const rim = w.rim;
	const H = man(w, Number(m.mind.handler));
	const h = sees(w, m, H);
	const side = Number(m.mind.side);
	const phase = m.mind.phase ?? "go";
	const D = guardOf(w, H.pid);
	const plan = w.plan;
	// (Not yet: the tempo is the coach's. He keeps his spot till then.)
	if (phase === "go" && plan && w.t < plan.goAt) {
		m.mind.home ??= { ...m.pos };
		spacer(w, m);
		return;
	}
	if (phase === "go") {
		if (!D) {
			m.mind.phase = "roll";
			return;
		}
		const d = sees(w, m, D);
		const spot = onFloor(screenSpot(d.pos, toward(h.pos, rim), side));
		if (dist(m.pos, spot) < 0.9 && Math.hypot(m.vel.x, m.vel.y) < 2.5) {
			m.mind.phase = "set";
			m.mind.setAt = w.t;
		} else {
			m.intent = {
				to: spot,
				pace: 15,
				arrive: true,
				face: h.pos,
				on: D.pid,
				anim: "run",
			};
			return;
		}
	}
	if (m.mind.phase === "set") {
		const by = dot(sub(h.pos, m.pos), toward(m.pos, rim)) > 0.5;
		if (by || w.t - Number(m.mind.setAt) > 1.8) {
			m.mind.phase = plan?.screen === "pop" ? "pop" : "roll";
			if (m.mind.phase === "pop") {
				// Out to his shot, away from the way the ball went: behind the
				// line for a three, the elbow for a jumper.
				const out = toward(rim, m.pos);
				const far = plan?.result.kind === "three" ? ARC + 1.8 : 16;
				m.mind.popTo = onFloor(
					add(add(rim, mul(out, far)), mul(left(out), side * 4)),
				);
			}
		} else {
			m.intent = {
				to: m.pos,
				pace: 0,
				arrive: true,
				planted: true,
				face: add(m.pos, mul(left(toward(h.pos, rim)), -side * 4)),
				anim: "screen",
			};
			return;
		}
	}
	if (m.mind.phase === "pop") {
		m.intent = {
			to: m.mind.popTo as V,
			pace: 11,
			arrive: true,
			face: seesBall(w, m),
			anim: "run",
		};
		return;
	}
	// Rolling: to the front of the rim, eyes on the ball.
	const spot = onFloor(add(rim, mul(toward(rim, m.pos), 4)));
	m.intent = {
		to: spot,
		pace: 16,
		arrive: true,
		face: seesBall(w, m),
		anim: "run",
	};
};

// THE OTHER THREE. On their spots, never stood dead - shifting a step,
// watching the ball - and when the man guarding one leaves him to help, he
// slides along the arc away from the ball into the space it left.
export const spacer = (w: World, m: Man) => {
	const ball = seesBall(w, m);
	const home = m.mind.home as V;
	// The coach's cutter: once the ball is coming off the screen at the
	// rim, in behind his man for it.
	const plan = w.plan;
	if (plan?.cutter === m.pid) {
		const H = man(w, plan.chain[0]!);
		const ph = H.mind.phase;
		if (m.mind.cut || ph === "read" || ph === "passed") {
			m.mind.cut = true;
			m.intent = {
				to: onFloor(add(w.rim, mul(toward(w.rim, m.pos), 3))),
				pace: 15,
				arrive: true,
				face: ball,
				anim: "run",
			};
			return;
		}
	}
	const D = guardOf(w, m.pid);
	let spot = home;
	// (In the corner he is as far from it as he gets: he stays.)
	if (D && m.mind.spot !== "corner") {
		const d = sees(w, m, D).pos;
		if (dist(d, m.pos) > 9 && dist(d, ball) < dist(m.pos, ball)) {
			// (Along the arc, away from the ball.)
			const out = toward(w.rim, home);
			const along = left(out);
			const k = cross(out, sub(ball, w.rim)) > 0 ? -1 : 1;
			spot = onFloor(add(home, mul(along, k * 4)));
		}
	}
	if (!m.mind.sway || w.t > Number(m.mind.swayTill)) {
		m.mind.sway = { x: (w.rand() - 0.5) * 2, y: (w.rand() - 0.5) * 2 };
		m.mind.swayTill = w.t + 1.2 + w.rand() * 1.8;
	}
	m.intent = {
		to: onFloor(add(spot, m.mind.sway as V)),
		pace: dist(m.pos, spot) > 3 ? 9 : 4,
		arrive: true,
		face: ball,
		anim: "walk",
	};
};

// THE SHOT UP, his side: he watches it; a big near the rim steps in for
// the miss; the rest stay where they are.
export const crash = (w: World, m: Man) => {
	const rim = w.rim;
	const near = dist(m.pos, rim) < 15;
	m.intent =
		m.big && near
			? {
					to: onFloor(add(rim, mul(toward(rim, m.pos), 5))),
					pace: 10,
					arrive: true,
					face: rim,
					anim: "run",
				}
			: { to: m.pos, pace: 0, arrive: true, face: rim, anim: "walk" };
};
