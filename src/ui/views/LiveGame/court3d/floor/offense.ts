// THE TEST FLOOR: the five with the ball, each deciding from what he sees.
// The play (a ball screen at the top) gives each his part; how and when he
// does it is his own read of the floor.

import {
	add,
	cross,
	dist,
	dot,
	left,
	type Man,
	man,
	mul,
	onFloor,
	sees,
	seesBall,
	sub,
	toward,
	unit,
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
	if (phase === "shot" || phase === "passed") {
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
			m.mind.rise = 16.5 + r01(w) * 4;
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
		m.intent = {
			to: add(m.pos, mul(unit(m.vel), 1)),
			pace: 4,
			arrive: true,
			face: rim,
			anim: "dribble",
		};
		if (Math.hypot(m.vel.x, m.vel.y) < 5) {
			shoot(w, m, "pullup");
		}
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

export const shoot = (w: World, m: Man, why: string) => {
	w.flight = w.shotUp = {
		from: { ...m.pos },
		to: { ...w.rim },
		t0: w.t + 0.35,
		t1: w.t + 1.35,
		shot: true,
		peak: 16,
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
			m.mind.phase = "roll";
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
