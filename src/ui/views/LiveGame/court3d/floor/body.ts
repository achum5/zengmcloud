// THE TEST FLOOR: a man's body taking him where his head sends him - no
// faster than a man goes, speeding up, slowing and turning no harder than
// real men do, round the men in his way, and never through anybody.

import {
	add,
	cross,
	DT,
	dot,
	heading,
	left,
	len,
	type Man,
	mul,
	onFloor,
	sub,
	turnOf,
	unit,
	type V,
	type World,
} from "./world.ts";

// Real tracking (4 NBA games, all ten men, live play, measured over 0.4 s):
// speeding up at most about 14 ft/s each second from slow, 10 at a sprint;
// slowing 15; bending his way (sideways) 17. Top speed 21.8 ft/s, one
// moment in a thousand.
const UP = 14;
const UP_FAST = 9.5;
const DOWN = 15;
const SIDE = 17;
const SPRINT = 21.5;
const DRIBBLE = 18.5;
// Taking a corner (real tracking: men keep about 6 ft/s through a cut,
// bending their way all through it): rounded, not stopped and turned, when
// it bends no more than ROUND and he has room for it - the spot farther
// than ROUND_ROOM turns of his circle at the pace he's going; slowing for
// the turn still to come (half of it counted).
const ROUND = (110 * Math.PI) / 180;
const ROUND_ROOM = 1.5;
const ROUND_EASE = 0.5;
// Going sideways to the way he faces (a slide) or backward, no faster.
const SLIDE = 12;
const BACK = 9;
// Half a man's width (feet), and how near (middle to middle) he lets
// anybody come going by - closer only to a man he means to be on.
const BODY = 1.15;
const ROOM = 2.7;
const ROOM_ON = 2.25;
// How far ahead (s) he sees himself running into somebody.
const LOOK = 0.7;
// Settling on a spot: no faster than this many times the feet left (/s).
const SETTLE = 2.5;
// How quick he turns his chest (radians a second), stood and at speed.
const TURN_SLOW = 11;
const TURN_FAST = 6;

// The way and pace his head wants, before anybody is in his way.
const wanted = (m: Man): V => {
	const it = m.intent;
	const d = sub(it.to, m.pos);
	const L = len(d);
	if (L < 0.2) {
		return { x: 0, y: 0 };
	}
	let pace = it.pace * m.quick;
	if (it.arrive) {
		// (Easing in the last of it, the way a man settles on a spot rather
		// than braking dead on it.)
		pace = Math.min(
			pace,
			Math.sqrt(2 * DOWN * 0.6 * Math.max(0, L - 0.15)),
			SETTLE * L,
		);
	}
	return mul(unit(d), pace);
};

// Round the men in his way: anybody he would come within ROOM of in the
// next LOOK seconds going as he wants, he bends to go by on the side they
// are already on - more the nearer and the sooner.
const around = (w: World, m: Man, want: V): V => {
	const speed = len(want);
	if (speed < 0.5) {
		return want;
	}
	const u = unit(want);
	let bend = { x: 0, y: 0 };
	for (const o of w.men) {
		if (o === m) {
			continue;
		}
		const rx = o.pos.x - m.pos.x;
		const ry = o.pos.y - m.pos.y;
		if (rx * rx + ry * ry > 100) {
			continue;
		}
		const rp = { x: rx, y: ry };
		const room = m.intent.on === o.pid ? ROOM_ON : ROOM;
		const rv = sub(o.vel, want);
		const rv2 = dot(rv, rv);
		const tc = rv2 > 1e-6 ? Math.min(LOOK, Math.max(0, -dot(rp, rv) / rv2)) : 0;
		const near = add(rp, mul(rv, tc));
		const d = len(near);
		if (d >= room) {
			continue;
		}
		// (Which side of his way he is on - straight ahead, the side the
		// floor has more room.)
		let side = Math.sign(cross(u, near));
		if (Math.abs(cross(u, near)) < 0.2) {
			side = cross(u, sub({ x: 47, y: 25 }, m.pos)) >= 0 ? -1 : 1;
		}
		const k = ((room - d) / room) * (1 - tc / LOOK);
		// Away from him across his way - and, right on him, easing off too.
		bend = add(bend, mul(left(u), -side * k * Math.max(speed, 5)));
		if (tc < 0.25 && dot(u, rp) > 0) {
			bend = add(bend, mul(u, -k * speed * 0.5));
		}
	}
	return add(want, bend);
};

// One tick of every man's body.
export const moveAll = (w: World) => {
	const wants = w.men.map((m) => around(w, m, wanted(m)));
	w.men.forEach((m, i) => {
		const want = wants[i]!;
		const v = m.vel;
		const sp = len(v);
		let nv: V;
		const dv = sub(want, v);
		if (sp < 0.5) {
			const L = len(dv);
			nv = L > UP * DT ? add(v, mul(dv, (UP * DT) / L)) : want;
		} else {
			const u = mul(v, 1 / sp);
			const up =
				sp < 10 ? UP : UP - (UP - UP_FAST) * Math.min(1, (sp - 10) / 8);
			const ws = len(want);
			const ang = ws > 1 ? turnOf(heading(v), heading(want)) : Math.PI;
			const far = len(sub(m.intent.to, m.pos));
			if (Math.abs(ang) < ROUND && far > (ROUND_ROOM * sp * sp) / SIDE) {
				// (Going on at it with a way to turn: round, the way real men
				// take a corner - his way bent as hard as his legs bend it,
				// his pace kept but for what is left of the turn.)
				const most = (SIDE * DT) / sp;
				const d = Math.max(-most, Math.min(most, ang));
				const h = heading(v) + d;
				const keep = ws * Math.cos((ang - d) * ROUND_EASE);
				const ns = sp + Math.max(-DOWN * DT, Math.min(up * DT, keep - sp));
				nv = { x: Math.cos(h) * ns, y: Math.sin(h) * ns };
			} else {
				const along = Math.min(up * DT, Math.max(-DOWN * DT, dot(dv, u)));
				let across = sub(dv, mul(u, dot(dv, u)));
				const al = len(across);
				if (al > SIDE * DT) {
					across = mul(across, (SIDE * DT) / al);
				}
				nv = add(add(v, mul(u, along)), across);
			}
		}
		// No faster than his legs go the way he faces.
		const ns = len(nv);
		if (ns > 0.5) {
			const off = Math.abs(turnOf(m.face, heading(nv)));
			let most =
				(m.intent.anim.startsWith("dribble") ? DRIBBLE : SPRINT) * m.quick;
			if (m.intent.face) {
				if (off > (100 * Math.PI) / 180) {
					most = Math.min(most, BACK);
				} else if (off > (55 * Math.PI) / 180) {
					most = Math.min(most, SLIDE * m.quick);
				}
			}
			if (ns > most) {
				nv = mul(nv, most / ns);
			}
		}
		m.vel = nv;
		m.pos = onFloor(add(m.pos, mul(nv, DT)), 0.5);
		// His chest round to what he faces - or, with nothing to face, the
		// way he goes.
		const f = m.intent.face
			? heading(sub(m.intent.face, m.pos))
			: len(nv) > 2
				? heading(nv)
				: m.face;
		const rate = len(nv) < 6 ? TURN_SLOW : TURN_FAST;
		const d = turnOf(m.face, f);
		m.face += Math.max(-rate * DT, Math.min(rate * DT, d));
	});
	// Nobody through anybody: two men closer than two halves of a body are
	// pushed apart - a man planted (a screen set) giving next to nothing.
	for (let i = 0; i < w.men.length; i++) {
		for (let j = i + 1; j < w.men.length; j++) {
			const a = w.men[i]!;
			const b = w.men[j]!;
			const dx = b.pos.x - a.pos.x;
			const dy = b.pos.y - a.pos.y;
			if (dx * dx + dy * dy >= 4 * BODY * BODY) {
				continue;
			}
			const d = { x: dx, y: dy };
			const L = len(d);
			const u = L > 1e-6 ? mul(d, 1 / L) : { x: 1, y: 0 };
			const give = (m: Man) => (m.intent.planted ? 0.1 : 1);
			const ga = give(a);
			const gb = give(b);
			const over = 2 * BODY - L;
			a.pos = add(a.pos, mul(u, (-over * ga) / (ga + gb)));
			b.pos = add(b.pos, mul(u, (over * gb) / (ga + gb)));
			// (And neither goes on into the other.)
			const closing = dot(sub(a.vel, b.vel), u);
			if (closing > 0) {
				a.vel = sub(a.vel, mul(u, (closing * ga) / (ga + gb)));
				b.vel = add(b.vel, mul(u, (closing * gb) / (ga + gb)));
			}
		}
	}
};
