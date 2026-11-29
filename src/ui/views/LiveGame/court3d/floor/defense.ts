// THE TEST FLOOR: the five without the ball, each playing what he sees - a
// beat late, from where he faces.

import { guardOf, laneFor } from "./offense.ts";
import {
	add,
	cross,
	dist,
	dot,
	left,
	len,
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

// Real tracking (4 NBA games, half court): the man on the ball plays 5.4 ft
// off him (median; 3.5 to 6.4 the middle half) and gets going 0.2 s after
// he takes off. (Played from a little farther, 6.2: measured from the
// middle of each man, and the floor's men are caught up on more.) Off the
// ball, a share of the way from his man to the rim and over toward the
// ball: a quarter of the way and half a foot over with
// his man within 15 ft of the ball, almost half and two feet over past 35.
const CUSHION = 6.2;
const HELP_NEAR = 0.25;
const HELP_FAR = 0.45;
const OVER_NEAR = 0.5;
const OVER_FAR = 2;
// (How far a help man's shade moves a think, ft: 2.5 ft/s - real help men
// are on the move most of the time, 3.7 ft/s on average, still a fifth.)
const SHADE_EASE = 0.25;
// (How far where he has the ball moves a think, ft: 20 ft/s.)
const BALL_EASE = 2;
// A man who steps in to help stays in it at least this long (s).
const HELP_COMMIT = 0.8;
// A stunt at a drive past his man: this share of the way from his man to the
// ball (his man near it, or farther off), held this long once it stops.
const STUNT_NEAR = 0.5;
const STUNT_FAR = 0.65;
const STUNT_HOLD = 0.8;
// A big sat back in a drop (real ball screens, 4 games): about 10 ft back
// of the ball with it 26+ ft out, about 5 back with it coming in at 18 -
// never deeper than 8 ft off the rim, nor higher than 19.
const DROP_DEEP = 8;
const DROP_HIGH = 19;
const DROP_BACK_FAR = 10;
const DROP_LEAD = 0.4;
const DROP_BACK_NEAR = 5;

// THE MAN ON THE BALL. Between him and the rim, a cushion off him, his
// chest to him, sliding with him; beaten, he turns and runs to cut him off.
// A screen in his way he fights over the top of - he goes round the
// screener on the ball's side, losing what that costs him.
export const onBall = (w: World, m: Man, H: Man) => {
	const rim = w.rim;
	const h = sees(w, m, H);
	const u = toward(h.pos, rim);
	const far = dist(h.pos, rim);
	// (Each his own: some up on the ball, some sat back a step.)
	const own = ((m.pid * 7919) % 100) / 100 - 0.5;
	const cushion =
		CUSHION + own * 1.6 + (far > 28 ? 1.2 : 0) - (far < 18 ? 1.5 : 0);
	const spot = onFloor(add(h.pos, mul(u, cushion)));
	// Level with him or behind: beaten.
	const ahead = dot(sub(m.pos, h.pos), u);
	if (ahead < 1.2 && len(h.vel) > 6) {
		m.intent = {
			to: onFloor(add(add(h.pos, mul(u, 2.5)), mul(h.vel, 0.35))),
			pace: 20,
			arrive: false,
			anim: "run",
		};
		return;
	}
	// A screener between him and where he has to be: over the top of him -
	// caught on it, a step lost: he comes round the ball's side of it on
	// the man's hip, trailing him, not through him.
	for (const o of w.men) {
		if (!o.off || o === H) {
			continue;
		}
		const p = sees(w, m, o).pos;
		const way = sub(spot, m.pos);
		const L = len(way);
		const along = dot(sub(p, m.pos), unit(way));
		if (
			L > 1.5 &&
			along > 0 &&
			along < L + 1 &&
			Math.abs(cross(unit(way), sub(p, m.pos))) < 2.6
		) {
			const hv = len(h.vel) > 3 ? unit(h.vel) : toward(h.pos, rim);
			const hip = onFloor(add(h.pos, mul(hv, -2.6)));
			const top = onFloor(add(p, mul(toward(p, h.pos), 2.6)));
			m.intent = {
				to: dist(m.pos, top) < dist(m.pos, hip) ? hip : top,
				pace: 13,
				arrive: false,
				face: h.pos,
				anim: "slide",
			};
			return;
		}
	}
	m.intent = {
		to: spot,
		pace: 14,
		arrive: true,
		face: h.pos,
		anim: dist(m.pos, spot) > 1 ? "slide" : "guard",
	};
};

// OFF THE BALL. Toward the rim off his man and over toward the ball, more
// the farther his man is from it, facing between the two. His man with it:
// out to him. A drive coming that the man on the ball has lost: the man
// nearest its way steps into it. The screener's man, a ball screen coming,
// sits back between the ball and the rim (a drop).
export const offBall = (w: World, m: Man, M: Man) => {
	const rim = w.rim;
	let ball = seesBall(w, m);
	const mm = sees(w, m, M);
	// Closing out, the ball on its way to his man (once he has seen it go)
	// or just caught: to where he gets it, a few feet off, chest to him.
	const f = w.flight;
	const to =
		w.holder === M.pid
			? mm.pos
			: f && !f.shot && f.toPid === M.pid && w.t - f.t0 >= m.react
				? f.to
				: undefined;
	if (to) {
		m.intent = {
			to: onFloor(add(to, mul(toward(to, rim), 4))),
			pace: 16,
			arrive: true,
			face: mm.pos,
			anim: "run",
		};
		return;
	}
	const H = w.holder !== undefined ? man(w, w.holder) : undefined;
	const h = H ? sees(w, m, H) : undefined;
	// The help: a drive into the lane past his man. Once he goes he is
	// gone - committed for a beat, not in and out with every look.
	if (H && h && (w.t < Number(m.mind.helpTill ?? 0) || helper(w, m, H))) {
		if (w.t >= Number(m.mind.helpTill ?? 0)) {
			m.mind.helpTill = w.t + HELP_COMMIT;
		}
		const into = onFloor(add(h.pos, mul(unit(h.vel), 4)));
		m.intent = { to: into, pace: 17, arrive: false, face: h.pos, anim: "run" };
		return;
	}
	// The big in a drop: his man screening for the ball - and, the screen
	// used, till the man on the ball is back in front of it (holding the
	// ball up meanwhile, a few feet in front of it).
	if (
		H &&
		h &&
		w.coverage === "drop" &&
		M.role === "screener" &&
		w.plan?.screen !== "none" &&
		(dist(mm.pos, h.pos) < 12 || (lost(w, m, H) && dist(h.pos, rim) < 26))
	) {
		// (Where the ball will be in a moment: he gives ground ahead of it,
		// not after it.)
		const hp = add(h.pos, mul(h.vel, DROP_LEAD));
		const hf = dist(hp, rim);
		const k = Math.min(1, Math.max(0, (hf - 18) / 8));
		const back = Math.min(
			DROP_HIGH,
			Math.max(
				DROP_DEEP,
				hf - (DROP_BACK_NEAR + (DROP_BACK_FAR - DROP_BACK_NEAR) * k),
			),
		);
		m.intent = {
			to: onFloor(add(rim, mul(toward(rim, hp), back))),
			pace: 13,
			arrive: true,
			face: h.pos,
			anim: "slide",
		};
		return;
	}
	// THE GAP: the ball driven in past his man, near him - a step at it, the
	// way real men off the ball stunt at a drive (and so close out from 10
	// to 15 ft when it is kicked out to his man); back once it stops coming.
	if (H && h && stunting(w, m, mm.pos, h)) {
		m.mind.stuntTill = w.t + STUNT_HOLD;
	}
	if (H && h && w.t < Number(m.mind.stuntTill ?? 0)) {
		const k = dist(mm.pos, h.pos) < 14 ? STUNT_NEAR : STUNT_FAR;
		m.intent = {
			to: onFloor(add(mm.pos, mul(sub(h.pos, mm.pos), k))),
			pace: 13,
			arrive: true,
			face: h.pos,
			anim: "slide",
		};
		return;
	}
	// (The ball followed with his eyes, not jumped to: gone across the floor
	// on a pass, he comes round to it over a beat or two.)
	const had = (m.mind.ballAt as V | undefined) ?? ball;
	const db = sub(ball, had);
	const Lb = len(db);
	const seen = Lb > BALL_EASE ? add(had, mul(db, BALL_EASE / Lb)) : { ...ball };
	m.mind.ballAt = seen;
	ball = seen;
	const far = dist(mm.pos, ball);
	const k = Math.min(1, Math.max(0, (far - 15) / 20));
	const share = HELP_NEAR + (HELP_FAR - HELP_NEAR) * k;
	const over = OVER_NEAR + (OVER_FAR - OVER_NEAR) * k;
	const base = add(mm.pos, mul(sub(rim, mm.pos), share));
	// (Never set dead on it: a step in toward the ball and back, a shade
	// up the line or down it - a stunt, a show - the way real men off the
	// ball keep moving: still only a fifth of the time.)
	// (Eased from one to the next, not jumped to.)
	if (m.mind.shadeTo === undefined || w.t > Number(m.mind.shadeTill)) {
		const way = toward(base, ball);
		const a = (w.rand() - 0.35) * 4;
		const b = (w.rand() - 0.5) * 4;
		m.mind.shadeTo = add(mul(way, a), mul(left(way), b));
		m.mind.shadeTill = w.t + 0.5 + w.rand() * 1.1;
	}
	const was = (m.mind.shade as V | undefined) ?? (m.mind.shadeTo as V);
	const d = sub(m.mind.shadeTo as V, was);
	const L = Math.hypot(d.x, d.y);
	m.mind.shade =
		L > SHADE_EASE ? add(was, mul(d, SHADE_EASE / L)) : m.mind.shadeTo;
	const spot = onFloor(
		add(add(base, mul(toward(base, ball), over)), m.mind.shade as V),
	);
	const gap = dist(m.pos, spot);
	m.intent = {
		to: spot,
		pace: gap > 6 ? 15 : Math.min(8, 1.5 + gap * 1.4),
		arrive: true,
		face: add(mul(mm.pos, 0.5), mul(ball, 0.5)),
		anim: gap > 6 ? "run" : "help",
	};
};

// Is the ball driven in at his gap - coming at the rim inside 22 ft, in
// past his man's level, his man near it and he near it (as he sees it)?
const stunting = (w: World, m: Man, mm: V, h: { pos: V; vel: V }): boolean => {
	const toRim = dist(h.pos, w.rim);
	return (
		toRim < 22 &&
		dot(h.vel, toward(h.pos, w.rim)) > 4 &&
		toRim < dist(mm, w.rim) - 2 &&
		dist(mm, h.pos) < 20 &&
		dist(m.pos, h.pos) < 18
	);
};

// The man on the ball not between it and the rim, as he sees it.
const lost = (w: World, m: Man, H: Man): boolean => {
	const D = guardOf(w, H.pid);
	if (!D) {
		return true;
	}
	const h = sees(w, m, H).pos;
	return dot(sub(sees(w, m, D).pos, h), toward(h, w.rim)) < 1.5;
};

// Is he the one to step into this drive? It is a drive (in at the rim,
// quick, within 18 ft of it), the man on the ball is behind it, and of the
// men off the ball he is the nearest its way (as he sees it).
const helper = (w: World, m: Man, H: Man): boolean => {
	const h = sees(w, m, H);
	const rim = w.rim;
	if (dist(h.pos, rim) > 18 || dot(h.vel, toward(h.pos, rim)) < 8) {
		return false;
	}
	const D = guardOf(w, H.pid);
	if (D) {
		const d = sees(w, m, D).pos;
		if (dot(sub(d, h.pos), toward(h.pos, rim)) > 1) {
			return false;
		}
	}
	const at = add(h.pos, mul(unit(h.vel), 5));
	let best: Man | undefined;
	let bd = Infinity;
	for (const o of w.men) {
		if (o.off || o === D) {
			continue;
		}
		const p = o === m ? m.pos : sees(w, m, o).pos;
		const dd = dist(p, at);
		if (dd < bd) {
			bd = dd;
			best = o;
		}
	}
	return best === m && bd < 14;
};

// THE SHOT UP, his side: with his man near the rim, in between them, a
// step off him, back to him (a box out); farther out, he turns and watches.
export const boxOut = (w: World, m: Man) => {
	const pid = w.guards.get(m.pid);
	if (pid === undefined) {
		return;
	}
	const M = sees(w, m, man(w, pid));
	const rim = w.rim;
	if (dist(M.pos, rim) < 16) {
		m.intent = {
			to: onFloor(add(M.pos, mul(toward(M.pos, rim), 2.6))),
			pace: 12,
			arrive: true,
			face: rim,
			on: pid,
			anim: "slide",
		};
	} else {
		m.intent = { to: m.pos, pace: 0, arrive: true, face: rim, anim: "guard" };
	}
};

// Each of the five: whom he guards decides which of the two he plays.
// THE TURNOVER'S THIEF (see Result.lose): a beat before the man with it
// lets it go he reads it - and jumps the lane of the pass, there as it
// comes, or gets in on the ball as he gathers. (How long before, s.)
// A man in on a turnover the ball is kept for (see Result.lose `on`) - the
// thief poking it loose, the man taking the charge: from this long before
// (s), he goes to be where the game has him at it.
const READ = 0.45;
const IN_AT = 0.9;
const ON_GO = 1.8;
const stealing = (w: World, m: Man): boolean => {
	const p = w.plan;
	const lose = p?.result.lose;
	if (!p || p.dry || !lose) {
		return false;
	}
	const V = man(w, p.result.shooter);
	const on = lose.on;
	if (on?.pid === m.pid && w.t >= lose.by - ON_GO && w.t <= lose.by) {
		const till = Math.max(0.1, lose.by - w.t);
		const d = dist(m.pos, on.at);
		m.intent = {
			to: on.at,
			pace: Math.min(18, Math.max(3, (d / till) * 1.15)),
			arrive: true,
			face: V.pos,
			on: V.pid,
			anim: d < 8 ? "slide" : "run",
		};
		return true;
	}
	if (lose.thief !== m.pid || w.holder !== p.result.shooter || w.flight) {
		return false;
	}
	if (lose.how === "strip" && w.t >= p.result.t - IN_AT) {
		// (A step off him on the side he is on, going with him.)
		const at = onFloor(add(V.pos, mul(toward(V.pos, m.pos), 1.7)));
		m.intent = {
			to: add(at, mul(V.vel, 0.2)),
			pace: 16,
			arrive: false,
			face: V.pos,
			anim: "slide",
		};
		return true;
	}
	if (lose.how === "pick" && w.t >= p.result.t - READ) {
		w.steal ??= laneFor(w, V, m);
		const at = w.steal.at;
		const till = Math.max(0.1, lose.by - w.t);
		m.intent = {
			to: at,
			pace: Math.min(20, Math.max(6, (dist(m.pos, at) / till) * 1.1)),
			arrive: true,
			face: V.pos,
			anim: "run",
		};
		return true;
	}
	return false;
};

export const defend = (w: World, m: Man) => {
	if (stealing(w, m)) {
		return;
	}
	const pid = w.guards.get(m.pid);
	if (pid === undefined) {
		return;
	}
	const M = man(w, pid);
	// (His man's catch seen a beat after it: closing out till then.)
	if (w.holder === pid && w.t - Number(M.mind.caughtAt ?? -9) >= m.react) {
		onBall(w, m, M);
	} else {
		offBall(w, m, M);
	}
};
