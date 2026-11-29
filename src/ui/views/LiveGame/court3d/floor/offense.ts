// THE TEST FLOOR: the five with the ball, each deciding from what he sees.
// The play (a ball screen at the top) gives each his part; how and when he
// does it is his own read of the floor.

import {
	ARC,
	add,
	cross,
	dist,
	dot,
	heading,
	left,
	len,
	lerp,
	type Man,
	man,
	mul,
	onFloor,
	outsideArc,
	sees,
	seesBall,
	sub,
	toward,
	turnOf,
	unit,
	fits,
	inPaint,
	type Kind,
	spotsOf,
	type Plan,
	type V,
	type World,
} from "./world.ts";

// Where the game has his shot, if it is his.
const shotSpot = (w: World, m: Man): V | undefined => {
	const r = w.plan?.result;
	return r?.at && r.shooter === m.pid ? r.at : undefined;
};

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
// At the top waiting on it (real men with it 20-32 ft out: going 5-6 ft/s,
// still a fifth of the time, over 8 ft/s a third): how often a beat on the
// spot after a move, how often the move is a shuffle, how often a hard
// dribble at the paint.
const PROBE_STOP = 0.25;
const PROBE_SHUFFLE = 0.25;
const PROBE_ATTACK = 0.35;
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
	// (Swung out and back to him: on with it, from where he is.)
	if (
		m.mind.phase === "passed" &&
		m.mind.swung === true &&
		w.holder === m.pid &&
		!w.flight
	) {
		m.mind.swung = "back";
		m.mind.phase = "wait";
		m.mind.spot = { ...m.pos };
		m.mind.home = undefined;
	}
	const phase = m.mind.phase ?? "wait";
	// (It is gone from his hands, or going: he lets it.)
	if (phase === "shot" || phase === "passed" || onTheClock(w, m)) {
		return;
	}
	// Time to spare: the ball round first - out to a man on the line, and
	// back.
	const sw = w.plan?.swing;
	if (phase === "wait" && sw && !m.mind.swung && w.t >= sw.at) {
		const X = man(w, sw.to);
		if (clear(w, m, sees(w, m, X).pos)) {
			m.mind.swung = true;
			pass(w, m, X);
			return;
		}
		// (Not open for it in a second: on without it.)
		if (w.t > sw.at + 1) {
			m.mind.swung = "off";
		}
	}
	// Where the screen will be (behind his man, toward the side he is
	// going), and how soon the screener is there: how far, how fast he comes.
	const at = d ? screenSpot(d.pos, u, side) : s.pos;
	const closing = Math.max(4, dot(s.vel, toward(s.pos, at)));
	const eta = Math.max(0, dist(s.pos, at) - 0.9) / closing;
	const settled = Math.hypot(s.vel.x, s.vel.y) < 2 && dist(s.pos, at) < 2;
	// How long he takes to bring his man into it at a jog.
	const mine = Math.max(0, dist(m.pos, at) - 4.5) / APPROACH;
	// No screen: when the coach says go, he takes his man on.
	const iso = w.plan?.screen === "none";
	// (A swing first, if there is one: then on him.)
	if (phase === "wait" && iso && w.t >= w.plan!.goAt && (!sw || m.mind.swung)) {
		toRead(w, m, u, side);
	} else if (phase === "wait") {
		const atSpot = dist(m.pos, m.mind.spot as V) < (m.mind.there ? 9 : 5);
		if (!iso && atSpot && (eta < mine + 0.3 || settled)) {
			m.mind.phase = "approach";
		} else {
			// (In to where he waits for it, unhurried; there, working his
			// man a step either way.)
			const spot = m.mind.spot as V;
			const off = dist(m.pos, spot);
			// (Once there, his moves round it are his own - only well off it
			// is he brought back in.)
			if (off <= 2.5) {
				m.mind.there = true;
			}
			if (off > (m.mind.there ? 10 : 2.5)) {
				// (Coming up into it at the pace he was going - real men with
				// it out there are over 8 ft/s a quarter of the time - and a
				// step or two off it, eased in.)
				const sp = Math.hypot(m.vel.x, m.vel.y);
				m.intent = {
					to: spot,
					pace:
						off > 6 ? Math.max(5.5, Math.min(11, sp + 1.5)) : Math.max(3, sp),
					arrive: true,
					face: rim,
					anim: "dribble",
				};
				return;
			}
			// (Real men with it at the top - 4 NBA games - go from a stop to
			// a stop: a shuffle of a foot or two, a shift of a few feet side
			// to side, now and then a hard dribble at the paint and back out
			// - 3 ft the middle one, 12 the longest in ten, 11 ft/s the
			// quickest in ten; stood a fifth of the time.)
			const probe = m.mind.probe as V | undefined;
			const near = probe !== undefined && dist(m.pos, probe) < 0.8;
			if (
				!probe ||
				w.t > Number(m.mind.probeTill) ||
				(near && !m.mind.probeStop)
			) {
				// (Back out of a hard one, or in from well off: a stop first.)
				if (
					probe &&
					!m.mind.probeStop &&
					(m.mind.probeHard === true || r01(w) < PROBE_STOP)
				) {
					m.mind.probeStop = true;
					m.mind.probeTill = w.t + 0.3 + r01(w) * 0.5;
				} else {
					// (The other way from the last, mostly - off a stop; still on
					// the move, on the same way, not turned back on himself.)
					const going =
						probe !== undefined && !m.mind.probeStop && len(m.vel) > 3;
					m.mind.probeStop = false;
					const was = Number(m.mind.probeWay ?? (r01(w) < 0.5 ? 1 : -1));
					const way = !going && r01(w) < 0.75 ? -was : was;
					m.mind.probeWay = way;
					const k = r01(w);
					// (Drifted off where he waits: back to it.)
					const home = dist(m.pos, spot) > 6;
					const attack = !home && k >= 1 - PROBE_ATTACK;
					const shuffle = !home && k < PROBE_SHUFFLE;
					const L = shuffle
						? 1 + r01(w) * 2
						: attack
							? 10 + r01(w) * 6
							: 5 + r01(w) * 6;
					// (How much of it toward the rim: an attack mostly in, the
					// rest side to side, a little in or out.)
					const inward = attack ? 0.55 + r01(w) * 0.3 : (r01(w) - 0.5) * 0.6;
					const dir = add(
						mul(left(u), way * Math.sqrt(1 - inward * inward)),
						mul(u, inward),
					);
					m.mind.probe = onFloor(
						home
							? add(spot, mul(left(u), way * r01(w) * 3))
							: add(m.pos, mul(dir, L)),
					);
					m.mind.probePace = home
						? 8 + r01(w) * 4
						: shuffle
							? 3 + r01(w) * 2
							: attack
								? 13 + r01(w) * 4
								: 8 + r01(w) * 3;
					m.mind.probeTill = w.t + 2.5;
					m.mind.probeHard = attack || home;
				}
			}
			m.intent = {
				to: m.mind.probeStop ? m.pos : (m.mind.probe as V),
				pace: m.mind.probeStop ? 0 : Number(m.mind.probePace),
				arrive: true,
				face: rim,
				anim: "dribble",
			};
			return;
		}
	}
	if (m.mind.phase === "approach") {
		// Once it is set and he is on it: off it. (The screener gone on
		// without him - rolled or popped: he plays on from where he is.)
		const gone = S.mind.phase === "roll" || S.mind.phase === "pop";
		if (gone) {
			m.mind.phase = "use";
		} else if (dist(m.pos, s.pos) < 6 && (settled || eta < 0.15)) {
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
		// Off his shoulder, tight to him, toward the rim. (A second on it at
		// most: past him or not, he is off it and reading.)
		m.mind.useAt ??= w.t;
		const past = dot(sub(m.pos, s.pos), toward(s.pos, rim));
		if (
			past > 0.8 ||
			w.t - Number(m.mind.useAt) > 1 ||
			S.mind.phase === "roll" ||
			S.mind.phase === "pop"
		) {
			toRead(w, m, u, side);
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
		// (Where the game has it: there, then up.)
		const spot = shotSpot(w, m);
		if (spot) {
			m.intent = {
				to: spot,
				pace: 5,
				arrive: true,
				face: rim,
				anim: "dribble",
			};
			if (dist(m.pos, spot) < 0.8 && Math.hypot(m.vel.x, m.vel.y) < 5) {
				rise(w, m, "pullup");
			}
			return;
		}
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

// Kept alive round a spot - a hard dribble a few feet one way along the
// line round the rim, then back the other - never stood on it.
const snake = (w: World, m: Man, c: V) => {
	const to = m.mind.snake as V | undefined;
	if (!to || dist(m.pos, to) < 1.2 || w.t > Number(m.mind.snakeTill)) {
		const way = Number(m.mind.snakeWay ?? 1) * -1;
		m.mind.snakeWay = way;
		m.mind.snake = onFloor(
			add(c, mul(left(toward(w.rim, c)), way * (2.5 + r01(w) * 2.5))),
		);
		m.mind.snakeTill = w.t + 1.5;
	}
	m.intent = {
		to: m.mind.snake as V,
		pace: 5 + r01(w) * 2,
		arrive: true,
		face: w.rim,
		anim: "dribble",
	};
};

// Off the screen (or, with none, at his man): reading it. Downhill the
// way he came off: the elbow on that side, where a big sat back gives him
// room; and how far out he likes to rise from (his own range).
const toRead = (w: World, m: Man, u: V, side: number) => {
	m.mind.phase = "read";
	m.mind.attack =
		shotSpot(w, m) ??
		onFloor(
			add(add(w.rim, mul(toward(w.rim, m.pos), 14)), mul(left(u), side * 8)),
		);
	m.mind.rise = w.plan?.read === "pull" ? 13 + r01(w) * 5.5 : 16.5 + r01(w) * 4;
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
	const spot = shotSpot(w, m);
	const goAttack = (pace: number) => {
		m.intent = {
			to: dist(m.pos, attack) > 3 ? attack : add(m.pos, mul(at.ahead, 6)),
			pace,
			arrive: false,
			anim: "dribble",
		};
	};
	const goLane = (pace: number) => {
		m.intent = { to: spot ?? lane, pace, arrive: false, anim: "dribble" };
	};
	if (spot && plan.read !== "pass") {
		// (Where the game has his shot: at it - a pull-up from a stop, a
		// drive or a floater from on the move - up.)
		const near = dist(m.pos, spot);
		const r = plan.result;
		const sp = Math.hypot(m.vel.x, m.vel.y);
		const reach = Math.max(1.8, Math.min(reachOf(r.kind), sp * (r.t - w.t)));
		const pull = plan.read === "pull" || plan.read === "pull3";
		if (pull) {
			// (Into it off the dribble, timed - up from a stride or two off
			// it, still coming.)
			if (
				near < (plan.dry ? 3.5 : reach) &&
				(plan.dry || w.t >= r.t - GATHER - INTO_UP)
			) {
				m.mind.phase = "pullup";
				if (!plan.dry) {
					rise(w, m, "pullup");
				}
			} else if (plan.dry) {
				goAttack(USE - 1);
			} else {
				intoShot(w, m, spot, true);
			}
		} else if (plan.dry) {
			// (The coach finding the tempo: in as fast as it goes.)
			if (near < 1.5) {
				rise(w, m, plan.read === "drive" ? "layup" : "floater");
			} else {
				goLane(laneOpen ? DRIVE : USE + 1);
			}
		} else if (near < reach && w.t >= r.t - GATHER - INTO_UP) {
			rise(w, m, plan.read === "drive" ? "layup" : "floater");
		} else if (dist(m.pos, rim) > 18) {
			goLane(laneOpen ? DRIVE : USE + 1);
		} else {
			// (In close, timed into it - there as it goes, at speed.)
			intoShot(w, m, spot, true);
		}
		return;
	}
	switch (plan.read) {
		case "pull": {
			// (Where he will be stopped, not where he is: pulling up at
			// pace he goes on a step or two.)
			const ds = dist(stopAt(m), rim);
			if (ds < Number(m.mind.rise) || ds < 11.5) {
				m.mind.phase = "pullup";
			} else {
				goAttack(USE - 1);
			}
			return;
		}
		case "pull3":
			if (outsideArc(rim, m.pos) >= 0.8 && outsideArc(rim, stopAt(m)) >= 0.8) {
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
		case "float": {
			const ds = dist(stopAt(m), rim);
			if (toRim < 9.5 && ds < 8.5 && ds > 4.3) {
				rise(w, m, "floater");
			} else {
				// (Near it, gathered to a pace he can stop from short of it.)
				goLane(toRim < 13 ? 9 : laneOpen ? DRIVE : USE + 1);
			}
			return;
		}
		case "pass": {
			// (Feeding a man going to the rim - the roller, a cutter - he
			// stays out of their way, coming off toward the elbow; kicking
			// out, he goes in at the lane to draw the help, but stops short
			// of the rim: real passers give it up from 10 ft or more.)
			const R = man(w, plan.chain[1]!);
			if ((ready(w, m, R, plan) && !early(w, m)) || toRim < 8) {
				pass(w, m, R);
			} else if (R.role === "screener" || R.pid === plan.cutter) {
				goAttack(USE - 1);
			} else {
				// (In at the gap on his side, to bring his man off him.)
				const way = unit(
					add(toward(rim, m.pos), mul(toward(rim, sees(w, m, R).pos), 0.6)),
				);
				const at10 = onFloor(add(rim, mul(way, 10)));
				if (dist(m.pos, at10) > 2.5) {
					m.intent = {
						to: at10,
						pace: toRim > 13 ? USE : 6,
						arrive: true,
						face: rim,
						anim: "dribble",
					};
				} else {
					// (In there with the help come: the ball kept alive, a
					// step one way and back the other, till it is time.)
					snake(w, m, at10);
				}
			}
		}
	}
};

// Is the man he means to give it to there for it, as he sees him: in his
// spot for it (rolled in, popped out, cut in, or - kicking out - once the
// drive has gone at the rim), nobody of theirs right on him (a man a step
// behind a cutter or a roller is beaten), nothing of theirs on the line?
// There a while and still covered, it goes in to him anyway: real passers
// fit it in there.
const TIGHT = 0.8;
const KICK_OFF = 8;
const ready = (w: World, m: Man, R: Man, plan: Plan): boolean => {
	const open = openFor(w, m, R, plan);
	if (open !== "covered") {
		m.mind.coveredAt = undefined;
		return open === "open";
	}
	m.mind.coveredAt ??= w.t;
	return w.t - Number(m.mind.coveredAt) > TIGHT;
};
const openFor = (
	w: World,
	m: Man,
	R: Man,
	plan: Plan,
): "open" | "covered" | "no" => {
	const rim = w.rim;
	const r = sees(w, m, R).pos;
	if (R.role === "screener") {
		const there =
			plan.screen === "roll"
				? R.mind.phase === "roll" && dist(r, rim) < 15
				: R.mind.phase === "pop" && dist(r, R.mind.popTo as V) < 2.5;
		if (!there) {
			return "no";
		}
	} else if (R.pid === plan.cutter) {
		if (dist(r, rim) > 10) {
			return "no";
		}
	} else if (dist(m.pos, rim) > 19) {
		return "no";
	}
	const going = R.pid === plan.cutter || R.role === "screener";
	// (Kicked out to a man on the line once his man has come off him to
	// help - real catch-and-shoot threes are closed out on from 12 to 15 ft.)
	const G = going ? undefined : guardOf(w, R.pid);
	if (G && dist(sees(w, m, G).pos, r) < KICK_OFF) {
		return "covered";
	}
	const line = sub(r, m.pos);
	const L = Math.hypot(line.x, line.y);
	for (const o of w.men) {
		if (o.off) {
			continue;
		}
		const q = sees(w, m, o).pos;
		if (dist(q, r) < 3.5 && !(going && dist(q, rim) > dist(r, rim) + 1)) {
			return "covered";
		}
		const along = dot(sub(q, m.pos), unit(line));
		if (
			along > 2 &&
			along < L - 2 &&
			Math.abs(cross(unit(line), sub(q, m.pos))) < 2.2
		) {
			return "covered";
		}
	}
	return "open";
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
// (And for a shot at the rim or down low, a beat more the farther out he
// is to catch it: in to it, from a stand, about 9 ft/s.)
const catchFor = (w: World): number => {
	const r = w.plan!.result;
	const far = dist(man(w, r.shooter).pos, w.rim);
	return (
		CATCH[r.kind] +
		(r.kind === "rim"
			? Math.max(0, far - 5) / 9
			: r.kind === "post"
				? Math.max(0, far - 9) / 9
				: 0)
	);
};
// Each pass on the way: in the air, and handled.
const LINK = 0.7;
// From the gather to the ball let go (s) - and at the quickest.
const GATHER = 0.35;
const LAST_GATHER = 0.15;

// Too soon to give it on: it would get to the shooter more than a beat
// before he has to let it go, and he would stand there holding it. (Not
// in a dry run: the coach is finding the soonest.)
const EARLY = 0.3;
const early = (w: World, m: Man): boolean => {
	const plan = w.plan;
	if (!plan || plan.dry) {
		return false;
	}
	const r = plan.result;
	return w.t < r.t - GATHER - catchFor(w) - linksFrom(w, m) - EARLY;
};
// The passes still to come from him to the shooter (s): each as far as it
// has to go, from where they are now - a skip across the floor longer in
// the air - and a LINK at the least.
const linksFrom = (w: World, m: Man): number => {
	const chain = w.plan!.chain;
	let t = 0;
	for (let i = chain.indexOf(m.pid); i >= 0 && i < chain.length - 1; i++) {
		const d = dist(man(w, chain[i]!).pos, man(w, chain[i + 1]!).pos);
		t += Math.max(LINK, 0.2 + d / passPace(d));
	}
	return t;
};
// How quick a pass goes, ft/s (see pass): real ones (4 NBA games, hand to
// hand) about 28 ft/s over 14 ft, 33 over 21, 37 over 28 - a short one
// softer, a long one zipped.
const passPace = (d: number) => Math.min(38, Math.max(22, 20.5 + 0.58 * d));
// Where he would come to a stop, pulling up from the pace he's going.
const stopAt = (m: Man): V => {
	const sp = Math.hypot(m.vel.x, m.vel.y);
	return sp < 0.5 ? m.pos : add(m.pos, mul(m.vel, sp / (2 * STOP)));
};
const STOP = 15;

// INTO HIS SHOT, the way real shooters come into it - not stood on the spot
// waiting for the clock, but held off it a few strides and timed into it,
// there as he goes up (real tracking, the shooter in the last second before
// the ball leaves his hands: at the rim about 11 ft/s a second out and 7 as
// it goes; a jumper inside the arc 8.5 and 5; a three 6.3 and 3). How far
// off it he waits (ft) and how quick he comes into it (ft/s).
const INTO: Record<Kind, { back: number; pace: number; easy: number }> = {
	rim: { back: 14, pace: 12, easy: 0.3 },
	post: { back: 6, pace: 7, easy: 0.4 },
	mid: { back: 9, pace: 8, easy: 0.4 },
	three: { back: 7, pace: 6.5, easy: 0.4 },
};
// (Getting up to that pace, about this long - s; already going, he is
// timed on to it only INTO_GOING early, the last of it in his gather, not
// there and braked. And early by no more than its easy, he comes in easier
// rather than going off it first - at the rim hardly: real finishers come
// in at 10-11 ft/s the last second.)
const INTO_GO = 0.4;
const INTO_GOING = 0.25;
const INTO_STAY = 1.2;
// (On the spot this long before it goes, s - up into it, still coming, as
// much as INTO_UP before the gather, from as far as INTO_REACH ft off it -
// a layup's last strides from farther.)
const INTO_AIM = 0.1;
const INTO_UP = 0.3;
const INTO_REACH = 4.5;
const INTO_REACH_RIM = 7;
const reachOf = (k: Kind) => (k === "rim" ? INTO_REACH_RIM : INTO_REACH);
const intoShot = (w: World, m: Man, spot: V, ball: boolean, go = false) => {
	const r = w.plan!.result;
	const rim = w.rim;
	const { back, pace, easy } = INTO[r.kind];
	const till = r.t - INTO_AIM - w.t;
	const d = dist(m.pos, spot);
	const anim = ball ? "dribble" : "walk";
	// (Already going: no getting up to pace first.)
	const lag = len(m.vel) > 3 ? INTO_GOING : INTO_GO;
	const need = d / pace + INTO_GO;
	// (A dry run - the coach finding the tempo - goes straight in. A beat
	// early, he comes in a little easier.)
	// (On it already, early by a beat or so: he stays on it - not off and
	// back in again.)
	const on = d < 3 && till < need + INTO_STAY;
	if (w.plan!.dry || till < need + easy || on || go) {
		m.intent = {
			to: spot,
			pace: Math.min(
				r.kind === "rim" ? 16 : 12,
				w.plan!.dry
					? pace
					: Math.max(Math.min(pace, 3), d / Math.max(0.1, till - lag)),
			),
			// (The last few feet homed in on, not run by.)
			arrive: d < 1,
			face: rim,
			anim,
		};
		return;
	}
	// (Early: off it to where he comes in from - back the way he is, or
	// stood on it, out from the rim; a three along the line, away from the
	// ball, so he comes back into it toward the pass.)
	if (m.mind.intoFrom === undefined) {
		const out = toward(rim, spot);
		let u = d > 1.5 ? toward(spot, m.pos) : out;
		if (r.kind === "three" && d <= 1.5) {
			const b = seesBall(w, m);
			u = mul(left(out), cross(out, sub(b, rim)) > 0 ? -1 : 1);
		}
		m.mind.intoFrom = onFloor(add(spot, mul(u, back)));
	}
	const from = m.mind.intoFrom as V;
	const gap = dist(m.pos, from);
	m.intent = {
		to: from,
		pace: gap > 4 ? 8 : 5,
		arrive: true,
		face: rim,
		anim,
	};
};

// The ball on its way to him for his shot: on in to it now, the pass thrown
// to him on his way (see pass).
export const meetIntoShot = (w: World, m: Man) =>
	intoShot(w, m, w.plan!.result.at!, false, true);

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
		// (A stride off his spot - or, with none, not yet where that shot is
		// - coming: a quicker gather, from it.)
		const coming = r.at ? dist(m.pos, r.at) > 1.8 : !fits(r.kind, w.rim, m.pos);
		if (w.t >= r.t - (coming ? LAST_GATHER : GATHER)) {
			shoot(w, m, "on the clock", r.t);
			return true;
		}
		return false;
	}
	const i = plan.chain.indexOf(m.pid);
	if (i < 0 || i === plan.chain.length - 1) {
		return false;
	}
	if (w.t >= r.t - GATHER - catchFor(w) - linksFrom(w, m)) {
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
	if (T !== undefined && T - w.t > GATHER + INTO_UP + 0.02) {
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
		// (Swung to: a look, a jab, then back - not straight on.)
		const hold = i < 0 ? 0.4 + ((m.pid % 5) / 5) * 0.5 : 0.35;
		const since = w.t - Number(m.mind.caughtAt ?? w.t);
		if (next !== undefined && since > hold) {
			pass(w, m, man(w, next));
		} else {
			// (Still going after a stride or two of it: the ball on the
			// floor.)
			const g = glide(m);
			m.intent = {
				...g,
				face: next !== undefined ? man(w, next).pos : rim,
				anim: since > GATHERED && g.pace > 3 ? "dribble" : "hold",
			};
		}
		return;
	}
	// (Where the game has it: there - come into it, timed.)
	if (r.at) {
		const near = dist(m.pos, r.at);
		// (Up into it from a stride or two off it, still coming: there as it
		// goes.)
		const sp = Math.hypot(m.vel.x, m.vel.y);
		const reach = plan.dry
			? 1.8
			: Math.max(1.8, Math.min(reachOf(r.kind), sp * (r.t - w.t)));
		if (near < reach && (plan.dry || w.t >= r.t - GATHER - INTO_UP)) {
			rise(w, m, r.kind === "rim" ? "finish" : "catch and shoot");
			return;
		}
		intoShot(w, m, r.at, true);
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

// Nobody of theirs on the line from him to p, as he sees it (a man
// guarding the man there from in front of him, denying it, included).
const clear = (w: World, m: Man, p: V): boolean => {
	const line = sub(p, m.pos);
	const L = Math.hypot(line.x, line.y);
	for (const o of w.men) {
		if (o.off) {
			continue;
		}
		const q = sees(w, m, o).pos;
		const along = dot(sub(q, m.pos), unit(line));
		if (
			along > 2 &&
			along < L - 1 &&
			Math.abs(cross(unit(line), sub(q, m.pos))) < 2.2
		) {
			return false;
		}
	}
	return true;
};

// It goes up: let go at `at` (the engine's tick) or a gather from now; in
// the air longer the farther out (a layup half a second, a three over a
// second); in or out as the engine has it - a miss off the iron back out
// over the floor, one way or the other.
export const shoot = (w: World, m: Man, why: string, at?: number) => {
	// (A turnover, not a shot: lost as he would have let it go.)
	const lr = w.plan?.result;
	if (lr?.lose && lr.shooter === m.pid && !w.plan!.dry) {
		loseIt(w, m, at);
		return;
	}
	const t0 = at !== undefined ? Math.max(at, w.t + 0.12) : w.t + GATHER;
	const r = w.plan?.result;
	// (Up into it still coming, from a stride or two off where the game has
	// it, on his way to it: there as it goes.)
	const sp = Math.hypot(m.vel.x, m.vel.y);
	const spot = r && r.shooter === m.pid && !w.plan!.dry ? r.at : undefined;
	const gap = spot ? dist(m.pos, spot) : 0;
	const into =
		spot !== undefined &&
		gap > 0.5 &&
		gap < reachOf(r!.kind) &&
		gap / (t0 - w.t) < sp + 3 &&
		dot(sub(spot, m.pos), m.vel) > 0;
	const from = into ? spot! : m.pos;
	const d = dist(from, w.rim);
	const back = toward(w.rim, from);
	const turn = (w.rand() - 0.5) * 2.2;
	w.flight = w.shotUp = {
		from: { ...from },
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
	// (Up out of his stride, not stopped dead and then up: on to the spot
	// as it goes, and carried on a little past it - on through it at the
	// rim.)
	const pace = into ? gap / (t0 - w.t) : sp;
	const on = into ? toward(m.pos, spot!) : unit(m.vel);
	m.intent = {
		to: onFloor(add(from, mul(on, pace * (d < 8 ? 0.4 : 0.2)))),
		pace,
		arrive: !into,
		face: w.rim,
		anim: "shoot",
	};
};

// A TURNOVER (see Result.lose), at the moment he would have shot: the pass
// he lets go jumped in its lane and caught by the thief on the game's tick,
// or the ball poked off him as he gathers - or, kept, held on the move till
// the game's whistle or throw away takes it over.
const loseIt = (w: World, m: Man, at?: number) => {
	const lose = w.plan!.result.lose!;
	const T = lose.thief === undefined ? undefined : man(w, lose.thief);
	if (lose.how === "keep" || !T) {
		m.intent = { ...glide(m), face: w.rim, anim: "hold" };
		return;
	}
	// (Not yet: on as he was till it is time.)
	const t0 = Math.max(at ?? w.t, w.t + 0.05);
	if (t0 - w.t > 0.15) {
		return;
	}
	if (lose.how === "strip") {
		w.flight = {
			from: { ...w.ball },
			to: onFloor(add(T.pos, mul(toward(T.pos, m.pos), 0.9))),
			t0,
			t1: Math.max(t0 + 0.12, lose.by),
			toPid: T.pid,
			peak: 0.5,
			by: m.pid,
			strip: true,
		};
		w.notes.push(`${w.t.toFixed(1)} ${T.name} strips ${m.name}`);
		m.intent = { ...glide(m, true), face: T.pos, anim: "hold" };
	} else {
		const s = w.steal ?? laneFor(w, m, T);
		const R = man(w, s.to);
		w.flight = {
			from: { ...m.pos },
			to: s.at,
			t0,
			t1: Math.max(t0 + 0.2, lose.by),
			toPid: T.pid,
			peak: 5,
			by: m.pid,
		};
		w.notes.push(
			`${w.t.toFixed(1)} ${m.name} passes to ${R.name}, jumped by ${T.name}`,
		);
		m.intent = { ...glide(m, true), face: R.pos, anim: "pass" };
	}
	w.over ??= { t: w.t, why: `${m.name}: turnover` };
	m.mind.phase = "passed";
};

// The pass a thief jumps: to the man he is on, if that is not the man with
// it - or to whichever teammate's lane he is nearest; and where along it he
// gets to it (a third of the way out at the nearest, short of the man it is
// meant for).
export const laneFor = (w: World, m: Man, T: Man): { to: number; at: V } => {
	const mine = w.guards.get(T.pid);
	let best: { to: number; at: V; d: number } | undefined;
	for (const o of w.men) {
		if (!o.off || o === m) {
			continue;
		}
		const L = dist(m.pos, o.pos);
		if (L < 6) {
			continue;
		}
		const u = toward(m.pos, o.pos);
		const k = Math.min(0.88, Math.max(0.35, dot(sub(T.pos, m.pos), u) / L));
		const at = onFloor(add(m.pos, mul(u, L * k)));
		const d = dist(T.pos, at) - (o.pid === mine ? 4 : 0);
		if (!best || d < best.d) {
			best = { to: o.pid, at, d };
		}
	}
	return best ? { to: best.to, at: best.at } : { to: m.pid, at: { ...T.pos } };
};

export const pass = (w: World, m: Man, to: Man) => {
	// (Thrown to where he will be, the way he is going.)
	const r = sees(w, m, to);
	let T = dist(m.pos, r.pos) / passPace(dist(m.pos, r.pos));
	// (To the shooter, where he will be on his way into his shot: the play
	// tells him that.)
	const res = w.plan?.result;
	let lead = onFloor(add(r.pos, mul(r.vel, T + 0.15)));
	// (To a man stood there: to where he steps up to meet it.)
	if (!(res && res.shooter === to.pid) && len(r.vel) < 3) {
		const D = dist(m.pos, r.pos);
		lead = onFloor(
			add(r.pos, mul(toward(r.pos, m.pos), Math.min(MEET, D * 0.2))),
		);
		T = dist(m.pos, lead) / passPace(dist(m.pos, lead));
	}
	if (res && res.shooter === to.pid && res.at) {
		const till =
			res.t - INTO_AIM - w.t - (len(r.vel) > 3 ? INTO_GOING : INTO_GO);
		lead = lerp(r.pos, res.at, Math.min(1, (T + 0.15) / Math.max(0.2, till)));
	}
	w.flight = {
		from: { ...m.pos },
		to: lead,
		t0: w.t + 0.15,
		t1: w.t + 0.15 + T,
		toPid: to.pid,
		peak: 7,
		by: m.pid,
	};
	w.notes.push(`${w.t.toFixed(1)} ${m.name} passes to ${to.name}`);
	m.mind.phase = "passed";
	m.intent = { ...glide(m, true), face: to.pos, anim: "pass" };
};

// Caught on the move, or letting it go on the move: on the way he was
// going a step or two, easing off this much (ft/s each second) - not
// stopped dead on the spot (real men with it a moment after the catch are
// going about 5 ft/s); a stride or two in hand (s), then on the floor.
const GLIDE_EASE = 4;
const GATHERED = 0.35;
// (Thought about this often, s - see floor.ts.)
const THINK = 0.1;
const glide = (m: Man, last = false) => {
	const sp = len(m.vel);
	if (sp < 1.5) {
		return { to: m.pos, pace: 0, arrive: true };
	}
	const u = mul(m.vel, 1 / sp);
	return last
		? {
				to: onFloor(add(m.pos, mul(u, Math.min(3, sp * 0.35)))),
				pace: sp,
				arrive: true,
			}
		: {
				to: onFloor(add(m.pos, mul(u, Math.max(1, sp * 0.5)))),
				pace: Math.max(0, sp - GLIDE_EASE * THINK),
				arrive: false,
			};
};

// A man stood there for it steps up to meet it, about this far (ft).
const MEET = 2.5;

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
	// No screen: he spaces like the rest - a big down at the dunker spot
	// his side.
	if (plan?.screen === "none") {
		if (m.mind.home === undefined) {
			const low = spotsOf(rim)
				.filter((s) => s.kind === "dunker")
				.sort((a, b) => dist(m.pos, a.p) - dist(m.pos, b.p))[0]!;
			m.mind.home = m.big ? low.p : { ...m.pos };
			m.mind.spot = m.big ? "dunker" : undefined;
		}
		spacer(w, m);
		return;
	}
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
		// (Nearly there, he picks his spot and gets set on it - he does not
		// chase the man about: a screen is a place.)
		let spot = m.mind.setSpot as V | undefined;
		if (!spot) {
			spot = onFloor(screenSpot(d.pos, toward(h.pos, rim), side));
			if (dist(m.pos, spot) < 3.5) {
				m.mind.setSpot = spot;
			}
		}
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
		// (Held for the ball coming back to the man he screens for - and
		// moved up to where his man has got to meanwhile.)
		if (w.holder !== H.pid) {
			m.mind.setAt = w.t;
			if (
				D &&
				dist(m.pos, screenSpot(sees(w, m, D).pos, toward(h.pos, rim), side)) >
					1.5
			) {
				m.mind.phase = "go";
				m.mind.setSpot = undefined;
				return;
			}
		}
		const by = dot(sub(h.pos, m.pos), toward(m.pos, rim)) > 0.5;
		if (by || w.t - Number(m.mind.setAt) > 1.8) {
			m.mind.phase = plan?.screen === "pop" ? "pop" : "roll";
			if (m.mind.phase === "pop") {
				// Out to his shot, away from the way the ball went: behind the
				// line for a three, the elbow for a jumper.
				const out = toward(rim, m.pos);
				const far =
					plan?.result.shooter !== m.pid || plan.result.kind === "three"
						? ARC + 1.8
						: 16;
				m.mind.popTo =
					shotSpot(w, m) ??
					onFloor(add(add(rim, mul(out, far)), mul(left(out), side * 4)));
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
	// Rolling: to the front of the rim where the game has his shot there,
	// eyes on the ball. Not his: a short roll, into the space behind the
	// man on the ball about 13 ft out - there for the ball if it is coming
	// on through him - and, it gone the other way or a beat there, out of
	// the lane to the dunker spot his side.
	const mine =
		shotSpot(w, m) ??
		(plan?.result.shooter === m.pid && plan.screen === "roll"
			? onFloor(add(rim, mul(toward(rim, m.pos), 4)))
			: undefined);
	const short = onFloor(add(rim, mul(toward(rim, m.pos), 13)));
	if (!mine && (dist(m.pos, short) < 2.5 || dist(m.pos, rim) < 9)) {
		m.mind.atRim ??= w.t;
	}
	const via = plan?.chain.includes(m.pid) && w.holder !== undefined;
	if (
		!mine &&
		(w.t - Number(m.mind.atRim ?? Infinity) > (via ? 1.2 : 0.5) ||
			(w.holder !== undefined && w.holder !== plan?.chain[0] && !via))
	) {
		const low = spotsOf(rim)
			.filter((s) => s.kind === "dunker")
			.sort((a, b) => dist(m.pos, a.p) - dist(m.pos, b.p))[0]!.p;
		m.intent = {
			to: low,
			pace: 8,
			arrive: true,
			face: seesBall(w, m),
			anim: "walk",
		};
		return;
	}
	m.intent = {
		to: mine ?? short,
		pace: mine ? 16 : 13,
		arrive: true,
		face: seesBall(w, m),
		anim: "run",
	};
};

// THE OTHER THREE. Never stood dead: real men off the ball in the seconds
// before NBA shots stand still about a fifth of the time - a few steps
// along the line or in and back out (a second or so, 4 to 8 ft/s), a beat
// there (mostly under half a second), a few steps more - the floor kept
// spread round his spot, out of the lane. When the man guarding him leaves
// him to help, he slides along the arc away from the ball into the space
// it left; the man whose shot it is is on his spot for it by the time the
// ball comes off the screen.
export const spacer = (w: World, m: Man) => {
	const ball = seesBall(w, m);
	const plan = w.plan;
	// The coach's cutter: once the ball is coming off the screen at the
	// rim, in behind his man for it.
	if (plan?.cutter === m.pid) {
		const H = man(w, plan.chain[0]!);
		const ph = H.mind.phase;
		if (m.mind.cut || ph === "read" || ph === "passed") {
			m.mind.cut = true;
			m.intent = {
				to: shotSpot(w, m) ?? onFloor(add(w.rim, mul(toward(w.rim, m.pos), 3))),
				pace: 15,
				arrive: true,
				face: ball,
				anim: "run",
			};
			return;
		}
	}
	// (In the lane or under the rim with nothing for him there - the ball
	// given on from a drive, a roll not thrown to: out of it, to the
	// nearest spot nobody has.)
	const shot = plan?.result.shooter === m.pid;
	let home = m.mind.home as V;
	if (!shot && (inPaint(w.rim, home) || dist(home, w.rim) < 6)) {
		home = m.mind.home = clearTo(w, m);
	}
	const H = w.holder !== undefined ? man(w, w.holder) : undefined;
	const coming =
		H?.role === "handler" &&
		["use", "read", "pullup", "passed"].includes(String(H.mind.phase));
	// His shot: on the spot for it from the time the ball comes off the
	// screen (or the last two and a half seconds).
	if (shot && (coming || w.t > plan!.result.t - 2.5)) {
		intoShot(w, m, shotSpot(w, m) ?? home, false);
		return;
	}
	// (Left by his man for the ball, the spot he works round slides along
	// the arc away from it, into the space the help left - not in the
	// corner, as far from it as he gets.)
	const D = guardOf(w, m.pid);
	let base = home;
	if (D && m.mind.spot !== "corner") {
		const d = sees(w, m, D).pos;
		if (dist(d, m.pos) > 9 && dist(d, ball) < dist(m.pos, ball)) {
			const out = toward(w.rim, home);
			const k = cross(out, sub(ball, w.rim)) > 0 ? -1 : 1;
			base = onFloor(add(home, mul(left(out), k * 4)));
		}
	}
	// (Nearly there he goes on to the next, the way real men drift on in a
	// curve - now and then he stands there a while first: real men off the
	// ball are stood a fifth of the time, a few times a minute.)
	const to = m.mind.wTo as V | undefined;
	const there = to !== undefined && dist(m.pos, to) < 2;
	// (The ball driven at the rim, or just caught somewhere new: he moves
	// with it, a beat after he sees it - into the space it leaves him, and
	// briskly: the drift, the lift, the fill.)
	const hs = H ? sees(w, m, H) : undefined;
	const driving =
		hs !== undefined &&
		dist(hs.pos, w.rim) < 24 &&
		dot(hs.vel, toward(hs.pos, w.rim)) > 8;
	const since = H ? w.t - Number(H.mind.caughtAt ?? -9) : -1;
	const cue = driving
		? "drive"
		: since > m.react && since < m.react + 0.15
			? `catch ${H!.pid}`
			: undefined;
	if (!driving && m.mind.cue === "drive") {
		m.mind.cue = undefined;
	}
	if (cue && m.mind.cue !== cue) {
		m.mind.cue = cue;
		// (Each in his own time: a tenth to half a second on.)
		m.mind.cueGo =
			w.rand() < (driving ? 0.8 : 0.45)
				? w.t + 0.1 + w.rand() * 0.4
				: undefined;
	}
	if (m.mind.cueGo !== undefined && w.t >= Number(m.mind.cueGo)) {
		m.mind.cueGo = undefined;
		m.mind.paused = false;
		m.mind.wTo = wander(w, m, base, ball);
		m.mind.wPace = 6 + w.rand() * 5;
		m.mind.wTill = w.t + 3;
	}
	if (
		to === undefined ||
		w.t >= Number(m.mind.wTill) ||
		(there && !m.mind.paused)
	) {
		if (there && !m.mind.paused && w.rand() < 0.35) {
			m.mind.paused = true;
			m.mind.wTill = w.t + 1 + w.rand() * 2.5;
		} else if (m.mind.cutting && there) {
			// (Through it and out: to a spot nobody of his has.)
			m.mind.cutting = false;
			m.mind.paused = false;
			home = m.mind.home = clearTo(w, m);
			m.mind.wTo = home;
			m.mind.wPace = 7 + w.rand() * 3;
			m.mind.wTill = w.t + 4;
		} else if (
			!m.mind.cutting &&
			(m.mind.cutTo = cutFor(w, m, ball)) !== undefined
		) {
			m.mind.cutting = true;
			m.mind.paused = false;
			m.mind.wTo = m.mind.cutTo as V;
			m.mind.wPace = 10 + w.rand() * 4;
			m.mind.wTill = w.t + 3;
		} else {
			m.mind.paused = false;
			m.mind.cutting = false;
			const next = wander(w, m, base, ball);
			m.mind.wTo = next;
			// (Off a stand, a walk; on the move, as paceOf has it.)
			const fromStand = Math.hypot(m.vel.x, m.vel.y) < 1.5;
			m.mind.wPace =
				dist(m.pos, next) > WANDER + 3 || inPaint(w.rim, m.pos)
					? 11
					: fromStand
						? 2.5 + w.rand() * 1.5
						: paceOf(w.rand(), dist(m.pos, next));
			m.mind.wTill = w.t + 5;
		}
	}
	m.intent = {
		to: m.mind.wTo as V,
		pace: Number(m.mind.wPace),
		arrive: true,
		face: ball,
		anim: "walk",
	};
};

// How quick he goes on to the next spot (ft/s; u from 0 to 1, his pick):
// a drift, a walk on, now and then hard - not far, a drift.
const paceOf = (u: number, far: number) =>
	u < 0.4 || far < 6
		? 2.8 + u * 3.5
		: u < 0.85
			? 4.5 + (u - 0.4) * 5.5
			: 8 + (u - 0.85) * 27;

// How far he goes from his spot (ft), how far at the least a move takes
// him (real men off the ball, once going, keep on about 1.2 s), and how
// much room he wants from a teammate.
const WANDER = 12;
const WANDER_LEAST = 6;
const ROOM = 15;

// A few steps from his spot: along the line or in and out, a man behind
// the line staying behind it, never into the lane; the floor kept spread -
// room from his teammates, off the man with the ball - and not far from
// where his play has him.
const wander = (w: World, m: Man, home: V, ball: V): V => {
	const rim = w.rim;
	const out = toward(rim, home);
	const along = left(out);
	const deep = outsideArc(rim, home) >= 0.5;
	let best = home;
	let score = -Infinity;
	for (let i = 0; i < 7; i++) {
		const p = onFloor(
			add(
				home,
				add(
					mul(along, (w.rand() - 0.5) * 2 * WANDER),
					mul(out, (w.rand() - 0.5) * 4),
				),
			),
			2,
		);
		if (inPaint(rim, p) || (deep && outsideArc(rim, p) < 0.5)) {
			continue;
		}
		let room = ROOM;
		for (const o of w.men) {
			if (o.off && o !== m) {
				room = Math.min(room, dist(p, sees(w, m, o).pos));
			}
		}
		const s =
			room -
			Math.max(0, 12 - dist(p, ball)) -
			0.35 * dist(p, home) -
			1.5 * Math.max(0, WANDER_LEAST - dist(p, m.pos)) -
			turnCost(m, p) +
			w.rand() * 2;
		if (s > score) {
			score = s;
			best = p;
		}
	}
	return best;
};

// (On the move, on in a curve rather than turned back: a next spot that
// takes more than WANDER_BEND of a turn costs him, the more the quicker he
// is going.)
const WANDER_BEND = (50 * Math.PI) / 180;
const WANDER_TURN = 6;
const turnCost = (m: Man, p: V): number => {
	const sp = len(m.vel);
	if (sp < 2) {
		return 0;
	}
	const a = Math.abs(turnOf(heading(m.vel), heading(sub(p, m.pos))));
	return (
		((WANDER_TURN * Math.max(0, a - WANDER_BEND)) / (Math.PI - WANDER_BEND)) *
		Math.min(1, sp / 5)
	);
};

// A CUT, now and then, off the ball (real men off it are heading in at the
// rim a quarter of the time before a shot, out a fifth): from the wing or
// the top in to the block on his side, hard, then out to a spot nobody has -
// with the lane empty, the ball out on the floor and not his to catch on
// the play, and not too near the shot.
const CUT_P = 0.25;
const cutFor = (w: World, m: Man, ball: V): V | undefined => {
	const plan = w.plan;
	const rim = w.rim;
	if (
		!plan ||
		m.role !== "spacer" ||
		m.mind.spot === "dunker" ||
		m.mind.spot === "corner" ||
		plan.chain.includes(m.pid) ||
		plan.swing?.to === m.pid ||
		plan.cutter === m.pid ||
		w.holder === undefined ||
		w.flight ||
		inPaint(rim, ball) ||
		dist(m.pos, rim) < 15 ||
		plan.result.t - w.t < 1.5 ||
		w.rand() >= CUT_P
	) {
		return undefined;
	}
	for (const o of w.men) {
		if (o.off && o !== m && inPaint(rim, sees(w, m, o).pos)) {
			return undefined;
		}
	}
	return onFloor(add(rim, mul(toward(rim, m.pos), 5)));
};

// The nearest of the floor's spots that nobody of his has (no teammate
// within 10 ft of it), out of the way of the ball.
const clearTo = (w: World, m: Man): V => {
	let best: V | undefined;
	let bd = Infinity;
	for (const s of spotsOf(w.rim)) {
		if (s.kind === "dunker") {
			continue;
		}
		let taken = false;
		for (const o of w.men) {
			if (o.off && o !== m && dist(sees(w, m, o).pos, s.p) < 10) {
				taken = true;
			}
		}
		const d = dist(m.pos, s.p);
		if (!taken && d < bd) {
			bd = d;
			best = s.p;
		}
	}
	return best ?? onFloor(add(w.rim, mul(toward(w.rim, m.pos), 20)));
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
