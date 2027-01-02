// THE TEST FLOOR (see README.md): a possession played by ten men who each
// see, decide and move for themselves, from a starting picture - a real
// NBA possession's, to set beside it. Written out as a game tape (see
// tools/court3d-tape) for the same top-down drawing and measures.

import { RIM_Z } from "../geometry.ts";
import { moveAll } from "./body.ts";
import { boxOut, defend } from "./defense.ts";
import {
	carrier,
	crash,
	handler,
	meetIntoShot,
	screener,
	spacer,
} from "./offense.ts";
import {
	add,
	cross,
	DT,
	dist,
	dot,
	heading,
	left,
	lerp,
	type Man,
	man,
	mul,
	onFloor,
	remember,
	sub,
	toward,
	type V,
	type World,
	spotsOf,
} from "./world.ts";

export type Start = {
	hoop: [number, number];
	// The way the ball goes off the screen (+1 his left as he faces the
	// rim): the play call. Left out, the side the screener comes from.
	side?: number;
	holder: number;
	screener: number;
	guards: Record<string, number>;
	men: {
		pid: number;
		off: boolean;
		x: number;
		y: number;
		vx: number;
		vy: number;
		name: string;
		pos: string;
	}[];
};

// How often each man looks again and decides (s): about every tenth of a
// second, each on his own beat.
const THINK = 0.1;
// The ball screen is run about this far out (feet; real ones 25 to 31),
// and the man with it waits for it no farther out than WAIT - nor in
// nearer than NEAREST, out past the line (caught in close, he takes it back
// out).
const TOP = 26;
const WAIT = 36;
const NEAREST = 26;

const rng = (seed: number) => {
	let a = seed >>> 0;
	return () => {
		a = (a + 0x6d2b79f5) >>> 0;
		let t = a;
		t = Math.imul(t ^ (t >>> 15), t | 1);
		t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
		return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
	};
};

export const setUp = (st: Start, seed = 1): World => {
	const rim = { x: st.hoop[0], y: st.hoop[1] };
	const rand = rng(seed);
	const men: Man[] = st.men.map((p) => {
		const big = /C/.test(p.pos);
		const pos = { x: p.x, y: p.y };
		const vel = { x: p.vx, y: p.vy };
		return {
			pid: p.pid,
			name: p.name,
			off: p.off,
			big,
			pos,
			vel,
			face:
				Math.hypot(vel.x, vel.y) > 2
					? heading(vel)
					: heading(sub(p.off ? rim : pos, p.off ? pos : rim)) +
						(p.off ? 0 : Math.PI),
			quick: big ? 0.92 : p.pos.startsWith("G") ? 1.03 : 0.98,
			// (Some men quicker to it than others: a fifth of a second, give
			// or take a tenth - men all going off together, as one, is not
			// how men are.)
			react: 0.1 + (((p.pid * 7919 + 13) % 101) / 101) * 0.22,
			role: "",
			intent: { to: pos, pace: 0, arrive: true, anim: "stand" },
			next: rand() * THINK,
			seen: new Map(),
			mind: {},
		};
	});
	const w: World = {
		t: 0,
		men,
		byPid: new Map(men.map((m) => [m.pid, m])),
		rim,
		holder: st.holder,
		ball: { ...men.find((m) => m.pid === st.holder)!.pos },
		guards: new Map(
			Object.entries(st.guards).map(([d, o]) => [Number(d), o] as const),
		),
		hist: [],
		coverage: "drop",
		notes: [],
		rand,
	};
	// The play: the screen comes from the side the screener is on, and the
	// ball goes that way off it. The screener's man drops if he is a big.
	const H = man(w, st.holder);
	const S = man(w, st.screener);
	const u = toward(H.pos, rim);
	const side = st.side ?? (cross(u, sub(S.pos, H.pos)) >= 0 ? 1 : -1);
	for (const m of men) {
		if (!m.off) {
			m.role = "defense";
		} else if (m === H) {
			m.role = "handler";
			// (Where he waits for it, on his line to the rim.)
			// (Caught in close, he takes it back out to where screens are set.)
			const far = Math.max(NEAREST, Math.min(WAIT, dist(H.pos, rim)));
			m.mind = {
				screener: S.pid,
				side,
				spot: add(rim, mul(toward(rim, H.pos), far)),
			};
		} else if (m === S) {
			m.role = "screener";
			m.mind = { handler: H.pid, side };
		} else {
			m.role = "spacer";
		}
	}
	// The other three spread to the floor's spots - the corners, the wings,
	// the slots, the dunker spot on the far side - each the nearest one free
	// of the ball screen to where he is headed (a second on, the way he is
	// going).
	const top = add(rim, mul(toward(rim, H.pos), TOP));
	const ballWay = mul(left(toward(top, rim)), side);
	const free = spotsOf(rim).filter(
		(s) =>
			dist(s.p, top) > 14 &&
			!(s.kind === "dunker" && dot(sub(s.p, rim), ballWay) > 0),
	);
	const spacers = men.filter((m) => m.role === "spacer");
	const pairs = spacers
		.flatMap((m) =>
			free.map((s) => ({ m, s, d: dist(add(m.pos, m.vel), s.p) })),
		)
		.sort((a, b) => a.d - b.d);
	for (const { m, s } of pairs) {
		if (m.mind.home === undefined && free.includes(s)) {
			m.mind = { home: s.p, spot: s.kind };
			free.splice(free.indexOf(s), 1);
		}
	}
	// The screener's man drops unless he is a guard (real screens: centers
	// and forwards alike sit back).
	const sd = [...w.guards].find(([, o]) => o === S.pid)?.[0];
	const sdPos = st.men.find((p) => p.pid === sd)?.pos ?? "";
	w.coverage = sd !== undefined && !sdPos.startsWith("G") ? "drop" : "over";
	return w;
};

const think = (w: World, m: Man) => {
	// A shot up (once he has seen it go): the rebound.
	const f = w.shotUp;
	if (f && w.t >= f.t0 + m.react) {
		if (!m.off) {
			boxOut(w, m);
		} else if (m.pid !== f.by) {
			crash(w, m);
		}
		return;
	}
	// A pass coming to him: he goes to meet it - the shooter on his way into
	// his shot, still coming (real catch-and-shoot men are on the move as it
	// comes); the rest pulled up there for it.
	if (
		w.flight?.toPid === m.pid &&
		w.plan?.result.shooter === m.pid &&
		w.plan.result.at
	) {
		meetIntoShot(w, m);
		return;
	}
	if (w.flight?.toPid === m.pid) {
		// (There as it is, not there and stopped for it: on through where
		// it is thrown, at the pace that gets him there with it - real men
		// are going about 5 ft/s as they catch it.)
		const f = w.flight;
		const gap = dist(m.pos, f.to);
		const need = gap / Math.max(0.05, f.t1 - w.t);
		const through = gap > 0.6 && need > 2;
		m.intent = {
			to: through
				? onFloor(add(f.to, mul(toward(m.pos, f.to), Math.min(4, need * 0.4))))
				: f.to,
			pace: through ? Math.min(14, need) : 14,
			arrive: !through,
			face: f.from,
			anim: "run",
		};
		return;
	}
	if (!m.off) {
		defend(w, m);
	} else if (m.pid === w.holder) {
		if (m.role === "handler") {
			handler(w, m);
		} else {
			carrier(w, m);
		}
	} else if (m.role === "handler") {
		// (It gone from his hands: he holds there, watching it.)
		m.mind.home ??= { ...m.pos };
		spacer(w, m);
	} else if (m.role === "screener") {
		screener(w, m);
	} else {
		spacer(w, m);
	}
};

// The ball: in his hands, bounced at his side; or in the air - a shot let
// go above his head and up over the rim, a pass chest high; then a make
// down through the net, a miss off the iron and away.
const ballAt = (w: World): { at: V; z: number } => {
	if (w.flight) {
		const f = w.flight;
		const k = Math.min(1, Math.max(0, (w.t - f.t0) / (f.t1 - f.t0)));
		const at = lerp(f.from, f.to, k);
		const [z0, z1, up] = f.shot ? [8, RIM_Z, f.peak] : [4, 4, 1.5];
		return { at, z: z0 + (z1 - z0) * k + 4 * k * (1 - k) * up };
	}
	const s = w.shotUp;
	if (w.holder === undefined && s?.made !== undefined && w.t >= s.t1) {
		const k = Math.min(1, (w.t - s.t1) / 0.6);
		if (s.made) {
			return { at: s.to, z: Math.max(0.5, RIM_Z - 16 * k) };
		}
		return {
			at: onFloor(add(s.to, mul(s.off ?? toward(s.to, s.from), 8 * k))),
			z: Math.max(0.5, RIM_Z + 5 * k - 13 * k * k),
		};
	}
	if (w.holder !== undefined) {
		const H = man(w, w.holder);
		const f = { x: Math.cos(H.face), y: Math.sin(H.face) };
		const at = add(H.pos, add(mul(f, 0.9), mul({ x: -f.y, y: f.x }, -0.7)));
		return { at, z: 1.5 + 1.5 * Math.abs(Math.sin((w.t * Math.PI) / 0.45)) };
	}
	return { at: w.ball, z: 0.5 };
};

export type TapeFrame = {
	t: number;
	f: number;
	b: [number, number, number, number];
	// (The same man in the same place of it in every frame of a play.)
	p: [number, number, number, number, string, number][];
};

// (To the hundredth.)
const cents = (x: number) => Math.round(x * 100) / 100;

// Plays it from the start for up to `most` seconds (and a second past the
// shot or the pass that ends it). The frames, every `every` seconds.
export const play = (w: World, most = 10, every = 0.1): TapeFrame[] => {
	const frames: TapeFrame[] = [];
	let nextFrame = 0;
	// (On a little past the end: a shot to where it is in or out, else a
	// second and a half.)
	// (A dry run, only to when the shot goes.)
	const done = () =>
		w.shotUp
			? w.plan?.dry || w.t > w.shotUp.t1 + 0.8
			: w.over !== undefined && w.t > w.over.t + 1.6;
	while (w.t < most && !done()) {
		for (const m of w.men) {
			if (w.t >= m.next) {
				m.next += THINK;
				think(w, m);
			}
		}
		moveAll(w);
		// The ball let go: in the air till it gets there.
		if (w.flight && w.t >= w.flight.t0 && w.holder !== undefined) {
			w.holder = undefined;
		}
		if (w.flight && w.t >= w.flight.t1) {
			const f = w.flight;
			w.flight = undefined;
			w.ball = { ...f.to };
			if (f.toPid !== undefined) {
				w.holder = f.toPid;
				man(w, f.toPid).mind.caughtAt = w.t;
				w.landed = {
					pid: f.toPid,
					t: w.t,
					gap: dist(man(w, f.toPid).pos, f.to),
				};
				w.notes.push(`${w.t.toFixed(1)} ${man(w, f.toPid).name} catches`);
				// (With no word from the engine, the catch is where it ends.)
				if (!w.plan) {
					w.over ??= { t: w.t, why: `caught by ${man(w, f.toPid).name}` };
				}
			}
		}
		const b = ballAt(w);
		if (w.holder !== undefined) {
			w.ball = b.at;
		}
		remember(w);
		// (A dry run's frames go nowhere: none kept.)
		if (w.t >= nextFrame - 1e-9 && !w.plan?.dry) {
			nextFrame += every;
			frames.push({
				t: Math.round(w.t * 1000),
				f: 1,
				b: [cents(b.at.x), cents(b.at.y), cents(b.z), w.holder ?? -1],
				p: w.men.map((m) => [
					m.pid,
					cents(m.pos.x),
					cents(m.pos.y),
					cents(m.face),
					m.intent.anim,
					1,
				]),
			});
		}
		w.t += DT;
	}
	return frames;
};

// The whole thing as a game tape (one possession).
export const tape = (w: World, frames: TapeFrame[], name: string) => {
	const side = w.rim.x > 47 ? 1 : 0;
	return {
		game: name,
		players: w.men.map((m) => ({ pid: m.pid, team: m.off ? side : 1 - side })),
		possessions: [
			{
				i: 0,
				side,
				beats: [{ type: "fga", t: 0 }],
				frames,
			},
		],
		notes: w.notes,
		over: w.over,
		shot: w.shotUp && {
			by: w.shotUp.by,
			t: +w.shotUp.t0.toFixed(3),
			at: [+w.shotUp.from.x.toFixed(2), +w.shotUp.from.y.toFixed(2)],
			made: w.shotUp.made,
		},
	};
};
