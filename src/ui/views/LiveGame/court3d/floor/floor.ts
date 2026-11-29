// THE TEST FLOOR (see README.md): a possession played by ten men who each
// see, decide and move for themselves, from a starting picture - a real
// NBA possession's, to set beside it. Written out as a game tape (see
// tools/court3d-tape) for the same top-down drawing and measures.

import { moveAll } from "./body.ts";
import { boxOut, defend } from "./defense.ts";
import { crash, handler, screener, spacer } from "./offense.ts";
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
	remember,
	sub,
	toward,
	type V,
	type World,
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
// and the man with it waits for it no farther out than WAIT.
const TOP = 26;
const WAIT = 36;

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
			react: 0.2,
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
			const far = Math.min(WAIT, dist(H.pos, rim));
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

// Where men space the floor round a rim (feet): the corners (behind the
// line, as they stand), the wings, the slots up top, and the dunker spots
// down low.
const spotsOf = (rim: V): { p: V; kind: string }[] => {
	const out = rim.x < 47 ? 1 : -1;
	const at = (d: number, y: number, kind: string) => ({
		p: { x: rim.x + out * d, y: rim.y + y },
		kind,
	});
	return [
		at(0.5, -22.8, "corner"),
		at(0.5, 22.8, "corner"),
		at(16.5, -17, "wing"),
		at(16.5, 17, "wing"),
		at(22.5, -9.5, "slot"),
		at(22.5, 9.5, "slot"),
		at(1.5, -8.5, "dunker"),
		at(1.5, 8.5, "dunker"),
	];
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
	// A pass coming to him: he goes to meet it.
	if (w.flight?.toPid === m.pid) {
		m.intent = {
			to: w.flight.to,
			pace: 14,
			arrive: true,
			face: w.flight.from,
			anim: "run",
		};
		return;
	}
	if (!m.off) {
		defend(w, m);
	} else if (m.pid === w.holder) {
		if (m.role === "handler") {
			handler(w, m);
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

// The ball: in his hands, bounced at his side; or in the air.
const ballAt = (w: World): { at: V; z: number } => {
	if (w.flight) {
		const f = w.flight;
		const k = Math.min(1, Math.max(0, (w.t - f.t0) / (f.t1 - f.t0)));
		const at = lerp(f.from, f.to, k);
		return { at, z: 4 + 4 * k * (1 - k) * f.peak };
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
	p: [number, number, number, number, string, number][];
};

// Plays it from the start for up to `most` seconds (and a second past the
// shot or the pass that ends it). The frames, every tenth of a second.
export const play = (w: World, most = 10): TapeFrame[] => {
	const frames: TapeFrame[] = [];
	let nextFrame = 0;
	while (w.t < most && !(w.over && w.t > w.over.t + 1.6)) {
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
				w.over ??= { t: w.t, why: `caught by ${man(w, f.toPid).name}` };
			}
		}
		const b = ballAt(w);
		if (w.holder !== undefined) {
			w.ball = b.at;
		}
		remember(w);
		if (w.t >= nextFrame - 1e-9) {
			nextFrame += 0.1;
			frames.push({
				t: Math.round(w.t * 1000),
				f: 1,
				b: [
					+b.at.x.toFixed(2),
					+b.at.y.toFixed(2),
					+b.z.toFixed(2),
					w.holder ?? -1,
				],
				p: w.men.map((m) => [
					m.pid,
					+m.pos.x.toFixed(2),
					+m.pos.y.toFixed(2),
					+m.face.toFixed(2),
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
	};
};
