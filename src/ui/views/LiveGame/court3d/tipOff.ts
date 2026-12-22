import type { CourtTimeline } from "./director.ts";
import { whereIs } from "./evaluate.ts";
import { COURT_H, COURT_W, type Pt, type Pt3 } from "./geometry.ts";

// THE OPENING TIP, THE WAY IT IS SHOWN ON TV. While they come out to the
// circle, before it is thrown up, the picture is down on the floor with them:
// a steadicam from the edge of it, round and in through the men about the
// circle to the two who will jump for it, nose to nose, the official between
// them with the ball - and up to the game's own camera for the toss (see
// scene.ts arenaAim). In place of the looks round the building the game was
// staged with there: the same moments of it, nobody stood anywhere for the
// camera.

type TipLook = {
	t0: number;
	t1: number;
	// The middle of the two of them, and which way in to it: round from
	// square across the floor as it ends, and how far round from that it
	// starts (radians).
	at: Pt;
	round: number;
	more: number;
};

// How far off them the lens is, how wide a slice of it is in the picture
// where they are, how high it looks and how high up it is (all feet) - as it
// starts, and by the end.
const FROM = { back: 24, width: 23, z: 4.6, high: 6.6 };
const TO = { back: 11, width: 11.5, z: 4.9, high: 5.6 };
// The ways in tried: so far round from square across the floor, starting so
// much further round either way (degrees).
const ROUND = 60;
const ROUND_STEP = 5;
const MORE = [18, -18, 9, -9, 0];
const DEG = Math.PI / 180;
// No nearer the front row than this (feet off the floor).
const OFF_FLOOR = 2;
// As wide as a man is, and how near one the lens goes by (feet).
const MAN = 1.4;
const BY = 2.4;
// The looks on the way in it is judged by (shares of it), the later ones more.
const LOOKS = [0.15, 0.3, 0.45, 0.6, 0.72, 0.84, 0.92, 1];

const ease = (u: number) => u * u * (3 - 2 * u);
const mix = (from: number, to: number, u: number) => from + (to - from) * u;

const lensAt = (
	at: Pt,
	round: number,
	more: number,
	share: number,
): Pt3 & { width: number } => {
	const u = ease(share);
	const a = round + more * (1 - u);
	// (As far back as the front row lets it: no wider for it.)
	const want = mix(FROM.back, TO.back, u);
	const back = Math.min(want, (COURT_H + OFF_FLOOR - at.y) / Math.cos(a));
	return {
		x: at.x + Math.sin(a) * back,
		y: at.y + Math.cos(a) * back,
		z: mix(FROM.high, TO.high, u),
		width: mix(FROM.width, TO.width, u),
	};
};

const looks = new WeakMap<CourtTimeline, { look: TipLook | undefined }>();
const lookOf = (tl: CourtTimeline): TipLook | undefined => {
	const beat = tl.beats[0];
	const first = tl.shots[0];
	if (beat?.type !== "jumpBall" || !first || first.t0 >= beat.actionStart) {
		return undefined;
	}
	const next = tl.shots[1];
	const last = next?.kind === "circle" && next.t0 <= first.t1 ? next : first;
	const { t0 } = first;
	const { t1 } = last;
	const jumpers: number[] = [];
	const rest: number[] = [];
	for (const tr of tl.tracks.values()) {
		if (tr.acts.some((a) => a.anim === "tip" && a.t0 < beat.end)) {
			jumpers.push(tr.pid);
		} else if (tr.shown.some(([t, on]) => on && t <= t1)) {
			rest.push(tr.pid);
		}
	}
	const [a, b] = jumpers.map((pid) => whereIs(tl, pid, t1));
	if (!a || !b || jumpers.length !== 2) {
		return undefined;
	}
	const at = { x: (a.x + b.x) / 2, y: (a.y + b.y) / 2 };
	const apart = Math.hypot(b.x - a.x, b.y - a.y) || 1;
	const seen = LOOKS.map((share) => {
		const t = t0 + (t1 - t0) * share;
		return {
			share,
			them: jumpers.map((pid) => whereIs(tl, pid, t)),
			men: rest.map((pid) => whereIs(tl, pid, t)),
		};
	});
	let best: { round: number; more: number; cost: number } | undefined;
	for (let deg = -ROUND; deg <= ROUND; deg += ROUND_STEP) {
		for (const moreDeg of MORE) {
			const round = deg * DEG;
			const more = moreDeg * DEG;
			// (Side on to the two of them by the end: neither behind the
			// other.)
			const side =
				Math.abs(
					(b.x - a.x) * Math.cos(round) - (b.y - a.y) * Math.sin(round),
				) / apart;
			let cost = (1 - side) * 40 + (18 - Math.abs(moreDeg)) / 60;
			for (const { share, them, men } of seen) {
				const lens = lensAt(at, round, more, share);
				const dx = at.x - lens.x;
				const dy = at.y - lens.y;
				const len = Math.hypot(dx, dy) || 1;
				// (Out along the way it looks, and across it as a share of the
				// way out.)
				const out = (p: Pt) =>
					((p.x - lens.x) * dx + (p.y - lens.y) * dy) / len;
				const over = (p: Pt, d: number) =>
					((p.x - lens.x) * dy - (p.y - lens.y) * dx) / len / d;
				for (const p of men) {
					const d = out(p);
					const near = Math.hypot(p.x - lens.x, p.y - lens.y);
					// Right by the lens, whether in the picture or not.
					if (near < BY) {
						cost += (BY - near) * 2 * share;
					}
					if (d < 0.5) {
						continue;
					}
					const o = over(p, d);
					const half = lens.width / 2 / len;
					if (Math.abs(o) - MAN / d > half) {
						continue;
					}
					// In front of one of them; or big at the side of the picture.
					for (const q of them) {
						const dq = out(q);
						if (d < dq - 1 && Math.abs(o - over(q, dq)) < MAN / d + 0.6 / dq) {
							cost += 1.5 * share;
						}
					}
					if (d < len * 0.6) {
						cost += (0.12 * len * share) / d;
					}
				}
			}
			if (!best || cost < best.cost) {
				best = { round, more, cost };
			}
		}
	}
	return best && { t0, t1, at, round: best.round, more: best.more };
};
const tipLook = (tl: CourtTimeline): TipLook | undefined => {
	let kept = looks.get(tl);
	if (!kept) {
		kept = { look: lookOf(tl) };
		looks.set(tl, kept);
	}
	return kept.look;
};

// The picture at t, before the toss: where the lens is, what it looks at and
// how wide - none any other time.
export const tipView = (
	tl: CourtTimeline,
	t: number,
): { at: Pt3; look: Pt3; width: number } | undefined => {
	const beat = tl.beats[0];
	if (!beat || t >= beat.actionStart) {
		return undefined;
	}
	const look = tipLook(tl);
	if (!look || t < look.t0 || t >= look.t1) {
		return undefined;
	}
	const share = (t - look.t0) / (look.t1 - look.t0);
	const { width, ...at } = lensAt(look.at, look.round, look.more, share);
	return {
		at: { ...at, x: Math.min(COURT_W - 3, Math.max(3, at.x)) },
		look: { ...look.at, z: mix(FROM.z, TO.z, ease(share)) },
		width,
	};
};
