// AS THE BALL LEAVES, ON PAST THE SHOOTER: the man on him goes on the way an
// NBA man who had come out there, going as he is, went on (learned/closeRuns.ts) -
// up short of him with a hand up, or by him on one side and round behind him,
// and back round to the ball. Nobody stops for him and he stops for nobody:
// but he leaves the shooter the floor he comes down on, and goes round him by
// as much as it takes.

import { COURT_H, COURT_W, type Pt } from "./geometry.ts";
import {
	onFloor,
	pickRun,
	RUN_TILL,
	runAt,
	shotFrame,
} from "./learned/closeRuns.ts";

export const FLY_BY_TILL = RUN_TILL;
// (No nearer to on him than this, ft, is anybody's: loose on the floor.)
export const FLY_BY_FROM = 10;
// (He is where he is and going as he is: the difference between that and where
// the man whose run it was was goes over this long, ms; what he was going
// otherwise carries him this long, s.)
const ONTO_MS = 600;
const COAST = 0.2;
// (The room he leaves him, ft, middle to middle - or as near as he was
// already - going by; and once the shooter is down and stood there, from the
// one to the other of these, ms, this much more: not left up against him.)
const ROOM = 1.7;
const ROOM_MORE = 0.8;
const ROOM_DOWN: [number, number] = [500, 1100];
const ROOM_TILL = 1600;
const LOOK = 50;
// (Round him no quicker than this, ft/s across, on top of his way.)
const ROUND = 3;
// (Off the floor, over a line, no farther than this, ft.)
const OVER = 2;
// (And a run that has him this much farther out than that is nobody's.)
const STRAYS = 1;

const smooth = (u: number) => {
	const x = Math.min(1, Math.max(0, u));
	return x * x * (3 - 2 * x);
};

// His way from R, as the ball leaves S for the rim: at P then, going V, by his
// draw u. `his` is the shooter's, at the same clock.
export const flyBy = (
	S: Pt,
	rim: Pt,
	made: boolean,
	R: number,
	P: Pt,
	V: Pt,
	his: (t: number) => Pt,
	u: number,
	// (The run he was on already, out at him: that one, if it is clear.)
	was?: number,
): ((t: number) => Pt) | undefined => {
	const F = shotFrame(S, rim, { x: COURT_W / 2, y: COURT_H / 2 });
	const q = { x: 0, y: 0 };
	const wayOf = (i: number, by: Pt, ms: number) => {
		const p0 = onFloor(F, runAt(i, 0, q));
		const p1 = onFloor(F, runAt(i, 50, q));
		const p2 = onFloor(F, runAt(i, -50, q));
		const vx = V.x - (p1.x - p2.x) / 0.1;
		const vy = V.y - (p1.y - p2.y) / 0.1;
		const inX = Math.min(-OVER, P.x, COURT_W - P.x);
		const inY = Math.min(-OVER, P.y, COURT_H - P.y);
		return (t: number): Pt => {
			const dt = Math.max(0, t - R);
			const at = onFloor(F, runAt(i, dt, { x: 0, y: 0 }));
			const w = 1 - smooth(dt / ONTO_MS);
			const c = COAST * (1 - Math.exp(-dt / 1000 / COAST)) * w;
			const b = ms > 0 ? smooth(dt / ms) : 0;
			return {
				x: Math.min(
					COURT_W - inX,
					Math.max(inX, at.x + (P.x - p0.x) * w + vx * c + by.x * b),
				),
				y: Math.min(
					COURT_H - inY,
					Math.max(inY, at.y + (P.y - p0.y) * w + vy * c + by.y * b),
				),
			};
		};
	};
	const h0 = his(R);
	const room = Math.min(ROOM, Math.hypot(P.x - h0.x, P.y - h0.y) - 0.1);
	const hisAt: Pt[] = [];
	const roomAt: number[] = [];
	for (let t = LOOK; t <= ROOM_TILL; t += LOOK) {
		hisAt.push(his(R + t));
		roomAt.push(
			room +
				ROOM_MORE * smooth((t - ROOM_DOWN[0]) / (ROOM_DOWN[1] - ROOM_DOWN[0])),
		);
	}
	const ways = new Map<number, (t: number) => Pt>();
	// (A run from out in the middle, laid down by a line, can go on well over it:
	// not his, however clear of the shooter it is - pulled up at the line dead, he
	// was carried on out into the seats.)
	const strays = (i: number): boolean => {
		const p0 = onFloor(F, runAt(i, 0, q));
		const dx = P.x - p0.x;
		const dy = P.y - p0.y;
		for (let t = 0; t <= RUN_TILL; t += LOOK * 2) {
			const w = 1 - smooth(t / ONTO_MS);
			const at = onFloor(F, runAt(i, t, q));
			const x = at.x + dx * w;
			const y = at.y + dy * w;
			if (Math.max(-x, x - COURT_W, -y, y - COURT_H) > OVER + STRAYS) {
				return true;
			}
		}
		return false;
	};
	// (Clear of him - aside from him by what it is short, all of that by as
	// they are nearest, and looked at again.)
	const clear = (i: number): boolean => {
		if (strays(i)) {
			return false;
		}
		const by = { x: 0, y: 0 };
		let ms = 0;
		for (let n = 0; n < 3; n++) {
			const way = wayOf(i, by, ms);
			let short = -Infinity;
			let least = 0;
			let when = 0;
			let dx = 0;
			let dy = 0;
			for (const [k, h] of hisAt.entries()) {
				const t = (k + 1) * LOOK;
				const p = way(R + t);
				const d = Math.hypot(p.x - h.x, p.y - h.y);
				if (roomAt[k]! - d > short) {
					short = roomAt[k]! - d;
					least = d;
					when = t;
					dx = p.x - h.x;
					dy = p.y - h.y;
				}
			}
			if (short <= 0.02) {
				ways.set(i, way);
				return true;
			}
			// (Right through him: which side is anybody's guess, so not his.)
			if (least < 0.3) {
				return false;
			}
			ms ||= when;
			by.x += (dx / least) * (short + 0.05);
			by.y += (dy / least) * (short + 0.05);
			if (Math.hypot(by.x, by.y) > (ROUND * ms) / 1000) {
				return false;
			}
		}
		return false;
	};
	if (was !== undefined && clear(was)) {
		return ways.get(was);
	}
	const i = pickRun(F, P, V, 0, { made }, u, clear);
	// (None of them clear of him: as the rest go, after the board.)
	return ways.get(i);
};
