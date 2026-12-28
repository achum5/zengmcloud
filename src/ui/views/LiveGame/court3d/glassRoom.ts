// ROOM ON THE GLASS. As a shot goes up each of theirs has a way of his own from
// it, learned from NBA men in his place (glassGoes.ts): he sees who of his own
// is by him as it leaves the hand, and nothing of where that one is off to. NBA
// men do: two of them went to one spot a fifth as often. Sent there each by
// himself from where they were as 2,790 NBA shots went up (22 SportVU games of
// 2015-16), .24 pairs of them a shot were within 2 ft of each other .9 s after
// it got to the rim, theirs .05; within 4 ft .90, theirs .53. In our games, two
// of a team stood in each other under the rim, three or four of them going up as
// one.
//
// So all their ways are had together, and each pair kept as far apart as NBA
// men: as near each other as they come by themselves, so far apart as many NBA
// pairs were (GLASS_ROOM, every half a foot of it) - each of them half of it
// over, or all of it one of them, off a man whose way is settled: the one who
// gets it, the one out at the shooter. What he is over is eased in on top of
// his own way: with nobody near him it is his own way still. Fitted on 14 of
// those games; on the other 8, pairs under 2, 3, 4 and 6 ft .07 .21 .56 1.63 a
// shot, theirs .05 .19 .53 1.66.

import { COURT_H, COURT_W } from "./geometry.ts";
import { smoothWay } from "./glass.ts";

type Pt = { x: number; y: number };
type Way = (t: number) => Pt;

const GLASS_ROOM_STEP = 0.5;
export const GLASS_ROOM = [
	1.2, 1.4, 2.21, 2.67, 3.17, 3.55, 3.91, 4.28, 4.66, 5.03, 5.42, 5.79, 6.21,
	6.56, 7, 7.5,
] as const;
// (All of that from this long after it is let go, ms: the sooner, the nearer to
// where they were as it was.)
const GLASS_ROOM_BY = 900;
// (One pair moved over is nearer another: gone through this often.)
const GLASS_ROOM_ROUNDS = 4;
// (Which way they go apart: this much by how they were the moment before, so
// that neither goes through the other.)
const GLASS_ROOM_WAS = 0.3;

const roomFor = (
	apart: number,
	all: number,
	tab: readonly number[],
): number => {
	const f = apart / GLASS_ROOM_STEP;
	const i = Math.floor(f);
	if (i >= tab.length - 1) {
		return apart;
	}
	const room = tab[i]! + (tab[i + 1]! - tab[i]!) * (f - i);
	return apart + all * Math.max(0, room - apart);
};

// (Two of them by themselves so far apart: how far apart they are.)
export const glassRoomFor = (apart: number): number =>
	roomFor(apart, 1, GLASS_ROOM);

// (Worked out every so long, ms, till so long after they set out: over as far
// as he is then from there on.)
const GLASS_ROOM_EVERY = 150;
const GLASS_ROOM_TILL = 3600;
// (Nobody over a line for it, nor nearer one than this, ft, or than he was.)
const FROM_LINE = 1;
const inside = (alone: number, to: number, size: number): number =>
	Math.max(
		Math.min(FROM_LINE, alone),
		Math.min(Math.max(size - FROM_LINE, alone), to),
	);

// Where `men` go, off on their ways from `from` (ms), with the room they give
// each other, and the men on ways of their own (`held`).
export const roomOnGlass = (
	men: readonly Way[],
	held: readonly Way[],
	from: number,
	tab: readonly number[] = GLASS_ROOM,
): Way[] => {
	const n = men.length;
	const ts: number[] = [];
	for (let t = 0; t <= GLASS_ROOM_TILL; t += GLASS_ROOM_EVERY) {
		ts.push(from + t);
	}
	const allAt = (t: number): Pt[] => [
		...men.map((way) => ({ ...way(t) })),
		...held.map((way) => way(t)),
	];
	const over = men.map((): Pt[] => [{ x: 0, y: 0 }]);
	const moved = men.map(() => false);
	let was = allAt(from);
	for (const t of ts.slice(1)) {
		const all = Math.min(1, (t - from) / GLASS_ROOM_BY);
		const alone = allAt(t);
		const at = alone.map((p) => ({ ...p }));
		for (let round = 0; round < GLASS_ROOM_ROUNDS; round++) {
			for (let a = 0; a < n; a++) {
				for (let b = a + 1; b < at.length; b++) {
					const A = at[a]!;
					const B = at[b]!;
					const room = roomFor(
						Math.hypot(alone[b]!.x - alone[a]!.x, alone[b]!.y - alone[a]!.y),
						all,
						tab,
					);
					const by = room - Math.hypot(B.x - A.x, B.y - A.y);
					if (by <= 0) {
						continue;
					}
					const x = B.x - A.x + GLASS_ROOM_WAS * (was[b]!.x - was[a]!.x);
					const y = B.y - A.y + GLASS_ROOM_WAS * (was[b]!.y - was[a]!.y);
					const l = Math.max(0.01, Math.hypot(x, y));
					const his = b < n ? by / 2 : by;
					moved[a] = true;
					A.x -= (x / l) * his;
					A.y -= (y / l) * his;
					if (b < n) {
						moved[b] = true;
						B.x += (x / l) * his;
						B.y += (y / l) * his;
					}
				}
			}
		}
		for (const [a, o] of over.entries()) {
			const P = alone[a]!;
			o.push({
				x: inside(P.x, at[a]!.x, COURT_W) - P.x,
				y: inside(P.y, at[a]!.y, COURT_H) - P.y,
			});
		}
		was = at;
	}
	return men.map((way, a) => {
		if (!moved[a]) {
			return way;
		}
		const off = smoothWay(ts, over[a]!, { x: 0, y: 0 });
		return (t) => {
			const P = way(t);
			if (t <= from) {
				return P;
			}
			const O = off(t);
			return { x: P.x + O.x, y: P.y + O.y };
		};
	});
};
