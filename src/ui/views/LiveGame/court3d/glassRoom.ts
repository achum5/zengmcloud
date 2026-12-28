// ROOM ON THE GLASS. As a shot goes up each of theirs has a way to the glass of
// his own - by his man, by how far out he is and how he is going, at his own
// draws among NBA men in his place (glassPair.ts, glass.ts) - and none of that
// knows where the other four are off to. NBA men do: two of them went to one
// spot a fifth as often. Sent there each by himself from where they were as
// 2,790 NBA shots went up (22 SportVU games of 2015-16), .30 pairs of them a shot
// were within 2 ft of each other .6 s after it got to the rim, theirs .05;
// within 4 ft 1.03, theirs .53. In our games, two of a team stood in each other
// under the rim, all three or four of them going up as one.
//
// So all their ways are had together, and each pair kept as far apart as NBA
// men: as near each other as they come by themselves, so far apart as many NBA
// pairs were (GLASS_ROOM, every half a foot of it) - each of them half of it
// over, or all of it one of them, off a man whose way is settled: the one who
// gets it, the one out at the shooter. Fitted on 14 of those games, and on the
// other 8 pairs under 2, 3, 4 and 6 ft as many as theirs, a tenth either way.

import { COURT_H, COURT_W } from "./geometry.ts";
import { type GlassStops, onFloor } from "./glass.ts";

type Pt = { x: number; y: number };

const GLASS_ROOM_STEP = 0.5;
export const GLASS_ROOM = [
	1.2, 1.5, 2.27, 2.82, 3.29, 3.71, 4.1, 4.52, 4.9, 5.3, 5.69, 6.09, 6.49, 6.88,
	7.27, 7.65, 8.07, 8.5,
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

// Where `men` go, with the room they give each other, and the men on ways of
// their own (`held`).
export const roomOnGlass = (
	men: readonly GlassStops[],
	held: readonly ((t: number) => Pt)[],
	tab: readonly number[] = GLASS_ROOM,
): GlassStops[] => {
	const ts = men[0]?.ts;
	if (!ts) {
		return [];
	}
	const n = men.length;
	const allAt = (j: number): Pt[] => [
		...men.map((m) => ({ ...m.at[j]! })),
		...held.map((at) => at(ts[j]!)),
	];
	const out = men.map((m): GlassStops => ({ ...m, at: [m.at[0]!] }));
	let was = allAt(0);
	for (let j = 1; j < ts.length; j++) {
		const all = Math.min(1, (ts[j]! - ts[0]!) / GLASS_ROOM_BY);
		const alone = allAt(j);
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
					const over = room - Math.hypot(B.x - A.x, B.y - A.y);
					if (over <= 0) {
						continue;
					}
					const x = B.x - A.x + GLASS_ROOM_WAS * (was[b]!.x - was[a]!.x);
					const y = B.y - A.y + GLASS_ROOM_WAS * (was[b]!.y - was[a]!.y);
					const l = Math.max(0.01, Math.hypot(x, y));
					const his = b < n ? over / 2 : over;
					A.x -= (x / l) * his;
					A.y -= (y / l) * his;
					if (b < n) {
						B.x += (x / l) * his;
						B.y += (y / l) * his;
					}
				}
			}
		}
		for (const [a, m] of out.entries()) {
			const P = men[a]!.at[0]!;
			m.at.push({
				x: onFloor(P.x, at[a]!.x, COURT_W),
				y: onFloor(P.y, at[a]!.y, COURT_H),
			});
		}
		was = at;
	}
	return out;
};
