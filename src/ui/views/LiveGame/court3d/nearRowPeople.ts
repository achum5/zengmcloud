import { makeCourtRng } from "../courtRng.ts";
import type { Bowl } from "./bowlData.ts";
import type { SeatHere } from "./camera.ts";
import { FAN_MODELS } from "./bowlFanModels.ts";
import type { FanLook, SeatedCrowd } from "./bowlFans.ts";
import { type Person, SEAT, whoOf } from "./courtsidePeople.ts";
import { COURT_H, COURT_W, type Pt3 } from "./geometry.ts";
import { NEXT_UP, rowFinder } from "./nearRows.ts";
import { houseOver, leastSeen, seenLight } from "./standsLight.ts";

// WHO IS IN THE NEAR SIDE'S FRONT ROWS (see nearRows.ts): the crowd's own, each as one of the people made in Blender
// for the seats on the floor - all of him, from any side.
const HIS_CELL = 100_000;
const KID = 0.86;
// Whoever has the ticket for a seat, in it: which of the rows he is one of.
const whoIsIn =
	(bowl: Bowl, looks: readonly FanLook[], crowd: SeatedCrowd) =>
	(s: number, row: number, rng: () => number): Person => {
		const { unit: u, seat } = bowl;
		const l = looks[crowd.seat[s * 4]!]!;
		const m = FAN_MODELS[l.model];
		const who = whoOf(
			{
				female: m?.hair === "long" || m?.hair === "bun",
				skin: l.fan.skin,
				outfit:
					l.fan.number !== undefined
						? "jersey"
						: m?.outfit === "suit"
							? "suit"
							: l.fan.jacket
								? "jacket"
								: "shirt",
				color: l.fan.jacket ?? l.color,
				team: [l.color, l.trim],
				hair: l.hair,
				shoes: l.shoes,
				cap: !!l.fan.cap,
				phone: l.phone,
				towel: !!l.towel,
			},
			rng,
		);
		if (l.kid) {
			who.size *= KID;
		}
		const a = (seat[s * 4 + 3]! / 32767) * Math.PI;
		const rise = crowd.seat[s * 4 + 2]! / 65535;
		return {
			// (His feet down from the seat he is in, as he was made to sit.)
			at: {
				x: seat[s * 4]! * u,
				y: seat[s * 4 + 1]! * u,
				z: seat[s * 4 + 2]! * u - SEAT * who.size,
			},
			face: { x: Math.cos(a), y: Math.sin(a) },
			who,
			cell: HIS_CELL + s,
			home: l.homeFan,
			rise,
			row,
			want: crowd.seat[s * 4 + 1]!,
		};
	};
export const nearRowPeople = (
	bowl: Bowl,
	looks: readonly FanLook[],
	crowd: SeatedCrowd,
	seed: string,
): Person[] => {
	const rng = makeCourtRng(`near rows|${seed}`);
	const { unit: u, seat } = bowl;
	const inSeat = whoIsIn(bowl, looks, crowd);
	const rowOf = rowFinder(bowl.rows, bowl.anchors);
	const out: Person[] = [];
	for (let s = bowl.seats - bowl.near.seats; s < bowl.seats; s++) {
		const x = seat[s * 4]! * u;
		const y = seat[s * 4 + 1]! * u;
		const z = seat[s * 4 + 2]! * u;
		const row = rowOf(x, y);
		// (Not somebody on another deck, over them.)
		if (row >= bowl.rows.length || Math.abs(z - bowl.rows[row]!.z) > NEXT_UP) {
			continue;
		}
		out.push(inSeat(s, row, rng));
	}
	return out;
};

// WHO IS ROUND A SEAT WATCHED FROM (see cameraView.ts seatStand): all those
// near enough to be more than a picture of a fan stood in his seat - the
// backs of the heads in front, whoever is beside. Each a row of his own (see
// gpu/courtsidePeople.ts), in the light of his seat.
export type AroundSeat = {
	people: Person[];
	lit: number[];
	// Nobody in a seat nearer than this (feet) is a picture.
	within: number;
};
// (A seat's light, by its color on the card - see bowlGl.ts vLight - for
// someone made for the light courtside.)
const SEAT_LIT = 1.5;
// (Nobody behind him is ever in the picture. Straight in front, down so many
// rows, they keep their seats: it is his view.)
const BEHIND = -1.5;
const OWN_SEAT = 0.5;
const IN_THE_WAY = { ahead: 16, across: 0.45 } as const;
const inTheWay = (ahead: number, across: number) =>
	ahead > 0 &&
	ahead < IN_THE_WAY.ahead &&
	across < 2 + ahead * IN_THE_WAY.across;
// (Nor do those next to him, an arm across the picture.)
const NEXT_TO = 5;
const NEVER_UP = 2;
// Nor has anybody the seat in front whose head would be between him and the
// play - over the line down the middle of the court, from rim to rim: he would
// lean round him. (Up to so far off: one in the rows further down is in
// nobody's way for long.) His head is this high over his seat (a tall
// one's, his hair on it), this wide.
const HEAD = 3.25;
const HEAD_WIDE = 0.45;
const CLOSE = 14;
const hides = (eye: Pt3, top: Pt3) => {
	const dx = top.x - eye.x;
	const dy = top.y - eye.y;
	const off = Math.hypot(dx, dy);
	if (off > CLOSE) {
		return false;
	}
	for (let x = 5; x <= COURT_W - 5; x += 3) {
		const px = x - eye.x;
		const py = COURT_H / 2 - eye.y;
		const d = Math.hypot(px, py);
		const along = (dx * px + dy * py) / d;
		if (
			along > 0 &&
			along < d &&
			Math.abs(dx * py - dy * px) / d < HEAD_WIDE &&
			top.z > eye.z * (1 - along / d)
		) {
			return true;
		}
	}
	return false;
};
export const peopleRound = (
	bowl: Bowl,
	looks: readonly FanLook[],
	crowd: SeatedCrowd,
	seed: string,
	{ at, face, eye }: SeatHere,
	far: number,
	most: number,
): AroundSeat => {
	const { unit: u, seat, seatLight } = bowl;
	const inSeat = whoIsIn(bowl, looks, crowd);
	const near: {
		s: number;
		d: number;
		ahead: number;
		across: number;
		dx: number;
		dy: number;
		dz: number;
	}[] = [];
	for (let s = 0; s < bowl.seats; s++) {
		const dx = seat[s * 4]! * u - at.x;
		const dy = seat[s * 4 + 1]! * u - at.y;
		const dz = seat[s * 4 + 2]! * u - at.z;
		const d = Math.hypot(dx, dy, dz);
		const ahead = dx * face.x + dy * face.y;
		if (d > OWN_SEAT && d < far && ahead > BEHIND) {
			const across = Math.abs(dy * face.x - dx * face.y);
			near.push({ s, d, ahead, across, dx, dy, dz });
		}
	}
	near.sort((p, q) => p.d - q.d || p.s - q.s);
	const within = near[most]?.d ?? far;
	const least = leastSeen(bowl);
	const lit: number[] = [];
	const there = near
		.slice(0, most)
		.filter(
			(p) =>
				!hides(eye, { x: at.x + p.dx, y: at.y + p.dy, z: at.z + p.dz + HEAD }),
		);
	const people = there.map(({ s, d, ahead, across }, i) => {
		const one = inSeat(s, i, makeCourtRng(`seat|${seed}|${s}`));
		if (d < NEXT_TO || inTheWay(ahead, across)) {
			one.rise = NEVER_UP;
		}
		const [r, g, b] = [0, 1, 2].map((k) => seatLight[s * 4 + k]! / 255);
		lit.push(
			(SEAT_LIT *
				seenLight(
					(0.3 * r! ** 2 + 0.59 * g! ** 2 + 0.11 * b! ** 2) *
						houseOver(bowl, seat[s * 4 + 2]! * u),
					least,
					d,
				)) /
				bowl.down.seats,
		);
		return one;
	});
	return { people, lit, within };
};
// The same people without whoever has the seat (`all` new only with a game).
let left: { all: readonly Person[]; key: string; rest: Person[] } | undefined;
export const butFor = (all: readonly Person[], { at, face, eye }: SeatHere) => {
	const key = `${at.x} ${at.y}`;
	if (left?.all !== all || left.key !== key) {
		left = {
			all,
			key,
			rest: all
				.filter(
					(p) =>
						Math.hypot(p.at.x - at.x, p.at.y - at.y) > OWN_SEAT &&
						!hides(eye, { ...p.at, z: p.at.z + SEAT + HEAD }),
				)
				.map((p) => {
					const dx = p.at.x - at.x;
					const dy = p.at.y - at.y;
					return inTheWay(
						dx * face.x + dy * face.y,
						Math.abs(dy * face.x - dx * face.y),
					)
						? { ...p, rise: NEVER_UP }
						: p;
				}),
		};
	}
	return left.rest;
};
// (The last seat's kept: asked for every frame.)
export const roundSeat = (
	bowl: Bowl,
	looks: readonly FanLook[],
	crowd: SeatedCrowd,
	seed: string,
) => {
	let of: readonly unknown[] = [];
	let last: AroundSeat | undefined;
	return (sat: SeatHere, far: number, most: number): AroundSeat => {
		const key = [sat.at.x, sat.at.y, sat.at.z, far, most];
		if (!last || key.some((v, i) => v !== of[i])) {
			of = key;
			last = peopleRound(bowl, looks, crowd, seed, sat, far, most);
		}
		return last;
	};
};
