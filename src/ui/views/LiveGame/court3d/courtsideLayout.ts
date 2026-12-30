import {
	BESIDE_W,
	BESIDE_Y,
	besideSeats,
	besideX0,
	BENCH_LEN,
	BENCH_Y,
	CHAIR_STEP,
	seatSpot,
	benchStart,
	COURT_H,
	COURT_W,
	byStanchion,
	END_ROW,
	endRowSeats,
	NEAR_ROW,
	nearRowSeats,
	reporterSeat,
	STANCHION_BACK,
	STANCHION_HALF,
	TABLE_Y,
	TABLE_X0,
	TABLE_X1,
	type Pt,
	type Pt3,
	type Side,
	benchEnd,
} from "./geometry.ts";

const CS_ROW = 2.6;
const CS_STEP = 1.1;
// Behind each bench, up a step: its second row - the assistants, the
// trainers, the video staff - so many places along it, this far back of the
// bench (feet), the step this high; and the two of those places a third of
// the way out from the table that its drinks coolers stand in.
const STAFF_N = 12;

const STAFF_Z = 0.6;
const COOLER_AT = [7, 8];
export type CourtsideStep = {
	base?: number;
	x0: number;
	x1: number;
	y0: number;
	y1: number;
	z: number;
};
export type CourtsideSeat = {
	at: Pt3;
	face: Pt;
	end?: Side;
	staff?: Side;
	near?: true;
	// Kept for the sideline reporter: no fan's (see crew.ts).
	reporter?: true;
};
// Each seat on the floor - the middle of its seat (the floor under it), the
// way it faces (the court), the end it is at (behind a basket), the team
// whose staff sit in it (the second row behind a bench), whether it is along
// the near sideline (the last of them) - and the steps the back rows are up
// on. (props.py's courtside_seats has them the same: its chairs are built
// round these.)
export type CourtsideRows = {
	endRows: number;
	cornerRows: number;
	nearRows: number;
	// Props and seats share a local floor origin. Supply only together
	// with a matching furniture export, never for the flat shared set.
	deck?: { side: number; end: number; drop: number };
};
const reach = 1.2 + 0.24;
const benchLine = (cs: Pick<CourtsideRows, "deck">) => cs.deck ? -cs.deck.side - reach - 1 : BENCH_Y;
const besideLine = (cs: CourtsideRows) => cs.deck ? benchLine(cs) + 0.6 : BESIDE_Y;

// Apply only to bench personnel, before sprite preparation. Preserve
// animation lift and the original walk once clear of the chair.
export const atBenchHeight = <T extends { y: number; z: number }>(
	st: T,
	deck: CourtsideRows["deck"],
): T => {
	if (!deck) return st;
	const seated = seatSpot(0, 0).y;
	const u = Math.min(1, (st.y - seated) / CHAIR_STEP);
	if (u === 1) return st;
	const shift = -deck.side - reach - 1 - BENCH_Y;
	const y = st.y + shift * (1 - Math.max(0, u));
	// Reach wood height at its edge. This models clearance, not steps.
	const lower = Math.min(1, Math.max(0, (-deck.side - y) / (-deck.side - seated - shift)));
	return { ...st, y, z: st.z - deck.drop * lower };
};

// Huddle choreography uses the chair center, 0.1 ft ahead of its
// occupant (benchRing.ts). Keep the same drop through pickup and return.
// Canvas uses world height. GPU copies start on the lowered bench floor.
export const huddleChair = <T extends {
	y: number;
	z: number;
	from?: { x: number; y: number };
}>(
	chair: T,
	deck: CourtsideRows["deck"],
	relativeToBench: boolean,
): T => {
	if (!deck) return chair;
	const ahead = 0.1;
	const at = atBenchHeight({ y: chair.y - ahead, z: chair.z }, deck);
	const from = chair.from;
	return {
		...chair,
		y: at.y + ahead,
		z: at.z + (relativeToBench ? deck.drop : 0),
		...(from ? { from: { ...from, y: from.y + benchLine({ deck }) - BENCH_Y } } : {}),
	};
};

// Same translation as the scorer's rail and chairs in props.py.
export const tableOffset = (deck: CourtsideRows["deck"]) =>
	deck ? { y: -TABLE_Y - deck.side - 0.08, z: -deck.drop } : { y: 0, z: 0 };

export const tableSeat = (cs: CourtsideRows, x: number, flatY: number) =>
	cs.deck
		? { x, y: flatY + tableOffset(cs.deck).y, z: -cs.deck.drop }
		: { x, y: flatY };

export const reporterChair = (cs: CourtsideRows) => ({
	x: reporterSeat().x,
	y: besideLine(cs),
	z: cs.deck ? -cs.deck.drop : 0,
});

export const courtsideSeats = (cs: CourtsideRows): { seats: CourtsideSeat[]; steps: CourtsideStep[] } => {
	// Match barn_deck.py's seated shin and the chair center in props.py.
	const back = cs.deck ? cs.deck.end + reach : END_ROW.back;
	const near = cs.deck ? COURT_H + cs.deck.side + reach : NEAR_ROW.y;
	const bench = benchLine(cs);
	const beside = besideLine(cs);
	const staffY = bench - 2;
	const inset = cs.deck ? 1.5 - 0.74 : 0;
	const seats: CourtsideSeat[] = [];
	const steps: CourtsideStep[] = [];
	for (const side of [0, 1] as const) {
		const s = side === 0 ? -1 : 1;
		const line = side === 0 ? 0 : COURT_W;
		for (let r = 0; r < cs.endRows; r++) {
			const x = line + s * (back + r * CS_ROW);
			if (r > 0) {
				const a = line + s * (back + (r - 0.5) * CS_ROW);
				const b = line + s * (back + (r + 0.5) * CS_ROW);
				// Match props.py step_box. Leave the basket opening in
				// the fallback mesh as well as the baked riser.
				const span = {
					x0: Math.min(a, b),
					x1: Math.max(a, b),
					z: r * CS_STEP,
				};
				const half = STANCHION_HALF + 0.1;
				steps.push(
					{ ...span, y0: END_ROW.y0, y1: COURT_H / 2 - half },
					{ ...span, y0: COURT_H / 2 + half, y1: END_ROW.y1 },
				);
			}
			for (const y of endRowSeats(r)) {
				if (Math.abs(x - line) < STANCHION_BACK && byStanchion(y)) {
					continue;
				}
				seats.push({
					at: { x, y, z: r * CS_STEP },
					face: { x: -s, y: 0 },
					end: side,
				});
			}
		}
		// Beside the table, between it and the bench (see geometry.ts).
		const x0 = besideX0(side);
		for (let r = 0; r < cs.cornerRows; r++) {
			const y = beside - r * CS_ROW;
			if (r > 0) {
				steps.push({
					x0,
					x1: x0 + BESIDE_W,
					y0: y - CS_ROW / 2,
					y1: y + CS_ROW / 2,
					z: r * CS_STEP,
				});
			}
			for (const { x } of besideSeats(side)) {
				seats.push({
					at: { x, y, z: r * CS_STEP },
					face: { x: 0, y: 1 },
					...(r === 0 && x === reporterSeat().x
						? { reporter: true as const }
						: {}),
				});
			}
		}
	}
	// The assistants, the trainers, the video staff, behind their bench: laid
	// out by the end (the chairs and coolers built there stand still), whose
	// they are by whose bench is there.
	for (const end of [0, 1] as const) {
		const t = benchEnd(end);
		const x0 = benchStart(t) + 1.5;
		const x1 = benchStart(t) + BENCH_LEN - 1.5;
		steps.push({
			x0: benchStart(t) + inset,
			x1: benchStart(t) + BENCH_LEN - inset,
			y0: staffY - 1.1,
			y1: staffY + 1.1,
			z: STAFF_Z,
		});
		for (let k = 0; k < STAFF_N; k++) {
			if (COOLER_AT.includes(end === 0 ? k : STAFF_N - 1 - k)) {
				continue;
			}
			seats.push({
				at: {
					x: x0 + ((x1 - x0) * k) / (STAFF_N - 1),
					y: staffY,
					z: STAFF_Z,
				},
				face: { x: 0, y: 1 },
				staff: t,
			});
		}
	}
	// All along the near sideline, the back row up a step.
	for (let r = 0; r < cs.nearRows; r++) {
		const y = near + r * CS_ROW;
		if (r > 0) {
			steps.push({
				x0: NEAR_ROW.x0,
				x1: NEAR_ROW.x1,
				y0: y - CS_ROW / 2,
				y1: y + CS_ROW / 2,
				z: r * CS_STEP,
			});
		}
		for (const x of nearRowSeats(r)) {
			seats.push({
				at: { x, y, z: r * CS_STEP },
				face: { x: 0, y: -1 },
				near: true,
			});
		}
	}
	// The Blender furniture origin is local to the sunken floor.
	// Convert once, before projecting the crowd and depth sorting.
	if (cs.deck) {
		const { drop, end } = cs.deck;
		for (const seat of seats) {
			seat.at.z -= drop;
		}
		for (const step of steps) {
			step.base = -drop;
			step.z -= drop;
		}
		if (end < STANCHION_BACK) {
			for (const left of [true, false]) {
				steps.push({
					x0: left ? -STANCHION_BACK : COURT_W + end,
					x1: left ? -end : COURT_W + STANCHION_BACK,
					y0: COURT_H / 2 - STANCHION_HALF,
					y1: COURT_H / 2 + STANCHION_HALF,
					base: -drop,
					z: 0,
				});
			}
		}
	}
	return { seats, steps };
};

export const COOLER_W = 1.25;
export const courtsideProps = (cs: CourtsideRows) => {
	// Each bench's two coolers, side by side in its second row; the towels,
	// a stack on the floor at each end of the table.
	const offset = cs.deck ? 0.8 : 0.75;
	const props: { at: Pt3; kind: "cooler" | "towels" }[] = [];
	for (const end of [0, 1] as const) {
		const x0 = benchStart(benchEnd(end)) + 1.5;
		const x1 = benchStart(benchEnd(end)) + BENCH_LEN - 1.5;
		const slot = (k: number) =>
			x0 + ((x1 - x0) * (end === 0 ? k : STAFF_N - 1 - k)) / (STAFF_N - 1);
		const mid = (slot(COOLER_AT[0]!) + slot(COOLER_AT[1]!)) / 2;
		for (const side of [-1, 1]) {
			props.push({
				at: { x: mid + side * (COOLER_W / 2 + 0.06), y: benchLine(cs) - 2, z: STAFF_Z },
				kind: "cooler",
			});
		}
		props.push({
			at: { x: end === 0 ? TABLE_X0 - offset : TABLE_X1 + offset, y: cs.deck ? -cs.deck.side - 0.08 - 0.9 : -5.9, z: 0 },
			kind: "towels",
		});
	}
	if (cs.deck) {
		for (const prop of props) {
			prop.at.z -= cs.deck.drop;
		}
	}
	return props;
};
