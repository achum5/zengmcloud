import {
	useEffect,
	useLayoutEffect,
	useMemo,
	useRef,
	useState,
	type PointerEvent as ReactPointerEvent,
} from "react";
import { Modal } from "../../components/Modal.tsx";
import { builtAs, loadBowlSeats } from "./court3d/bowlData.ts";
import { useBuildingOn } from "./court3d/buildingOn.ts";
import {
	FIRST_SEAT,
	getCamera,
	setCamera,
	type SeatPlace,
} from "./court3d/cameraSetting.ts";
import { COURT_H, COURT_W } from "./court3d/geometry.ts";
import {
	houseSeats,
	houseSections,
	nearestSeat,
	placeIn,
	seatIn,
	type Seats,
	type SeatRow,
	type SeatSection,
} from "./court3d/seatMap.ts";
import { realRows } from "./court3d/seatRows.ts";
import { sectionPlaces } from "./court3d/seatSections.ts";

// WHERE TO WATCH FROM: the building's own chart of its seats, from straight
// above - the TV camera's side at the foot of it - a section picked on it,
// then a seat in that; or both from the lists under it. (See
// court3d/seatMap.ts, which has every seat of whatever building the game is
// in.)

type House = { seats: Seats; sections: SeatSection[] };
// (`seat`: which of the row's, from 0 - its number from the row's `from`.)
type Picked = { section: number; row: number; seat: number };

// (The building's kept, once worked out: the menu's, then the chart's.)
let last: { key: string | undefined; house: Promise<House> } | undefined;
const houseOf = (key: string | undefined): Promise<House> => {
	if (!last || last.key !== key) {
		const building = key ? builtAs(key) : undefined;
		const house = loadBowlSeats(key).then((bowl) => ({
			seats: houseSeats(bowl),
			sections: houseSections(
				bowl,
				building ? sectionPlaces(building) : undefined,
				building ? realRows(building) : undefined,
				building,
			),
		}));
		last = { key, house };
		// (It didn't come: asked for again the next time.)
		house.catch(() => {
			last = undefined;
		});
	}
	return last.house;
};
const useHouse = () => {
	const building = useBuildingOn();
	const [house, setHouse] = useState<House | "failed" | undefined>();
	useEffect(() => {
		setHouse(undefined);
		if (!building) {
			return;
		}
		let gone = false;
		houseOf(building.key).then(
			(h) => {
				if (!gone) {
					setHouse(h);
				}
			},
			(error) => {
				console.error("The arena's seats didn't load:", error);
				if (!gone) {
					setHouse("failed");
				}
			},
		);
		return () => {
			gone = true;
		};
	}, [building]);
	return house;
};

const seatOf = ({ sections }: House, p: Picked) =>
	seatIn(sections[p.section]!.rows[p.row]!, p.seat);
const ticketOf = ({ sections }: House, p: Picked) => {
	const { name, rows } = sections[p.section]!;
	const row = rows[p.row]!;
	return [name, row.name, String(row.from + p.seat)] as const;
};
const pickedAt = (
	house: House,
	place: SeatPlace = FIRST_SEAT,
	ticket?: string,
): Picked => {
	const { seats, sections } = house;
	const at = nearestSeat(seats, place);
	const all: Picked[] = [];
	for (const [section, { rows }] of sections.entries()) {
		for (const [row, r] of rows.entries()) {
			if (r.seats.includes(at)) {
				all.push({ section, row, seat: placeIn(r, at) });
			}
		}
	}
	if (ticket !== undefined) {
		const [name, called, number] = ticket.split("|");
		const mine = all.find((p) => {
			const s = sections[p.section]!;
			return s.name === name && s.rows[p.row]!.name === called;
		});
		if (mine) {
			const row = sections[mine.section]!.rows[mine.row]!;
			const seat = Number(number) - row.from;
			if (seat >= 0 && seat < row.count && seatIn(row, seat) === at) {
				return { ...mine, seat };
			}
		}
	}
	if (all[0]) {
		return all[0];
	}
	// (One the real building doesn't have: the nearest it does.)
	const { seat, unit } = seats;
	let best = Infinity;
	let nearest: Picked = { section: 0, row: 0, seat: 0 };
	for (const [section, { rows }] of sections.entries()) {
		for (const [row, r] of rows.entries()) {
			for (const s of r.seats) {
				const off = Math.hypot(
					...[0, 1, 2].map(
						(k) => (seat[s * 4 + k]! - seat[at * 4 + k]!) * unit,
					),
				);
				if (off < best) {
					best = off;
					nearest = { section, row, seat: placeIn(r, s) };
				}
			}
		}
	}
	return nearest;
};
const placeOf = ({ seats: { seat, unit } }: House, s: number) =>
	[0, 1, 2].map((k) => Math.round(seat[s * 4 + k]! * unit * 10) / 10) as [
		number,
		number,
		number,
	];

// Which one it is, for the menu.
export const SeatName = ({
	place,
	ticket,
}: {
	place: SeatPlace | undefined;
	ticket: string | undefined;
}) => {
	const house = useHouse();
	if (!house || house === "failed") {
		return null;
	}
	const [name, row, seat] = ticketOf(house, pickedAt(house, place, ticket));
	return `${name}, row ${row}, seat ${seat}`;
};

// The part of the building in the picture (feet): the middle of it, how wide.
type View = { x: number; y: number; ft: number };
// A little room round the building; round a section, enough to see which are
// next to it. No seat is drawn wider than this (px).
const ROOM = 1.03;
const ROUND = 1.35;
const SEAT_MOST = 22;
// A tap is a seat's no further off than this (px).
const REACH = 26;
const LINE = 1.9;

const boxOf = ({ seats: { seat, unit } }: House, all: Iterable<number>) => {
	let [x0, x1, y0, y1] = [Infinity, -Infinity, Infinity, -Infinity];
	for (const s of all) {
		const x = seat[s * 4]! * unit;
		const y = seat[s * 4 + 1]! * unit;
		x0 = Math.min(x0, x);
		x1 = Math.max(x1, x);
		y0 = Math.min(y0, y);
		y1 = Math.max(y1, y);
	}
	return { x0, x1, y0, y1 };
};

const Chart = ({
	house,
	picked,
	near,
	onPick,
	onNear,
}: {
	house: House;
	picked: Picked;
	near: boolean;
	onPick: (p: Picked) => void;
	onNear: (near: boolean) => void;
}) => {
	const ref = useRef<HTMLCanvasElement | null>(null);
	const [size, setSize] = useState<{ w: number; h: number } | undefined>();
	const [over, setOver] = useState<number | undefined>();
	const { seats, sections } = house;
	const { seat, unit } = seats;

	// (The lower decks first: what is over them is seen from above.)
	const drawn = useMemo(
		() =>
			[...sections.keys()].toSorted((a, b) => sections[a]!.z - sections[b]!.z),
		[sections],
	);
	const whole = useMemo(
		() =>
			boxOf(
				house,
				Array.from({ length: seats.seats }, (_, s) => s),
			),
		[house, seats],
	);
	const aspect = (whole.x1 - whole.x0) / (whole.y1 - whole.y0);

	useLayoutEffect(() => {
		const canvas = ref.current;
		if (!canvas) {
			return;
		}
		const measure = () => {
			const w = canvas.clientWidth;
			const h = canvas.clientHeight;
			setSize((s) => (s?.w === w && s.h === h ? s : { w, h }));
		};
		measure();
		const watch = new ResizeObserver(measure);
		watch.observe(canvas);
		return () => {
			watch.disconnect();
		};
	}, []);

	const view = useMemo((): View => {
		const shape = size ? size.w / size.h : aspect;
		const box = near
			? boxOf(
					house,
					sections[picked.section]!.rows.flatMap((r) => r.seats),
				)
			: whole;
		const room = near ? ROUND : ROOM;
		const least = near && size ? size.w / SEAT_MOST : 0;
		return {
			x: (box.x0 + box.x1) / 2,
			y: (box.y0 + box.y1) / 2,
			ft: Math.max(
				(box.x1 - box.x0 + 3) * room,
				(box.y1 - box.y0 + 3) * room * shape,
				least * LINE,
			),
		};
	}, [near, house, sections, picked.section, whole, size, aspect]);

	useEffect(() => {
		const canvas = ref.current;
		const ctx = canvas?.getContext("2d");
		if (!canvas || !ctx || !size) {
			return;
		}
		const dpr = Math.min(3, window.devicePixelRatio || 1);
		canvas.width = Math.round(size.w * dpr);
		canvas.height = Math.round(size.h * dpr);
		const style = getComputedStyle(canvas);
		const css = (name: string) => style.getPropertyValue(name).trim();
		const text = css("--bs-body-color");
		const body = css("--bs-body-bg");
		const own = css("--bs-primary");
		const grey = css("--bs-secondary-color");
		const k = size.w / view.ft;
		const X = (x: number) => (x - view.x) * k + size.w / 2;
		const Y = (y: number) => (y - view.y) * k + size.h / 2;
		ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
		ctx.clearRect(0, 0, size.w, size.h);
		ctx.lineCap = "round";
		ctx.lineJoin = "round";

		// The court.
		ctx.strokeStyle = grey;
		ctx.lineWidth = 1;
		ctx.strokeRect(X(0), Y(0), COURT_W * k, COURT_H * k);
		ctx.beginPath();
		ctx.moveTo(X(COURT_W / 2), Y(0));
		ctx.lineTo(X(COURT_W / 2), Y(COURT_H));
		ctx.moveTo(X(COURT_W / 2) + 6 * k, Y(COURT_H / 2));
		ctx.arc(X(COURT_W / 2), Y(COURT_H / 2), 6 * k, 0, Math.PI * 2);
		for (const [x, way] of [
			[0, 1],
			[COURT_W, -1],
		] as const) {
			ctx.rect(X(x), Y(COURT_H / 2 - 8), way * 19 * k, 16 * k);
		}
		ctx.stroke();

		// The sections, a row a line: each covering what is under it.
		const rowsOn = (i: number, color: string, wide: number, alpha: number) => {
			ctx.strokeStyle = color;
			ctx.globalAlpha = alpha;
			ctx.lineWidth = wide * k;
			ctx.beginPath();
			for (const { seats: row } of sections[i]!.rows) {
				for (const [j, s] of row.entries()) {
					const x = X(seat[s * 4]! * unit);
					const y = Y(seat[s * 4 + 1]! * unit);
					if (j === 0) {
						ctx.moveTo(x, y);
						ctx.lineTo(x + 0.01, y);
					} else {
						ctx.lineTo(x, y);
					}
				}
			}
			for (const s of sections[i]!.spare) {
				ctx.moveTo(X(seat[s * 4]! * unit), Y(seat[s * 4 + 1]! * unit));
				ctx.lineTo(X(seat[s * 4]! * unit) + 0.01, Y(seat[s * 4 + 1]! * unit));
			}
			ctx.stroke();
			ctx.globalAlpha = 1;
		};
		for (const i of drawn) {
			const mine = i === picked.section;
			rowsOn(i, body, 3.6, 1);
			rowsOn(
				i,
				mine ? own : text,
				2.7,
				near ? (mine ? 0.12 : 0.1) : mine ? 1 : i === over ? 0.42 : 0.24,
			);
		}

		if (near) {
			// Its seats, its rows' names at the end of each. (Two of the real
			// ones can be the same one here: that is drawn once.)
			const all = sections[picked.section]!.rows;
			const mine = all[picked.row]!;
			const rows = all.filter(
				(row, i) =>
					row === mine ||
					(row.seats !== mine.seats && row.seats !== all[i - 1]?.seats),
			);
			const at = seatIn(mine, picked.seat);
			const r = Math.min(SEAT_MOST / 2, 0.78 * k);
			ctx.textAlign = "center";
			ctx.textBaseline = "middle";
			for (const row of rows) {
				for (const s of row.seats) {
					const on = row === mine && s === at;
					const x = X(seat[s * 4]! * unit);
					const y = Y(seat[s * 4 + 1]! * unit);
					ctx.beginPath();
					ctx.arc(x, y, on ? r * 1.15 : r, 0, Math.PI * 2);
					ctx.fillStyle = on ? own : text;
					ctx.globalAlpha = on ? 1 : 0.42;
					ctx.fill();
					ctx.globalAlpha = 1;
				}
				const [a, b] = row.seats;
				if (a !== undefined) {
					const dx = b === undefined ? 0 : seat[a * 4]! - seat[b * 4]!;
					const dy = b === undefined ? 0 : seat[a * 4 + 1]! - seat[b * 4 + 1]!;
					const d = Math.hypot(dx, dy) || 1;
					ctx.font = `${Math.max(9, Math.min(13, 1.7 * k))}px ${style.fontFamily}`;
					ctx.fillStyle = grey;
					ctx.fillText(
						row.name,
						X(seat[a * 4]! * unit + ((dx || (dy ? 0 : -1)) / d) * 2.1),
						Y(seat[a * 4 + 1]! * unit + (dy / d) * 2.1),
					);
				}
			}
		}
		// Their numbers, where there is room.
		ctx.textAlign = "center";
		ctx.textBaseline = "middle";
		const px = near ? 13 : Math.max(8, Math.min(13, 8 * k));
		ctx.font = `600 ${px}px ${style.fontFamily}`;
		const taken: [number, number, number][] = [];
		const label = (i: number) => {
			const { name, x, y } = sections[i]!;
			const short = name.replace(/^(Box|Courtside|Floor|Riser|Suite) /, "");
			if (short !== name && i !== picked.section) {
				return;
			}
			const w = ctx.measureText(name).width / 2 + 1;
			const at = [X(x), Y(y), w] as [number, number, number];
			if (
				at[0] - w < 0 ||
				at[0] + w > size.w ||
				taken.some(
					([a, b, c]) =>
						Math.abs(a - at[0]) < c + w && Math.abs(b - at[1]) < px,
				)
			) {
				return;
			}
			taken.push(at);
			ctx.fillStyle = !near && i === picked.section ? "#fff" : text;
			ctx.fillText(name, at[0], at[1]);
		};
		if (!near) {
			// (On its own color, if it is as wide as that.)
			const xs = sections[picked.section]!.rows.flatMap((row) =>
				row.seats.map((s) => X(seat[s * 4]! * unit)),
			);
			const { name } = sections[picked.section]!;
			if (Math.max(...xs) - Math.min(...xs) > ctx.measureText(name).width) {
				label(picked.section);
			}
		}
		// (The big ones first: a suite is where it is to anybody.)
		const big = (i: number) =>
			sections[i]!.rows.reduce((n, row) => n + row.seats.length, 0);
		for (const i of drawn.toSorted((a, b) => big(b) - big(a))) {
			if (i !== picked.section) {
				label(i);
			}
		}
	}, [view, size, sections, drawn, picked, near, over, seat, unit]);

	// What is under a tap: a seat of the section that is open - or the
	// section on top there.
	const under = (event: ReactPointerEvent<HTMLCanvasElement>) => {
		if (!size) {
			return undefined;
		}
		const box = event.currentTarget.getBoundingClientRect();
		const k = size.w / view.ft;
		const x = (event.clientX - box.left - size.w / 2) / k + view.x;
		const y = (event.clientY - box.top - size.h / 2) / k + view.y;
		const nearest = (section: number) => {
			let d = Infinity;
			let at: Picked = { section, row: 0, seat: 0 };
			for (const [row, r] of sections[section]!.rows.entries()) {
				for (const s of r.seats) {
					const off = Math.hypot(
						seat[s * 4]! * unit - x,
						seat[s * 4 + 1]! * unit - y,
					);
					if (off < d) {
						d = off;
						at = { section, row, seat: placeIn(r, s) };
					}
				}
			}
			return { at, d };
		};
		if (near) {
			const { at, d } = nearest(picked.section);
			if (d * k < REACH) {
				return at;
			}
		}
		let best: ReturnType<typeof nearest> | undefined;
		for (const i of drawn.toReversed()) {
			const one = nearest(i);
			if (one.d < 1.8) {
				return one.at;
			}
			if (!best || one.d < best.d) {
				best = one;
			}
		}
		return best && best.d * k < REACH ? best.at : undefined;
	};

	return (
		<canvas
			ref={ref}
			className="seat-chart"
			style={{ aspectRatio: aspect }}
			role="img"
			aria-label="Seating chart"
			onPointerMove={(event) => {
				if (event.pointerType === "mouse") {
					const at = under(event);
					setOver(at?.section);
					event.currentTarget.style.cursor = at ? "pointer" : "";
				}
			}}
			onPointerLeave={() => {
				setOver(undefined);
			}}
			onClick={(event) => {
				const at = under(
					event as unknown as ReactPointerEvent<HTMLCanvasElement>,
				);
				if (at) {
					onPick(at);
					onNear(true);
				}
			}}
		/>
	);
};

const numbersOf = ({ from, count }: SeatRow) =>
	Array.from({ length: count }, (_, i) => String(from + i));

const SeatPicker = ({ onHide }: { onHide: () => void }) => {
	const found = useHouse();
	const house = found === "failed" ? undefined : found;
	const [chosen, setChosen] = useState<Picked | undefined>();
	const [near, setNear] = useState(false);
	const picked = useMemo(
		() =>
			chosen ??
			(house
				? pickedAt(house, getCamera().seat, getCamera().ticket)
				: undefined),
		[chosen, house],
	);

	const pick = (
		name: string,
		options: string[],
		value: number,
		onChange: (i: number) => void,
	) => (
		<label className="flex-grow-1">
			<span className="d-block mb-1">{name}</span>
			<select
				className="form-select"
				value={value}
				onChange={(event) => {
					onChange(Number(event.target.value));
				}}
			>
				{options.map((o, i) => (
					<option key={o} value={i}>
						{o}
					</option>
				))}
			</select>
		</label>
	);
	// (The same row of another section, about the same way along it.)
	const inSection = (section: number, row: number, from: Picked): Picked => {
		const { rows } = house!.sections[section]!;
		const r = Math.min(row, rows.length - 1);
		const was = house!.sections[from.section]!.rows[from.row]!.count;
		const n = rows[r]!.count;
		return {
			section,
			row: r,
			seat: Math.min(n - 1, Math.floor(((from.seat + 0.5) / was) * n)),
		};
	};

	return (
		<Modal show onHide={onHide}>
			<Modal.Header closeButton>
				<Modal.Title>Seat</Modal.Title>
			</Modal.Header>
			<Modal.Body>
				{house && picked ? (
					<>
						<Chart
							house={house}
							picked={picked}
							near={near}
							onPick={setChosen}
							onNear={setNear}
						/>
						<div className="d-flex gap-2 mt-3">
							{pick(
								"Section",
								house.sections.map((s) => s.name),
								picked.section,
								(section) => {
									setChosen(inSection(section, picked.row, picked));
								},
							)}
							{pick(
								"Row",
								house.sections[picked.section]!.rows.map((r) => r.name),
								picked.row,
								(row) => {
									setChosen(inSection(picked.section, row, picked));
								},
							)}
							{pick(
								"Seat",
								numbersOf(house.sections[picked.section]!.rows[picked.row]!),
								picked.seat,
								(seat) => {
									setChosen({ ...picked, seat });
								},
							)}
						</div>
					</>
				) : found === "failed" ? (
					"The seats didn't load. Close this and try again."
				) : (
					"Loading..."
				)}
			</Modal.Body>
			<Modal.Footer>
				{near ? (
					<button
						type="button"
						className="btn btn-secondary me-auto"
						onClick={() => {
							setNear(false);
						}}
					>
						Whole arena
					</button>
				) : null}
				<button
					type="button"
					className="btn btn-primary"
					disabled={!house}
					onClick={() => {
						if (house && picked) {
							setCamera({
								spot: "seat",
								seat: placeOf(house, seatOf(house, picked)),
								ticket: ticketOf(house, picked).join("|"),
							});
						}
						onHide();
					}}
				>
					Watch from here
				</button>
			</Modal.Footer>
		</Modal>
	);
};

export default SeatPicker;
