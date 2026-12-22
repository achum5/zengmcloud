import {
	canvasHere,
	type PicCanvas,
	type PicPen,
	makeCanvas,
	pen2d,
} from "../canvases.ts";
import { makeCourtRng } from "../../courtRng.ts";
import { dress, faceFor, type CrewMember } from "../crew.ts";
import type { Beat } from "../draftStage.ts";
import { lightness, shade, type Look } from "../figure.ts";
import type { AnimName } from "../poses.ts";
import { FONT, paintName } from "./gymScene.ts";
import { paintScreen } from "./lockerScene.ts";
import type { PicSlot, Room, RoomLook, RoomSpot, RoomStyle } from "./room.ts";
import {
	across,
	assemble,
	byDark,
	hex,
	logoSquare,
	loopBeats,
	muted,
	type Placed,
	type Staged,
	type Take,
	vividOf,
} from "./stageKit.ts";
import type { Pool, PoolRoom } from "./water.ts";

// THE TEAM'S TRAINING ROOM ON A DAY OFF (see training.py for the room,
// TeamDayStage.tsx for the page), as the training facility films have it
// (the project's YTDown "A Day Inside An NBA Training Facility", its
// training room; "Inside The #1 Practice Facility In The NBA", its tubs):
// whoever is hurt in for treatment first, a few of the rest in to get loose
// - sat up on the tables, a trainer stood at the side of one of them and
// another at the next, a man in a cold tub, one back in a recliner,
// one stretching on the mat; a trainer at the counter. The cameras over the
// room from its corner, in close on a table, down the tables to the window
// and the practice court through it, the tubs, the recliners, the mat.

// THE ROOM'S OWN (see training.py MATS).
export const TRAINING_STYLE: RoomStyle = {
	albedo: {
		floor: "#45474c",
		floorStrip: "#7c7f85",
		wall: "#b4b6b6",
		accent: "#33363c",
		base: "#3a3c40",
		ceiling: "#e2e1dd",
		grid: "#c9cacc",
		lightStrip: "#ffffff",
		mullion: "#c4c7cb",
		sill: "#3a3c40",
		wood: "#b27a45",
		woodPale: "#bd8a55",
		woodIn: "#4a321e",
		counter: "#36383c",
		pad: "#232428",
		padLogo: "#232428",
		piping: "#16171a",
		mural: "#33363c",
		padGray: "#4a4d52",
		hole: "#0b0b0c",
		frame: "#1c1d20",
		handle: "#1a1b1e",
		chrome: "#d3d5d8",
		steel: "#8e9399",
		water: "#4d7482",
		door: "#74391f",
		doorFrame: "#6c6f74",
		exitSign: "#000000",
		clock: "#0c0c0e",
		digits: "#000000",
		aed: "#f2f2ee",
		tv: "#08090b",
		mat: "#1b2433",
		roller: "#17181b",
		towel: "#f1f0ec",
		rack: "#9a9da2",
		device: "#d8d9db",
		unit: "#e9eaeb",
		unitDark: "#3b3e43",
		unitAccent: "#d8641e",
		deviceScreen: "#000000",
		sleeve: "#2c4f86",
		bin: "#2a2b2e",
		fridgeIn: "#e9ecee",
		fridgeGlow: "#ffffff",
		bottle: "#e8701e",
		bottleB: "#2a9fd8",
		tape: "#f2f0e8",
		tapeB: "#1c1d20",
		tapeC: "#c98f63",
		ball: "#2c5c9a",
		ballB: "#8f959c",
		cooler: "#e4571c",
		coolerLid: "#f1f1ee",
		cup: "#f4f4f0",
		bag: "#1b1d22",
		strap: "#2f3239",
		zip: "#9a9da2",
		shoe: "#e9e9e6",
		shoeB: "#1d1e22",
		soleWhite: "#f3f3f0",
		soleDark: "#121316",
		paper: "#f3f2ee",
		court: "#c4955c",
		courtLine: "#f2f1ec",
		courtPaint: "#7a1f2b",
		gymWall: "#e6e6e3",
		gymPad: "#1f2a52",
		stanchion: "#2a2e35",
		glassBoard: "#e4eaee",
		rim: "#d4581a",
		net: "#f4f4f2",
		scoreboard: "#111214",
		scoreGlow: "#000000",
	},
	emit: {
		lightStrip: ["#f6f8ff", 4],
		exitSign: ["#ff3b2f", 2.2],
		digits: ["#ff2a1a", 2],
		deviceScreen: ["#59c2d8", 1.3],
		fridgeGlow: ["#f4f8ff", 2.2],
		fridgeIn: ["#eef4f8", 0.6],
		scoreGlow: ["#ffb43a", 1.6],
	},
	lamps: ["lightStrip"],
	screen: ["tv"],
	pic: ["mural"],
	logo: ["padLogo"],
	// (Its tables' stuffed pads: vinyl, wiped down all day.)
	surface: { pad: "vinyl" },

	inside: ([x0, x1, y0, y1, h]) => [x0!, x1!, y0!, y1!, 0, h!],
	exposure: -0.5,
};

// Its spots (see training.py SPOT_KINDS).
const SPOT_KINDS = [
	"table",
	"recliner",
	"tub",
	"mat",
	"trainer",
	"door",
	"counter",
	"cart",
	"stool",
] as const;
const spotsOf = (room: Room) => {
	const of = (kind: (typeof SPOT_KINDS)[number]) =>
		room.spots.filter((s) => SPOT_KINDS[s.kind] === kind);
	return {
		tables: of("table"),
		recliners: of("recliner"),
		tubs: of("tub"),
		mat: of("mat")[0],
		trainers: of("trainer"),
		counters: of("counter"),
		cart: of("cart")[0],
		stools: of("stool"),
	};
};
export type TrainingTeam = {
	region?: string;
	name?: string;
	abbrev?: string;
	colors?: [string, string, string];
};
export type TrainingPlayer = { pid: number; hurt?: boolean };

// On the wall over the taping bench: its name, what the room is under it.
const WALL_INK = "#f1f1ed";
const paintWall = (g: PicPen, s: PicSlot, team: TrainingTeam) => {
	paintName(g, { ...s, h: s.h * 0.66 }, team, undefined, undefined, WALL_INK);
	g.font = `600 ${Math.round(s.h * 0.2)}px ${FONT}`;
	g.textAlign = "center";
	g.textBaseline = "middle";
	g.fillStyle = "rgba(241, 241, 237, 0.72)";
	g.fillText("S P O R T S   M E D I C I N E", s.x + s.w / 2, s.y + s.h * 0.82);
};

// The team's colors on its pads and the wall behind its taping bench, on
// the mat, and on the practice court through the
// window - the paint of its key, its pads; its logo up on the TV.
export const trainingLook = ({
	room,
	team,
	logo,
}: {
	room: Room;
	team: TrainingTeam;
	logo: PicCanvas | undefined;
}): RoomLook => {
	const dark = byDark(team.colors);
	let pad = dark[0]!;
	if (lightness(pad) < 0.05) {
		pad = "#191a1e";
	} else if (lightness(pad) > 0.4) {
		pad = "#23262d";
	} else {
		pad = hex(shade(muted(pad, 0.12), -0.12));
	}
	const vivid = vividOf(team.colors);
	const paint = lightness(vivid) > 0.7 ? pad : hex(muted(vivid, 0.15));
	const wall = hex(shade(pad, -0.12));
	const look: RoomLook = {
		colors: {
			mat: hex(shade(pad, -0.08)),
			courtPaint: paint,
			gymPad: pad,
			pad,
			padLogo: pad,
			accent: wall,
			mural: wall,
		},
		cove: "#000000",
	};
	const square = logoSquare(logo, 256, 0.96);
	if (square) {
		look.logo = square;
	}
	if (!canvasHere()) {
		return look;
	}
	const pic = makeCanvas();
	[pic.width, pic.height] = room.atlas;
	const g = pen2d(pic);
	if (!g) {
		return look;
	}
	for (const s of room.slots) {
		if (s.kind === "screen") {
			paintScreen(g, s, logo, dark[0]!);
		} else if (s.kind === "mural") {
			paintWall(g, s, team);
		}
	}
	look.pic = pic;
	return look;
};

// THE TRAINERS: in a dark polo and khakis - not the players' team colors,
// so they read as staff.
const TRAINER_PID = -71;
const POLO = "#25282e";
const KHAKI = "#8b7f68";
const trainers = (team: TrainingTeam, n: number): CrewMember[] => {
	const key = `${team.region ?? ""}|${team.name ?? team.abbrev ?? ""}`;
	return Array.from({ length: n }, (_, k) => {
		const r = makeCourtRng(`trainer|${key}|${k}`);
		const female = r() < 0.3;
		return {
			pid: TRAINER_PID - k,
			role: "staff",
			team: 1,
			hgt: female ? 63 + r() * 6 : 68 + r() * 7,
			weight: female ? 125 + r() * 35 : 165 + r() * 45,
			face: faceFor(`trainer|${key}|${k}`, female),
			dress: dress(
				POLO,
				KHAKI,
				{ sleeves: "short", plain: true, trousers: true },
				"#141416",
			),
		};
	});
};

// Sat up on a table, in a tub, a recliner, on a stool: his hips this high
// over what he sits on.
const HIPS_OVER = 0.25;
// THE TUBS (as training.py has them: TUB_W, TUB_L less its walls; its
// middle so far back from its spot): the water in one, how high it stands
// (the room's floor up), where his hips are in it - low enough that it
// comes up his chest - and what shows in it (the room's ceiling, its lamps,
// its walls: see training.py LIGHTS).
const TUB = { w: 2.72, l: 5.32, back: 0.6, water: 2.72, hips: 0.2 };
export const TUB_ROOM: PoolRoom = {
	walls: [-21, 21, -14, 14],
	roof: 9.49,
	lamps: { x: -15, y: -8, dx: 8, dy: 8, nx: 5, ny: 3, hx: 0.9, hy: 1.9 },
	deep: "#24505f",
	ceiling: "#c9cbcc",
	wall: "#7d8085",
	lamp: ["#f4f7ff", 4],
};
const dirOf = (s: { angle: number }) => ({
	x: Math.cos(s.angle),
	y: Math.sin(s.angle),
});
const ahead = (s: RoomSpot, d: number) => ({
	x: s.x + dirOf(s).x * d,
	y: s.y + dirOf(s).y * d,
});

// Sat up on a table: a word with whoever is by, on his phone, listening.
const ON_TABLE: [AnimName, number][][] = [
	[
		["sitTalk", 7000],
		["sitListen", 12_000],
		["sitLaugh", 2500],
		["sitListen", 9000],
	],
	[
		["planePhone", 20_000],
		["sitListen", 6000],
		["planePhone", 12_000],
	],
	[
		["sitListen", 14_000],
		["sitTalk", 5000],
		["sitSmile", 3500],
		["sitListen", 10_000],
	],
];
// In the cold: his head back, his hands on it; lying back in it.
const IN_TUB: [AnimName, number][] = [
	["sitLeanBack", 12_000],
	["planeRest", 14_000],
	["sitTalk", 4000],
	["planeRest", 10_000],
];
const IN_RECLINER: [AnimName, number][][] = [
	[
		["planeRest", 20_000],
		["planePhone", 16_000],
		["planeRest", 10_000],
	],
	[
		["planeSleep", 30_000],
		["planeRest", 8000],
	],
];
const ON_MAT: [AnimName, number][] = [
	["stretch", 6000],
	["shakeOut", 3000],
	["hips", 5000],
	["stretch", 6000],
	["talk", 4000],
];

// A trainer stood at the side of a man sat up on a table: this far out from
// the middle of it (its half width is 1.15 ft).
const KNEE_SIDE = 2;

// On the mat, facing out into the room (toward the tables, the window).
const MAT_YAW = -0.15;

// The room's measures (as training.py's ANCHORS): its walls, its ceiling,
// the window's sill, head and ends, the tables' top.
const roomOf = (a: number[]) => ({
	x0: a[0]!,
	x1: a[1]!,
	y0: a[2]!,
	y1: a[3]!,
	h: a[4]!,
	sill: a[5]!,
	head: a[6]!,
	w0: a[7]!,
	w1: a[8]!,
	top: a[9]!,
});

// How many of them are in: whoever is hurt, and this many more at the
// least and most.
const IN = [4, 7] as const;

export const stageTraining = ({
	room,
	players,
	team,
	seed,
}: {
	room: Room;
	players: TrainingPlayer[];
	team: TrainingTeam;
	seed: string;
}): Staged => {
	const rng = makeCourtRng(`training|${seed}`);
	const sp = spotsOf(room);
	const R = roomOf(room.anchors);
	const placed: Placed[] = [];
	const at = (
		pid: number,
		beats: Beat[],
		anim: AnimName,
		hips?: number,
		high?: true,
	) => {
		placed.push({
			pid,
			beats,
			anim,
			...(hips === undefined ? {} : { hips }),
			...(high ? { high } : {}),
		});
	};
	const shuffled = <T>(xs: T[]) =>
		xs
			.map((x) => ({ x, r: rng() }))
			.toSorted((a, b) => a.r - b.r)
			.map(({ x }) => x);

	// WHO IS IN: whoever is hurt, then a few of the rest.
	const hurt = players.filter((p) => p.hurt);
	const rest = shuffled(players.filter((p) => !p.hurt));
	const n = IN[0] + Math.floor(rng() * (IN[1] - IN[0] + 1));
	const men = [...hurt, ...rest.slice(0, n)].slice(0, 10);

	// WHERE: the tables first (the hurt on them), then the tub, a recliner,
	// the mat, the rest by turns.
	type Kind = "table" | "tub" | "recliner" | "mat" | "floor";
	const tables = shuffled(sp.tables);
	const recliners = shuffled(sp.recliners);
	const tubs = shuffled(sp.tubs);
	const order: { s: RoomSpot; kind: Kind }[] = [];
	const take = (s: RoomSpot | undefined, kind: Kind) => {
		if (s) {
			order.push({ s, kind });
		}
	};
	take(tables[0], "table");
	take(tables[1], "table");
	take(tubs[0], "tub");
	take(recliners[0], "recliner");
	take(sp.mat, "mat");
	take(tables[2], "table");
	take(recliners[1], "recliner");
	take(tables[3], "table");
	take(sp.mat, "floor");
	take(tubs[1], "tub");
	const used = new Map<Kind, RoomSpot[]>();
	const bare: number[] = [];
	const inTub = new Map<RoomSpot, { x: number; y: number }>();
	men.forEach((p, k) => {
		const place = order[k];
		if (!place) {
			return;
		}
		const { s, kind } = place;
		used.set(kind, [...(used.get(kind) ?? []), s]);
		if (kind === "table") {
			at(
				p.pid,
				loopBeats(s, s.angle, ON_TABLE[k % ON_TABLE.length]!),
				"sitListen",
				s.z + HIPS_OVER,
				true,
			);
		} else if (kind === "tub") {
			// (Back from its spot: his feet well in from its end. His shirt
			// off, the water to his chest.)
			at(
				p.pid,
				loopBeats(ahead(s, -1), s.angle, IN_TUB),
				"planeRest",
				s.z + TUB.hips,
			);
			bare.push(p.pid);
			inTub.set(s, ahead(s, -1));
		} else if (kind === "recliner") {
			const steps = IN_RECLINER[k % IN_RECLINER.length]!;
			at(
				p.pid,
				loopBeats(ahead(s, 0.2), s.angle, steps),
				steps[0]![0],
				s.z + HIPS_OVER,
			);
		} else if (kind === "mat") {
			// (Turned out to the room.)
			at(p.pid, loopBeats(ahead(s, -0.6), MAT_YAW, ON_MAT), "stretch");
		} else {
			// (Sat down on the mat beside him, legs out, leaning back on his
			// hands - off to his side, never in front of him, his head at the
			// stood man's waist where the cameras see the two of them.)
			at(
				p.pid,
				loopBeats({ x: s.x + 0.6, y: s.y + 1.4 }, MAT_YAW + 0.3, [
					["sitFloor", 20_000],
				]),
				"sitFloor",
			);
		}
	});

	// THE TRAINERS: one stood at the side of the first man on a table, by
	// his knee and turned to him; one at the side of the next, on his stool
	// or stood; one at the counter, or by the boots if a man is in a
	// recliner. (Never down on a knee in front of a man sat up on a table,
	// his face in the man's lap - Alex 2026-12-05: "it looks sexual".)
	const onTables = used.get("table") ?? [];
	const cast = trainers(team, 3);
	const t0 = onTables[0];
	if (t0) {
		const d = dirOf(t0);
		// (Out past the table's side, level with his knee; turned to it.)
		const spot = {
			x: t0.x + d.x * 0.7 + d.y * KNEE_SIDE,
			y: t0.y + d.y * 0.7 - d.x * KNEE_SIDE,
		};
		const knee = ahead(t0, 1.1);
		at(
			TRAINER_PID,
			loopBeats(spot, Math.atan2(knee.y - spot.y, knee.x - spot.x), [
				["talk", 7000],
				["hips", 12_000],
				["talk", 5000],
				["crossed", 14_000],
			]),
			"hips",
		);
	}
	const t1 = onTables[1];
	if (t1) {
		// (Its stool: the nearest to its table, at its side.)
		const stool = sp.stools.toSorted(
			(a, b) =>
				Math.hypot(a.x - t1.x, a.y - t1.y) - Math.hypot(b.x - t1.x, b.y - t1.y),
		)[0];
		if (stool && rng() < 0.5) {
			at(
				TRAINER_PID - 1,
				loopBeats(stool, stool.angle + 0.5, [
					["sitTalk", 8000],
					["sitListen", 14_000],
					["sitTalk", 5000],
				]),
				"sitListen",
				stool.z + HIPS_OVER,
				true,
			);
		} else {
			const side = sp.trainers.toSorted(
				(a, b) =>
					Math.hypot(a.x - t1.x, a.y - t1.y) -
					Math.hypot(b.x - t1.x, b.y - t1.y),
			)[0];
			if (side) {
				at(
					TRAINER_PID - 1,
					loopBeats(side, side.angle + 0.35, [
						["talk", 6000],
						["crossed", 12_000],
						["talk", 4000],
						["hips", 8000],
					]),
					"crossed",
				);
			}
		}
	}
	const third =
		(used.get("recliner")?.length ?? 0) > 0 && sp.cart
			? sp.cart
			: sp.counters[Math.floor(rng() * sp.counters.length)];
	if (third) {
		// (Half turned from it, toward the room. At the cart, a step back
		// from it: out from between the recliners, clear of the men in them.)
		const cart = third === sp.cart;
		at(
			TRAINER_PID - 2,
			loopBeats(
				cart ? ahead(third, -0.8) : third,
				third.angle + (cart ? 0.9 : 1.1),
				[
					["standPhone", 14_000],
					["talk", 5000],
					["crossed", 10_000],
				],
			),
			"standPhone",
		);
	}
	const staff = cast.filter((c) => placed.some((s) => s.pid === c.pid));

	// THE CAMERAS, round the loop: each shot from the first of its places
	// nobody is in the way of.
	const shots: Take[] = [];
	const add = (ms: number, cam: Take["cam"]) => {
		shots.push({ ms, cam });
	};
	const midX = (R.w0 + R.w1) / 2;
	// Over the room from a near corner: the tables, the window, the court.
	add(12_000, [
		across(
			{ x: R.x0 + 2.5, y: R.y1 - 1.5, z: 7.8 },
			{ x: R.x0 + 4.5, y: R.y1 - 1.6, z: 7.6 },
			{ x: midX + 3, y: R.y0 + 8, z: 3 },
			34,
			30,
		),
		across(
			{ x: R.x1 - 2.5, y: R.y1 - 1.2, z: 7.8 },
			{ x: R.x1 - 4.5, y: R.y1 - 1.3, z: 7.6 },
			{ x: midX - 4, y: R.y0 + 8, z: 3 },
			34,
			30,
		),
	]);
	// In close on the first man on a table, the trainer at his side.
	if (t0) {
		add(
			11_000,
			[
				[6.5, 7.5, 5, 6.5],
				[-6.5, 7.5, -5, 6.5],
				[1.5, 8.5, 0.5, 7.5],
			].map(([x0, y0, x1, y1]) =>
				across(
					{ x: t0.x + x0!, y: t0.y + y0!, z: 5.6 },
					{ x: t0.x + x1!, y: t0.y + y1!, z: 5.2 },
					{ x: t0.x, y: t0.y + 1, z: 4.3 },
					11,
					9,
				),
			),
		);
	}
	// The tubs, from out in the room.
	const tub = used.get("tub")?.[0];
	if (tub) {
		add(
			10_000,
			across(
				{ x: tub.x + 9, y: tub.y + 10, z: 6.2 },
				{ x: tub.x + 8, y: tub.y + 8.5, z: 6 },
				{ x: tub.x, y: tub.y - 0.5, z: 3.4 },
				13,
				11,
			),
		);
	}
	// Down the tables to the window, the practice court through it.
	add(
		12_000,
		[-3.5, 3.5, 0].map((dx) =>
			across(
				{ x: midX + dx - 1, y: R.y1 - 1.2, z: 6.4 },
				{ x: midX + dx + 1, y: R.y1 - 2.5, z: 6 },
				{ x: midX + dx * 0.3, y: R.y0 - 10, z: 4.4 },
				36,
				32,
			),
		),
	);
	// The recliners, the boots' cart between them.
	const rec = used.get("recliner")?.[0];
	if (rec) {
		add(
			10_000,
			across(
				{ x: rec.x - 10, y: rec.y + 1.5, z: 5.6 },
				{ x: rec.x - 8.5, y: rec.y + 0.5, z: 5.3 },
				{ x: rec.x, y: rec.y, z: 3 },
				12,
				10,
			),
		);
	}
	// The mat, from out in the room by the near wall.
	const mat = used.get("mat")?.[0];
	if (mat) {
		add(
			10_000,
			[
				[9.5, 2.2],
				[10, 0.5],
			].map(([dx, dy]) =>
				across(
					{ x: mat.x + dx!, y: mat.y + dy!, z: 5.6 },
					{ x: mat.x + dx! - 0.8, y: mat.y + dy! - 0.8, z: 5.3 },
					{ x: mat.x + 0.8, y: mat.y, z: 2.8 },
					13,
					11,
				),
			),
		);
	}
	// The water in the tubs, whether a man is in one or not.
	const water = sp.tubs.map((s): Pool => {
		const c = ahead(s, -TUB.back);
		const man = inTub.get(s);
		return {
			x: c.x,
			y: c.y,
			yaw: s.angle,
			w: TUB.w,
			l: TUB.l,
			z: TUB.water,
			...(man ? { man } : {}),
		};
	});
	return {
		...assemble({ placed, cast: staff, shots, walls: room }),
		bare,
		water,
	};
};

// A man in a cold tub: his shirt off, whatever he came in wearing on his
// arms and legs off too; his shorts on.
export const tubDress = (look: Look): Look => {
	const next: Look = { ...look, outfit: { bare: true }, lastName: "" };
	delete next.kitArt;
	delete next.crest;
	if (next.gear) {
		const {
			sleeve: _s,
			tights: _t,
			wrist: _w,
			elbow: _e,
			knee: _k,
			calf: _c,
			tee: _tee,
			...gear
		} = next.gear;
		next.gear = gear;
	}
	return next;
};

// (Its room's measures, for the tests.)
export const trainingRoom = (room: Room) => roomOf(room.anchors);
