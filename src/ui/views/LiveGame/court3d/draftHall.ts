import { makeCanvas, pen2d, type PicCanvas, type PicPen } from "./canvases.ts";
import { makeCourtRng } from "../courtRng.ts";
import { depthOf, project, type Camera } from "./camera.ts";
import {
	familyAt,
	groundAt,
	JET_MS,
	JETS,
	seatAt,
	seatsOf,
	STAGE,
	TABLES,
	type DraftRoom,
} from "./draftStage.ts";
import { PEOPLE, type HallPictures } from "./draftPictures.ts";
import type { Pt, Pt3 } from "./geometry.ts";
import { coarseHere } from "./here.ts";
import { drawTexturedPlane } from "./planes.ts";
import type { Lamps } from "./lamps.ts";
import type { Venue } from "./scene.ts";
import { glowOf } from "./teamDay/stageKit.ts";
import {
	paintRoomOn,
	type RoomData,
	type RoomLook,
	type RoomStyle,
} from "./teamDay/room.ts";

// THE DRAFT'S HALL (see draftStage.ts for the scene): an arena's floor given
// over to the draft as the draft's stages are built (the photos of 2019's,
// 2022's and the 2026 broadcast) - the stage under its steel arch, the board
// over it, the LED wall, the green room's tables, drapes, trusses, the
// stands round it full of people. Built in Blender and its light baked there
// (tools/team-day/draft.py), drawn on the graphics card in place of the
// building (see scene.ts Venue.room), the pictures in it painted for tonight
// (see draftPictures.ts).
//
// And what the card's pen draws in it: the people at the tables too far off
// to be there in the flesh (see draftGuests.ts), the lamps' glare into the
// camera and their beams through the haze, the smoke.

// What each of it is made of (see draft.py MATS).
export const HALL_STYLE: RoomStyle = {
	albedo: {
		carpet: "#2c2d33",
		deck: "#25262c",
		fascia: "#14151a",
		step: "#2e2f36",
		strip: "#ffffff",
		drape: "#24242a",
		wood: "#5b3a26",
		woodDark: "#2c1b12",
		steel: "#a9adb5",
		steelDark: "#4a4d54",
		archUnder: "#1d1e23",
		lightBox: "#ffffff",
		screen: "#050609",
		board: "#050609",
		dots: "#050609",
		screenFrame: "#17181c",
		stone: "#d9dbdf",
		podium: "#2a2320",
		podiumFront: "#2a2320",
		mic: "#101114",
		cloth: "#43444d",
		ball: "#000000",
		block: "#c4d3da",
		bottle: "#cfe2ec",
		bottleCap: "#f1f1ee",
		chairPad: "#2c2e36",
		chairFrame: "#33353c",
		truss: "#6b6f77",
		can: "#17181c",
		lens: "#ffffff",
		rail: "#111217",
		ribbon: "#050609",
		tier: "#1c1d24",
		crowd: "#1c1d24",
		ceiling: "#0c0c10",
		wallDark: "#15161b",
	},
	emit: {
		lightBox: ["#fff3df", 5],
		lens: ["#fff4e2", 8],
		// (Clear: a little of the room through them.)
		bottle: ["#cfe2ec", 0.12],
		block: ["#c4d3da", 0.05],
	},
	fleck: ["carpet"],
	strip: ["strip"],
	pic: ["podiumFront", "crowd"],
	// (The balls lit in their picture: see draftPictures.ts paintBall.)
	screen: ["screen", "board", "dots", "ribbon", "ball"],
	lamps: ["lightBox", "lens"],
	exposure: 0.9,
};
// The stage's light on whoever is in it (see Venue.tint).
const HALL_LIGHT = [1, 0.97, 0.93] as const;
// Its lamps, where draft.py hangs them (see lamps.ts): the front light on
// the stage, from out over the room, more of it from one side; the back
// truss's on their shoulders; over the tables, the trusses' own, and the
// stands' cool light all round.
const STAGE_AT = { to: [47, -4, 11], within: [22, 34] } as const;
const HALL_LAMPS: Lamps = {
	lamps: [
		{
			at: [12, 26, 34],
			color: [0.5, 0.465, 0.415],
			reach: 46,
			size: 2,
			aim: STAGE_AT,
		},
		{
			at: [60, 26, 40],
			color: [0.1, 0.1, 0.1],
			reach: 46,
			size: 2,
			aim: STAGE_AT,
		},
		{
			at: [47, -9.2, 38.5],
			color: [0.47, 0.46, 0.45],
			reach: 28,
			size: 1,
			aim: STAGE_AT,
		},
		{
			at: [8, 30, 45],
			to: [86, 30, 45],
			color: [0.78, 0.74, 0.67],
			reach: 39,
			size: 2,
			aim: { to: [47, 44, 6], within: [40, 52] },
		},
		{
			at: [22, -9, 14],
			to: [72, -9, 14],
			color: [0.235, 0.235, 0.24],
			reach: 16,
			size: 10,
		},
		{ at: [-10, 24, 40], color: [0.18, 0.175, 0.175], reach: 60, size: 14 },
		{ at: [104, 24, 40], color: [0.18, 0.175, 0.175], reach: 60, size: 14 },
	],
	front: [0.21, 0.2, 0.19],
	roof: [0.07, 0.068, 0.068],
	floor: [0.045, 0.045, 0.05],
};

// How big its pictures are painted, of the size draft.py has them: sharp on
// a big screen, a camera up on the stage; on a phone's small one, not half
// that - its card holding a sixth as much of them.
export const pictureScale = () => (coarseHere() ? 0.625 : 1.5);

type Ctx = PicPen;

// Smoke going up, a puff at a time, thinning as it goes.
const drawJet = (ctx: Ctx, cam: Camera, at: Pt3, since: number) => {
	const u = since / JET_MS;
	if (u <= 0 || u >= 1.6) {
		return;
	}
	const fade = u < 1 ? 1 : Math.max(0, 1 - (u - 1) / 0.6);
	const height = Math.min(1, u * 3) * 17;
	for (let i = 0; i < 9; i++) {
		const f = i / 8;
		const z = at.z + 0.5 + f * height;
		const r = 0.7 + f * 3.2 + u * 1.2;
		const p = project(cam, {
			x: at.x + Math.sin(i * 1.7 + since / 300) * 0.3 * f,
			y: at.y,
			z,
		});
		const rad = Math.max(2, r * p.k);
		// (Thinned out as the camera comes up to it, and gone once it is at
		// it: a puff the size of the picture is a white-out, not smoke.)
		const near = Math.min(1, Math.max(0, (rad / cam.viewW - 0.3) / 0.35));
		if (p.depth <= r || near >= 1) {
			continue;
		}
		const g = ctx.createRadialGradient(p.x, p.y, 0, p.x, p.y, rad);
		// (Its colors the same each time, as strong as it is laid on: a new
		// color each frame is one more kept for good - see gpu/gl.ts css.)
		g.addColorStop(0, "rgba(245, 247, 255, 1)");
		g.addColorStop(1, "rgba(245, 247, 255, 0)");
		ctx.globalAlpha = (0.5 - f * 0.32) * fade * (1 - near);
		ctx.fillStyle = g;
		ctx.beginPath();
		ctx.arc(p.x, p.y, rad, 0, Math.PI * 2);
		ctx.fill();
	}
	ctx.globalAlpha = 1;
};

// The rig: lights hung over the front of the stage and higher over its
// back, and over the board - turned out at the room. To a camera looking
// into one, a glare, and a star of light off it, as a lens makes of a light
// shone into it; from the side, a lamp.
type RigLight = { at: Pt3; aim: Pt3 };
const unit3 = (p: Pt3): Pt3 => {
	const l = Math.hypot(p.x, p.y, p.z) || 1;
	return { x: p.x / l, y: p.y / l, z: p.z / l };
};
// (Each turned a little this way or that from the next: looked into
// square by one camera, a few of them; by another, others.)
const rigRow = (
	x0: number,
	x1: number,
	n: number,
	y: number,
	z: number,
	aim: Pt3,
) =>
	Array.from(
		{ length: n },
		(_, i): RigLight => ({
			at: { x: x0 + ((x1 - x0) * i) / (n - 1), y, z },
			aim: unit3({ ...aim, x: aim.x + ((i % 3) - 1) * 0.32 }),
		}),
	);
// (Out over the front of the stage, and higher over the back of it: a row
// of lamps each in draft.py, just here.)
const RIG: RigLight[][] = [
	rigRow(STAGE.x0 - 4, STAGE.x1 + 4, 11, STAGE.y1 + 4, 47, {
		x: 0,
		y: 0.6,
		z: -0.8,
	}),
	rigRow(STAGE.x0 - 10, STAGE.x1 + 10, 9, STAGE.y0 + 2, 52, {
		x: 0,
		y: 0.75,
		z: -0.66,
	}),
];
// How long a star's arms reach at most, of the picture's diagonal.
const STAR_REACH = 0.15;
const drawRig = (ctx: Ctx, cam: Camera, row: RigLight[]) => {
	const diag = Math.hypot(cam.viewW, cam.viewH);
	const margin = diag * STAR_REACH;
	ctx.save();
	ctx.globalCompositeOperation = "lighter";
	ctx.lineCap = "round";
	for (const l of row) {
		if (depthOf(cam, l.at) < 2) {
			continue;
		}
		const p = project(cam, l.at);
		if (
			p.x < -margin ||
			p.x > cam.viewW + margin ||
			p.y < -margin ||
			p.y > cam.viewH + margin
		) {
			continue;
		}
		const to = unit3({
			x: cam.pos.x - l.at.x,
			y: cam.pos.y - l.at.y,
			z: cam.pos.z - l.at.z,
		});
		const face = Math.max(0, to.x * l.aim.x + to.y * l.aim.y + to.z * l.aim.z);
		const r = Math.max(1.3, 0.5 * p.k);
		const lit = 0.3 + 0.7 * face ** 3;
		const halo = ctx.createRadialGradient(p.x, p.y, 0, p.x, p.y, r * 4);
		halo.addColorStop(0, "rgba(255, 248, 236, 1)");
		halo.addColorStop(1, "rgba(255, 248, 236, 0)");
		ctx.globalAlpha = 0.5 * lit;
		ctx.fillStyle = halo;
		ctx.fillRect(p.x - r * 4, p.y - r * 4, r * 8, r * 8);
		ctx.globalAlpha = 0.35 + 0.6 * lit;
		ctx.fillStyle = "#ffffff";
		ctx.beginPath();
		ctx.arc(p.x, p.y, r, 0, Math.PI * 2);
		ctx.fill();
		ctx.globalAlpha = 1;
		// Its star, looked square into.
		const star = Math.max(0, (face - 0.9) / 0.1);
		if (star <= 0) {
			continue;
		}
		const reach = Math.min(margin, r * 30) * star;
		for (const [a, k] of [
			[0.66, 1],
			[-0.66, 1],
			[0, 0.45],
			[Math.PI / 2, 0.3],
		] as const) {
			const dx = Math.cos(a) * reach * k;
			const dy = Math.sin(a) * reach * k;
			const arm = ctx.createLinearGradient(
				p.x - dx,
				p.y - dy,
				p.x + dx,
				p.y + dy,
			);
			arm.addColorStop(0, "rgba(255, 250, 240, 0)");
			arm.addColorStop(0.5, "rgba(255, 250, 240, 1)");
			arm.addColorStop(1, "rgba(255, 250, 240, 0)");
			ctx.globalAlpha = 0.75 * star;
			ctx.strokeStyle = arm;
			ctx.lineWidth = Math.max(1, r * 0.45);
			ctx.beginPath();
			ctx.moveTo(p.x - dx, p.y - dy);
			ctx.lineTo(p.x + dx, p.y + dy);
			ctx.stroke();
		}
		ctx.globalAlpha = 1;
	}
	ctx.restore();
};

// THE BEAMS: a few of the front truss's lamps through the haze out over the
// room, slowly swinging - white and the team's in turn. Each a soft cone,
// painted once, stood up along the beam and turned to the camera.
const BEAM = { w: 64, h: 128, long: 40, wide: 9 };
const paintBeam = (color: string): PicCanvas => {
	const { w, h } = BEAM;
	const c = makeCanvas();
	c.width = w;
	c.height = h;
	const g = pen2d(c)!;
	for (let y = 0; y < h; y++) {
		const v = (y + 0.5) / h;
		const half = (0.06 + 0.42 * v) * w;
		const soft = g.createLinearGradient(w / 2 - half, 0, w / 2 + half, 0);
		soft.addColorStop(0, `${color}00`);
		soft.addColorStop(0.3, `${color}60`);
		soft.addColorStop(0.5, `${color}ff`);
		soft.addColorStop(0.7, `${color}60`);
		soft.addColorStop(1, `${color}00`);
		g.globalAlpha = (1 - v) ** 1.6;
		g.fillStyle = soft;
		g.fillRect(w / 2 - half, y, half * 2, 1);
	}
	return c;
};
const BEAMS = [1, 3, 5, 7, 9];
const drawBeam = (
	ctx: Ctx,
	cam: Camera,
	img: PicCanvas,
	l: RigLight,
	i: number,
	t: number,
) => {
	const aim = unit3({
		x: l.aim.x + 0.35 * Math.sin(t / 2600 + i * 1.7),
		y: 0.75 + 0.2 * Math.sin(t / 3400 + i * 2.3),
		z: -0.8,
	});
	const to = {
		x: cam.pos.x - l.at.x,
		y: cam.pos.y - l.at.y,
		z: cam.pos.z - l.at.z,
	};
	const across = {
		x: aim.y * to.z - aim.z * to.y,
		y: aim.z * to.x - aim.x * to.z,
		z: aim.x * to.y - aim.y * to.x,
	};
	const len = Math.hypot(across.x, across.y, across.z);
	const far = Math.hypot(to.x, to.y, to.z);
	// (Looked straight down one, none of its side to see.)
	const side = len / Math.max(1e-6, far);
	if (side < 0.15) {
		return;
	}
	const k = BEAM.wide / len;
	const { w, h } = BEAM;
	ctx.save();
	ctx.globalCompositeOperation = "lighter";
	drawTexturedPlane(
		ctx,
		cam,
		{
			origin: {
				x: l.at.x - (across.x * k) / 2,
				y: l.at.y - (across.y * k) / 2,
				z: l.at.z - (across.z * k) / 2,
			},
			alongX: {
				x: (across.x * k) / w,
				y: (across.y * k) / w,
				z: (across.z * k) / w,
			},
			alongY: {
				x: (aim.x * BEAM.long) / h,
				y: (aim.y * BEAM.long) / h,
				z: (aim.z * BEAM.long) / h,
			},
			w,
			h,
		},
		img,
		1,
		5,
		0.2 * Math.min(1, (side - 0.15) / 0.2),
	);
	ctx.restore();
};

// ---- the people at the far tables ----------------------------------------------

type FarGuest = {
	at: Pt;
	// The way he faces.
	x: number;
	y: number;
	who: number;
	rise: number;
};
// Those at every table nobody is at in the flesh: the same people at the
// same tables all night.
export const farGuests = (room: DraftRoom, seed: string): FarGuest[] => {
	const out: FarGuest[] = [];
	for (const table of TABLES) {
		if (
			familyAt(room, table) ||
			room.near?.some((n) => n.x === table.x && n.y === table.y)
		) {
			continue;
		}
		const rng = makeCourtRng(`draft|far|${seed}|${table.x}|${table.y}`);
		for (const a of seatsOf(table)) {
			const who = Math.floor(rng() * PEOPLE.guests.n);
			const rise = rng();
			// (Now and then an empty chair - somebody off talking to somebody.)
			if (rng() < 0.12) {
				continue;
			}
			const at = seatAt(table, a);
			out.push({ at, x: Math.cos(at.yaw), y: Math.sin(at.yaw), who, rise });
		}
	}
	return out;
};
// How near a camera one of them is still drawn (feet).
const NEAREST = 2.6;
// (In front of his chair's seat, if behind its back: see gpu/scene.ts pen
// items - each as near as one point of it.)
const IN_CHAIR = 0.45;

// (Where on the picture he is, if he is in it.)
const farAt = (cam: Camera, g: FarGuest) => {
	const depth = depthOf(cam, {
		x: g.at.x + g.x * IN_CHAIR,
		y: g.at.y + g.y * IN_CHAIR,
		z: 3,
	});
	if (depth < NEAREST) {
		return;
	}
	const p = project(cam, { x: g.at.x, y: g.at.y, z: 0 });
	const { w: cw, h: ch, pxPerFt, foot } = PEOPLE.guests;
	const w = (cw / pxPerFt) * p.k;
	const h = (ch / pxPerFt) * p.k;
	const x = p.x - w / 2;
	const y = p.y - (h * foot) / ch;
	if (x + w < 0 || x > cam.viewW || y + h < 0 || y > cam.viewH) {
		return;
	}
	return { depth, x, y, w, h };
};
const drawFar = (
	ctx: Ctx,
	cam: Camera,
	img: PicCanvas,
	g: FarGuest,
	at: { x: number; y: number; w: number; h: number },
	clapping: boolean,
	t: number,
) => {
	const { w: cw, h: ch } = PEOPLE.guests;
	const back =
		g.x * (cam.pos.x - g.at.x) + g.y * (cam.pos.y - g.at.y) < 0 ? 2 : 0;
	const clap =
		clapping && g.rise < 0.6 && Math.floor(t / 150 + g.rise * 5) % 2 === 1
			? 1
			: 0;
	ctx.drawImage(
		img,
		g.who * cw,
		(back + clap) * ch,
		cw,
		ch,
		at.x,
		at.y,
		at.w,
		at.h,
	);
};
// (Those about as far off as each other drawn as one: a draw of the card's
// each would be a hundred of them. This many feet from one lot to the next -
// less than from a man to his chair's back, or his table's edge.)
const LOT = 1.5;

// ---- all of it ------------------------------------------------------------------

export type HallDrawn = {
	// Those at the far tables (see draftPictures.ts paintGuests).
	guests?: PicCanvas;
	beams: readonly [PicCanvas, PicCanvas];
};
export const paintBeams = (
	colors: [string, string, string],
): HallDrawn["beams"] => [paintBeam("#fff6e6"), paintBeam(glowOf(colors))];

// What the pen draws in it, each as far off as it is.
export const hallItems = (
	drawn: HallDrawn,
	room: DraftRoom,
	seed: string,
): Venue["items"] => {
	const far = farGuests(room, seed);
	const beams = coarseHere() ? BEAMS.filter((_, i) => i % 2 === 0) : BEAMS;
	return (ctx, cam, t) => {
		const items: { depth: number; draw: () => void }[] = [];
		const { guests } = drawn;
		if (guests) {
			const clapping = room.clapAt(t);
			const lots = new Map<
				number,
				{ g: FarGuest; at: NonNullable<ReturnType<typeof farAt>> }[]
			>();
			for (const g of far) {
				const at = farAt(cam, g);
				if (at) {
					const lot = Math.round(at.depth / LOT);
					const had = lots.get(lot);
					if (had) {
						had.push({ g, at });
					} else {
						lots.set(lot, [{ g, at }]);
					}
				}
			}
			for (const [lot, those] of lots) {
				items.push({
					depth: lot * LOT,
					draw: () => {
						for (const { g, at } of those) {
							drawFar(ctx, cam, guests, g, at, clapping, t);
						}
					},
				});
			}
		}
		for (const row of RIG) {
			const depth = depthOf(cam, row[Math.floor(row.length / 2)]!.at);
			if (depth > 2) {
				items.push({
					depth,
					draw: () => {
						drawRig(ctx, cam, row);
					},
				});
			}
		}
		for (const [n, i] of beams.entries()) {
			const l = RIG[0]![i]!;
			const depth = depthOf(cam, l.at);
			if (depth > 2) {
				items.push({
					depth,
					draw: () => {
						drawBeam(ctx, cam, drawn.beams[n % 2]!, l, i, t);
					},
				});
			}
		}
		for (const j of JETS) {
			const depth = depthOf(cam, { ...j, z: 3 });
			if (depth > 1) {
				items.push({
					depth,
					draw: () => {
						drawJet(ctx, cam, j, t - room.jetFrom);
					},
				});
			}
		}
		return items;
	};
};

export const draftHall = (
	data: RoomData,
	colors: [string, string, string],
	// (Once painted: its screens dark till then.)
	pictures: HallPictures | undefined,
	drawn: HallDrawn,
	room: DraftRoom,
	seed: string,
): Venue => {
	const before: RoomLook = {
		colors: {},
		cove: glowOf(colors),
		...(pictures ? { pic: pictures.pic } : {}),
		...(pictures?.called ? { patchLater: true } : {}),
	};
	// (His name in: on the board and the panels.)
	const after: RoomLook = pictures?.called
		? { ...before, patch: { ...pictures.called, v: 0 } }
		: before;
	return {
		floor: () => {},
		items: hallItems(drawn, room, seed),
		ground: groundAt,
		room: (gl, cam, W, H, _floor, t) =>
			paintRoomOn(
				gl,
				cam,
				data,
				HALL_STYLE,
				t >= room.calledAt ? after : before,
				W,
				H,
			),
		tint: HALL_LIGHT,
		lamps: HALL_LAMPS,
	};
};
