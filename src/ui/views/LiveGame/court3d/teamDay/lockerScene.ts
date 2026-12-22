import {
	canvasHere,
	type PicCanvas,
	type PicPen,
	makeCanvas,
	pen2d,
} from "../canvases.ts";
import { cutPaint } from "../cut.ts";
import type { TeamDayMood } from "../../../../../common/teamDay.ts";
import type { Race } from "../../../../../common/types.ts";
import { makeCourtRng } from "../../courtRng.ts";
import { dress as crewDress } from "../crew.ts";
import type { Beat } from "../draftStage.ts";
import { type Kit, kitsFor, lightness, shade, type Look } from "../figure.ts";
import { HUG_APART, HUG_SIDE, type AnimName } from "../poses.ts";
import { pressFitOf, pressLook } from "../pressDress.ts";
import type { PicSlot, Room, RoomLook, RoomSpot, RoomStyle } from "./room.ts";
import {
	across,
	assemble,
	byDark,
	coachesOf,
	DAY_LOOP,
	glowOf,
	hex,
	leatherOf,
	logoSquare,
	loopBeats,
	muted,
	type Placed,
	type Shot,
	type Take,
	type Staged,
	vividOf,
} from "./stageKit.ts";
import { paintJersey } from "./stallJersey.ts";

// THE TEAM IN ITS LOCKER ROOM BEFORE A GAME (see locker.py for the room,
// TeamDayStage.tsx for the page): each man's jersey on its hanger in his
// stall, his name and number on the plate over it; a few of them in their
// chairs out in front - on their phones, talking, listening - one or two
// stood at their stalls, one coming in; the head coach at the whiteboard by
// the doors, an assistant by him. The cameras from the doors, down the
// stalls, in on a man in his chair, at the coach. The same team on the same
// day is the same every time it is looked at. AFTER THE GAME (the road-trip
// vlog's postgame room): the whole team back in it, most still in the
// uniform they played in, white towels round their necks, on their phones,
// talking it over after a win, quiet after a loss; the coaches gone to talk
// to the press; street clothes on the hangers. How they are by how it went
// (Alex 2026-12-02, see common/teamDay.ts moodOf): calm after a loss, happy
// after a win, a little happier after a playoff win - and after the one that
// took a series, up out of their chairs celebrating, hugging, the coaches in
// with them.

// THE ROOM'S OWN (see locker.py MATS): what each of it is made of, what
// gives off light of its own; the carpet, the cushions, the chairs the
// team's (see lockerLook).
export const LOCKER_STYLE: RoomStyle = {
	albedo: {
		carpet: "#1b2433",
		rug: "#1b2433",
		wall: "#d8d4cc",
		wood: "#9a6a3c",
		woodDark: "#5b3a20",
		cushion: "#1b2433",
		plinth: "#121315",
		metal: "#a3a6ab",
		jersey: "#c8c8c8",
		plate: "#111214",
		band: "#111214",
		soffit: "#ecebe7",
		plenum: "#141416",
		slat: "#8a5c32",
		lightStrip: "#ffffff",
		downlight: "#ffffff",
		cove: "#ffffff",
		chair: "#16171a",
		chairFrame: "#2a2b2e",
		chairLogo: "#16171a",
		shoe: "#ecebe8",
		shoeDark: "#1a1b1e",
		sole: "#d9d6cf",
		towel: "#f1f0ec",
		box: "#d4692a",
		door: "#3b2a1c",
		exitSign: "#000000",
		board: "#f6f6f3",
		screen: "#08090b",
		tvFrame: "#0d0e10",
		fridgeGlow: "#ffffff",
		bottle: "#e8701e",
		bottleB: "#2a9fd8",
		bottleC: "#e3c626",
		bottleD: "#c9302a",
		water: "#cfe2ec",
		wallLogo: "#5b3a20",
		tub: "#9ea3a8",
		ice: "#e9f1f6",
		tile: "#bfc2c4",
		panel: "#f1f1ee",
		laminate: "#6d7177",
		hanger: "#1b1c1f",
		chrome: "#c9ccd0",
		soleWhite: "#efeeea",
		soleDark: "#121316",
		shoeAccent: "#2c4f8c",
		clothA: "#6f737a",
		clothB: "#1c1e23",
		clothC: "#1b2433",
		bag: "#1c1e23",
		strap: "#34373d",
		zip: "#9a9da2",
	},
	emit: {
		lightStrip: ["#fff3e2", 4],
		downlight: ["#fff0da", 4],
		exitSign: ["#ff3b2f", 2.2],
		fridgeGlow: ["#f4f8ff", 1.1],
	},
	logo: ["rug", "chairLogo", "wallLogo"],
	fleck: ["carpet"],
	strip: ["cove"],
	pic: ["jersey", "plate", "board"],
	screen: ["screen"],
	exposure: 0.35,
};

// THE VISITORS' ROOM, in somebody else's building (locker.py ROOM=visitors):
// nothing in it the team's but what it brought - gray carpet, laminate
// stalls, a paper plate on each, stacking chairs.
export const VISITORS_STYLE: RoomStyle = {
	albedo: {
		...LOCKER_STYLE.albedo,
		carpet: "#4f5257",
		wall: "#dddad2",
		wood: "#b48a56",
		laminate: "#3f4449",
		chair: "#1c1d21",
		chairFrame: "#101113",
		plate: "#f3f2ee",
		door: "#4a3626",
	},
	emit: {
		lightStrip: ["#f4f8ff", 4],
		exitSign: ["#ff3b2f", 2.2],
	},
	fleck: ["carpet"],
	pic: ["jersey", "plate", "board"],
	screen: ["screen"],
	exposure: -0.35,
};

// THE OLD ROOM, home or away (locker.py ROOM=old, from the 1960s and 70s
// photos): small square tile, cream plaster, dark-stained wood, milk-glass
// globes; the team's only in its pennant over the chalkboard, at home.
export const OLD_LOCKER_STYLE: RoomStyle = {
	albedo: {
		floor: "#6a665e",
		tileWall: "#cfc8b4",
		tileCap: "#2e4a3a",
		plaster: "#e2d9c3",
		ceiling: "#e9e4d6",
		wood: "#5f3b20",
		woodDark: "#3f2816",
		plate: "#5f3b20",
		jersey: "#c8c8c8",
		hanger: "#9a9da2",
		metal: "#a3a6ab",
		brass: "#a8864a",
		coatA: "#5a4632",
		coatB: "#3b3d42",
		coatC: "#2a3346",
		coatD: "#8e7f66",
		hat: "#4a4038",
		hatBand: "#1c1a19",
		towel: "#f1f0ec",
		leather: "#4a2e1c",
		shoeDark: "#19191b",
		canvas: "#cfc6ad",
		ball: "#8a4a26",
		seam: "#1d1a18",
		board: "#27302b",
		chalk: "#efede4",
		eraser: "#3a3633",
		door: "#5b3a20",
		frosted: "#b9c1c4",
		trim: "#2e4a3a",
		pad: "#4b2a1e",
		radiator: "#b9bab5",
		pipe: "#dcd7c9",
		globe: "#f4f1ea",
		glass: "#a9cbd6",
		water: "#cfe2ec",
		cooler: "#dedcd4",
		cup: "#f3f2ee",
		clockFace: "#f4f2ea",
		plinth: "#151517",
		pennant: "#1b2433",
		pennantLogo: "#1b2433",
		trunk: "#33465a",
		tape: "#efe9d6",
		drain: "#1c1d1f",
	},
	emit: {
		globe: ["#fff0d6", 3],
	},
	logo: ["pennantLogo"],
	pic: ["jersey", "plate", "board"],
	tile: {
		tileWall: [0.36, "#ebe8df"],
		floor: [0.75, "#5d5a53"],
	},
	exposure: -0.8,
};

// Its spots (see locker.py SPOT_KINDS): the chairs, in the stalls' order
// (chair i is stall i's - its plate and its jersey slot i), the stalls, the
// board, the doors, the TV, the middle of the room, where a man stands to
// take a drink (at the fridges; away, the table of them).
const SPOT_KINDS = [
	"chair",
	"stall",
	"board",
	"door",
	"tv",
	"middle",
	"drinks",
] as const;
type SpotKind = (typeof SPOT_KINDS)[number];
const spotsOf = (room: Room) => {
	const of = (k: SpotKind) =>
		room.spots.filter((s) => SPOT_KINDS[s.kind] === k);
	const chairs = of("chair");
	const stalls = of("stall");
	return {
		chairs,
		stalls,
		// (The stalls a man can have: each with its chair.)
		n: Math.min(chairs.length, stalls.length),
		board: of("board")[0],
		door: of("door")[0],
		tv: of("tv")[0],
		drinks: of("drinks")[0],
		middle: of("middle")[0] ?? { x: 0, y: 0, z: 0, angle: 0, kind: 5 },
	};
};

export type LockerPlayer = {
	pid: number;
	name: string;
	jerseyNumber: string;
	age: number;
	ovr: number;
	hurt?: boolean;
	race?: Race;
};
export type LockerTeam = {
	region?: string;
	name?: string;
	abbrev?: string;
	colors?: [string, string, string];
	jersey?: string;
};

// Who has which stall: by his number, the lowest first (no number, last).
export const stallsOf = (players: LockerPlayer[], n: number) =>
	players
		.toSorted((a, b) => {
			const na = Number.parseInt(a.jerseyNumber, 10);
			const nb = Number.parseInt(b.jerseyNumber, 10);
			return (
				(Number.isNaN(na) ? 1000 : na) - (Number.isNaN(nb) ? 1000 : nb) ||
				a.pid - b.pid
			);
		})
		.slice(0, n);

const lastName = (name: string) => {
	const i = name.indexOf(" ");
	return i < 0 ? name : name.slice(i + 1);
};

// THE PICTURES IN IT, on the room's atlas: each stall's jersey (its back, his
// name and number - a gray practice shirt in a stall nobody has), each
// plate (his number and name), the whiteboard (a play drawn up), the TV
// (the logo).
const FONT = `"Arial Narrow", "Roboto Condensed", sans-serif`;
const fitFont = (
	g: PicPen,
	text: string,
	weight: number,
	size: number,
	most: number,
) => {
	g.font = `${weight} ${size}px ${FONT}`;
	const w = g.measureText(text).width;
	if (w > most) {
		g.font = `${weight} ${Math.max(6, Math.floor((size * most) / w))}px ${FONT}`;
	}
};

const paintPlate = (
	g: PicPen,
	s: PicSlot,
	p: LockerPlayer | undefined,
	ground: string,
	accent: string,
	ink: string,
) => {
	g.fillStyle = ground;
	g.fillRect(s.x, s.y, s.w, s.h);
	if (!p) {
		return;
	}
	const mid = s.y + s.h / 2;
	g.textBaseline = "middle";
	const num = p.jerseyNumber;
	let x = s.x + s.w * 0.08;
	if (num) {
		g.textAlign = "left";
		g.fillStyle = accent;
		fitFont(g, num, 800, Math.round(s.h * 0.62), s.w * 0.2);
		g.fillText(num, x, mid + 1);
		x += g.measureText(num).width + s.w * 0.05;
	}
	g.textAlign = "left";
	g.fillStyle = ink;
	const name = lastName(p.name).toUpperCase();
	fitFont(g, name, 700, Math.round(s.h * 0.5), s.x + s.w * 0.94 - x);
	g.fillText(name, x, mid + 1);
};

// IN THE OLD ROOM, the board across the top of the stall its ground: at
// home, his number on a small enamel plate screwed to it; on the road, his
// name in marker on a strip of tape.
const paintOldPlate = (
	g: PicPen,
	s: PicSlot,
	p: LockerPlayer | undefined,
	home: boolean,
) => {
	g.clearRect(s.x, s.y, s.w, s.h);
	if (!p) {
		return;
	}
	const cx = s.x + s.w / 2;
	const cy = s.y + s.h / 2;
	g.save();
	g.textAlign = "center";
	g.textBaseline = "middle";
	if (home) {
		if (!p.jerseyNumber) {
			g.restore();
			return;
		}
		const w = s.w * 0.46;
		const h = s.h * 0.74;
		g.fillStyle = "#1c1d1f";
		g.beginPath();
		g.roundRect(cx - w / 2 - 1.5, cy - h / 2 - 1.5, w + 3, h + 3, 6);
		g.fill();
		g.fillStyle = "#efede4";
		g.beginPath();
		g.roundRect(cx - w / 2, cy - h / 2, w, h, 5);
		g.fill();
		g.fillStyle = "#8f8c84";
		for (const x of [cx - w / 2 + 5, cx + w / 2 - 5]) {
			g.beginPath();
			g.arc(x, cy, 1.6, 0, Math.PI * 2);
			g.fill();
		}
		g.fillStyle = "#18191b";
		fitFont(g, p.jerseyNumber, 800, Math.round(h * 0.78), w * 0.66);
		g.fillText(p.jerseyNumber, cx, cy + 1);
	} else {
		const rng = makeCourtRng(`tape|${p.pid}`);
		g.translate(cx, cy);
		g.rotate((rng() - 0.5) * 0.06);
		const w = s.w * (0.78 + rng() * 0.12);
		const h = s.h * 0.46;
		g.fillStyle = "#e6dcc0";
		g.beginPath();
		g.moveTo(-w / 2, -h / 2);
		g.lineTo(w / 2, -h / 2);
		for (let k = 0; k <= 4; k++) {
			g.lineTo(w / 2 + (rng() - 0.5) * 4, -h / 2 + (h * k) / 4);
		}
		g.lineTo(-w / 2, h / 2);
		for (let k = 4; k >= 0; k--) {
			g.lineTo(-w / 2 + (rng() - 0.5) * 4, -h / 2 + (h * k) / 4);
		}
		g.fill();
		g.fillStyle = "#1d1e22";
		const name = lastName(p.name).toUpperCase();
		fitFont(g, name, 700, Math.round(h * 0.72), w * 0.86);
		g.fillText(name, 0, 1);
	}
	g.restore();
};

// (A whiteboard's marker - or, in an old room, a chalkboard's chalk.)
const MARKER = {
	ground: "#f4f5f2",
	wiped: "rgba(120, 130, 150, 0.06)",
	court: "#1d1f24",
	o: "#1f4fae",
	x: "#b8262b",
};
const CHALK = {
	ground: "#27302b",
	wiped: "rgba(225, 228, 220, 0.07)",
	court: "rgba(236, 236, 228, 0.82)",
	o: "rgba(240, 240, 232, 0.9)",
	x: "rgba(236, 222, 150, 0.85)",
};

export const paintBoard = (
	g: PicPen,
	s: PicSlot,
	seed: string,
	chalk = false,
) => {
	const rng = makeCourtRng(`board|${seed}`);
	const ink = chalk ? CHALK : MARKER;
	cutPaint(g, s, (g) => {
		g.fillStyle = ink.ground;
		g.fillRect(s.x, s.y, s.w, s.h);
		// Old marker (chalk), wiped off not quite clean.
		g.fillStyle = ink.wiped;
		for (let k = 0; k < 9; k++) {
			g.fillRect(
				s.x + rng() * s.w,
				s.y + rng() * s.h,
				s.w * (0.15 + rng() * 0.3),
				s.h * (0.03 + rng() * 0.05),
			);
		}
		// A half court drawn up, a play on it: the five of them (O), where they
		// go (arrows), a screen (a bar), the defense (X) in red.
		const W = s.w * 0.62;
		const H = W * 0.94;
		const x0 = s.x + s.w * 0.06;
		const y0 = s.y + s.h * 0.06;
		const k = Math.min(1, (s.h * 0.88) / H);
		const cw = W * k;
		const ch = H * k;
		g.lineCap = "round";
		g.lineJoin = "round";
		g.strokeStyle = ink.court;
		g.lineWidth = Math.max(1.5, s.w * 0.006);
		g.strokeRect(x0, y0, cw, ch);
		const bx = x0 + cw / 2;
		g.strokeRect(bx - cw * 0.16, y0, cw * 0.32, ch * 0.4);
		g.beginPath();
		g.arc(bx, y0 + ch * 0.4, cw * 0.16, 0, Math.PI);
		g.stroke();
		g.beginPath();
		g.moveTo(x0 + cw * 0.06, y0);
		g.lineTo(x0 + cw * 0.06, y0 + ch * 0.28);
		g.ellipse(bx, y0 + ch * 0.1, cw * 0.44, ch * 0.62, 0, Math.PI, 0, true);
		g.lineTo(x0 + cw * 0.94, y0);
		g.stroke();
		g.beginPath();
		g.arc(bx, y0 + ch * 0.07, cw * 0.025, 0, Math.PI * 2);
		g.stroke();
		const spots = [
			[0.5, 0.86],
			[0.12, 0.62],
			[0.88, 0.62],
			[0.3, 0.3],
			[0.7, 0.3],
		];
		const at = ([u, v]: number[]) =>
			[
				x0 + cw * (u! + (rng() - 0.5) * 0.08),
				y0 + ch * (v! + (rng() - 0.5) * 0.06),
			] as const;
		const hand = (x: number, y: number) => [
			x + (rng() - 0.5) * 2,
			y + (rng() - 0.5) * 2,
		];
		g.strokeStyle = ink.o;
		g.lineWidth = Math.max(1.5, s.w * 0.007);
		const os = spots.map(at);
		const r = cw * 0.04;
		os.forEach(([x, y]) => {
			g.beginPath();
			g.arc(x, y, r, 0, Math.PI * 2);
			g.stroke();
		});
		// Where they go.
		for (let i = 0; i < 4; i++) {
			const [ax, ay] = os[i]!;
			const [tx, ty] = os[(i + 1 + Math.floor(rng() * 3)) % 5]!;
			const mx = (ax + tx) / 2 + (rng() - 0.5) * cw * 0.2;
			const my = (ay + ty) / 2 + (rng() - 0.5) * ch * 0.2;
			const [ex, ey] = hand(ax + (tx - ax) * 0.82, ay + (ty - ay) * 0.82);
			g.beginPath();
			g.moveTo(ax, ay);
			g.quadraticCurveTo(mx, my, ex!, ey!);
			g.stroke();
			const ang = Math.atan2(ey! - my, ex! - mx);
			g.beginPath();
			g.moveTo(ex! - Math.cos(ang - 0.5) * r, ey! - Math.sin(ang - 0.5) * r);
			g.lineTo(ex!, ey!);
			g.lineTo(ex! - Math.cos(ang + 0.5) * r, ey! - Math.sin(ang + 0.5) * r);
			g.stroke();
		}
		g.strokeStyle = ink.x;
		for (const [x, y] of os) {
			const dx = x + r * 1.6;
			const dy = y - r * 1.4;
			g.beginPath();
			g.moveTo(dx - r * 0.7, dy - r * 0.7);
			g.lineTo(dx + r * 0.7, dy + r * 0.7);
			g.moveTo(dx + r * 0.7, dy - r * 0.7);
			g.lineTo(dx - r * 0.7, dy + r * 0.7);
			g.stroke();
		}
		// Notes down the side: scribbles, not words, from across the room.
		g.strokeStyle = ink.court;
		g.lineWidth = Math.max(1, s.w * 0.004);
		const nx = x0 + cw + s.w * 0.05;
		for (let line = 0; line < 7; line++) {
			const y = y0 + ch * (0.08 + line * 0.13);
			let x = nx;
			const end = s.x + s.w * (0.82 + rng() * 0.12);
			g.beginPath();
			g.moveTo(x, y);
			while (x < end) {
				const step = s.w * (0.008 + rng() * 0.012);
				x += step;
				g.lineTo(x, y + (rng() - 0.5) * s.h * 0.035);
				if (rng() < 0.12) {
					x += s.w * 0.015;
					g.moveTo(x, y);
				}
			}
			g.stroke();
		}
	});
};

export const paintScreen = (
	g: PicPen,
	s: PicSlot,
	logo: PicCanvas | undefined,
	ground: string,
) => {
	const grad = g.createLinearGradient(s.x, s.y, s.x + s.w, s.y + s.h);
	grad.addColorStop(0, hex(shade(ground, 0.12)));
	grad.addColorStop(1, hex(shade(ground, -0.45)));
	g.fillStyle = grad;
	g.fillRect(s.x, s.y, s.w, s.h);
	if (logo) {
		const k = (s.h * 0.62) / Math.max(logo.width, logo.height);
		g.drawImage(
			logo,
			s.x + s.w / 2 - (logo.width * k) / 2,
			s.y + s.h / 2 - (logo.height * k) / 2,
			logo.width * k,
			logo.height * k,
		);
	}
};

// What hangs in his stall after the game: the top he came in - grey, black,
// a lighter grey, now and then white - nothing on it.
const HUNG = ["#8e9197", "#1e2026", "#b9bcc2", "#2c2f36", "#e9e8e4"];
const hungClothes = (kit: Kit, seed: string): Kit => {
	const c =
		HUNG[Math.floor(makeCourtRng(`locker|hung|${seed}`)() * HUNG.length)]!;
	return { ...kit, jersey: c, trim: c, number: c, numberEdge: c, name: c };
};

export const lockerLook = ({
	room,
	team,
	players,
	logo,
	home,
	old = false,
	after = false,
	seed,
}: {
	room: Room;
	team: LockerTeam;
	players: LockerPlayer[];
	logo: PicCanvas | undefined;
	home: boolean;
	// The old room (locker.py ROOM=old), home or away.
	old?: boolean;
	// After the game: his uniform on him, the clothes he came in on its
	// hanger (see hungClothes).
	after?: boolean;
	seed: string;
}): RoomLook => {
	const dark = byDark(team.colors);
	// The carpet in the team's darkest color, deep (charcoal for black or
	// a light team); the cushions and the chairs its leather.
	let carpet = dark[0]!;
	if (lightness(carpet) < 0.05 || lightness(carpet) > 0.4) {
		carpet = "#2a2d33";
	} else {
		carpet = hex(shade(muted(carpet, 0.3), -0.3));
	}
	const leather = hex(shade(muted(leatherOf(team.colors), 0.15), -0.15));
	// (The chairs black, as in most rooms: the logo on them is the color.)
	const chair = "#17181b";
	// (Somebody else's building: nothing of the room is in its colors. The
	// old room: its pennant, at home.)
	const pennant = hex(shade(muted(dark[0]!, 0.1), -0.05));
	const look: RoomLook = old
		? { colors: { pennant, pennantLogo: pennant }, cove: "#ffffff" }
		: home
			? {
					colors: {
						carpet,
						rug: hex(shade(carpet, -0.3)),
						cushion: leather,
						chair,
						chairLogo: chair,
					},
					cove: glowOf(team.colors),
				}
			: { colors: {}, cove: "#ffffff" };
	// (A stall nobody has: none of a man's things in it - each stall's are
	// a group of the room's, stall i's group i + 1.)
	const nStalls = spotsOf(room).n;
	const byStall = stallsOf(players, nStalls);
	look.hide = 0;
	for (let i = byStall.length; i < Math.min(nStalls, 31); i++) {
		look.hide += 2 ** i;
	}
	// (The old room's pennant the group after its stalls': see locker.py.)
	if (old && !home && nStalls < 31) {
		look.hide += 2 ** nStalls;
	}
	if (!old) {
		// (What they travel in, their shoes' trim.)
		look.colors.clothC = hex(shade(muted(dark[0]!, 0.15), -0.1));
		look.colors.shoeAccent = vividOf(team.colors);
	}
	const square = home ? logoSquare(logo) : undefined;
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
	const [road, homeKit] = kitsFor(team, team);
	const kit = home ? homeKit : road;
	// (The plates' ground: the darkest of its colors if it is dark, black
	// if not; the number in its brightest color that stands out on it.)
	const plateGround =
		lightness(dark[0]!) < 0.22 && lightness(dark[0]!) > 0.03
			? hex(shade(dark[0]!, -0.35))
			: "#111214";
	const accent =
		dark
			.toReversed()
			.find((c) => Math.abs(lightness(c) - lightness(plateGround)) > 0.3) ??
		"#d9b45a";
	for (const s of room.slots) {
		if (s.kind === "jersey") {
			const p = byStall[s.index];
			if (p) {
				g.drawImage(
					after
						? paintJersey(hungClothes(kit, `${seed}|${p.pid}`), "", undefined)
						: paintJersey(kit, lastName(p.name), p.jerseyNumber || undefined),
					s.x,
					s.y,
					s.w,
					s.h,
				);
			}
		} else if (s.kind === "nameplate") {
			// (At home his number in the team's color and his name on the
			// dark band; away, printed on a slip of paper. The old room's,
			// see paintOldPlate.)
			if (old) {
				paintOldPlate(g, s, byStall[s.index], home);
			} else if (home) {
				paintPlate(g, s, byStall[s.index], plateGround, accent, "#f4f4f2");
			} else {
				paintPlate(g, s, byStall[s.index], "#f3f2ee", "#15161a", "#15161a");
			}
		} else if (s.kind === "board") {
			paintBoard(g, s, seed, old);
		} else if (s.kind === "screen") {
			// (Its own logo up on its own TV; away, the set left dark.)
			paintScreen(g, s, home ? logo : undefined, home ? dark[0]! : "#14161a");
		}
	}
	look.pic = pic;
	look.colors.jersey = kit.jersey;
	return look;
};

// WHAT THEY WEAR IN IT BEFORE THE GAME: the game's shorts and a T-shirt over
// them, mostly - the team's, or a plain one; the team's sweats; or the
// clothes they came in. Hurt, his own.
export const lockerDress = (
	pid: number,
	seed: string,
	team: LockerTeam,
	home: boolean,
	hurt: boolean,
	look: Look,
	// (Which of them he wears, if it is not left to chance: see the
	// thresholds below.)
	pick?: number,
): Look => {
	const rng = makeCourtRng(`locker|dress|${seed}|${pid}`);
	const r0 = rng();
	const roll = hurt ? 1 : (pick ?? r0);
	let eid = Math.floor(rng() * 100_000);
	for (
		let k = 0;
		k < 8 && pressFitOf(pid, eid, look.skin).kind.startsWith("suit");
		k++
	) {
		eid += 1;
	}
	const own = pressLook(pid, eid, look);
	if (roll >= 0.8) {
		return own;
	}
	const [road, homeKit] = kitsFor(team, team);
	const kit = home ? homeKit : road;
	const dark = byDark(team.colors)[0]!;
	const top =
		lightness(dark) > 0.45 || lightness(dark) < 0.05
			? rng() < 0.5
				? "#1e2026"
				: "#8e9197"
			: rng() < 0.7
				? dark
				: "#1e2026";
	if (roll < 0.6) {
		// A T-shirt over the game's shorts.
		return {
			...look,
			kit: {
				...look.kit,
				jersey: top,
				trim: top,
				number: top,
				numberEdge: top,
				shorts: kit.shorts,
				stripe: kit.stripe,
			},
			outfit: { sleeves: "short", plain: true },
		};
	}
	const pants = rng() < 0.6 ? top : "#1b1c20";
	return {
		...own,
		kit: {
			...own.kit,
			jersey: top,
			trim: top,
			number: top,
			numberEdge: top,
			shorts: pants,
			stripe: pants,
			sock: pants,
		},
		gear: { ...own.gear!, tights: { legs: "RL", color: pants }, sock: pants },
		outfit: { sleeves: "long", plain: true, trousers: true },
		...(look.crest ? { crest: look.crest } : {}),
		wordmark: look.wordmark,
	};
};

// WHAT THEY WEAR IN IT AFTER THE GAME: most of them the uniform they played
// in, home or away; some a T-shirt over the game's shorts already; a few
// dressed to go. Hurt, his own, as he sat on the bench. (One roll for each
// man, his towel too - see postgameTowel.)
const postgameRoll = (pid: number, seed: string) =>
	makeCourtRng(`locker|post|${seed}|${pid}`)();
const IN_UNIFORM = 0.62;
const IN_TEE = 0.88;
export const postgameDress = (
	pid: number,
	seed: string,
	team: LockerTeam,
	home: boolean,
	hurt: boolean,
	look: Look,
): Look => {
	const roll = hurt ? 1 : postgameRoll(pid, seed);
	if (roll < IN_UNIFORM) {
		if (home) {
			return look;
		}
		// (Away: his road uniform, the city across his chest.)
		const [road] = kitsFor(team, team);
		const { kitArt: _, ...rest } = look;
		return {
			...rest,
			kit: { ...look.kit, ...road },
			wordmark: road.chestText ?? team.region ?? team.abbrev ?? "",
		};
	}
	return lockerDress(
		pid,
		seed,
		team,
		home,
		hurt,
		look,
		roll < IN_TEE ? 0.3 : 0.95,
	);
};
// (A towel round his neck: most still in their uniforms, a few in a
// T-shirt.)
const postgameTowel = (pid: number, seed: string, hurt: boolean) => {
	if (hurt) {
		return false;
	}
	const roll = postgameRoll(pid, seed);
	const rng = makeCourtRng(`locker|towel|${seed}|${pid}`);
	return roll < IN_UNIFORM ? rng() < 0.6 : roll < IN_TEE && rng() < 0.25;
};

// WHAT THEY WEAR IN THE OLD ROOM (the 1960s and 70s photos): their
// uniforms on already, or a white undershirt over the game's shorts, or
// still in the jacket and tie they came in (hurt, that).
export const oldLockerDress = (
	pid: number,
	seed: string,
	hurt: boolean,
	look: Look,
): Look => {
	const rng = makeCourtRng(`locker|old|${seed}|${pid}`);
	const roll = hurt ? 1 : rng();
	if (roll < 0.42) {
		return look;
	}
	if (roll < 0.72) {
		// (Plain: nothing on its front or back, as undershirts were.)
		const tee = "#f1f0ea";
		return {
			...look,
			jerseyNumber: "",
			wordmark: "",
			crest: undefined,
			kit: {
				...look.kit,
				jersey: tee,
				trim: tee,
				number: tee,
				numberEdge: tee,
			},
			outfit: { sleeves: "short", plain: true },
		};
	}
	let eid = Math.floor(rng() * 100_000);
	for (
		let k = 0;
		k < 60 && pressFitOf(pid, eid, look.skin).kind !== "suitTie";
		k++
	) {
		eid += 1;
	}
	// (A dark suit, as they wore then - none of today's light ones.)
	const worn = pressLook(pid, eid, look);
	const suit = OLD_SUITS[Math.floor(rng() * OLD_SUITS.length)]!;
	return {
		...worn,
		kit: {
			...worn.kit,
			jersey: suit,
			trim: suit,
			number: suit,
			numberEdge: suit,
			shorts: suit,
			stripe: suit,
			sock: suit,
		},
		...(worn.gear
			? {
					gear: {
						...worn.gear,
						tights: { legs: "RL", color: suit },
						sock: suit,
					},
				}
			: {}),
	};
};
const OLD_SUITS = [
	"#2b2e35",
	"#1d2433",
	"#3a3c42",
	"#463e33",
	"#24262c",
	"#55565b",
];

// The old room's coach in a sport coat and tie; by him a trainer in his
// white shirt, sleeves short, a tie.
const OLD_COATS = ["#5b5348", "#3e4046", "#4a4436", "#2f3440", "#6a5a46"];
const OLD_TIES = ["#2a2a30", "#5a1f24", "#1e2c4a", "#3a3328"];
const oldCoaches = (cast: ReturnType<typeof coachesOf>, key: string) => {
	const r = makeCourtRng(`coaches|old|${key}`);
	const pick = <T>(xs: readonly T[]) => xs[Math.floor(r() * xs.length)]!;
	return cast.map((c) =>
		c.pid === -11
			? {
					...c,
					dress: crewDress(
						pick(OLD_COATS),
						pick(["#3a3a3e", "#4b4a46", "#2c2d31"]),
						{
							sleeves: "long",
							shirt: "#f2f1ec",
							tie: pick(OLD_TIES),
							trousers: true,
						},
						"#1a1715",
					),
				}
			: {
					...c,
					dress: crewDress(
						"#f2f1ec",
						pick(["#5a5852", "#3b3c40", "#6e6a5e"]),
						{ sleeves: "short", plain: true, trousers: true },
						"#1a1715",
					),
				},
	);
};

// Sat in a chair: his hips this high over the top of its seat (sat into
// it), a little behind its middle.
const HIPS_OVER = 0.23;
const HIPS_BACK = 0.08;

const dirOf = (s: RoomSpot) => ({ x: Math.cos(s.angle), y: Math.sin(s.angle) });
const along = (s: RoomSpot) => ({
	x: -Math.sin(s.angle),
	y: Math.cos(s.angle),
});
const off = (
	s: { x: number; y: number },
	d: { x: number; y: number },
	k: number,
) => ({
	x: s.x + d.x * k,
	y: s.y + d.y * k,
});

// A WALK ACROSS THE ROOM: this far in from the walls is open floor (the
// chairs are nearer them); the logo in the middle of it is walked round,
// this far from the middle; at a stroll.
type Pt = { x: number; y: number };
const LANE = 7;
const LOGO_CLEAR = 4.8;
const STROLL = 3.6;
type Leg = { from: Pt; to?: Pt; s: number; anim: AnimName; yaw: number };
// (Its corners cut, and cut again: he turns through them, not at them.)
const rounded = (path: Pt[], times = 3): Pt[] => {
	let pts = path;
	for (let k = 0; k < times; k++) {
		const next: Pt[] = [pts[0]!];
		for (let i = 0; i + 1 < pts.length; i++) {
			const a = pts[i]!;
			const b = pts[i + 1]!;
			if (i > 0) {
				next.push({ x: a.x + (b.x - a.x) * 0.25, y: a.y + (b.y - a.y) * 0.25 });
			}
			if (i + 2 < pts.length) {
				next.push({ x: a.x + (b.x - a.x) * 0.75, y: a.y + (b.y - a.y) * 0.75 });
			}
		}
		next.push(pts.at(-1)!);
		pts = next;
	}
	return pts;
};
// Along a path: turned to face down it first (a moment, stood), then each
// piece of it walked.
const legsOf = (path: Pt[], idle: AnimName): Leg[] => {
	const pts = rounded(path);
	return [
		{
			from: pts[0]!,
			s: 0.5,
			anim: idle,
			yaw: Math.atan2(pts[1]!.y - pts[0]!.y, pts[1]!.x - pts[0]!.x),
		},
		...pts.slice(1).map((to, k): Leg => {
			const from = pts[k]!;
			return {
				from,
				to,
				s: Math.hypot(to.x - from.x, to.y - from.y) / STROLL,
				anim: "walk",
				yaw: 0,
			};
		}),
	];
};
// From a to b, round the middle of the room if the straight way is over it.
const roundMiddle = (a: Pt, b: Pt): Pt[] => {
	const d = { x: b.x - a.x, y: b.y - a.y };
	const len2 = d.x * d.x + d.y * d.y;
	if (len2 < 1e-6) {
		return [a];
	}
	const u = Math.max(0, Math.min(1, -(a.x * d.x + a.y * d.y) / len2));
	const near = { x: a.x + d.x * u, y: a.y + d.y * u };
	const r = Math.hypot(near.x, near.y);
	if (r >= LOGO_CLEAR - 0.4 || u <= 0 || u >= 1) {
		return [a, b];
	}
	// (Out the side it already passes on - either, dead over the middle.)
	const len = Math.sqrt(len2);
	const out =
		r > 0.05
			? { x: near.x / r, y: near.y / r }
			: { x: -d.y / len, y: d.x / len };
	return [a, { x: out.x * LOGO_CLEAR, y: out.y * LOGO_CLEAR }, b];
};

// What a man in his chair does: on his phone, talking, listening, back in
// it - and now and then something else, and back.
const SIT_LOOPS: [AnimName, number][][] = [
	[
		["planePhone", 16_000],
		["sitTalk", 5000],
		["planePhone", 12_000],
	],
	[
		["sitListen", 14_000],
		["sitTalk", 6000],
		["sitListen", 10_000],
	],
	[
		["planeRest", 12_000],
		["planePhone", 14_000],
		["planeRest", 6000],
	],
	[
		["sitTalk", 8000],
		["sitLaugh", 2500],
		["sitListen", 9000],
		["sitTalk", 6000],
	],
	[
		["planePhone", 20_000],
		["sitListen", 8000],
		["planePhone", 6000],
	],
];
// After a win: on their phones, talking it over, a laugh; after a loss,
// quiet - their phones, heads back, listening.
const WON_SIT_LOOPS: [AnimName, number][][] = [
	[
		["planePhone", 14_000],
		["sitTalk", 5000],
		["sitLaugh", 2500],
		["planePhone", 9000],
	],
	[
		["sitTalk", 8000],
		["sitLaugh", 2500],
		["sitListen", 9000],
		["sitTalk", 5000],
	],
	[
		["planeRest", 10_000],
		["planePhone", 16_000],
		["sitSmile", 2500],
	],
	[
		["planePhone", 20_000],
		["sitTalk", 6000],
		["planePhone", 6000],
	],
	[
		["sitListen", 12_000],
		["sitLaugh", 2500],
		["sitTalk", 7000],
	],
];
const LOST_SIT_LOOPS: [AnimName, number][][] = [
	[
		["planePhone", 18_000],
		["planeRest", 8000],
		["planePhone", 8000],
	],
	[
		["planeRest", 16_000],
		["sitListen", 9000],
	],
	[
		["sitListen", 14_000],
		["sitTalk", 4000],
		["sitListen", 10_000],
	],
	[
		["planePhone", 24_000],
		["planeRest", 8000],
	],
	[
		["planeRest", 12_000],
		["planePhone", 12_000],
	],
];
// (In the old room: no phones.)
const OLD_SIT_LOOPS: [AnimName, number][][] = [
	[
		["sitListen", 14_000],
		["sitTalk", 6000],
		["sitListen", 10_000],
	],
	[
		["planeRest", 12_000],
		["sitListen", 10_000],
		["planeRest", 6000],
	],
	[
		["sitTalk", 8000],
		["sitLaugh", 2500],
		["sitListen", 9000],
		["sitTalk", 6000],
	],
	[
		["sitListen", 18_000],
		["sitSmile", 2500],
		["sitListen", 9000],
	],
	[
		["planeRest", 16_000],
		["sitTalk", 5000],
		["planeRest", 8000],
	],
];
// (The old room after a loss: no laugh, no smile.)
const OLD_CALM_LOOPS = OLD_SIT_LOOPS.map((steps) =>
	steps.map(([a, ms]): [AnimName, number] => [
		a === "sitLaugh" || a === "sitSmile" ? "sitListen" : a,
		ms,
	]),
);
// After a playoff win: talking it over more, laughing more, a clap, a fist.
const PLAYOFF_SIT_LOOPS: [AnimName, number][][] = [
	[
		["sitTalk", 7000],
		["sitLaugh", 2500],
		["planePhone", 9000],
		["sitClap", 1800],
		["sitTalk", 5000],
	],
	[
		["sitListen", 6000],
		["sitLaugh", 2500],
		["sitTalk", 7000],
		["sitSmile", 2500],
		["sitListen", 6000],
	],
	[
		["planePhone", 12_000],
		["sitSmile", 2500],
		["sitTalk", 6000],
		["sitFist", 1600],
	],
	[
		["sitTalk", 6000],
		["sitClap", 1800],
		["sitLaugh", 2500],
		["sitListen", 8000],
	],
	[
		["sitListen", 9000],
		["sitLaugh", 2500],
		["planePhone", 10_000],
		["sitSmile", 2500],
	],
];
// (In the old room: no phones.)
const OLD_PLAYOFF_LOOPS = PLAYOFF_SIT_LOOPS.map((steps) =>
	steps.map(([a, ms]): [AnimName, number] => [
		a === "planePhone" ? "sitTalk" : a,
		ms,
	]),
);
// After the win that took a series: the few still in their chairs clapping,
// laughing, a fist up.
const ELATED_SIT_LOOPS: [AnimName, number][][] = [
	[
		["sitClap", 2200],
		["sitLaugh", 2500],
		["sitTalk", 5000],
		["sitFist", 1600],
		["sitLaugh", 2500],
	],
	[
		["sitLaugh", 2500],
		["sitTalk", 4000],
		["sitClap", 2200],
		["sitSmile", 2500],
	],
	[
		["sitFist", 1600],
		["sitTalk", 5000],
		["sitClap", 2200],
		["sitLaugh", 2500],
	],
];
// And the rest up in front of their chairs: cheering, clapping, dancing, a
// thump of the chest.
const ELATED_STAND_LOOPS: [AnimName, number][][] = [
	[
		["cheer", 6000],
		["clap", 5000],
		["dance", 8000],
		["upChestThump", 1500],
		["cheer", 5000],
	],
	[
		["dance", 10_000],
		["celebrateBoth", 5000],
		["clap", 6000],
	],
	[
		["clap", 6000],
		["upFistPump", 1600],
		["cheer", 7000],
		["dance", 6000],
	],
	[
		["celebrate", 7000],
		["clap", 5000],
		["upClap", 1500],
		["dance", 8000],
	],
	[
		["clap", 4000],
		["dance", 9000],
		["cheer", 5000],
		["upFistPump", 1600],
	],
];
// Two of them in a hug and back to it: the same beats for both, so they
// meet together.
const HUG_LOOP: [AnimName, number][] = [
	["clap", 7000],
	["dapHug", 2600],
	["cheer", 6000],
	["dance", 6000],
	["dapHug", 2600],
	["clap", 4000],
];
// After a playoff win, stood at his stall: a word, a clap, a fist.
const HAPPIER_STAND_LOOPS: { facing: boolean; steps: [AnimName, number][] }[] =
	[
		{
			facing: false,
			steps: [
				["talk", 6000],
				["clap", 3000],
				["hips", 6000],
				["upFistPump", 1600],
				["talk", 5000],
			],
		},
		{
			facing: false,
			steps: [
				["crossed", 7000],
				["talk", 5000],
				["upClap", 1500],
				["easy", 6000],
			],
		},
		{
			facing: true,
			steps: [
				["easy", 9000],
				["stretch", 4400],
				["talk", 5000],
				["clap", 3000],
			],
		},
	];
// Stood at his stall: facing into it, or out at the room.
const STAND_LOOPS: { facing: boolean; steps: [AnimName, number][] }[] = [
	{
		facing: true,
		steps: [
			["easy", 11_000],
			["stretch", 4400],
			["easy", 6000],
			["hips", 6000],
		],
	},
	{
		facing: false,
		steps: [
			["crossed", 12_000],
			["talk", 6000],
			["crossed", 8000],
		],
	},
	{
		facing: false,
		steps: [
			["easy", 9000],
			["shakeOut", 3000],
			["hips", 8000],
			["crossed", 9000],
		],
	},
];

export const stageLocker = ({
	room,
	players,
	team,
	seed,
	old = false,
	after,
	dayOff = false,
}: {
	room: Room;
	players: LockerPlayer[];
	team: LockerTeam;
	seed: string;
	// The old room: its men as they were then (see oldLockerDress).
	old?: boolean;
	// After the game (see postgameDress): how they are by how it went.
	after?: { mood: TeamDayMood };
	// A day off (scenes.ts recovery): no game to go over, nobody at the
	// board - a few of them in, hanging out.
	dayOff?: boolean;
}): Staged => {
	const rng = makeCourtRng(`locker|${seed}`);
	const sp = spotsOf(room);
	const byStall = stallsOf(players, sp.n);
	const stallOf = new Map(byStall.map((p, i) => [p.pid, i]));
	const placed: Placed[] = [];

	// THE COACHES: the head coach at the whiteboard by the doors, going over
	// it with them; an assistant by him, arms folded.
	// (After the game, gone to talk to the press - but in with them after
	// the win that took a series.)
	const elated = after?.mood === "elated";
	const coaches = (after && !elated) || dayOff ? [] : coachesOf(team, 1);
	const cast = old
		? oldCoaches(
				coaches,
				`${team.region ?? ""}|${team.name ?? team.abbrev ?? ""}`,
			)
		: coaches;
	if (sp.board && (!after || elated) && !dayOff) {
		const b = sp.board;
		const n = dirOf(b);
		const d = along(b);
		placed.push(
			{
				pid: -11,
				beats: loopBeats(
					off(off(b, n, 2.4), d, -1.7),
					b.angle + 0.25,
					elated
						? [
								["clap", 6000],
								["talk", 8000],
								["upClap", 1500],
								["podiumTalk", 6000],
								["clap", 5000],
							]
						: [
								["talk", 9000],
								["direct", 2500],
								["talk", 7000],
								["podiumTalk", 6000],
								["talk", 5000],
							],
				),
				anim: "talk",
			},
			{
				pid: -61,
				beats: loopBeats(
					off(off(b, n, 4.2), d, 2.0),
					b.angle - 0.4,
					elated
						? [
								["clap", 8000],
								["hips", 6000],
								["clap", 6000],
								["crossed", 8000],
							]
						: [
								["crossed", 20_000],
								["hips", 6000],
								["crossed", 10_000],
							],
				),
				anim: elated ? "clap" : "crossed",
			},
		);
	}

	// THE MEN: those in the room now - most of them in their chairs, one or
	// two at their stalls, one coming in through the doors to his.
	const here = byStall
		.filter((p) => !p.hurt || rng() < 0.5)
		.map((p) => ({ p, r: rng() }))
		.toSorted((a, b) => a.r - b.r)
		.map(({ p }) => p);
	// (After the game, all of them back: most in their chairs - after the
	// win that took a series, most of them up.)
	const nSit = Math.min(
		here.length,
		elated
			? 3 + Math.floor(rng() * 2)
			: (after ? 8 : dayOff ? 4 : 5) + Math.floor(rng() * 3),
	);
	const nStand = Math.min(here.length - nSit, elated ? 99 : 2);
	const towel = (p: LockerPlayer) =>
		after && !old && postgameTowel(p.pid, seed, !!p.hurt)
			? { towel: true }
			: {};
	here.slice(0, nSit).forEach((p, k) => {
		const chair = sp.chairs[stallOf.get(p.pid)!]!;
		const loops = !after
			? old
				? OLD_SIT_LOOPS
				: SIT_LOOPS
			: after.mood === "calm"
				? old
					? OLD_CALM_LOOPS
					: LOST_SIT_LOOPS
				: after.mood === "happy"
					? old
						? OLD_SIT_LOOPS
						: WON_SIT_LOOPS
					: after.mood === "happier"
						? old
							? OLD_PLAYOFF_LOOPS
							: PLAYOFF_SIT_LOOPS
						: ELATED_SIT_LOOPS;
		const steps = loops[(k + Math.floor(rng() * 5)) % loops.length]!;
		placed.push({
			pid: p.pid,
			beats: loopBeats(
				off(chair, dirOf(chair), -HIPS_BACK),
				chair.angle,
				steps,
			),
			anim: steps[0]![0],
			hips: chair.z + HIPS_OVER,
			...towel(p),
		});
	});
	const standing = here.slice(nSit, nSit + nStand);
	if (elated) {
		// Up in front of their chairs, turned in to the room; the first two
		// of them stood near enough to a third to hug him now and then.
		const spotOf = (p: LockerPlayer) => {
			const chair = sp.chairs[stallOf.get(p.pid)!]!;
			const at = off(chair, dirOf(chair), 2.2);
			// (Turned a little toward the middle of the room.)
			const toMid = Math.atan2(-at.y, -at.x);
			let dyaw = toMid - chair.angle;
			dyaw = Math.atan2(Math.sin(dyaw), Math.cos(dyaw));
			return { at, yaw: chair.angle + dyaw * 0.4 };
		};
		const huggers = new Set<number>();
		const pairs = Math.min(2, Math.floor(standing.length / 4));
		for (let h = 0; h < pairs; h++) {
			const a = standing[h * 2]!;
			const b = standing[h * 2 + 1]!;
			const { at, yaw } = spotOf(a);
			const meet = {
				x: at.x + HUG_APART * Math.cos(yaw) - HUG_SIDE * Math.sin(yaw),
				y: at.y + HUG_APART * Math.sin(yaw) + HUG_SIDE * Math.cos(yaw),
			};
			// (Not over the logo: nobody steps on it.)
			if (Math.hypot(meet.x, meet.y) < LOGO_CLEAR + 0.5) {
				continue;
			}
			placed.push(
				{
					pid: a.pid,
					beats: loopBeats(at, yaw, HUG_LOOP),
					anim: "clap",
					...towel(a),
				},
				{
					pid: b.pid,
					beats: loopBeats(meet, yaw + Math.PI, HUG_LOOP),
					anim: "clap",
					...towel(b),
				},
			);
			huggers.add(a.pid);
			huggers.add(b.pid);
		}
		standing
			.filter((p) => !huggers.has(p.pid))
			.forEach((p, k) => {
				const { at, yaw } = spotOf(p);
				const steps =
					ELATED_STAND_LOOPS[
						(k + Math.floor(rng() * 5)) % ELATED_STAND_LOOPS.length
					]!;
				placed.push({
					pid: p.pid,
					beats: loopBeats(at, yaw, steps),
					anim: steps[0]![0],
					...towel(p),
				});
			});
	}
	(elated ? [] : standing).forEach((p, k) => {
		const stall = sp.stalls[stallOf.get(p.pid)!]!;
		const { facing, steps } =
			after?.mood === "happier"
				? HAPPIER_STAND_LOOPS[(k + Math.floor(rng() * 3)) % 3]!
				: STAND_LOOPS[(k + Math.floor(rng() * 3)) % 3]!;
		placed.push({
			pid: p.pid,
			beats: loopBeats(
				off(stall, dirOf(stall), facing ? 0.2 : 0.5),
				stall.angle + (facing ? Math.PI : 0),
				steps,
			),
			anim: steps[0]![0],
			...towel(p),
		});
	});
	// Over for a drink and back: at his stall, out round his chair and
	// across the room - not over the logo in the middle of it, which nobody
	// steps on - to the fridges (the table, away), there a while, and back.
	const [hx, hy] = [room.anchors[0] ?? 19, room.anchors[1] ?? 13];
	const walker = elated ? undefined : here[nSit + nStand];
	if (walker && sp.drinks) {
		const i = stallOf.get(walker.pid)!;
		const stall = sp.stalls[i]!;
		const chair = sp.chairs[i]!;
		const at = off(stall, dirOf(stall), 0.4);
		const by = off(off(chair, dirOf(chair), 0.6), along(chair), 1.6);
		const there = { x: sp.drinks.x, y: sp.drinks.y };
		// (Out in the open floor, clear of every chair.)
		const open = (p: Pt): Pt => ({
			x: Math.max(-hx + LANE, Math.min(hx - LANE, p.x)),
			y: Math.max(-hy + LANE, Math.min(hy - LANE, p.y)),
		});
		const path = [at, by, ...roundMiddle(open(by), open(there)), there];
		const back = path.toReversed();
		// (Off straight away, while the room is seen from its doors, and
		// there till the camera down the wall is done: across the room while
		// it is seen from far off, not past a camera in close.)
		const WAIT = 3;
		const out = legsOf(path, "easy");
		const got = WAIT + out.reduce((a, l) => a + l.s, 0);
		const legs: Leg[] = [
			{ from: at, s: WAIT, anim: "easy", yaw: stall.angle },
			...out,
			{
				from: there,
				s: Math.max(8, 25 - got),
				anim: "easy",
				yaw: sp.drinks.angle + Math.PI,
			},
			...legsOf(back, "easy"),
			{ from: at, s: 0, anim: "easy", yaw: stall.angle },
		];
		const used = legs.reduce((a, l) => a + l.s, 0);
		legs.at(-1)!.s = Math.max(1, 60 - used);
		const total = legs.reduce((a, l) => a + l.s, 0);
		let t = 0;
		const beats: Beat[] = legs.map((l) => {
			const ms = (l.s / total) * DAY_LOOP;
			const b: Beat = {
				t0: t,
				t1: t + ms,
				at: l.from,
				...(l.to ? { to: l.to } : {}),
				yaw: l.yaw,
				anim: l.anim,
			};
			t += ms;
			return b;
		});
		placed.push({ pid: walker.pid, beats, anim: "easy", ...towel(walker) });
	}

	// THE CAMERAS, round the loop: from the doors, the length of the room;
	// down a wall of stalls; in on a man in his chair; at the coach at his
	// board; high over the logo in the middle. (Each from wherever nobody
	// is stood in its way - see clearest.)
	const sitters = placed.flatMap((m) =>
		m.pid >= 0 && m.hips !== undefined ? [m.beats[0]!.at] : [],
	);
	const atWall = (sign: number) =>
		sitters.filter((p) => Math.abs(p.y) > hy - 6 && Math.sign(p.y) === sign);
	const side = atWall(1).length >= atWall(-1).length ? 1 : -1;
	const wallX = (sign: number) => {
		const wall = atWall(sign);
		return wall.length > 0
			? Math.min(
					hx - 12,
					Math.max(-hx + 14, wall.reduce((a, p) => a + p.x, 0) / wall.length),
				)
			: 0;
	};
	// (Down the long wall most of them are sat at, from the middle of the
	// room: nobody sat at the other wall in the way.)
	const downWall = (sign: number, dx: number) => {
		const x = wallX(sign) + dx;
		return across(
			{ x: x - 9, y: -sign * 0.4, z: 5.4 },
			{ x: x - 6, y: -sign * 1.4, z: 5.2 },
			{ x: x + 2, y: sign * (hy - 2), z: 3.8 },
			15,
			13,
		);
	};
	const shots: Take[] = [
		{
			ms: 12_000,
			cam: [0, 3, -3, 5.5, -5.5].flatMap((y) =>
				[2.6, 7].map((x) =>
					across(
						{ x: -hx + x, y: y + 0.5, z: 6.4 },
						{ x: -hx + x + 1.6, y: y - 0.5, z: 6.1 },
						{ x: hx * 0.3, y: 0, z: 3.2 },
						26,
						22,
					),
				),
			),
		},
		{
			ms: 12_000,
			cam: [
				downWall(side, 0),
				downWall(side, 3),
				downWall(side, -3),
				...(atWall(-side).length > 1
					? [downWall(-side, 0), downWall(-side, 3), downWall(-side, -3)]
					: []),
			],
		},
	];
	// (In on the man sat with the most room round him: nobody stood by
	// him to fill the picture.)
	// (The board on its stand too: a man sat by it is seen past it.)
	const up = [
		...placed.flatMap((m) =>
			m.hips === undefined ? m.beats.map((b) => b.at) : [],
		),
		...(sp.board ? [sp.board] : []),
	];
	const roomRound = (m: Placed) => {
		const at = m.beats[0]!.at;
		return Math.min(99, ...up.map((p) => Math.hypot(p.x - at.x, p.y - at.y)));
	};
	const closeOn = (sitter: Placed, k: number) => {
		const chair = sp.chairs[stallOf.get(sitter.pid)!]!;
		const n = dirOf(chair);
		const d = along(chair);
		return across(
			{
				x: chair.x + n.x * 7.5 + d.x * 2.2 * k,
				y: chair.y + n.y * 7.5 + d.y * 2.2 * k,
				z: 4.6,
			},
			{
				x: chair.x + n.x * 6.8 + d.x * 1.2 * k,
				y: chair.y + n.y * 6.8 + d.y * 1.2 * k,
				z: 4.5,
			},
			{ x: chair.x - n.x * 0.6, y: chair.y - n.y * 0.6, z: 4.1 },
			7.4,
			6.4,
		);
	};
	const close = placed
		.filter((m) => m.hips !== undefined && m.pid >= 0)
		.toSorted((a, b) => roomRound(b) - roomRound(a))
		.slice(0, 3)
		.flatMap((m) => [closeOn(m, 1), closeOn(m, -1)]);
	if (close.length > 0) {
		shots.push({ ms: 11_000, cam: close });
	}
	if (sp.board && (!after || elated) && !dayOff) {
		const b = sp.board;
		const n = dirOf(b);
		const d = along(b);
		// (The two of them in the middle of the picture, the board behind.)
		const look = {
			x: b.x + n.x * 2.4 + d.x * 0.3,
			y: b.y + n.y * 2.4 + d.y * 0.3,
			z: 4.0,
		};
		shots.push({
			ms: 12_000,
			cam: (
				[
					[13, 4, 2.5],
					[13, -3.5, -2],
					[10.5, 3.2, 2],
					[10.5, -3, -1.8],
				] as const
			).map(([out, d0, d1]) =>
				across(
					{
						x: b.x + n.x * out + d.x * d0,
						y: b.y + n.y * out + d.y * d0,
						z: 5.6,
					},
					{
						x: b.x + n.x * (out - 1) + d.x * d1,
						y: b.y + n.y * (out - 1) + d.y * d1,
						z: 5.5,
					},
					look,
					(12.5 * out) / 13,
					(11 * out) / 13,
				),
			),
		});
	}
	// (High, the logo in the middle of the picture: from the middle of the
	// wall at the far end, or the doors'; from a corner; from over the
	// stalls down either side.)
	const high = (from: Pt, to: Pt) => {
		const mid = { x: (from.x + to.x) / 2, y: (from.y + to.y) / 2 };
		const far = Math.hypot(mid.x, mid.y) || 1;
		return across(
			{ ...from, z: 8.4 },
			{ ...to, z: 8.4 },
			{ x: (-mid.x / far) * 2, y: (-mid.y / far) * 2, z: 1.2 },
			24,
			24,
		);
	};
	const [ex, ey] = [hx - 3.5, hy - 4.5];
	shots.push({
		ms: 12_000,
		cam: [
			...[1, -1].map((k) =>
				high({ x: k * ex, y: -hy * 0.3 }, { x: k * ex, y: hy * 0.3 }),
			),
			...[1, -1].flatMap((k) =>
				[1, -1].map((j) =>
					high({ x: k * ex, y: j * ey }, { x: k * (ex - 5), y: j * ey }),
				),
			),
			...[1, -1].map((j) =>
				high({ x: -hx * 0.3, y: j * ey }, { x: hx * 0.3, y: j * ey }),
			),
		],
	});
	// NEVER FROM BEHIND THE BOARD: away it stands on its wheels out in the
	// room by the doors, and a camera behind it saw nothing but its back
	// (Alex 2026-12-02). Not from behind it, nor from just over it or by it
	// - a board on the wall has nothing behind it. (Half as wide as it is,
	// and the poles over it; this much room round it.)
	const board = sp.board;
	const seen =
		board &&
		((cam: Shot["cam"]) => {
			const n = dirOf(board);
			const d = along(board);
			return [0, 0.25, 0.5, 0.75, 1].every((u) => {
				const at = cam(u).at;
				const x = at.x - board.x;
				const y = at.y - board.y;
				return (
					x * n.x + y * n.y > BOARD_CLEAR ||
					Math.abs(x * d.x + y * d.y) > BOARD_HALF + BOARD_ROOM ||
					at.z > BOARD_TOP + BOARD_ROOM
				);
			});
		});
	return assemble({
		placed,
		cast,
		walls: room,
		shots: seen
			? shots.map((s) => {
					if (!Array.isArray(s.cam)) {
						return s;
					}
					const clear = s.cam.filter(seen);
					return clear.length > 0 ? { ...s, cam: clear } : s;
				})
			: shots,
	});
};
const BOARD_HALF = 2.4;
const BOARD_TOP = 6.7;
const BOARD_ROOM = 2.5;
const BOARD_CLEAR = 1;
