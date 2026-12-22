import {
	canvasHere,
	type PicCanvas,
	type PicPen,
	makeCanvas,
	pen2d,
} from "./canvases.ts";
import { cutPaint } from "./cut.ts";
import { drawBall } from "./arena.ts";
import { depthOf } from "./camera.ts";
import { kitsFor, lightness, shade } from "./figure.ts";
import type { HungOne } from "./gpu/hung.ts";
import { paintHungJersey } from "./hungJersey.ts";
import { dressKit, type KitArt } from "./kitArt.ts";
import type { PressSeen, PressTake } from "./pressStage.ts";
import type { Venue } from "./scene.ts";
import {
	byDark,
	colorsOf,
	glowOf,
	hex,
	logoSquare,
	muted,
} from "./teamDay/stageKit.ts";
import type { PicSlot, Room, RoomLook, RoomStyle } from "./teamDay/room.ts";

// THE PRESS ROOM'S OWN (see pressStage.ts for the scene, press.py for the
// room, built in Blender and drawn on the graphics card): what each of it
// is made of, and the team's on it - the wall behind the backdrop, the
// backdrop itself (its step-and-repeat: the team's logo and its name over
// and over, in one of a few looks), the skirts down the tables' fronts, the
// name cards on them, the lectern, the microphones' flags. And what they
// hold: each of the players' new jerseys, its back to the cameras - his name
// and number on it (see gpu/hung.ts) - and the balls in the execs' hands, by
// the card's pen among the men (see gpu/scene.ts venueOn).

const canvas = (w: number, h: number) => {
	const c = makeCanvas();
	c.width = w;
	c.height = h;
	return c;
};

// Words as big as fit across `w` px, no bigger than `size`.
export const fitText = (
	g: PicPen,
	text: string,
	x: number,
	y: number,
	w: number,
	size: number,
	font = "sans-serif",
	weight = 900,
) => {
	let s = size;
	g.font = `${weight} ${s}px ${font}`;
	const m = g.measureText(text).width;
	if (m > w) {
		s = Math.max(6, Math.floor((s * w) / m));
		g.font = `${weight} ${s}px ${font}`;
	}
	g.fillText(text, x, y);
	return s;
};

export const drawLogo = (
	g: PicPen,
	logo: PicCanvas | undefined,
	cx: number,
	cy: number,
	size: number,
	fallback: string,
	ink: string,
) => {
	if (logo) {
		const k = size / Math.max(logo.width, logo.height);
		const w = logo.width * k;
		const h = logo.height * k;
		g.imageSmoothingEnabled = true;
		g.drawImage(logo, cx - w / 2, cy - h / 2, w, h);
		return;
	}
	g.fillStyle = ink;
	g.textAlign = "center";
	g.textBaseline = "middle";
	fitText(g, fallback, cx, cy, size * 1.2, Math.round(size * 0.5));
};

// The team's main color as a backdrop shows it - its second, if the first
// is next to black or white.
export const mainOf = (colors: [string, string, string]) => {
	const [a, b] = colors;
	const l = lightness(a);
	return l < 0.08 || l > 0.9 ? b : a;
};
export const accentOf = (colors: [string, string, string], main: string) => {
	const c = colors.find(
		(x) => x !== main && Math.abs(lightness(x) - lightness(main)) > 0.25,
	);
	return c ?? (lightness(main) > 0.5 ? "#111216" : "#ffffff");
};

// ---- the room ---------------------------------------------------------------

// What each of it is made of (see press.py MATS): what gives off light of
// its own; what shows the team's logo, its pictures.
const ALBEDO: Record<string, string> = {
	carpet: "#3a3d43",
	wall: "#d9d6cf",
	accent: "#1d2a3d",
	base: "#2a2b2e",
	ceilTile: "#e6e5e0",
	grid: "#c9c9c4",
	lightPanel: "#ffffff",
	trim: "#e9e9e6",
	grille: "#b9b9b5",
	riser: "#1a1b1f",
	riserFace: "#141518",
	backdrop: "#1d2a3d",
	backdropEdge: "#18191d",
	cloth: "#141518",
	skirt: "#1d2a3d",
	chair: "#17181b",
	chairFrame: "#9da0a5",
	caster: "#101113",
	stackSeat: "#2a2c31",
	stackFrame: "#1c1d21",
	mic: "#101114",
	grilleMic: "#3a3c41",
	micFlag: "#1d2a3d",
	bottle: "#a9bbc5",
	bottleCap: "#f1f1ee",
	label: "#1d2a3d",
	phone: "#141518",
	phoneGlass: "#0b0c0f",
	recorder: "#9da0a5",
	tent: "#f2f2ee",
	tentBack: "#e6e6e2",
	lectern: "#1d2a3d",
	lecternLogo: "#1d2a3d",
	panel: "#2c2e34",
	door: "#7d6248",
	doorFrame: "#c9c9c4",
	steel: "#b4b7bc",
	tripod: "#1c1d21",
	camBody: "#2a2b30",
	camLens: "#111215",
	softbox: "#ffffff",
	softboxBack: "#151619",
	track: "#1b1c20",
	can: "#1b1c20",
	lens: "#ffffff",
	case: "#16171a",
	bin: "#8f8a7c",
	plate: "#e9e8e3",
	wallLogo: "#d9d6cf",
};
export const PRESS_STYLE: RoomStyle = {
	albedo: ALBEDO,
	emit: {
		lightPanel: ["#fff4e4", 3],
		softbox: ["#fffaf2", 3.4],
		lens: ["#fff1dc", 4],
	},
	logo: ["micFlag", "lecternLogo", "wallLogo"],
	fleck: ["carpet", "riser"],
	pic: ["backdrop", "skirt", "tent"],
	soft: true,
	lamps: ["lightPanel", "softbox", "lens"],
	exposure: 1.4,
};
// (Under the stage's lights, set up in front of them for the cameras:
// bright, all but white - see Venue.tint.)
export const PRESS_LIGHT = [1.04, 1.02, 0.99] as const;

export type PressTeamLook = {
	region?: string;
	name: string;
	abbrev: string;
	colors: [string, string, string];
};

// Feet to px across the backdrop's picture; its tiles, feet.
const BACKDROP_FT = 22;
const TILE_W = 2.9;
const TILE_H = 1.8;
// (Painted cut to its slot, on its ground.)
const clipTo = (
	g: PicPen,
	s: PicSlot,
	ground: string,
	work: (g: PicPen) => void,
) =>
	cutPaint(g, s, (g) => {
		g.fillStyle = ground;
		g.fillRect(s.x, s.y, s.w, s.h);
		work(g);
	});

// THE STEP-AND-REPEAT: the team's logo and its name in turn, row on row,
// each row along half a tile; a band of its color along the bottom, its
// name in it.
const paintBackdrop = (
	g: PicPen,
	s: PicSlot,
	team: PressTeamLook,
	logo: PicCanvas | undefined,
	ground: string,
	ink: string,
	band: string,
	accent: string,
) => {
	clipTo(g, s, ground, (g) => {
		const px = s.w / BACKDROP_FT;
		const tw = TILE_W * px;
		const th = TILE_H * px;
		const bandH = Math.round(px * 0.85);
		const rows = Math.ceil((s.h - bandH) / th) + 1;
		const cols = Math.ceil(s.w / tw) + 2;
		const word = team.name.toUpperCase();
		g.textAlign = "center";
		g.textBaseline = "middle";
		for (let r = 0; r < rows; r++) {
			for (let c = -1; c < cols; c++) {
				const x = s.x + (c + (r % 2 === 0 ? 0.5 : 0)) * tw;
				const y = s.y + (r + 0.5) * th - th * 0.18;
				if (y - th * 0.4 > s.y + s.h - bandH) {
					continue;
				}
				if ((c + r) % 2 === 0) {
					drawLogo(g, logo, x, y, th * 0.74, team.abbrev, ink);
				} else {
					g.fillStyle = ink;
					fitText(g, word, x, y, tw * 0.82, Math.round(th * 0.32));
				}
			}
		}
		g.fillStyle = band;
		g.fillRect(s.x, s.y + s.h - bandH, s.w, bandH);
		g.fillStyle = accent;
		g.fillRect(
			s.x,
			s.y + s.h - bandH,
			s.w,
			Math.max(2, Math.round(bandH * 0.08)),
		);
	});
};

// A TABLE'S SKIRT: its color, a band of its other along the top, the logo in
// the middle, its name either side (and, on a long one, further out).
const paintSkirt = (
	g: PicPen,
	s: PicSlot,
	team: PressTeamLook,
	logo: PicCanvas | undefined,
	ground: string,
	accent: string,
) => {
	clipTo(g, s, ground, (g) => {
		// (Folds down it.)
		for (let x = 0; x < s.w; x += 12) {
			g.fillStyle = "rgba(0, 0, 0, 0.07)";
			g.fillRect(s.x + x, s.y, 5, s.h);
		}
		g.fillStyle = accent;
		g.fillRect(s.x, s.y, s.w, Math.max(2, Math.round(s.h * 0.06)));
		const ink = lightness(ground) > 0.6 ? "#14161b" : "#ffffff";
		drawLogo(
			g,
			logo,
			s.x + s.w / 2,
			s.y + s.h * 0.5,
			s.h * 0.62,
			team.abbrev,
			ink,
		);
		g.fillStyle = ink;
		g.textAlign = "center";
		g.textBaseline = "middle";
		const word = team.name.toUpperCase();
		// (A word every so far along it: as many as fit.)
		const each = s.h * 2.4;
		const n = Math.max(1, Math.floor((s.w / 2 - s.h * 0.6) / each));
		for (let k = 1; k <= n; k++) {
			for (const way of [-1, 1]) {
				const x = s.x + s.w / 2 + way * (s.h * 0.4 + (k - 0.5) * each);
				if (k > 1 && (k + 1) % 2 === 0) {
					drawLogo(g, logo, x, s.y + s.h * 0.5, s.h * 0.5, team.abbrev, ink);
				} else {
					fitText(
						g,
						word,
						x,
						s.y + s.h * 0.52,
						each * 0.82,
						Math.round(s.h * 0.2),
					);
				}
			}
		}
	});
};

// A NAME CARD folded on the table: the team's logo, and who sits behind it.
const paintTent = (
	g: PicPen,
	s: PicSlot,
	team: PressTeamLook,
	logo: PicCanvas | undefined,
	main: string,
	name: string,
) => {
	clipTo(g, s, "#f4f4f2", (g) => {
		const ink = lightness(main) > 0.75 ? "#14161b" : main;
		drawLogo(
			g,
			logo,
			s.x + s.h * 0.62,
			s.y + s.h * 0.5,
			s.h * 0.84,
			team.abbrev,
			ink,
		);
		g.fillStyle = ink;
		g.textAlign = "center";
		g.textBaseline = "middle";
		fitText(
			g,
			name.toUpperCase(),
			s.x + s.h * 1.2 + (s.w - s.h * 1.2) / 2,
			s.y + s.h * 0.54,
			s.w - s.h * 1.45,
			Math.round(s.h * 0.42),
		);
	});
};

// HOW IT LOOKS FOR A TEAM: the backdrop deep in its color, black, its color
// or white (the take's - see pressStage.ts); the wall behind it the team's
// darkest, deep (charcoal for black or a light team's), its color washed up
// it; the lectern the same; the flags on the microphones its color.
export const pressLook = ({
	room,
	team,
	logo,
	take,
	names,
}: {
	room: Room;
	team: PressTeamLook;
	logo: PicCanvas | undefined;
	take: PressTake;
	// Who sits at each chair at the table (by which chair it is).
	names: Map<number, string>;
}): RoomLook => {
	const colors = colorsOf(team.colors) as [string, string, string];
	const main = mainOf(colors);
	const accent = accentOf(colors, main);
	const ground =
		take.backdrop === 0
			? hex(shade(main, lightness(main) > 0.4 ? -0.62 : -0.38))
			: take.backdrop === 1
				? "#0d0e11"
				: take.backdrop === 2
					? lightness(main) > 0.8
						? hex(shade(main, -0.25))
						: main
					: "#eceef1";
	const ink =
		take.backdrop === 3
			? lightness(main) > 0.75
				? "#14161b"
				: main
			: lightness(ground) > 0.6
				? "#14161b"
				: "#ffffff";
	const band = take.backdrop === 2 ? hex(shade(main, -0.35)) : main;
	const dark = byDark(team.colors)[0]!;
	const wall =
		lightness(dark) < 0.05 || lightness(dark) > 0.4
			? "#2c2f36"
			: hex(shade(muted(dark, 0.25), -0.2));
	const skirtGround =
		lightness(main) > 0.7 ? hex(shade(main, -0.3)) : hex(shade(main, -0.12));
	const look: RoomLook = {
		colors: {
			accent: wall,
			backdrop: ground,
			skirt: skirtGround,
			micFlag: lightness(main) > 0.85 ? "#e9e9e6" : main,
			label: main,
			lectern: wall,
			lecternLogo: wall,
		},
		cove: glowOf(team.colors),
	};
	const square = logoSquare(logo, 512, 0.84);
	if (square) {
		look.logo = square;
	}
	if (!canvasHere()) {
		return look;
	}
	const pic = canvas(room.atlas[0], room.atlas[1]);
	const g = pen2d(pic);
	if (!g) {
		return look;
	}
	for (const s of room.slots) {
		if (s.kind === "backdrop") {
			paintBackdrop(g, s, team, logo, ground, ink, band, accent);
		} else if (s.kind === "skirt") {
			paintSkirt(g, s, team, logo, skirtGround, accent);
		} else if (s.kind === "nameplate") {
			paintTent(g, s, team, logo, main, names.get(s.index) ?? team.name);
		}
	}
	look.pic = pic;
	return look;
};

// ---- his jersey -----------------------------------------------------------------

// Each one's jersey held up, in the team's home or road uniform (the take's):
// its back painted flat (see hungJersey.ts), the color it is made in.
export type HeldUp = { pic: PicCanvas; plain: string };
export const pressJerseys = (
	team: PressTeamLook & { jersey?: string },
	take: Pick<PressTake, "edition">,
	art: KitArt | undefined,
	jerseys: { pid: number; lastName: string; number?: string }[],
): Map<number, HeldUp> => {
	const [road, home] = kitsFor(team, team);
	const kit = take.edition === "home" ? home : road;
	const plain = dressKit(kit, art).jersey;
	return new Map(
		jerseys.map((j) => [
			j.pid,
			{ pic: paintHungJersey(kit, art, j.lastName, j.number ?? ""), plain },
		]),
	);
};
// Those held up at t, for the card (see gpu/hung.ts).
export const heldUpAt = (
	jerseys: Map<number, HeldUp>,
	seen: PressSeen,
	t: number,
): HungOne[] =>
	seen.jerseys(t).flatMap((j) => {
		const its = jerseys.get(j.pid);
		return its
			? [{ ...j.hands, ...its, swing: j.swing, flip: j.pid % 2 === 0 }]
			: [];
	});

// WHAT THE PEN DRAWS AMONG THE MEN: the balls.
export const pressItems =
	(seen: PressSeen): Venue["items"] =>
	(ctx, cam, t) =>
		seen.balls(t).map((b) => ({
			depth: depthOf(cam, b),
			draw: () => {
				drawBall(ctx, cam, b, 0);
			},
		}));
