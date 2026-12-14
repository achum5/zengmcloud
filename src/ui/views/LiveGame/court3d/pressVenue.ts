import {
	canvasHere,
	type PicCanvas,
	type PicPen,
	makeCanvas,
	pen2d,
} from "./canvases.ts";
import { cutPaint } from "./cut.ts";
import { drawBall } from "./arena.ts";
import { depthOf, project, type Camera } from "./camera.ts";
import { kitsFor, lightness, shade, type Kit } from "./figure.ts";
import type { TexturedPlane } from "./planes.ts";
import { drawTexturedPlane } from "./planes.ts";
import type { Hands, PressSeen, PressTake } from "./pressStage.ts";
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
// name cards on them, the lectern, the microphones' flags. And what the
// card's pen draws among the men (see gpu/scene.ts venueOn): each of the
// players' new jerseys held up in his hands, its back to the cameras - his
// name and number on it - and the balls in the execs' hands.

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
	bottle: "#cfe2ec",
	bottleCap: "#f1f1ee",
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
	lamps: ["lightPanel", "softbox", "lens"],
	exposure: 1.2,
};
// (Under the stage's lights: bright, a little warm - see Venue.tint.)
export const PRESS_LIGHT = [1, 0.97, 0.93] as const;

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

// A NAME CARD folded on the table: the team's logo and its name.
const paintTent = (
	g: PicPen,
	s: PicSlot,
	team: PressTeamLook,
	logo: PicCanvas | undefined,
	main: string,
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
			team.name.toUpperCase(),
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
}: {
	room: Room;
	team: PressTeamLook;
	logo: PicCanvas | undefined;
	take: PressTake;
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
			paintTent(g, s, team, logo, main);
		}
	}
	look.pic = pic;
	return look;
};

// ---- his jersey -----------------------------------------------------------------

// The jersey as it hangs (feet), and where its straps are across its top -
// where his hands have it.
export const JERSEY = { w: 1.92, h: 2.5, straps: [0.24, 0.76] as const };
const JERSEY_PX = 125;

// The back of it: its shape - the straps, the shallow scoop of the neck, the
// armholes - in its color, the trim round the neck and arms, his name across
// the top of the back and his number big under it.
export const paintJersey = (kit: Kit, lastName: string, number?: string) => {
	const w = Math.round(JERSEY.w * JERSEY_PX);
	const h = Math.round(JERSEY.h * JERSEY_PX);
	const c = canvas(w, h);
	const g = pen2d(c)!;
	const [sl, sr] = JERSEY.straps;
	const half = w * 0.068;
	const a = w * sl - half;
	const b = w * sl + half;
	const d = w * sr - half;
	const e = w * sr + half;
	const pit = h * 0.37;
	// (Its outline.)
	const shape = new Path2D();
	shape.moveTo(a, 0);
	shape.lineTo(b, 0);
	// The back of the neck: a shallow scoop.
	shape.quadraticCurveTo(w / 2, h * 0.13, d, 0);
	shape.lineTo(e, 0);
	// The armhole, down and out to his side.
	shape.bezierCurveTo(
		e + w * 0.005,
		h * 0.17,
		w - w * 0.04,
		pit - h * 0.02,
		w - 3,
		pit,
	);
	shape.lineTo(w - 1, h - 1);
	shape.lineTo(1, h - 1);
	shape.lineTo(3, pit);
	shape.bezierCurveTo(w * 0.04, pit - h * 0.02, a - w * 0.005, h * 0.17, a, 0);
	shape.closePath();
	cutPaint(g, { shape, box: { x: 0, y: 0, w, h } }, (g) => {
		g.fillStyle = kit.jersey;
		g.fillRect(0, 0, w, h);
		// Hanging from his hands: folds down from where he holds it, the sides
		// falling away.
		for (const s of JERSEY.straps) {
			const fold = g.createLinearGradient(
				w * s - w * 0.09,
				0,
				w * s + w * 0.09,
				0,
			);
			fold.addColorStop(0, "rgba(0,0,0,0)");
			fold.addColorStop(0.5, "rgba(0,0,0,0.10)");
			fold.addColorStop(1, "rgba(0,0,0,0)");
			g.fillStyle = fold;
			g.fillRect(w * s - w * 0.09, 0, w * 0.18, h);
		}
		const sides = g.createLinearGradient(0, 0, w, 0);
		sides.addColorStop(0, "rgba(0,0,0,0.12)");
		sides.addColorStop(0.16, "rgba(0,0,0,0)");
		sides.addColorStop(0.84, "rgba(0,0,0,0)");
		sides.addColorStop(1, "rgba(0,0,0,0.12)");
		g.fillStyle = sides;
		g.fillRect(0, 0, w, h);
		// His name, arched a little across the top of the back.
		const ink = kit.name ?? kit.number;
		const name = lastName.toUpperCase();
		g.textAlign = "center";
		g.textBaseline = "middle";
		const nameY = h * 0.205;
		let size = Math.round(h * 0.075);
		g.font = `800 ${size}px "Arial Narrow", "Roboto Condensed", sans-serif`;
		const spread = 1.06;
		let width = g.measureText(name).width * spread;
		const most = w * 0.62;
		if (width > most) {
			size = Math.max(8, Math.floor((size * most) / width));
			g.font = `800 ${size}px "Arial Narrow", "Roboto Condensed", sans-serif`;
			width = g.measureText(name).width * spread;
		}
		const R = w * 2.2;
		let x = w / 2 - width / 2;
		g.fillStyle = ink;
		for (const ch of name) {
			const cw = g.measureText(ch).width * spread;
			const mid = x + cw / 2;
			const ang = (mid - w / 2) / R;
			g.save();
			g.translate(w / 2 + Math.sin(ang) * R, nameY + R - Math.cos(ang) * R);
			g.rotate(ang);
			g.fillText(ch, 0, 0);
			g.restore();
			x += cw;
		}
		// His number.
		if (number) {
			const ny = h * 0.475;
			let ns = Math.round(h * 0.34);
			g.font = `900 ${ns}px "Arial Black", "Arial", sans-serif`;
			const nw = g.measureText(number).width;
			if (nw > w * 0.66) {
				ns = Math.floor((ns * w * 0.66) / nw);
				g.font = `900 ${ns}px "Arial Black", "Arial", sans-serif`;
			}
			g.lineJoin = "round";
			g.lineWidth = Math.max(3, ns * 0.07);
			g.strokeStyle = kit.numberEdge;
			g.strokeText(number, w / 2, ny);
			g.fillStyle = kit.number;
			g.fillText(number, w / 2, ny);
		}
	});
	// The trim round its neck and its arms.
	g.save();
	g.strokeStyle = kit.trim;
	g.lineWidth = Math.max(3, w * 0.03);
	g.lineCap = "round";
	g.beginPath();
	g.moveTo(b, 1);
	g.quadraticCurveTo(w / 2, h * 0.13, d, 1);
	g.moveTo(e, 1);
	g.bezierCurveTo(
		e + w * 0.005,
		h * 0.17,
		w - w * 0.04,
		pit - h * 0.02,
		w - 4,
		pit,
	);
	g.moveTo(a, 1);
	g.bezierCurveTo(a - w * 0.005, h * 0.17, w * 0.04, pit - h * 0.02, 4, pit);
	g.stroke();
	g.restore();
	return c;
};

// Each one's jersey for it, in the team's home or road uniform (the take's),
// lit as the stage's lights have it: from above and in front, the bottom of
// it in its own shadow.
export const pressJerseys = (
	team: PressTeamLook & { jersey?: string },
	take: PressTake,
	jerseys: { pid: number; lastName: string; number?: string }[],
): Map<number, PicCanvas> => {
	const [road, home] = kitsFor(team, team);
	const kit: Kit = take.edition === "home" ? home : road;
	return new Map(
		jerseys.map((j) => [
			j.pid,
			litJersey(paintJersey(kit, j.lastName, j.number)),
		]),
	);
};
const litJersey = (c: PicCanvas): PicCanvas => {
	const g = pen2d(c);
	if (!g) {
		return c;
	}
	g.save();
	g.globalCompositeOperation = "source-atop";
	const down = g.createLinearGradient(0, 0, 0, c.height);
	down.addColorStop(0, "rgba(0, 0, 0, 0.04)");
	down.addColorStop(0.55, "rgba(0, 0, 0, 0.1)");
	down.addColorStop(1, "rgba(0, 0, 0, 0.3)");
	g.fillStyle = down;
	g.fillRect(0, 0, c.width, c.height);
	g.restore();
	return c;
};

// A jersey held up by its shoulders, hanging straight down from his hands -
// its picture the right way round however the camera sees it.
const jerseyPlane = (
	cam: Camera,
	hands: Hands,
	img: PicCanvas,
): TexturedPlane => {
	const pr = project(cam, hands.r);
	const pl = project(cam, hands.l);
	const [A, B] = pr.x <= pl.x ? [hands.r, hands.l] : [hands.l, hands.r];
	const dx = B.x - A.x;
	const dy = B.y - A.y;
	const dz = B.z - A.z;
	const len = Math.hypot(dx, dy, dz) || 1;
	const ux = dx / len;
	const uy = dy / len;
	const uz = dz / len;
	const [sl, sr] = JERSEY.straps;
	// (Its straps' middle where his hands' middle is, the tops of the
	// straps at his knuckles - a little in front of his hands, toward
	// whoever is looking.)
	const mid = {
		x: (A.x + B.x) / 2,
		y: (A.y + B.y) / 2,
		z: (A.z + B.z) / 2 + 0.05,
	};
	const off = ((sl + sr) / 2) * JERSEY.w;
	return {
		origin: {
			x: mid.x - ux * off,
			y: mid.y - uy * off,
			z: mid.z - uz * off,
		},
		alongX: {
			x: (ux * JERSEY.w) / img.width,
			y: (uy * JERSEY.w) / img.width,
			z: (uz * JERSEY.w) / img.width,
		},
		alongY: { x: 0, y: 0, z: -JERSEY.h / img.height },
		w: img.width,
		h: img.height,
	};
};

// How far behind his hands the jersey is drawn, as the card keeps how near
// things are (feet): his fingers over it, his chest and his forearms behind
// it.
const BEHIND_HANDS = 0.14;

// WHAT THE PEN DRAWS AMONG THE MEN: the jerseys held up, the balls.
export const pressItems =
	(jerseys: Map<number, PicCanvas>, seen: PressSeen): Venue["items"] =>
	(ctx, cam, t) => {
		const items: { depth: number; draw: () => void }[] = [];
		for (const j of seen.jerseys(t)) {
			const img = jerseys.get(j.pid);
			if (!img) {
				continue;
			}
			const mid = {
				x: (j.hands.r.x + j.hands.l.x) / 2,
				y: (j.hands.r.y + j.hands.l.y) / 2,
				z: (j.hands.r.z + j.hands.l.z) / 2,
			};
			items.push({
				depth: depthOf(cam, mid) + BEHIND_HANDS,
				draw: () => {
					drawTexturedPlane(
						ctx,
						cam,
						jerseyPlane(cam, j.hands, img),
						img,
						2,
						3,
					);
				},
			});
		}
		for (const b of seen.balls(t)) {
			items.push({
				depth: depthOf(cam, b),
				draw: () => {
					drawBall(ctx, cam, b, 0);
				},
			});
		}
		return items;
	};
