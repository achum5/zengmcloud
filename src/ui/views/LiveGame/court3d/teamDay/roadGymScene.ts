import type { CourtStyle } from "../../../../../common/types.ts";
import { makeCourtRng } from "../../courtRng.ts";
import { lightness, shade } from "../figure.ts";
import { GYM_STYLE, hallOf, paintScore } from "./gymScene.ts";
import { paintBoard } from "./lockerScene.ts";
import type { PicSlot, Room, RoomLook, RoomStyle } from "./room.ts";
import { hex, saturation } from "./stageKit.ts";

// THE TEAM AT PRACTICE ON THE ROAD, IN A COLLEGE'S GYM (see roadgym.py for
// the hall): as the road-trip film has it - a long low hall of painted block,
// the school's dark color to over a man's head, a band of its bright one,
// white on up; its name on the wall, its letter huge across it; its own
// court, the visitors' chairs, cases and bags along the far side. The
// practice itself is the team's own gym's (see gymScene.ts stageGym).

export const ROAD_GYM_STYLE: RoomStyle = {
	albedo: {
		floor: "#cfae7e",
		lower: "#1d2a44",
		lowerSeam: "#141d30",
		band: "#a8232b",
		wall: "#e9e8e3",
		seam: "#cfcec8",
		pad: "#1d2a44",
		padTrim: "#0f1012",
		steel: "#ecebe7",
		deck: "#dcdcd8",
		duct: "#b9bdc2",
		fixture: "#d4d5d7",
		lightStrip: "#ffffff",
		glass: "#2a3540",
		roomLit: "#fff6e8",
		mullion: "#2b2d31",
		door: "#a8232b",
		doorFrame: "#2b2d31",
		exitSign: "#000000",
		scoreboard: "#0b0c0e",
		screen: "#08090b",
		plate: "#1d2a44",
		mural: "#e9e8e3",
		muralBand: "#a8232b",
		muralLow: "#1d2a44",
		board: "#f6f6f3",
		chair: "#ecebe6",
		chairFrame: "#8d9095",
		ball: "#c2622b",
		rack: "#26272b",
		table: "#d6d5d0",
		cooler: "#e8701e",
		towel: "#f1f0ec",
		case: "#141517",
		caseTrim: "#3a3b3f",
		bag: "#1f2a52",
		bin: "#5c6066",
	},
	emit: {
		lightStrip: ["#f6f8ff", 6],
		exitSign: ["#ff3b2f", 2.2],
		roomLit: ["#fff6e8", 0.55],
	},
	lamps: ["lightStrip"],
	pic: ["plate", "mural", "muralBand", "muralLow", "board"],
	screen: ["screen"],
	floor: {
		...GYM_STYLE.floor!,
		hall: hallOf,
		pad: "lower",
		wall: "wall",
		window: "wall",
	},
	exposure: 0.45,
};

// THE SCHOOL: nobody's in particular - a pair of a college's colors, the
// same for a city every time (a dark, a bright), and its city's name.
export type Host = { name: string; dark: string; bright: string };
const SCHOOL_COLORS: [string, string][] = [
	["#1d2a44", "#a8232b"],
	["#4f1a26", "#c9a13b"],
	["#1c3b2b", "#d1a53a"],
	["#1d3a7a", "#d9682b"],
	["#1b1b1e", "#c9a13b"],
	["#36205a", "#c9a13b"],
	["#26282c", "#a5192f"],
	["#13284d", "#d8641f"],
	["#5a1420", "#9ea4ab"],
	["#0f3352", "#e3b62f"],
];
// (Never the visiting team's own colors: the next pair on, if they are.)
const hueOf = (c: string) => {
	const h = hex(c);
	const [r, g, b] = [1, 3, 5].map(
		(i) => Number.parseInt(h.slice(i, i + 2), 16) / 255,
	) as [number, number, number];
	const hi = Math.max(r, g, b);
	const d = hi - Math.min(r, g, b);
	if (d === 0) {
		return 0;
	}
	const k =
		hi === r ? (g - b) / d : hi === g ? (b - r) / d + 2 : (r - g) / d + 4;
	return (((k * 60) % 360) + 360) % 360;
};
const near = (a: string, b: string) => {
	if (saturation(a) < 0.25 || saturation(b) < 0.25) {
		return false;
	}
	const d = Math.abs(hueOf(a) - hueOf(b));
	return Math.min(d, 360 - d) < 28;
};
export const hostOf = (
	city: string | undefined,
	colors?: [string, string, string],
): Host => {
	const rng = makeCourtRng(`school|${city ?? ""}`);
	const first = Math.floor(rng() * SCHOOL_COLORS.length);
	const theirs = (colors ?? []).map(hex);
	for (let k = 0; k < SCHOOL_COLORS.length; k++) {
		const [dark, bright] = SCHOOL_COLORS[(first + k) % SCHOOL_COLORS.length]!;
		if (!theirs.some((c) => near(c, dark) || near(c, bright))) {
			return { name: (city ?? "").toUpperCase(), dark, bright };
		}
	}
	const [dark, bright] = SCHOOL_COLORS[first]!;
	return { name: (city ?? "").toUpperCase(), dark, bright };
};

// Whose the court and its baskets are (see TeamDayStage.tsx): the school's
// name on the stanchions' pads, in its colors, its own floor.
export const hostTeam = (host: Host) => ({
	name: host.name,
	colors: [host.dark, host.bright, "#f4f4f1"] as [string, string, string],
	court: hostCourt(host),
});

// Its court: light maple, its lines in its dark, the wood inside the arcs
// stained gray, its dark round the edge - no logo, no names.
const NO_LOGO =
	"data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNkYAAAAAYAAjCB0C8AAAAASUVORK5CYII=";
export const hostCourt = (host: Host): CourtStyle => ({
	floor: "#d2b27f",
	lines: host.dark,
	insideFloor: "#b8ad9c",
	apron: host.dark,
	hideRailText: true,
	logoURL: NO_LOGO,
});

// ---- its pictures -----------------------------------------------------------

// Where on the wall (see roadgym.py): the dark's top, the band's, a course
// of block every so high; the name's middle and size, the letter's.
const LOW = 11;
const BAND = 14;
const COURSE = 1.333;
const NAME_Z = 6.6;
const NAME_H = 3.3;
const MURAL_Z = 12.4;
const MURAL_H = 19;
const FONT = `"Arial Narrow", "Roboto Condensed", sans-serif`;
const LETTER = `Georgia, "Times New Roman", serif`;

// The block's joints through a picture on the wall, z0 to z1 (feet) down
// the slot, as roadgym.py lays them; nothing else of the wall - the parts
// under it are each the wall's own color there (none of it to show at a
// picture's edge, its mipmaps going out to nothing round it).
const paintJoints = (
	g: CanvasRenderingContext2D,
	s: PicSlot,
	z0: number,
	z1: number,
	host: Host,
) => {
	const y = (z: number) => s.y + ((z1 - z) / (z1 - z0)) * s.h;
	const px = Math.max(1, s.h / (z1 - z0) / 25);
	const line = (z: number, color: string) => {
		if (z > z0 && z < z1) {
			g.fillStyle = color;
			g.fillRect(s.x, y(z) - px / 2, s.w, px);
		}
	};
	for (let z = COURSE; z < LOW - 0.2; z += COURSE) {
		line(z, hex(shade(host.dark, -0.3)));
	}
	for (let z = BAND + COURSE; z < 25.5; z += COURSE) {
		line(z, "#cfcec8");
	}
};

// Its name on the dark: the city, big, the word under it smaller.
const paintName = (g: CanvasRenderingContext2D, s: PicSlot, host: Host) => {
	paintJoints(g, s, NAME_Z - NAME_H / 2, NAME_Z + NAME_H / 2, host);
	if (!host.name) {
		return;
	}
	g.save();
	g.textAlign = "center";
	g.textBaseline = "middle";
	g.fillStyle = "#f4f4f1";
	const fit = (text: string, size: number, weight: number, at: number) => {
		g.font = `${weight} ${size}px ${FONT}`;
		const spaced = [...text].join(" ");
		const w = g.measureText(spaced).width;
		const k = Math.min(1, (s.w * 0.9) / w);
		g.font = `${weight} ${Math.floor(size * k)}px ${FONT}`;
		g.fillText(spaced, s.x + s.w / 2, s.y + s.h * at);
	};
	fit(host.name, Math.round(s.h * 0.5), 800, 0.34);
	g.fillStyle =
		saturation(host.bright) > 0.3 &&
		Math.abs(lightness(host.bright) - lightness(host.dark)) > 0.15
			? host.bright
			: "#f4f4f1";
	fit("BASKETBALL", Math.round(s.h * 0.27), 700, 0.78);
	g.restore();
};

// Its letter, painted across the wall from the dark up into the white: the
// city's first, a block letter in its bright, edged white and then dark.
const paintMural = (g: CanvasRenderingContext2D, s: PicSlot, host: Host) => {
	paintJoints(g, s, MURAL_Z - MURAL_H / 2, MURAL_Z + MURAL_H / 2, host);
	const letter = [...host.name].find((ch) => /\p{L}/u.test(ch));
	if (!letter) {
		return;
	}
	g.save();
	g.textAlign = "center";
	g.textBaseline = "alphabetic";
	g.lineJoin = "miter";
	const size = Math.round(s.h * 0.92);
	g.font = `900 ${size}px ${LETTER}`;
	const m = g.measureText(letter);
	const tall = m.actualBoundingBoxAscent + m.actualBoundingBoxDescent;
	const base = s.y + (s.h + tall) / 2 - m.actualBoundingBoxDescent;
	const cx = s.x + s.w / 2;
	g.strokeStyle = hex(shade(host.dark, -0.35));
	g.lineWidth = s.h * 0.075;
	g.strokeText(letter, cx, base);
	g.strokeStyle = "#f4f4f1";
	g.lineWidth = s.h * 0.042;
	g.strokeText(letter, cx, base);
	g.fillStyle = host.bright;
	g.fillText(letter, cx, base);
	g.restore();
};

// THE HALL FOR A SCHOOL: its dark low on the walls and its pads, its bright
// in the band and on its doors; the team's bags in the team's darkest.
export const roadGymLook = ({
	room,
	host,
	colors,
	seed,
}: {
	room: Room;
	host: Host;
	colors: [string, string, string] | undefined;
	seed: string;
}): RoomLook => {
	const bag = hex(colors?.[0] ?? "#1f2a52");
	const look: RoomLook = {
		colors: {
			lower: host.dark,
			lowerSeam: hex(shade(host.dark, -0.3)),
			pad: host.dark,
			plate: host.dark,
			muralLow: host.dark,
			band: host.bright,
			muralBand: host.bright,
			door: host.bright,
			bag: lightness(bag) > 0.6 ? "#2a2b30" : bag,
		},
		cove: "#000000",
	};
	if (typeof document === "undefined") {
		return look;
	}
	const pic = document.createElement("canvas");
	[pic.width, pic.height] = room.atlas;
	const g = pic.getContext("2d");
	if (!g) {
		return look;
	}
	for (const s of room.slots) {
		if (s.kind === "screen") {
			paintScore(g, s, true);
		} else if (s.kind === "plate") {
			paintName(g, s, host);
		} else if (s.kind === "mural") {
			paintMural(g, s, host);
		} else if (s.kind === "board") {
			paintBoard(g, s, seed);
		}
	}
	look.pic = pic;
	return look;
};
