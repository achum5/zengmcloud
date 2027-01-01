import {
	canvasHere,
	type PicCanvas,
	type PicPen,
	makeCanvas,
	pen2d,
} from "../canvases.ts";
import type { TeamDay } from "../../../../../common/teamDay.ts";
import { makeCourtRng } from "../../courtRng.ts";
import { dress, faceFor, type CrewMember } from "../crewWho.ts";
import type { Beat } from "../draftStage.ts";
import { lightness, shade } from "../colors.ts";
import type { AnimName } from "../poses.ts";
import type { PicSlot, Room, RoomLook, RoomSpot, RoomStyle } from "./room.ts";
import {
	across,
	assemble,
	byDark,
	coachesOf,
	colorsOf,
	DAY_LOOP,
	hex,
	holds,
	legsOf,
	logoSquare,
	loopBeats,
	muted,
	saturation,
	vividOf,
	type Placed,
	type Staged,
	type Take,
	walkBeats,
} from "./stageKit.ts";

// THE FRONT OFFICE IN ITS WAR ROOM (see warroom.py for the room,
// TeamDayStage.tsx for the page), on the days its work is done there: the
// trade deadline, the draft lottery, the draft, the start of free agency. A
// long table in a conference room, its people round it on their laptops
// and phones, the head coach among them; one at the board on the end wall,
// the names up on it - every team's men on a deadline day, the draft's
// prospects and its order on draft night (those gone struck off), the free
// agents in the summer - the general manager stood on his phone; the TVs on
// the walls. The cameras round the room, in at the board, at the table. The
// same team on the same day is the same every time it is looked at.

// THE ROOM'S OWN (see warroom.py MATS): what each of it is made of, what
// gives off light of its own; the wall behind the logos, the binders, the
// caps the team's (see warLook).
const ALBEDO: Record<string, string> = {
	carpet: "#3d4046",
	wall: "#dcd9d1",
	accent: "#27384f",
	base: "#2a2b2e",
	ceilTile: "#e6e5e0",
	grid: "#c9c9c4",
	lightPanel: "#ffffff",
	downlight: "#ffffff",
	trim: "#e9e9e6",
	grille: "#b9b9b5",
	table: "#6e4a2e",
	tableEdge: "#3f2a1a",
	tableInlay: "#17181b",
	tableBase: "#2c2d31",
	chair: "#17181b",
	chairFrame: "#9da0a5",
	caster: "#101113",
	tvFrame: "#0d0e10",
	screen: "#08090b",
	panel: "#15171c",
	wallLogo: "#15171c",
	board: "#f4f5f2",
	boardFrame: "#b9bcc1",
	marker: "#1d1f24",
	credenza: "#5b3a20",
	credenzaTop: "#2b2c30",
	steel: "#b4b7bc",
	machine: "#1a1b1e",
	laptop: "#b4b7bc",
	laptopDark: "#2a2c31",
	keys: "#232428",
	sheet: "#f2f1ec",
	legal: "#e8d77a",
	binder: "#27384f",
	binderB: "#17181b",
	folder: "#d8c49a",
	phone: "#141518",
	pen: "#1c2f6b",
	bottle: "#cfe2ec",
	bottleCap: "#f1f1ee",
	cup: "#f4f3ef",
	cupLid: "#26272b",
	cap: "#27384f",
	capBrim: "#17181b",
	box: "#c9a877",
	glass: "#27323b",
	frost: "#c3ccd0",
	mullion: "#17181b",
	window: "#ffffff",
	blind: "#e3e1da",
	sill: "#d2d0c8",
	pot: "#d6d3cc",
	soil: "#2e241b",
	leaf: "#2f5a34",
	bin: "#8f8a7c",
	plate: "#e9e8e3",
};
const LAMPS = ["lightPanel", "downlight"] as const;
export const WAR_STYLE: RoomStyle = {
	albedo: ALBEDO,
	emit: {
		lightPanel: ["#fff4e4", 3],
		downlight: ["#ffeeda", 4],
		window: ["#dce9ff", 1.6],
	},
	logo: ["wallLogo"],
	fleck: ["carpet"],
	pic: ["board", "sheet"],
	screen: ["screen"],
	lamps: LAMPS,
	exposure: 1.3,
};
// After dark (the lottery, the draft): the city's lights under the shades,
// no day in at them.
export const WAR_NIGHT_STYLE: RoomStyle = {
	...WAR_STYLE,
	emit: { ...WAR_STYLE.emit, window: ["#1b2538", 0.7] },
};

// Its spots (see warroom.py SPOT_KINDS): the chairs round the table - down
// the side under the TV from the board's end, down the windows' side, the
// head at the board's end, the head at the glass - the chairs along the
// windows, the board (two places in front of it), by the TV on its cart,
// behind the chairs under the big TV, at the coffee, in at the door.
const SPOT_KINDS = [
	"chair",
	"side",
	"board",
	"tv",
	"stand",
	"coffee",
	"door",
] as const;
type SpotKind = (typeof SPOT_KINDS)[number];
const spotsOf = (room: Room) => {
	const of = (k: SpotKind) =>
		room.spots.filter((s) => SPOT_KINDS[s.kind] === k);
	return {
		chairs: of("chair"),
		side: of("side"),
		board: of("board"),
		tv: of("tv")[0],
		stand: of("stand")[0],
		coffee: of("coffee")[0],
		door: of("door")[0],
	};
};
// (Its anchors: half its length and width, how high; half the table's
// length and width, how high its top.)
const measuresOf = (room: Room) => {
	const [hx = 17, hy = 11, h = 9.5, tx = 9.5, ty = 2.6, tz = 2.5] =
		room.anchors;
	return { hx, hy, h, tx, ty, tz };
};

// WHAT THE DAY IS IN IT: the deadline's (every team's men on the board),
// the lottery's and the draft's (the prospects, the order), free agency's.
// The lottery and the draft after dark.
export type WarDay = "deadline" | "lottery" | "draft" | "freeAgency";
export const warDayOf = (kind: TeamDay["kind"]): WarDay =>
	kind === "draft"
		? "draft"
		: kind === "draftLottery" ||
			  kind === "seasonOver" ||
			  kind === "exitInterviews" ||
			  kind === "champions"
			? "lottery"
			: kind === "freeAgency" || kind === "workouts" || kind === "trainingCamp"
				? "freeAgency"
				: "deadline";
export const warNight = (day: WarDay) => day === "draft" || day === "lottery";

// What is on its board (see worker/util/teamDay.ts warBoards).
export type WarName = { name: string; pos: string };
export type WarBoards = {
	teams: {
		tid: number;
		abbrev: string;
		region: string;
		name: string;
		colors: [string, string, string];
		cid: number;
		players: WarName[];
	}[];
	prospects: WarName[];
	freeAgents: WarName[];
	picks: { round: number; pick: number; tid: number }[];
	drafted: { round: number; pick: number; tid: number; name: string }[];
	payroll: number;
	cap: number;
};
export type WarTeam = {
	tid: number;
	region?: string;
	name?: string;
	abbrev?: string;
	colors?: [string, string, string];
};
export type WarPlayer = { pid: number; name: string; pos?: string };

// ---- its pictures -----------------------------------------------------------

const FONT = `"Arial Narrow", "Roboto Condensed", sans-serif`;
const fitText = (
	g: PicPen,
	text: string,
	weight: number,
	size: number,
	most: number,
) => {
	g.font = `${weight} ${size}px ${FONT}`;
	const w = g.measureText(text).width;
	if (w > most) {
		g.font = `${weight} ${Math.max(5, Math.floor((size * most) / w))}px ${FONT}`;
	}
};
const lastOf = (name: string) => {
	const i = name.lastIndexOf(" ");
	return i < 0 ? name : name.slice(i + 1);
};
// Ink that reads on a ground.
const inkOn = (ground: string) =>
	lightness(ground) > 0.55 ? "#141518" : "#f6f6f3";

// A name on a magnet: a strip in its color, the name on it.
const tag = (
	g: PicPen,
	x: number,
	y: number,
	w: number,
	h: number,
	text: string,
	ground: string,
	ink = inkOn(ground),
	weight = 700,
) => {
	g.fillStyle = "rgba(0, 0, 0, 0.18)";
	g.fillRect(x + 1, y + 1.5, w, h);
	g.fillStyle = ground;
	g.fillRect(x, y, w, h);
	// (Its edge: a white one shows on the white board.)
	g.strokeStyle = "rgba(0, 0, 0, 0.28)";
	g.lineWidth = 1;
	g.strokeRect(x + 0.5, y + 0.5, w - 1, h - 1);
	g.fillStyle = ink;
	g.textBaseline = "middle";
	g.textAlign = "left";
	fitText(g, text, weight, Math.round(h * 0.74), w - h * 0.5);
	g.fillText(text, x + h * 0.25, y + h / 2 + 0.5);
};
// Marker, written on the board: a little off level.
const written = (
	g: PicPen,
	text: string,
	x: number,
	y: number,
	size: number,
	color: string,
	rng: () => number,
	align: "left" | "right" | "center" = "left",
) => {
	g.save();
	g.translate(x, y);
	g.rotate((rng() - 0.5) * 0.04);
	g.fillStyle = color;
	g.textAlign = align;
	g.textBaseline = "middle";
	g.font = `700 ${size}px ${FONT}`;
	g.fillText(text, 0, 0);
	g.restore();
};
// A whiteboard, wiped not quite clean.
const boardGround = (g: PicPen, s: PicSlot, rng: () => number) => {
	g.fillStyle = "#f4f5f2";
	g.fillRect(s.x, s.y, s.w, s.h);
	g.fillStyle = "rgba(120, 130, 150, 0.06)";
	for (let k = 0; k < 14; k++) {
		g.fillRect(
			s.x + rng() * s.w,
			s.y + rng() * s.h,
			s.w * (0.08 + rng() * 0.2),
			s.h * (0.02 + rng() * 0.04),
		);
	}
};
// A tag's color by where he plays: guards white, wings yellow, bigs blue
// (as boards are colored), a man of no one place gray.
const posColor = (pos: string) =>
	/^(PG|SG|G)$/.test(pos)
		? "#fbfbf8"
		: /^(SF|GF|F)$/.test(pos)
			? "#f2e27c"
			: /^(PF|C|FC)$/.test(pos)
				? "#a9d0ee"
				: "#d9dadc";
// A team's own color for a tag, and the ink on it.
const teamTag = (colors: [string, string, string] | undefined) => {
	const cs = colorsOf(colors);
	const ground = cs[0]!;
	const other = cs
		.slice(1)
		.find((c) => Math.abs(lightness(c) - lightness(ground)) > 0.3);
	return { ground, ink: other ?? inkOn(ground) };
};

// THE BOARD.
// The draft's: the prospects in columns of ten, best first, those gone
// struck off in red; the first round's order down the right, on black (its
// own picks in its color), each pick's man by it once he is taken.
const paintDraftBoard = (
	g: PicPen,
	s: PicSlot,
	boards: WarBoards,
	tid: number,
	night: boolean,
	rng: () => number,
) => {
	boardGround(g, s, rng);
	const byTid = new Map(boards.teams.map((t) => [t.tid, t]));
	const gone = new Set(boards.drafted.map((d) => d.name));
	const round1 = [
		...boards.drafted.filter((d) => d.round === 1),
		...boards.picks.filter((p) => p.round === 1),
	]
		.toSorted((a, b) => a.pick - b.pick)
		.slice(0, 30);
	const orderW = round1.length > 0 ? s.w * 0.3 : 0;
	const pad = s.w * 0.02;
	const listW = s.w - orderW - pad * (round1.length > 0 ? 3 : 2);
	const top = s.y + s.h * 0.13;
	written(
		g,
		night ? "BIG BOARD" : "BOARD",
		s.x + pad,
		s.y + s.h * 0.065,
		Math.round(s.h * 0.07),
		"#1d1f24",
		rng,
	);
	const cols = 4;
	const rows = 10;
	const cw = listW / cols;
	const rh = (s.y + s.h * 0.97 - top) / rows;
	boards.prospects.slice(0, cols * rows).forEach((p, i) => {
		const c = Math.floor(i / rows);
		const r = i % rows;
		const x = s.x + pad + c * cw;
		const y = top + r * rh;
		written(
			g,
			String(i + 1),
			x + cw * 0.07,
			y + rh * 0.45,
			Math.round(rh * 0.5),
			"#2b4aa0",
			rng,
			"right",
		);
		const tw = cw * 0.8;
		tag(
			g,
			x + cw * 0.1,
			y + rh * 0.1,
			tw,
			rh * 0.72,
			`${p.name.toUpperCase()}  ${p.pos}`,
			posColor(p.pos),
		);
		if (gone.has(p.name)) {
			g.strokeStyle = "#c22a2a";
			g.lineWidth = Math.max(2, rh * 0.12);
			g.lineCap = "round";
			g.beginPath();
			g.moveTo(x + cw * 0.08, y + rh * (0.5 + (rng() - 0.5) * 0.2));
			g.lineTo(
				x + cw * 0.08 + tw * 1.04,
				y + rh * (0.46 + (rng() - 0.5) * 0.2),
			);
			g.stroke();
		}
	});
	if (round1.length === 0) {
		return;
	}
	// The order, on black panels (as in every room: the teams in their
	// order, a man's name by each pick once it is made).
	const ox = s.x + s.w - orderW - pad;
	g.fillStyle = "#121315";
	g.fillRect(ox, s.y + s.h * 0.04, orderW, s.h * 0.93);
	const half = Math.ceil(round1.length / 2);
	const ow = orderW / 2;
	const oh = (s.h * 0.89) / half;
	round1.forEach((p, i) => {
		const c = Math.floor(i / half);
		const r = i % half;
		const x = ox + c * ow;
		const y = s.y + s.h * 0.06 + r * oh;
		const t = byTid.get(p.tid);
		const mine = p.tid === tid;
		if (mine) {
			g.fillStyle = vividOf(t?.colors);
			g.fillRect(x + 2, y, ow - 4, oh - 2);
		}
		g.fillStyle = "#f4f4f2";
		g.textBaseline = "middle";
		g.textAlign = "right";
		fitText(g, String(p.pick), 700, Math.round(oh * 0.55), ow * 0.14);
		g.fillText(String(p.pick), x + ow * 0.15, y + oh * 0.48);
		g.textAlign = "left";
		const name = "name" in p ? (p as { name: string }).name : "";
		const label = (t?.region ?? t?.abbrev ?? "").toUpperCase();
		fitText(g, label, 700, Math.round(oh * 0.5), ow * (name ? 0.42 : 0.78));
		g.fillStyle = mine ? inkOn(vividOf(t?.colors)) : "#f4f4f2";
		g.fillText(label, x + ow * 0.19, y + oh * 0.48);
		if (name) {
			tag(
				g,
				x + ow * 0.62,
				y + oh * 0.12,
				ow * 0.36,
				oh * 0.68,
				name.toUpperCase(),
				"#f4f4f2",
			);
		}
	});
};

// The deadline's: every team's men under its name, in its colors - the
// conferences a row each.
const paintLeagueBoard = (
	g: PicPen,
	s: PicSlot,
	boards: WarBoards,
	tid: number,
	rng: () => number,
) => {
	boardGround(g, s, rng);
	const confs = [...new Set(boards.teams.map((t) => t.cid))].toSorted(
		(a, b) => a - b,
	);
	const rows: WarBoards["teams"][] = [];
	for (const cid of confs) {
		const ts = boards.teams
			.filter((t) => t.cid === cid)
			.toSorted((a, b) => a.region.localeCompare(b.region));
		// (Never more than 16 to a row.)
		for (let k = 0; k < ts.length; k += 16) {
			rows.push(ts.slice(k, k + 16));
		}
	}
	if (rows.length === 0) {
		return;
	}
	const pad = s.w * 0.012;
	const rowH = (s.h - pad * (rows.length + 1)) / rows.length;
	const most = Math.max(...rows.map((r) => r.length));
	const cw = (s.w - pad * 2) / most;
	rows.forEach((row, ri) => {
		const y0 = s.y + pad + ri * (rowH + pad);
		row.forEach((t, ci) => {
			const x = s.x + pad + ci * cw;
			const { ground, ink } = teamTag(t.colors);
			const hh = rowH * 0.1;
			tag(g, x + cw * 0.04, y0, cw * 0.92, hh, t.abbrev, ground, ink, 800);
			if (t.tid === tid) {
				g.strokeStyle = "#c22a2a";
				g.lineWidth = 2;
				g.strokeRect(x + cw * 0.01, y0 - 2, cw * 0.98, rowH + 2);
			}
			const n = Math.min(t.players.length, 15);
			const lh = (rowH - hh * 1.2) / 15;
			for (let k = 0; k < n; k++) {
				const p = t.players[k]!;
				tag(
					g,
					x + cw * 0.06,
					y0 + hh * 1.2 + k * lh,
					cw * 0.88,
					lh * 0.84,
					p.name.toUpperCase(),
					k < 5 ? "#fbfbf8" : "#e7e7e3",
				);
			}
		});
	});
};

// Free agency's: its own men by where they play on the left, under what it
// is paying and the cap; the best still out there down the right.
const POSITIONS = ["PG", "SG", "SF", "PF", "C"] as const;
const slotOf = (pos: string | undefined) =>
	pos === "PG"
		? 0
		: pos === "SG" || pos === "G"
			? 1
			: pos === "SF" || pos === "GF"
				? 2
				: pos === "PF" || pos === "F"
					? 3
					: 4;
const money = (thousands: number) => `$${(thousands / 1000).toFixed(1)}M`;
const paintSummerBoard = (
	g: PicPen,
	s: PicSlot,
	boards: WarBoards,
	players: WarPlayer[],
	rng: () => number,
) => {
	boardGround(g, s, rng);
	const pad = s.w * 0.02;
	const leftW = s.w * 0.46;
	const head = s.h * 0.07;
	written(
		g,
		`${money(boards.payroll)} / ${money(boards.cap)}`,
		s.x + pad,
		s.y + head,
		Math.round(s.h * 0.07),
		boards.payroll > boards.cap ? "#c22a2a" : "#1f7a3a",
		rng,
	);
	const cw = (leftW - pad) / POSITIONS.length;
	const top = s.y + s.h * 0.2;
	POSITIONS.forEach((p, i) =>
		written(
			g,
			p,
			s.x + pad + cw * (i + 0.5),
			top - s.h * 0.04,
			Math.round(s.h * 0.055),
			"#1d1f24",
			rng,
			"center",
		),
	);
	const filled = POSITIONS.map(() => 0);
	const rh = (s.y + s.h * 0.97 - top) / 6;
	for (const p of players) {
		const c = slotOf(p.pos);
		const r = filled[c]!++;
		if (r >= 6) {
			continue;
		}
		tag(
			g,
			s.x + pad + c * cw + cw * 0.05,
			top + r * rh,
			cw * 0.9,
			rh * 0.72,
			lastOf(p.name).toUpperCase(),
			posColor(p.pos ?? ""),
		);
	}
	// (A line down the board between.)
	g.strokeStyle = "#1d1f24";
	g.lineWidth = 2;
	g.beginPath();
	g.moveTo(s.x + leftW + pad * 0.5, s.y + s.h * 0.05);
	g.lineTo(s.x + leftW + pad * 0.5 + (rng() - 0.5) * 4, s.y + s.h * 0.95);
	g.stroke();
	const rx = s.x + leftW + pad * 1.5;
	const rw = s.x + s.w - pad - rx;
	written(g, "FA", rx, s.y + head, Math.round(s.h * 0.07), "#1d1f24", rng);
	const cols = 3;
	const rows = 12;
	const fw = rw / cols;
	const fh = (s.y + s.h * 0.97 - top) / rows;
	boards.freeAgents.slice(0, cols * rows).forEach((p, i) => {
		const c = Math.floor(i / rows);
		const r = i % rows;
		const x = rx + c * fw;
		const y = top + r * fh;
		written(
			g,
			String(i + 1),
			x + fw * 0.1,
			y + fh * 0.4,
			Math.round(fh * 0.5),
			"#2b4aa0",
			rng,
			"right",
		);
		tag(
			g,
			x + fw * 0.13,
			y + fh * 0.06,
			fw * 0.83,
			fh * 0.74,
			`${p.name.toUpperCase()}  ${p.pos}`,
			posColor(p.pos),
		);
	});
};

// THE TVS. The big one on the wall: the team's logo, as it is left; the
// one on its cart, the day's own picture.
const paintLogoScreen = (
	g: PicPen,
	s: PicSlot,
	logo: PicCanvas | undefined,
	ground: string,
) => {
	const grad = g.createLinearGradient(s.x, s.y, s.x + s.w, s.y + s.h);
	grad.addColorStop(0, hex(shade(ground, 0.12)));
	grad.addColorStop(1, hex(shade(ground, -0.5)));
	g.fillStyle = grad;
	g.fillRect(s.x, s.y, s.w, s.h);
	if (logo) {
		const k = (s.h * 0.66) / Math.max(logo.width, logo.height);
		g.drawImage(
			logo,
			s.x + s.w / 2 - (logo.width * k) / 2,
			s.y + s.h / 2 - (logo.height * k) / 2,
			logo.width * k,
			logo.height * k,
		);
	}
};
// The day's: a title on a bar in the colors of whoever it is about, a list
// under it (the pick on the clock and whose it is; the best still out
// there).
const paintDayScreen = (
	g: PicPen,
	s: PicSlot,
	day: WarDay,
	boards: WarBoards,
	team: WarTeam,
) => {
	const grad = g.createLinearGradient(s.x, s.y, s.x, s.y + s.h);
	grad.addColorStop(0, "#14203a");
	grad.addColorStop(1, "#070b14");
	g.fillStyle = grad;
	g.fillRect(s.x, s.y, s.w, s.h);
	const byTid = new Map(boards.teams.map((t) => [t.tid, t]));
	const onClock = day === "draft" ? boards.picks[0] : undefined;
	const about = onClock ? byTid.get(onClock.tid) : undefined;
	const colors = about?.colors ?? team.colors;
	const { ground, ink } = teamTag(colors);
	const title =
		day === "draft"
			? "THE DRAFT"
			: day === "lottery"
				? "DRAFT LOTTERY"
				: day === "freeAgency"
					? "FREE AGENCY"
					: "TRADE DEADLINE";
	g.fillStyle = ground;
	g.fillRect(s.x, s.y + s.h * 0.08, s.w, s.h * 0.2);
	g.fillStyle = ink;
	g.textBaseline = "middle";
	g.textAlign = "left";
	fitText(g, title, 800, Math.round(s.h * 0.13), s.w * 0.9);
	g.fillText(title, s.x + s.w * 0.05, s.y + s.h * 0.185);
	g.fillStyle = "#f2f3f5";
	if (onClock && about) {
		g.font = `700 ${Math.round(s.h * 0.09)}px ${FONT}`;
		g.fillText(
			`ROUND ${onClock.round}  ·  PICK ${onClock.pick}`,
			s.x + s.w * 0.05,
			s.y + s.h * 0.42,
		);
		fitText(
			g,
			`${about.region} ${about.name}`.toUpperCase(),
			800,
			Math.round(s.h * 0.16),
			s.w * 0.9,
		);
		g.fillText(
			`${about.region} ${about.name}`.toUpperCase(),
			s.x + s.w * 0.05,
			s.y + s.h * 0.62,
		);
		g.fillStyle = ground;
		g.fillRect(s.x, s.y + s.h * 0.8, s.w, s.h * 0.08);
		return;
	}
	const list =
		day === "freeAgency"
			? boards.freeAgents
			: day === "deadline"
				? []
				: boards.prospects;
	const rows = list.slice(0, 5);
	if (rows.length === 0) {
		// (The deadline: who it is, and the day.)
		fitText(
			g,
			`${team.region ?? ""} ${team.name ?? ""}`.toUpperCase(),
			800,
			Math.round(s.h * 0.14),
			s.w * 0.9,
		);
		g.fillText(
			`${team.region ?? ""} ${team.name ?? ""}`.toUpperCase(),
			s.x + s.w * 0.05,
			s.y + s.h * 0.5,
		);
		g.font = `700 ${Math.round(s.h * 0.08)}px ${FONT}`;
		g.fillStyle = "#c9cdd6";
		g.fillText("TODAY  3 PM", s.x + s.w * 0.05, s.y + s.h * 0.68);
		return;
	}
	const rh = (s.h * 0.6) / 5;
	rows.forEach((p, i) => {
		const y = s.y + s.h * 0.36 + i * rh;
		g.fillStyle =
			i % 2 ? "rgba(255, 255, 255, 0.04)" : "rgba(255, 255, 255, 0.09)";
		g.fillRect(s.x + s.w * 0.04, y, s.w * 0.92, rh * 0.9);
		g.fillStyle = "#f2f3f5";
		g.font = `700 ${Math.round(rh * 0.56)}px ${FONT}`;
		g.textAlign = "left";
		g.fillText(String(i + 1), s.x + s.w * 0.07, y + rh * 0.47);
		g.fillText(p.name.toUpperCase(), s.x + s.w * 0.16, y + rh * 0.47);
		g.textAlign = "right";
		g.fillStyle = "#aab2c2";
		g.fillText(p.pos, s.x + s.w * 0.92, y + rh * 0.47);
	});
};
// The laptops: a spreadsheet, its header in the team's color.
const paintLaptop = (
	g: PicPen,
	s: PicSlot,
	color: string,
	rng: () => number,
) => {
	g.fillStyle = "#f7f8fa";
	g.fillRect(s.x, s.y, s.w, s.h);
	g.fillStyle = color;
	g.fillRect(s.x, s.y, s.w, s.h * 0.1);
	g.fillStyle = "#dfe3ea";
	g.fillRect(s.x, s.y + s.h * 0.1, s.w, s.h * 0.07);
	const rows = 13;
	const rh = (s.h * 0.83) / rows;
	for (let r = 0; r < rows; r++) {
		const y = s.y + s.h * 0.17 + r * rh;
		g.fillStyle = r % 2 ? "#eef1f5" : "#f7f8fa";
		g.fillRect(s.x, y, s.w, rh);
		for (let c = 0; c < 6; c++) {
			const x = s.x + s.w * (0.02 + c * 0.165);
			g.fillStyle = c === 0 ? "#4a4f59" : "#8a909b";
			g.fillRect(
				x,
				y + rh * 0.3,
				s.w * (c === 0 ? 0.13 : 0.04 + rng() * 0.06),
				rh * 0.4,
			);
		}
	}
};
// A printed sheet: a title, a table of figures.
const paintSheet = (g: PicPen, s: PicSlot, rng: () => number) => {
	g.fillStyle = "#f6f5f0";
	g.fillRect(s.x, s.y, s.w, s.h);
	g.fillStyle = "#2a2c31";
	g.fillRect(s.x + s.w * 0.08, s.y + s.h * 0.06, s.w * 0.5, s.h * 0.035);
	g.fillRect(s.x + s.w * 0.08, s.y + s.h * 0.12, s.w * 0.84, s.h * 0.012);
	const rows = 26;
	const rh = (s.h * 0.78) / rows;
	for (let r = 0; r < rows; r++) {
		const y = s.y + s.h * 0.15 + r * rh;
		g.fillStyle = "#6a6e76";
		g.fillRect(
			s.x + s.w * 0.08,
			y + rh * 0.3,
			s.w * (0.18 + rng() * 0.1),
			rh * 0.36,
		);
		for (let c = 0; c < 5; c++) {
			g.fillRect(
				s.x + s.w * (0.42 + c * 0.1),
				y + rh * 0.3,
				s.w * 0.05,
				rh * 0.36,
			);
		}
	}
};

// WHAT A SEASON BEFORE ITS TIME HAD NONE OF (see warroom.py): laptops
// before 1995, flat TVs before 2000 (a tube TV on the cart instead), the
// phones on the table before 2007 - each a group of the room's.
export const LAPTOPS_FROM = 1995;
export const FLAT_TVS_FROM = 2000;
export const PHONES_FROM = 2007;
const LAPTOPS = 3;
const WALL_TV = 4;
const CART_TV = 5;
const OLD_TV = 6;
const PHONES = 7;
export const warHidden = (day: WarDay, season?: number) => {
	const before = (year: number) => season !== undefined && season < year;
	const out = [
		// (The caps on draft night only; the pizza on draft night and the
		// deadline's.)
		...(day === "draft" ? [] : [1]),
		...(day === "draft" || day === "deadline" ? [] : [2]),
		...(before(LAPTOPS_FROM) ? [LAPTOPS] : []),
		...(before(FLAT_TVS_FROM) ? [WALL_TV, CART_TV] : [OLD_TV]),
		...(before(PHONES_FROM) ? [PHONES] : []),
	];
	return out.reduce((sum, g) => sum + 2 ** (g - 1), 0);
};

export const warLook = ({
	room,
	team,
	players,
	boards,
	logo,
	day,
	season,
	seed,
}: {
	room: Room;
	team: WarTeam;
	players: WarPlayer[];
	boards: WarBoards | undefined;
	logo: PicCanvas | undefined;
	day: WarDay;
	season?: number;
	seed: string;
}): RoomLook => {
	const dark = byDark(team.colors);
	// The wall behind the logos in its darkest color, deep (charcoal for
	// black or a light team); its logo on dark panels; the binders and the
	// caps its own.
	let accent = dark[0]!;
	if (lightness(accent) < 0.05 || lightness(accent) > 0.4) {
		accent = "#3a3d44";
	} else {
		accent = hex(shade(muted(accent, 0.25), -0.15));
	}
	const vivid = vividOf(team.colors);
	const cap = colorsOf(team.colors)[0]!;
	const brim = colorsOf(team.colors).find(
		(c) => Math.abs(lightness(c) - lightness(cap)) > 0.2,
	);
	const binder = saturation(vivid) > 0.3 ? hex(shade(vivid, -0.15)) : accent;
	const look: RoomLook = {
		colors: {
			accent,
			binder,
			cap,
			capBrim: brim ?? hex(shade(cap, -0.4)),
		},
		// (The day, in at the windows: none after dark.)
		cove: warNight(day) ? "#000000" : "#eef4ff",
		hide: warHidden(day, season),
	};
	const square = logoSquare(logo, 512, 0.84);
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
	const rng = makeCourtRng(`war|pic|${seed}|${day}`);
	for (const s of room.slots) {
		if (s.kind === "board") {
			if (!boards) {
				boardGround(g, s, rng);
			} else if (day === "deadline") {
				paintLeagueBoard(g, s, boards, team.tid, rng);
			} else if (day === "freeAgency") {
				paintSummerBoard(g, s, boards, players, rng);
			} else {
				paintDraftBoard(g, s, boards, team.tid, warNight(day), rng);
			}
		} else if (s.kind === "screen") {
			if (s.index === 0) {
				paintLogoScreen(g, s, logo, dark[0]!);
			} else if (s.index === 1 || s.index === 3) {
				if (boards) {
					paintDayScreen(g, s, day, boards, team);
				} else {
					paintLogoScreen(g, s, logo, dark[0]!);
				}
			} else {
				paintLaptop(g, s, vivid, rng);
			}
		} else if (s.kind === "sheet") {
			paintSheet(g, s, rng);
		}
	}
	look.pic = pic;
	return look;
};

// ---- its people -------------------------------------------------------------

// THE FRONT OFFICE: the general manager, his assistants, scouts, the
// numbers men - in shirts and trousers, polos and quarter-zips in the
// team's colors, a jacket or two; a woman or two among them.
const SHIRTS = [
	"#f2f2ee",
	"#f2f2ee",
	"#cfdcec",
	"#d9dadd",
	"#1f2a44",
	"#e6e1d6",
];
const TROUSERS = [
	"#b39f78",
	"#2f3137",
	"#1f2633",
	"#6a6d73",
	"#17181b",
	"#3d3a33",
];
const JACKETS = ["#1d2538", "#2b2e35", "#3a3f4a", "#24262c", "#4a4d55"];
const TIES = ["#6b1f2a", "#1e2c52", "#9aa0a8", "#2f5d4a", "#141416"];
const SHOES = ["#141416", "#141416", "#3b2618", "#4a3020"];
export const FRONT_PID = -61;
export const frontOffice = (team: WarTeam, n: number): CrewMember[] => {
	const key = `${team.region ?? ""}|${team.name ?? team.abbrev ?? ""}`;
	const colors = colorsOf(team.colors);
	const dark = byDark(team.colors)[0]!;
	const vivid = vividOf(team.colors);
	const teamTop = () =>
		lightness(dark) > 0.45 || lightness(dark) < 0.05 ? "#1d1f24" : dark;
	return Array.from({ length: n }, (_, k): CrewMember => {
		const r = makeCourtRng(`front|${key}|${k}`);
		const pick = <T>(xs: readonly T[]) => xs[Math.floor(r() * xs.length)]!;
		const female = k > 0 && r() < 0.16;
		const roll = r();
		const pants = pick(TROUSERS);
		let worn: CrewMember["dress"];
		if (k === 0 || roll < 0.12) {
			// A jacket over his shirt, a tie or not (the general manager's
			// is on).
			const shirt = pick(SHIRTS.slice(0, 4));
			worn = dress(
				pick(JACKETS),
				pick(TROUSERS.slice(1, 5)),
				{
					sleeves: "long",
					shirt,
					...(k === 0 || r() < 0.4 ? { tie: pick(TIES) } : {}),
					trousers: true,
				},
				pick(SHOES),
			);
		} else if (roll < 0.47) {
			// His shirt, its sleeves down.
			worn = dress(
				pick(SHIRTS),
				pants,
				{
					sleeves: "long",
					plain: true,
					trousers: true,
				},
				pick(SHOES),
			);
		} else if (roll < 0.72) {
			// A polo: the team's, black or white.
			const top = pick([teamTop(), teamTop(), "#17181b", "#f2f2ee", vivid]);
			worn = dress(
				top,
				pants,
				{
					sleeves: "short",
					plain: true,
					trousers: true,
				},
				pick(["#141416", "#ecebe8", "#3b2618"]),
			);
		} else {
			// The team's quarter-zip.
			const top = pick([
				teamTop(),
				"#17181b",
				"#1f2a44",
				hex(shade(vivid, -0.1)),
			]);
			worn = dress(
				top,
				pants,
				{
					sleeves: "long",
					trousers: true,
				},
				pick(SHOES),
				colors[1] ?? top,
			);
		}
		return {
			pid: FRONT_PID - k,
			role: "staff",
			team: 1,
			hgt: female ? 63 + r() * 7 : 68 + r() * 9,
			weight: female ? 125 + r() * 45 : 165 + r() * 70,
			face: faceFor(`front|${key}|${k}`, female),
			dress: worn,
		};
	});
};

// Sat in a chair: his hips this high over its seat, a little behind its
// middle.
const HIPS_OVER = 0.22;
const HIPS_BACK = 0.1;
const dirOf = (s: RoomSpot) => ({ x: Math.cos(s.angle), y: Math.sin(s.angle) });
type Pt = { x: number; y: number };
const off = (s: Pt, d: Pt, k: number): Pt => ({
	x: s.x + d.x * k,
	y: s.y + d.y * k,
});

// What one does at the table, round the minute: on his laptop or his phone
// (his head down over his hands), talking, listening, back in his chair.
const SIT_LOOPS: [AnimName, number][][] = [
	[
		["planePhone", 18_000],
		["sitTalk", 6000],
		["planePhone", 20_000],
		["sitListen", 16_000],
	],
	[
		["sitListen", 15_000],
		["sitTalk", 7000],
		["sitListen", 22_000],
		["planePhone", 16_000],
	],
	[
		["sitTalk", 9000],
		["sitListen", 12_000],
		["sitTalk", 6000],
		["planeRest", 18_000],
		["sitListen", 15_000],
	],
	[
		["planePhone", 26_000],
		["sitListen", 10_000],
		["sitTalk", 5000],
		["planePhone", 19_000],
	],
	[
		["tableSit", 14_000],
		["sitTalk", 8000],
		["sitLaugh", 2500],
		["sitListen", 17_500],
		["tableSit", 18_000],
	],
];
// One of them has another team on the phone: it to his ear, then to the table
// with what they said.
const ON_THE_PHONE: [AnimName, number][] = [
	["sitCall", 24_000],
	["sitTalk", 8000],
	["sitListen", 12_000],
	["planePhone", 16_000],
];
// THE PICK IS IN, on draft night: the room clapping it, from this far round
// the minute to that.
const CLAP_FROM = 37_500;
const CLAP_TO = 41_500;
// His loop with the clap in it (round the minute, each step cut where it
// comes).
const withClap = (
	steps: [AnimName, number][],
	clap: AnimName,
): [AnimName, number][] => {
	const total = steps.reduce((a, [, ms]) => a + ms, 0);
	const k = DAY_LOOP / total;
	const out: [AnimName, number][] = [];
	let t = 0;
	for (const [anim, ms0] of steps) {
		const t0 = t;
		const t1 = t + ms0 * k;
		t = t1;
		const cut = (a: number, b: number) => {
			if (b - a > 1) {
				out.push([anim, b - a]);
			}
		};
		if (t1 <= CLAP_FROM || t0 >= CLAP_TO) {
			cut(t0, t1);
			continue;
		}
		cut(t0, CLAP_FROM);
		if (t0 <= CLAP_FROM) {
			out.push([clap, CLAP_TO - CLAP_FROM]);
		}
		cut(Math.max(t0, CLAP_TO), t1);
	}
	return out;
};

// THE GENERAL MANAGER'S MINUTE (seconds): on the phone this long before he
// goes to the board, and this long at it.
const GM_GOES = 11;
const GM_THERE = 17;

export const stageWarRoom = ({
	room,
	team,
	day,
	seed,
}: {
	room: Room;
	team: WarTeam;
	day: WarDay;
	seed: string;
}): Staged => {
	const rng = makeCourtRng(`war|${seed}|${day}`);
	const sp = spotsOf(room);
	const { hx, hy } = measuresOf(room);
	const draft = day === "draft";
	// HOW MANY ARE IN: the most on draft night.
	const n =
		(draft ? 11 : day === "lottery" ? 7 : day === "deadline" ? 9 : 8) +
		Math.floor(rng() * 2);
	const staff = frontOffice(team, n);
	const coach = coachesOf(team, 0)[0]!;
	const cast = [coach, ...staff];
	const placed: Placed[] = [];
	const clapping = (steps: [AnimName, number][], sat: boolean) =>
		draft ? withClap(steps, sat ? "tableClap" : "clap") : steps;

	// THE GENERAL MANAGER: on his phone, stood - at the window end of the
	// room, by the TV on its cart; on draft night at the head of the table,
	// the phone to the league on it in front of him.
	const gm = staff[0]!;
	const free = sp.chairs.map((_, i) => i);
	const take = (i: number) => {
		const k = free.indexOf(i);
		if (k >= 0) {
			free.splice(k, 1);
		}
	};
	const sit = (pid: number, i: number, steps: [AnimName, number][]) => {
		const c = sp.chairs[i];
		if (!c) {
			return;
		}
		take(i);
		const ss = clapping(steps, true);
		placed.push({
			pid,
			beats: loopBeats(off(c, dirOf(c), -HIPS_BACK), c.angle, ss),
			anim: ss[0]![0],
			hips: c.z + HIPS_OVER,
		});
	};
	const stand = (
		pid: number,
		at: Pt,
		yaw: number,
		steps: [AnimName, number][],
	) => {
		const ss = clapping(steps, false);
		placed.push({ pid, beats: loopBeats(at, yaw, ss), anim: ss[0]![0] });
	};
	// (The head at the board's end, and at the glass's: the last two
	// chairs, in warroom.py's order. Nobody at the glass's: the camera down
	// the table is over it.)
	const HEAD = 12;
	take(13);
	let gmStood: Pt | undefined;
	if (draft || !sp.stand) {
		sit(gm.pid, HEAD, [
			["sitTalk", 10_000],
			["planePhone", 14_000],
			["sitListen", 12_000],
			["sitTalk", 8000],
			["sitListen", 16_000],
		]);
	} else {
		const at = sp.stand;
		gmStood = at;
		const yaw = at.angle - 0.3;
		const by = sp.board[1];
		if (by) {
			// (Off the phone, down behind the chairs to the board to hear it
			// said there, and back on the phone.)
			const here: Pt = { x: at.x, y: at.y };
			const there = { x: by.x + 1.6, y: by.y - 1.4 };
			const way = [here, { x: -hx + 5, y: at.y }, there];
			const go = legsOf(way, "easy");
			const back = legsOf(way.toReversed(), "easy");
			const off = [...go, ...back].reduce((s, l) => s + l.s, 0);
			const left = DAY_LOOP / 1000 - GM_GOES - GM_THERE - off;
			const beats = walkBeats([
				...holds(here, yaw, GM_GOES, [["standPhone", 1]]),
				...go,
				...holds(there, Math.PI - 0.5, GM_THERE, [
					["crossed", 4],
					["talk", 4],
					["hips", 6],
					["talk", 3],
				]),
				...back,
				...holds(here, yaw, left, [["standPhone", 1]]),
			]);
			placed.push({ pid: gm.pid, beats, anim: "standPhone" });
		} else {
			stand(gm.pid, at, yaw, [
				["standPhone", 16_000],
				["talk", 9000],
				["standPhone", 14_000],
				["hips", 6000],
				["standPhone", 15_000],
			]);
		}
	}

	// ONE AT THE BOARD: turned to it, moving the names, and round to the
	// room to say why.
	const [b0, b1] = sp.board;
	const boardMan = staff[1];
	if (boardMan && b0) {
		const room0 = b0.angle + Math.PI;
		const steps: [AnimName, number][] = [
			["easy", 9000],
			["talk", 7000],
			["crossed", 8000],
			["talk", 6000],
			["easy", 7000],
			["point", 2500],
			["crossed", 20_500],
		];
		// (To the board for the first and the fifth, the room for the
		// rest.)
		const ss = clapping(steps, false);
		let t = 0;
		const total = ss.reduce((a, [, ms]) => a + ms, 0);
		const beats: Beat[] = ss.map(([anim, ms], i) => {
			const b: Beat = {
				t0: t,
				t1: t + (ms / total) * DAY_LOOP,
				at: b0,
				yaw: anim === "easy" ? b0.angle : room0 + (i % 2 ? 0.25 : -0.15),
				anim,
			};
			t = b.t1;
			return b;
		});
		placed.push({ pid: boardMan.pid, beats, anim: "easy" });
	}
	// (Another stood by him on draft night, arms folded, at the board's
	// other end.)
	const second = draft ? staff[2] : undefined;
	if (second && b1) {
		stand(second.pid, b1, b1.angle + Math.PI - 0.5, [
			["crossed", 22_000],
			["hips", 9000],
			["crossed", 29_000],
		]);
	}

	// THE REST round the table: the head coach among them, on the side
	// under the TV; chairs left empty as they would be.
	const sitters = staff.slice(draft ? 3 : 2);
	const order = free
		.filter((i) => i !== HEAD)
		.map((i) => ({ i, r: rng() }))
		.toSorted((a, b) => a.r - b.r)
		.map(({ i }) => i);
	// (The coach: the side under the TV, nearer the middle.)
	const coachChair =
		order.find((i) => i < 6 && Math.abs(sp.chairs[i]!.x) < 5) ?? order[0];
	if (coachChair !== undefined) {
		sit(
			coach.pid,
			coachChair,
			SIT_LOOPS[Math.floor(rng() * SIT_LOOPS.length)]!,
		);
	}
	let k = 0;
	for (const m of sitters) {
		const i = order.find((j) => free.includes(j) && j !== HEAD);
		if (i === undefined) {
			// (No chair left at the table: one along the windows.)
			const s = sp.side[k++];
			if (s) {
				const steps = SIT_LOOPS[0]!;
				const ss = clapping(steps, true);
				placed.push({
					pid: m.pid,
					beats: loopBeats(off(s, dirOf(s), -HIPS_BACK), s.angle, ss),
					anim: ss[0]![0],
					hips: s.z + HIPS_OVER,
				});
			}
			continue;
		}
		const steps = SIT_LOOPS[Math.floor(rng() * SIT_LOOPS.length)]!;
		sit(m.pid, i, m === sitters[0] ? ON_THE_PHONE : steps);
	}

	// THE CAMERAS round the minute: the room from a corner; in at the board
	// and whoever is at it; in on one of them at the table, from across it;
	// down the table from the glass; the TV's wall from the windows; the
	// general manager on his phone. (Each from wherever nobody is in its
	// way - see clearest.)
	const shots: Take[] = [
		{
			ms: 13_000,
			cam: [
				across(
					{ x: hx - 1.8, y: hy - 1.7, z: 6.8 },
					{ x: hx - 3.2, y: hy - 1.9, z: 6.6 },
					{ x: -5, y: -2.5, z: 3.0 },
					27,
					24,
				),
				across(
					{ x: -hx + 1.4, y: hy - 1.8, z: 6.8 },
					{ x: -hx + 2.8, y: hy - 2.0, z: 6.6 },
					{ x: 5, y: -2.5, z: 3.0 },
					27,
					24,
				),
			],
		},
	];
	if (b0) {
		const look = { x: b0.x - 1.2, y: (b0.y + (b1?.y ?? b0.y)) / 2, z: 4.6 };
		// (From down either side, past the end of the table; from further
		// back, over their heads.)
		shots.push({
			ms: 11_000,
			cam: [
				...[1, -1].map((side) =>
					across(
						{ x: -9.4, y: side * (hy - 2.6), z: 5.6 },
						{ x: -10.4, y: side * (hy - 3.0), z: 5.5 },
						look,
						15,
						13,
					),
				),
				...[1, -1].map((side) =>
					across(
						{ x: -1, y: side * 6.4, z: 6.6 },
						{ x: -2.6, y: side * 5.8, z: 6.5 },
						look,
						17,
						14.5,
					),
				),
			],
		});
	}
	// (In on whoever at the table has the most room round him.)
	const sat = placed.filter((m) => m.hips !== undefined);
	const upright = placed.filter((m) => m.hips === undefined);
	const roomRound = (m: Placed) => {
		const at = m.beats[0]!.at;
		return Math.min(
			99,
			...upright.map((u) =>
				Math.hypot(u.beats[0]!.at.x - at.x, u.beats[0]!.at.y - at.y),
			),
		);
	};
	const closeOn = (m: Placed, side: number) => {
		const at = m.beats[0]!.at;
		const yaw = m.beats[0]!.yaw;
		const n = { x: Math.cos(yaw), y: Math.sin(yaw) };
		const d = { x: -n.y, y: n.x };
		return across(
			{
				x: at.x + n.x * 8.6 + d.x * 1.6 * side,
				y: at.y + n.y * 8.6 + d.y * 1.6 * side,
				z: 5.1,
			},
			{
				x: at.x + n.x * 8.0 + d.x * 0.8 * side,
				y: at.y + n.y * 8.0 + d.y * 0.8 * side,
				z: 5.0,
			},
			{ x: at.x + n.x * 0.3, y: at.y + n.y * 0.3, z: 3.9 },
			7.2,
			6.2,
		);
	};
	const close = sat
		.filter((m) => Math.abs(m.beats[0]!.at.y) > 1)
		.toSorted((a, b) => roomRound(b) - roomRound(a))
		.slice(0, 3)
		.flatMap((m) => [closeOn(m, 1), closeOn(m, -1)]);
	if (close.length > 0) {
		shots.push({ ms: 10_000, cam: close });
	}
	shots.push(
		{
			// (Over the head of the table, or from either corner by the
			// glass - nobody sat in the way.)
			ms: 12_000,
			cam: [
				across(
					{ x: hx - 0.8, y: 0.8, z: 6.6 },
					{ x: hx - 1.8, y: -0.5, z: 6.4 },
					{ x: -hx * 0.6, y: 0, z: 3.0 },
					15,
					13,
				),
				...[1, -1].map((side) =>
					across(
						{ x: hx - 1.2, y: side * 6.2, z: 5.6 },
						{ x: hx - 2.4, y: side * 5.6, z: 5.5 },
						{ x: -hx * 0.55, y: -side * 1.2, z: 3.0 },
						16,
						14,
					),
				),
			],
		},
		{
			ms: 7000,
			cam: [-4.5, 5].map((x) =>
				across(
					{ x, y: hy - 1.4, z: 5.6 },
					{ x: x + 1.5, y: hy - 1.6, z: 5.5 },
					{ x: x * -0.4 - 3, y: -hy, z: 5.0 },
					21,
					19,
				),
			),
		},
	);
	if (gmStood) {
		const g0 = gmStood;
		shots.push({
			ms: 7000,
			// (From in front of him, over the chairs between: he is turned
			// to the table.)
			cam: [2.6, -2.2, 5.5].map((dx) =>
				across(
					{ x: g0.x + dx, y: -1.6, z: 5.4 },
					{ x: g0.x + dx * 0.8, y: -2.0, z: 5.3 },
					{ x: g0.x, y: g0.y, z: 4.7 },
					7.5,
					6.5,
				),
			),
		});
	} else if (close.length > 2) {
		shots.push({ ms: 7000, cam: close.slice(2) });
	}
	return assemble({ placed, cast, shots, walls: room });
};

// (The draft night's moment, where it is round the minute: for the tests.)
export const WAR_CLAP = [CLAP_FROM, CLAP_TO] as const;
