import { type PicCanvas, makeCanvas, pen2d } from "./canvases.ts";
import { cutPaint } from "./cut.ts";
import { makeCourtRng } from "../courtRng.ts";
import {
	type ArenaTeam,
	CLAP_SHARE,
	clothes,
	COLOR_OUT_SHARE,
	colorOutOf,
	drawFan,
	type Fan,
	JACKETS,
	JERSEY_SHARE,
	PANTS,
	SKINS,
	teamColor,
} from "./arena.ts";
import { barnStudents } from "./barnStudents.ts";
import type { Bowl } from "./bowlData.ts";
import { FAN_PARTS, FAN_SHEET } from "./bowlFanModels.ts";
import { FAN_SHOES, fanHair, fanModelOf } from "./fanPictures.ts";
import type { CrowdFace } from "./crowdFaces.ts";
import { COURT_W } from "./geometry.ts";
import {
	clapShare,
	type HouseNight,
	houseEnergy,
	houseFill,
	phoneShare,
	riseShare,
} from "./houseNight.ts";

// THE CROWD IN THE BOWL'S SEATS (see bowlData.ts): today's fans - the same
// way of drawing each, the same share of them in the home colors, on their
// feet after a big play, clapping along, a playoff color-out - each sat in
// a seat of the bowl, in the light there, and the seats empty that nobody
// bought.
//
// Not a fan a seat painted: a few hundred of them, each painted five ways
// (sat, up with his arms high, up waving, sat clapping, up and still - arms
// down, or hands on his head) into one picture
// (see FanPool), and each seat given one of them - who he is, how badly he
// wants his seat (see takenAt), how soon he gets up.

// Each fan's picture: this many feet across (his arms out, a towel), this
// tall, the bottom of his seat this far up from its foot - at so many px a
// foot.
export const FAN_CELL = { w: 5, h: 6.6, seat: 0.3, px: 10 } as const;
// How many fans (a few times the faces there are to give them: see
// crowdFaces).
const POOL = 114;
// The ways each is painted, in this order down the picture.
export const FAN_POSES = ["sat", "up", "wave", "clap", "still"] as const;
// The picture: this many fans across it.
const COLS = 32;

export type FanPool = {
	// The fans painted (see drawFan): made the first time it is wanted -
	// only if the people rendered in Blender can't be drawn (see
	// bowlFanModels.ts, fanPalette), or till they are put together - and
	// let go of once they are (see bowlGl.ts paint): 12 MB of a phone's
	// page held all game, never drawn from. Painted again if it is ever
	// wanted again.
	atlas: PicCanvas;
	letGoOfAtlas: () => void;
	// Whether this is the crowd the building is put up with for the last
	// time at this game's start: with the crowd's faces in it (see
	// crowdFaces.ts) - not the one shown till they are, the building put up
	// again with them (see Court3D.tsx). What the people rendered in Blender
	// are put together from is let go of once this one is (see bowlGl.ts
	// bakedOf).
	last: boolean;
	n: number;
	cols: number;
	rows: number;
	// Each fan as one of the people rendered in Blender, in his colors.
	palette?: Uint8Array;
};

// Who is in a seat, four numbers to it: which fan (0..n-1), how badly he
// wants it, how soon he gets up (65535: he never does), and two flags -
// which stands he is in (0 along the side, 1 and 2 behind each basket),
// whether he claps along (4) and whether he is one of the visitors' fans
// (8).
export type SeatedCrowd = {
	pool: FanPool;
	seat: Uint16Array;
	// Every seat's want, low to high (see takenAt).
	wants: Uint16Array;
	// How many came, of how many it seats.
	fill: number;
};

// (A want of 0..WANT_MAX, kept as 0..65535.)
const WANT_MAX = 2;
const KEEP = 65535;

// WHAT THEY WEAR, off the footage: most of a team's own fans came in what
// they had on, so many of them in its colors (a school's, nearly all). Of
// everybody in his own clothes, so many in a jacket, a few of those a suit's.
const IN_COLORS = 0.4;
const IN_COLORS_SCHOOL = 0.8;
const IN_JACKET = 0.4;
const IN_SUIT = 0.06;

export type FanLook = {
	color: string;
	homeFan: boolean;
	// In the visitors' colors: up for their team's big plays, not the home
	// team's (see scene.ts roadAt).
	roadFan?: boolean;
	// On a neutral floor, for neither side: those who get up at all go with
	// the underdog (the lower seed, the visitors - see scene.ts roadAt), as
	// a tournament's neutral crowd does.
	neutralFan?: boolean;
	kid: boolean;
	claps: boolean;
	fan: Omit<Fan, "x" | "yb" | "arms" | "holding" | "fist">;
	phone: boolean;
	fist: boolean;
	reach: number;
	towel?: string;
	// As one of the people rendered in Blender (bowlFanModels.ts): which,
	// his hair's color and his shoes', his jersey's trim.
	model: number;
	hair: string;
	shoes: string;
	trim: string;
};

// Who he is among the people rendered in Blender: see fanPictures.ts.
export { type FanWho, fanModelOf } from "./fanPictures.ts";

// Who the fans are: as paintStands picks them - a good third of the house
// in the home colors, a few in the visitors', the rest in what people wear;
// at a playoff game the shirt left on the seat (see colorOutOf): the first
// half of them in its one color and the rest in its other, if it has two -
// but for the few in their own clothes.
export const fanLooks = (
	home: ArenaTeam | undefined,
	away: ArenaTeam | undefined,
	seed: string,
	faces: CrowdFace[] | undefined,
	playoffs: boolean,
	// How excited the crowd is (see houseEnergy): a dead one has more of
	// its fans on their phones.
	energy?: number,
	n = POOL,
	// A neutral floor (see neutralSite.ts): the fans a third each - the home
	// side's, the visitors', and neutrals - for seatCrowd to sit by section.
	neutral = false,
	promotion?: [string, string],
): FanLook[] => {
	const rng = makeCourtRng(`bowl-fans|${seed}`);
	// (Who of the rest is on his phone tonight, decided apart.)
	const phoneRng = makeCourtRng(`bowl-fans-phone|${seed}`);
	const morePhones = phoneShare(energy);
	const homeC = [teamColor(home, 0, "#8c1d40"), teamColor(home, 1, "#f2c14e")];
	const awayC = [teamColor(away, 0, "#1d3461"), teamColor(away, 1, "#f28c28")];
	const shirts = promotion ?? (playoffs ? colorOutOf(home) : undefined);
	// (Who came in his own clothes, decided apart from everything else; and
	// who he is as one of the people rendered in Blender.)
	const outRng = makeCourtRng(`bowl-fans-out|${seed}`);
	const realRng = makeCourtRng(`bowl-fans-real|${seed}`);
	// (And who is his team's all the same, but not in its colors.)
	const wearRng = makeCourtRng(`bowl-fans-wear|${seed}`);
	const inColors =
		home?.sid === undefined && !neutral ? IN_COLORS : IN_COLORS_SCHOOL;
	const out: FanLook[] = [];
	for (let i = 0; i < n; i++) {
		const r = rng();
		// (On a neutral floor, which third he is in decides whose he is: in
		// his team's colors, most in the first of them.)
		const third = neutral ? Math.floor((3 * i) / n) : -1;
		const picked =
			third === 0
				? r < 0.68
					? homeC[0]!
					: homeC[1]!
				: third === 1
					? r < 0.68
						? awayC[0]!
						: awayC[1]!
					: third === 2
						? clothes(rng())
						: r < 0.26
							? homeC[0]!
							: r < 0.36
								? homeC[1]!
								: r < 0.41
									? awayC[0]!
									: clothes(rng());
		const inShirt = !!shirts && outRng() < COLOR_OUT_SHARE;
		const side = inShirt ? shirts[i < n / 2 ? 0 : 1]! : picked;
		const homeFan = neutral
			? third === 0
			: inShirt || side === homeC[0] || side === homeC[1];
		const awayFan = neutral && third === 1;
		const kid = rng() < 0.05;
		const face =
			faces && faces.length > 0
				? faces[Math.floor(rng() * faces.length)]!
				: undefined;
		const own = SKINS[Math.floor(rng() * SKINS.length)]!;
		const jersey = (homeFan || awayFan) && rng() < JERSEY_SHARE;
		const number = Math.floor(rng() * 40);
		const sideJacket =
			!jersey && rng() < 0.16 && !playoffs
				? JACKETS[Math.floor(rng() * JACKETS.length)]!
				: undefined;
		// (In his own clothes: his side's, but for its colors - or nobody's.)
		const ofSide = homeFan || awayFan || side === awayC[0];
		const [w0, w1, w2, w3] = [wearRng(), wearRng(), wearRng(), wearRng()];
		const ownClothes = !inShirt && !jersey && (!ofSide || w0 >= inColors);
		const color = ownClothes && ofSide ? clothes(w1) : side;
		const suit = ownClothes && !kid && w2 < IN_SUIT;
		const jacket =
			sideJacket ??
			(ownClothes && w2 < IN_JACKET
				? JACKETS[Math.floor(w3 * JACKETS.length)]!
				: undefined);
		const cap =
			rng() < 0.09
				? rng() < 0.5 || playoffs
					? color
					: clothes(rng())
				: undefined;
		const anyway = rng() < 0.05;
		const fist = !anyway && rng() < 0.05;
		const phone =
			anyway || (!fist && morePhones > 0 && phoneRng() < morePhones);
		const towel =
			(homeFan || awayFan) && rng() < 0.35
				? rng() < 0.5
					? "#f4f4f4"
					: awayFan
						? awayC[0]!
						: homeC[0]!
				: undefined;
		const coat = jacket && jacket !== color ? jacket : undefined;
		const female = face?.female ?? realRng() < 0.35;
		const model = fanModelOf(
			{
				kid,
				female,
				outfit: jersey ? "jersey" : coat ? (suit ? "suit" : "zip") : "tee",
				cap: !!cap,
			},
			realRng(),
		);
		const hair = fanHair(realRng(), female, kid, face?.skin ?? own);
		const shoes = FAN_SHOES[Math.floor(realRng() * FAN_SHOES.length)]!;
		// (A jersey's trim in the team's other color; anybody else's white.)
		const trim = awayFan
			? side === awayC[0]
				? awayC[1]!
				: awayC[0]!
			: side === homeC[0]
				? homeC[1]!
				: side === homeC[1]
					? homeC[0]!
					: side === awayC[0]
						? awayC[1]!
						: "#f2f2f2";
		out.push({
			color,
			homeFan,
			...(awayFan || (!neutral && !homeFan && !inShirt && side === awayC[0])
				? { roadFan: true }
				: {}),
			...(third === 2 ? { neutralFan: true } : {}),
			kid,
			claps: homeFan && rng() < CLAP_SHARE,
			phone,
			fist,
			reach: 1.25 + rng() * 0.45,
			...(towel ? { towel } : {}),
			model,
			hair,
			shoes,
			trim,
			fan: {
				bodyW: (1.3 + rng() * 0.38) * (kid ? 0.84 : 1.08),
				color,
				skin: face?.skin ?? own,
				...(face ? { face } : {}),
				pants: PANTS[Math.floor(rng() * PANTS.length)]!,
				...(jersey ? { number } : {}),
				...(jacket && jacket !== color ? { jacket } : {}),
				...(cap ? { cap } : {}),
			},
		});
	}
	return out;
};

// EACH FAN'S COLORS, for the people rendered in Blender: a row each, a
// color (RGB) for each part of him (FAN_PARTS) - then which of them he is,
// and whether he waves a towel (1) or looks at his phone (2).
export const FAN_PALETTE_W = FAN_PARTS.length + 1;
const rgbOf = (c: string): [number, number, number] => {
	const h = c.startsWith("#") ? c.slice(1) : "";
	const full =
		h.length === 3
			? h
					.split("")
					.map((x) => x + x)
					.join("")
			: h;
	if (!/^[\da-f]{6}$/i.test(full)) {
		return [128, 128, 128];
	}
	return [0, 2, 4].map((i) => Number.parseInt(full.slice(i, i + 2), 16)) as [
		number,
		number,
		number,
	];
};
// (No two shirts the same: washed out, in his own folds - each fan's clothes
// so much darker or lighter than the color as it is, and none of them black
// as ink is: cloth gives this much back.)
const WORN = [0.72, 1.06] as const;
const CLOTH_BLACK = 20;
const worn = (c: string, i: number, k: number): string => {
	const at = ((i * 73 + k * 151) % 192) / 191;
	const by = WORN[0] + (WORN[1] - WORN[0]) * at;
	return `#${rgbOf(c)
		.map((v) =>
			Math.min(255, Math.round(CLOTH_BLACK + v * by * (1 - CLOTH_BLACK / 255)))
				.toString(16)
				.padStart(2, "0"),
		)
		.join("")}`;
};
export const fanPalette = (looks: FanLook[]): Uint8Array => {
	const W = FAN_PALETTE_W;
	const out = new Uint8Array(looks.length * W * 4);
	looks.forEach((l, i) => {
		const m = FAN_SHEET.models[l.model];
		const top =
			m?.outfit === "zip" || m?.outfit === "suit"
				? (l.fan.jacket ?? l.color)
				: l.color;
		const top2 =
			m?.outfit === "zip" || m?.outfit === "suit"
				? m.outfit === "suit"
					? "#ededed"
					: l.color
				: l.trim;
		// (His towel, or his phone - one or the other in his hand.)
		const extra = l.towel ?? (l.phone ? "#141518" : "#f4f4f4");
		const parts: Record<(typeof FAN_PARTS)[number], string> = {
			skin: l.fan.skin,
			top: worn(top, i, 0),
			top2: worn(top2, i, 1),
			pants: worn(l.fan.pants, i, 2),
			hair: l.hair,
			shoes: l.shoes,
			cap: l.fan.cap ?? l.color,
			extra,
		};
		FAN_PARTS.forEach((p, k) => {
			out.set([...rgbOf(parts[p]), 255], (i * W + k) * 4);
		});
		out.set(
			[l.model, (l.towel ? 1 : 0) | (l.phone && !l.towel ? 2 : 0), 0, 255],
			(i * W + W - 1) * 4,
		);
	});
	return out;
};

export const paintFanPool = (looks: FanLook[], last = true): FanPool => {
	const n = looks.length;
	const rows = Math.ceil((n * FAN_POSES.length) / COLS);
	let atlas: PicCanvas | undefined;
	return {
		get atlas() {
			atlas ??= paintAtlas(looks);
			return atlas;
		},
		letGoOfAtlas: () => {
			if (atlas) {
				// (Its pixels now - not when the canvas is collected.)
				atlas.width = 0;
				atlas.height = 0;
				atlas = undefined;
			}
		},
		last,
		n,
		cols: COLS,
		rows,
		palette: fanPalette(looks),
	};
};

const paintAtlas = (looks: FanLook[]): PicCanvas => {
	const { w, h, seat, px } = FAN_CELL;
	const cw = Math.round(w * px);
	const ch = Math.round(h * px);
	const n = looks.length;
	const rows = Math.ceil((n * FAN_POSES.length) / COLS);
	const atlas = makeCanvas();
	atlas.width = cw * COLS;
	atlas.height = ch * rows;
	const ctx = pen2d(atlas)!;
	FAN_POSES.forEach((pose, k) => {
		looks.forEach((l, i) => {
			const c = k * n + i;
			const x0 = (c % COLS) * cw;
			const y0 = Math.floor(c / COLS) * ch;
			// (Each in his own box: none of him over the next one's.)
			cutPaint(ctx, { x: x0, y: y0, w: cw, h: ch }, (ctx) => {
				const fpx = px * (l.kid ? 0.84 : 1.08);
				const fan: Fan = {
					...l.fan,
					color: worn(l.fan.color, i, 0),
					pants: worn(l.fan.pants, i, 2),
					bodyW: l.fan.bodyW * px,
					x: x0 + cw / 2,
					yb: y0 + ch - seat * px,
				};
				if (pose === "up" || pose === "wave") {
					fan.arms = {
						up: pose === "up" ? 1 : 2,
						reach: l.reach,
						...(l.towel ? { towel: l.towel } : {}),
					};
				} else if (pose === "clap" && l.claps) {
					fan.holding = "clap";
				} else if (pose === "still") {
					// (One in four with his hands on his head.)
					fan.stood = i % 4 === 0 ? "head" : "down";
				} else {
					if (l.phone) {
						fan.holding = "phone";
					}
					fan.fist = l.fist;
				}
				drawFan(ctx, fan, fpx);
			});
		});
	});
	return atlas;
};

// Which stands a seat is in, by the way it faces: along the far side (0),
// or behind the basket at the left end (1) or the right (2).
const standsOf = (x: number, fx: number) =>
	Math.abs(fx) > 0.7 ? (x < COURT_W / 2 ? 1 : 2) : 0;

// Who stays home on a night the hype leaves seats empty: how much a seat
// high up counts against it (0.9 without the hype), and how much is down to
// luck (0.45). At a hype of 0.1 (houseFill 0.565) that leaves the seats down
// low along the side nearly all taken, the corners and ends down low three
// in four, and the upper deck a third.
const SCATTER = { up: 0.4, luck: 1 };

// A place to stand, no seat in it (a stage the students stand on: see bowl.py
// KINDS): whoever is there is on his feet all game.
const STOOD = 10;

export const seatCrowd = (
	bowl: Bowl,
	looks: FanLook[],
	pool: FanPool,
	seed: string,
	playoffs: boolean,
	// How many came, of how many it seats - a full house if unknown - and
	// the home team's hype (see houseNight.ts).
	crowd?: HouseNight,
	// A neutral floor (see neutralSite.ts, fanLooks): each side's share of
	// the crowd [home, visitors], sat by section - the home side's at the
	// right end and its half (its bench's), the visitors' at the left, the
	// neutrals between and among them.
	split?: [number, number],
	barnHome = false,
	studentMask?: Uint8Array,
	studentLook?: (seat: number, draw: number, usual: number) => number,
	// 1 or 2 selects a promotion shirt pool. Zero keeps the ordinary draw.
	shirtBanks?: Uint8Array,
): SeatedCrowd => {
	const rng = makeCourtRng(`bowl-seats|${seed}`);
	// (How loud the home team's hype has it, and who of those who clap
	// along do, decided apart from everything else.)
	const night = { ...crowd, playoffs };
	const energy = houseEnergy(night);
	const clapRng = makeCourtRng(`bowl-seats-clap|${seed}`);
	const n = bowl.seats;
	const seat = new Uint16Array(n * 4);
	const u = bowl.unit;
	const half = Math.floor(pool.n / 2);
	const students = (barnHome || studentMask) && !split
		? barnStudents(bowl, looks, playoffs || !!shirtBanks, studentMask)
		: undefined;
	const press = barnHome && students
		? looks.flatMap((look, i) =>
				look.homeFan || look.roadFan || look.kid ? [] : [i],
			)
		: undefined;
	for (let j = 0; j < n; j++) {
		const x = bowl.seat[j * 4]! * u;
		const y = bowl.seat[j * 4 + 1]! * u;
		const z = bowl.seat[j * 4 + 2]! * u;
		const a = (bowl.seat[j * 4 + 3]! / 32767) * Math.PI;
		const stands = standsOf(x, Math.cos(a));
		// PLAYOFF COLOR-OUT: every seat in a section in the shirt left on
		// it, the next section over in its other (see fanLooks).
		const section =
			stands === 0 ? Math.floor((x + 13) / 26) : Math.floor((y + 12) / 25);
		const bank = shirtBanks?.[j];
		const drawn = split
			? neutralWho(x, split, rng, pool.n)
			: bank
				? (bank - 1) * half + Math.floor(rng() * half)
			: playoffs
				? (((section % 2) + 2) % 2) * half + Math.floor(rng() * half)
				: Math.floor(rng() * pool.n);
		const usual = students ? students(drawn, x, z, Math.cos(a), j) : drawn;
		const who = studentLook ? studentLook(j, drawn, usual) : usual;
		const look = looks[who]!;
		// The best seats taken first - low and near half court - and the
		// rest scattered up the upper deck. (With the hype known, the empty
		// seats a crowd leaves are scattered all round - the corners, the
		// ends, a few down low - not only up top: see SCATTER.)
		const want =
			Math.min(1, Math.max(0, z / 100)) *
				(energy === undefined ? 0.9 : SCATTER.up) +
			(stands === 0 ? Math.abs(x - COURT_W / 2) / 150 : 0.3) +
			rng() * (energy === undefined ? 0.45 : SCATTER.luck);
		// Up on his feet once the crowd is this far up (see the card's fans):
		// most of the home fans, under half of the rest - as many as the
		// hype has get up (see riseShare).
		// (The visitors' fans as keen for their own team's.)
		const rise = rng() / riseShare(look.homeFan || !!look.roadFan, energy);
		const claps =
			(look.claps && (energy === undefined || clapRng() < clapShare(energy))) ||
			!!look.roadFan;
		seat[j * 4] = who;
		seat[j * 4 + 1] = Math.round(Math.min(1, want / WANT_MAX) * KEEP);
		seat[j * 4 + 2] = rise >= 1 ? KEEP : Math.floor(rise * (KEEP - 1));
		seat[j * 4 + 3] =
			stands |
			(claps ? 4 : 0) |
			(look.roadFan || look.neutralFan ? 8 : 0) |
			(bowl.seatLight[j * 4 + 3] === STOOD ? 16 : 0);
		// Apply after the normal draws so this doesn't reseed the rest of the house.
		// Section 203 is the home-end half of the upper bench-side diagonal.
		if (press && z >= bowl.anchors.upperFront && bowl.seat[j * 4 + 3] === 8192) {
			// barn.py outline: corner midpoint runs from (-39,-33) to (-71,-59).
			const depth = (-72 - x - y) / 58;
			if (x - y < -6 - 6 * depth) {
				seat[j * 4] = press.length ? press[drawn % press.length]! : drawn;
				seat[j * 4 + 2] = KEEP;
				seat[j * 4 + 3] = stands;
			}
		}
	}
	const wants = new Uint16Array(n);
	for (let j = 0; j < n; j++) {
		wants[j] = seat[j * 4 + 1]!;
	}
	wants.sort();
	// (Nobody at all, where nobody came: the building with no game on in it
	// - see teamDay/shootaroundScene.ts.)
	return { pool, seat, wants, fill: houseFill(night) };
};

// Who sits at `x` on a neutral floor (fanLooks' thirds): a side's fans
// thickest at its end (that end's stands mostly its, the side's share
// doubled, a few of the other's among them), even at half court.
const NEUTRAL_MOST = 0.92;
const neutralWho = (
	x: number,
	split: [number, number],
	rng: () => number,
	n: number,
) => {
	const along = (x - COURT_W / 2) / (COURT_W / 2);
	const lean = 0.08 + 0.84 * Math.min(1, Math.max(0, 0.5 + 0.8 * along));
	let home = 2 * split[0] * lean;
	let road = 2 * split[1] * (1 - lean);
	if (home + road > NEUTRAL_MOST) {
		const k = NEUTRAL_MOST / (home + road);
		home *= k;
		road *= k;
	}
	const r = rng();
	const third = r < home ? 0 : r < home + road ? 1 : 2;
	const size = Math.floor(n / 3);
	return Math.min(n - 1, third * size + Math.floor(rng() * size));
};

// The want a fan needs to be in his seat, with this share of the house
// there: everyone who wants his seat no less than that.
export const takenAt = (c: Pick<SeatedCrowd, "wants">, share: number): number => {
	const n = c.wants.length;
	if (n === 0 || share <= 0) {
		return -1;
	}
	const i = Math.floor(Math.min(1, share) * n);
	return i >= n ? KEEP : c.wants[i]! - 0.5;
};

// The share of the seats taken at a moment: as many as came, fewer as they
// leave (see seatsAt - at 0.55 of it, half of them gone).
export const shareAt = (c: SeatedCrowd, full: number): number =>
	c.fill * (0.5 + 0.5 * Math.min(1, Math.max(0, (full - 0.55) / 0.45)));
