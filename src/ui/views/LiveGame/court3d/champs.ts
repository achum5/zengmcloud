import { makeCanvas, pen2d, type PicCanvas } from "./canvases.ts";
import { CARD_FILES } from "./hairCards.ts";
import type { Cap } from "./cap.ts";
import { rgbOf, lightness } from "./colors.ts";
import type { Look } from "./dress.ts";
import type { HeadDeep } from "./headGeo.ts";
import { hash01 } from "./hash01.ts";
import { bareLook } from "./offCourt.ts";

// THE CHAMPIONS' SHIRTS AND CAPS, handed out as a title is won: a T-shirt
// over his uniform with the team's logo and CHAMPIONS across it, and a cap
// the same - on most of them (whoever's hair is not for a cap goes without,
// as at a real one). A dark shirt, a light cap - or, for a team whose logo
// would be lost on that, the other way round.

export type ChampsTeam = {
	colors?: readonly string[];
	crest?: PicCanvas;
	season?: number;
	college: boolean;
};
const DARK = "#17181c";
const LIGHT = "#f1f0ec";
const CAP_LIGHT = "#cfccc4";
const PRINT = 384;

type Dress = {
	of: ChampsTeam;
	shirt: string;
	ink: string;
	// (The print on it, one for all of them - and what is laid out of it for
	// the first of them, all of theirs: see sculpt.ts sheetsOf.)
	print?: PicCanvas;
	cap: NonNullable<HeadDeep["cap"]>;
};
// The shirt's print: the year, the team's logo, CHAMPIONS under it.
const printOf = (t: ChampsTeam, ink: string): PicCanvas | undefined => {
	const cv = makeCanvas(PRINT, PRINT);
	const g = pen2d(cv);
	if (!g) {
		return undefined;
	}
	const line = (text: string, y: number, h: number, wide: number) => {
		g.font = `900 ${h}px "Arial Narrow", "Helvetica Neue", Arial, sans-serif`;
		const w = g.measureText(text).width;
		g.save();
		g.translate(PRINT / 2, y);
		g.scale(Math.min(1.25, wide / Math.max(1, w)), 1);
		g.fillText(text, 0, 0);
		g.restore();
	};
	g.textAlign = "center";
	g.textBaseline = "middle";
	g.fillStyle = ink;
	const over = [
		...(t.season === undefined ? [] : [String(t.season)]),
		...(t.college ? ["NATIONAL"] : []),
	].join(" ");
	if (over) {
		line(over, 34, 52, PRINT * 0.8);
	}
	line("CHAMPIONS", PRINT - 46, 88, PRINT * 0.98);
	const { crest } = t;
	if (crest && crest.width > 0 && crest.height > 0) {
		const top = over ? 70 : 12;
		const room = PRINT - 104 - top;
		const k = Math.min((PRINT * 0.9) / crest.width, room / crest.height);
		const w = crest.width * k;
		const h = crest.height * k;
		g.drawImage(crest, (PRINT - w) / 2, top + (room - h) / 2, w, h);
	}
	return cv;
};

let made: Dress[] = [];
const dressOf = (t: ChampsTeam): Dress => {
	const was = made.find(
		(d) =>
			d.of.crest === t.crest &&
			d.of.season === t.season &&
			d.of.college === t.college &&
			d.of.colors === t.colors,
	);
	if (was) {
		return was;
	}
	const main = t.colors?.[0] ?? "#1d3461";
	const dark = lightness(main) > 0.1;
	const [shirt, ink] = dark ? [DARK, LIGHT] : [LIGHT, DARK];
	const print = printOf(t, ink);
	const hat: Cap = dark
		? { crown: CAP_LIGHT, panel: CAP_LIGHT, trim: main }
		: { crown: DARK, panel: DARK, trim: main };
	const d: Dress = {
		of: t,
		shirt,
		ink,
		...(print ? { print } : {}),
		cap: {
			crown: rgbOf(hat.crown),
			panel: rgbOf(hat.panel),
			trim: rgbOf(hat.trim),
			...(t.crest ? { crest: t.crest } : {}),
		},
	};
	// (The last few games' alone.)
	made = [d, ...made].slice(0, 2);
	return d;
};

// Whether a cap goes on his hair: not over a head of it that stands up off
// his head or hangs down round it, nor on whoever has none on just because.
const CAP_SHARE = 0.72;
const capFits = (pid: number, look: Look): boolean => {
	const deep = look.head?.deep;
	if (!deep || look.profile?.band || hash01(pid, 733) > CAP_SHARE) {
		return false;
	}
	const cut = deep.grown ? CARD_FILES[deep.grown.id] : undefined;
	return look.cut !== "long" && !cut?.hang && !cut?.mass && !cut?.whole;
};

const looks = new WeakMap<
	Look,
	{ of: Dress; deep: HeadDeep | undefined; look: Look }
>();
export const champLook = (
	pid: number,
	look: Look,
	t: ChampsTeam,
	coach = false,
): Look => {
	const d = dressOf(t);
	const was = looks.get(look);
	// (His head in since: his cap goes on it.)
	if (was && was.of === d && was.deep === look.head?.deep) {
		return was.look;
	}
	const out: Look = {
		...bareLook(look),
		kit: {
			...look.kit,
			jersey: d.shirt,
			trim: d.shirt,
			chest: d.ink,
			number: d.ink,
		},
		outfit: coach
			? {
					sleeves: "short",
					trousers: true,
					street: {
						top: "tee",
						topStyle: "printed",
						bottom: "jeans",
						bottomStyle: "chinos",
					},
					plain: true,
				}
			: {
					sleeves: "short",
					plain: true,
					street: { top: "tee", topStyle: "printed", bottom: "shorts" },
				},
		street: true,
		jerseyNumber: "",
		lastName: "",
		wordmark: "",
	};
	delete out.kitArt;
	delete out.crest;
	if (d.print) {
		out.crest = d.print;
		out.printed = d.print;
	} else {
		out.wordmark = "CHAMPIONS";
	}
	if (capFits(pid, look)) {
		out.champCap = d.cap;
	}
	looks.set(look, { of: d, deep: look.head?.deep, look: out });
	return out;
};
