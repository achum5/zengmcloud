import {
	BRANDED_PIECES,
	type BrandedPiece,
	type PlayerGear,
} from "../../../../common/playerGear.ts";
import { coarseHere } from "./here.ts";
import { type ShoeArt, wornArtOf } from "./shoeArt.ts";

// THE MARKS ON HIS GEAR - the league's, its makers' - as Real Team Info has
// them that season (see common/realGear.ts `marks`): one sheet for the whole
// league, a picture of so many squares, a mark in the middle of each, the rest
// see-through. Which square is whose place on him is MARK_OF; where on the
// piece it is, and how big, worn.ts MARKS and headWear.ts. An empty square: no
// mark there. No sheet: none on anything - there are none in the game itself.
//
// A mark drawn all in black is a thread of whatever shows: black on light
// cloth, white on dark. One in colors is in those on any.

export const MARKS_ACROSS = 4;
export const MARKS_DOWN = 3;
export const MARK_OF = {
	// His headband: over the middle of his forehead, and at the back of it.
	bandFront: 0,
	bandBack: 1,
	// His sleeve: at the top of it, on the outside; over his wrist.
	sleeveTop: 2,
	sleeveWrist: 3,
	wristband: 4,
	// His socks: under their top on the outside; lower down, toward his shin.
	sockTop: 5,
	sockLow: 6,
	// His tights, low on the outside of his leg; the top of a sleeve on his
	// calf; one on his knee, over his kneecap.
	tights: 7,
	calf: 8,
	knee: 9,
	// A pad on his elbow, a brace on his ankle, on the outside.
	elbow: 10,
	ankle: 11,
} as const;

// Which squares are a piece's maker's (all of them: none of its marks, where
// none is picked) - the league's stay: over his sleeve, at the top of his
// socks.
const MAKERS: Record<BrandedPiece, { maker: number[]; all: number[] }> = {
	band: {
		maker: [MARK_OF.bandFront, MARK_OF.bandBack],
		all: [MARK_OF.bandFront, MARK_OF.bandBack],
	},
	sleeve: {
		maker: [MARK_OF.sleeveWrist],
		all: [MARK_OF.sleeveTop, MARK_OF.sleeveWrist],
	},
	wrist: { maker: [MARK_OF.wristband], all: [MARK_OF.wristband] },
	elbow: { maker: [MARK_OF.elbow], all: [MARK_OF.elbow] },
	tights: { maker: [MARK_OF.tights], all: [MARK_OF.tights] },
	knee: { maker: [MARK_OF.knee], all: [MARK_OF.knee] },
	calf: { maker: [MARK_OF.calf], all: [MARK_OF.calf] },
	sock: {
		maker: [MARK_OF.sockLow],
		all: [MARK_OF.sockTop, MARK_OF.sockLow],
	},
	ankle: { maker: [MARK_OF.ankle], all: [MARK_OF.ankle] },
};

// (A square's side, pixels: half on a phone.)
const cell = () => (coarseHere() ? 32 : 64);
export const MARKS_SIZE = () => ({
	w: MARKS_ACROSS * cell(),
	h: MARKS_DOWN * cell(),
});

// The sheet as it goes on the card: each pixel's color times how much of it
// there is.
export const marksFromPixels = (
	pixels: Uint8ClampedArray | Uint8Array,
	w: number,
	h: number,
): ShoeArt => {
	const data = new Uint8Array(w * h * 4);
	for (let i = 0; i < data.length; i += 4) {
		const a = pixels[i + 3]!;
		for (let c = 0; c < 3; c++) {
			data[i + c] = Math.round((pixels[i + c]! * a) / 255);
		}
		data[i + 3] = a;
	}
	return { data, w, h };
};

const LINK = /^https?:\/\/\S+$/;
// HIS SHEET: the season's (`sheet`), with the marks of whoever is picked for
// each piece of his in their squares (`brands`). By name: the season's link,
// then each square and its mark's link ("3=https://..." - "3=": left empty), a
// space between - one name, and one picture on the card, for all who wear the
// same.
export const marksName = (
	sheet: string | undefined,
	brands: PlayerGear["brands"],
): string | undefined => {
	const season = sheet !== undefined && LINK.test(sheet) ? sheet : "";
	const squares: string[] = [];
	for (const piece of BRANDED_PIECES) {
		const mark = brands?.[piece];
		if (mark === null) {
			squares.push(...MAKERS[piece].all.map((at) => `${at}=`));
		} else if (mark !== undefined && LINK.test(mark)) {
			squares.push(...MAKERS[piece].maker.map((at) => `${at}=${mark}`));
		}
	}
	return season === "" && !squares.some((s) => !s.endsWith("="))
		? undefined
		: [season, ...squares].join(" ");
};
export const readMarksName = (name: string) => {
	const [sheet, ...squares] = name.split(" ");
	return {
		sheet: sheet === "" ? undefined : sheet,
		squares: squares.map((s) => {
			const eq = s.indexOf("=");
			const mark = s.slice(eq + 1);
			return {
				at: Number(s.slice(0, eq)),
				mark: mark === "" ? undefined : mark,
			};
		}),
	};
};

// The sheet, once it is in (see shoeArt.ts).
export const gearMarksOf = (
	sheet: string | undefined,
	brands?: PlayerGear["brands"],
): ShoeArt | undefined => {
	const name = marksName(sheet, brands);
	return name === undefined ? undefined : wornArtOf(name, "marks");
};

// THE MARK OF A SQUARE on the card: `at` how far from its middle, of how big
// it is (right, down); `px` how big a pixel is there, of the same.
export const MARK_GLSL = `vec3 markOn(vec3 c, sampler2D sheet, int which, vec2 at, float px, float much) {
	vec2 q = at + 0.5;
	if (q.x <= 0.0 || q.y <= 0.0 || q.x >= 1.0 || q.y >= 1.0) {
		return c;
	}
	vec2 grid = vec2(${MARKS_ACROSS}.0, ${MARKS_DOWN}.0);
	float cell = float(textureSize(sheet, 0).x) / grid.x;
	float lod = clamp(log2(max(cell * px, 1e-4)) - 0.3, 0.0, 2.5);
	vec4 m = textureLod(sheet, (vec2(float(which % ${MARKS_ACROSS}), float(which / ${MARKS_ACROSS})) + q) / grid, lod) * much;
	// (All in black, on dark cloth: white.)
	float black = 1.0 - smoothstep(0.05, 0.2, max(m.r, max(m.g, m.b)) / max(m.a, 1e-3));
	float on = dot(c, vec3(0.2126, 0.7152, 0.0722)) < 0.36 ? 0.95 : 0.03;
	return c * (1.0 - m.a) + m.rgb + black * m.a * on;
}
`;
