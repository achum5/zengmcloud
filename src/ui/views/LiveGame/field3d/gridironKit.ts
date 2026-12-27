import type { PicCanvas } from "../court3d/canvases.ts";
import type { OwnKit } from "../court3d/ownKit.ts";
import { blockText } from "./blockLetters.ts";
import { parseColor } from "./color.ts";
import type { HelmetFit } from "./helmetGl.ts";
import type { FieldGear, FieldKit } from "./kit.ts";

// A FOOTBALL PLAYER'S UNIFORM ON THE COURT'S ENGINE (see court3d/ownKit.ts):
// his jersey over his shoulder pads and his pants over their own, made in
// Blender on the players' body (tools/court3d-football gear.py,
// gearwear.py: gridironMesh.data.ts), painted here - his team's colors, the
// stripes on his sleeves and down his legs, his belt, his numbers on his
// chest, his back and his shoulders, his name.

export type GridironFit = Pick<
	FieldKit,
	| "jersey"
	| "collar"
	| "number"
	| "numberEdge"
	| "name"
	| "sleeveStripes"
	| "pants"
	| "pantsStripes"
> & {
	belt?: string;
	// (His helmet, while he has it on.)
	helmet?: HelmetFit;
	// His gloves: their color, their palms', on which hands.
	glove?: FieldGear["glove"];
};

// WHERE EACH THING IS on them (heights of him, as he stands at rest: f
// forward, s to his left, u up).
const AT = {
	shoulder: [0.1019, 0.68772],
	elbow: [0.20089, 0.58873],
	hip: [0.05448, 0.43972],
	knee: [0.10063, 0.22974],
	// His chest's panel and his back's: how wide, its top and its foot; the
	// one on each shoulder: its middle (out, up), how big.
	front: { w: 0.21, top: 0.7, foot: 0.54 },
	back: { w: 0.23, top: 0.735, foot: 0.535 },
	cap: { s: 0.123, u: 0.741, size: 0.082 },
	// His sleeves' stripes: from so far down his arm, each so wide; his pants'
	// down the outside of his leg: all of them so wide.
	sleeve: { from: 0.0455, wide: 0.0072, gap: 0.0024, under: -0.006 },
	leg: 0.026,
	belt: 0.0135,
	collar: 0.0075,
} as const;
// (Its neck, as it is cut: tools/court3d-football collar.py.)
const NECK = {
	s: 0.0595,
	f: 0.053,
	at: -0.006,
	v: 0.7225,
	rise: 0.0295,
	back: 0.739,
	side: 0.768,
} as const;
// ... and where on his sheet (of all of it: x, y, wide, tall).
const ON_SHEET = {
	front: [0, 0, 0.375, 1],
	back: [0.38, 0, 0.395, 1],
	cap: [0.78, 0, 0.22, 0.5],
} as const;

// HIS LETTERING, laid out flat (see ON_SHEET).
const letters: OwnKit["letters"] = (fit, number, name, { w, h }, canvas) => {
	const cv = canvas(w, h);
	const g = cv.getContext("2d") as CanvasRenderingContext2D | null;
	if (!g) {
		return undefined;
	}
	// (Everything in a panel in its own measure - heights of him - whatever
	// the sheet's pixels are.)
	const panel = (
		[x, y, wide, tall]: readonly [number, number, number, number],
		across: number,
		down: number,
		draw: () => void,
	) => {
		g.save();
		g.translate((x + wide / 2) * w, y * h);
		g.scale((wide * w) / across, (tall * h) / down);
		draw();
		g.restore();
	};
	const no = (cy: number, tall: number, widest: number) => {
		blockText(g, number, 0, cy, tall, widest, fit.number, fit.numberEdge);
	};
	const { front, back, cap } = AT;
	panel(ON_SHEET.front, front.w, front.top - front.foot, () => {
		no(front.top - 0.622, 0.104, 0.165);
	});
	panel(ON_SHEET.back, back.w, back.top - back.foot, () => {
		no(back.top - 0.61, 0.118, 0.175);
		blockText(
			g,
			name.toUpperCase(),
			0,
			back.top - 0.694,
			0.021,
			0.19,
			fit.name,
			undefined,
			0.032,
		);
	});
	panel(ON_SHEET.cap, cap.size, cap.size, () => {
		no(cap.size / 2, 0.05, 0.066);
	});
	return cv as PicCanvas;
};

// (Read as fine as he is big in the picture: `ft` how much of him the
// panel's height is, feet.)
const glsl: OwnKit["glsl"] = ({ f1, arms, trunk, neck, hips }) => {
	const panel = (
		name: keyof typeof ON_SHEET,
		x: string,
		y: string,
		w: number,
		tall: number,
	) => {
		const [px, py, pw, ph] = ON_SHEET[name];
		return `gridSheet(vec2(${x} / ${f1(w)} + 0.5, ${y} / ${f1(tall)}), vec4(${[px, py, pw, ph].map(f1).join(", ")}), ${f1(tall)});`;
	};
	const { front, back, cap, sleeve } = AT;
	return `
// (A panel of his sheet over what is there: at, of it, from its top left.)
void gridSheet(vec2 at, vec4 on, float tall) {
	if (uP[FLAG2].y < 0.5 || at.x <= 0.0 || at.x >= 1.0 || at.y <= 0.0 || at.y >= 1.0) {
		return;
	}
	vec2 size = vec2(textureSize(uSheet, 0));
	float lod = max(0.0, log2(max(1e-4, artPx / uP[MISC].w / tall * on.w * size.y)) - 0.35);
	vec4 t = textureLod(uSheet, on.xy + at * on.zw, lod);
	ink = ink * (1.0 - t.a) + t.rgb * 255.0;
}
// (How much of a line this wide, its middle d off - heights - is on a pixel.)
float gridLine(float d, float wide) {
	return inkIn((wide * 0.5 - abs(d)) * uP[MISC].w);
}
// (How far his jersey's neck is from here, along his pads: gear.py neck_cut -
// a hole for his neck, and a V in front.)
float gridNeck(vec3 q) {
	vec2 n = vec2(abs(q.y) / ${f1(NECK.s)}, (q.x - ${f1(NECK.at)}) / ${f1(NECK.f)});
	float hole = (length(n) - 1.0) * 0.057;
	float line = ${f1(NECK.v)} + ${f1(NECK.rise)} * pow(min(1.0, n.x), 1.35);
	float v = n.y > 0.0 && n.x < 1.0 ? (line - q.z) / ${f1(Math.hypot(1, (NECK.rise / NECK.s) * 1.2))} : 1.0;
	float top = n.y > 0.0 ? ${f1(NECK.side)} : mix(${f1(NECK.back)}, ${f1(NECK.side)}, min(1.0, n.x * n.x));
	top += max(0.0, length(n) - 1.1) * 0.25;
	return max(0.0, min(min(hole, v), top - q.z));
}
void gridJersey(vec3 q, bool sleeve) {
	float sg = q.y < 0.0 ? -1.0 : 1.0;
	float out_ = abs(q.y);
	ink = uP[C_JERSEY].rgb;
	// His sleeves' stripes, round his arm.
	vec2 ax = normalize(vec2(${f1(AT.elbow[0] - AT.shoulder[0])}, ${f1(AT.elbow[1] - AT.shoulder[1])}));
	vec2 arm = vec2(out_ - ${f1(AT.shoulder[0])}, q.z - ${f1(AT.shoulder[1])});
	float down = dot(arm, ax);
	// (Not on the panel under it.)
	if (sleeve && dot(arm, vec2(-ax.y, ax.x)) > ${f1(sleeve.under)}) {
		float x = down - ${f1(sleeve.from)};
		if (uP[C_STRIPES].w > 0.5) {
			ink = mix(ink, uP[C_STRIPES].rgb, gridLine(x - ${f1(sleeve.wide / 2)}, ${f1(sleeve.wide)}));
		}
		if (uP[C_SIDES].w > 0.5) {
			ink = mix(ink, uP[C_SIDES].rgb, gridLine(x - ${f1(sleeve.wide * 1.5 + sleeve.gap)}, ${f1(sleeve.wide)}));
		}
	}
	// His numbers and his name: chest, back, the tops of his shoulders.
	if (out_ < ${f1(back.w / 2)} && q.z < ${f1(back.top)}) {
		if (q.x >= 0.0) {
			${panel("front", "q.y", `(${f1(front.top)} - q.z)`, front.w, front.top - front.foot)}
		} else {
			${panel("back", "-q.y", `(${f1(back.top)} - q.z)`, back.w, back.top - back.foot)}
		}
	}
	vec2 c = vec2(out_ - ${f1(cap.s)}, q.z - ${f1(cap.u)});
	float lower = (c.x - c.y) * 0.70711;
	if (c.x + c.y > -0.035) {
		${panel("cap", "(-sg * q.x)", `(lower + ${f1(cap.size / 2)})`, cap.size, cap.size)}
	}
	// Its collar, and what is sewn: its hems turned under, a seam over each
	// shoulder from his neck to the end of his sleeve and down each side.
	// (How far from its neck, baked with it: his own neck may be longer.)
	if (out_ < 0.085 && q.z > 0.66) {
		float e = garbMark;
		ink = mix(ink, uP[C_TRIM].rgb, inkIn((${f1(AT.collar)} - e) * uP[MISC].w));
		tone -= 0.16 * gridLine(e - ${f1(AT.collar)}, 0.0016);
	} else {
		tone -= 0.14 * gridLine(garbEdge - 0.0065, 0.0014);
	}
	// (Its cloth, pulled down into his pants: gathered over his belt, more so
	// round his sides, nearly none where his pads hold it out.)
	float low = 1.0 - smoothstep(0.52, 0.6, q.z);
	float round = atan2s(q.y, q.x);
	tone += low * 0.05 * sin(round * 23.0 + 2.0 * sin(q.z * 60.0 + round * 3.0));
	float mid = smoothstep(0.52, 0.56, q.z) * (1.0 - smoothstep(0.6, 0.66, q.z));
	tone += mid * 0.028 * sin(q.z * 210.0 + 2.6 * sin(round * 4.0));
}
void gridPants(vec3 q) {
	float sg = q.y < 0.0 ? -1.0 : 1.0;
	float out_ = abs(q.y);
	float under = garbMark;
	ink = uP[C_SHORTS].rgb;
	// Down the outside of his leg, from his belt to his knee: one stripe, the
	// other either side of it.
	float leg = clamp((${f1(AT.hip[1])} - q.z) / ${f1(AT.hip[1] - AT.knee[1])}, 0.0, 1.4);
	float mid = q.z > ${f1(AT.hip[1])}
		? 0.0
		: mix(${f1(AT.hip[0])}, ${f1(AT.knee[0])}, leg);
	if (out_ > mid && uP[C_TIE].w > 0.5) {
		float x = abs(q.x + 0.002);
		if (uP[C_LAPEL].w > 0.5) {
			ink = mix(ink, uP[C_LAPEL].rgb, gridLine(x, ${f1(AT.leg)}));
			ink = mix(ink, uP[C_TIE].rgb, gridLine(x, ${f1(AT.leg * 0.45)}));
		} else {
			ink = mix(ink, uP[C_TIE].rgb, gridLine(x, ${f1(AT.leg * 0.7)}));
		}
		tone -= 0.06 * gridLine(x - ${f1(AT.leg / 2)}, 0.0012);
	}
	// (Its inside seam, and its hems.)
	if (out_ < mid) {
		tone -= 0.1 * gridLine(q.x, 0.0014);
	}
	tone -= 0.12 * gridLine(garbEdge - 0.005, 0.0014) * step(q.z, 0.3);
	// (Tight cloth: creased across the back of his knee and at his hip,
	// where it bends.)
	float bend = (1.0 - smoothstep(0.0, 0.05, abs(q.z - 0.235))) * step(q.x, 0.0)
		+ 0.6 * (1.0 - smoothstep(0.0, 0.04, abs(q.z - 0.41))) * step(0.0, q.x);
	tone += bend * 0.045 * sin(q.z * 330.0 + 1.6 * sin(q.y * 80.0));
	// His belt, through its loops.
	if (under < ${f1(AT.belt)}) {
		float round = atan2s(q.y, q.x);
		bool loop_ = abs(fract(round * 1.2732 + 0.5) - 0.5) < 0.05 && abs(round) > 0.3;
		vec3 belt = uP[C_SHIRT].rgb;
		ink = mix(ink, belt, loop_ ? 0.0 : inkIn(min(under - 0.0015, ${f1(AT.belt)} - under) * uP[MISC].w));
		if (q.x > 0.0 && out_ < 0.0085) {
			ink = mix(ink, vec3(176.0), inkIn(min(under - 0.002, ${f1(AT.belt - 0.0005)} - under) * uP[MISC].w));
		}
	}
}
bool ownKit(int kind, vec3 q) {
	if (garb == 29) {
		cloth = true;
		gridJersey(q, kind == ${arms[0]} || kind == ${arms[1]});
		return true;
	}
	if (garb == 30) {
		cloth = true;
		gridPants(q);
		return true;
	}
	return false;
}
// (What of him is under his jersey is its color, up to its neck: leant right
// over, his chest comes at it from inside.)
bool ownUnder(int part, vec3 q) {
	if ((part == ${trunk} || part == ${neck}) && gridNeck(q) > 0.004) {
		ink = uP[C_JERSEY].rgb;
	} else if (part == ${hips}) {
		ink = uP[C_SHORTS].rgb;
	} else {
		return false;
	}
	tone = -0.3;
	cloth = true;
	return true;
}
void ownHand(float palm, int side) {
	if (((int(uP[WJ0].w + 0.5) >> side) & 1) == 1) {
		ink = mix(uP[WJ0].rgb, uP[WJ1].rgb, palm);
		tone = 0.0;
		cloth = true;
	}
}
`;
};

// (Fetched with its mesh: helmetGl.ts is made of the engine's own light, and
// the engine of this.)
let helmets: typeof import("./helmetGl.ts") | undefined;
export const GRIDIRON: OwnKit = {
	mesh: async () => {
		const [{ GRIDIRON_DATA }, gl] = await Promise.all([
			import("./gridironMesh.data.ts"),
			import("./helmetGl.ts"),
		]);
		await gl.loadHelmet();
		helmets = gl;
		return GRIDIRON_DATA;
	},
	// (The officials; the coaches; the staff, in a polo and chinos: see
	// gridironSideline.ts.)
	also: { staff: ["ref", "quarterZip"], street: [["tee", "jeans"]] },
	lods: async () => (await import("./gridironLods.data.ts")).GRIDIRON_LODS,
	onHeads: (...on) => helmets?.helmetsDraw(...on) ?? false,
	facesOnHeads: (heads) => helmets?.helmetFaces(heads) ?? 0,
	glsl,
	params: (fit, set) => {
		const col = (name: Parameters<typeof set>[0], c: string | undefined) => {
			const [r, g, b] = c ? parseColor(c) : [0, 0, 0];
			set(name, r, g, b, c ? 1 : 0);
		};
		col("C_SHIRT", fit.belt ?? "#1b1b1f");
		col("C_STRIPES", fit.sleeveStripes[0]);
		col("C_SIDES", fit.sleeveStripes[1]);
		col("C_TIE", fit.pantsStripes[0]);
		col("C_LAPEL", fit.pantsStripes[1]);
		const { glove } = fit;
		set(
			"WJ0",
			...parseColor(glove?.color ?? "#000000"),
			(glove?.hands.includes("R") ? 1 : 0) +
				(glove?.hands.includes("L") ? 2 : 0),
		);
		set("WJ1", ...parseColor(glove?.palm ?? "#000000"), 0);
	},
	letters,
};
