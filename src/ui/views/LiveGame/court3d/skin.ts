// ONE SKIN, HEAD TO TOE: what a man's skin is, the same model for his head
// (heads3d.ts), his body (men.ts, meshGl.ts meshPaint) and his hands
// (sculptGl.ts) - lit by the building's lights as one (meshGl.ts realLit).
//
// HIS TONE IS A PHOTO'S: a face's skin color is picked off photos of real
// players (see faceCatalog.ts SKIN_TONES), and photos have the arena's light
// in them already - his face square on to the camera, the lights over it,
// what the camera made of that. So it is not the color of his skin itself
// (its albedo): lit again as if it were, light skin went white, and his
// arms, turned up into the lights, came out far paler than his face. Here
// it is undone: his skin is the color that, in the same light and the same
// camera, comes out as the photo has it (skinAlbedo) - his face square on
// to it his tone again, the rest of him lit and shaded round that.
//
// The camera's own way with the brightest of it (skinCurve): the most lit
// of his skin rolls off toward the brightest the picture has as a camera
// keeps it - his skin's color still, lighter, not each of red, green and
// blue run up to white one after the other (light skin bleached, the old
// way). Only a glint of the lights off it goes white.
//
// NO SKIN IS WHITE (asSkin): the palest of the faces' tones are paler than
// any man's skin in any photo - paper with a little pink in it, all but none
// of skin's own color left. Lit, such a face was bleached where the lights
// were and grey where they weren't, his neck another color again. So a tone
// too light to be a man's is brought to the palest men's own skin, paler men
// still paler than the rest.
//
// WHERE HIS SKIN IS ITS OWN (SKIN_REGIONS), one map for all of him: skin is
// the pale color of skin with none of its own dark in it (SKIN_BASE), so
// much of that dark in it - melanin - and the blood under it (the more of
// his own dark there is, the less the blood shows through). His palms and
// nails have little of his dark in them; his knuckles, elbows and knees
// more, and more blood; his lips, ears, nose and cheeks more blood. Worked
// out on his tone, so it is right for every tone: a dark man's palms much
// lighter than the backs of his hands, a light man's hardly, a light man's
// ears pink.
//
// SWEAT AND THE FLUSH OF WORK (heatAt): the longer he is out there and the
// harder he runs, the more of both - his skin wet with it, shining in the
// lights in patches, and the blood up in his face, his ears, his neck -
// going off again on the bench.

import type { CourtTimeline } from "./director.ts";
import { KEY_LEFT, KEY_TOWARD } from "./meshOcclude.ts";

// ---- the building's lights (see meshGl.ts realLit) ---------------------------

// The light from all round him (from the floor up to the roof), the lights
// in front of him, the lights over him (red, green, blue: 0 - 1 of a white
// light), and all of it so much again (the camera's exposure); how far
// round his skin the lights over him reach (the light through it), and the
// warmth in it on the dark side of it; and the light from all round him
// and in front, in his skin and back out of it (its blood in it: redder,
// blue the least of it - so his shadows warm, not grey). And where the
// picture's brightest starts rolling off (see skinCurve).
export const LIGHTS = {
	floor: [0.075, 0.06, 0.045],
	roof: [0.17, 0.175, 0.19],
	front: [0.3, 0.3, 0.31],
	over: [0.86, 0.84, 0.8],
	gain: 1.12,
	wrap: 0.3,
	// (Round cloth: a jersey under rows of lamps is lit nearly as much down
	// its side as on its shoulder - it is a clay one that is not. And its
	// shine: next to none, it is knit.)
	clothWrap: 0.5,
	clothShine: 0.012,
	warm: [0.12, 0.035, 0.02],
	scatter: [1.1, 0.95, 0.86],
	knee: 0.75,
} as const;

const lin = (v: number) => Math.min(1, Math.max(0, v / 255)) ** 2.2;
const srgb = (v: number) => Math.min(1, Math.max(0, v)) ** (1 / 2.2) * 255;
const K = LIGHTS.knee;
// The picture's brightest rolled off (as realLit), and back.
export const knee = (x: number) =>
	x <= K ? x : K + (1 - K) * (1 - Math.exp(-(x - K) / (1 - K)));
export const kneeBack = (y: number) =>
	y <= K ? y : K - (1 - K) * Math.log(Math.max(1 - (y - K) / (1 - K), 0.02));

// THE PHOTO'S LIGHT ON HIS FACE (red, green, blue): square on to the camera,
// the camera level with it - all the light the lights put on a point of
// skin facing it, as realLit has it (its wrap and its warmth too).
export const PHOTO_LIGHT: readonly [number, number, number] = (() => {
	// (Up 1, toward the camera 1: the key light's way, and the front's.)
	const kl = Math.hypot(1, KEY_TOWARD, KEY_LEFT);
	const nk = KEY_TOWARD / kl;
	const key = Math.max(0, (nk + LIGHTS.wrap) / (1 + LIGHTS.wrap));
	const front = Math.max(0, (1 / Math.hypot(1, 0.3) + 0.25) / 1.25);
	const through = Math.min(1, Math.max(0, nk + 0.6));
	return [0, 1, 2].map(
		(c) =>
			((LIGHTS.floor[c]! + LIGHTS.roof[c]!) / 2 + LIGHTS.front[c]! * front) *
				LIGHTS.scatter[c]! *
				LIGHTS.gain +
			LIGHTS.over[c]! * key * LIGHTS.gain +
			LIGHTS.warm[c]! * (1 - key) * through,
	) as [number, number, number];
})();

// ---- his skin, from his tone --------------------------------------------------

// The camera's roll-off of skin's brightest: the brightest of red, green
// and blue rolled off as realLit's, the others kept to it - his color,
// lighter, not run up to white.
export const skinCurve = (c: readonly number[]): [number, number, number] => {
	const m = Math.max(c[0]!, c[1]!, c[2]!);
	const k = m > K ? knee(m) / m : 1;
	return [c[0]! * k, c[1]! * k, c[2]! * k];
};
// His skin itself (0 - 1, a linear light's share - as much over 1 as the
// lights need), off his tone (0 - 255): what, in the photo's light, comes
// out of the camera as his tone.
export const skinAlbedo = (
	rgb: readonly number[],
): [number, number, number] => {
	const t = [lin(rgb[0]!), lin(rgb[1]!), lin(rgb[2]!)];
	const m = Math.max(t[0]!, t[1]!, t[2]!);
	const k = m > K ? kneeBack(m) / m : 1;
	return [0, 1, 2].map((c) => (t[c]! * k) / PHOTO_LIGHT[c]!) as [
		number,
		number,
		number,
	];
};
// And back (for a check): his skin seen as the photo's camera saw it.
export const photoOf = (alb: readonly number[]): [number, number, number] =>
	skinCurve(alb.map((a, c) => a * PHOTO_LIGHT[c]!)).map(srgb) as [
		number,
		number,
		number,
	];

// SKIN WITH NONE OF ITS OWN DARK (a linear light's share: the palest skin's
// color, pink with the blood in it), what each unit of melanin in it lets
// through (blue the least: how much of it there is, off how dark he is),
// and of blood under it (green the least) - and how much less of the blood
// shows through each unit of melanin over it.
export const SKIN_BASE = [lin(252), lin(228), lin(218)] as const;
export const MELANIN = [0.62, 0.5, 0.42] as const;
export const BLOOD = [0.96, 0.72, 0.78] as const;
export const BLOOD_HID = 0.35;
// How much melanin his skin has, off how dark it is beside SKIN_BASE (in
// units of MELANIN).
const lum3 = [0.2126, 0.7152, 0.0722] as const;
const lum = (c: readonly number[]) =>
	lum3[0] * c[0]! + lum3[1] * c[1]! + lum3[2] * c[2]!;
const MEL_LUM = Math.log(1 / lum(MELANIN));
export const melaninOf = (lin3: readonly number[]) =>
	Math.max(0, Math.log(lum(SKIN_BASE) / Math.max(lum(lin3), 1e-4)) / MEL_LUM);

// HIS TONE AS A MAN'S SKIN HAS IT: how light a tone (a linear light's share)
// is a man's as it is - most of them are - and how near the lightest there is
// the palest come (his face square on to the lights: 86 - 87 of CIE's 100 of
// lightness). And the palest men's skin itself: measured, Caucasian faces
// are L* 59 (5 a standard deviation), a* 12 (3), b* 15 (2.5) - the paler, the
// less red (Xiao et al. 2017, 187 of them) - so L* 72.5, a* 8.5, b* 14 two
// and a half of those up: a linear light's red, green and blue. The further
// a tone is over the lightest that is a man's as it is, the nearer it is
// brought to that color, over so much.
const PALEST = {
	from: 0.45,
	most: 0.7,
	skin: [0.598, 0.411, 0.317],
	over: 0.2,
} as const;
export const asSkin = (rgb: readonly number[]): [number, number, number] => {
	const t = [lin(rgb[0]!), lin(rgb[1]!), lin(rgb[2]!)];
	const l = lum(t);
	const { from, most, skin, over } = PALEST;
	if (l <= from) {
		return [rgb[0]!, rgb[1]!, rgb[2]!];
	}
	const to = from + (most - from) * (1 - Math.exp(-(l - from) / (most - from)));
	const near = 1 - Math.exp(-(l - from) / over);
	const c = t.map((v, i) => v ** (1 - near) * skin[i]! ** near);
	const k = to / lum(c);
	return c.map((v) => srgb(v * k)) as [number, number, number];
};
// (The same of a drawing's color, "#rrggbb" - any other left as it is.)
export const asSkinHex = (hex: string): string => {
	const m = /^#([\da-f]{2})([\da-f]{2})([\da-f]{2})$/i.exec(hex);
	if (!m) {
		return hex;
	}
	const was = [m[1]!, m[2]!, m[3]!].map((x) => Number.parseInt(x, 16));
	const now = asSkin(was).map(Math.round);
	return now.every((v, c) => v === was[c])
		? hex
		: `#${now.map((v) => v.toString(16).padStart(2, "0")).join("")}`;
};

// WHERE ON HIM, AND WHAT IS DIFFERENT THERE: more blood (or less), more of
// his own dark (as a share of what he has: -1 none of it - his skin as far
// from SKIN_BASE again, or as far back to it, the way his own is), how much
// more of the blood his work brings up shows there (see heatAt), and how
// much of his sweat. (His lips are his face's picture's: see headGeo.ts
// paintMouth.)
export type SkinRegion = {
	blood: number;
	melanin: number;
	flush: number;
	sweat: number;
};
export const SKIN_REGIONS = {
	// The rest of him.
	plain: { blood: 0, melanin: 0, flush: 0.12, sweat: 0.8 },
	palm: { blood: 0.4, melanin: -0.55, flush: 0, sweat: 0.35 },
	nail: { blood: 0.55, melanin: -0.7, flush: 0, sweat: 0 },
	knuckle: { blood: 0.35, melanin: 0.32, flush: 0.1, sweat: 0.2 },
	elbow: { blood: 0.25, melanin: 0.28, flush: 0, sweat: 0.45 },
	knee: { blood: 0.3, melanin: 0.25, flush: 0, sweat: 0.5 },
	nose: { blood: 0.32, melanin: 0, flush: 0.5, sweat: 0.8 },
	cheek: { blood: 0.28, melanin: 0, flush: 1, sweat: 0.85 },
	ear: { blood: 0.5, melanin: 0, flush: 0.8, sweat: 0.4 },
	brow: { blood: 0, melanin: 0, flush: 0.3, sweat: 1.25 },
	neck: { blood: 0.05, melanin: 0, flush: 0.35, sweat: 1 },
} as const satisfies Record<string, SkinRegion>;
export type SkinRegionName = keyof typeof SKIN_REGIONS;

// His skin there (a linear light's share), his skin as a whole being `alb`:
// so much more of his own dark, so much more blood (the less of it seen,
// the more of his dark is over it there) - and `heat`'s flush.
export const skinThere = (
	alb: readonly number[],
	r: SkinRegion,
	heat = 0,
): [number, number, number] => {
	const m = melaninOf(alb) * Math.max(0, 1 + r.melanin);
	const b = (r.blood + r.flush * heat * FLUSH) * Math.exp(-BLOOD_HID * m);
	return [0, 1, 2].map((c) => {
		const own = Math.min(1, alb[c]! / SKIN_BASE[c]!);
		return Math.min(
			alb[c]! * own ** r.melanin * BLOOD[c]! ** b,
			Math.max(alb[c]!, SKIN_BASE[c]!),
		);
	}) as [number, number, number];
};
// And as a tone (0 - 255), off his tone.
export const toneThere = (
	rgb: readonly number[],
	r: SkinRegion,
	heat = 0,
): [number, number, number] => {
	const t = [lin(rgb[0]!), lin(rgb[1]!), lin(rgb[2]!)];
	return skinThere(t, r, heat).map(srgb) as [number, number, number];
};
// How much more blood all the way worked up (heat 1) brings to where it
// shows (a region's `flush`).
export const FLUSH = 0.9;

// ---- sweat -----------------------------------------------------------------

// HOW WORKED UP HE IS (0 to 1: sweat on him, the blood up in his face). It
// builds with each trip up or down the floor he makes (a change of
// possession) and each minute he is out there - more the harder the game
// is played - and goes off on the bench: so much of it gone a minute (the
// picture's clock, ms). From so much of it on, he is wet; at so much all
// the way. (A man warmed up before the game - see pregame.ts - comes on
// with a little.)
export const HEAT = {
	trip: 1,
	minute: 0.5,
	cool: 0.04,
	warm: 4,
	wet: [8, 100],
} as const;
const MINUTE = 60_000;
// (The last of a list ordered by time at or before t: -1 none.)
const lastAt = (list: readonly { readonly 0: number }[], t: number) => {
	let lo = 0;
	let hi = list.length - 1;
	let ans = -1;
	while (lo <= hi) {
		const mid = (lo + hi) >> 1;
		if (list[mid]![0] <= t) {
			ans = mid;
			lo = mid + 1;
		} else {
			hi = mid - 1;
		}
	}
	return ans;
};
export const heatAt = (tl: CourtTimeline, pid: number, t: number): number => {
	const tr = tl.tracks.get(pid);
	if (!tr || tl.warmup) {
		return 0;
	}
	// (From the start of the game: his first span, and its first trip,
	// reach back for ever. Every man every frame: nothing made.)
	const poss = tl.poss;
	let start = 0;
	for (let k = 0; k < poss.length; k++) {
		const at = poss[k]![0];
		if (Number.isFinite(at)) {
			start = Math.min(0, at);
			break;
		}
	}
	const shown = tr.shown;
	let h = HEAT.warm;
	let from = start;
	let on = false;
	for (let k = 0; k <= shown.length; k++) {
		const span = shown[k];
		const to = span && span[0] < t ? span[0] : t;
		const a = Math.max(from, start);
		if (to > a) {
			if (on) {
				const trips = lastAt(poss, to) - lastAt(poss, a);
				h += HEAT.trip * Math.max(0, trips) + HEAT.minute * ((to - a) / MINUTE);
			} else {
				h *= Math.exp(-HEAT.cool * ((to - a) / MINUTE));
			}
		}
		if (!span || span[0] >= t) {
			break;
		}
		from = span[0];
		on = span[1];
	}
	const [a, b] = HEAT.wet;
	const x = Math.min(1, Math.max(0, (h - a) / (b - a)));
	return x * x * (3 - 2 * x);
};
// The same for the picture, each man's worked out once a second of the game:
// it is all of his game so far to look through, and he is no different sooner.
const HEAT_MS = 1000;
const heats = new WeakMap<
	CourtTimeline,
	Map<number, { at: number; heat: number }>
>();
export const heatNow = (tl: CourtTimeline, pid: number, t: number): number => {
	let men = heats.get(tl);
	if (!men) {
		men = new Map();
		heats.set(tl, men);
	}
	const at = Math.floor(t / HEAT_MS);
	let his = men.get(pid);
	if (!his) {
		his = { at: Number.NaN, heat: 0 };
		men.set(pid, his);
	}
	if (his.at !== at) {
		his.at = at;
		his.heat = heatAt(tl, pid, at * HEAT_MS);
	}
	return his.heat;
};

// HOW SWEAT LOOKS (see skinWet, realLit): its patches so many to a foot,
// and so much of it between the wettest and the driest of them; beads so
// many to a foot, so much wetter, seen where a pixel is no more than so
// much of one (at the most, none from so much on); wet skin darker by so
// much, and its shine - how sharp, how strong - all the way wet, and the
// broad sheen of the wet over him.
export const SWEAT = {
	patch: 7,
	patchy: 0.55,
	bead: 140,
	beads: 0.8,
	beadPx: [0.6, 1.4],
	dark: 0.1,
	gloss: 90,
	shine: 0.3,
	sheen: 0.08,
} as const;

// ---- on the card ---------------------------------------------------------------

const f = (x: number) => x.toFixed(5);
const v3 = (c: readonly number[]) => `vec3(${c.map(f).join(", ")})`;
const reg = (r: SkinRegion) =>
	`vec4(${f(r.blood)}, ${f(r.melanin)}, ${f(r.flush)}, ${f(r.sweat)})`;
export const SKIN_REGION_GLSL = Object.fromEntries(
	Object.entries(SKIN_REGIONS).map(([k, r]) => [k, reg(r)]),
) as Record<SkinRegionName, string>;

// What a point of his skin is told before it is lit (each program's own,
// its first: see realLit): how worked up he is (see heatAt), and where on
// him it is - its region (blood, melanin, flush, sweat: see SKIN_REGIONS),
// and where it is on him, in his own frame (for the patches of his sweat),
// and how much of that a pixel is.
export const SKIN_STATE_GLSL = `#ifndef SKIN_STATE
#define SKIN_STATE 1
float skinHeat = 0.0;
vec4 skinRegion = ${reg(SKIN_REGIONS.plain)};
vec3 skinAt = vec3(0.0);
float skinPx = 1.0;
#endif
`;
// (A program whose paint puts his skin's regions down - see sculptGl.ts
// paint - says so first.)
export const ONE_SKIN_GLSL = `#define ONE_SKIN 1
${SKIN_STATE_GLSL}`;
export const SKIN_GLSL = `${SKIN_STATE_GLSL}#ifndef SKIN_MODEL
#define SKIN_MODEL 1
const vec3 SKIN_BASE = ${v3(SKIN_BASE)};
const vec3 SKIN_BLOOD = ${v3(BLOOD)};
const vec3 SKIN_PHOTO = ${v3(PHOTO_LIGHT)};
// (See skin.ts skinThere: his skin there, his skin as a whole \`a\`.)
vec3 skinThere(vec3 a, vec4 r, float heat) {
	float m = max(0.0, log(${f(lum(SKIN_BASE))} / max(dot(a, vec3(0.2126, 0.7152, 0.0722)), 1e-4)) / ${f(MEL_LUM)})
		* max(0.0, 1.0 + r.y);
	float b = (r.x + r.z * heat * ${f(FLUSH)}) * exp(-${f(BLOOD_HID)} * m);
	vec3 own = clamp(a / SKIN_BASE, 1e-4, 1.0);
	return min(a * pow(own, vec3(r.y)) * pow(SKIN_BLOOD, vec3(b)), max(a, SKIN_BASE));
}
// (See skin.ts toneThere: as a tone, off his tone - 0 - 255.)
vec3 toneThere(vec3 c, vec4 r, float heat) {
	vec3 t = pow(clamp(c / 255.0, 0.0, 1.0), vec3(2.2));
	return pow(clamp(skinThere(t, r, heat), 0.0, 1.0), vec3(1.0 / 2.2)) * 255.0;
}
// (See skin.ts skinAlbedo: his skin itself off his tone.)
vec3 skinAlbedo(vec3 c) {
	vec3 t = pow(clamp(c / 255.0, 0.0, 1.0), vec3(2.2));
	float m = max(t.r, max(t.g, t.b));
	float k = m > ${f(K)}
		? (${f(K)} - ${f(1 - K)} * log(max(1.0 - (m - ${f(K)}) / ${f(1 - K)}, 0.02))) / m
		: 1.0;
	return t * k / SKIN_PHOTO;
}
// THE LIGHT IN HIS SKIN'S OWN FOLDS (\`s\` of it left there, 0 - 1): what gets
// in there goes from skin to skin before it is out again, his skin's color
// more each time - so a light man's creases are redder than the rest of him,
// not grey, and not as dark; a dark man's as dark as they are (Jimenez et al.
// 2016, "Practical Real-Time Strategies for Accurate Indirect Occlusion").
vec3 skinFold(vec3 a, float s) {
	a = min(a, vec3(0.8));
	vec3 f = ((s * (2.0404 * a - 0.3324) + (0.6417 - 4.7951 * a)) * s + (2.7552 * a + 0.6903)) * s;
	return max(vec3(s), f);
}
// (See skin.ts skinCurve.)
vec3 skinCurve(vec3 c) {
	float m = max(c.r, max(c.g, c.b));
	return m > ${f(K)}
		? c * ((${f(K)} + ${f(1 - K)} * (1.0 - exp(-(m - ${f(K)}) / ${f(1 - K)}))) / m)
		: c;
}
// HIS SWEAT THERE (0 - 1): worked up, so much of it on him there; in
// patches over him (where it runs, where it has been wiped), and beads of
// it where the picture is close enough to have them.
float skinWet() {
	float w = skinHeat * skinRegion.w;
	if (w <= 0.0) {
		return 0.0;
	}
	vec3 p = skinAt * ${f(SWEAT.patch)};
	float spots = 0.5 + 0.25 * sin(p.x + 1.7 * sin(p.y * 0.8 + p.z))
		+ 0.25 * sin(p.y * 1.3 - 1.3 * sin(p.z * 0.9 + p.x * 0.6));
	vec3 q = skinAt * ${f(SWEAT.bead)};
	float bead = smoothstep(0.55, 0.9, sin(q.x) * sin(q.y + 0.6 * sin(q.z)) * sin(q.z + q.x * 0.4));
	float near = 1.0 - smoothstep(${f(SWEAT.beadPx[0])}, ${f(SWEAT.beadPx[1])}, skinPx * ${f(SWEAT.bead)});
	return clamp(w * mix(1.0 - ${f(SWEAT.patchy)}, 1.0, spots) * (1.0 + ${f(SWEAT.beads)} * bead * near), 0.0, 1.0);
}
#endif
`;
