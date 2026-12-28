import { FAN_MODELS } from "./bowlFanModels.ts";

// THE CROWD'S PEOPLE RENDERED IN BLENDER (tools/court3d-arena/fansPeople.py): who
// of them a fan is - drawn from their sheet on the graphics card (bowlGl.ts).

// Who he is among them: a boy or not, a woman or not (her hair long, or
// up), in his team's jersey, a jacket (a quarter-zip), a suit or a shirt, a
// cap or not - as near as there is.
export type FanWho = {
	kid: boolean;
	female: boolean;
	outfit: "tee" | "jersey" | "zip" | "suit";
	cap: boolean;
};
const womanHair = (hair: string) => hair === "long" || hair === "bun";
export const fanModelOf = (who: FanWho, r: number): number => {
	type Model = (typeof FAN_MODELS)[number];
	const wear = (m: Model) => m.outfit === who.outfit;
	const kid = (m: Model) => (m.build === "kid") === who.kid;
	const tries: ((m: Model) => boolean)[] = [
		(m) =>
			kid(m) &&
			wear(m) &&
			m.cap === who.cap &&
			womanHair(m.hair) === who.female,
		(m) => kid(m) && wear(m) && womanHair(m.hair) === who.female,
		(m) => kid(m) && wear(m),
		kid,
		() => true,
	];
	for (const ok of tries) {
		const some = FAN_MODELS.flatMap((m, i) => (ok(m) ? [i] : []));
		if (some.length > 0) {
			return some[Math.floor(r * some.length) % some.length]!;
		}
	}
	return 0;
};
// His hair (dark most of all), his shoes.
export const FAN_HAIRS = [
	"#16120f",
	"#16120f",
	"#1f1712",
	"#2b1f16",
	"#33241a",
	"#3d2b1c",
	"#4f3825",
	"#6b4c2f",
	"#a8834f",
	"#6e6a66",
];
export const FAN_SHOES = [
	"#ececec",
	"#ececec",
	"#1b1c20",
	"#1b1c20",
	"#5a5f69",
];
// (Light hair on more of the women, grey on fewer, grey on none of the boys;
// and on dark skin black or as good as, or grey.)
const DARK_SKIN = 115;
const DARK_HAIRS = 4;
const darkSkin = (skin: string) => {
	const [r, g, b] = [1, 3, 5].map((i) =>
		Number.parseInt(skin.slice(i, i + 2), 16),
	);
	return 0.3 * r! + 0.59 * g! + 0.11 * b! < DARK_SKIN;
};
export const fanHair = (
	r: number,
	female: boolean,
	kid: boolean,
	skin: string,
) => {
	const grey = FAN_HAIRS.length - 1;
	const share = female ? 0.25 + r * 0.69 : r;
	const k = Math.floor(share * FAN_HAIRS.length);
	if (k >= grey && !kid) {
		return FAN_HAIRS[grey]!;
	}
	return FAN_HAIRS[
		darkSkin(skin) ? Math.floor(r * DARK_HAIRS) : Math.min(grey - 1, k)
	]!;
};

// The light on them as rendered, its shadows softened: lit as much from all
// round as people in a building are, not from the one side Blender lit
// them from (see bowlGl.ts FAN3D_FRAG - the same).
export const FAN_SOFT = 0.75;

// THE PAINTED PEOPLE, NOT THESE: to set the two side by side - localStorage
// court3dFans "painted", looked at once a second.
let paintedSeen = -Infinity;
let painted = false;
export const paintedFansForced = () => {
	const now = performance.now();
	if (now - paintedSeen > 1000) {
		paintedSeen = now;
		try {
			painted = localStorage.getItem("court3dFans") === "painted";
		} catch {
			painted = false;
		}
	}
	return painted;
};
