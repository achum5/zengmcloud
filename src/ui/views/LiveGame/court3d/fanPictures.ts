import { FAN_MODELS } from "./bowlFanModels.ts";
import { detailNow } from "./detail.ts";

// THE CROWD'S PEOPLE RENDERED IN BLENDER (tools/court3d-arena/fans.py): who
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
	const wear = (m: Model) =>
		who.outfit === "jersey"
			? m.outfit === "jersey" || m.outfit === "jerseyTee"
			: m.outfit === who.outfit;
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
	"#3d2b1c",
	"#5a4029",
	"#7a5a3a",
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
// (Light hair on more of the women; grey on none of the boys.)
export const fanHair = (r: number, female: boolean, kid: boolean) =>
	FAN_HAIRS[
		Math.min(
			FAN_HAIRS.length - (kid ? 2 : 1),
			Math.floor((female ? 0.25 + r * 0.75 : r) * FAN_HAIRS.length),
		)
	]!;

// The light on them as rendered, its shadows softened: lit as much from all
// round as people in a building are, not from the one side Blender lit
// them from (see bowlGl.ts FAN3D_FRAG - the same).
export const FAN_SOFT = 0.75;

// THE PAINTED PEOPLE, NOT THESE: at a step of detail that draws the crowd
// plainly (see detail.ts - a clip's, a phone's that needs the room), and -
// to set the two side by side - localStorage court3dFans "painted", looked
// at once a second.
// A step that draws the crowd plainly MAKES none of these: nothing of them
// fetched, put together or painted. What is made of them already - on the
// card, the step above's - is drawn at it all the same (its holder asks
// paintedFansForced for that): a step down for a phone short of memory
// lets go, it makes nothing. Painting the crowd there instead made it all
// again beside what was on the card - the stands' painted people (12 MB on
// the page and as much on the card), the people courtside (five pictures),
// the table's - and a step down for memory took some 50 MB more than the
// step it left (WebKit at an iPhone's size, 2026-12-20; Alex's iPhone 16
// Pro Max, build 1198: the 2D canvases 33 -> 45 MB at each step down, and
// the browser short again and again after).
let paintedSeen = -Infinity;
let painted = false;
// (Painted by the switch, whatever is made.)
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
// (None of them to be made now.)
export const paintedFansAsked = () => paintedFansForced() || !detailNow().crowd;
