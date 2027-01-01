import { lightness } from "./colors.ts";
import type { Look } from "./dress.ts";

// HIS WARM-UP TOP, on the bench, in warm-ups and in his locker room: a
// long-sleeved shirt in the warm-up color, the team's logo on the front - or
// its name, in whichever of its colors stands out on it - and his name and
// number on the back in that color. A shooting shirt made as cloth, worn over
// his uniform - its shorts his own, picture and all - and hanging on him as a
// shirt does (see figure.ts Outfit.over) - painted on him only where there is
// no cloth to draw it with.
const warmups = new WeakMap<Look, Look>();
export const warmupLook = (look: Look, top: string): Look => {
	if (look.street) {
		return look;
	}
	let out = warmups.get(look);
	if (!out || out.kit.jersey !== top) {
		const k = look.kit;
		const logo = [k.chest ?? k.number, k.jersey, k.trim, "#f4f4f4"].sort(
			(a, b) =>
				Math.abs(lightness(b) - lightness(top)) -
				Math.abs(lightness(a) - lightness(top)),
		)[0]!;
		out = {
			...look,
			kit: { ...k, jersey: top, trim: top, chest: logo },
			outfit: {
				sleeves: "long",
				plain: true,
				over: { top: "shooter", topStyle: "printed" },
			},
		};
		warmups.set(look, out);
	}
	return out;
};
