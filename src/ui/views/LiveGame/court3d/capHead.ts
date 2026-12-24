import type { PicCanvas } from "./canvases.ts";
import type { FaceConfig } from "facesjs";
import { underHat, withoutRetired } from "facesjs";
import type { Cap } from "./cap.ts";
import { faceSprite, loadHeadDeep, standIn, type HeadSprite } from "./faces.ts";
import type { HeadDeep } from "./headGeo.ts";
import { LOOK as GL_LOOK } from "./gpu/look.ts";

// His hair under a cap, as faces.js cuts it there: a head of it that would
// stand up out of the cap cut short, a fade a short fade; the rest his own
// (close enough to his head to be under it).
export const hairUnderCap = (id: string | undefined) =>
	id === undefined
		? id
		: id === "emo"
			? "short"
			: Object.hasOwn(underHat, id)
				? underHat[id]
				: id;
const bytesOf = (hex: string) => {
	const m = /^#?([\da-f]{6})$/i.exec(hex.trim());
	const n = m ? Number.parseInt(m[1]!, 16) : 0x808080;
	return [(n >> 16) & 255, (n >> 8) & 255, n & 255];
};

// HIS HEAD WITH THE CAP ON, for the court to put on his shoulders (see
// faces.ts): his head with depth, his hair cut short for it, the cap on it a
// shape of its own in the cap's colors (see capGeo.ts), the team's logo
// (`crest`, if it has been read) on the front of its crown - and on what stands
// in for his head till it is made. (Its picture, for what has no graphics card
// to draw him with depth: faces.js's own drawing of a cap in its colors.)
export const cappedHead = async (
	given: FaceConfig | undefined,
	cap: Cap,
	crest: PicCanvas | undefined,
): Promise<{ sprite?: HeadSprite; skin?: string }> => {
	if (!given) {
		return {};
	}
	const face = withoutRetired(given);
	// (faces.js puts its second color on the crown, its first on the panels.)
	const colors: [string, string, string] = [cap.panel, cap.crown, cap.trim];
	const capped: FaceConfig = { ...face, accessories: { id: "hat3" } };
	const sprite = await faceSprite(capped, colors, true, GL_LOOK.head3d);
	if (GL_LOOK.head3d) {
		const under: FaceConfig = {
			...face,
			hair: { ...face.hair, id: hairUnderCap(face.hair?.id) ?? "short" },
			accessories: { id: "none" },
		};
		const hat: HeadDeep["cap"] = {
			crown: bytesOf(cap.crown),
			panel: bytesOf(cap.panel),
			trim: bytesOf(cap.trim),
			crest,
		};
		// (His hair under it as painted, not grown - see hairGrown.ts.)
		const ask = (signal?: AbortSignal, near?: "small") =>
			loadHeadDeep(
				under,
				colors,
				false,
				false,
				false,
				true,
				1,
				signal,
				false,
				near,
			);
		const whole = ask();
		await standIn(sprite, under, whole, (over) => ask(over, "small"), hat);
		void whole.then((deep) => {
			if (deep) {
				deep.cap = hat;
				sprite.deep = deep;
			}
		});
	}
	return { sprite };
};
