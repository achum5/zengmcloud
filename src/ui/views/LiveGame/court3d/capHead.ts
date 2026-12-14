import { type PicCanvas, pen2d } from "./canvases.ts";
import type { FaceConfig } from "facesjs";
import type { Cap } from "./cap.ts";
import { loadHead, loadHeadDeep, type HeadSprite } from "./faces.ts";
import { LOOK as GL_LOOK } from "./gpu/look.ts";

// His hair under a cap, as faces.js cuts it there (see its drawFeature): a
// head of it that would stand up out of the cap cut short, a fade a short
// fade; the rest his own (close enough to his head to be under it).
const TALL_HAIR = new Set([
	"afro",
	"afro2",
	"curly",
	"curly2",
	"curly3",
	"emo",
	"faux-hawk",
	"hair",
	"high",
	"juice",
	"messy-short",
	"messy",
	"middle-part",
	"parted",
	"shaggy1",
	"shaggy2",
	"short3",
	"spike",
	"spike2",
	"spike3",
	"spike4",
]);
const FADED_HAIR = new Set([
	"blowoutFade",
	"curlyFade1",
	"curlyFade2",
	"dreads",
	"fauxhawk-fade",
	"tall-fade",
]);
export const hairUnderCap = (id: string | undefined) =>
	id === undefined
		? id
		: TALL_HAIR.has(id)
			? "short"
			: FADED_HAIR.has(id)
				? "short-fade"
				: id;
const bytesOf = (hex: string) => {
	const m = /^#?([\da-f]{6})$/i.exec(hex.trim());
	const n = m ? Number.parseInt(m[1]!, 16) : 0x808080;
	return [(n >> 16) & 255, (n >> 8) & 255, n & 255];
};

// HIS FACE WITH THE CAP ON, for the court to stamp on his shoulders (see
// faces.ts): drawn by faces.js in the cap's colors, and the team's logo
// (`crest`, if it has been read) laid on the front of the crown.
//
// faces.js draws in a 400 x 600 box, the crown's front about here in it.
const FRONT = { x: 200, y: 146, w: 86, h: 62 };
export const cappedHead = async (
	face: FaceConfig | undefined,
	cap: Cap,
	crest: PicCanvas | undefined,
): Promise<{ sprite?: HeadSprite; skin?: string }> => {
	if (!face) {
		return {};
	}
	const capped = structuredClone(face);
	capped.accessories = { id: "hat3" };
	// (faces.js puts its second color on the crown, its first on the panels.)
	// (His head as drawn, the cap on it: not yet with depth - the crest is
	// painted on the drawing.)
	const head = await loadHead(
		capped,
		[cap.panel, cap.crown, cap.trim],
		true,
		false,
		false,
	);
	const sprite = head.sprite;
	// His head with depth under it, the cap on it a shape of its own (see
	// capGeo.ts) - once they are on (see gpu/look.ts `head3d`).
	if (sprite && GL_LOOK.head3d) {
		const under: FaceConfig = {
			...face,
			hair: { ...face.hair, id: hairUnderCap(face.hair?.id) ?? "short" },
			accessories: { id: "none" },
		};
		// (His hair under it as painted, not grown - see hairGrown.ts.)
		void loadHeadDeep(
			under,
			[cap.panel, cap.crown, cap.trim],
			false,
			false,
			false,
		).then(
			(deep) => {
				if (deep) {
					deep.cap = {
						crown: bytesOf(cap.crown),
						panel: bytesOf(cap.panel),
						trim: bytesOf(cap.trim),
						crest,
					};
					sprite.deep = deep;
				}
			},
			() => undefined,
		);
	}
	if (sprite && crest) {
		const g = pen2d(sprite.img);
		if (g) {
			// The sprite is the faces.js box cropped and scaled: from where the
			// middle of his face is in each.
			const k = sprite.h / 400;
			const fit = Math.min(FRONT.w / crest.width, FRONT.h / crest.height) * k;
			const w = crest.width * fit;
			const h = crest.height * fit;
			g.drawImage(
				crest,
				sprite.cx + (FRONT.x - 200) * k - w / 2,
				sprite.cy + (FRONT.y - 300) * k - h / 2,
				w,
				h,
			);
		}
	}
	return head;
};
