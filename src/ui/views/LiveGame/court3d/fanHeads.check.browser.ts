import { generate, type FaceConfig } from "facesjs";
import { test } from "vitest";
import { commands } from "vitest/browser";
import { makeCourtRng } from "../courtRng.ts";
import { headColors, loadHeadDeep } from "./faces.ts";

// A TOOL, not a test: the crowd's heads - the players' own heads (faces.js
// faces, built with depth as the game builds a player's: see faces.ts
// loadHeadDeep), one for each of the people rendered in Blender as the
// crowd's pictures (tools/court3d-arena/fans.py MODELS, in its order),
// written out for fans.py to put on them. Their hair and beards as drawn
// on the head's own shape (not grown as hair: a head a dozen pixels tall
// in the stands). Run:
//   mkdir -p tools/court3d-arena/out && touch tools/court3d-arena/out/heads.ask
//   BROWSER_CHECKS=1 npx vitest --run --project browser-basketball \
//     src/ui/views/LiveGame/court3d/fanHeads.check.browser.ts
// -> tools/court3d-arena/out/heads.json (not committed).

const OUT = "tools/court3d-arena/out";

type Race = "white" | "black" | "asian" | "brown";
// Who each of fans.py's MODELS is (its build, what he wears, his hair, a
// cap): a man or a woman, a face of what part of the world, his hair (none
// under a cap), his beard ("" as faces.js
// gives him one, or none).
type Who = {
	gender: "male" | "female";
	race: Race;
	hair: string;
	beard?: string;
	cap?: boolean;
};
const M = (race: Race, hair: string, beard = "none", cap = false): Who => ({
	gender: "male",
	race,
	hair,
	beard,
	cap,
});
const F = (race: Race, hair: string): Who => ({
	gender: "female",
	race,
	hair,
	beard: "none",
});
export const FAN_HEADS: Who[] = [
	// man tee: short, buzz, bald, curly
	M("white", "parted"),
	M("black", "crop-fade", "goatee4"),
	M("white", "bald", "beard2"),
	M("black", "afro"),
	// big tee: short, bald
	M("white", "short3", "beard1"),
	M("brown", "short-bald", "fullgoatee"),
	// slight tee: long, bun, short
	F("white", "female3"),
	F("black", "female7"),
	M("asian", "messy-short"),
	// man tee in a cap; big tee buzz in one
	M("brown", "short", "mustache1", true),
	M("white", "short-fade", "beard4", true),
	// man jersey: short, buzz; big jersey bald; man jersey curly in a cap
	M("white", "spike"),
	M("black", "tall-fade", "beard3"),
	M("black", "bald", "goatee1"),
	M("black", "curly2", "none", true),
	// slight jersey long
	F("asian", "female1"),
	// man jerseyTee short; big jerseyTee short in a cap; slight bun
	M("asian", "middle-part"),
	M("white", "crop", "goatee2", true),
	F("brown", "female10"),
	// man zip: short, curly, buzz in a cap; big zip bald; slight zip long
	M("brown", "short2", "mustache-thin"),
	M("brown", "bald", "beard5"),
	M("black", "dreads", "goatee-thin"),
	F("white", "longHair"),
	M("white", "crop-fade2", "none", true),
	// man suit short, big suit bald
	M("white", "short2"),
	M("white", "short-bald", "beard6"),
	// kids: tee short, tee long (a girl), jersey short, jersey short in a cap
	M("white", "short", "none"),
	F("brown", "female5"),
	M("black", "curlyFade1", "none"),
	M("asian", "short", "none", true),
];

export const SKIN = "#e00000";
export const HAIR = "#0000e0";

// (faces.js draws on Math.random: seeded for each, the same heads every run.)
const faceOf = (n: number, who: Who): FaceConfig => {
	const real = Math.random;
	Math.random = makeCourtRng(`fan-heads|${n}`);
	try {
		const face = generate(undefined, { gender: who.gender, race: who.race });
		// (Under a cap - fans.py's, over his head - nothing of his hair: it
		// came out between the cap's crown and its peak.)
		face.hair.id = who.cap ? "bald" : who.hair;
		if (who.cap) {
			face.hairBg = { id: "none" };
		}
		face.facialHair.id = who.beard ?? "none";
		face.accessories = { id: "none" };
		face.glasses = { id: "none" };
		face.eyeLine = { id: "none" };
		face.teamColors = ["#808080", "#808080", "#808080"];
		// (In colors nobody has, for fans.py to tell his skin from his hair
		// on the picture: red, blue - grey and white, neither.)
		face.body.color = SKIN;
		face.hair.color = HAIR;
		return face;
	} finally {
		Math.random = real;
	}
};

const b64 = (a: ArrayBufferView) => {
	const u8 = new Uint8Array(a.buffer, a.byteOffset, a.byteLength);
	let s = "";
	for (let i = 0; i < u8.length; i += 0x8000) {
		s += String.fromCharCode(...u8.subarray(i, i + 0x8000));
	}
	return btoa(s);
};

test(
	"the crowd's heads, written out for fans.py",
	{ timeout: 600_000 },
	async () => {
		try {
			await commands.readFile(`${OUT}/heads.ask`);
		} catch {
			return;
		}
		const heads = [];
		for (const [n, who] of FAN_HEADS.entries()) {
			const face = faceOf(n, who);
			const deep = await loadHeadDeep(
				face,
				undefined,
				false,
				false,
				false,
				false,
			);
			if (!deep) {
				throw new Error(`head ${n} did not build`);
			}
			const m = deep.meshes[0]!;
			const tone = headColors(face);
			heads.push({
				n,
				who,
				face,
				skin: tone.skin,
				hair: tone.hair,
				points: b64(m.points),
				idx: b64(m.idx),
				ears: { points: b64(m.ears.points), idx: b64(m.ears.idx) },
				pic: { w: deep.pic.w, h: deep.pic.h, data: b64(deep.pic.data) },
				bump: { w: deep.bump.w, h: deep.bump.h, data: b64(deep.bump.data) },
				eyes: deep.eyes ?? [],
			});
			console.log("head", n, who.hair, m.points.length / 11, "points");
		}
		await commands.writeFile(`${OUT}/heads.json`, JSON.stringify(heads));
	},
);
