import { assert, describe, test } from "vitest";
import type { FaceConfig } from "facesjs";
import type { HeadDeep } from "./headGeo.ts";
import {
	hairCut,
	headSet,
	hairStyle,
	profileOf,
	type HeadSprite,
} from "./faces.ts";

describe("3D faces", () => {
	// Seen from the side or from behind, his hair is drawn the way it sits on
	// his head: cropped close, standing up off it, or hanging down.
	test("every haircut sits on the back of his head the way it should", () => {
		assert.strictEqual(hairCut(undefined), "bald");
		assert.strictEqual(hairCut("bald"), "bald");
		for (const id of ["crop", "crop-fade", "short", "short-fade", "cornrows"]) {
			assert.strictEqual(hairCut(id), "short", id);
		}
		// Standing up off his head, but his ears showing.
		for (const id of ["curlyFade1", "fauxhawk-fade", "spike2", "tall-fade"]) {
			assert.strictEqual(hairCut(id), "short", id);
		}
		for (const id of ["high", "curly", "curly3", "messy", "dreads"]) {
			assert.strictEqual(hairCut(id), "short", id);
		}
		for (const id of ["afro", "shaggy1", "emo"]) {
			assert.strictEqual(hairCut(id), "big", id);
		}
		for (const id of ["longHair", "female3", "female12"]) {
			assert.strictEqual(hairCut(id), "long", id);
		}
		// Swept up, short to the ears.
		assert.strictEqual(hairCut("female11"), "short");
		// Tied up in a bun.
		assert.strictEqual(hairCut("female8"), "short");
	});

	// From the side and behind, the shape of it as his face has it.
	test("his hair keeps its shape from every side", () => {
		assert.strictEqual(hairStyle("high").top, "flat");
		assert.isAbove(hairStyle("high").height, hairStyle("crop").height);
		assert.isTrue(hairStyle("tall-fade").fade);
		assert.strictEqual(hairStyle("curly2").top, "curly");
		assert.strictEqual(hairStyle("spike3").top, "spiky");
		assert.isTrue(hairStyle("faux-hawk").strip);
		assert.isTrue(hairStyle("fauxhawk-fade").strip);
		assert.isTrue(hairStyle("cornrows").rows);
		assert.isTrue(hairStyle("short-bald").crown);
		assert.isTrue(hairStyle("short-fade-2").thin);
		assert.isTrue(hairStyle("dreads").bun);
		assert.isTrue(hairStyle("female8").bun);
		assert.deepEqual(hairStyle("parted"), hairStyle(undefined));
	});

	// Side on, his face in profile keeps what it has from the front: the
	// beard on it, where it grows, his headband, eye black.
	test("his profile has the beard, headband and eye black his face has", () => {
		const face = (facialHair: string, accessories = "none") =>
			({
				facialHair: { id: facialHair },
				accessories: { id: accessories },
			}) as FaceConfig;
		const colors: [string, string, string] = ["#007a33", "#ba9653", "#fff"];
		assert.deepEqual(profileOf(face("none")), {});
		assert.deepEqual(profileOf(face("beard1")), {
			lip: true,
			jaw: true,
			chin: true,
			burns: true,
		});
		const goatee = profileOf(face("goatee1-stache"));
		assert.isTrue(goatee.chin && goatee.lip);
		assert.isFalse(goatee.jaw);
		const stache = profileOf(face("mustache1"));
		assert.isTrue(stache.lip);
		assert.isFalse(stache.chin || stache.jaw);
		assert.isTrue(profileOf(face("sideburns2")).burns);
		assert.isFalse(profileOf(face("sideburns2")).lip);
		assert.deepEqual(profileOf(face("none", "headband-high"), colors).band, {
			high: true,
			color: "#007a33",
			stripe: "#ba9653",
		});
		assert.isTrue(profileOf(face("none", "eye-black")).eyeBlack);
		assert.isUndefined(profileOf(face("none", "eye-black")).band);
	});

	// And the shape of it: his nose as big as it is, his ears, how full.
	test("his profile is as big-nosed and full-faced as his face", () => {
		const face = (nose: string, size: number, fatness: number) =>
			({
				nose: { id: nose, size },
				ear: { id: "ear1", size: 1.3 },
				fatness,
			}) as FaceConfig;
		const small = profileOf(face("small", 0.5, 0.1));
		const big = profileOf(face("nose4", 1.2, 0.9));
		const honker = profileOf(face("honker", 1.2, 0.9));
		assert.isBelow(small.nose!, big.nose!);
		assert.isBelow(big.nose!, honker.nose!);
		assert.isBelow(small.full!, big.full!);
		assert.strictEqual(big.ear, 1.3);
	});
	// A set's heads drawn one way: none with depth till all of them are in,
	// then all at once - and once shown, each asked for after on as it
	// comes in.
	test("a set of heads is drawn with depth all at once, once the last is in", async () => {
		let shown = 0;
		const set = headSet("test", () => {
			shown += 1;
		});
		const sprite = (): HeadSprite => ({ img: {} as never, cx: 0, cy: 0, h: 1 });
		const deep = () => ({ meshes: [] }) as unknown as HeadDeep;
		const [a, b, c] = [sprite(), sprite(), sprite()];
		let doneB!: (d: HeadDeep | undefined) => void;
		const da = deep();
		const db = deep();
		set.hold(a, Promise.resolve(da));
		set.hold(b, new Promise((r) => (doneB = r)));
		// (One that would not build: drawn as he was.)
		set.hold(c, Promise.resolve(undefined));
		set.asked();
		await new Promise((r) => setTimeout(r, 0));
		assert.isUndefined(a.deep);
		assert.strictEqual(a.made, da);
		assert.isFalse(set.shown);
		doneB(db);
		await new Promise((r) => setTimeout(r, 0));
		assert.isTrue(set.shown);
		assert.strictEqual(shown, 1);
		assert.strictEqual(a.deep, da);
		assert.isUndefined(a.made);
		assert.strictEqual(b.deep, db);
		assert.isUndefined(c.deep);
		// After: on as it comes in.
		const d = sprite();
		const dd = deep();
		set.hold(d, Promise.resolve(dd));
		await new Promise((r) => setTimeout(r, 0));
		assert.strictEqual(d.deep, dd);
		assert.strictEqual(shown, 1);
	});

	// Not shown before all of it is asked for, even with every head in.
	test("a set is not drawn with depth before all of it is asked for", async () => {
		const set = headSet("test");
		const a: HeadSprite = { img: {} as never, cx: 0, cy: 0, h: 1 };
		const da = { meshes: [] } as unknown as HeadDeep;
		set.hold(a, Promise.resolve(da));
		await new Promise((r) => setTimeout(r, 0));
		assert.isFalse(set.shown);
		assert.isUndefined(a.deep);
		set.asked();
		assert.isTrue(set.shown);
		assert.strictEqual(a.deep, da);
	});

	// A head made small (its cast any card's to draw): the page's picture of
	// him let go of once it is on - a head made whole's kept.
	test("a head made small put on: his flat picture let go of", async () => {
		const set = headSet("test");
		const sprite = (): HeadSprite => ({
			img: { width: 9, height: 12 } as never,
			cx: 0,
			cy: 0,
			h: 1,
		});
		const [a, b] = [sprite(), sprite()];
		const small = {
			meshes: [],
			close: async () => undefined,
		} as unknown as HeadDeep;
		set.hold(a, Promise.resolve(small));
		set.hold(b, Promise.resolve({ meshes: [] } as unknown as HeadDeep));
		await new Promise((r) => setTimeout(r, 0));
		assert.strictEqual(a.img.width, 9);
		set.asked();
		assert.strictEqual(a.deep, small);
		assert.strictEqual(a.img.width, 0);
		assert.strictEqual(a.img.height, 0);
		assert.strictEqual(b.img.width, 9);
	});

	// His cast on the device already: nothing of him drawn flat, not even while
	// the rest of them come in - and shown as they are in, no cut waited for.
	test("a set all kept: no picture of a flat head painted", async () => {
		let painted = 0;
		let waited = 0;
		const set = headSet("test", undefined, false, () => {
			waited += 1;
		});
		const sprite = (): HeadSprite => ({
			img: { width: 0, height: 0 } as never,
			cx: 0,
			cy: 0,
			h: 1,
			again: () => {
				painted += 1;
			},
		});
		const [a, b] = [sprite(), sprite()];
		const deep = () => ({ meshes: [] }) as unknown as HeadDeep;
		set.hold(a, Promise.resolve(deep()));
		set.hold(b, Promise.resolve(deep()));
		await new Promise((r) => setTimeout(r, 0));
		set.asked();
		await new Promise((r) => setTimeout(r, 0));
		assert.isTrue(set.shown);
		assert.isDefined(a.deep);
		assert.isDefined(b.deep);
		assert.strictEqual(painted, 0);
		assert.strictEqual(waited, 0);
	});

	// All in: put on when it is told to be (a game's next cut), those come in
	// meanwhile with them.
	test("a set all in is put on at its own time", async () => {
		let show: (() => void) | undefined;
		const set = headSet("test", undefined, false, (go) => {
			show = go;
		});
		const sprite = (): HeadSprite => ({ img: {} as never, cx: 0, cy: 0, h: 1 });
		const deep = () => ({ meshes: [] }) as unknown as HeadDeep;
		const [a, b] = [sprite(), sprite()];
		const [da, db] = [deep(), deep()];
		set.hold(a, Promise.resolve(da));
		set.asked();
		await new Promise((r) => setTimeout(r, 0));
		assert.isFunction(show);
		assert.isFalse(set.shown);
		assert.isUndefined(a.deep);
		set.hold(b, Promise.resolve(db));
		await new Promise((r) => setTimeout(r, 0));
		assert.isUndefined(b.deep);
		show!();
		assert.isTrue(set.shown);
		assert.strictEqual(a.deep, da);
		assert.strictEqual(b.deep, db);
	});
});
