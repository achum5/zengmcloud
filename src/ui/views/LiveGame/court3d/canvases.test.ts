import { afterEach, assert, test, vi } from "vitest";
import {
	canvasHere,
	isCanvas,
	makeCanvas,
	pen2d,
	type PicSource,
	sourceSize,
	workCanvas,
} from "./canvases.ts";

// EVERY PICTURE THE 3D PAINTS IS PAINTED ON A CANVAS THAT NEEDS NO PAGE (see
// canvases.ts): so the court can be moved off the page's thread and paint
// there as it paints here. No painter makes a page canvas or a page image
// of its own - only canvases.ts, where there is no other way (a browser
// without OffscreenCanvas, a drawing in SVG) - and the few files that are
// the page's own: its 3D picture and what is laid over it.
const PAGE_ONLY = new Set([
	"court3d/canvases.ts",
	// (Text fitted to the page's own overlays: measured as the page lays
	// it out.)
	"court3d/fitText.ts",
	// (The one place a graphics card is asked of a canvas, as canvases.ts
	// asks for the 2d pen: whatever canvas it is given.)
	"court3d/glOf.ts",
]);
const ROOT = "src/ui/views/LiveGame";
type Entry = { name: string; isDirectory: () => boolean };
type Fs = {
	readdirSync: (dir: string, o: { withFileTypes: true }) => Entry[];
	readFileSync: (file: string, enc: "utf8") => string;
};
const importNode = (name: string) => import(/* @vite-ignore */ name);
const fs: Fs = await importNode("node:fs");

const paintersIn = (dir: string): string[] =>
	fs
		.readdirSync(`${ROOT}/${dir}`, { withFileTypes: true })
		.flatMap((e: Entry) =>
			e.isDirectory()
				? paintersIn(`${dir}/${e.name}`)
				: e.name.endsWith(".ts") &&
					  !/\.test(\.browser)?\.ts$/.test(e.name) &&
					  !e.name.endsWith(".data.ts")
					? [`${dir}/${e.name}`]
					: [],
		);

const PAGE_CALLS: [string, RegExp][] = [
	["a page canvas", /document\s*\.\s*createElement\(\s*["'`]canvas/],
	["a page image", /new\s+Image\s*\(/],
	["a canvas's own getContext", /\.getContext\(\s*["'`](2d|webgl2)/],
	["a page image looked for", /instanceof\s+HTMLImageElement/],
];

test("no painter makes a page canvas or a page image of its own", () => {
	const files = [...paintersIn("court3d"), ...paintersIn("field3d")];
	assert.isAbove(files.length, 100);
	const found: string[] = [];
	for (const file of files) {
		if (PAGE_ONLY.has(file)) {
			continue;
		}
		// (One made off the page, and asked as it is made: no page's.)
		const text = fs
			.readFileSync(`${ROOT}/${file}`, "utf8")
			.replaceAll(/new OffscreenCanvas\(1, 1\)\s*\.getContext\(/g, "");
		for (const [what, re] of PAGE_CALLS) {
			if (re.test(text)) {
				found.push(`${file}: ${what}`);
			}
		}
	}
	assert.deepEqual(found, []);
});

// EVERY PICTURE CUT TO A SHAPE IS CUT BY cut.ts cutPaint: the same edge on
// every kind of canvas (Chrome's OffscreenCanvas cuts its own clip hard,
// a pixel in or out). A canvas's own clip only there, where a kind is asked
// how it cuts (canvases.ts), and in today's drawing of a whole frame - the
// page's own court's, never drawn off the page (see courtFrames.ts
// handBack).
const OWN_CLIPS = new Set([
	"court3d/cut.ts",
	"court3d/canvases.ts",
	"court3d/scene.ts",
	"court3d/planes.ts",
	"field3d/scene.ts",
]);
test("no picture is cut by a canvas's own clip", () => {
	const files = [...paintersIn("court3d"), ...paintersIn("field3d")];
	const found = files.filter(
		(file) =>
			!OWN_CLIPS.has(file) &&
			/\.clip\(/.test(fs.readFileSync(`${ROOT}/${file}`, "utf8")),
	);
	assert.deepEqual(found, []);
});

// A stand-in OffscreenCanvas (none in node): a canvas that paints nothing.
class Offscreen {
	width: number;
	height: number;
	constructor(w: number, h: number) {
		this.width = w;
		this.height = h;
	}
	getContext(kind: string) {
		return kind === "2d" ? { canvas: this } : null;
	}
}

afterEach(() => {
	vi.unstubAllGlobals();
});

test("a picture painted on the page's own canvas on the page, an OffscreenCanvas off it", () => {
	vi.stubGlobal("document", undefined);
	vi.stubGlobal("OffscreenCanvas", undefined);
	assert.isFalse(canvasHere());

	vi.stubGlobal("OffscreenCanvas", Offscreen);
	assert.isTrue(canvasHere());
	const c = makeCanvas(12, 34);
	assert.instanceOf(c, Offscreen);
	assert.deepEqual([c.width, c.height], [12, 34]);
	assert.deepEqual([makeCanvas().width, makeCanvas().height], [300, 150]);
	assert.isNotNull(pen2d(c));
	assert.isTrue(isCanvas(c));

	// (On the page: the page's, as it edges a clip smooth in every browser.
	// A canvas only worked on, an OffscreenCanvas still.)
	const made: unknown[] = [];
	vi.stubGlobal("document", {
		createElement: (tag: string) => {
			const el = { tag, width: 300, height: 150 };
			made.push(el);
			return el;
		},
	});
	const page = makeCanvas(5, 6) as unknown as { tag: string };
	assert.strictEqual(page.tag, "canvas");
	assert.deepEqual(made, [{ tag: "canvas", width: 5, height: 6 }]);
	assert.instanceOf(workCanvas(7, 8), Offscreen);
	vi.stubGlobal("OffscreenCanvas", undefined);
	assert.strictEqual(
		(workCanvas(7, 8) as unknown as { tag: string }).tag,
		"canvas",
	);
});

test("a picture's size: an image's own, a bitmap's or a canvas's", () => {
	const img = {
		naturalWidth: 640,
		naturalHeight: 480,
		width: 10,
		height: 10,
		decode: () => Promise.resolve(),
	} as unknown as PicSource;
	assert.deepEqual(sourceSize(img), { w: 640, h: 480 });
	assert.isFalse(isCanvas(img));
	const bitmap = {
		width: 64,
		height: 32,
		close: () => {},
	} as unknown as PicSource;
	assert.deepEqual(sourceSize(bitmap), { w: 64, h: 32 });
	assert.isFalse(isCanvas(bitmap));
});
